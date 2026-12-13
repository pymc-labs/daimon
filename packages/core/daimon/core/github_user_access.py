"""Per-person GitHub access: what each person's own GitHub account may read.

`refresh_workspace` is one scheduler pass for one workspace, run only where its
`github_user_access` switch is On (`daimon.adapters.scheduler.staged`). It asks GitHub, as
the App's installation, what each linked person may do with each repository a session
wanted or whose answer is about to lapse
(`GET /repositories/{id}/collaborators/{login}/permission`), and each such repository's
visibility (`GET /repositories/{id}`). Each ask sends the ETag of the answer held, so an
unchanged answer (a 304) does not count against GitHub's primary rate limit; it still
counts against the secondary limits and the pass's own `PASS_LIMIT`.

Every request, the installation token's included, counts against `PASS_LIMIT` before it is
sent. When GitHub answers with a rate limit, the installation waits until the deadline
GitHub gave (`daimon.core.github_rate_limit.rate_limit_retry_after`, a minute when it gave
none) and the pass stops; until then no pass, in any workspace, sends that installation
anything (`COOLDOWNS`).

The permission call takes a login, and a person's link holds their GitHub account number:
a login can be renamed and then taken by someone else. So an answer counts only when its
own user id is the number asked about. If not, the pass reads the number's login again
(`GET /user/{id}`) and asks once more; a number GitHub no longer knows has no access. A call
that fails leaves the answer held, and goes behind everything else due; once it lapses,
it counts as no access.
"""

from __future__ import annotations

import uuid
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING, Final, cast

import httpx
import structlog
from daimon.core.github_app_auth import build_app_jwt, mint_installation_listing_token
from daimon.core.github_rate_limit import is_rate_limit_response, rate_limit_retry_after
from daimon.core.stores import github_links
from daimon.core.stores import github_user_access as store
from daimon.core.stores.github_user_access import DueAnswer, Level, Visibility
from sqlalchemy.ext.asyncio import AsyncSession

if TYPE_CHECKING:
    from daimon.core.config import GithubAppSettings, Settings

_log = structlog.get_logger(__name__)

FRESH_FOR: Final = timedelta(minutes=75)
"""How long an answer from GitHub counts."""
REFRESH: Final = timedelta(minutes=30)
"""How long before an answer lapses the refresh asks again."""
PASS_LIMIT: Final = 500
"""The most GitHub calls one workspace's pass makes; the rest wait for the next pass."""

_API: Final = "https://api.github.com"
_HEADERS: Final = {"Accept": "application/vnd.github+json", "X-GitHub-Api-Version": "2022-11-28"}

#: GitHub's permission names (`permission`, and `role_name`) to what a person may do.
LEVELS: Final[Mapping[str, Level]] = {
    "admin": "write",
    "maintain": "write",
    "write": "write",
    "push": "write",
    "triage": "read",
    "read": "read",
    "pull": "read",
    "none": "none",
}


class Stop(Exception):
    """GitHub asked Daimon to wait, or the pass made all its calls: the next pass carries
    on."""


class Cooldowns:
    """Until when GitHub asked each installation to wait.

    Kept in memory, so it holds across the passes and workspaces of one scheduler process.
    A restarted scheduler forgets it: its first request to a waiting installation is
    refused again, and that sets the wait anew."""

    def __init__(self, clock: Callable[[], datetime] = lambda: datetime.now(UTC)) -> None:
        self._clock = clock
        self._until: dict[int, datetime] = {}

    def wait(self, installation_id: int, until: datetime) -> None:
        self._until[installation_id] = max(until, self._until.get(installation_id, until))

    def waiting(self) -> frozenset[int]:
        """The installations GitHub asked to wait that must wait still."""
        now = self._clock()
        return frozenset(i for i, until in self._until.items() if until > now)


COOLDOWNS: Final = Cooldowns()


@dataclass(frozen=True)
class Reply:
    status: int
    etag: str | None = None
    body: Mapping[str, object] = field(default_factory=dict[str, object])


class GitHub:
    """GitHub's REST API, read as the App's installations, for one pass."""

    def __init__(
        self,
        http: httpx.AsyncClient,
        app: GithubAppSettings,
        *,
        now: datetime,
        limit: int = PASS_LIMIT,
        cooldowns: Cooldowns = COOLDOWNS,
    ) -> None:
        self._http = http
        self._app = app
        self._now = now
        self._tokens: dict[int, str] = {}
        self.calls = 0
        self.limit = limit
        self.cooldowns = cooldowns

    def _count(self, installation_id: int) -> None:
        """Count one request before it is sent; `Stop` when the pass has made its `limit`
        or the installation is waiting."""
        if self.calls >= self.limit or installation_id in self.cooldowns.waiting():
            raise Stop
        self.calls += 1

    async def _limited(self, installation_id: int, response: httpx.Response) -> None:
        """`Stop`, and make the installation wait, when `response` is a rate limit."""
        if await is_rate_limit_response(response):
            self.cooldowns.wait(installation_id, rate_limit_retry_after(response))
            raise Stop

    async def _token(self, installation_id: int) -> str:
        """A metadata-only token for the installation, made once a pass."""
        if installation_id not in self._tokens:
            assert self._app.app_id is not None and self._app.private_key is not None
            jwt = build_app_jwt(
                self._app.private_key.get_secret_value(),
                self._app.app_id,
                now=int(self._now.timestamp()),
            )
            self._count(installation_id)
            try:
                token = await mint_installation_listing_token(
                    self._http, jwt=jwt, installation_id=installation_id
                )
            except httpx.HTTPStatusError as error:
                await self._limited(installation_id, error.response)
                raise
            self._tokens[installation_id] = token
        return self._tokens[installation_id]

    async def get(self, installation_id: int, path: str, *, etag: str | None = None) -> Reply:
        """GET `path`: 304 when `etag` still matches. Raises `Stop` when GitHub asks Daimon
        to wait or the pass has made `limit` requests, and `httpx.HTTPError` on any other
        failure but a 404."""
        headers = {**_HEADERS, "Authorization": f"Bearer {await self._token(installation_id)}"}
        if etag:
            headers["If-None-Match"] = etag
        self._count(installation_id)
        response = await self._http.get(f"{_API}{path}", headers=headers)
        await self._limited(installation_id, response)
        if response.status_code in (304, 404):
            return Reply(response.status_code, etag)
        response.raise_for_status()
        body: object = response.json()
        return Reply(
            response.status_code,
            response.headers.get("ETag"),
            cast(dict[str, object], body) if isinstance(body, dict) else {},
        )


@dataclass
class Pass:
    """What one workspace's pass did."""

    written: int = 0
    unchanged: int = 0
    failed: int = 0
    renamed: int = 0
    forgotten: int = 0
    stopped: bool = False


def _number(value: object) -> int | None:
    return value if isinstance(value, int) and not isinstance(value, bool) else None


def _user_id(reply: Reply) -> int | None:
    user = reply.body.get("user")
    return _number(cast(dict[str, object], user).get("id")) if isinstance(user, dict) else None


def _level(reply: Reply) -> Level:
    role = reply.body.get("role_name")
    permission = reply.body.get("permission")
    for name in (role, permission):
        if isinstance(name, str) and name in LEVELS:
            return LEVELS[name]
    return "none"


async def _login(github: GitHub, installation_id: int, number: int) -> str | None:
    """The login GitHub account `number` has now; None when GitHub no longer knows it."""
    reply = await github.get(installation_id, f"/user/{number}")
    login = reply.body.get("login") if reply.status == 200 else None
    if reply.status == 200 and _number(reply.body.get("id")) == number and isinstance(login, str):
        return login
    if reply.status == 404:
        return None
    raise LookupError("GitHub named another account for this number")


async def _ask(
    session: AsyncSession,
    tenant_id: uuid.UUID,
    github: GitHub,
    due: DueAnswer,
    installation_id: int,
    *,
    now: datetime,
    done: Pass,
) -> None:
    fresh = now + FRESH_FOR
    login = due.login or await _login(github, installation_id, due.github_user_id)
    etag = due.etag if due.login else None
    for attempt in range(2):
        if login is None:  # a GitHub account that is gone opens nothing
            await store.put_answer(
                session,
                tenant_id=tenant_id,
                due=due,
                login=None,
                level="none",
                etag=None,
                now=now,
                fresh_until=fresh,
            )
            done.written += 1
            return
        reply = await github.get(
            installation_id,
            f"/repositories/{due.repo_id}/collaborators/{login}/permission",
            etag=etag,
        )
        if reply.status == 304:
            await store.keep_answer(
                session, tenant_id=tenant_id, due=due, now=now, fresh_until=fresh
            )
            done.unchanged += 1
            return
        if reply.status == 200 and _user_id(reply) == due.github_user_id:
            await store.put_answer(
                session,
                tenant_id=tenant_id,
                due=due,
                login=login,
                level=_level(reply),
                etag=reply.etag,
                now=now,
                fresh_until=fresh,
            )
            done.written += 1
            return
        if attempt == 1:
            break
        # Renamed, or the login is someone else's now (or no account by it): read it again.
        done.renamed += 1
        login, etag = await _login(github, installation_id, due.github_user_id), None
    raise LookupError("the login does not name this GitHub account")


async def refresh(
    session: AsyncSession,
    tenant_id: uuid.UUID,
    github: GitHub,
    *,
    now: datetime,
) -> Pass:
    """One workspace's pass, in the caller's transaction: forget the answers of people no
    longer linked, then ask for the queued and lapsing answers and visibility, at most
    `github.limit` requests. Answers no installation can serve now are not picked."""
    done = Pass(forgotten=await store.forget_unlinked(session, tenant_id=tenant_id))
    soon = now + REFRESH
    try:
        for due in await store.due_answers(
            session,
            tenant_id=tenant_id,
            now=now,
            soon=soon,
            limit=github.limit,
            waiting=github.cooldowns.waiting(),
        ):
            try:
                await _ask(session, tenant_id, github, due, due.installation_id, now=now, done=done)
            except (httpx.HTTPError, LookupError, ValueError):
                done.failed += 1
                await store.defer_answer(session, tenant_id=tenant_id, due=due, now=now)
        for repo in await store.due_repos(
            session,
            tenant_id=tenant_id,
            now=now,
            soon=soon,
            limit=github.limit,
            waiting=github.cooldowns.waiting(),
        ):
            try:
                reply = await github.get(
                    repo.installation_id, f"/repositories/{repo.repo_id}", etag=repo.etag
                )
            except (httpx.HTTPError, ValueError):
                done.failed += 1
                await store.defer_repo(session, tenant_id=tenant_id, repo_id=repo.repo_id, now=now)
                continue
            visibility = _visibility(reply)
            if reply.status == 304:
                await store.keep_repo_facts(
                    session,
                    tenant_id=tenant_id,
                    repo_id=repo.repo_id,
                    now=now,
                    fresh_until=now + FRESH_FOR,
                )
                done.unchanged += 1
            elif visibility is not None:
                await store.put_repo_facts(
                    session,
                    tenant_id=tenant_id,
                    repo_id=repo.repo_id,
                    visibility=visibility,
                    etag=reply.etag,
                    now=now,
                    fresh_until=now + FRESH_FOR,
                )
                done.written += 1
            else:
                done.failed += 1
                await store.defer_repo(session, tenant_id=tenant_id, repo_id=repo.repo_id, now=now)
    except Stop:
        done.stopped = True
    return done


def _visibility(reply: Reply) -> Visibility | None:
    if reply.status != 200:
        return None
    named = reply.body.get("visibility")
    if named in ("public", "private", "internal"):
        return named
    private = reply.body.get("private")
    return None if not isinstance(private, bool) else "private" if private else "public"


def _http() -> httpx.AsyncClient:
    return httpx.AsyncClient(timeout=20.0, follow_redirects=False)


async def refresh_workspace(
    session: AsyncSession, settings: Settings, tenant_id: uuid.UUID
) -> None:
    """Bring one workspace's cached GitHub access up to date, in the transaction it is given,
    then bring its people's GitHub link ties in line (`github_links.sync_workspace`): last,
    so what that writes is held only until the pass commits. It skips an account rather than
    wait more than `github_links.TIE_WAIT` on a lock. No access to ask about where Daimon
    has no GitHub App."""
    app = settings.github_app
    if app.app_id is not None and app.private_key is not None:
        now = datetime.now(UTC)
        async with _http() as http:
            done = await refresh(session, tenant_id, GitHub(http, app, now=now), now=now)
        _log.info(
            "github_user_access.refresh",
            tenant_id=str(tenant_id),
            written=done.written,
            unchanged=done.unchanged,
            failed=done.failed,
            renamed=done.renamed,
            forgotten=done.forgotten,
            stopped=done.stopped,
        )
    written, skipped = await github_links.sync_workspace(session, tenant_id=tenant_id)
    if written or skipped:
        _log.info(
            "github_user_access.link_ties",
            tenant_id=str(tenant_id),
            written=written,
            skipped=skipped,
        )
