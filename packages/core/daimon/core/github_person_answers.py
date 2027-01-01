"""Ask GitHub what the asking person's account can reach, when a request needs it."""

from __future__ import annotations

import asyncio
import uuid
from collections.abc import Mapping
from dataclasses import dataclass, replace
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING, Final, Literal, cast

import httpx
import structlog
from daimon.core.features import staged
from daimon.core.github_app_auth import build_app_jwt
from daimon.core.github_person_epoch import (
    has_person_access_epoch,
    lock_person_access_epoch,
    person_access_epoch,
)
from daimon.core.github_rate_limit import is_rate_limit_response
from daimon.core.stores import github_access, github_installation_budget, github_user_access
from daimon.core.stores.github_person_identity import resolve
from daimon.core.stores.github_user_access import DueAnswer, Level, Visibility
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

if TYPE_CHECKING:
    from cryptography.fernet import MultiFernet
    from daimon.core.config import GithubAppSettings, Settings
    from daimon.core.stores.github_person_identity import GitHubIdentity

_log = structlog.get_logger(__name__)
FRESH_FOR: Final = timedelta(minutes=75)
REFRESH: Final = timedelta(minutes=30)
PERSON_WAIT: Final = 10.0
_VISIBILITY_REFRESH: Final = timedelta(minutes=45)
_PAIR_PAUSE: Final = timedelta(seconds=60)
_API: Final = "https://api.github.com"
_HEADERS: Final = {"Accept": "application/vnd.github+json", "X-GitHub-Api-Version": "2022-11-28"}
_SEMAPHORE: Final = asyncio.Semaphore(10)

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
    """The shared installation budget has no room for this request right now."""


@dataclass(frozen=True)
class Reply:
    status: int
    etag: str | None
    body: Mapping[str, object]


@dataclass(frozen=True)
class FillMeasurement:
    """One fill started by this caller, including its answer workload."""

    elapsed_seconds: float
    answers_fetched: int
    answers_refreshed: int
    complete: bool


def access_level(body: Mapping[str, object]) -> Level:
    """A custom role counts at its base GitHub permission."""
    for name in (body.get("role_name"), body.get("permission")):
        if isinstance(name, str) and name in LEVELS:
            return LEVELS[name]
    return "none"


def _number(value: object) -> int | None:
    return value if isinstance(value, int) and not isinstance(value, bool) else None


def _user_id(reply: Reply) -> int | None:
    user = reply.body.get("user")
    return _number(cast(dict[str, object], user).get("id")) if isinstance(user, dict) else None


def _visibility(body: Mapping[str, object]) -> Visibility | None:
    named = body.get("visibility")
    if named in ("public", "private", "internal"):
        return named
    private = body.get("private")
    return None if not isinstance(private, bool) else "private" if private else "public"


class GitHub:
    """One fill's App client. Every HTTP call goes through `_send`."""

    def __init__(
        self,
        http: httpx.AsyncClient,
        sessions: async_sessionmaker[AsyncSession],
        app: GithubAppSettings,
        *,
        background: bool,
        now: datetime,
    ) -> None:
        self._http = http
        self._sessions = sessions
        self._app = app
        self._background = background
        self._now = now
        self._tokens: dict[int, str] = {}
        self._token_lock = asyncio.Lock()

    async def _send(
        self,
        installation_id: int,
        method: str,
        path: str,
        *,
        headers: Mapping[str, str],
        conditional: bool = False,
        json: Mapping[str, object] | None = None,
    ) -> httpx.Response:
        while not await github_installation_budget.admit(
            self._sessions,
            installation_id,
            background=self._background,
            conditional=conditional,
        ):
            if not self._background:
                raise Stop
            retry_at = await github_installation_budget.next_admission(
                self._sessions,
                installation_id,
                background=self._background,
                conditional=conditional,
            )
            if retry_at is None:
                raise Stop
            await asyncio.sleep(max(0.01, (retry_at - datetime.now(UTC)).total_seconds()))
        async with _SEMAPHORE:
            response = await self._http.request(
                method, f"{_API}{path}", headers=dict(headers), json=json
            )
        limited = await is_rate_limit_response(response)
        await github_installation_budget.observe(
            self._sessions, installation_id, response, limited=limited
        )
        if limited:
            raise Stop
        return response

    async def _token(self, installation_id: int, *, conditional: bool) -> str:
        async with self._token_lock:
            if installation_id in self._tokens:
                return self._tokens[installation_id]
            assert self._app.app_id is not None and self._app.private_key is not None
            jwt = build_app_jwt(
                self._app.private_key.get_secret_value(),
                self._app.app_id,
                now=int(self._now.timestamp()),
            )
            response = await self._send(
                installation_id,
                "POST",
                f"/app/installations/{installation_id}/access_tokens",
                headers={**_HEADERS, "Authorization": f"Bearer {jwt}"},
                conditional=conditional,
                json={"permissions": {"metadata": "read"}},
            )
            response.raise_for_status()
            body: object = response.json()
            token = cast(dict[str, object], body).get("token") if isinstance(body, dict) else None
            if not isinstance(token, str):
                raise ValueError("GitHub installation-token response missing token")
            self._tokens[installation_id] = token
            return token

    async def get(self, installation_id: int, path: str, *, etag: str | None = None) -> Reply:
        token = await self._token(installation_id, conditional=etag is not None)
        headers = {**_HEADERS, "Authorization": f"Bearer {token}"}
        if etag:
            headers["If-None-Match"] = etag
        response = await self._send(
            installation_id, "GET", path, headers=headers, conditional=etag is not None
        )
        if response.status_code in (304, 404):
            return Reply(response.status_code, response.headers.get("ETag") or etag, {})
        response.raise_for_status()
        body: object = response.json()
        return Reply(
            response.status_code,
            response.headers.get("ETag"),
            cast(dict[str, object], body) if isinstance(body, dict) else {},
        )


async def _login(github: GitHub, installation_id: int, number: int) -> str | None:
    reply = await github.get(installation_id, f"/user/{number}")
    login = reply.body.get("login") if reply.status == 200 else None
    if reply.status == 200 and _number(reply.body.get("id")) == number and isinstance(login, str):
        return login
    if reply.status == 404:
        return None
    raise LookupError("GitHub named another account for this number")


async def _ask(
    sessions: async_sessionmaker[AsyncSession],
    tenant_id: uuid.UUID,
    github: GitHub,
    due: DueAnswer,
    now: datetime,
) -> Literal["cold", "warm", "absent"]:
    login = due.login or await _login(github, due.installation_id, due.github_user_id)
    etag = due.etag if due.login else None
    for attempt in range(2):
        if login is None:
            async with sessions.begin() as session:
                await github_user_access.put_answer(
                    session,
                    tenant_id=tenant_id,
                    due=due,
                    login=None,
                    level="none",
                    etag=None,
                    now=now,
                    fresh_until=now + FRESH_FOR,
                )
            return "absent"
        reply = await github.get(
            due.installation_id,
            f"/repositories/{due.repo_id}/collaborators/{login}/permission",
            etag=etag,
        )
        if reply.status == 304:
            async with sessions.begin() as session:
                await github_user_access.keep_answer(
                    session, tenant_id=tenant_id, due=due, now=now, fresh_until=now + FRESH_FOR
                )
            return "warm"
        if reply.status == 200 and _user_id(reply) == due.github_user_id:
            async with sessions.begin() as session:
                await github_user_access.put_answer(
                    session,
                    tenant_id=tenant_id,
                    due=due,
                    login=login,
                    level=access_level(reply.body),
                    etag=reply.etag,
                    now=now,
                    fresh_until=now + FRESH_FOR,
                )
            return "cold"
        if attempt == 0:
            login, etag = await _login(github, due.installation_id, due.github_user_id), None
    raise LookupError("the login does not name this GitHub account")


async def _list_visibility(github: GitHub, installation_id: int) -> dict[int, Visibility]:
    visibility: dict[int, Visibility] = {}
    page = 1
    while True:
        reply = await github.get(
            installation_id, f"/installation/repositories?per_page=100&page={page}"
        )
        listed = reply.body.get("repositories")
        if not isinstance(listed, list):
            raise ValueError("GitHub installation listing missing repositories")
        repositories = cast(list[object], listed)
        for item in repositories:
            if isinstance(item, dict):
                repository = cast(dict[str, object], item)
                repo_id = _number(repository.get("id"))
                value = _visibility(repository)
                if repo_id is not None and value is not None:
                    visibility[repo_id] = value
        total = _number(reply.body.get("total_count"))
        if len(repositories) < 100 or total is not None and page * 100 >= total:
            return visibility
        page += 1


type _Pair = tuple[asyncio.AbstractEventLoop, uuid.UUID, uuid.UUID, uuid.UUID | None]
_fills: dict[tuple[_Pair, object], asyncio.Task[FillMeasurement]] = {}
# The pause belongs to the pair's latest observed account, including None.
# A token also keeps an older fill from replacing a newer account's finish.
_active: dict[_Pair, tuple[int | None, object]] = {}
_finished: dict[_Pair, tuple[object, datetime]] = {}
_pair_locks: dict[_Pair, asyncio.Lock] = {}


async def _fill(
    sessions: async_sessionmaker[AsyncSession],
    config: Settings,
    tenant_id: uuid.UUID,
    agent_id: uuid.UUID,
    asker: uuid.UUID | None,
    *,
    identity: GitHubIdentity | None,
    background: bool,
    http: httpx.AsyncClient | None,
    now: datetime,
) -> tuple[int, int, bool]:
    async with sessions.begin() as session:
        rows = await github_access.agent_repository_inventory(
            session, tenant_id=tenant_id, agent_id=agent_id
        )
        installations = {repo.repo_id: repo.installation_id for _, repo in rows}
        due = (
            await github_user_access.due_for(
                session,
                tenant_id=tenant_id,
                account_id=asker,
                github_user_id=identity.github_user_id,
                login=identity.login,
                repo_installations=installations,
                soon=now + REFRESH,
            )
            if asker is not None and identity is not None and identity.status == "active"
            else []
        )
        _, facts = await github_user_access.load(
            session, tenant_id=tenant_id, accounts={}, repo_ids=set(installations)
        )
        visibility_due = {
            installation_id
            for repo_id, installation_id in installations.items()
            if repo_id not in facts or facts[repo_id].checked_at <= now - _VISIBILITY_REFRESH
        }
    owned = http is None
    client = http or httpx.AsyncClient(timeout=20.0, follow_redirects=False)
    answers_fetched = 0
    answers_refreshed = 0
    complete = True
    try:
        github = GitHub(client, sessions, config.github_app, background=background, now=now)
        for installation_id in sorted(visibility_due):
            try:
                listed = await _list_visibility(github, installation_id)
                async with sessions.begin() as session:
                    await github_user_access.put_visibility(
                        session,
                        tenant_id=tenant_id,
                        visibility=listed,
                        now=now,
                        fresh_until=now + FRESH_FOR,
                    )
            except (Stop, httpx.HTTPError, LookupError, ValueError):
                complete = False
                _log.warning(
                    "github_person.visibility_unavailable", installation_id=installation_id
                )
        queue: asyncio.Queue[DueAnswer] = asyncio.Queue()
        for item in due:
            queue.put_nowait(item)

        async def worker() -> None:
            nonlocal answers_fetched, answers_refreshed, complete
            while not queue.empty():
                item = queue.get_nowait()
                try:
                    kind = await _ask(sessions, tenant_id, github, item, now)
                    answers_fetched += kind == "cold"
                    answers_refreshed += kind == "warm"
                except Stop:
                    complete = False
                    continue
                except (httpx.HTTPError, LookupError, ValueError):
                    complete = False
                    _log.warning("github_person.answer_unavailable", repo_id=item.repo_id)
                finally:
                    queue.task_done()

        await asyncio.gather(*(worker() for _ in range(min(10, len(due)))))
        return answers_fetched, answers_refreshed, complete
    finally:
        if owned:
            await client.aclose()


async def ensure(
    sessions: async_sessionmaker[AsyncSession] | None,
    config: Settings | None,
    fernet: MultiFernet | None,
    tenant_id: uuid.UUID,
    agent_id: uuid.UUID,
    asker: github_access.Asker | None,
    *,
    mode: Literal["off", "shadow", "on"],
    wait: float | None = PERSON_WAIT,
    background: bool = False,
    http: httpx.AsyncClient | None = None,
    now: datetime | None = None,
) -> FillMeasurement | None:
    """Join one fill per person and agent; let it finish after a caller's wait expires.

    A fill that fails is an incomplete one, for the callers that joined it as for later ones.
    """
    del fernet
    if mode == "off" or sessions is None or config is None:
        return
    if config.github_app.app_id is None or config.github_app.private_key is None:
        return
    account = asker if isinstance(asker, uuid.UUID) else None
    pair = (asyncio.get_running_loop(), tenant_id, agent_id, account)
    pair_lock = _pair_locks.setdefault(pair, asyncio.Lock())
    async with pair_lock:
        async with sessions() as session:
            identity = await resolve(session, account_id=account) if account is not None else None
        active_user_id = (
            identity.github_user_id
            if identity is not None and identity.status == "active"
            else None
        )
        current = _active.get(pair)
        if current is None or current[0] != active_user_id:
            # A change in either direction invalidates the pause and the fill to join.
            current = (active_user_id, object())
            _active[pair] = current
            _finished.pop(pair, None)
        token = current[1]
        key = (pair, token)
        task = _fills.get(key)
        started_here = task is None
        instant = now or datetime.now(UTC)
        ended = _finished.get(pair)
        if (
            task is None
            and ended is not None
            and ended[0] is token
            and instant - ended[1] < _PAIR_PAUSE
        ):
            return
        if task is None:
            started = asyncio.get_running_loop().time()

            async def run_fill() -> FillMeasurement:
                try:
                    answers_fetched, answers_refreshed, complete = await _fill(
                        sessions,
                        config,
                        tenant_id,
                        agent_id,
                        account,
                        identity=identity,
                        background=background,
                        http=http,
                        now=instant,
                    )
                    return FillMeasurement(
                        elapsed_seconds=asyncio.get_running_loop().time() - started,
                        answers_fetched=answers_fetched,
                        answers_refreshed=answers_refreshed,
                        complete=complete,
                    )
                except Exception as error:
                    _log.exception(
                        "github_person.fill_failed",
                        tenant_id=str(tenant_id),
                        agent_id=str(agent_id),
                        error_type=type(error).__name__,
                    )
                    return FillMeasurement(
                        elapsed_seconds=asyncio.get_running_loop().time() - started,
                        answers_fetched=0,
                        answers_refreshed=0,
                        complete=False,
                    )
                finally:
                    async with pair_lock:
                        if _active.get(pair) == current:
                            _finished[pair] = (
                                token,
                                instant
                                + timedelta(seconds=asyncio.get_running_loop().time() - started),
                            )
                        _fills.pop(key, None)

            task = asyncio.create_task(run_fill())
            _fills[key] = task
    try:
        if wait is None:
            result = await asyncio.shield(task)
        else:
            result = await asyncio.wait_for(asyncio.shield(task), wait)
        return result if started_here else None
    except TimeoutError:
        return


async def reach_for_request(
    sessions: async_sessionmaker[AsyncSession],
    config: Settings,
    fernet: MultiFernet | None,
    tenant_id: uuid.UUID,
    agent_id: uuid.UUID,
    asker: github_access.Asker,
    wait: float | None = PERSON_WAIT,
    *,
    evaluate: Literal["live", "on"] = "live",
    http: httpx.AsyncClient | None = None,
) -> github_access.RequestReach:
    """Ask GitHub, then read access and sync the switch mark in one transaction."""
    async with sessions.begin() as session:
        mode = await staged.github_person_mode(session, tenant_id, agent_id)
    await ensure(
        sessions,
        config,
        fernet,
        tenant_id,
        agent_id,
        asker,
        mode=mode if evaluate == "live" else "on",
        wait=wait,
        http=http,
    )
    async with sessions.begin() as session:
        # Off with no mark is a read-only path. A newly On mode is checked again
        # under the lock before the mark is written.
        current_mode = await staged.github_person_mode(session, tenant_id, agent_id)
        existing = await has_person_access_epoch(session, tenant_id, agent_id)
        locked = current_mode == "on" or existing
        if locked:
            await lock_person_access_epoch(session, tenant_id, agent_id)
        reach = await github_access.request_repositories(
            session, tenant_id=tenant_id, agent_id=agent_id, asker=asker, evaluate=evaluate
        )
        if reach.mode == "on" and not locked:
            await lock_person_access_epoch(session, tenant_id, agent_id)
            reach = await github_access.request_repositories(
                session, tenant_id=tenant_id, agent_id=agent_id, asker=asker, evaluate=evaluate
            )
            locked = True
        epoch = (
            await person_access_epoch(session, tenant_id, agent_id, reach.mode) if locked else None
        )
        return replace(reach, epoch=epoch)
