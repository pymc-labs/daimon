"""Per-person GitHub access: the cache of GitHub's answers and the refresh that fills it.

GitHub is faked at the HTTP boundary (`httpx.MockTransport`): installation tokens, account
logins, permission answers with ETags, repository visibility and the rate limits. The fake
records every request, the token's included. Every number, login and repository is made
up.
"""

from __future__ import annotations

import json
import uuid
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta

import httpx
import pytest
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import rsa
from daimon.core import github_user_access
from daimon.core.config import DatabaseSettings, GithubAppSettings, Settings
from daimon.core.github_user_access import FRESH_FOR, PASS_LIMIT, Cooldowns, GitHub, refresh
from daimon.core.stores import external_ids, github_person_identity
from daimon.core.stores import github_user_access as store
from daimon.core.stores.external_ids import ExternalId
from daimon.testing.factories import make_account, make_tenant, make_tenant_github_repo
from pydantic import PostgresDsn, SecretStr
from sqlalchemy.ext.asyncio import AsyncSession

NOW = datetime(2026, 12, 13, 12, 0, tzinfo=UTC)
INSTALLATION = 4401
TOKEN = f"/app/installations/{INSTALLATION}/access_tokens"
SEEN, OTHER, ORPHAN = 6101, 6102, 6103  # ORPHAN: no installation in the workspace sees it
_KEY = rsa.generate_private_key(public_exponent=65537, key_size=2048)
APP = GithubAppSettings(
    app_id="1001",
    private_key=SecretStr(
        _KEY.private_bytes(
            serialization.Encoding.PEM,
            serialization.PrivateFormat.PKCS8,
            serialization.NoEncryption(),
        ).decode()
    ),
)


@dataclass
class FakeGitHub:
    """GitHub as the refresh sees it. `logins`: account number to its login now (an
    unknown number or login is a 404). `access`: (repo, login) to a role; any other known
    login has none. A permission answer names the account its login has now."""

    logins: dict[int, str]
    access: dict[tuple[int, str], str]
    visibility: dict[int, str] = field(default_factory=dict[int, str])
    fail: bool = False
    rate_limited: dict[str, str] | None = None
    """Headers of a rate-limited answer to every request but the token's."""
    token_rate_limited: bool = False
    seen: list[tuple[str, str | None]] = field(default_factory=list[tuple[str, str | None]])

    def __call__(self, request: httpx.Request) -> httpx.Response:
        path = request.url.path
        self.seen.append((path, request.headers.get("If-None-Match")))
        if request.method == "POST":
            assert path == TOKEN
            assert json.loads(request.content) == {"permissions": {"metadata": "read"}}
            if self.token_rate_limited:  # a secondary limit: no deadline given
                return httpx.Response(403, text="You have exceeded a secondary rate limit")
            return httpx.Response(201, json={"token": "installation-token"})
        assert request.headers["Authorization"] == "Bearer installation-token"
        if self.rate_limited is not None:
            return httpx.Response(429, headers=self.rate_limited)
        if self.fail:
            return httpx.Response(502)
        parts = path.strip("/").split("/")
        match parts:
            case ["user", number]:
                login = self.logins.get(int(number))
                if login is None:
                    return httpx.Response(404)
                return httpx.Response(200, json={"id": int(number), "login": login})
            case ["repositories", repo, "collaborators", login, "permission"]:
                user = next((n for n, name in self.logins.items() if name == login), None)
                if user is None:
                    return httpx.Response(404)
                role = self.access.get((int(repo), login), "none")
                body = {"permission": role, "role_name": role, "user": {"id": user}}
                return self._etagged(request, body)
            case ["repositories", repo]:
                return self._etagged(
                    request, {"id": int(repo), "visibility": self.visibility[int(repo)]}
                )
            case _:
                return httpx.Response(404)

    @staticmethod
    def _etagged(request: httpx.Request, body: Mapping[str, object]) -> httpx.Response:
        etag = f'"{abs(hash(json.dumps(body, sort_keys=True)))}"'
        if request.headers.get("If-None-Match") == etag:
            return httpx.Response(304, headers={"ETag": etag})
        return httpx.Response(200, json=body, headers={"ETag": etag})


@dataclass(frozen=True)
class World:
    tenant: uuid.UUID
    ana: uuid.UUID
    ben: uuid.UUID
    cai: uuid.UUID
    dee: uuid.UUID


async def _world(session: AsyncSession) -> World:
    tenant = await make_tenant(session)
    people = [(await make_account(session, tenant=tenant)).id for _ in range(4)]
    ana, ben, cai, dee = people
    # Ana is linked; Ben's link still has his old login; Cai has no link; Dee's GitHub
    # account is gone.
    for account, number, login in (
        (ana, 9001, "ana-gh"),
        (ben, 9002, "ben-old"),
        (dee, 9004, "dee-gh"),
    ):
        await external_ids.link(
            session,
            tenant_id=tenant.id,
            account_id=account,
            tie=ExternalId("github", str(number), "imported", label=login),
        )
    for repo in (SEEN, OTHER):
        await make_tenant_github_repo(
            session,
            tenant_id=tenant.id,
            repo_id=repo,
            full_name=f"example-org/repo-{repo}",
            installation_id=INSTALLATION,
        )
    pairs = [(p, r) for p in people for r in (SEEN, OTHER, ORPHAN)]
    await store.want(session, tenant_id=tenant.id, pairs=pairs, repos=(), now=NOW)
    await session.flush()
    return World(tenant.id, ana, ben, cai, dee)


def _fake() -> FakeGitHub:
    return FakeGitHub(
        # Ben renamed, and his old login is someone else's now; 9004 is gone.
        logins={9001: "ana-gh", 9002: "ben-gh", 9003: "cai-gh", 9999: "ben-old"},
        access={
            (SEEN, "ana-gh"): "maintain",
            (OTHER, "ana-gh"): "triage",
            (SEEN, "ben-gh"): "triage",
            (SEEN, "ben-old"): "admin",
            (SEEN, "cai-gh"): "maintain",
        },
        visibility={SEEN: "private", OTHER: "public"},
    )


def _github(
    fake: Callable[[httpx.Request], httpx.Response],
    *,
    now: datetime,
    limit: int = PASS_LIMIT,
    cooldowns: Cooldowns | None = None,
) -> GitHub:
    http = httpx.AsyncClient(transport=httpx.MockTransport(fake))
    return GitHub(http, APP, now=now, limit=limit, cooldowns=cooldowns or Cooldowns())


def _paths(fake: FakeGitHub) -> list[str]:
    return [path for path, _ in fake.seen]


async def _levels(session: AsyncSession, w: World) -> dict[tuple[str, int], str]:
    numbers = {w.ana: 9001, w.ben: 9002, w.cai: 9003, w.dee: 9004}
    names = {w.ana: "ana", w.ben: "ben", w.cai: "cai", w.dee: "dee"}
    answers, _ = await store.load(
        session, tenant_id=w.tenant, accounts=numbers, repo_ids=(SEEN, OTHER, ORPHAN)
    )
    return {(names[a], r): x.level for (a, r), x in answers.items()}


async def test_a_pass_asks_github_for_each_linked_person_and_follows_a_rename(
    db_session: AsyncSession,
) -> None:
    w = await _world(db_session)
    fake = _fake()
    done = await refresh(db_session, w.tenant, _github(fake, now=NOW), now=NOW)
    assert await _levels(db_session, w) == {
        ("ana", SEEN): "write",
        ("ana", OTHER): "read",
        ("ben", SEEN): "read",
        ("ben", OTHER): "none",
        ("dee", SEEN): "none",
        ("dee", OTHER): "none",
    }, "a gone GitHub account opens nothing; Cai has no link"
    assert done.renamed == 4, "Ben's two, and Dee's two, whose login GitHub no longer knows"
    assert done.forgotten == 3 and done.failed == 0
    assert _paths(fake).count(TOKEN) == 1, "one token a pass"
    assert not any(str(ORPHAN) in path for path in _paths(fake)), "no installation sees it"
    _, facts = await store.load(db_session, tenant_id=w.tenant, accounts={}, repo_ids=(SEEN, OTHER))
    assert {r: f.visibility for r, f in facts.items()} == {SEEN: "private", OTHER: "public"}
    assert not any(etag for _, etag in fake.seen), "nothing held yet, so no ETag sent"


async def test_an_admin_pairing_reaches_the_access_cache(db_session: AsyncSession) -> None:
    w = await _world(db_session)
    await github_person_identity.pair(
        db_session,
        tenant_id=w.tenant,
        account_id=w.cai,
        platform="discord",
        platform_user_id="cai",
        github_user_id=9003,
        login="cai-gh",
        made_by=w.ana,
    )
    await refresh(db_session, w.tenant, _github(_fake(), now=NOW), now=NOW)
    answers, _ = await store.load(
        db_session, tenant_id=w.tenant, accounts={w.cai: 9003}, repo_ids=(SEEN,)
    )
    assert answers[(w.cai, SEEN)].level == "write"


async def test_an_unchanged_answer_is_asked_with_its_etag_and_counts_again(
    db_session: AsyncSession,
) -> None:
    w = await _world(db_session)
    await refresh(db_session, w.tenant, _github(_fake(), now=NOW), now=NOW)
    later = NOW + FRESH_FOR - timedelta(minutes=10)
    again = _fake()
    done = await refresh(db_session, w.tenant, _github(again, now=later), now=later)
    permission_asks = [etag for path, etag in again.seen if path.endswith("/permission")]
    assert permission_asks and all(permission_asks), "every held answer is asked with its ETag"
    assert [path for path, _ in again.seen if path.startswith("/user/")] == ["/user/9004"] * 2, (
        "Dee's gone account is only looked up again"
    )
    asks = [path for path in _paths(again) if not path.startswith(("/user/", "/app/"))]
    assert done.unchanged == len(asks) and done.written == 2
    answers, _ = await store.load(
        db_session, tenant_id=w.tenant, accounts={w.ana: 9001}, repo_ids=(SEEN,)
    )
    assert answers[(w.ana, SEEN)].fresh_until == later + FRESH_FOR


async def test_a_change_on_github_is_written_on_the_next_pass(db_session: AsyncSession) -> None:
    w = await _world(db_session)
    await refresh(db_session, w.tenant, _github(_fake(), now=NOW), now=NOW)
    later = NOW + FRESH_FOR - timedelta(minutes=10)
    changed = _fake()
    changed.access[(SEEN, "ana-gh")] = "read"
    await refresh(db_session, w.tenant, _github(changed, now=later), now=later)
    assert (await _levels(db_session, w))[("ana", SEEN)] == "read"


class Clock:
    def __init__(self) -> None:
        self.now = datetime.now(UTC)

    def __call__(self) -> datetime:
        return self.now


async def test_a_failed_pass_keeps_what_is_held(db_session: AsyncSession) -> None:
    w = await _world(db_session)
    await refresh(db_session, w.tenant, _github(_fake(), now=NOW), now=NOW)
    before = await _levels(db_session, w)
    later = NOW + FRESH_FOR - timedelta(minutes=10)
    broken = _fake()
    broken.fail = True
    done = await refresh(db_session, w.tenant, _github(broken, now=later), now=later)
    assert done.failed > 0 and await _levels(db_session, w) == before


async def test_a_rate_limit_stops_the_pass_and_the_installation_waits_out_its_deadline(
    db_session: AsyncSession,
) -> None:
    w = await _world(db_session)
    await refresh(db_session, w.tenant, _github(_fake(), now=NOW), now=NOW)
    before = await _levels(db_session, w)
    later = NOW + FRESH_FOR - timedelta(minutes=10)
    clock = Clock()
    cooldowns = Cooldowns(clock)
    limited = _fake()
    limited.rate_limited = {"retry-after": "120"}
    done = await refresh(
        db_session, w.tenant, _github(limited, now=later, cooldowns=cooldowns), now=later
    )
    assert done.stopped and len(limited.seen) == 2, "the token, then the first ask"
    assert await _levels(db_session, w) == before
    clock.now += timedelta(seconds=110)
    quiet = _fake()
    done = await refresh(
        db_session, w.tenant, _github(quiet, now=later, cooldowns=cooldowns), now=later
    )
    assert quiet.seen == [] and not done.stopped, "a later pass sends it nothing"
    clock.now += timedelta(seconds=20)
    await refresh(db_session, w.tenant, _github(quiet, now=later, cooldowns=cooldowns), now=later)
    assert _paths(quiet)[0] == TOKEN and len(quiet.seen) > 1, "asked again after the deadline"


async def test_a_rate_limited_token_request_is_one_request_and_a_minutes_wait(
    db_session: AsyncSession,
) -> None:
    w = await _world(db_session)
    clock = Clock()
    cooldowns = Cooldowns(clock)
    fake = _fake()
    fake.token_rate_limited = True
    done = await refresh(db_session, w.tenant, _github(fake, now=NOW, cooldowns=cooldowns), now=NOW)
    assert done.stopped and _paths(fake) == [TOKEN]
    clock.now += timedelta(seconds=55)
    assert cooldowns.waiting() == {INSTALLATION}
    clock.now += timedelta(seconds=10)
    assert cooldowns.waiting() == set()


async def test_a_pass_makes_at_most_its_limit_of_requests(db_session: AsyncSession) -> None:
    w = await _world(db_session)
    fake = _fake()
    done = await refresh(db_session, w.tenant, _github(fake, now=NOW, limit=2), now=NOW)
    assert len(fake.seen) == 2 and fake.seen[0][0] == TOKEN and done.stopped


async def test_work_no_installation_can_serve_never_holds_back_the_rest(
    db_session: AsyncSession,
) -> None:
    w = await _world(db_session)
    unserved = [(w.ana, repo) for repo in range(7001, 7006)]
    earlier = NOW - timedelta(days=1)
    await store.want(
        db_session, tenant_id=w.tenant, pairs=unserved, repos=range(8001, 8006), now=earlier
    )
    fake = _fake()
    await refresh(db_session, w.tenant, _github(fake, now=NOW, limit=4), now=NOW)
    unservable = ("/70", "/80")
    assert len(fake.seen) == 4 and not any(
        u in path for path in _paths(fake) for u in unservable
    ), "the five older answers and five older repositories nobody can serve are passed over"


async def test_a_failed_ask_goes_behind_the_rest(db_session: AsyncSession) -> None:
    w = await _world(db_session)
    broken = _fake()
    broken.fail = True
    soon = NOW + timedelta(minutes=1)  # after every answer was wanted
    first = await refresh(db_session, w.tenant, _github(broken, now=soon, limit=2), now=soon)
    assert first.failed == 1
    later = NOW + timedelta(minutes=2)
    fake = _fake()
    await refresh(db_session, w.tenant, _github(fake, now=later, limit=2), now=later)
    assert _paths(fake)[1] != _paths(broken)[1], "the next one due is asked"


async def test_an_answer_counts_only_for_the_github_account_it_was_asked_about(
    db_session: AsyncSession,
) -> None:
    w = await _world(db_session)
    await refresh(db_session, w.tenant, _github(_fake(), now=NOW), now=NOW)
    answers, _ = await store.load(
        db_session, tenant_id=w.tenant, accounts={w.ana: 9555}, repo_ids=(SEEN,)
    )
    assert answers == {}, "Ana linked another GitHub account since"
    await external_ids.link(
        db_session,
        tenant_id=w.tenant,
        account_id=w.ana,
        tie=ExternalId("github", "9555", "imported", label="ana-new"),
    )
    await external_ids.unlink(db_session, account_id=w.ben, kind="github")
    gone = await store.forget_unlinked(db_session, tenant_id=w.tenant)
    assert gone == 5, "Ana's two old answers; Ben's two and his queued ask"
    assert set(await _levels(db_session, w)) == {("dee", SEEN), ("dee", OTHER)}


async def test_erasure_counts_and_removes_a_persons_answers_and_queue(
    db_session: AsyncSession,
) -> None:
    w = await _world(db_session)
    assert await store.count_for_account(db_session, account_id=w.ana) == 3, "queued"
    await refresh(db_session, w.tenant, _github(_fake(), now=NOW), now=NOW)
    assert await store.count_for_account(db_session, account_id=w.ana) == 3, "2 held, 1 queued"
    assert await store.delete_for_account(db_session, account_id=w.ana) == 3
    assert await store.count_for_account(db_session, account_id=w.ana) == 0
    assert await store.count_for_account(db_session, account_id=w.ben) == 3


async def test_the_scheduler_step_runs_only_with_a_github_app(
    db_session: AsyncSession, monkeypatch: pytest.MonkeyPatch
) -> None:
    w = await _world(db_session)
    fake = _fake()
    monkeypatch.setattr(
        github_user_access,
        "_http",
        lambda: httpx.AsyncClient(transport=httpx.MockTransport(fake)),
    )

    def settings(app: GithubAppSettings) -> Settings:
        url = PostgresDsn("postgresql+asyncpg://u:p@localhost/d")
        return Settings.model_validate({"database": DatabaseSettings(url=url), "github_app": app})

    await github_user_access.refresh_workspace(db_session, settings(GithubAppSettings()), w.tenant)
    assert fake.seen == [], "no GitHub App configured"
    await github_user_access.refresh_workspace(db_session, settings(APP), w.tenant)
    assert (await _levels(db_session, w))[("ana", SEEN)] == "write"
