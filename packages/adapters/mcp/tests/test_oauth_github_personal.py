"""A personal GitHub link needs a matching chat identity and browser."""

from __future__ import annotations

import asyncio
import uuid
from collections.abc import AsyncIterator, Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any
from urllib.parse import parse_qs, urlparse

import httpx
import pytest
import pytest_asyncio
import structlog
from cryptography.fernet import Fernet, MultiFernet
from daimon.adapters.mcp import oauth_github_personal
from daimon.adapters.mcp.oauth_github_personal import build_personal_link_routes
from daimon.core import purge
from daimon.core.config import (
    AnthropicSettings,
    CryptoSettings,
    DatabaseSettings,
    GithubAppSettings,
    HubSettings,
    McpSettings,
    Settings,
)
from daimon.core.github_credentials import build_multifernet, encrypt_token
from daimon.core.purge import purge_account
from daimon.core.stores import accounts as accounts_store
from daimon.core.stores import external_ids, github_links, security_audit
from daimon.core.stores.github_links import account_link_status, unlink_verified_identity
from daimon.core.stores.github_personal_links import digest, get_intent, mint_link
from daimon.testing.db import LOSES_DEADLOCKS, OUTWAITS_DEADLOCKS, sibling_nullpool_engine
from daimon.testing.factories import make_account, make_platform_principal, make_tenant
from pydantic import HttpUrl, PostgresDsn, SecretStr
from sqlalchemy import func, select, text
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker
from starlette.applications import Starlette
from starlette.routing import Route


def _settings(key: str) -> Settings:
    return Settings(
        database=DatabaseSettings(url=PostgresDsn("postgresql+asyncpg://u:p@h/d")),
        anthropic=AnthropicSettings(api_key=SecretStr("sk-test")),
        mcp=McpSettings(jwt_secret=SecretStr("a" * 32), public_url=HttpUrl("https://mcp.test/mcp")),
        crypto=CryptoSettings(keys=(SecretStr(key),)),
        github_app=GithubAppSettings(
            app_id="42",
            app_slug="sample-app",
            private_key=SecretStr("pem"),
            client_id="github-client",
            client_secret=SecretStr("github-secret"),
        ),
        hub=HubSettings(
            discord_client_id="discord-client",
            discord_client_secret=SecretStr("discord-secret"),
        ),
    )


@pytest.mark.asyncio
async def test_personal_link_verifies_browser_and_discord_user(
    committing_sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    key = Fernet.generate_key().decode()
    settings = _settings(key)
    async with committing_sessionmaker.begin() as session:
        tenant = await make_tenant(session, platform="discord", workspace_id="123")
        account = await make_account(session, tenant=tenant)
        await make_platform_principal(
            session,
            platform="discord",
            external_id="456",
            tenant=tenant,
            account=account,
        )
        second_tenant = await make_tenant(session, platform="discord", workspace_id="999")
        second_account = await make_account(session, tenant=second_tenant)
        await make_platform_principal(
            session,
            platform="discord",
            external_id="456",
            tenant=second_tenant,
            account=second_account,
        )
        link = await mint_link(
            session,
            tenant_id=tenant.id,
            account_id=account.id,
            platform="discord",
            platform_user_id="456",
            root_url="https://mcp.test",
        )
    actual_discord_user = "789"

    def api(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/api/oauth2/token":
            return httpx.Response(200, json={"access_token": "discord-access"})
        if request.url.path == "/api/users/@me":
            return httpx.Response(200, json={"id": actual_discord_user})
        if request.url.path == "/login/oauth/access_token":
            assert parse_qs(request.content.decode())["code_verifier"][0]
            return httpx.Response(
                200,
                json={
                    "access_token": "github-access",
                    "refresh_token": "github-refresh",
                    "expires_in": 28800,
                    "refresh_token_expires_in": 15897600,
                },
            )
        if request.url.path == "/user":
            return httpx.Response(200, json={"id": 17, "login": "carlos"})
        raise AssertionError(f"unexpected API call {request.url}")

    def factory() -> httpx.AsyncClient:
        return httpx.AsyncClient(transport=httpx.MockTransport(api))

    start, platform_callback, github_callback = build_personal_link_routes(
        settings=settings,
        sessionmaker=committing_sessionmaker,
        fernet=build_multifernet((key,)),
        client_factory=factory,
    )
    app = Starlette(
        routes=[
            Route("/oauth/github/link/platform-callback", platform_callback),
            Route("/oauth/github/link/{token}", start),
            Route("/oauth/github/callback", github_callback),
        ]
    )
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="https://mcp.test"
    ) as browser:
        opened = await browser.get(link)
        assert opened.status_code == 307
        assert urlparse(opened.headers["location"]).hostname == "discord.com"
        platform_state = parse_qs(urlparse(opened.headers["location"]).query)["state"][0]
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="https://mcp.test"
        ) as forwarded:
            refused = await forwarded.get(
                "/oauth/github/link/platform-callback",
                params={"state": platform_state, "code": "discord-code"},
            )
            assert refused.status_code == 400
        wrong_person = await browser.get(
            "/oauth/github/link/platform-callback",
            params={"state": platform_state, "code": "discord-code"},
        )
        assert wrong_person.status_code == 403
        actual_discord_user = "456"
        verified = await browser.get(
            "/oauth/github/link/platform-callback",
            params={"state": platform_state, "code": "discord-code"},
        )
        assert verified.status_code == 307
        github_state = parse_qs(urlparse(verified.headers["location"]).query)["state"][0]
        linked = await browser.get(
            "/oauth/github/callback", params={"state": github_state, "code": "github-code"}
        )
        assert linked.status_code == 200
        assert "Linked as @carlos." in linked.text
        repeated = await browser.get(
            "/oauth/github/callback", params={"state": github_state, "code": "github-code"}
        )
        assert repeated.status_code == 400
        async with committing_sessionmaker.begin() as session:
            expiring = await mint_link(
                session,
                tenant_id=tenant.id,
                account_id=account.id,
                platform="discord",
                platform_user_id="456",
                root_url="https://mcp.test",
            )
            old = await get_intent(
                session,
                token_hash=digest(expiring.rsplit("/", 1)[-1]),
                include_expired=True,
            )
            assert old is not None
            old.expires_at = datetime.now(UTC) - timedelta(seconds=1)
        expired = await browser.get(expiring)
        assert "This link expired. Ask again in chat." in expired.text
        assert "Get a new link" not in expired.text
    async with committing_sessionmaker() as session:
        assert await account_link_status(session, account_id=account.id) == "carlos"
        assert await account_link_status(session, account_id=second_account.id) == "carlos"
    async with committing_sessionmaker.begin() as session:
        assert (
            await unlink_verified_identity(
                session,
                tenant_id=tenant.id,
                platform="discord",
                platform_user_id="456",
                account_id=account.id,
            )
            == 2
        )
    async with committing_sessionmaker() as session:
        assert await account_link_status(session, account_id=account.id) is None
        assert await account_link_status(session, account_id=second_account.id) is None


@pytest.mark.asyncio
async def test_personal_link_signs_in_with_slack_before_github(
    committing_sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    key = Fernet.generate_key().decode()
    settings = Settings(
        database=DatabaseSettings(url=PostgresDsn("postgresql+asyncpg://u:p@h/d")),
        anthropic=AnthropicSettings(api_key=SecretStr("sk-test")),
        mcp=McpSettings(jwt_secret=SecretStr("a" * 32), public_url=HttpUrl("https://mcp.test/mcp")),
        crypto=CryptoSettings(keys=(SecretStr(key),)),
        github_app=GithubAppSettings(
            app_id="42",
            app_slug="sample-app",
            private_key=SecretStr("pem"),
            client_id="github-client",
            client_secret=SecretStr("github-secret"),
        ),
        hub=HubSettings(slack_client_id="slack-client", slack_client_secret=SecretStr("secret")),
    )
    async with committing_sessionmaker.begin() as session:
        tenant = await make_tenant(session, platform="slack", workspace_id="T123")
        account = await make_account(session, tenant=tenant)
        await make_platform_principal(
            session, platform="slack", external_id="U456", tenant=tenant, account=account
        )
        link = await mint_link(
            session,
            tenant_id=tenant.id,
            account_id=account.id,
            platform="slack",
            platform_user_id="U456",
            root_url="https://mcp.test",
        )

    def api(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/api/openid.connect.token":
            return httpx.Response(200, json={"ok": True, "access_token": "slack-access"})
        if request.url.path == "/api/openid.connect.userInfo":
            return httpx.Response(
                200,
                json={
                    "ok": True,
                    "https://slack.com/user_id": "U456",
                    "https://slack.com/team_id": "T123",
                },
            )
        if request.url.path == "/login/oauth/access_token":
            return httpx.Response(
                200,
                json={
                    "access_token": "github-access",
                    "refresh_token": "github-refresh",
                    "expires_in": 28800,
                    "refresh_token_expires_in": 15897600,
                },
            )
        if request.url.path == "/user":
            return httpx.Response(200, json={"id": 17, "login": "carlos"})
        raise AssertionError(f"unexpected API call {request.url}")

    start, platform_callback, github_callback = build_personal_link_routes(
        settings=settings,
        sessionmaker=committing_sessionmaker,
        fernet=build_multifernet((key,)),
        client_factory=lambda: httpx.AsyncClient(transport=httpx.MockTransport(api)),
    )
    app = Starlette(
        routes=[
            Route("/oauth/github/link/platform-callback", platform_callback),
            Route("/oauth/github/link/{token}", start),
            Route("/oauth/github/callback", github_callback),
        ]
    )
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="https://mcp.test"
    ) as browser:
        opened = await browser.get(link)
        assert opened.status_code == 307
        assert urlparse(opened.headers["location"]).hostname == "slack.com"
        assert parse_qs(urlparse(opened.headers["location"]).query)["team"] == ["T123"]
        platform_state = parse_qs(urlparse(opened.headers["location"]).query)["state"][0]
        verified = await browser.get(
            "/oauth/github/link/platform-callback",
            params={"state": platform_state, "code": "slack-code"},
        )
        assert verified.status_code == 307
        assert urlparse(verified.headers["location"]).hostname == "github.com"
        github_state = parse_qs(urlparse(verified.headers["location"]).query)["state"][0]
        linked = await browser.get(
            "/oauth/github/callback", params={"state": github_state, "code": "github-code"}
        )
        assert linked.status_code == 200
        assert "Linked as @carlos." in linked.text
    async with committing_sessionmaker() as session:
        assert await account_link_status(session, account_id=account.id) == "carlos"


@pytest.mark.asyncio
async def test_the_callback_and_an_erasure_wait_only_on_what_they_always_did(
    committing_sessionmaker: async_sessionmaker[AsyncSession],
    db_nullpool_engine: AsyncEngine,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Switches Off. The callback has locked its invitation and saved the link when the
    person's erasure starts: the erasure waits only on rows the callback always locked, and
    the callback holds no lock on the identity home or the refresh lock. The callback then
    answers 200 with the link saved, and the erasure removes it with the account."""
    key = Fernet.generate_key().decode()
    fernet = build_multifernet((key,))
    settings = _settings(key)
    others = async_sessionmaker(db_nullpool_engine, expire_on_commit=False)
    account = await _waiting_for_github(committing_sessionmaker, fernet)
    saved, finish = asyncio.Event(), asyncio.Event()
    callback_pid: list[int] = []
    real_append = security_audit.append_event

    async def pause_then_append(session: AsyncSession, **kwargs: Any) -> Any:
        callback_pid.append(await session.scalar(select(func.pg_backend_pid())) or 0)
        saved.set()
        await finish.wait()
        return await real_append(session, **kwargs)

    monkeypatch.setattr(oauth_github_personal, "append_event", pause_then_append)
    _, _, github_callback = build_personal_link_routes(
        settings=settings,
        sessionmaker=committing_sessionmaker,
        fernet=fernet,
        client_factory=lambda: httpx.AsyncClient(transport=httpx.MockTransport(_github_api)),
    )
    app = Starlette(routes=[Route("/oauth/github/callback", github_callback)])
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app),
        base_url="https://mcp.test",
        cookies={"daimon_gh_personal": "cookie"},
    ) as browser:
        callback = asyncio.create_task(
            browser.get(
                "/oauth/github/callback", params={"state": "link_state", "code": "github-code"}
            )
        )
        erasure: asyncio.Task[Any] | None = None
        try:
            async with asyncio.timeout(20):
                await saved.wait()
                [pid] = callback_pid
                async with others() as probe:
                    held = set(
                        await probe.scalars(
                            text(
                                "SELECT DISTINCT coalesce(relation::regclass::text, locktype)"
                                " FROM pg_locks WHERE pid = :pid"
                            ),
                            {"pid": pid},
                        )
                    )
                    assert "account_external_ids" not in held and "advisory" not in held, held
                    erasure = asyncio.create_task(purge_account(sm=others, account_id=account))
                    waits: set[str] = set()
                    while not erasure.done() and not (waits := await _waits(probe, pid)):
                        await asyncio.sleep(0.005)
                    assert waits - {"transactionid"} <= _CALLBACK_LOCKS, waits
                finish.set()
                answer = await callback
                await erasure
        finally:
            finish.set()
            for task in (callback, erasure):
                if task is not None and not task.done():
                    task.cancel()
    assert answer.status_code == 200 and "Linked as @carlos." in answer.text
    report = erasure.result() if erasure is not None else None
    assert report is not None and report.db.github_user_links == 1, (
        "the link was saved, then erased with the account"
    )
    async with committing_sessionmaker() as session:
        assert await account_link_status(session, account_id=account) is None


async def _waiting_for_github(
    sessions: async_sessionmaker[AsyncSession], fernet: MultiFernet, *states: str
) -> uuid.UUID:
    """A person with one invitation gone to GitHub per state (`link_state` by default), all
    from the browser whose cookie is `cookie`; returns their account."""
    async with sessions.begin() as session:
        tenant = await make_tenant(session, platform="discord", workspace_id="123")
        account = await make_account(session, tenant=tenant)
        await make_platform_principal(
            session, platform="discord", external_id="456", tenant=tenant, account=account
        )
        for state in states or ("link_state",):
            link = await mint_link(
                session,
                tenant_id=tenant.id,
                account_id=account.id,
                platform="discord",
                platform_user_id="456",
                root_url="https://mcp.test",
            )
            intent = await get_intent(session, token_hash=digest(link.rsplit("/", 1)[-1]))
            assert intent is not None
            intent.github_state = state
            intent.browser_cookie_hash = digest("cookie")
            intent.encrypted_verifier = encrypt_token(fernet, "verifier")
            intent.phase = "github"
    return account.id


#: The GitHub account each authorization code signs in as.
_GITHUB_USERS = {"github-code": (17, "carlos"), "other-code": (18, "dana")}


def _github_api(request: httpx.Request) -> httpx.Response:
    if request.url.path == "/login/oauth/access_token":
        [code] = parse_qs(request.content.decode())["code"]
        return httpx.Response(
            200,
            json={
                "access_token": f"access-{code}",
                "refresh_token": "github-refresh",
                "expires_in": 28800,
                "refresh_token_expires_in": 15897600,
            },
        )
    number, login = _GITHUB_USERS[request.headers["Authorization"].removeprefix("Bearer access-")]
    return httpx.Response(200, json={"id": number, "login": login})


def _browser(
    sessions: async_sessionmaker[AsyncSession], key: str, fernet: MultiFernet
) -> httpx.AsyncClient:
    """A browser with the `cookie` cookie, on the real callback route."""
    _, _, github_callback = build_personal_link_routes(
        settings=_settings(key),
        sessionmaker=sessions,
        fernet=fernet,
        client_factory=lambda: httpx.AsyncClient(transport=httpx.MockTransport(_github_api)),
    )
    app = Starlette(routes=[Route("/oauth/github/callback", github_callback)])
    return httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app, raise_app_exceptions=False),
        base_url="https://mcp.test",
        cookies={"daimon_gh_personal": "cookie"},
    )


async def _back_from_github(browser: httpx.AsyncClient, state: str, code: str) -> httpx.Response:
    return await browser.get("/oauth/github/callback", params={"state": state, "code": code})


async def _sign_in_as_dana(sessions: async_sessionmaker[AsyncSession], account: uuid.UUID) -> None:
    """Link the person to GitHub account 18 with its identity tie, as the migration left
    every link made before it."""
    async with sessions.begin() as session:
        await github_links.save_verified_link(
            session,
            intent_account_id=account,
            platform="discord",
            platform_user_id="456",
            github_user_id=18,
            login="dana",
            access_token="a",
            refresh_token="r",
            expires_in=3600,
            refresh_expires_in=86400,
            fernet=build_multifernet((Fernet.generate_key().decode(),)),
        )
        await external_ids.sync_github_identities(session, account_ids=[account])


@dataclass
class _Sides:
    """Sessions for the side that loses a deadlock and for the side that outwaits it.
    Postgres looks for a ring once, `deadlock_timeout` after a transaction starts to wait,
    so which side loses depends on timing and both happen; each test fixes it by giving
    the side whose wait closes the ring a 50 ms look and the other a minute."""

    loses: async_sessionmaker[AsyncSession]
    outwaits: async_sessionmaker[AsyncSession]


@pytest_asyncio.fixture
async def sides(db_nullpool_engine: AsyncEngine) -> AsyncIterator[_Sides]:
    engines = [
        sibling_nullpool_engine(db_nullpool_engine, settings=settings)
        for settings in (LOSES_DEADLOCKS, OUTWAITS_DEADLOCKS)
    ]
    yield _Sides(*(async_sessionmaker(e, expire_on_commit=False) for e in engines))
    for engine in engines:
        await engine.dispose()


@pytest.fixture
def no_pauses(monkeypatch: pytest.MonkeyPatch) -> None:
    """Retries start again at once."""
    monkeypatch.setattr(oauth_github_personal, "CALLBACK_RETRY_PAUSE", (0.0, 0.0))
    monkeypatch.setattr(purge, "PURGE_RETRY_PAUSE", (0.0, 0.0))


def _retries(logs: Sequence[Mapping[str, Any]]) -> list[str]:
    return [e["event"] for e in logs if e["event"].endswith("_retry")]


@pytest.mark.asyncio
@pytest.mark.usefixtures("no_pauses")
async def test_a_callback_that_loses_to_an_erasure_finds_its_link_expired(
    committing_sessionmaker: async_sessionmaker[AsyncSession],
    sides: _Sides,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """GitHub has answered and the callback has locked its invitation, but not yet saved
    the link, when the person's erasure starts. Erasure deletes the account row and its
    cascade waits on the invitation; the callback then inserts the account's link, whose
    foreign key waits on that account row, and the ring closes. When the callback loses
    (40P01), it runs again, finds its invitation erased with the account and says so, with
    the next step, instead of an error page."""
    key = Fernet.generate_key().decode()
    fernet = build_multifernet((key,))
    account = await _waiting_for_github(committing_sessionmaker, fernet)
    locked, go = asyncio.Event(), asyncio.Event()
    callback_pid: list[int] = []
    real_verified = github_links.verified_platform_account

    async def pause_then_verify(session: AsyncSession, **kwargs: Any) -> bool:
        if not locked.is_set():
            callback_pid.append(await session.scalar(select(func.pg_backend_pid())) or 0)
            locked.set()  # the invitation is locked; nothing else is yet
            await go.wait()
        return await real_verified(session, **kwargs)

    monkeypatch.setattr(oauth_github_personal, "verified_platform_account", pause_then_verify)
    async with _browser(sides.loses, key, fernet) as browser, sides.outwaits() as probe:
        callback = asyncio.create_task(_back_from_github(browser, "link_state", "github-code"))
        erasure: asyncio.Task[Any] | None = None
        try:
            with structlog.testing.capture_logs() as logs:
                async with asyncio.timeout(20):
                    await locked.wait()
                    [pid] = callback_pid
                    erasure = asyncio.create_task(
                        purge_account(sm=sides.outwaits, account_id=account)
                    )
                    waits: set[str] = set()
                    while not erasure.done() and not (waits := await _waits(probe, pid)):
                        await asyncio.sleep(0.005)
                    assert waits - {"transactionid"} == {"github_personal_link_intents"}, waits
                    go.set()
                    answer = await callback
                    report = await erasure
        finally:
            go.set()
            for task in (callback, erasure):
                if task is not None and not task.done():
                    task.cancel()
    assert answer.status_code == 400 and "This link expired. Ask again in chat." in answer.text
    assert _retries(logs) == ["github_link.callback_retry"]
    assert report.db.github_user_links == 0, "the link was never saved"
    async with committing_sessionmaker() as session:
        assert await account_link_status(session, account_id=account) is None


@pytest.mark.asyncio
@pytest.mark.usefixtures("no_pauses")
async def test_an_erasure_that_loses_to_a_re_link_runs_again(
    committing_sessionmaker: async_sessionmaker[AsyncSession],
    sides: _Sides,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The other side losing. The person, linked to one GitHub account with its identity
    tie, signs in as another while their erasure has deleted the tie and not yet the
    account. The callback's unlink waits on the tie; erasure's account delete then waits
    on the callback's rows, and the ring closes. When erasure loses (40P01), it runs again
    once the callback has committed and erases the new link with the account; the page
    says "Linked"."""
    key = Fernet.generate_key().decode()
    fernet = build_multifernet((key,))
    account = await _waiting_for_github(committing_sessionmaker, fernet)
    await _sign_in_as_dana(committing_sessionmaker, account)
    erasing, go = asyncio.Event(), asyncio.Event()
    erasure_pid: list[int] = []
    real_delete = accounts_store.delete_account

    async def pause_then_delete(session: AsyncSession, **kwargs: Any) -> int:
        if not erasing.is_set():
            erasure_pid.append(await session.scalar(select(func.pg_backend_pid())) or 0)
            erasing.set()  # the tie and the cached answers are deleted, the account not yet
            await go.wait()
        return await real_delete(session, **kwargs)

    monkeypatch.setattr(accounts_store, "delete_account", pause_then_delete)
    async with _browser(sides.outwaits, key, fernet) as browser, sides.outwaits() as probe:
        erasure = asyncio.create_task(purge_account(sm=sides.loses, account_id=account))
        callback: asyncio.Task[Any] | None = None
        try:
            with structlog.testing.capture_logs() as logs:
                async with asyncio.timeout(20):
                    await erasing.wait()
                    [pid] = erasure_pid
                    callback = asyncio.create_task(
                        _back_from_github(browser, "link_state", "github-code")
                    )
                    while not callback.done() and not await _waits(probe, pid):
                        await asyncio.sleep(0.005)
                    go.set()
                    answer = await callback
                    report = await erasure
        finally:
            go.set()
            for task in (callback, erasure):
                if task is not None and not task.done():
                    task.cancel()
    assert answer.status_code == 200 and "Linked as @carlos." in answer.text
    assert _retries(logs) == ["purge.account_retry"]
    assert report.db.github_user_links == 1, "the retry erased the link the callback saved"
    async with committing_sessionmaker() as session:
        assert await account_link_status(session, account_id=account) is None


@pytest.mark.asyncio
@pytest.mark.usefixtures("no_pauses")
async def test_two_sign_ins_of_one_person_at_once_both_end_cleanly(
    committing_sessionmaker: async_sessionmaker[AsyncSession],
    sides: _Sides,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The person, linked to GitHub account 18, finishes two sign-ins at the same moment:
    one as 18 again and one as 17. The sign-in as 17 holds the account's link and, to
    re-link it, waits on 18's row; the sign-in as 18 holds that row and asks for the link,
    and the ring closes. The one that loses (40P01, here the sign-in as 18) runs again once
    the other has committed. Both pages say "Linked"; the account ends linked to the
    sign-in that finished last."""
    key = Fernet.generate_key().decode()
    fernet = build_multifernet((key,))
    account = await _waiting_for_github(committing_sessionmaker, fernet, "link_a", "link_b")
    await _sign_in_as_dana(committing_sessionmaker, account)
    again, go = asyncio.Event(), asyncio.Event()
    again_pid: list[int] = []
    real_save = github_links.save_verified_link

    async def save(session: AsyncSession, **kwargs: Any) -> None:
        if kwargs["github_user_id"] == 18 and not again.is_set():
            real_get = session.get

            async def get(entity: Any, ident: Any, **options: Any) -> Any:
                if not options.get("with_for_update") and not again.is_set():
                    # The account read: holds 18's row, before any account link.
                    again_pid.append(await session.scalar(select(func.pg_backend_pid())) or 0)
                    again.set()
                    await go.wait()
                return await real_get(entity, ident, **options)

            setattr(session, "get", get)  # noqa: B010
        await real_save(session, **kwargs)

    monkeypatch.setattr(oauth_github_personal, "save_verified_link", save)
    async with (
        _browser(sides.loses, key, fernet) as same_tab,
        _browser(sides.outwaits, key, fernet) as other_tab,
        sides.outwaits() as probe,
    ):
        tabs: list[asyncio.Task[Any]] = []
        try:
            with structlog.testing.capture_logs() as logs:
                async with asyncio.timeout(20):
                    tabs.append(
                        asyncio.create_task(_back_from_github(same_tab, "link_b", "other-code"))
                    )
                    await again.wait()
                    tabs.append(
                        asyncio.create_task(_back_from_github(other_tab, "link_a", "github-code"))
                    )
                    while not tabs[1].done() and not await _waits(probe, again_pid[0]):
                        await asyncio.sleep(0.005)
                    go.set()
                    same, other = await asyncio.gather(*tabs)
        finally:
            go.set()
            for task in tabs:
                task.cancel()
    assert same.status_code == 200 and "Linked as @dana." in same.text
    assert other.status_code == 200 and "Linked as @carlos." in other.text
    assert _retries(logs) == ["github_link.callback_retry"]
    async with committing_sessionmaker() as session:
        assert await account_link_status(session, account_id=account) == "dana"


class _Refused(Exception):
    """A driver error carrying a Postgres code, as asyncpg's do."""

    def __init__(self, sqlstate: str) -> None:
        super().__init__(f"refused with {sqlstate}")
        self.sqlstate = sqlstate


@pytest.mark.asyncio
@pytest.mark.usefixtures("no_pauses")
@pytest.mark.parametrize(("code", "tries"), [("40P01", 3), ("23505", 1)])
async def test_a_link_the_database_will_not_save_offers_a_fresh_sign_in(
    committing_sessionmaker: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
    code: str,
    tries: int,
) -> None:
    """A deadlock lost on every attempt, or any other database error, after GitHub's code
    is spent: the page says the link was not made and offers a new sign-in, never a bare
    500. A lost deadlock runs the transaction again first; another error does not."""
    key = Fernet.generate_key().decode()
    fernet = build_multifernet((key,))
    await _waiting_for_github(committing_sessionmaker, fernet)
    calls: list[int] = []

    async def refuse(session: AsyncSession, **kwargs: Any) -> None:
        calls.append(1)
        raise DBAPIError("INSERT", None, _Refused(code))

    monkeypatch.setattr(oauth_github_personal, "save_verified_link", refuse)
    with structlog.testing.capture_logs() as logs:
        async with _browser(committing_sessionmaker, key, fernet) as browser:
            answer = await _back_from_github(browser, "link_state", "github-code")
    assert answer.status_code == 503 and "GitHub wasn&#x27;t linked." in answer.text
    assert ">Try again</a>" in answer.text and 'href="https://mcp.test/' in answer.text
    assert len(calls) == tries
    assert len([e for e in logs if e["event"] == "github_link.callback_retry"]) == tries - 1


#: The rows the callback locked before this change: its invitation, the GitHub account's
#: sign-in and the account links it writes, and the account they name (key share).
_CALLBACK_LOCKS = frozenset(
    {"github_personal_link_intents", "github_user_links", "account_github_links", "accounts"}
)


async def _waits(probe: AsyncSession, holder: int) -> set[str]:
    """The tables a transaction of this test waiting on `holder` waits on, from the row it
    queues for. Other test workers share the database (and its advisory locks), so only
    connections with this worker's `application_name` count; the probe's transaction keeps
    one copy of `pg_stat_activity` until it is cleared."""
    await probe.execute(text("SELECT pg_stat_clear_snapshot()"))
    found = await probe.scalars(
        text(
            """
            SELECT DISTINCT coalesce(l.relation::regclass::text, l.locktype)
            FROM pg_locks l
            WHERE l.pid IN (
                SELECT w.pid FROM pg_locks w
                JOIN pg_stat_activity a ON a.pid = w.pid
                WHERE NOT w.granted AND :holder = ANY(pg_blocking_pids(w.pid))
                AND a.application_name = current_setting('application_name')
            ) AND (l.locktype = 'tuple' OR NOT l.granted)
            """
        ),
        {"holder": holder},
    )
    return set(found)
