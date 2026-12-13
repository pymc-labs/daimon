"""A personal GitHub link needs a matching chat identity and browser."""

from __future__ import annotations

import asyncio
from datetime import UTC, datetime, timedelta
from typing import Any
from urllib.parse import parse_qs, urlparse

import httpx
import pytest
from cryptography.fernet import Fernet
from daimon.adapters.mcp import oauth_github_personal
from daimon.adapters.mcp.oauth_github_personal import build_personal_link_routes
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
from daimon.core.stores import security_audit
from daimon.core.stores.github_links import account_link_status, unlink_verified_identity
from daimon.core.stores.github_personal_links import digest, get_intent, mint_link
from daimon.testing.factories import make_account, make_platform_principal, make_tenant
from pydantic import HttpUrl, PostgresDsn, SecretStr
from sqlalchemy import func, select, text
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
    async with committing_sessionmaker.begin() as session:
        tenant = await make_tenant(session, platform="discord", workspace_id="123")
        account = await make_account(session, tenant=tenant)
        await make_platform_principal(
            session, platform="discord", external_id="456", tenant=tenant, account=account
        )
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
        intent.github_state = "link_state"
        intent.browser_cookie_hash = digest("cookie")
        intent.encrypted_verifier = encrypt_token(fernet, "verifier")
        intent.phase = "github"

    def api(request: httpx.Request) -> httpx.Response:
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
        return httpx.Response(200, json={"id": 17, "login": "carlos"})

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
        client_factory=lambda: httpx.AsyncClient(transport=httpx.MockTransport(api)),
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
                    erasure = asyncio.create_task(purge_account(sm=others, account_id=account.id))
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
        assert await account_link_status(session, account_id=account.id) is None


#: The rows the callback locked before this change: its invitation, the GitHub account's
#: sign-in and the account links it writes, and the account they name (key share).
_CALLBACK_LOCKS = frozenset(
    {"github_personal_link_intents", "github_user_links", "account_github_links", "accounts"}
)


async def _waits(probe: AsyncSession, holder: int) -> set[str]:
    """The tables a transaction waiting on `holder` waits on, from the row it queues for."""
    found = await probe.scalars(
        text(
            """
            SELECT DISTINCT coalesce(l.relation::regclass::text, l.locktype)
            FROM pg_locks l
            WHERE l.pid IN (
                SELECT w.pid FROM pg_locks w
                WHERE NOT w.granted AND :holder = ANY(pg_blocking_pids(w.pid))
            ) AND (l.locktype = 'tuple' OR NOT l.granted)
            """
        ),
        {"holder": holder},
    )
    return set(found)
