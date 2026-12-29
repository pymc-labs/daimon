"""A personal GitHub link needs a matching chat identity and browser."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from urllib.parse import parse_qs, urlparse

import httpx
import pytest
from cryptography.fernet import Fernet
from daimon.adapters.mcp.oauth_github_personal import (
    build_personal_link_routes,
    checking_request_card,
)
from daimon.core.config import (
    AnthropicSettings,
    CryptoSettings,
    DatabaseSettings,
    GithubAppSettings,
    HubSettings,
    McpSettings,
    Settings,
)
from daimon.core.github_credentials import build_multifernet
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.stores.domain import FeatureTarget
from daimon.core.stores.external_ids import GITHUB, GITHUB_PAIRING, ExternalId
from daimon.core.stores.external_ids import get as get_external_id
from daimon.core.stores.external_ids import link as link_external_id
from daimon.core.stores.feature_values import set_feature_value
from daimon.core.stores.github_access_requests import get_request, request_access
from daimon.core.stores.github_app_installations import upsert as upsert_installation
from daimon.core.stores.github_links import account_link_status, unlink_verified_identity
from daimon.core.stores.github_person_identity import resolve as resolve_github_identity
from daimon.core.stores.github_personal_links import digest, get_intent, mint_link
from daimon.testing.factories import (
    make_account,
    make_agent_github_grant,
    make_github_account_access,
    make_github_repo_facts,
    make_platform_principal,
    make_tenant,
    make_tenant_github_repo,
)
from pydantic import HttpUrl, PostgresDsn, SecretStr
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from starlette.applications import Starlette
from starlette.routing import Route


def test_checking_sign_in_keeps_cancel_request() -> None:
    card = checking_request_card("member")
    assert "checking your access" in card.text
    assert card.secondary == ("Cancel request",)


@pytest.mark.asyncio
@pytest.mark.parametrize("same_workspace_conflict", (False, True))
async def test_personal_link_verifies_browser_and_discord_user(
    committing_sessionmaker: async_sessionmaker[AsyncSession],
    same_workspace_conflict: bool,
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
        hub=HubSettings(
            discord_client_id="discord-client",
            discord_client_secret=SecretStr("discord-secret"),
        ),
    )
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
        if same_workspace_conflict:
            holder = await make_account(session, tenant=tenant)
            await link_external_id(
                session,
                tenant_id=tenant.id,
                account_id=holder.id,
                tie=ExternalId(GITHUB_PAIRING, "17", "admin"),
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
        assert "__Host-daimon_gh_personal" in browser.cookies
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
        if same_workspace_conflict:
            assert linked.status_code == 409
            assert "already held by another person" in linked.text
            async with committing_sessionmaker() as session:
                assert await account_link_status(session, account_id=account.id) is None
            return
        assert linked.status_code == 200
        assert "Linked as @carlos." in linked.text
        assert "checking your access" not in linked.text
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
        for account_id in (account.id, second_account.id):
            identity = await resolve_github_identity(session, account_id=account_id)
            assert identity is not None
            assert (identity.github_user_id, identity.route) == (17, "own_sign_in")
            copied = await get_external_id(session, account_id=account_id, kind=GITHUB)
            assert copied is not None and copied.value == "17"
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
@pytest.mark.parametrize(
    ("waiting", "settled", "turned_off"),
    ((False, False, False), (True, False, False), (True, True, False), (True, False, True)),
)
async def test_personal_link_signs_in_with_slack_before_github(
    committing_sessionmaker: async_sessionmaker[AsyncSession],
    waiting: bool,
    settled: bool,
    turned_off: bool,
) -> None:
    key = Fernet.generate_key().decode()
    settings = Settings(
        database=DatabaseSettings(url=PostgresDsn("postgresql+asyncpg://u:p@h/d")),
        anthropic=AnthropicSettings(api_key=SecretStr("sk-test")),
        mcp=McpSettings(jwt_secret=SecretStr("a" * 32), public_url=HttpUrl("https://mcp.test/mcp")),
        crypto=CryptoSettings(keys=(SecretStr(key),)),
        github_app=GithubAppSettings(
            app_id=None if waiting else "42",
            app_slug=None if waiting else "sample-app",
            private_key=None if waiting else SecretStr("pem"),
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
        if waiting:
            await set_feature_value(
                session,
                tenant_id=tenant.id,
                target=FeatureTarget("workspace"),
                key="github_user_access",
                value="on",
                set_by=None,
                surface="cli",
            )
            await upsert_installation(
                session,
                installation_id=71,
                account_login="sample",
                repo_full_names=["sample/repo"],
            )
            await make_tenant_github_repo(
                session,
                tenant_id=tenant.id,
                repo_id=101,
                full_name="sample/repo",
                installation_id=71,
            )
            agent_id = derive_agent_uuid(tenant_id=tenant.id, ma_agent_id="agent")
            await make_agent_github_grant(
                session, tenant_id=tenant.id, agent_id=agent_id, repo_id=101
            )
            saved_request = await request_access(
                session,
                tenant_id=tenant.id,
                requester_account_id=account.id,
                requester_platform_user_id="U456",
                platform="slack",
                parent_channel_id="C123",
                thread_id="123.456",
                agent_id=agent_id,
                ma_agent_id="agent",
                agent_name="Helper",
                repo_name="sample/repo",
                requested_work="Continue the task",
                is_admin=False,
                waits_for="person",
            )
            if settled:
                fresh = datetime.now(UTC) + timedelta(seconds=2)
                await make_github_repo_facts(
                    session,
                    tenant_id=tenant.id,
                    repo_id=101,
                    checked_at=fresh,
                )
                await make_github_account_access(
                    session,
                    tenant_id=tenant.id,
                    account_id=account.id,
                    repo_id=101,
                    checked_at=fresh,
                    github_user_id=17,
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
        if turned_off:
            async with committing_sessionmaker.begin() as session:
                await set_feature_value(
                    session,
                    tenant_id=tenant.id,
                    target=FeatureTarget("workspace"),
                    key="github_user_access",
                    value="off",
                    set_by=None,
                    surface="cli",
                )
        linked = await browser.get(
            "/oauth/github/callback", params={"state": github_state, "code": "github-code"}
        )
        assert linked.status_code == 200
        if settled:
            assert "your request is continuing." in linked.text.lower()
        elif turned_off:
            assert "Personal GitHub access is off here. Ask an admin for help." in linked.text
            assert "checking your access" not in linked.text
        elif waiting:
            assert "Daimon is checking your access" in linked.text
        else:
            assert "Linked as @carlos." in linked.text
            assert "checking your access" not in linked.text
    async with committing_sessionmaker() as session:
        if waiting:
            request = await get_request(session, tenant_id=tenant.id, request_id=saved_request.id)
            assert request is not None and request.status == ("ready" if settled else "open")
        assert await account_link_status(session, account_id=account.id) == "carlos"
        identity = await resolve_github_identity(session, account_id=account.id)
        assert identity is not None
        assert (identity.github_user_id, identity.route) == (17, "own_sign_in")
        copied = await get_external_id(session, account_id=account.id, kind=GITHUB)
        assert copied is not None and copied.value == "17"
