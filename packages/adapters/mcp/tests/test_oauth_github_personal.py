"""A personal GitHub link needs a matching chat identity and browser."""

from __future__ import annotations

import uuid
from datetime import UTC, datetime, timedelta
from urllib.parse import parse_qs, urlparse

import httpx
import pytest
from cryptography.fernet import Fernet
from daimon.adapters.mcp.oauth_github_personal import (
    _linked_page_message,  # pyright: ignore[reportPrivateUsage]
    _linked_request_card,  # pyright: ignore[reportPrivateUsage]
    _split_linked_requests,  # pyright: ignore[reportPrivateUsage]
    build_personal_link_routes,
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
from daimon.core.stores.github_access_requests import (
    get_request,
    list_asker_requests,
    request_access,
    resume_settled,
)
from daimon.core.stores.github_app_installations import upsert
from daimon.core.stores.github_links import account_link_status, unlink_verified_identity
from daimon.core.stores.github_person_identity import resolve as resolve_github_identity
from daimon.core.stores.github_personal_links import digest, get_intent, mint_link
from daimon.core.stores.task_continuations import get_continuation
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


def test_link_page_without_waiting_request() -> None:
    assert (
        _linked_page_message(
            "carlos", continuing=False, checking=False, no_access=False, ask_again=False
        )
        == "Linked as @carlos."
    )


@pytest.mark.parametrize(
    ("kind", "mode", "resumed", "card_text", "page_text", "needs_link"),
    [
        ("person", "on", True, "✓ Linked as @carlos", "request is continuing", False),
        ("person", "on", False, "checking your GitHub access", "checking your access", False),
        (None, "off", True, "✓ Linked as @carlos", "request is continuing", False),
        (None, "off", False, "doesn't have access", "doesn't have access", True),
        (None, "on", False, None, "Ask again in your thread", False),
    ],
)
async def test_sign_in_page_request_table(
    db_session: AsyncSession,
    kind: str | None,
    mode: str,
    resumed: bool,
    card_text: str | None,
    page_text: str,
    needs_link: bool,
) -> None:
    tenant = await make_tenant(db_session, platform="discord")
    account = await make_account(db_session, tenant=tenant)
    agent_id = uuid.uuid4()
    row = await request_access(
        db_session,
        tenant_id=tenant.id,
        requester_account_id=account.id,
        requester_platform_user_id="person",
        platform="discord",
        parent_channel_id="room",
        thread_id="thread",
        agent_id=agent_id,
        ma_agent_id="agent",
        agent_name="Daimon",
        repo_name="sample/repo",
        requested_work="Continue the task",
        required_ability="write",
        is_admin=False,
        waits_for=kind,  # type: ignore[arg-type]
    )
    main_rows, ask_again_ids = _split_linked_requests([row], {agent_id: mode})
    if kind is None and mode == "on":
        assert main_rows == [] and ask_again_ids == {row.id}
    elif kind is None:
        assert main_rows == [row] and ask_again_ids == set()
    else:
        assert main_rows == [] and ask_again_ids == set()
    if card_text is not None:
        card, link = _linked_request_card(row, login="carlos", resumed=resumed)
        assert card_text in card.text
        assert link is needs_link
    message = _linked_page_message(
        "carlos",
        continuing=resumed,
        checking=kind == "person" and not resumed,
        no_access=bool(main_rows) and not resumed,
        ask_again=bool(ask_again_ids),
    )
    assert page_text in message


@pytest.mark.asyncio
@pytest.mark.parametrize("same_workspace_conflict", (False, True))
async def test_personal_link_verifies_browser_and_discord_user(
    committing_sessionmaker: async_sessionmaker[AsyncSession],
    same_workspace_conflict: bool,
) -> None:
    saved_ids: dict[str, uuid.UUID] = {}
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
        if not same_workspace_conflict:
            await set_feature_value(
                session,
                tenant_id=tenant.id,
                target=FeatureTarget("workspace"),
                key="github_user_access",
                value="on",
                set_by=None,
                surface="cli",
            )
            await set_feature_value(
                session,
                tenant_id=tenant.id,
                target=FeatureTarget("agent", agent_id="legacy-agent"),
                key="github_user_access",
                value="off",
                set_by=None,
                surface="cli",
            )
            await upsert(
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
            checked_at = datetime.now(UTC)
            await make_github_repo_facts(
                session, tenant_id=tenant.id, repo_id=101, checked_at=checked_at
            )
            await make_github_account_access(
                session,
                tenant_id=tenant.id,
                account_id=account.id,
                repo_id=101,
                github_user_id=17,
                checked_at=checked_at,
                level="write",
            )
            for name in ("legacy-agent", "current-agent"):
                await make_agent_github_grant(
                    session,
                    tenant_id=tenant.id,
                    agent_id=derive_agent_uuid(tenant_id=tenant.id, ma_agent_id=name),
                    repo_id=101,
                )
            for name, kind, repo_name in (
                ("person-agent", "person", "sample/missing"),
                ("legacy-agent", None, "sample/repo"),
                ("current-agent", None, "sample/repo"),
            ):
                saved = await request_access(
                    session,
                    tenant_id=tenant.id,
                    requester_account_id=account.id,
                    requester_platform_user_id="456",
                    platform="discord",
                    parent_channel_id="room",
                    thread_id=f"{name}-thread",
                    agent_id=derive_agent_uuid(tenant_id=tenant.id, ma_agent_id=name),
                    ma_agent_id=name,
                    agent_name="Helper",
                    repo_name=repo_name,
                    requested_work="Continue the task",
                    is_admin=False,
                    waits_for=kind,  # type: ignore[arg-type]
                )
                saved_ids[name] = saved.id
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
        assert "your request is continuing" in linked.text
        async with committing_sessionmaker() as session:
            states = {
                name: await get_request(session, tenant_id=tenant.id, request_id=request_id)
                for name, request_id in saved_ids.items()
            }
            assert states["person-agent"] is not None
            assert states["person-agent"].status == "ready"
            assert states["legacy-agent"] is not None
            assert states["legacy-agent"].status == "ready"
            assert states["current-agent"] is not None
            assert states["current-agent"].status == "open"
            assert (
                await get_continuation(session, idempotency_key=saved_ids["person-agent"])
                is not None
            )
            assert (
                await get_continuation(session, idempotency_key=saved_ids["legacy-agent"])
                is not None
            )
            assert (
                await get_continuation(session, idempotency_key=saved_ids["current-agent"]) is None
            )
            remaining = await list_asker_requests(
                session, tenant_id=tenant.id, account_id=account.id
            )
            assert [row.id for row in remaining] == [saved_ids["current-agent"]]
        pending_again, continued_again = await resume_settled(
            committing_sessionmaker, settings, build_multifernet((key,)), tenant.id, account.id
        )
        assert pending_again == [] and continued_again == set()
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
        identity = await resolve_github_identity(session, account_id=account.id)
        assert identity is not None
        assert (identity.github_user_id, identity.route) == (17, "own_sign_in")
        copied = await get_external_id(session, account_id=account.id, kind=GITHUB)
        assert copied is not None and copied.value == "17"
