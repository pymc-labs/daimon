"""A browser sign-in updates saved request cards and resumes each switch mode once."""

from __future__ import annotations

import uuid
from contextlib import asynccontextmanager
from datetime import UTC, datetime
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock
from urllib.parse import parse_qs, urlparse

import httpx
import pytest
from cryptography.fernet import Fernet
from daimon.adapters.mcp.oauth_github_personal import build_personal_link_routes
from daimon.adapters.mcp.tools import github_request_delivery as delivery_module
from daimon.core.config import (
    AnthropicSettings,
    CryptoSettings,
    DatabaseSettings,
    GithubAppSettings,
    HubSettings,
    McpSettings,
    Settings,
)
from daimon.core.discord_card import component_text
from daimon.core.github_credentials import build_multifernet
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.stores.domain import FeatureTarget
from daimon.core.stores.feature_values import set_feature_value
from daimon.core.stores.github_access_requests import (
    get_request,
    record_delivery,
    request_access,
)
from daimon.core.stores.github_app_installations import upsert
from daimon.core.stores.github_personal_links import mint_link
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


@pytest.mark.asyncio
async def test_sign_in_updates_off_and_on_waits_but_not_on_admin_wait(
    committing_sessionmaker: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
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
            discord_client_id="discord-client", discord_client_secret=SecretStr("discord-secret")
        ),
    )
    saved: dict[str, uuid.UUID] = {}
    async with committing_sessionmaker.begin() as session:
        tenant = await make_tenant(session, platform="discord", workspace_id="123")
        account = await make_account(session, tenant=tenant)
        await make_platform_principal(
            session, platform="discord", external_id="456", tenant=tenant, account=account
        )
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
            target=FeatureTarget("agent", agent_id="off-agent"),
            key="github_user_access",
            value="off",
            set_by=None,
            surface="cli",
        )
        await set_feature_value(
            session,
            tenant_id=tenant.id,
            target=FeatureTarget("agent", agent_id="shadow-agent"),
            key="github_user_access",
            value="shadow",
            set_by=None,
            surface="cli",
        )
        await upsert(
            session, installation_id=71, account_login="sample", repo_full_names=["sample/repo"]
        )
        await make_tenant_github_repo(
            session, tenant_id=tenant.id, repo_id=101, full_name="sample/repo", installation_id=71
        )
        await make_github_repo_facts(
            session, tenant_id=tenant.id, repo_id=101, checked_at=datetime.now(UTC)
        )
        await make_github_account_access(
            session,
            tenant_id=tenant.id,
            account_id=account.id,
            repo_id=101,
            github_user_id=17,
            checked_at=datetime.now(UTC),
            level="write",
        )
        for name in ("off-agent", "shadow-agent", "on-agent"):
            await make_agent_github_grant(
                session,
                tenant_id=tenant.id,
                agent_id=derive_agent_uuid(tenant_id=tenant.id, ma_agent_id=name),
                repo_id=101,
            )
        for name, kind in (
            ("off-agent", None),
            ("shadow-agent", None),
            ("on-agent", "person"),
            ("on-admin", None),
        ):
            row = await request_access(
                session,
                tenant_id=tenant.id,
                requester_account_id=account.id,
                requester_platform_user_id="456",
                platform="discord",
                parent_channel_id="100",
                thread_id=str(201 + len(saved)),
                agent_id=derive_agent_uuid(tenant_id=tenant.id, ma_agent_id=name),
                ma_agent_id=name,
                agent_name="Helper",
                repo_name="sample/repo",
                requested_work="Continue the task",
                required_ability="write",
                is_admin=False,
                waits_for=kind,  # type: ignore[arg-type]
            )
            saved[name] = row.id
            assert await record_delivery(
                session,
                tenant_id=tenant.id,
                request_id=row.id,
                recipient_account_id=account.id,
                platform_user_id="456",
                message_id=str(501 + len(saved)),
            )
        link = await mint_link(
            session,
            tenant_id=tenant.id,
            account_id=account.id,
            platform="discord",
            platform_user_id="456",
            root_url="https://mcp.test",
        )

    edits: list[str] = []

    class Thread:
        def get_partial_message(self, _id: int) -> SimpleNamespace:
            async def edit(**kwargs: Any) -> None:
                edits.append("\n".join(component_text(kwargs["view"].to_components())))

            return SimpleNamespace(edit=edit)

    client = SimpleNamespace(fetch_channel=AsyncMock(return_value=Thread()))

    @asynccontextmanager
    async def rest_client(_token: str):  # type: ignore[no-untyped-def]
        yield client

    monkeypatch.setattr(delivery_module.discord, "Thread", Thread)
    monkeypatch.setattr(delivery_module, "rest_client", rest_client)
    runtime = SimpleNamespace(
        session_factory=committing_sessionmaker,
        settings=SimpleNamespace(
            discord=SimpleNamespace(bot_token=SecretStr("token")), mcp=settings.mcp
        ),
    )

    def api(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/api/oauth2/token":
            return httpx.Response(200, json={"access_token": "discord-access"})
        if request.url.path == "/api/users/@me":
            return httpx.Response(200, json={"id": "456"})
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

    def factory() -> httpx.AsyncClient:
        return httpx.AsyncClient(transport=httpx.MockTransport(api))

    start, platform_callback, github_callback = build_personal_link_routes(
        settings=settings,
        sessionmaker=committing_sessionmaker,
        fernet=build_multifernet((key,)),
        runtime=runtime,  # type: ignore[arg-type]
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
        platform_state = parse_qs(urlparse(opened.headers["location"]).query)["state"][0]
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
        assert "request is continuing" in linked.text
        repeated = await browser.get(
            "/oauth/github/callback", params={"state": github_state, "code": "github-code"}
        )
        assert repeated.status_code == 400
    async with committing_sessionmaker() as session:
        statuses = {
            name: (await get_request(session, tenant_id=tenant.id, request_id=row_id)).status
            for name, row_id in saved.items()
        }
        assert statuses == {
            "off-agent": "ready",
            "shadow-agent": "ready",
            "on-agent": "ready",
            "on-admin": "open",
        }
        for name in ("off-agent", "shadow-agent", "on-agent"):
            assert await get_continuation(session, idempotency_key=saved[name]) is not None
        assert await get_continuation(session, idempotency_key=saved["on-admin"]) is None
    assert len(edits) == 3
    assert all("Linked as @carlos" in text for text in edits)
