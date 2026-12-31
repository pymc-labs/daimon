"""A browser sign-in updates saved request cards and resumes each switch mode once."""

from __future__ import annotations

import asyncio
import html
import uuid
from collections.abc import AsyncIterator, Callable
from contextlib import AbstractContextManager, asynccontextmanager, nullcontext
from datetime import UTC, datetime
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock
from urllib.parse import parse_qs, urlparse

import asyncpg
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
from daimon.testing.hang_limit import hang_limit
from pydantic import HttpUrl, PostgresDsn, SecretStr
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker
from starlette.applications import Starlette
from starlette.routing import Route


class _PausedContinuationSession:
    def __init__(self, session: AsyncSession, pauses: _PausedContinuationSessions) -> None:
        self.session = session
        self.pauses = pauses

    def __getattr__(self, name: str) -> Any:
        return getattr(self.session, name)

    @property
    def __class__(self) -> type[AsyncSession]:
        # The production helper accepts either a session or its maker. This
        # pause proxy is still the session already inside that transaction.
        return AsyncSession

    async def scalar(self, statement: Any, *args: Any, **kwargs: Any) -> Any:
        # str(statement) uses SQLAlchemy's generic spelling even though the
        # PostgreSQL compiler sends FOR SHARE for this request.
        if (
            "FROM tenants" in str(statement)
            and "FOR UPDATE" in str(statement)
            and self.pauses.pause_at in ("before_workspace", "during_workspace")
        ):
            await self.pauses.pause()
        return await self.session.scalar(statement, *args, **kwargs)

    async def scalars(self, statement: Any, *args: Any, **kwargs: Any) -> Any:
        sql = str(statement)
        if "FROM github_access_requests" in sql and "FOR UPDATE" in sql:
            self.pauses.row_reads += 1
            if self.pauses.pause_at == "before_request" and self.pauses.row_reads == 1:
                await self.pauses.pause()
            if self.pauses.pause_at == "before_continuation" and self.pauses.row_reads == 2:
                await self.pauses.pause()
        if (
            self.pauses.pause_at == "before_mode"
            and self.pauses.row_reads >= 1
            and "FROM feature_values" in sql
        ):
            await self.pauses.pause()
        return await self.session.scalars(statement, *args, **kwargs)

    async def execute(self, statement: Any, *args: Any, **kwargs: Any) -> Any:
        sql = str(statement)
        if (
            self.pauses.pause_at == "before_grants"
            and args
            and isinstance(args[0], dict)
            and str(args[0].get("key", "")).startswith("github-tenant-grants:")
        ):
            await self.pauses.pause()
        if (
            self.pauses.pause_at == "before_repo_read"
            and self.pauses.row_reads >= 1
            and "FROM agent_github_grants" in sql
        ):
            await self.pauses.pause()
        return await self.session.execute(statement, *args, **kwargs)


class _PausedContinuationSessions:
    def __init__(self, sessions: async_sessionmaker[AsyncSession], pause_at: str) -> None:
        self.sessions = sessions
        self.entered = asyncio.Event()
        self.release = asyncio.Event()
        self.pause_at = pause_at
        self.row_reads = 0
        self.paused_once = False

    async def pause(self) -> None:
        if self.paused_once:
            return
        self.paused_once = True
        self.entered.set()
        await self.release.wait()

    @asynccontextmanager
    async def __call__(self) -> AsyncIterator[_PausedContinuationSession]:
        async with self.sessions() as session:
            yield _PausedContinuationSession(session, self)

    @asynccontextmanager
    async def begin(self) -> AsyncIterator[_PausedContinuationSession]:
        async with self.sessions.begin() as session:
            yield _PausedContinuationSession(session, self)
            if self.pause_at == "before_commit" and self.row_reads >= 1:
                await self.pause()


_EARLY_PAUSES = ("before_grants", "before_workspace", "during_workspace")
_LOCKED_PAUSES = ("before_request", "before_mode", "before_commit")
_OFF_ONLY_PAUSES = ("before_repo_read", "before_continuation")
_SIGN_IN_RACES = [("none", True, "before_workspace", None)] + [
    (direction, stored, pause, wait_kind)
    for direction in ("off_to_on", "on_to_off")
    for stored in (True, False)
    for pause in _EARLY_PAUSES
    + _LOCKED_PAUSES
    + (_OFF_ONLY_PAUSES if direction == "off_to_on" else ())
    for wait_kind in ((None,) if pause in _OFF_ONLY_PAUSES else (None, "person"))
]


@pytest.mark.asyncio
@pytest.mark.parametrize(("mode_change", "stored_access", "pause_at", "wait_kind"), _SIGN_IN_RACES)
async def test_sign_in_updates_off_and_on_waits_but_not_on_admin_wait(
    committing_sessionmaker: async_sessionmaker[AsyncSession],
    db_committing_engine: AsyncEngine,
    monkeypatch: pytest.MonkeyPatch,
    mode_change: str,
    stored_access: bool,
    pause_at: str,
    wait_kind: str | None,
    record_callback: Callable[[], AbstractContextManager[object]] | None = None,
    agent_only_mode: str | None = None,
) -> None:
    flip_requested = mode_change != "none"
    decision_is_on = (
        mode_change == "off_to_on" if pause_at in _EARLY_PAUSES else mode_change == "on_to_off"
    )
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
            value="on" if mode_change == "on_to_off" else "off",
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
        agent_only = f"{agent_only_mode}-agent" if agent_only_mode is not None else None
        await make_tenant_github_repo(
            session,
            tenant_id=tenant.id,
            repo_id=101,
            full_name="sample/repo",
            installation_id=71,
            scope_agent_id=derive_agent_uuid(tenant_id=tenant.id, ma_agent_id=agent_only)
            if agent_only is not None
            else None,
        )
        await make_github_repo_facts(
            session, tenant_id=tenant.id, repo_id=101, checked_at=datetime.now(UTC)
        )
        if stored_access:
            await make_github_account_access(
                session,
                tenant_id=tenant.id,
                account_id=account.id,
                repo_id=101,
                github_user_id=17,
                checked_at=datetime.now(UTC),
                level="write",
            )
        agents = ("off-agent",) if flip_requested else ("off-agent", "shadow-agent", "on-agent")
        for name in (agent_only,) if agent_only is not None else agents:
            await make_agent_github_grant(
                session,
                tenant_id=tenant.id,
                agent_id=derive_agent_uuid(tenant_id=tenant.id, ma_agent_id=name),
                repo_id=101,
            )
        cases = (
            (("off-agent", wait_kind),)
            if flip_requested
            else (
                ("off-agent", None),
                ("shadow-agent", None),
                ("on-agent", "person"),
                ("on-admin", None),
            )
        )
        for name, kind in ((agent_only, None),) if agent_only is not None else cases:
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
            return httpx.Response(200, json={"id": 17, "login": "example-user"})
        raise AssertionError(f"unexpected API call {request.url}")

    def factory() -> httpx.AsyncClient:
        return httpx.AsyncClient(transport=httpx.MockTransport(api))

    paused = _PausedContinuationSessions(committing_sessionmaker, pause_at)
    callback_sessions = paused if flip_requested else committing_sessionmaker
    runtime.session_factory = callback_sessions
    start, platform_callback, github_callback = build_personal_link_routes(
        settings=settings,
        sessionmaker=callback_sessions,  # type: ignore[arg-type]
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
        if flip_requested:
            running = asyncio.create_task(
                browser.get(
                    "/oauth/github/callback", params={"state": github_state, "code": "github-code"}
                )
            )
            try:
                async with hang_limit("sign-in to reach continuation's mode check"):
                    await paused.entered.wait()

                async def flip_mode() -> None:
                    async with committing_sessionmaker.begin() as session:
                        if pause_at not in _EARLY_PAUSES:
                            flip_pid.set_result(
                                int(await session.scalar(text("SELECT pg_backend_pid()")))
                            )
                        await set_feature_value(
                            session,
                            tenant_id=tenant.id,
                            target=FeatureTarget("agent", agent_id="off-agent"),
                            key="github_user_access",
                            value="off" if mode_change == "on_to_off" else "on",
                            set_by=None,
                            surface="cli",
                        )

                if pause_at == "during_workspace":
                    async with committing_sessionmaker.begin() as writer:
                        await set_feature_value(
                            writer,
                            tenant_id=tenant.id,
                            target=FeatureTarget("agent", agent_id="off-agent"),
                            key="github_user_access",
                            value="off" if mode_change == "on_to_off" else "on",
                            set_by=None,
                            surface="cli",
                        )
                        writer_pid = int(await writer.scalar(text("SELECT pg_backend_pid()")))
                        paused.release.set()
                        watcher = await asyncpg.connect(
                            dsn=db_committing_engine.url.set(
                                drivername="postgresql"
                            ).render_as_string(hide_password=False)
                        )
                        try:
                            async with hang_limit("callback to wait on the switch update"):
                                while not await watcher.fetchval(
                                    "SELECT EXISTS (SELECT 1 FROM pg_stat_activity WHERE "
                                    "$1::integer = ANY(pg_blocking_pids(pid)) "
                                    "AND query LIKE '%FOR SHARE%')",
                                    writer_pid,
                                ):
                                    assert not running.done(), "callback ended before lock release"
                        finally:
                            await watcher.close()
                elif pause_at in ("before_grants", "before_workspace"):
                    await flip_mode()
                else:
                    flip_pid: asyncio.Future[int] = asyncio.get_running_loop().create_future()
                    flip_task = asyncio.create_task(flip_mode())
                    watcher = await asyncpg.connect(
                        dsn=db_committing_engine.url.set(drivername="postgresql").render_as_string(
                            hide_password=False
                        )
                    )
                    try:
                        async with hang_limit("switch to wait for the callback's workspace lock"):
                            pid = await flip_pid
                            while not await watcher.fetchval(
                                "SELECT cardinality(pg_blocking_pids($1::integer)) > 0", pid
                            ):
                                assert not flip_task.done(), (
                                    "switch finished before callback commit"
                                )
                    finally:
                        await watcher.close()
            finally:
                paused.release.set()
            linked = await running
            if pause_at not in _EARLY_PAUSES:
                await flip_task
        else:
            with record_callback() if record_callback is not None else nullcontext():
                linked = await browser.get(
                    "/oauth/github/callback", params={"state": github_state, "code": "github-code"}
                )
        assert linked.status_code == 200
        if agent_only is not None:
            page = "This GitHub account doesn't have access to what this request needs."
        elif flip_requested and wait_kind == "person":
            page = (
                "checking your access"
                if decision_is_on and not stored_access
                else "request is continuing"
            )
        else:
            page = "Ask again in your thread" if decision_is_on else "request is continuing"
        assert page in html.unescape(linked.text)
        repeated = await browser.get(
            "/oauth/github/callback", params={"state": github_state, "code": "github-code"}
        )
        assert repeated.status_code == 400
    async with committing_sessionmaker() as session:
        statuses = {
            name: (await get_request(session, tenant_id=tenant.id, request_id=row_id)).status
            for name, row_id in saved.items()
        }
        if agent_only is not None:
            assert statuses == {agent_only: "open"}
            assert await get_continuation(session, idempotency_key=saved[agent_only]) is None
            return
        if flip_requested and decision_is_on and wait_kind is None:
            assert statuses == {"off-agent": "open"}
            assert await get_continuation(session, idempotency_key=saved["off-agent"]) is None
            assert (
                await session.scalar(
                    text("SELECT count(*) FROM github_personal_link_intents WHERE tenant_id = :id"),
                    {"id": tenant.id},
                )
                == 1
            )
        elif flip_requested:
            checking = wait_kind == "person" and decision_is_on and not stored_access
            assert statuses == {"off-agent": "open" if checking else "ready"}
            continuation = await get_continuation(session, idempotency_key=saved["off-agent"])
            assert (continuation is None) == checking
        else:
            assert statuses == {
                "off-agent": "ready",
                "shadow-agent": "ready",
                "on-agent": "ready",
                "on-admin": "open",
            }
            for name in ("off-agent", "shadow-agent", "on-agent"):
                assert await get_continuation(session, idempotency_key=saved[name]) is not None
            assert await get_continuation(session, idempotency_key=saved["on-admin"]) is None
    assert len(edits) == (
        0 if flip_requested and decision_is_on and wait_kind is None else 1 if flip_requested else 3
    )
    assert all("Linked as @example-user" in text for text in edits)
    if flip_requested and wait_kind == "person":
        checking = decision_is_on and not stored_access
        assert ("checking your GitHub access" in edits[0]) == checking
        assert "Cancel request" not in edits[0]
    async with committing_sessionmaker() as session:
        assert (
            await session.scalar(
                text("SELECT count(*) FROM github_personal_link_intents WHERE tenant_id = :id"),
                {"id": tenant.id},
            )
            == 1
        ), "the callback did not mint another link"


@pytest.mark.asyncio
@pytest.mark.parametrize("mode", ["off", "shadow"])
async def test_legacy_sign_in_leaves_agent_only_write_request_open(
    committing_sessionmaker: async_sessionmaker[AsyncSession],
    db_committing_engine: AsyncEngine,
    monkeypatch: pytest.MonkeyPatch,
    mode: str,
) -> None:
    await test_sign_in_updates_off_and_on_waits_but_not_on_admin_wait(
        committing_sessionmaker,
        db_committing_engine,
        monkeypatch,
        mode_change="none",
        stored_access=True,
        pause_at="before_workspace",
        wait_kind=None,
        agent_only_mode=mode,
    )
