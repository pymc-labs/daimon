"""The request tool applies the On table to real account and repository rows."""

from __future__ import annotations

import asyncio
import uuid
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from typing import Any

import asyncpg
import pytest
from daimon.adapters.mcp.tools.github_request_delivery import _discord_card, _slack_blocks
from daimon.adapters.mcp.tools.github_requests import (
    _person_wait_card,
    _person_wait_message,
    request_github_access_impl,
)
from daimon.core.config import DatabaseSettings, GithubAppSettings, McpSettings, Settings
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.stores.accounts import set_role
from daimon.core.stores.domain import FeatureTarget, Role
from daimon.core.stores.feature_values import set_feature_value
from daimon.core.stores.github_access_requests import (
    get_request,
    list_asker_requests,
    request_access,
)
from daimon.core.stores.github_app_installations import upsert
from daimon.core.stores.github_person_identity import pair, unpair_person
from daimon.core.stores.task_continuations import get_continuation
from daimon.testing.factories import (
    make_account,
    make_agent_github_grant,
    make_broken_github_sign_in,
    make_github_account_access,
    make_github_repo_facts,
    make_platform_principal,
    make_tenant,
    make_tenant_github_repo,
)
from daimon.testing.hang_limit import hang_limit
from pydantic import HttpUrl, PostgresDsn
from sqlalchemy import event, text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from ..harness import auth_identity, discord_turn_origin


class _PausedDecisionSession:
    def __init__(
        self, session: AsyncSession, entered: asyncio.Event, release: asyncio.Event, pause_at: str
    ) -> None:
        self.session = session
        self.entered = entered
        self.release = release
        self.pause_at = pause_at

    def __getattr__(self, name: str) -> Any:
        return getattr(self.session, name)

    async def scalars(self, statement: Any, *args: Any, **kwargs: Any) -> Any:
        rows = await self.session.scalars(statement, *args, **kwargs)
        if (
            self.pause_at == "repo"
            and "FROM tenant_github_repos" in str(statement)
            and "ORDER BY" in str(statement)
        ):
            self.entered.set()
            await self.release.wait()
        return rows

    async def execute(self, statement: Any, *args: Any, **kwargs: Any) -> Any:
        if self.pause_at == "snapshot" and "SET TRANSACTION ISOLATION LEVEL" in str(statement):
            self.entered.set()
            await self.release.wait()
        return await self.session.execute(statement, *args, **kwargs)


class _PausedDecisionSessions:
    def __init__(
        self,
        sessions: async_sessionmaker[AsyncSession],
        *,
        pause_at: str = "repo",
        pause_begin_at: int | None = None,
    ) -> None:
        self.sessions = sessions
        self.entered = asyncio.Event()
        self.release = asyncio.Event()
        self.pause_at = pause_at
        self.pause_begin_at = pause_begin_at
        self.begin_count = 0

    @asynccontextmanager
    async def __call__(self) -> AsyncIterator[_PausedDecisionSession]:
        async with self.sessions() as session:
            yield _PausedDecisionSession(session, self.entered, self.release, self.pause_at)

    def begin(self) -> Any:
        @asynccontextmanager
        async def entered() -> AsyncIterator[AsyncSession]:
            self.begin_count += 1
            if self.begin_count == self.pause_begin_at:
                self.entered.set()
                await self.release.wait()
            async with self.sessions.begin() as session:
                yield session

        return entered()


@pytest.mark.parametrize("state", ["no_tie", "broken_sign_in", "unsettled", "settled"])
def test_person_wait_cards_have_no_admin_controls(state: str) -> None:
    card = _person_wait_card(state)  # type: ignore[arg-type]
    assert card.secondary == ("Cancel request",)
    request_id = uuid.uuid4()
    discord_view = _discord_card(card, request_id=request_id, link_url="https://link.test")
    discord_words = str(discord_view.to_components())
    slack_words = str(_slack_blocks(card, request_id=request_id, link_url="https://link.test"))
    for words in (discord_words, slack_words):
        assert "Cancel request" in words
        assert "Approve" not in words and "Connect and add" not in words
        assert ("Link GitHub" in words) == (state in ("no_tie", "broken_sign_in"))
    assert ("checking" in _person_wait_message(state)) == (state in ("unsettled", "settled"))  # type: ignore[arg-type]


def _settings() -> Settings:
    return Settings.model_validate(
        {
            "database": DatabaseSettings(url=PostgresDsn("postgresql+asyncpg://u:p@localhost/d")),
            "github_app": GithubAppSettings(),
            "mcp": McpSettings(public_url=HttpUrl("https://mcp.test/mcp")),
        }
    )


@pytest.mark.parametrize("mode", ["off", "shadow", "on"])
async def test_request_switch_modes_keep_their_own_wait_kind(
    committing_sessionmaker: async_sessionmaker[AsyncSession],
    mode: str,
) -> None:
    async with committing_sessionmaker.begin() as session:
        tenant = await make_tenant(session, platform="discord")
        account = await make_account(session, tenant=tenant)
        await make_platform_principal(
            session, tenant=tenant, account=account, platform="discord", external_id="person"
        )
        if mode != "off":
            await set_feature_value(
                session,
                tenant_id=tenant.id,
                target=FeatureTarget("workspace"),
                key="github_user_access",
                value=mode,
                set_by=None,
                surface="cli",
            )
    runtime = SimpleNamespace(
        session_factory=committing_sessionmaker, settings=_settings(), fernet=None
    )
    auth = auth_identity(
        account.id,
        tenant.id,
        role=Role.USER,
        platform="discord",
        platform_user_id="person",
        external_id=tenant.external_id,
        chat_session_id="test-session",
    )
    async with discord_turn_origin(
        committing_sessionmaker, tenant, account, responder_ma_agent_id="agent"
    ) as origin:
        result = await request_github_access_impl(
            runtime,  # type: ignore[arg-type]
            auth,
            origin_context_id=str(origin.id),
            repo_name="sample/repo",
            required_ability="write",
            remaining_work="Continue the task",
        )
    assert result.status == ("waiting" if mode == "on" else "no_admin")
    assert result.message == (
        "No admin can see this channel. Ask an admin to run /github."
        if mode != "on"
        else "I couldn't show you the card to link GitHub. Run /github home to link your account. I'll go on after that."
    )
    async with committing_sessionmaker() as session:
        rows = await list_asker_requests(session, tenant_id=tenant.id, account_id=account.id)
    assert len(rows) == 1 and rows[0].waits_for == ("person" if mode == "on" else None)


@pytest.mark.parametrize("admin", [False, True])
@pytest.mark.parametrize(
    ("case", "expected_status", "waits_for", "target"),
    [
        ("no_tie", "waiting", "person", "given"),
        ("no_tie", "waiting", "person", "ungranted"),
        ("no_tie", "waiting", "person", "unknown"),
        ("no_tie", "waiting", "person", "no_repo"),
        ("broken", "waiting", "person", "given"),
        ("broken", "waiting", "person", "ungranted"),
        ("broken", "waiting", "person", "unknown"),
        ("broken", "waiting", "person", "no_repo"),
        ("unsettled", "waiting", "person", "given"),
        ("unsettled", "waiting", "person", "unknown"),
        ("unsettled_stale", "waiting", "person", "given"),
        ("ready", "ready", "none", "given"),
        ("limit", "unavailable", "none", "given"),
        ("ceiling", "waiting", "admin", "given"),
        ("refused", "unavailable", "none", "given"),
        ("missing", "waiting", "admin", "given"),
        ("ungranted", "waiting", "admin", "given"),
        ("uncovered", "waiting", "admin", "given"),
        ("unknown", "waiting", "admin", "given"),
    ],
)
async def test_on_request_table_through_tool(
    committing_sessionmaker: async_sessionmaker[AsyncSession],
    case: str,
    expected_status: str,
    waits_for: str,
    target: str,
    admin: bool,
) -> None:
    now = datetime.now(UTC)
    async with committing_sessionmaker.begin() as session:
        tenant = await make_tenant(session, platform="discord")
        account = await make_account(session, tenant=tenant)
        if admin:
            await set_role(session, account.id, Role.ADMIN)
        await make_platform_principal(
            session, tenant=tenant, account=account, platform="discord", external_id="person"
        )
        agent_id = derive_agent_uuid(tenant_id=tenant.id, ma_agent_id="agent")
        await set_feature_value(
            session,
            tenant_id=tenant.id,
            target=FeatureTarget("workspace"),
            key="github_user_access",
            value="on",
            set_by=None,
            surface="cli",
        )
        if case != "missing" and target != "no_repo":
            await upsert(
                session,
                installation_id=71,
                account_login="sample",
                repo_full_names=["sample/other"] if case == "uncovered" else ["sample/repo"],
            )
            await make_tenant_github_repo(
                session,
                tenant_id=tenant.id,
                repo_id=101,
                full_name="sample/repo",
                installation_id=71,
            )
            if case == "limit":
                await session.execute(
                    text(
                        "UPDATE tenant_github_repos SET max_access = 'read' WHERE tenant_id = :tenant_id AND repo_id = 101"
                    ),
                    {"tenant_id": tenant.id},
                )
            if case != "ungranted" and target != "ungranted":
                await make_agent_github_grant(
                    session,
                    tenant_id=tenant.id,
                    agent_id=agent_id,
                    repo_id=101,
                    ceiling_access="read" if case == "ceiling" else "write",
                )
        if case == "broken":
            await make_broken_github_sign_in(
                session,
                account_id=account.id,
                platform="discord",
                platform_user_id="person",
            )
        elif case != "no_tie":
            await pair(
                session,
                tenant_id=tenant.id,
                account_id=account.id,
                platform=None,
                platform_user_id=None,
                github_user_id=42,
                login="person",
                made_by=account.id,
            )
        if case not in ("no_tie", "broken", "missing"):
            await make_github_repo_facts(
                session,
                tenant_id=tenant.id,
                repo_id=101,
                checked_at=now,
            )
            if case != "unsettled":
                await make_github_account_access(
                    session,
                    tenant_id=tenant.id,
                    account_id=account.id,
                    repo_id=101,
                    level="read" if case == "refused" else "write",
                    checked_at=now - timedelta(hours=2) if case == "unsettled_stale" else now,
                    fresh_until=now + timedelta(hours=1),
                )
    prior_id = None
    if case in ("ready", "limit", "refused"):
        async with committing_sessionmaker.begin() as session:
            prior = await request_access(
                session,
                tenant_id=tenant.id,
                requester_account_id=account.id,
                requester_platform_user_id="person",
                platform="discord",
                parent_channel_id="C_PARENT",
                thread_id="T_THREAD",
                agent_id=agent_id,
                ma_agent_id="agent",
                agent_name="Daimon",
                repo_name="sample/repo",
                requested_work="Continue the previous task",
                required_ability="write",
                is_admin=admin,
                waits_for="person",
            )
            prior_id = prior.id
    runtime = SimpleNamespace(
        session_factory=committing_sessionmaker, settings=_settings(), fernet=None
    )
    auth = auth_identity(
        account.id,
        tenant.id,
        role=Role.ADMIN if admin else Role.USER,
        platform="discord",
        platform_user_id="person",
        external_id=tenant.external_id,
        chat_session_id="test-session",
    )
    async with discord_turn_origin(
        committing_sessionmaker, tenant, account, responder_ma_agent_id="agent"
    ) as origin:
        result = await request_github_access_impl(
            runtime,  # type: ignore[arg-type]
            auth,
            origin_context_id=str(origin.id),
            repo_name="sample/nope" if case == "unknown" or target == "unknown" else "sample/repo",
            required_ability="write",
            remaining_work="Continue the task",
        )
    assert result.status == ("no_admin" if waits_for == "admin" and not admin else expected_status)
    if case in ("no_tie", "broken"):
        assert (
            result.message
            == "I couldn't show you the card to link GitHub. Run /github home to link your account. I'll go on after that."
        )
    if case in ("unsettled", "unsettled_stale"):
        assert result.message == (
            "Still checking their GitHub access. The request continues when the check is done."
        )
    if case == "refused":
        assert "doesn't have the access" in result.message
    if waits_for == "admin" and not admin:
        assert "No admin can see this channel" in result.message
    async with committing_sessionmaker() as session:
        rows = await list_asker_requests(session, tenant_id=tenant.id, account_id=account.id)
        if prior_id is not None:
            prior = await get_request(session, tenant_id=tenant.id, request_id=prior_id)
            assert prior is not None and prior.status == "cancelled"
            assert (
                await get_continuation(
                    session,
                    idempotency_key=prior_id,
                )
                is None
            )
    if waits_for == "none":
        assert rows == []
    else:
        assert len(rows) == 1
        assert rows[0].waits_for == ("person" if waits_for == "person" else None)


@pytest.mark.parametrize(
    ("before", "after"),
    [("off", "on"), ("shadow", "on"), ("on", "off"), ("on", "shadow")],
)
async def test_switch_change_replaces_the_wait_kind_on_the_next_request(
    committing_sessionmaker: async_sessionmaker[AsyncSession], before: str, after: str
) -> None:
    async with committing_sessionmaker.begin() as session:
        tenant = await make_tenant(session, platform="discord")
        account = await make_account(session, tenant=tenant)
        await make_platform_principal(
            session, tenant=tenant, account=account, platform="discord", external_id="person"
        )
        await set_feature_value(
            session,
            tenant_id=tenant.id,
            target=FeatureTarget("workspace"),
            key="github_user_access",
            value=before,
            set_by=None,
            surface="cli",
        )
    runtime = SimpleNamespace(
        session_factory=committing_sessionmaker, settings=_settings(), fernet=None
    )
    auth = auth_identity(
        account.id,
        tenant.id,
        role=Role.USER,
        platform="discord",
        platform_user_id="person",
        external_id=tenant.external_id,
        chat_session_id="test-session",
    )
    async with discord_turn_origin(
        committing_sessionmaker, tenant, account, responder_ma_agent_id="agent"
    ) as origin:
        first = await request_github_access_impl(
            runtime,  # type: ignore[arg-type]
            auth,
            origin_context_id=str(origin.id),
            repo_name="sample/repo",
            required_ability="write",
            remaining_work="Continue the task",
        )
        assert first.status == ("waiting" if before == "on" else "no_admin")
        assert first.request_id is not None
        async with committing_sessionmaker.begin() as session:
            await set_feature_value(
                session,
                tenant_id=tenant.id,
                target=FeatureTarget("workspace"),
                key="github_user_access",
                value=after,
                set_by=None,
                surface="cli",
            )
        second = await request_github_access_impl(
            runtime,  # type: ignore[arg-type]
            auth,
            origin_context_id=str(origin.id),
            repo_name="sample/repo",
            required_ability="write",
            remaining_work="Continue the task",
        )
    assert second.status == ("waiting" if after == "on" else "no_admin")
    assert second.request_id != first.request_id
    async with committing_sessionmaker() as session:
        old = await get_request(session, tenant_id=tenant.id, request_id=first.request_id)
        new = await get_request(session, tenant_id=tenant.id, request_id=second.request_id)
    assert old is not None and old.status == "cancelled"
    assert new is not None and new.status == "open"
    assert new.waits_for == ("person" if after == "on" else None)


async def test_switch_turns_off_during_reach_then_uses_main_path(
    committing_sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    async with committing_sessionmaker.begin() as session:
        tenant = await make_tenant(session, platform="discord")
        account = await make_account(session, tenant=tenant)
        await make_platform_principal(
            session, tenant=tenant, account=account, platform="discord", external_id="person"
        )
        agent_id = derive_agent_uuid(tenant_id=tenant.id, ma_agent_id="agent")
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
        await make_agent_github_grant(session, tenant_id=tenant.id, agent_id=agent_id, repo_id=101)
        await set_feature_value(
            session,
            tenant_id=tenant.id,
            target=FeatureTarget("workspace"),
            key="github_user_access",
            value="on",
            set_by=None,
            surface="cli",
        )
    auth = auth_identity(
        account.id,
        tenant.id,
        role=Role.USER,
        platform="discord",
        platform_user_id="person",
        external_id=tenant.external_id,
        chat_session_id="test-session",
    )
    runtime = SimpleNamespace(
        session_factory=committing_sessionmaker, settings=_settings(), fernet=None
    )
    engine = committing_sessionmaker.kw["bind"]
    waiting = asyncio.Event()
    epoch_calls = 0
    epoch_key = f"github-person:{tenant.id}:{agent_id}"

    def saw_epoch_lock(
        connection: object,
        cursor: object,
        statement: str,
        parameters: object,
        *args: object,
    ) -> None:
        nonlocal epoch_calls
        if "pg_advisory_xact_lock" in statement and epoch_key in str(parameters):
            epoch_calls += 1
            waiting.set()

    async with discord_turn_origin(
        committing_sessionmaker, tenant, account, responder_ma_agent_id="agent"
    ) as origin:
        async with committing_sessionmaker.begin() as holder:
            await holder.execute(
                text("SELECT pg_advisory_xact_lock(hashtextextended(:key, 0))"),
                {"key": epoch_key},
            )
            event.listen(engine.sync_engine, "before_cursor_execute", saw_epoch_lock)
            try:
                running = asyncio.create_task(
                    request_github_access_impl(
                        runtime,  # type: ignore[arg-type]
                        auth,
                        origin_context_id=str(origin.id),
                        repo_name="sample/repo",
                        required_ability="write",
                        remaining_work="Continue the task",
                    )
                )
                async with hang_limit("request to reach the epoch lock"):
                    await waiting.wait()
                await set_feature_value(
                    holder,
                    tenant_id=tenant.id,
                    target=FeatureTarget("workspace"),
                    key="github_user_access",
                    value="off",
                    set_by=None,
                    surface="cli",
                )
            except BaseException:
                event.remove(engine.sync_engine, "before_cursor_execute", saw_epoch_lock)
                raise
        try:
            result = await running
        finally:
            event.remove(engine.sync_engine, "before_cursor_execute", saw_epoch_lock)
    assert result.status == "personal_link" and "link GitHub" in result.message
    assert epoch_calls == 1, "Off hands over without a second 30-second reach"
    async with committing_sessionmaker() as session:
        rows = await list_asker_requests(session, tenant_id=tenant.id, account_id=account.id)
    assert len(rows) == 1 and rows[0].waits_for is None


@pytest.mark.parametrize(
    ("changed", "expected_status", "expected_wait"),
    [
        ("workspace_limit", "unavailable", None),
        ("grant_ceiling", "waiting", "admin"),
        ("own_level", "unavailable", None),
    ],
)
async def test_current_limit_and_own_answer_win_after_reach_was_started(
    committing_sessionmaker: async_sessionmaker[AsyncSession],
    changed: str,
    expected_status: str,
    expected_wait: str | None,
) -> None:
    now = datetime.now(UTC)
    async with committing_sessionmaker.begin() as session:
        tenant = await make_tenant(session, platform="discord")
        account = await make_account(session, tenant=tenant)
        await make_platform_principal(
            session, tenant=tenant, account=account, platform="discord", external_id="person"
        )
        agent_id = derive_agent_uuid(tenant_id=tenant.id, ma_agent_id="agent")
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
        await make_agent_github_grant(session, tenant_id=tenant.id, agent_id=agent_id, repo_id=101)
        await pair(
            session,
            tenant_id=tenant.id,
            account_id=account.id,
            platform=None,
            platform_user_id=None,
            github_user_id=42,
            login="person",
            made_by=account.id,
        )
        await make_github_repo_facts(session, tenant_id=tenant.id, repo_id=101, checked_at=now)
        await make_github_account_access(
            session,
            tenant_id=tenant.id,
            account_id=account.id,
            repo_id=101,
            checked_at=now,
            level="write",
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
    auth = auth_identity(
        account.id,
        tenant.id,
        role=Role.USER,
        platform="discord",
        platform_user_id="person",
        external_id=tenant.external_id,
        chat_session_id="test-session",
    )
    runtime = SimpleNamespace(
        session_factory=committing_sessionmaker, settings=_settings(), fernet=None
    )
    engine = committing_sessionmaker.kw["bind"]
    waiting = asyncio.Event()
    grant_key = f"github-tenant-grants:{tenant.id}"

    def saw_grants_lock(
        connection: object,
        cursor: object,
        statement: str,
        parameters: object,
        *args: object,
    ) -> None:
        if "pg_advisory_xact_lock" in statement and grant_key in str(parameters):
            waiting.set()

    async with discord_turn_origin(
        committing_sessionmaker, tenant, account, responder_ma_agent_id="agent"
    ) as origin:
        async with committing_sessionmaker.begin() as holder:
            await holder.execute(
                text("SELECT pg_advisory_xact_lock(hashtextextended(:key, 0))"),
                {"key": grant_key},
            )
            writer_pid = int(await holder.scalar(text("SELECT pg_backend_pid()")))
            event.listen(engine.sync_engine, "before_cursor_execute", saw_grants_lock)
            try:
                running = asyncio.create_task(
                    request_github_access_impl(
                        runtime,  # type: ignore[arg-type]
                        auth,
                        origin_context_id=str(origin.id),
                        repo_name="sample/repo",
                        required_ability="write",
                        remaining_work="Continue the task",
                    )
                )
                async with hang_limit("request to wait on the grants lock"):
                    await waiting.wait()
                    watcher = await asyncpg.connect(
                        dsn=engine.url.set(drivername="postgresql").render_as_string(
                            hide_password=False
                        )
                    )
                    try:
                        while not await watcher.fetchval(
                            "SELECT EXISTS (SELECT 1 FROM pg_stat_activity WHERE "
                            "$1::integer = ANY(pg_blocking_pids(pid)) AND "
                            "query LIKE '%pg_advisory_xact_lock%')",
                            writer_pid,
                        ):
                            assert not running.done()
                    finally:
                        await watcher.close()
                if changed == "workspace_limit":
                    await holder.execute(
                        text(
                            "UPDATE tenant_github_repos SET max_access = 'read' "
                            "WHERE tenant_id = :tenant_id AND repo_id = 101"
                        ),
                        {"tenant_id": tenant.id},
                    )
                elif changed == "grant_ceiling":
                    await holder.execute(
                        text(
                            "UPDATE agent_github_grants SET ceiling_access = 'read' "
                            "WHERE tenant_id = :tenant_id AND agent_id = :agent_id AND repo_id = 101"
                        ),
                        {"tenant_id": tenant.id, "agent_id": agent_id},
                    )
                else:
                    await holder.execute(
                        text(
                            "UPDATE github_account_access SET level = 'read' "
                            "WHERE tenant_id = :tenant_id AND account_id = :account_id AND repo_id = 101"
                        ),
                        {"tenant_id": tenant.id, "account_id": account.id},
                    )
            finally:
                event.remove(engine.sync_engine, "before_cursor_execute", saw_grants_lock)
        result = await running
    assert result.status == ("no_admin" if expected_wait == "admin" else expected_status)
    async with committing_sessionmaker() as session:
        rows = await list_asker_requests(session, tenant_id=tenant.id, account_id=account.id)
    if expected_wait is None:
        assert rows == []
    else:
        assert len(rows) == 1 and rows[0].waits_for is None


@pytest.mark.parametrize(
    "changed",
    [
        "half_states",
        "stale_answer",
        "switch_off",
        "switch_off_before_write",
        "identity_changed",
        "unlinked",
        "broken_link",
    ],
)
async def test_decision_snapshot_never_mixes_states_or_old_identity(
    committing_sessionmaker: async_sessionmaker[AsyncSession],
    changed: str,
) -> None:
    now = datetime.now(UTC)
    async with committing_sessionmaker.begin() as session:
        tenant = await make_tenant(session, platform="discord")
        account = await make_account(session, tenant=tenant)
        await make_platform_principal(
            session, tenant=tenant, account=account, platform="discord", external_id="person"
        )
        agent_id = derive_agent_uuid(tenant_id=tenant.id, ma_agent_id="agent")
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
        await make_agent_github_grant(session, tenant_id=tenant.id, agent_id=agent_id, repo_id=101)
        await pair(
            session,
            tenant_id=tenant.id,
            account_id=account.id,
            platform=None,
            platform_user_id=None,
            github_user_id=42,
            login="person",
            made_by=account.id,
        )
        await make_github_repo_facts(session, tenant_id=tenant.id, repo_id=101, checked_at=now)
        await make_github_account_access(
            session,
            tenant_id=tenant.id,
            account_id=account.id,
            repo_id=101,
            checked_at=now,
            level="read",
            fresh_until=now + timedelta(hours=1),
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
    paused = _PausedDecisionSessions(
        committing_sessionmaker,
        pause_at="begin" if changed in ("half_states", "switch_off_before_write") else "snapshot",
        pause_begin_at=3 if changed in ("half_states", "switch_off_before_write") else None,
    )
    runtime = SimpleNamespace(session_factory=paused, settings=_settings(), fernet=None)
    auth = auth_identity(
        account.id,
        tenant.id,
        role=Role.USER,
        platform="discord",
        platform_user_id="person",
        external_id=tenant.external_id,
        chat_session_id="test-session",
    )
    async with discord_turn_origin(
        committing_sessionmaker, tenant, account, responder_ma_agent_id="agent"
    ) as origin:
        running = asyncio.create_task(
            request_github_access_impl(
                runtime,  # type: ignore[arg-type]
                auth,
                origin_context_id=str(origin.id),
                repo_name="sample/repo",
                required_ability="write",
                remaining_work="Continue the task",
            )
        )
        try:
            async with hang_limit("decision read to reach its pause"):
                await paused.entered.wait()
            async with committing_sessionmaker.begin() as writer:
                if changed == "half_states":
                    await writer.execute(
                        text(
                            "UPDATE tenant_github_repos SET max_access = 'read' "
                            "WHERE tenant_id = :tenant_id AND repo_id = 101"
                        ),
                        {"tenant_id": tenant.id},
                    )
                    await writer.execute(
                        text(
                            "UPDATE github_account_access SET level = 'write' "
                            "WHERE tenant_id = :tenant_id AND account_id = :account_id AND repo_id = 101"
                        ),
                        {"tenant_id": tenant.id, "account_id": account.id},
                    )
                elif changed == "stale_answer":
                    await writer.execute(
                        text(
                            "UPDATE github_account_access SET checked_at = :old "
                            "WHERE tenant_id = :tenant_id AND account_id = :account_id AND repo_id = 101"
                        ),
                        {
                            "tenant_id": tenant.id,
                            "account_id": account.id,
                            "old": now - timedelta(hours=2),
                        },
                    )
                elif changed in ("switch_off", "switch_off_before_write"):
                    await set_feature_value(
                        writer,
                        tenant_id=tenant.id,
                        target=FeatureTarget("workspace"),
                        key="github_user_access",
                        value="off",
                        set_by=None,
                        surface="cli",
                    )
                elif changed == "identity_changed":
                    await pair(
                        writer,
                        tenant_id=tenant.id,
                        account_id=account.id,
                        platform=None,
                        platform_user_id=None,
                        github_user_id=43,
                        login="other",
                        made_by=account.id,
                    )
                    await writer.execute(
                        text(
                            "UPDATE github_account_access SET github_user_id = 43, level = 'read' "
                            "WHERE tenant_id = :tenant_id AND account_id = :account_id AND repo_id = 101"
                        ),
                        {"tenant_id": tenant.id, "account_id": account.id},
                    )
                else:
                    assert await unpair_person(
                        writer,
                        tenant_id=tenant.id,
                        account_id=account.id,
                        platform=None,
                        platform_user_id=None,
                    )
                    if changed == "broken_link":
                        await make_broken_github_sign_in(
                            writer,
                            account_id=account.id,
                            platform="discord",
                            platform_user_id="person",
                        )
        finally:
            paused.release.set()
        result = await running
    if changed == "half_states":
        assert result.status == "unavailable"
        assert result.message.startswith("This team allows you to read"), (
            "the limit at commit decides; an earlier own-account refusal is stale"
        )
    elif changed in ("stale_answer", "identity_changed"):
        assert result.status == "waiting" and "checking" in result.message
    elif changed in ("unlinked", "broken_link"):
        assert result.status == "waiting" and "couldn't show you the card" in result.message
    else:
        assert result.status == "personal_link" and "link GitHub" in result.message
        async with committing_sessionmaker() as session:
            rows = await list_asker_requests(session, tenant_id=tenant.id, account_id=account.id)
        assert all(row.waits_for is None for row in rows)


async def test_two_first_person_requests_wait_then_share_one_row(
    committing_sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    """The second tool call sees the first insertion after the grants lock releases."""
    async with committing_sessionmaker.begin() as session:
        tenant = await make_tenant(session, platform="discord")
        account = await make_account(session, tenant=tenant)
        await make_platform_principal(
            session, tenant=tenant, account=account, platform="discord", external_id="person"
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
    engine = committing_sessionmaker.kw["bind"]
    loop = asyncio.get_running_loop()
    entered = asyncio.Event()
    release = asyncio.Event()
    second_pid: asyncio.Future[int] = loop.create_future()
    lock_calls = 0

    class PausedGrantSession(AsyncSession):
        async def execute(  # type: ignore[override]
            self, statement: Any, params: Any = None, **kwargs: Any
        ) -> Any:
            nonlocal lock_calls
            key = params.get("key") if isinstance(params, dict) else None
            if key == f"github-tenant-grants:{tenant.id}" and lock_calls < 2:
                lock_calls += 1
                if lock_calls == 2:
                    second_pid.set_result(
                        int(await super().scalar(text("SELECT pg_backend_pid()")))
                    )
                result = await super().execute(statement, params, **kwargs)
                if lock_calls == 1:
                    entered.set()
                    await release.wait()
                return result
            return await super().execute(statement, params, **kwargs)

    sessions = async_sessionmaker(engine, class_=PausedGrantSession, expire_on_commit=False)
    runtime = SimpleNamespace(session_factory=sessions, settings=_settings(), fernet=None)
    auth = auth_identity(
        account.id,
        tenant.id,
        role=Role.USER,
        platform="discord",
        platform_user_id="person",
        external_id=tenant.external_id,
        chat_session_id="test-session",
    )
    async with discord_turn_origin(
        committing_sessionmaker, tenant, account, responder_ma_agent_id="agent"
    ) as origin:

        async def ask() -> Any:
            return await request_github_access_impl(
                runtime,  # type: ignore[arg-type]
                auth,
                origin_context_id=str(origin.id),
                repo_name="sample/repo",
                required_ability="write",
                remaining_work="Continue the task",
            )

        first = asyncio.create_task(ask())
        second: asyncio.Task[Any] | None = None
        try:
            async with hang_limit("first request to hold the grants lock"):
                gate = asyncio.create_task(entered.wait())
                try:
                    done, _ = await asyncio.wait({gate, first}, return_when=asyncio.FIRST_COMPLETED)
                    if first in done:
                        raise AssertionError(f"first request ended before the lock: {await first}")
                finally:
                    gate.cancel()
                    await asyncio.gather(gate, return_exceptions=True)
            second = asyncio.create_task(ask())
            watcher = await asyncpg.connect(
                dsn=engine.url.set(drivername="postgresql").render_as_string(hide_password=False)
            )
            try:
                async with hang_limit("second request to wait for the first grants lock"):
                    pid = await second_pid
                    while not await watcher.fetchval(
                        "SELECT cardinality(pg_blocking_pids($1::integer)) > 0", pid
                    ):
                        assert not second.done()
            finally:
                await watcher.close()
            release.set()
            answers = await asyncio.gather(first, second)
        finally:
            release.set()
            first.cancel()
            if second is not None:
                second.cancel()
            await asyncio.gather(
                first, *(() if second is None else (second,)), return_exceptions=True
            )
    assert all(answer.status == "waiting" for answer in answers)
    async with committing_sessionmaker() as session:
        rows = await list_asker_requests(session, tenant_id=tenant.id, account_id=account.id)
    assert len(rows) == 1
    assert {answer.request_id for answer in answers} == {rows[0].id}
