"""Imported timers: erased with the person they belong to, never with someone else's."""

from __future__ import annotations

import importlib.util
import uuid
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
from daimon.core.channel_backend import set_channel_backend
from daimon.core.continuity.watch_imports import ImportedTimer
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.privacy import collect_purge_preview
from daimon.core.purge import purge_account, purge_principal
from daimon.core.stores import agent_backends
from daimon.core.stores.domain import AgentBackendRevision, TenantRow
from daimon.core.stores.held_timers import (
    cancel_missing_timers,
    import_held_timer,
    list_unrunnable_timers,
    settle_held_timers,
)
from daimon.core.stores.task_continuations import record_continuation
from daimon.core.stores.thread_models import put_thread_consent, set_thread_model
from daimon.core.stores.thread_sessions import create_thread_session
from daimon.testing.factories import make_account, make_platform_principal, make_tenant
from mux.contracts.config import BackendConfig
from mux.contracts.ids import ChannelRef, Provider
from mux.profiles.gemini import INLINE_REUSE_ID
from mux.profiles.openai import PERSISTENT_WORKSPACE
from mux.profiles.selfhosted import LOOP as SELFHOSTED_LOOP
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker


def timer(source_id: str, user: str) -> ImportedTimer:
    return ImportedTimer(
        source_id=source_id,
        owner_discord_id=user,
        channel_id="900",
        thread_id=None,
        place_type="direct-message",
        fire_at=datetime.now(UTC) + timedelta(hours=2),
        note="remember",
    )


async def hold(
    factory: async_sessionmaker[AsyncSession],
    tenant: TenantRow,
    user: str,
    *,
    agent_id: str = "agent-1",
    place: str = "direct-message",
) -> None:
    async with factory.begin() as session:
        definition = timer(f"t-{user}", user).model_copy(update={"place_type": place})
        result = await import_held_timer(
            session, definition, tenant_id=tenant.id, agent_id=agent_id, now=datetime.now(UTC)
        )
    assert result.outcome == "held", result


async def run_agent_on(
    factory: async_sessionmaker[AsyncSession],
    tenant: TenantRow,
    backend: Provider | None,
    *,
    local: int = 1,
) -> None:
    async with factory.begin() as session:
        await agent_backends.put_revision(
            session,
            tenant_id=tenant.id,
            agent_id=derive_agent_uuid(tenant_id=tenant.id, ma_agent_id="agent-1"),
            local=local,
            backend=backend,
            model=None if backend in (None, "anthropic") else "m",
            digest="d",
            previous_local=None if local == 1 else local - 1,
            agent_name="a",
            preview_digest="d",
        )


async def unrunnable(factory: async_sessionmaker[AsyncSession], tenant: TenantRow) -> list[str]:
    async with factory() as session:
        return await list_unrunnable_timers(session, tenant_id=tenant.id, agent_id="agent-1")


async def count_rows(factory: async_sessionmaker[AsyncSession]) -> int:
    async with factory() as session:
        return int((await session.execute(text("select count(*) from held_timers"))).scalar_one())


async def test_erasing_an_account_removes_its_held_timers(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    tenant = await make_tenant(db_session, workspace_id="700000102")
    account = await make_account(db_session, tenant=tenant)
    other = await make_account(db_session, tenant=tenant)
    await make_platform_principal(
        db_session, platform="discord", external_id="999", tenant=tenant, account=account
    )
    await make_platform_principal(
        db_session, platform="discord", external_id="1000", tenant=tenant, account=other
    )
    await db_session.commit()
    await hold(db_session_factory, tenant, "999")
    await hold(db_session_factory, tenant, "1000")

    preview = await collect_purge_preview(sm=db_session_factory, account_id=account.id)
    assert preview.held_timers.count == 1, "the preview names the held timer"

    report = await purge_account(
        doors=(), confirmation=None, sm=db_session_factory, account_id=account.id
    )

    assert report.db.held_timers == 1
    assert await count_rows(db_session_factory) == 1, "the other person's timer stays"


async def test_erasing_a_principal_removes_only_its_held_timers(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    tenant = await make_tenant(db_session, workspace_id="700000102")
    principal = await make_platform_principal(
        db_session, platform="discord", external_id="999", tenant=tenant
    )
    await db_session.commit()
    await hold(db_session_factory, tenant, "999")
    await hold(db_session_factory, tenant, "1000")

    report = await purge_principal(
        doors=(), sm=db_session_factory, principal_id=principal.id, kind="platform"
    )

    assert report.db.held_timers == 1
    assert await count_rows(db_session_factory) == 1


async def outcomes(factory: async_sessionmaker[AsyncSession]) -> dict[str, str | None]:
    async with factory() as session:
        rows = await session.execute(text("select source_id, outcome from held_timers"))
        return {source_id: outcome for source_id, outcome in rows}


async def test_go_live_and_full_import_touch_only_their_own_agents_timers(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    tenant = await make_tenant(db_session, workspace_id="700000102")
    await db_session.commit()
    await hold(db_session_factory, tenant, "1", agent_id="agent-1")
    await hold(db_session_factory, tenant, "2", agent_id="agent-2")
    now = datetime.now(UTC)

    async with db_session_factory.begin() as session:
        cancelled = await cancel_missing_timers(
            session, tenant_id=tenant.id, agent_id="agent-1", keep=set(), now=now
        )
    assert cancelled == 1
    assert await outcomes(db_session_factory) == {"t-1": "cancelled", "t-2": None}

    counts = await settle_held_timers(
        db_session_factory, tenant_id=tenant.id, agent_id="agent-2", agent_name="b", now=now
    )
    assert counts == {"scheduled": 1}
    assert await outcomes(db_session_factory) == {"t-1": "cancelled", "t-2": "scheduled"}


async def test_timers_stay_held_for_an_agent_that_cannot_run_them(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    tenant = await make_tenant(db_session, workspace_id="700000102")
    await db_session.commit()
    await hold(db_session_factory, tenant, "dm", place="direct-message")
    await hold(db_session_factory, tenant, "room", place="channel")
    await hold(db_session_factory, tenant, "thread", place="thread")
    await run_agent_on(db_session_factory, tenant, "openai")

    named = await unrunnable(db_session_factory, tenant)
    counts = await settle_held_timers(
        db_session_factory,
        tenant_id=tenant.id,
        agent_id="agent-1",
        agent_name="a",
        now=datetime.now(UTC),
        skip=named,
    )

    assert named == ["t-dm", "t-room", "t-thread"]
    assert counts == {}, "none is scheduled"
    assert await outcomes(db_session_factory) == {"t-dm": None, "t-room": None, "t-thread": None}


async def test_a_timer_is_held_only_where_the_backend_cannot_run_it(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    """Managed Agents, Gemini and a self-hosted agent run timers; OpenAI does not."""
    tenant = await make_tenant(db_session, workspace_id="700000102")
    await db_session.commit()
    await hold(db_session_factory, tenant, "room", place="channel")
    channel = ChannelRef(tenant_id=str(tenant.id), platform="discord", channel_id="900")

    cases: list[tuple[Provider, str, str, bool]] = [
        ("selfhosted", "gateway/model", SELFHOSTED_LOOP.profile_id, False),
        ("gemini", "gemini-2.5-pro", INLINE_REUSE_ID, False),
        ("openai", "gpt-5", PERSISTENT_WORKSPACE.profile_id, True),
    ]
    for backend, model, profile, held in cases:
        async with db_session_factory.begin() as session:
            await set_channel_backend(
                session, channel, BackendConfig(backend=backend, model=model, profile=profile)
            )
        found = await unrunnable(db_session_factory, tenant)
        assert found == (["t-room"] if held else []), backend


@pytest.mark.parametrize(
    ("backend", "runs"),
    [(None, True), ("anthropic", True), ("selfhosted", True), ("gemini", True), ("openai", False)],
)
async def test_an_agent_runs_its_timers_unless_its_shell_cannot_be_left_out(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    backend: Provider | None,
    runs: bool,
) -> None:
    tenant = await make_tenant(db_session, workspace_id="700000102")
    await db_session.commit()
    await run_agent_on(db_session_factory, tenant, backend)
    await hold(db_session_factory, tenant, "dm", place="direct-message")
    assert await unrunnable(db_session_factory, tenant) == ([] if runs else ["t-dm"])


async def test_a_channels_own_backend_wins_over_the_agents_for_its_timers(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    tenant = await make_tenant(db_session, workspace_id="700000102")
    await db_session.commit()
    await hold(db_session_factory, tenant, "room", place="channel")  # channel "900"
    await hold(db_session_factory, tenant, "thread", place="thread")  # a thread in it
    channel = ChannelRef(tenant_id=str(tenant.id), platform="discord", channel_id="900")
    held = ["t-room", "t-thread"]

    await run_agent_on(db_session_factory, tenant, "openai")
    assert await unrunnable(db_session_factory, tenant) == held, "no channel setting: the agent's"
    async with db_session_factory.begin() as session:
        await set_channel_backend(session, channel, BackendConfig())  # Managed Agents
    assert await unrunnable(db_session_factory, tenant) == [], (
        "the channel runs it though the agent won't"
    )
    async with db_session_factory.begin() as session:
        await set_channel_backend(session, channel, BackendConfig(backend="openai", model="gpt-5"))
    await run_agent_on(db_session_factory, tenant, "anthropic", local=2)
    assert await unrunnable(db_session_factory, tenant) == held, "the channel's other backend wins"


async def test_a_timer_stays_held_where_its_turn_would_be_refused(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    """Its thread's session belongs to another channel, so no provider would answer there."""
    tenant = await make_tenant(db_session, workspace_id="700000102")
    await db_session.commit()
    await hold(db_session_factory, tenant, "thread", place="thread")  # in conversation "900"
    assert await unrunnable(db_session_factory, tenant) == []
    async with db_session_factory.begin() as session:
        owner = await session.scalar(text("SELECT account_id FROM held_timers"))
        await create_thread_session(
            session, tenant_id=tenant.id, platform="discord", thread_id="900",
            account_id=owner, ma_session_id="sesn_1", channel_id="901",
            created_at=datetime.now(UTC) - timedelta(minutes=1),
        )  # fmt: skip
    assert await unrunnable(db_session_factory, tenant) == ["t-thread"]


async def test_a_model_picked_in_a_thread_decides_for_the_timers_held_there(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    """Held by the same rule as a timer set there today."""
    tenant = await make_tenant(db_session, workspace_id="700000102")
    await db_session.commit()
    await hold(db_session_factory, tenant, "room", place="channel")
    await hold(db_session_factory, tenant, "thread", place="thread")  # in conversation "900"
    async with db_session_factory.begin() as session:
        await set_thread_model(
            session,
            tenant_id=tenant.id,
            platform="discord",
            thread_id="900",
            model="gpt-5",
            provider="openai",
            agent_id=tenant.id,
        )
        await put_thread_consent(
            session,
            platform="discord",
            thread_id="900",
            revision=AgentBackendRevision(
                tenant_id=tenant.id,
                agent_id=derive_agent_uuid(tenant_id=tenant.id, ma_agent_id="agent-1"),
                local=1,
                backend="openai",
                model="gpt-5",
                agent_name="a",
                preview_digest="p",
                digest="d",
                previous_local=None,
                created_at=datetime.now(UTC),
            ),
        )
    assert await unrunnable(db_session_factory, tenant) == ["t-thread"]


async def test_the_migration_settles_due_dm_timers_and_no_others(
    db_session: AsyncSession,
) -> None:
    spec = importlib.util.spec_from_file_location(
        "migration_0211",
        Path(__file__).parents[1] / "alembic/versions/0211_callback_watch_imports.py",
    )
    assert spec and spec.loader
    migration = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(migration)
    tenant = await make_tenant(db_session, workspace_id="700000102")
    account = await make_account(db_session, tenant=tenant)
    now = datetime.now(UTC)
    for thread, due in (
        ("dm:old", now - timedelta(days=30)),
        ("dm:later", now + timedelta(days=1)),
        ("4242", now - timedelta(days=30)),
    ):
        await record_continuation(
            db_session,
            tenant_id=tenant.id,
            platform="discord",
            parent_channel_id=thread,
            thread_id=thread,
            requester_account_id=account.id,
            requester_external_user_id="999",
            target_ma_agent_id="agent-1",
            target_name="a",
            reason="timer",
            idempotency_key=uuid.uuid4(),
            available_at=due,
        )

    await db_session.execute(text(migration.SETTLE_DUE_DM_TIMERS))

    rows = await db_session.execute(text("select thread_id, status from task_continuations"))
    assert {thread: status for thread, status in rows} == {
        "dm:old": "skipped",
        "dm:later": "pending",
        "4242": "pending",
    }
