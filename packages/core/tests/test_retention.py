"""The retention sweep deletes what is past its lifetime and keeps the rest."""

from __future__ import annotations

import uuid
from datetime import UTC, datetime, timedelta

import pytest
from daimon.core._models import (
    AgentChatBundle,
    DirectMessageConversation,
    RetentionRun,
    Tenant,
    ThreadSession,
    TurnOutcome,
    WebAudit,
    WebThread,
)
from daimon.core.config import Settings, load_settings
from daimon.core.defaults.provisioning import provision_tenant
from daimon.core.ma_identity import derive_tenant_uuid
from daimon.core.retention import sweep
from daimon.core.stores import agent_chat_conversations
from daimon.core.stores import retention as retention_store
from daimon.testing.factories import (
    make_account,
    make_dm_conversation,
    make_tenant,
    make_web_person,
)
from sqlalchemy import select, update
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

NOW = datetime(2026, 6, 1, tzinfo=UTC)


@pytest.fixture
def settings(monkeypatch: pytest.MonkeyPatch) -> Settings:
    monkeypatch.setenv("DAIMON_DATABASE__URL", "postgresql+asyncpg://u:p@h:5432/d")
    monkeypatch.setenv("DAIMON_ANTHROPIC__API_KEY", "sk-test")
    monkeypatch.setenv("DAIMON_FEATURES__CONVERSATION_RETENTION", "30")
    return load_settings(_env_file=None)


def _mapping(
    tenant_id: uuid.UUID, thread: str, *, last_turn: datetime, active: bool
) -> ThreadSession:
    return ThreadSession(
        tenant_id=tenant_id,
        platform="discord",
        thread_id=thread,
        ma_session_id=f"sesn_{thread}",
        last_turn_at=last_turn,
        active_turn_message_id="m1" if active else None,
    )


async def test_sweep_deletes_aged_records_and_keeps_fresh_ones(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    settings: Settings,
) -> None:
    tenant = await make_tenant(db_session)
    db_session.add_all(
        [
            WebAudit(tenant_id=tenant.id, at=NOW - timedelta(days=91), action="a", target="old"),
            WebAudit(tenant_id=tenant.id, at=NOW - timedelta(days=1), action="a", target="new"),
            _mapping(tenant.id, "idle", last_turn=NOW - timedelta(days=31), active=False),
            _mapping(tenant.id, "busy", last_turn=NOW - timedelta(days=31), active=True),
            _mapping(tenant.id, "recent", last_turn=NOW - timedelta(days=2), active=False),
        ]
    )
    await db_session.flush()

    await sweep(db_session_factory, settings, now=NOW)

    targets = set(await db_session.scalars(select(WebAudit.target)))
    assert targets == {"new"}, "admin history past 90 days goes, newer stays"
    threads = set(await db_session.scalars(select(ThreadSession.thread_id)))
    assert threads == {"busy", "recent"}, "only an idle mapping with no running turn goes"


async def test_an_expired_report_bundle_is_deleted_and_a_live_one_kept(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    settings: Settings,
) -> None:
    tenant = await make_tenant(db_session)
    for days in (-1, 1):
        await agent_chat_conversations.put_bundle(
            db_session,
            tenant_id=tenant.id,
            agent_id="agent",
            sha256="a" * 64,
            content=bytes([days + 1]),
            expires_at=NOW + timedelta(days=days),
        )

    await sweep(db_session_factory, settings, now=NOW)

    kept = list(await db_session.scalars(select(AgentChatBundle.content)))
    assert kept == [b"\x02"], "only the bundle past its expiry goes"


async def test_zero_keeps_records_forever(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    settings: Settings,
) -> None:
    tenant = await make_tenant(db_session)
    db_session.add(
        WebAudit(tenant_id=tenant.id, at=NOW - timedelta(days=900), action="a", target="t")
    )
    await db_session.flush()
    kept = settings.model_copy(
        update={"retention": settings.retention.model_copy(update={"admin_history_days": 0})}
    )

    await sweep(db_session_factory, kept, now=NOW)

    assert await db_session.scalar(select(WebAudit.target)) == "t", "0 turns the rule off"


async def test_archived_tenant_is_retired_unless_installed_again(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    settings: Settings,
) -> None:
    gone = await make_tenant(db_session, workspace_id="gone")
    back_id = derive_tenant_uuid(platform="discord", workspace_id="back")
    back = await make_tenant(db_session, workspace_id="back", id=back_id)
    await db_session.execute(
        update(Tenant)
        .where(Tenant.id.in_([gone.id, back.id]))
        .values(archived_at=datetime.now(UTC) - timedelta(days=40))
    )
    await db_session.flush()
    # A reinstall restarts the archive clock before it clears the archive.
    await provision_tenant(db_session_factory, platform="discord", workspace_id="back")

    await sweep(db_session_factory, settings, now=datetime.now(UTC))

    retired = dict((await db_session.execute(select(Tenant.id, Tenant.retired_at))).tuples().all())
    assert retired[gone.id] is not None, "a tenant archived past the window is retired, not deleted"
    assert retired[back.id] is None, "a tenant being installed again is kept"


async def test_a_failing_rule_is_logged_and_the_others_still_run(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    settings: Settings,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """One broken rule must not cost the day's other rules, and is retried."""
    tenant = await make_tenant(db_session)
    db_session.add_all(
        [
            WebAudit(tenant_id=tenant.id, at=NOW - timedelta(days=91), action="a", target="old"),
            _mapping(tenant.id, "idle", last_turn=NOW - timedelta(days=31), active=False),
        ]
    )
    await db_session.flush()

    async def broken(*_: object, **__: object) -> int:
        raise RuntimeError("boom")

    monkeypatch.setattr(retention_store, "delete_web_audit", broken)
    await sweep(db_session_factory, settings, now=NOW)

    assert await db_session.scalar(select(ThreadSession.thread_id)) is None, (
        "a rule after the failing one still ran"
    )
    assert await db_session.scalar(select(WebAudit.target)) == "old", (
        "the failed rule deleted nothing"
    )
    rows = await db_session.execute(select(RetentionRun.rule, RetentionRun.last_success_at))
    runs = dict(rows.tuples().all())
    assert runs["web_audit"] is None, "a failed rule records an attempt and no success"
    assert runs["conversations"] == NOW, "a finished rule records its success"


async def test_each_rule_is_due_once_a_day_across_restarts(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    settings: Settings,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The last run is stored, so a new process does not rerun a rule that finished,
    and a failed rule waits out the retry delay only."""
    tenant = await make_tenant(db_session)
    old = WebAudit(tenant_id=tenant.id, at=NOW - timedelta(days=91), action="a", target="first")
    db_session.add(old)
    await db_session.flush()
    await sweep(db_session_factory, settings, now=NOW)
    assert await db_session.scalar(select(WebAudit.target)) is None, "the first sweep deletes"

    db_session.add(
        WebAudit(tenant_id=tenant.id, at=NOW - timedelta(days=95), action="a", target="later")
    )
    await db_session.flush()
    await sweep(db_session_factory, settings, now=NOW + timedelta(hours=23))
    assert await db_session.scalar(select(WebAudit.target)) == "later", (
        "a rule that finished under a day ago does not run again"
    )
    await sweep(db_session_factory, settings, now=NOW + timedelta(hours=25))
    assert await db_session.scalar(select(WebAudit.target)) is None, "a day on, the rule runs again"

    calls: list[int] = []

    async def broken(*_: object, **__: object) -> int:
        calls.append(1)
        raise RuntimeError("boom")

    monkeypatch.setattr(retention_store, "delete_web_audit", broken)
    start = NOW + timedelta(days=3)
    for minutes in (0, 10, 31):
        await sweep(db_session_factory, settings, now=start + timedelta(minutes=minutes))
    assert len(calls) == 2, "a failed rule is retried after the delay, not on every pass"


async def test_batches_continue_past_rows_a_rule_keeps(
    db_session: AsyncSession,
) -> None:
    """A batch starts after the last row the previous one deleted, so kept rows are not reread."""
    tenant = await make_tenant(db_session)
    db_session.add_all(
        [
            _mapping(tenant.id, f"busy{n}", last_turn=NOW - timedelta(days=100 + n), active=True)
            for n in range(3)
        ]
        + [
            _mapping(tenant.id, f"idle{n}", last_turn=NOW - timedelta(days=50 + n), active=False)
            for n in range(5)
        ]
    )
    await db_session.flush()

    position = retention_store.Position()
    sizes: list[int] = []
    for _ in range(3):
        sizes.append(
            await retention_store.delete_idle_thread_sessions(
                db_session, tenant_id=tenant.id, before=NOW, limit=2, cursor=position
            )
        )
        if position.after is not None:
            assert position.after >= NOW - timedelta(days=54), "the position follows the deletes"
    assert sizes == [2, 2, 1], "each batch takes the next idle rows, oldest first"
    left = set(await db_session.scalars(select(ThreadSession.thread_id)))
    assert left == {"busy0", "busy1", "busy2"}, "rows the rule keeps are never deleted"


def _cli_outcome(session_id: str, started_at: datetime) -> TurnOutcome:
    return TurnOutcome(
        id=uuid.uuid4(),
        tenant_id=None,
        platform="cli",
        session_id=session_id,
        origin="routine",
        reason="completed",
        started_at=started_at,
        ended_at=started_at,
        duration_ms=0,
        recovered=False,
        release="test",
        usage_refs=[],
    )


async def test_conversation_clock_covers_private_chats_web_threads_and_cli_outcomes(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    settings: Settings,
) -> None:
    """Past `conversation_retention` (30 days here) idle DMs, live web chats and
    tenantless outcomes go; recent, running and owner-deleted ones keep their own rules."""
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    person = await make_web_person(db_session, tenant=tenant, account=account)
    old, recent = NOW - timedelta(days=31), NOW - timedelta(days=2)
    for route in ("dm-old", "dm-new", "dm-running"):
        await make_dm_conversation(
            db_session, tenant=tenant, account_id=account.id, route_key=route, scope_id=route
        )
    for route, stamp, active in (
        ("dm-old", old, None),
        ("dm-new", recent, None),
        ("dm-running", old, NOW + timedelta(minutes=5)),
    ):
        await db_session.execute(
            update(DirectMessageConversation)
            .where(DirectMessageConversation.route_key == route)
            .values(updated_at=stamp, claimed_at=active)
        )
    db_session.add_all(
        WebThread(
            tenant_id=tenant.id,
            person_id=person.id,
            agent_id="a",
            agent_name="a",
            title=title,
            updated_at=stamp,
            deleted_at=deleted,
        )
        for title, stamp, deleted in (
            ("old", old, None),
            ("new", recent, None),
            ("old-but-deleted-lately", old, NOW - timedelta(days=5)),
        )
    )
    outcomes = [("cli-old", old), ("cli-new", recent)]
    for name, stamp in outcomes:
        record = _cli_outcome(name, stamp)
        db_session.add(record)
    await db_session.flush()

    await sweep(db_session_factory, settings, now=NOW)

    db_session.expire_all()
    dms = set(await db_session.scalars(select(DirectMessageConversation.route_key)))
    assert dms == {"dm-new", "dm-running"}, (
        "an idle private chat goes; a recent or running one stays"
    )
    titles = set(await db_session.scalars(select(WebThread.title)))
    assert titles == {"new", "old-but-deleted-lately"}, (
        "an idle live web chat goes; a recent one, and one deleted within its own window, stay"
    )
    left = set(await db_session.scalars(select(TurnOutcome.session_id)))
    assert left == {"cli-new"}, "an old outcome no tenant owns goes with the deployment clock"
