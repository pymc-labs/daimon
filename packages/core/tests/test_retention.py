"""The retention sweep deletes what is past its lifetime and keeps the rest."""

from __future__ import annotations

import uuid
from datetime import UTC, datetime, timedelta

import pytest
from daimon.core import retention
from daimon.core._models import (
    AgentChatBundle,
    Connection,
    ConnectorToken,
    DirectMessageConversation,
    DoorOffer,
    ErasureWork,
    RetentionRun,
    SecurityAuditEvent,
    Tenant,
    ThreadSession,
    TurnOutcome,
    WebAudit,
    WebThread,
)
from daimon.core.config import McpIdentitySettings, Settings, load_settings
from daimon.core.defaults.provisioning import provision_tenant
from daimon.core.ma_identity import derive_tenant_uuid
from daimon.core.retention import sweep
from daimon.core.stores import agent_chat_conversations, connections, erasure_work, security_audit
from daimon.core.stores import retention as retention_store
from daimon.testing.crypto import make_fernet
from daimon.testing.factories import (
    make_account,
    make_dm_conversation,
    make_erasure_receiver,
    make_security_audit_event,
    make_tenant,
    make_web_person,
)
from daimon.testing.mcp_sign_ins import record_sign_in, store_token
from sqlalchemy import delete, event, select, text, update
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker
from structlog.testing import capture_logs

NOW = datetime(2026, 6, 1, tzinfo=UTC)
CUTOFF = datetime(2026, 3, 3, tzinfo=UTC)


@pytest.fixture
def settings(monkeypatch: pytest.MonkeyPatch) -> Settings:
    monkeypatch.setenv("DAIMON_DATABASE__URL", "postgresql+asyncpg://u:p@h:5432/d")
    monkeypatch.setenv("DAIMON_ANTHROPIC__API_KEY", "sk-test")
    monkeypatch.setenv("DAIMON_FEATURES__CONVERSATION_RETENTION", "30")
    monkeypatch.setenv("DAIMON_RETENTION__SECURITY_AUDIT_DAYS", "90")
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


def _receiver_work(
    number: int,
    *,
    at: datetime | None = None,
    account_id: uuid.UUID | None = None,
    op: str = "preview",
) -> ErasureWork:
    return ErasureWork(
        request_id=uuid.UUID(int=number),
        account_id=account_id,
        workspace="chat:workspace-1",
        server="records",
        issuer="example-issuer",
        origin="https://records.example:443",
        op=op,
        acknowledged_by='["db-user", "operator"]' if at is not None else None,
        acknowledged_at=at,
    )


async def _receiver_ids(session: AsyncSession) -> set[uuid.UUID]:
    return set(await session.scalars(select(ErasureWork.request_id)))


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
    account = await make_account(db_session, tenant=tenant, id=uuid.UUID(int=11))
    db_session.add_all(
        [
            _receiver_work(1, at=CUTOFF - timedelta(microseconds=1)),
            _receiver_work(2, at=CUTOFF),
            _receiver_work(3, at=CUTOFF + timedelta(microseconds=1)),
            _receiver_work(4, account_id=account.id),
            _receiver_work(5, account_id=uuid.UUID(int=12)),
            _receiver_work(6, account_id=uuid.UUID(int=13), op="erase"),
        ]
    )
    await db_session.flush()

    await sweep(db_session_factory, settings, now=NOW)

    assert await _receiver_ids(db_session) == {
        uuid.UUID(int=2),
        uuid.UUID(int=3),
        uuid.UUID(int=4),
        uuid.UUID(int=5),
        uuid.UUID(int=6),
    }, "only acknowledgement strictly before the cutoff expires"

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


async def test_an_expired_door_offer_is_deleted_and_a_fresh_one_kept(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    settings: Settings,
) -> None:
    account = await make_account(db_session)
    for subject, minutes_old in (("expired", 31), ("fresh", 29)):
        seen_at = NOW - timedelta(minutes=minutes_old)
        db_session.add(
            DoorOffer(
                tenant_id=account.tenant_id,
                account_id=account.id,
                conversation="dm:900",
                agent_id=uuid.UUID(int=7),
                server="records",
                kind="file",
                subject=subject,
                facts={"title": subject},
                asked_at=seen_at - timedelta(seconds=1),
                seen_at=seen_at,
            )
        )
    await db_session.flush()

    await sweep(db_session_factory, settings, now=NOW)

    assert list(await db_session.scalars(select(DoorOffer.subject))) == ["fresh"]


async def test_a_token_with_no_finished_sign_in_goes_after_a_day(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    settings: Settings,
) -> None:
    account = await make_account(db_session)
    fernet = make_fernet()
    kept: set[uuid.UUID] = set()
    for hours, finished, owned, stays in (
        (25, False, True, False),  # disconnected, or a sign-in that failed at its last step
        (23, False, True, True),  # its callback may still be running
        (400, True, True, True),  # a finished sign-in, however old
        (400, None, False, True),  # the agent's own token has no sign-in record
    ):
        agent_id = uuid.uuid4()
        owner = {"tenant_id": account.tenant_id, "agent_id": agent_id}
        if finished is not None:
            await record_sign_in(db_session, account_id=account.id, finished=finished, **owner)
        row = await store_token(
            db_session,
            fernet,
            account_id=account.id if owned else None,
            now=NOW - timedelta(hours=hours),
            **owner,
        )
        if stays:
            kept.add(row)

    await sweep(db_session_factory, settings, now=NOW)

    assert set(await db_session.scalars(select(ConnectorToken.id))) == kept


async def test_a_sign_in_to_a_connection_stays_and_goes_with_the_connection(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    settings: Settings,
) -> None:
    """Nothing marks it finished: it is stored finished or not at all."""
    account = await make_account(db_session)
    conn = await connections.create_connection(
        db_session,
        tenant_id=account.tenant_id,
        key="docs",
        name="Docs",
        url="https://docs.example.com/mcp",
        sign_in="person",
        signed_server=None,
        added_by=None,
    )
    old = NOW - timedelta(days=400)
    owner = {"tenant_id": account.tenant_id, "account_id": account.id, "agent_id": conn.id}
    row = await store_token(db_session, make_fernet(), url=conn.url, now=old, **owner)

    await sweep(db_session_factory, settings, now=NOW)
    assert list(await db_session.scalars(select(ConnectorToken.id))) == [row]

    await db_session.execute(delete(Connection).where(Connection.id == conn.id))
    await sweep(db_session_factory, settings, now=NOW)
    assert list(await db_session.scalars(select(ConnectorToken.id))) == []


async def test_a_signed_in_persons_token_survives_the_request_sweep(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    settings: Settings,
) -> None:
    account = await make_account(db_session)
    owner = {"tenant_id": account.tenant_id, "account_id": account.id, "agent_id": uuid.uuid4()}
    await record_sign_in(db_session, **owner)
    row = await store_token(db_session, make_fernet(), **owner)
    later = datetime.now(UTC) + timedelta(days=2000)

    await sweep(db_session_factory, settings, now=later)

    assert list(await db_session.scalars(select(ConnectorToken.id))) == [row]


async def test_zero_keeps_records_forever(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    settings: Settings,
) -> None:
    tenant = await make_tenant(db_session)
    db_session.add(
        WebAudit(tenant_id=tenant.id, at=NOW - timedelta(days=900), action="a", target="t")
    )
    db_session.add(_receiver_work(1, at=CUTOFF - timedelta(days=900)))
    await db_session.flush()
    kept = settings.model_copy(
        update={
            "retention": settings.retention.model_copy(
                update={"admin_history_days": 0, "security_audit_days": 0}
            )
        }
    )

    await sweep(db_session_factory, kept, now=NOW)

    assert await db_session.scalar(select(WebAudit.target)) == "t", "0 turns the rule off"
    assert await _receiver_ids(db_session) == {uuid.UUID(int=1)}, (
        "security retention at zero keeps audits"
    )

    await sweep(db_session_factory, settings, now=NOW)
    assert await _receiver_ids(db_session) == set(), "enabling the policy expires the old audit"


async def test_archived_tenant_is_retired_unless_installed_again(
    db_clean: None,
    db_committing_engine: AsyncEngine,
    settings: Settings,
) -> None:
    sm = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    receiver = make_erasure_receiver()
    settings = settings.model_copy(
        update={
            "mcp_identity": McpIdentitySettings(servers=[receiver]),
        }
    )
    async with sm.begin() as session:
        gone = await make_tenant(session, workspace_id="1")
        await make_account(session, tenant=gone, id=uuid.UUID(int=1))
        back_id = derive_tenant_uuid(platform="discord", workspace_id="back")
        back = await make_tenant(session, workspace_id="back", id=back_id)
        await session.execute(
            update(Tenant)
            .where(Tenant.id.in_([gone.id, back.id]))
            .values(archived_at=NOW - timedelta(days=40))
        )
        await session.flush()

    await provision_tenant(sm, platform="discord", workspace_id="back")

    with capture_logs() as logs:
        await sweep(sm, settings, now=NOW)

    async with sm() as observer:
        retired = dict(
            (await observer.execute(select(Tenant.id, Tenant.retired_at))).tuples().all()
        )
        assert retired[gone.id] is not None, (
            "a tenant archived past the window is retired, not deleted"
        )
        assert retired[back.id] is None, "a tenant being installed again is kept"

        assert await erasure_work.pending_ids(observer) == (
            uuid.UUID("3732b570-4f02-562a-86b0-cf1b31cef65b"),
        ), "automatic retirement uses the enrolled workspace receiver"
    assert [entry for entry in logs if entry["event"] == "tenant_retirement.erasure_pending"] == [
        {
            "event": "tenant_retirement.erasure_pending",
            "tenant_id": str(gone.id),
            "log_level": "warning",
        }
    ]
    assert [entry["count"] for entry in logs if entry["event"] == "tenants.retired"] == [1]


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


async def test_global_receiver_retention_batches_without_tenants(
    db_clean: None,
    db_committing_engine: AsyncEngine,
    settings: Settings,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    sessions = async_sessionmaker(db_committing_engine)
    async with sessions.begin() as session:
        assert await session.scalar(select(Tenant.id)) is None
        session.add_all([_receiver_work(i, at=CUTOFF - timedelta(days=1)) for i in range(1, 6)])
        session.add(_receiver_work(6, at=CUTOFF))
    prune = erasure_work.prune_acknowledgements
    counts: list[int] = []

    async def record_batch(session: AsyncSession, *, older_than: datetime, limit: int) -> int:
        removed = await prune(session, older_than=older_than, limit=limit)
        counts.append(removed)
        return removed

    monkeypatch.setattr(retention, "BATCH", 2)
    monkeypatch.setattr(erasure_work, "prune_acknowledgements", record_batch)
    await sweep(sessions, settings, now=NOW)

    assert counts == [2, 2, 1], "the global rule needs no tenant and commits bounded batches"
    async with sessions() as session:
        assert await _receiver_ids(session) == {uuid.UUID(int=6)}
        with pytest.raises(ValueError, match=r"^older_than must include a timezone$"):
            await prune(session, older_than=CUTOFF.replace(tzinfo=None), limit=2)


@pytest.mark.parametrize("failure", ["global", "tenant", "both"])
async def test_security_retention_preserves_committed_progress_and_retries(
    db_clean: None,
    db_committing_engine: AsyncEngine,
    settings: Settings,
    monkeypatch: pytest.MonkeyPatch,
    failure: str,
) -> None:
    sessions = async_sessionmaker(db_committing_engine)
    old = CUTOFF - timedelta(days=1)
    async with sessions.begin() as session:
        tenant = await make_tenant(session, id=uuid.UUID(int=11), workspace_id="home")
        await make_security_audit_event(session, tenant_id=tenant.id, occurred_at=old)
        session.add(WebAudit(tenant_id=tenant.id, at=old, action="a", target="old"))
        session.add_all([_receiver_work(i, at=old) for i in (1, 2, 3)])

    prune_global = erasure_work.prune_acknowledgements
    earlier_batch_visible: set[uuid.UUID] | None = None

    async def break_later_batch(session: AsyncSession, *, older_than: datetime, limit: int) -> int:
        nonlocal earlier_batch_visible
        async with sessions() as observer:
            remaining = await _receiver_ids(observer)
        if remaining == {uuid.UUID(int=3)}:
            earlier_batch_visible = remaining
            raise RuntimeError("controlled global failure")
        return await prune_global(session, older_than=older_than, limit=limit)

    async def break_tenant(*_: object, **__: object) -> int:
        raise RuntimeError("controlled tenant failure")

    monkeypatch.setattr(retention, "BATCH", 2)
    with monkeypatch.context() as patch:
        if failure in ("global", "both"):
            patch.setattr(erasure_work, "prune_acknowledgements", break_later_batch)
        if failure in ("tenant", "both"):
            patch.setattr(security_audit, "prune_events", break_tenant)
        with capture_logs() as events:
            await sweep(sessions, settings, now=NOW)

    global_failed = failure in ("global", "both")
    tenant_failed = failure in ("tenant", "both")
    remaining = {uuid.UUID(int=3)} if global_failed else set()
    assert earlier_batch_visible == (remaining if global_failed else None)
    logs = [event for event in events if event["event"] == "erasure_acknowledgements.deleted"]
    assert logs == [
        {
            "event": "erasure_acknowledgements.deleted",
            "log_level": "info",
            "count": 2 if global_failed else 3,
            "days": 90,
        }
    ]
    reason = {
        "global": "Receiver acknowledgement retention failed",
        "tenant": "1 tenants failed",
        "both": "1 tenants failed. Receiver acknowledgement retention failed",
    }[failure]
    assert [event for event in events if event["event"] == "retention.rule_incomplete"] == [
        {
            "event": "retention.rule_incomplete",
            "log_level": "warning",
            "rule": "security_audit",
            "reason": reason,
        }
    ]
    assert not any(event["event"] == "retention.rule_failed" for event in events)
    assert sum(event["event"] == "retention.tenant_failed" for event in events) == int(
        tenant_failed
    )
    async with sessions() as session:
        assert await _receiver_ids(session) == remaining
        assert (await session.scalar(select(SecurityAuditEvent.id)) is not None) is tenant_failed
        assert await session.get(RetentionRun, "security_audit") is not None
        assert (await session.get(RetentionRun, "security_audit")).last_success_at is None
        assert (await session.get(RetentionRun, "web_audit")).last_success_at == NOW
        assert await session.scalar(select(WebAudit.target)) is None

    with capture_logs() as retry_events:
        retried_at = NOW + timedelta(minutes=31)
        await sweep(sessions, settings, now=retried_at)
    assert [
        event["count"]
        for event in retry_events
        if event["event"] == "erasure_acknowledgements.deleted"
    ] == ([1] if global_failed else [])
    async with sessions() as session:
        assert await _receiver_ids(session) == set()
        assert await session.scalar(select(SecurityAuditEvent.id)) is None
        assert (await session.get(RetentionRun, "security_audit")).last_success_at == retried_at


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


@pytest.mark.parametrize("failure", ["capture", "status", "completed_before_status"])
async def test_automatic_retirement_distinguishes_capture_and_warning_failure(
    db_clean: None,
    db_committing_engine: AsyncEngine,
    settings: Settings,
    monkeypatch: pytest.MonkeyPatch,
    failure: str,
) -> None:
    sm = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    receiver = make_erasure_receiver()
    settings = settings.model_copy(update={"mcp_identity": McpIdentitySettings(servers=[receiver])})
    account_id = uuid.UUID(int=1)
    request_id = uuid.UUID("3732b570-4f02-562a-86b0-cf1b31cef65b")
    async with sm.begin() as writer:
        target = await make_tenant(writer, workspace_id="1")
        other = await make_tenant(writer, workspace_id="2")
        await make_account(writer, id=account_id, tenant=target)
        await writer.execute(
            update(Tenant)
            .where(Tenant.id.in_([target.id, other.id]))
            .values(
                archived_at=NOW - timedelta(days=40),
            )
        )

    queries = []
    capture_available = failure != "capture"
    ensure = erasure_work.ensure_work
    has_pending = getattr(erasure_work, "has_pending_for_workspace", None)

    async def maybe_fail_capture(session, **kwargs):
        if not capture_available:
            raise ValueError("invalid receiver origin")
        return await ensure(session, **kwargs)

    async def maybe_fail_status(session, *, workspace):
        queries.append(workspace)
        if workspace == "discord:1":
            if failure == "status":
                await session.execute(text("SELECT 1 / 0"))
            if failure == "completed_before_status":
                async with sm.begin() as writer:
                    saved = await erasure_work.get_pending(writer, request_id=request_id)
                    assert isinstance(saved, erasure_work.ErasureWorkRow)
                    assert await erasure_work.apply_answer(
                        writer,
                        work=saved,
                        body=b'{"v":1,"op":"preview","erased":false,"counts":{"records":3}}',
                    )
                    saved = await erasure_work.get_pending(writer, request_id=request_id)
                    assert isinstance(saved, erasure_work.ErasureWorkRow)
                    assert await erasure_work.apply_answer(
                        writer,
                        work=saved,
                        body=b'{"v":1,"op":"erase","erased":true,"counts":{"records":0}}',
                    )
        return await has_pending(session, workspace=workspace)

    monkeypatch.setattr(erasure_work, "ensure_work", maybe_fail_capture)
    monkeypatch.setattr(erasure_work, "has_pending_for_workspace", maybe_fail_status, raising=False)
    with capture_logs() as logs:
        await sweep(sm, settings, now=NOW)
    failures = [item for item in logs if item["event"] == "retention.tenant_failed"]
    unavailable = [
        item["tenant_id"]
        for item in logs
        if item["event"] == "tenant_retirement.erasure_status_unavailable"
    ]
    assert [item["count"] for item in logs if item["event"] == "tenants.retired"] == [
        1 if failure == "capture" else 2
    ]
    assert [item["tenant_id"] for item in failures] == (
        [str(target.id)] if failure == "capture" else []
    )
    assert unavailable == ([str(target.id)] if failure == "status" else [])
    assert ("discord:1" in queries) is (failure != "capture")
    assert all(item["event"] != "tenant_retirement.erasure_pending" for item in logs)
    async with sm() as observer:
        finished = dict(
            (await observer.execute(select(Tenant.id, Tenant.retired_at))).tuples().all()
        )
        assert (finished[target.id] is None) is (failure == "capture")
        assert finished[other.id] is not None
        pending = await erasure_work.pending_ids(observer)
        assert pending == ((request_id,) if failure == "status" else ())
    if failure == "capture":
        capture_available = True
        with capture_logs() as recovered:
            await sweep(sm, settings, now=NOW + timedelta(days=1))
        assert [line["count"] for line in recovered if line["event"] == "tenants.retired"] == [1]
        assert [
            line["tenant_id"]
            for line in recovered
            if line["event"] == "tenant_retirement.erasure_pending"
        ] == [str(target.id)]
        async with sm() as observer:
            assert await erasure_work.pending_ids(observer) == (request_id,)


async def test_automatic_retirement_logs_no_private_failure_details(
    db_clean: None,
    db_committing_engine: AsyncEngine,
    settings: Settings,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    sm = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    settings = settings.model_copy(
        update={"mcp_identity": McpIdentitySettings(servers=[make_erasure_receiver()])}
    )
    async with sm.begin() as writer:
        tenant = await make_tenant(writer, workspace_id="1")
        await make_account(writer, id=uuid.UUID(int=1), tenant=tenant)
        await writer.execute(
            update(Tenant)
            .where(Tenant.id == tenant.id)
            .values(
                archived_at=NOW - timedelta(days=40),
            )
        )

    sentinels = (
        "account-private-marker",
        "issuer-private-marker",
        "https://private.example",
        "credential-private-marker",
    )

    async def fail_capture(*args, **kwargs):
        raise ValueError(" ".join(sentinels))

    monkeypatch.setattr(erasure_work, "ensure_work", fail_capture)
    with capture_logs() as logs:
        await sweep(sm, settings, now=NOW)
    failure = [item for item in logs if item["event"] == "retention.tenant_failed"]
    assert failure == [
        {
            "event": "retention.tenant_failed",
            "tenant_id": str(tenant.id),
            "error_type": "StoreError",
            "log_level": "warning",
        }
    ]
    assert all(sentinel not in repr(logs) for sentinel in sentinels)
    assert any(item["event"] == "retention.rule_incomplete" for item in logs)


@pytest.mark.parametrize(
    "change",
    [
        "replaced_due",
        "restored",
        "rearchived",
        "completed",
        "corrupted",
        "legacy_rearchive_due",
        "null_archive",
        "matched_completion",
    ],
)
async def test_retention_rechecks_the_candidate_generation(
    db_clean: None,
    db_committing_engine: AsyncEngine,
    settings: Settings,
    monkeypatch: pytest.MonkeyPatch,
    change: str,
) -> None:
    from daimon.core import tenant_retirement
    from daimon.core.stores import tenant_retirement as store
    from daimon.core.stores import tenants

    sm = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    settings = settings.model_copy(
        update={"mcp_identity": McpIdentitySettings(servers=[make_erasure_receiver()])}
    )
    old = NOW - timedelta(days=40)
    async with sm.begin() as writer:
        tenant = await make_tenant(writer, workspace_id="1")
        await make_account(writer, id=uuid.UUID(int=1), tenant=tenant)
        await writer.execute(
            update(Tenant)
            .where(Tenant.id == tenant.id)
            .values(
                archived_at=None if change == "null_archive" else old,
                retired_at=old - timedelta(seconds=1) if change == "legacy_rearchive_due" else None,
            )
        )
    original = tenants.list_expired_archived_tenants
    observed = []
    starts, reads, winner = [], [], []
    real_begin = store.begin_retirement
    real_batch = store.purge_batch
    real_pending = erasure_work.has_pending_for_workspace

    async def change_after_selection(session, **kwargs):
        picked = await original(session, **kwargs)
        observed.extend(picked)
        if change not in ("legacy_rearchive_due", "null_archive", "matched_completion"):
            reader_pid = await session.scalar(text("SELECT pg_backend_pid()"))
            async with sm.begin() as writer:
                assert await writer.scalar(text("SELECT pg_backend_pid()")) != reader_pid
                updates = {
                    "replaced_due": {"created_at": tenant.created_at + timedelta(microseconds=1)},
                    "restored": {"archived_at": None, "retired_at": None},
                    "rearchived": {"archived_at": old + timedelta(seconds=1)},
                    "completed": {"retired_at": old},
                    "corrupted": {"retired_at": old - timedelta(seconds=1)},
                }[change]
                await writer.execute(update(Tenant).where(Tenant.id == tenant.id).values(**updates))
        return picked

    start_writes = []

    def observe_write(conn, cursor, statement, params, context, executemany):
        if statement.startswith(("INSERT ", "UPDATE ", "DELETE ")):
            start_writes.append(statement)

    async def observe_start(session, **kwargs):
        connection = (await session.connection()).sync_connection
        event.listen(connection, "before_cursor_execute", observe_write)
        try:
            started = await real_begin(session, **kwargs)
        finally:
            event.remove(connection, "before_cursor_execute", observe_write)
        if isinstance(started, store.RetirementStart):
            starts.append(started.archived_at)
        return started

    async def complete_concurrently(session, **kwargs):
        if change == "matched_completion" and not winner:
            waiting_pid = await session.scalar(text("SELECT pg_backend_pid()"))
            async with sm() as observer:
                assert await observer.scalar(text("SELECT pg_backend_pid()")) != waiting_pid
            winner.append(None)
            winner[0] = await tenant_retirement.retire_with_result(
                sm, tenant_id=tenant.id, doors=settings.mcp_identity.doors
            )
            assert winner[0] is not None
            outcome = await real_batch(session, **kwargs)
            assert outcome is None, "the automatic batch observes the matching manual completion"
            return outcome
        return await real_batch(session, **kwargs)

    async def pending(session, *, workspace):
        reads.append(workspace)
        return await real_pending(session, workspace=workspace)

    monkeypatch.setattr(tenants, "list_expired_archived_tenants", change_after_selection)
    monkeypatch.setattr(store, "begin_retirement", observe_start)
    monkeypatch.setattr(store, "purge_batch", complete_concurrently)
    monkeypatch.setattr(erasure_work, "has_pending_for_workspace", pending)
    with capture_logs() as logs:
        await sweep(sm, settings, now=NOW)
    assert len(observed) == (0 if change == "null_archive" else 1)
    should_retire = change in ("legacy_rearchive_due", "matched_completion")
    if not should_retire:
        assert start_writes == [], "an altered or ineligible candidate permits no start write"
        assert starts == [], "an altered or ineligible candidate cannot start retirement"
    assert [item["count"] for item in logs if item["event"] == "tenants.retired"] == (
        [1] if should_retire else []
    )
    assert starts == {"legacy_rearchive_due": [old], "matched_completion": [old, old]}.get(
        change, []
    ), "an altered candidate never writes a fresh start"
    assert reads == (["discord:1"] if should_retire else [])
    async with sm() as observer:
        pending = await erasure_work.pending_ids(observer)
        assert pending == (
            (uuid.UUID("3732b570-4f02-562a-86b0-cf1b31cef65b"),) if should_retire else ()
        )
