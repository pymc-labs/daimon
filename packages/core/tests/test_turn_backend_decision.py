"""The turn's backend decision is a read-only prefix of live selection."""

from __future__ import annotations

import uuid
from collections.abc import Callable
from datetime import UTC, datetime

import pytest
from daimon.core.channel_backend import (
    AgentBackendRefused,
    ThreadBackend,
    TurnBackendDecision,
    _record_turn_backend,
    channel_ref,
    decide_turn_backend,
    resolve_turn_backend,
    set_channel_backend,
)
from daimon.core.stores.agent_backends import revision_view
from daimon.core.stores.domain import AgentBackendRevision, BackendAgent
from daimon.testing.factories import make_tenant
from mux.contracts.config import BackendConfig, ConfigRevision, resolve_default
from mux.contracts.ids import ChannelRef, Provider
from sqlalchemy import event
from sqlalchemy.engine import Connection, Engine
from sqlalchemy.ext.asyncio import AsyncSession

from .sql_read_assertions import assert_read_only_selects


def _revision(
    tenant_id: uuid.UUID,
    agent_id: uuid.UUID,
    *,
    backend: Provider = "anthropic",
    linked: bool = False,
) -> AgentBackendRevision:
    return AgentBackendRevision(
        tenant_id=tenant_id,
        agent_id=agent_id,
        local=1,
        backend=backend,
        profile="anthropic.managed_agents" if backend == "anthropic" else "gemini.inline_reuse",
        model=None if backend == "anthropic" else "gemini-3.8-flash",
        agent_name="test-agent",
        digest="saved",
        preview_digest="source" if linked else "saved",
        previous_local=None,
        created_at=datetime(2026, 12, 30, tzinfo=UTC),
    )


type SqlListener = Callable[[object, object, str, object, object, bool], None]


def _capture(session: AsyncSession) -> tuple[list[str], Engine | Connection, SqlListener]:
    statements: list[str] = []

    def listener(
        _conn: object,
        _cursor: object,
        statement: str,
        _parameters: object,
        _context: object,
        _executemany: bool,
    ) -> None:
        statements.append(statement)

    bind = session.sync_session.get_bind()
    event.listen(bind, "before_cursor_execute", listener)
    return statements, bind, listener


async def test_direct_decision_refuses_invalid_identity_before_any_read() -> None:
    class NoDatabase:
        def __getattr__(self, _name: str) -> object:
            raise AssertionError("identity refusal accessed a database")

    tenant_id = uuid.uuid4()
    other_tenant_id = uuid.uuid4()
    channel = ChannelRef(tenant_id=str(tenant_id), platform="discord", channel_id="identity")
    agent = BackendAgent(
        tenant_id=tenant_id,
        agent_id=uuid.uuid4(),
        name="helper",
        configuration_digest="scoped",
    )
    foreign = agent.model_copy(update={"tenant_id": other_tenant_id})
    foreign_channel = ChannelRef(
        tenant_id=str(other_tenant_id), platform="discord", channel_id="identity"
    )
    for candidate_channel, candidate_agent, expected in (
        (channel, "helper", "agent_identity_required"),
        (channel, foreign, "tenant_mismatch"),
        (foreign_channel, agent, "tenant_mismatch"),
    ):
        with pytest.raises(AgentBackendRefused) as raised:
            await decide_turn_backend(NoDatabase(), candidate_channel, candidate_agent)
        assert raised.value.reason == expected


async def test_record_refuses_a_decision_for_another_channel_before_any_read() -> None:
    class NoDatabase:
        def __getattr__(self, _name: str) -> object:
            raise AssertionError("channel refusal accessed a database")

    tenant_id = uuid.uuid4()
    channel = ChannelRef(tenant_id=str(tenant_id), platform="discord", channel_id="first")
    other = ChannelRef(tenant_id=str(tenant_id), platform="discord", channel_id="second")
    decision = TurnBackendDecision(channel, None, resolve_default(None), False, "agent")
    with pytest.raises(AssertionError, match="channel mismatch"):
        await _record_turn_backend(NoDatabase(), other, decision)


async def test_record_refuses_a_revision_from_another_channel_before_any_read() -> None:
    class NoDatabase:
        def __getattr__(self, _name: str) -> object:
            raise AssertionError("channel refusal accessed a database")

    tenant_id = uuid.uuid4()
    channel = ChannelRef(tenant_id=str(tenant_id), platform="discord", channel_id="first")
    other = ChannelRef(tenant_id=str(uuid.uuid4()), platform="discord", channel_id="second")
    revision = ConfigRevision.create(other, 1, resolve_default(None))
    decision = TurnBackendDecision(channel, revision, None, False, "channel")
    with pytest.raises(AssertionError, match="channel mismatch"):
        await _record_turn_backend(NoDatabase(), channel, decision)


@pytest.mark.parametrize(
    "statement",
    [
        "SELECT pg_advisory_xact_lock(42)",
        "SELECT pg_advisory_xact_lock_shared(42)",
        "SELECT pg_try_advisory_xact_lock(42)",
        "SELECT pg_try_advisory_xact_lock_shared(42)",
        "SELECT id FROM turns FOR UPDATE",
        "SELECT id FROM turns FOR NO KEY UPDATE",
        "SELECT id FROM turns FOR SHARE",
        "SELECT id FROM turns FOR KEY SHARE",
        "SELECT id FROM turns for\n\tkey\tshare",
        "LOCK TABLE turns IN SHARE MODE",
        "SELECT 1; LOCK TABLE turns IN SHARE MODE",
    ],
)
def test_read_only_sql_assertion_rejects_lock_forms(statement: str) -> None:
    with pytest.raises(AssertionError):
        assert_read_only_selects([statement])


@pytest.mark.parametrize("statement", ["SELECT 1", "select id FROM turns WHERE id = 42"])
def test_read_only_sql_assertion_accepts_plain_reads(statement: str) -> None:
    assert_read_only_selects([statement])


@pytest.mark.parametrize(
    "state", ["default", "pin", "agent", "conversation", "source_refusal", "provider_refusal"]
)
async def test_decide_reads_without_dirtying_or_locking_its_session(
    db_session: AsyncSession, state: str
) -> None:
    tenant = await make_tenant(db_session)
    agent_id = uuid.uuid4()
    agent = BackendAgent(
        tenant_id=tenant.id,
        agent_id=agent_id,
        name="test-agent",
        configuration_digest="source",
    )
    channel = channel_ref(tenant.id, "discord", "chan-1")
    if state == "pin":
        await set_channel_backend(db_session, channel, BackendConfig())
    await db_session.commit()
    row = _revision(
        tenant.id,
        agent_id,
        backend="gemini" if state == "provider_refusal" else "anthropic",
        linked=state == "source_refusal",
    )
    thread = ThreadBackend("conversation", row) if state == "conversation" else None
    shown = row if state in ("agent", "source_refusal", "provider_refusal") else None
    statements, bind, listener = _capture(db_session)
    decision: TurnBackendDecision | None = None
    try:
        async with revision_view(db_session, shown):
            if state in ("source_refusal", "provider_refusal"):
                with pytest.raises(AgentBackendRefused) as raised:
                    await decide_turn_backend(db_session, channel, agent, thread=thread)
                assert raised.value.reason == (
                    "source_unavailable" if state == "source_refusal" else "provider_not_configured"
                )
            else:
                decision = await decide_turn_backend(db_session, channel, agent, thread=thread)
    finally:
        event.remove(bind, "before_cursor_execute", listener)
    assert_read_only_selects(statements)
    assert not db_session.new and not db_session.dirty and not db_session.deleted
    if state in ("source_refusal", "provider_refusal"):
        return
    assert decision is not None
    if state == "pin":
        assert decision.revision is not None and decision.revision.local == 1
        assert decision.selection is None and decision.source == "channel"
    elif state in ("agent", "conversation"):
        assert decision.revision is None
        assert decision.selection is not None
        assert (decision.selection.backend, decision.selection.profile) == (
            "anthropic",
            "anthropic.managed_agents",
        )
        assert decision.source == "agent"
        assert decision.stored_origin == ("thread" if state == "conversation" else "agent")
        assert decision.ever_shared is False
    elif state == "default":
        assert decision.revision is None and decision.selection is None
        assert decision.source == "default" and decision.ever_shared is False


async def test_live_selection_locks_before_its_first_deciding_read(
    db_session: AsyncSession,
) -> None:
    tenant = await make_tenant(db_session)
    await db_session.commit()
    agent = BackendAgent(
        tenant_id=tenant.id,
        agent_id=uuid.uuid4(),
        name="test-agent",
        configuration_digest="source",
    )
    channel = channel_ref(tenant.id, "discord", "chan-1")
    statements, bind, listener = _capture(db_session)
    try:
        assert await resolve_turn_backend(db_session, channel, agent, enabled=True) == (
            None,
            False,
            "default",
        )
    finally:
        event.remove(bind, "before_cursor_execute", listener)
    lock_at = next(
        index
        for index, statement in enumerate(statements)
        if "pg_try_advisory_xact_lock_shared" in statement
    )
    first_read_at = next(
        index
        for index, statement in enumerate(statements)
        if "channel_config_revision" in statement
    )
    assert lock_at < first_read_at
