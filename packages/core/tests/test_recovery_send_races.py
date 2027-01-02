"""Regression: recovery adopts only a session matching the current decision, and decides again before its send."""

import asyncio
import contextlib
import uuid
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from unittest.mock import AsyncMock

import httpx
import pytest
from anthropic import AsyncAnthropic
from daimon.core import handoff_context
from daimon.core.access_policy import TenantAccessPolicy
from daimon.core.authz import Surface, build_agent_ref, build_subject, build_turn_place
from daimon.core.mcp_hold import hold_key
from daimon.core.session_preparation_gate import PreparationGate
from daimon.core.session_snapshot import SessionSnapshot
from daimon.core.stores import mux_state
from daimon.core.stores.pending_carry_overs import (
    delete_pending_carry_over,
    get_pending_carry_over,
    record_pending_carry_over,
)
from daimon.core.stores.thread_sessions import (
    create_thread_session,
    get_live_thread_session,
    get_thread_session_by_id,
    mark_turn_active,
    read_session_seals,
    record_snapshot,
)
from daimon.core.turn import prepare as prep_mod
from daimon.core.turn import run as run_module
from daimon.core.turn.admission import AdmissionGrant
from daimon.core.turn.bookkeeping import TurnMarker, release_turn_marker
from daimon.core.turn.errors import AdmissionDenied, SessionBusyError, SessionPreparationFailed
from daimon.core.turn.persistence import BindingSuperseded
from daimon.core.turn.run import _replace_dead_session, _replace_dead_session_locked
from daimon.core.turn.termination import TerminationReason
from daimon.core.turn_hold import TurnHold
from daimon.core.who_answers import NO_HOLD
from daimon.testing.access_policy import seed_access_policy
from daimon.testing.factories import make_account, make_tenant, make_thread_session
from daimon.testing.ma_models import ma_agent, ma_environment
from daimon.testing.room_spaces import put_room_in_space
from daimon.testing.turn_fakes import RecordingLifecycle, run_prepared
from mux.contracts.ids import ChannelRef, ThreadRef
from mux.state.lease import Slot
from sqlalchemy import event
from sqlalchemy.ext.asyncio import async_sessionmaker
from sqlalchemy.util import await_only
from structlog.testing import capture_logs

from .test_action_time_races import (
    _SPACE_ROOM,
    _mark_foreign,
    _mark_shared,
    give_writable_store,
    setup,
)
from .test_session_compat import make_snapshot
from .test_session_preparation import (
    _NOW,
    _agent,
    _insert_memory_pointers,
    _register,
    _seed_legacy_memory,
)
from .turn.test_run_prepared_turn import (
    _admission,
    _archived_session_log,
    _deps,
    _prepared_turn,
    _recovery_lifecycle,
    _router,
)


@pytest.mark.parametrize("stored", [True, False], ids=["store", "no-store"])
async def test_recovery_adopt_seal_present_before_recovery(
    db_session, db_committing_engine, stored
):
    tenant, account, factory, transport, deps, admitted, bind, policy = await setup(
        db_session, db_committing_engine
    )
    first = await bind(admitted())
    moved = _agent(model_id="claude-opus-4-6")
    _register(transport.state, moved)
    second = await bind(admitted(moved))
    assert not second.admission.memory_read_only
    assert not transport.state.sessions[second.ma_session_id].metadata.get("daimon_sealed")
    if stored:
        await give_writable_store(factory, transport, second, tenant=tenant, account=account)
    await policy("seal")

    async def recover():
        return await _replace_dead_session(
            deps,
            first,
            tenant_id=tenant.id,
            platform="discord",
            thread_id="thread-1",
            dead_session_id=first.ma_session_id,
            dead_mapping_id=first.mapping_id,
        )

    # A stale PreparedTurn is precisely the recovery input. The existing live
    # replacement was built before the seal: with a writable store it must never be
    # adopted as-is; with none it is adopted and takes the seal.
    if stored:
        with pytest.raises(SessionBusyError):
            await recover()
        return
    recovered = await recover()
    assert recovered.adopted and recovered.ma_session_id == second.ma_session_id
    assert recovered.admission.memory_read_only
    pending = transport.state.pending_agent_update[second.ma_session_id]
    assert pending["metadata"]["daimon_sealed"] == "vault"


@pytest.mark.parametrize("stored", [True, False], ids=["store", "no-store"])
async def test_recovery_adopts_an_already_sealed_replacement_unless_it_holds_a_store(
    db_session, db_committing_engine, stored
):
    tenant, account, factory, transport, deps, admitted, bind, policy = await setup(
        db_session, db_committing_engine
    )
    first = await bind(admitted())
    await policy("seal")
    moved = _agent(model_id="claude-opus-4-6")
    _register(transport.state, moved)
    second = await bind(admitted(moved))
    assert second.admission.memory_read_only
    if stored:
        async with factory.begin() as session:
            await _seed_legacy_memory(
                session,
                transport,
                second,
                shared_id="memstore_old",
                personal_id=None,
                read_only=True,
            )
            await _insert_memory_pointers(
                session, tenant=tenant, account=account, shared_id="memstore_old", personal_id=None
            )
    async with factory() as session:
        row = await get_thread_session_by_id(session, id=second.mapping_id)
    assert row.effective_config.memory_store_id == ("memstore_old" if stored else None)
    assert row.effective_config.memory_read_only is stored
    assert transport.state.sessions[second.ma_session_id].metadata.get("daimon_sealed") == "vault"

    async def recover():
        return await _replace_dead_session(
            deps,
            first,
            tenant_id=tenant.id,
            platform="discord",
            thread_id="thread-1",
            dead_session_id=first.ma_session_id,
            dead_mapping_id=first.mapping_id,
        )

    if stored:
        with pytest.raises(SessionBusyError):
            await recover()
        return
    recovered = await recover()
    assert recovered.adopted and recovered.ma_session_id == second.ma_session_id
    assert recovered.admission.memory_read_only


#: What the dead session's row recorded: a session made with the ordinary credential.
_RECORDED = make_snapshot()


async def _dead_session_turn(
    db_session,
    db_committing_engine,
    *,
    thread_id: str,
    vault: bool,
    replay: bool = False,
    dead: bool = True,
    refused: bool = False,
    channel: str = "vault",
    archived: bool = False,
    recorded_agent_id: str | None = "ag_1",
    snapshot: SessionSnapshot | None = _RECORDED,
    logs_read: list[str] | None = None,
):
    """A turn bound to a dead `sess_old`; its recovery creates `sess_1`."""
    db_session_factory = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    row = await make_thread_session(
        db_session,
        tenant=tenant,
        account=account,
        platform="discord",
        thread_id=thread_id,
        ma_session_id="sess_old",
        ma_agent_id=recorded_agent_id,
    )
    if snapshot is not None:
        await record_snapshot(
            db_session,
            id=row.id,
            snapshot=snapshot,
            identity_fingerprint="old",
            mutable_fingerprint="old",
        )
    await db_session.commit()
    bodies, batches = [], []
    router = _router(
        session_bodies=bodies,
        dead_session_ids={"sess_old"} if dead and not archived else set(),
        archived_session_ids={"sess_old"} if archived else None,
        sent_batches=batches,
        events_by_session={"sess_old": _archived_session_log()} if replay else None,
        refused_session_ids=frozenset({"sess_old"} if refused else ()),
        logs_read=logs_read,
    )
    deps = _deps(sessionmaker=db_session_factory, router=router)
    agent = ma_agent(id="ag_1", name="daimon", tenant_id=tenant.id)
    env = ma_environment(id="env_1", tenant_id=tenant.id)
    admission = _admission(account_id=account.id, agent=agent, env=env)
    if vault:
        place = build_turn_place(channel_id=channel, thread_id=thread_id)
        grant = AdmissionGrant(
            tenant_id=tenant.id,
            subject=build_subject(is_admin=False, platform_user_id="user-1"),
            surface=Surface.CHANNEL,
            turn_place=place,
            agent=build_agent_ref(agent.name, agent.metadata, "daimon"),
            run_place=place,
            channel_id=channel,
            thread_id=thread_id,
            is_dm=False,
            human_invocation=True,
        )
        admission = replace(
            admission, grant=grant, origin_channel_id=channel, origin_thread_id=thread_id
        )
    prepared = _prepared_turn(
        deps=deps,
        admission=admission,
        tenant_id=tenant.id,
        external_user_id="user-1",
        ma_session_id="sess_old",
        mapping_id=row.id,
        session_account_id=account.id,
    )
    return tenant, db_session_factory, deps, prepared, bodies, batches


async def _in_space(factory, tenant, prepared, space):
    """The turn in a Discord room that stored facts put in `space`; None: they have lapsed."""
    grant = replace(prepared.admission.grant, platform="discord")
    async with factory.begin() as db:
        await put_room_in_space(
            db,
            tenant_id=tenant.id,
            guild_id=tenant.external_id,
            room=grant.channel_id,
            space=space or "south",
            people=["user-1"],
            threads=[grant.thread_id],
            now=datetime.now(UTC) - timedelta(hours=space is None),
        )
    return replace(prepared, admission=replace(prepared.admission, grant=grant))


@pytest.mark.parametrize(("recorded_agent_id", "carries"), [(None, True), ("ag_2", False)])
async def test_recovery_uses_the_turns_responder_only_when_its_old_row_is_unstamped(
    db_session, db_committing_engine, recorded_agent_id: str | None, carries: bool
) -> None:
    tenant, _, deps, prepared, _, _ = await _dead_session_turn(
        db_session,
        db_committing_engine,
        thread_id="thread-recovery-responder",
        vault=False,
        replay=True,
        recorded_agent_id=recorded_agent_id,
    )
    recovered = await _replace_dead_session_locked(
        deps,
        prepared,
        tenant_id=tenant.id,
        platform="discord",
        thread_id="thread-recovery-responder",
        dead_session_id="sess_old",
        dead_mapping_id=prepared.mapping_id,
    )
    assert (recovered.previous_session is not None) is carries
    assert recovered.clean_start is not carries
    if carries:
        assert "MARKER-K7VD22" in recovered.previous_session


_MEMBER = TurnHold("discord", "room", client=False)
_CLIENT = TurnHold("discord", "room", client=True)


@pytest.mark.parametrize("recorded_agent_id", ["ag_1", None], ids=["stamped", "unstamped"])
@pytest.mark.parametrize(
    ("made_under", "now_under", "carries"),
    [
        pytest.param({"mcp_hold": "discord:room:member"}, _MEMBER, True, id="same-hold"),
        pytest.param({}, None, True, id="no-hold"),
        pytest.param({"mcp_hold": "discord:room:member"}, _CLIENT, False, id="member-client"),
        pytest.param({"mcp_hold": "discord:room:client"}, _MEMBER, False, id="client-member"),
        pytest.param({}, _MEMBER, False, id="none-member"),
        pytest.param({"mcp_hold": "discord:room:member"}, None, False, id="member-none"),
        pytest.param(None, None, False, id="not-recorded"),
    ],
)
async def test_recovery_replays_only_under_the_hold_the_dead_session_was_made_under(
    db_session, db_committing_engine, made_under, now_under, carries, recorded_agent_id
) -> None:
    thread_id = "thread-recovery-hold"
    tenant, factory, deps, prepared, _, _ = await _dead_session_turn(
        db_session,
        db_committing_engine,
        thread_id=thread_id,
        vault=False,
        replay=True,
        recorded_agent_id=recorded_agent_id,
        snapshot=None if made_under is None else make_snapshot(**made_under),
    )
    recovered = await _replace_dead_session_locked(
        deps,
        replace(prepared, admission=replace(prepared.admission, hold=now_under)),
        tenant_id=tenant.id,
        platform="discord",
        thread_id=thread_id,
        dead_session_id="sess_old",
        dead_mapping_id=prepared.mapping_id,
    )
    assert recovered.clean_start is not carries
    assert (recovered.previous_session is not None) is carries
    assert recovered.transfer_kind == ("transcript" if carries else None)
    async with factory() as db:
        row = await get_thread_session_by_id(db, id=recovered.mapping_id)
    assert row is not None and row.effective_config is not None
    assert row.effective_config.mcp_hold == hold_key(now_under), "the successor records its own"


@pytest.mark.parametrize("made_under", [None, "discord:room:client"], ids=["unknown", "different"])
async def test_recovery_says_the_same_for_an_unknown_hold_as_for_a_different_one(
    db_session, db_committing_engine, made_under
) -> None:
    from daimon.core.stores.domain import Role
    from daimon.core.turn_origin import turn_origin

    thread_id = "thread-recovery-told"
    tenant, factory, deps, prepared, _, batches = await _dead_session_turn(
        db_session,
        db_committing_engine,
        thread_id=thread_id,
        vault=True,
        replay=True,
        channel=_SPACE_ROOM,
        snapshot=None if made_under is None else make_snapshot(mcp_hold=made_under),
    )
    async with turn_origin(
        factory,
        tenant_id=tenant.id,
        account_id=prepared.admission.account_id,
        platform="discord",
        parent_channel_id=_SPACE_ROOM,
        thread_id=thread_id,
        responder_ma_agent_id=prepared.admission.agent.id,
        responder_name=prepared.admission.agent.name,
        role=Role.USER,
        sender_foreign=False,
        shared_channel=False,
    ):
        outcome = await run_prepared(
            deps,
            prepared,
            tenant_id=tenant.id,
            thread_id=thread_id,
            user_message="Earlier conversation context. Please go on",
            request_text="Please go on",
        )
    assert outcome.recovered and outcome.continuity.clean_start
    assert outcome.continuity.transfer_kind is None
    (sent,) = _texts(batches, "sess_1")
    assert sent.startswith("<turn_controls>")
    assert (
        '"session_state": {"state": "replaced", "applied": [], "lost": ["earlier conversation", '
        '"tool results", "files", "pending retry text", "hand-off summary", "carried context"]}'
    ) in sent
    assert sent.endswith("carried context were left behind.\n</turn_controls>\nPlease go on")


@pytest.mark.parametrize("change", ["hold", "seal", "pin"])
async def test_recovery_decides_again_after_waiting_for_the_preparation_lock(
    db_session, db_committing_engine, change
) -> None:
    """The change is committed while recovery asks for the lock, after it decided the turn. A
    requester marked foreign starts clean: the member's log is not read, and the message, its
    controls and the session's record are all the guest's. A seal is stamped on a successor
    that still hears the conversation; a pin refuses."""
    from daimon.core.stores.domain import Role
    from daimon.core.turn_origin import turn_origin

    thread_id = "thread-recovery-waits"
    logs_read: list[str] = []
    tenant, factory, deps, prepared, bodies, batches = await _dead_session_turn(
        db_session,
        db_committing_engine,
        thread_id=thread_id,
        vault=True,
        replay=True,
        logs_read=logs_read,
    )
    grant = replace(
        prepared.admission.grant,
        platform="discord",
        subject=build_subject(is_admin=True, platform_user_id="user-1"),
    )
    prepared = replace(
        prepared, admission=replace(prepared.admission, grant=grant, effective_is_admin=True)
    )
    changed: list[str] = []

    async def commit_change() -> None:
        if change == "hold":
            await _mark_foreign(factory, tenant)
            return
        policy = (
            TenantAccessPolicy(agent_channel_pins={"daimon": ("elsewhere",)})
            if change == "pin"
            else TenantAccessPolicy(sealed_channel_ids=("vault",))
        )
        async with factory.begin() as db:
            await seed_access_policy(db, tenant_id=tenant.id, policy=policy)

    def asks_for_the_lock(_conn, _cursor, statement, parameters, *_rest):
        if (
            not changed
            and "try_advisory" in statement
            and "session_preparation:" in str(parameters)
        ):
            changed.append(change)
            await_only(commit_change())  # commits on its own connection

    engine = db_committing_engine.sync_engine
    event.listen(engine, "before_cursor_execute", asks_for_the_lock)
    try:
        async with turn_origin(
            factory,
            tenant_id=tenant.id,
            account_id=prepared.admission.account_id,
            platform="discord",
            parent_channel_id="vault",
            thread_id=thread_id,
            responder_ma_agent_id=prepared.admission.agent.id,
            responder_name=prepared.admission.agent.name,
            role=Role.ADMIN,
            sender_foreign=False,
            shared_channel=False,
        ):
            running = run_prepared(
                deps,
                prepared,
                tenant_id=tenant.id,
                thread_id=thread_id,
                user_message="Earlier conversation context. Please go on",
                request_text="Please go on",
            )
            if change == "pin":
                with pytest.raises(AdmissionDenied):
                    await running
                assert changed and not bodies and not batches and not logs_read
                return
            outcome = await running
    finally:
        event.remove(engine, "before_cursor_execute", asks_for_the_lock)

    assert changed == [change] and len(bodies) == 1
    assert outcome.recovered and outcome.state.error is None
    async with factory() as db:
        row = await get_thread_session_by_id(db, id=outcome.mapping_id)
        sealed = await read_session_seals(db, tenant_id=tenant.id, ma_session_id="sess_1")
    (sent,) = _texts(batches, "sess_1")
    if change == "seal":
        assert "vault" in sealed and row.effective_config.mcp_hold is None
        assert not outcome.continuity.clean_start and "sess_old" in logs_read
        assert "MARKER-K7VD22" in sent
        return
    assert row.effective_config.mcp_hold == "discord:vault:client"
    assert outcome.continuity.clean_start
    assert "sess_old" not in logs_read, "the member's log is not read"
    assert sent.startswith("<turn_controls>") and sent.endswith("\nPlease go on")
    assert "MARKER-K7VD22" not in sent and "Earlier conversation context" not in sent
    assert '"effective_role": "user"' in sent
    assert '"private_chat": "none: this person is from another server"' in sent


@pytest.mark.parametrize(
    ("current", "carries", "binding", "recorded_agent_id"),
    [
        ("north", True, "north", "ag_1"),
        (None, True, "north", "ag_1"),
        ("south", False, "south", "ag_1"),
        # A row from before the responder was recorded keeps its Space too.
        (None, True, "north", None),
    ],
)
async def test_recovery_checks_the_room_before_replaying_its_predecessor(
    db_session, db_committing_engine, current, carries, binding, recorded_agent_id
):
    tenant, factory, deps, prepared, _bodies, _batches = await _dead_session_turn(
        db_session,
        db_committing_engine,
        thread_id="thread-recovery-space",
        vault=True,
        channel=_SPACE_ROOM,
        replay=True,
        recorded_agent_id=recorded_agent_id,
    )
    old = make_snapshot(space_binding="north")
    async with factory.begin() as db:
        await record_snapshot(
            db,
            id=prepared.mapping_id,
            snapshot=old,
            identity_fingerprint="old",
            mutable_fingerprint="old",
        )
        await record_pending_carry_over(
            db,
            tenant_id=tenant.id,
            session_id="sess_old",
            account_id=None,
            user_prefix="old Space context",
            system_blocks=(),
            agent_id=prepared.admission.agent.id,
            space_binding="north",
            credential_hold=NO_HOLD,
        )
    prepared = await _in_space(factory, tenant, prepared, current)
    prepared = replace(prepared, snapshot=old, space_binding="north")
    checks = 0

    def count(_conn, _cursor, statement, *_rest):
        nonlocal checks
        checks += "FROM discord_guild_facts" in statement

    event.listen(db_committing_engine.sync_engine, "before_cursor_execute", count)
    recovered = await _replace_dead_session_locked(
        deps,
        prepared,
        tenant_id=tenant.id,
        platform="discord",
        thread_id="thread-recovery-space",
        dead_session_id="sess_old",
        dead_mapping_id=prepared.mapping_id,
    )
    event.remove(db_committing_engine.sync_engine, "before_cursor_execute", count)
    assert checks == 1
    assert (recovered.previous_session is not None) is carries
    if carries:
        assert "MARKER-K7VD22" in recovered.previous_session
    assert recovered.snapshot is not None and recovered.snapshot.space_binding == binding
    async with factory() as db:
        row = await get_thread_session_by_id(db, id=recovered.mapping_id)
    assert row is not None and row.effective_config is not None
    assert row.effective_config.space_binding == binding
    async with factory() as db:
        kept = await get_pending_carry_over(db, tenant_id=tenant.id, session_id="sess_old")
    assert kept is not None, "replacement has not read the pending framing yet"


@pytest.mark.parametrize("summary_space", ["north", "west"], ids=["read", "left-out"])
async def test_recovery_sends_only_the_persons_request_after_a_space_change(
    db_session, db_committing_engine, summary_space
) -> None:
    from daimon.core.stores.domain import Role
    from daimon.core.stores.thread_agent_bindings import (
        set_handoff_summary,
        upsert_responder_binding,
    )
    from daimon.core.turn_origin import turn_origin

    tenant, factory, deps, prepared, _, batches = await _dead_session_turn(
        db_session,
        db_committing_engine,
        thread_id="thread-clean-recovery",
        vault=True,
        channel=_SPACE_ROOM,
    )
    old = make_snapshot(space_binding="north")
    async with factory.begin() as db:
        await record_snapshot(
            db,
            id=prepared.mapping_id,
            snapshot=old,
            identity_fingerprint="old",
            mutable_fingerprint="old",
        )
        await upsert_responder_binding(
            db,
            tenant_id=tenant.id,
            platform="discord",
            parent_channel_id=_SPACE_ROOM,
            thread_id="thread-clean-recovery",
            responder_ma_agent_id=prepared.admission.agent.id,
            responder_name="daimon",
            created_by_account_id=None,
            now=datetime.now(UTC),
        )
        await set_handoff_summary(
            db,
            tenant_id=tenant.id,
            platform="discord",
            parent_channel_id=_SPACE_ROOM,
            thread_id="thread-clean-recovery",
            responder_ma_agent_id=prepared.admission.agent.id,
            account_id=prepared.admission.account_id,
            from_name="previous agent",
            summary="Private details from north Space.",
            space_binding=summary_space,
        )
    prepared = await _in_space(factory, tenant, prepared, "south")
    prepared = replace(prepared, snapshot=old, space_binding="north")
    async with turn_origin(
        factory,
        tenant_id=tenant.id,
        account_id=prepared.admission.account_id,
        platform="discord",
        parent_channel_id=_SPACE_ROOM,
        thread_id="thread-clean-recovery",
        responder_ma_agent_id=prepared.admission.agent.id,
        responder_name=prepared.admission.agent.name,
        role=Role.USER,
        sender_foreign=False,
        shared_channel=False,
    ) as origin:
        outcome = await run_prepared(
            deps,
            prepared,
            tenant_id=tenant.id,
            thread_id="thread-clean-recovery",
            user_message="Earlier conversation context. Please continue my request",
            request_text="Please continue my request",
            request_attachments_text="[attachment] current-report.txt: https://files.example/current",
            image_blocks=[
                {
                    "type": "image",
                    "source": {"type": "base64", "media_type": "image/png", "data": "aW1n"},
                }
            ],
        )
    assert outcome.recovered and outcome.state.error is None
    assert outcome.continuity.clean_start
    assert outcome.continuity.session_state().lost == (
        "earlier conversation",
        "tool results",
        "files",
        "pending retry text",
        "hand-off summary",
        "carried context",
    )
    (sent,) = _texts(batches, "sess_1")
    assert sent.count("<turn_controls>") == 1
    assert "Please continue my request" in sent
    assert "Private details from north Space" not in sent
    assert "Earlier conversation context" not in sent
    assert "full history reseed" not in sent
    assert f'"origin_context_id": "{origin.id}"' in sent
    assert '"earlier conversation"' in sent and '"files"' in sent
    assert "Earlier messages posted in this room that its readers can open now" in sent
    assert "current-report.txt: https://files.example/current" in sent
    recovered_events = [events for sid, events in batches if sid == "sess_1"]
    assert any(
        block["type"] == "image" for event in recovered_events[0] for block in event["content"]
    )


@pytest.mark.parametrize(
    ("made_in", "session_space", "room_now", "resent"),
    [
        ("north", "north", "south", False),
        ("north", None, "south", False),
        (None, None, "south", False),
        ("south", "south", "south", True),
        ("north", "north", "facts unknown", True),
        (None, None, "facts unknown", True),
    ],
)
async def test_recovery_sends_queued_handoff_words_only_into_their_own_space(
    db_session, db_committing_engine, made_in, session_space, room_now, resent
) -> None:
    """A wake's own message carries the queued words. The first send went to a session that
    could take them; the room's facts, read again at recovery, decide the second."""
    from daimon.core.continuity.continuation import HANDOFF_WORK_LEFT_OUT
    from daimon.core.stores.domain import Role
    from daimon.core.stores.task_continuations import record_continuation
    from daimon.core.turn_origin import HandoffNotice, render_turn_origin, turn_origin

    room, thread_id = "910000000000000002", "910000000000000003"
    words = "summarize the north numbers"
    tenant, factory, deps, prepared, _, batches = await _dead_session_turn(
        db_session, db_committing_engine, thread_id=thread_id, vault=True, channel=room
    )
    grant = replace(prepared.admission.grant, platform="discord", public_thread=True)
    prepared = replace(
        prepared, admission=replace(prepared.admission, grant=grant), space_binding=session_space
    )
    unknown = room_now == "facts unknown"
    async with factory.begin() as db:
        await record_snapshot(
            db,
            id=prepared.mapping_id,
            snapshot=make_snapshot(space_binding=session_space),
            identity_fingerprint="old",
            mutable_fingerprint="old",
        )
        await put_room_in_space(
            db,
            tenant_id=tenant.id,
            guild_id="910000000000000001",
            room=room,
            space="south" if unknown else room_now,
            people=["user-1"],
            threads=[thread_id],
            now=datetime.now(UTC) - timedelta(hours=unknown),
        )
        row = await record_continuation(
            db,
            tenant_id=tenant.id,
            platform="discord",
            parent_channel_id=room,
            thread_id=thread_id,
            requester_account_id=prepared.admission.account_id,
            requester_external_user_id="user-1",
            target_ma_agent_id=prepared.admission.agent.id,
            target_name="daimon",
            reason="task_handoff",
            attended=True,
            idempotency_key=uuid.uuid4(),
            requested_work=words,
            source_space_binding=made_in,
        )
    async with turn_origin(
        factory,
        tenant_id=tenant.id,
        account_id=prepared.admission.account_id,
        platform="discord",
        parent_channel_id=room,
        thread_id=thread_id,
        responder_ma_agent_id=prepared.admission.agent.id,
        responder_name="daimon",
        role=Role.USER,
        sender_foreign=False,
        shared_channel=False,
    ) as origin:
        notice = HandoffNotice(
            from_name="north agent",
            from_ma_agent_id="ag_0",
            requested_by="<@user-1>",
            requested_work=words,
            workspace="history_only",
        )
        message = render_turn_origin(origin, handoff=notice, effective_is_admin=False)

        async def reseed() -> str:
            return f"{message}\n{words}"

        outcome = await run_prepared(
            deps,
            prepared,
            tenant_id=tenant.id,
            thread_id=thread_id,
            origin="handoff",
            user_message=f"{message}\n{words}",
            reseed_user_message=reseed,
            continues=row,
        )
    assert outcome.recovered and outcome.state.error is None
    (sent,) = _texts(batches, "sess_1")
    assert (words in sent) is resent, sent
    assert (HANDOFF_WORK_LEFT_OUT in sent) is not resent, sent
    assert ("earlier hand-off details" in sent) is not resent, sent
    assert sent.count("<turn_controls>") == 1
    assert f'"origin_context_id": "{origin.id}"' in sent


@pytest.mark.parametrize(("room_now", "resent"), [("south", False), ("north", True)])
@pytest.mark.parametrize("results", ["The north total is 28.", ""], ids=["ran", "none-approved"])
async def test_recovery_leaves_out_what_an_approved_call_returned_in_the_old_space(
    db_session, db_committing_engine, room_now, resent, results
) -> None:
    """A send can fail after the approved calls ran. They never run twice, and what they
    returned in one Space is not sent into another."""
    from daimon.core.turn.mutation_gate import send_prefix

    tenant, factory, deps, prepared, _, batches = await _dead_session_turn(
        db_session,
        db_committing_engine,
        thread_id="thread-calls",
        vault=True,
        channel=_SPACE_ROOM,
        archived=True,
    )
    async with factory.begin() as db:
        await record_snapshot(
            db,
            id=prepared.mapping_id,
            snapshot=make_snapshot(space_binding="north"),
            identity_fingerprint="old",
            mutable_fingerprint="old",
        )

    prepared = await _in_space(factory, tenant, prepared, room_now)

    async def ran() -> str:
        return results

    async with send_prefix(ran):
        outcome = await run_prepared(
            deps,
            replace(prepared, space_binding="north"),
            tenant_id=tenant.id,
            thread_id="thread-calls",
            request_text="hello",
        )
    assert outcome.recovered and outcome.state.error is None
    (sent,) = _texts(batches, "sess_1")
    assert ("The north total is 28." in sent) is (resent and bool(results))
    assert (run_module.CALL_RESULTS_LEFT_OUT in sent) is (not resent and bool(results))


@pytest.mark.parametrize(
    ("recorded", "refused"), [("north", False), (None, False), ("north", True)]
)
async def test_omitted_handoff_summary_is_named_in_the_receivers_turn_controls(
    db_session, db_committing_engine, recorded, refused
) -> None:
    from daimon.core.stores.agent_notices import take_agent_notices
    from daimon.core.stores.domain import Role
    from daimon.core.stores.thread_agent_bindings import (
        set_handoff_summary,
        upsert_responder_binding,
    )
    from daimon.core.turn_origin import render_turn_origin, turn_origin

    thread_id = "dm:thread-omitted-summary"
    tenant, factory, deps, prepared, _, batches = await _dead_session_turn(
        db_session,
        db_committing_engine,
        thread_id=thread_id,
        vault=True,
        dead=False,
        refused=refused,
    )
    async with factory.begin() as db:
        await upsert_responder_binding(
            db,
            tenant_id=tenant.id,
            platform="discord",
            parent_channel_id="vault",
            thread_id=thread_id,
            responder_ma_agent_id=prepared.admission.agent.id,
            responder_name="daimon",
            created_by_account_id=None,
            now=datetime.now(UTC),
        )
        await set_handoff_summary(
            db,
            tenant_id=tenant.id,
            platform="discord",
            parent_channel_id="vault",
            thread_id=thread_id,
            responder_ma_agent_id=prepared.admission.agent.id,
            account_id=prepared.admission.account_id,
            from_name="previous agent",
            summary="Private details from north Space.",
            space_binding=recorded,
        )
    prepared = replace(
        prepared,
        space_binding="south",
        admission=replace(
            prepared.admission,
            config=prepared.admission.config.model_copy(update={"thread_binding_kind": "handoff"}),
        ),
    )
    async with turn_origin(
        factory,
        tenant_id=tenant.id,
        account_id=prepared.admission.account_id,
        platform="discord",
        parent_channel_id="vault",
        thread_id=thread_id,
        responder_ma_agent_id=prepared.admission.agent.id,
        responder_name=prepared.admission.agent.name,
        role=Role.USER,
        sender_foreign=False,
        shared_channel=False,
    ) as origin:
        outcome = await run_prepared(
            deps,
            prepared,
            tenant_id=tenant.id,
            thread_id=thread_id,
            user_message=render_turn_origin(origin, effective_is_admin=False) + "\nhello",
            request_text="hello",
        )
    async with factory.begin() as db:
        kept = await take_agent_notices(
            db,
            tenant_id=tenant.id,
            platform="discord",
            thread_id=thread_id,
            agent_id=prepared.admission.agent.id,
            since=datetime.now(UTC) - timedelta(hours=1),
        )
    assert kept == ([run_module.OMITTED_SUMMARY_NOTICE] if refused else [])
    if refused:
        assert outcome.state.error is not None
        return
    assert outcome.state.error is None
    (sent,) = _texts(batches, "sess_old")
    assert "Private details from north Space" not in sent
    assert '"lost": ["hand-off summary"]' in sent
    assert f'"origin_context_id": "{origin.id}"' in sent
    assert "ask the person for what you need to continue" in sent


async def test_replacement_keeps_visible_room_history_without_old_session_context(
    db_session, db_committing_engine
) -> None:
    from daimon.core.stores.thread_agent_bindings import (
        set_handoff_summary,
        upsert_responder_binding,
    )
    from daimon.core.turn.prepare import ContinuityOutcome

    tenant, factory, deps, prepared, _, batches = await _dead_session_turn(
        db_session,
        db_committing_engine,
        thread_id="thread-visible-history",
        vault=True,
        dead=False,
    )
    async with factory.begin() as db:
        await upsert_responder_binding(
            db,
            tenant_id=tenant.id,
            platform="discord",
            parent_channel_id="vault",
            thread_id="thread-visible-history",
            responder_ma_agent_id=prepared.admission.agent.id,
            responder_name="daimon",
            created_by_account_id=None,
            now=datetime.now(UTC),
        )
        await set_handoff_summary(
            db,
            tenant_id=tenant.id,
            platform="discord",
            parent_channel_id="vault",
            thread_id="thread-visible-history",
            responder_ma_agent_id=prepared.admission.agent.id,
            account_id=prepared.admission.account_id,
            from_name="previous agent",
            summary="Old private summary",
            space_binding="north",
        )
        await record_pending_carry_over(
            db,
            tenant_id=tenant.id,
            session_id="old-predecessor",
            account_id=None,
            user_prefix="Old private tool result",
            system_blocks=(),
        )
    prepared = replace(
        prepared,
        space_binding="south",
        continuity=ContinuityOutcome(
            state="replaced", clean_start=True, predecessor_session_id="old-predecessor"
        ),
    )
    await run_prepared(
        deps,
        prepared,
        tenant_id=tenant.id,
        thread_id="thread-visible-history",
        user_message="<thread><message>Visible earlier note</message></thread>\nContinue",
    )
    (sent,) = _texts(batches, "sess_old")
    assert "Visible earlier note" in sent
    assert "Old private summary" not in sent
    assert "Old private tool result" not in sent


async def test_recovery_adopts_a_clean_successor_with_its_space_boundary(
    db_session, db_committing_engine
) -> None:
    from daimon.core.stores.thread_session_lineage import mark_superseded

    tenant, factory, deps, prepared, _, _ = await _dead_session_turn(
        db_session,
        db_committing_engine,
        thread_id="thread-adopt-space",
        vault=True,
        channel=_SPACE_ROOM,
    )
    old = make_snapshot(space_binding="north")
    async with factory.begin() as db:
        await record_snapshot(
            db,
            id=prepared.mapping_id,
            snapshot=old,
            identity_fingerprint="old",
            mutable_fingerprint="old",
        )
        successor = await create_thread_session(
            db,
            tenant_id=tenant.id,
            platform="discord",
            thread_id="thread-adopt-space",
            account_id=prepared.admission.account_id,
            ma_session_id="sess_1",
            ma_agent_id=prepared.admission.agent.id,
            effective_config=make_snapshot(space_binding="south", memory_store_id=None),
            identity_fingerprint="successor",
            mutable_fingerprint="successor",
        )
        await mark_superseded(db, id=prepared.mapping_id, replaced_by_id=successor.id)

    prepared = await _in_space(factory, tenant, prepared, "south")
    recovery = await _replace_dead_session_locked(
        deps,
        replace(prepared, snapshot=old, space_binding="north"),
        tenant_id=tenant.id,
        platform="discord",
        thread_id="thread-adopt-space",
        dead_session_id="sess_old",
        dead_mapping_id=prepared.mapping_id,
    )
    assert recovery.adopted and recovery.clean_start
    assert recovery.snapshot is not None and recovery.snapshot.space_binding == "south"


async def test_ceiling_during_reseed_leaves_adopted_session_and_usage_to_its_holder(
    db_session, db_committing_engine, monkeypatch
):
    thread_id = "thread-2"
    tenant, factory, deps, prepared, _, _ = await _dead_session_turn(
        db_session, db_committing_engine, thread_id=thread_id, vault=False
    )
    now = datetime.now(UTC)
    turn_limit = 120.0
    timeout = asyncio.timeout
    ceiling = timeout(None)
    slot = Slot(
        thread=ThreadRef(
            channel=ChannelRef(tenant_id=str(tenant.id), platform="discord", channel_id=""),
            thread_id=thread_id,
        ),
        account_id=str(prepared.admission.account_id),
    )

    async def adopt_replacement(*args, **kwargs):
        async with factory.begin() as session:
            await mux_state.acquire_lease(
                session,
                slot,
                holder="other-holder",
                turn_id="other-turn",
                clock=mux_state.fixed_clock(now),
                ttl=timedelta(minutes=1),
            )
            mapping = await create_thread_session(
                session,
                tenant_id=tenant.id,
                platform="discord",
                thread_id=thread_id,
                account_id=prepared.admission.account_id,
                ma_session_id="adopted",
            )
        return run_module._Replacement(  # pyright: ignore[reportPrivateUsage]
            ma_session_id=mapping.ma_session_id,
            mapping_id=mapping.id,
            model_id="claude-opus-4-6",
            transfer_kind="history",
            previous_session=prepared.ma_session_id,
            adopted=True,
        )

    async def reseed():
        ceiling.reschedule(asyncio.get_running_loop().time())
        await asyncio.Event().wait()

    settle = AsyncMock()
    monkeypatch.setattr(run_module, "_settle", settle)
    monkeypatch.setattr(run_module, "_replace_dead_session", adopt_replacement)
    monkeypatch.setattr(
        asyncio, "timeout", lambda delay: ceiling if delay == turn_limit else timeout(delay)
    )
    outcome = await run_prepared(
        deps,
        prepared,
        tenant_id=tenant.id,
        thread_id=thread_id,
        reseed_user_message=reseed,
        deadline=now + timedelta(seconds=turn_limit),
        now=lambda: now,
    )
    assert outcome.termination is TerminationReason.CEILING
    assert outcome.recovered and outcome.ma_session_id == "adopted"
    settle.assert_not_awaited()
    assert outcome.mapping_id is not None
    async with factory() as session:
        mapping = await get_thread_session_by_id(session, id=outcome.mapping_id)
        assert mapping is not None and mapping.status == "live"


@pytest.mark.parametrize("change", ["none", "pin", "seal"])
async def test_recovery_reseed_policy_change_before_send(db_session, db_committing_engine, change):
    tenant, db_session_factory, deps, prepared, bodies, batches = await _dead_session_turn(
        db_session, db_committing_engine, thread_id="thread-2", vault=True
    )

    async def reseed():
        assert len(bodies) == 1, "the replacement exists before this awaited callback"
        if change != "none":
            policy = (
                TenantAccessPolicy(agent_channel_pins={"daimon": ("elsewhere",)})
                if change == "pin"
                else TenantAccessPolicy(sealed_channel_ids=("vault",))
            )
            async with db_session_factory.begin() as session:
                await seed_access_policy(session, tenant_id=tenant.id, policy=policy)
        return "reseeded member request"

    async def run():
        return await run_prepared(
            deps,
            prepared,
            tenant_id=tenant.id,
            thread_id="thread-2",
            reseed_user_message=reseed,
            recovery_lifecycle=_recovery_lifecycle,
        )

    if change == "none":
        outcome = await run()
        assert outcome.recovered and outcome.state.error is None
        assert any(sid == "sess_1" for sid, _ in batches)
    else:
        with pytest.raises(AdmissionDenied if change == "pin" else SessionBusyError):
            await run()
        assert not any(sid == "sess_1" for sid, _ in batches), (change, bodies, batches)


@pytest.mark.parametrize("may", [True, False])
async def test_a_caller_has_the_last_word_before_a_recovered_turn_is_sent(
    db_session, db_committing_engine, may
):
    """After the replacement exists and the message was composed again."""
    tenant, _, deps, prepared, _, batches = await _dead_session_turn(
        db_session, db_committing_engine, thread_id="thread-2", vault=True
    )
    reseeded, lifecycle = [], RecordingLifecycle()

    class NotOurs(Exception):
        pass

    def before_start():
        if reseeded and not may:
            raise NotOurs

    async def reseed():
        reseeded.append(True)
        return "reseeded member request"

    async def run():
        return await run_prepared(
            deps,
            prepared,
            tenant_id=tenant.id,
            thread_id="thread-2",
            reseed_user_message=reseed,
            lifecycle=lifecycle,
            recovery_lifecycle=_recovery_lifecycle,
            before_start=before_start,
        )

    with capture_logs() as logs:
        if may:
            assert (await run()).recovered
        else:
            with pytest.raises(NotOurs):
                await run()
    # The lost session's failure was held back for the recovery, which did not fail.
    assert lifecycle.terminal_failures == []
    [finished] = [log for log in logs if log["event"] == "turn.finished"]
    assert finished["reason"] == ("completed" if may else "unknown")
    assert reseeded
    assert any(sid == "sess_1" for sid, _ in batches) is may


@pytest.mark.parametrize("change", ["pin", "seal"])
@pytest.mark.parametrize("path", ["fresh", "replacement", "replacement-store"])
async def test_policy_change_inside_create_session(
    db_session, db_committing_engine, monkeypatch, change, path
):
    tenant, account, factory, transport, deps, admitted, bind, policy = await setup(
        db_session, db_committing_engine
    )
    agent = None
    if path != "fresh":
        first = await bind(admitted())
        if path == "replacement-store":
            await give_writable_store(factory, transport, first, tenant=tenant, account=account)
        agent = _agent(model_id="claude-opus-4-6")
        _register(transport.state, agent)
    original = prep_mod.create_session
    armed = True

    async def during(*args, **kwargs):
        nonlocal armed
        if armed:
            armed = False
            await policy(change)  # lands during vault/env/memory work, before the fence
        return await original(*args, **kwargs)

    monkeypatch.setattr(prep_mod, "create_session", during)
    before = transport.creates
    with pytest.raises((AdmissionDenied, SessionBusyError, SessionPreparationFailed)) as info:
        await bind(admitted(agent))
    assert transport.creates == before, "a session was created after the change"
    if change == "pin":
        assert isinstance(info.value, AdmissionDenied), type(info.value).__name__
    else:
        # The retry must succeed sealed, without looping.
        again = await bind(admitted(agent))
        assert (
            transport.state.sessions[again.ma_session_id].metadata.get("daimon_sealed") == "vault"
        )
        assert again.admission.memory_read_only
        assert transport.creates == before + 1
        assert isinstance(info.value, SessionBusyError), (
            f"seal fence surfaced as {type(info.value).__name__}, not SessionBusyError"
        )


@pytest.mark.parametrize("stored", [True, False], ids=["store", "no-store"])
@pytest.mark.parametrize("change", ["pin", "seal"])
async def test_checkpoint_after_lock_wait(
    db_session, db_committing_engine, monkeypatch, change, stored
):
    """Does the checkpoint (executes the OLD session) run after a policy change
    that landed during the preparation lock wait?"""
    import asyncio

    from daimon.core import session_preparation
    from daimon.core.session_preparation import PreparedReplacement
    from daimon.core.session_preparation_stages import lock_preparation

    tenant, account, factory, transport, deps, admitted, bind, policy = await setup(
        db_session, db_committing_engine
    )
    first = await bind(admitted())
    if stored:
        await give_writable_store(factory, transport, first, tenant=tenant, account=account)
    moved = _agent(model_id="claude-opus-4-6")
    _register(transport.state, moved)
    ran = []

    async def transfer(**kwargs):
        ran.append(kwargs["old_session_id"])
        return PreparedReplacement(
            extra_resources=(), transfer_file_id=None, transfer_kind="transcript", user_prefix="x"
        )

    original = session_preparation.lock_preparation
    entered = asyncio.Event()

    async def waiting(*a, **k):
        entered.set()
        await original(*a, **k)

    monkeypatch.setattr(session_preparation, "lock_preparation", waiting)
    async with factory() as holder, holder.begin():
        await lock_preparation(
            holder,
            tenant_id=tenant.id,
            platform="discord",
            thread_id="thread-1",
            account_id=account.id,
        )
        task = asyncio.create_task(bind(admitted(moved), transfer))
        await asyncio.wait_for(entered.wait(), 5)
        await policy(change)
    if change == "pin":
        with pytest.raises(AdmissionDenied):
            await task
    else:
        bound = await task
        assert (
            transport.state.sessions[bound.ma_session_id].metadata.get("daimon_sealed") == "vault"
        )
    if change == "seal" and not stored:
        # With no store the old session can write no memory, so its work is carried over.
        assert ran == [first.ma_session_id]
        return
    assert not ran, "checkpoint executed the old session after the policy change"


_NOTICE = "<daimon_notices>skills</daimon_notices>"


def _texts(batches, session_id):
    """The user message text of each batch sent to `session_id`."""
    return [
        event["content"][-1]["text"]
        for sid, events in batches
        if sid == session_id
        for event in events
        if event["type"] == "user.message"
    ]


async def _next_turn(deps, prepared, tenant_id, batches):
    """A later turn that reuses the replacement `sess_1`; returns the text it sent."""
    await run_prepared(
        deps,
        replace(prepared, ma_session_id="sess_1", mapping_id=None),
        tenant_id=tenant_id,
        thread_id="thread-3",
        user_message="again",
    )
    return _texts(batches, "sess_1")[-1]


@pytest.fixture
def with_notice(monkeypatch):
    """Recoveries create a replacement that has a skill notice to tell."""
    original = run_module._replace_dead_session  # pyright: ignore[reportPrivateUsage]

    async def replacement(*args, **kwargs):
        return replace(await original(*args, **kwargs), skill_notice=_NOTICE)

    monkeypatch.setattr(run_module, "_replace_dead_session", replacement)


async def test_a_recovery_that_never_sends_still_tells_the_next_turn_its_skills(
    db_session, db_committing_engine, with_notice
):
    tenant, factory, deps, prepared, _, batches = await _dead_session_turn(
        db_session, db_committing_engine, thread_id="thread-3", vault=False
    )

    async def failing_reseed():
        raise RuntimeError("stopped between the replacement and its send")

    with pytest.raises(RuntimeError):
        await run_prepared(
            deps,
            prepared,
            tenant_id=tenant.id,
            thread_id="thread-3",
            reseed_user_message=failing_reseed,
        )
    assert not _texts(batches, "sess_1"), "the replacement was never sent to"
    async with factory() as db:
        kept = await get_pending_carry_over(db, tenant_id=tenant.id, session_id="sess_1")
    assert kept is not None and kept.user_prefix == _NOTICE, "only the skill notice is kept"
    text = await _next_turn(deps, prepared, tenant.id, batches)
    assert text.count(_NOTICE) == 1, "the next turn tells the replacement once"
    assert await _next_turn(deps, prepared, tenant.id, batches) == "again", "and never again"


async def test_a_recovery_that_sends_claims_its_notice(
    db_session, db_committing_engine, with_notice
):
    tenant, factory, deps, prepared, _, batches = await _dead_session_turn(
        db_session, db_committing_engine, thread_id="thread-3", vault=False
    )
    outcome = await run_prepared(deps, prepared, tenant_id=tenant.id, thread_id="thread-3")
    assert outcome.recovered and outcome.state.error is None
    (text,) = _texts(batches, "sess_1")
    assert text.count(_NOTICE) == 1, "the recovery message carries the notice once"
    async with factory() as db:
        kept = await get_pending_carry_over(db, tenant_id=tenant.id, session_id="sess_1")
    assert kept is None, "the send claimed the kept notice"
    assert await _next_turn(deps, prepared, tenant.id, batches) == "again", "no repeat"


async def test_a_recovery_whose_notice_another_turn_claims_still_tells_the_loss(
    db_session, db_committing_engine, with_notice, monkeypatch
):
    """Another turn on the replacement sends the kept notice first: the recovery send leaves
    the notice out, so it is told once, and still says the conversation's context was lost."""
    tenant, factory, deps, prepared, _, batches = await _dead_session_turn(
        db_session, db_committing_engine, thread_id="thread-3", vault=False
    )
    keep = run_module._keep_recovery_notice  # pyright: ignore[reportPrivateUsage]

    async def claimed_first(*args, **kwargs):
        claim = await keep(*args, **kwargs)
        async with factory.begin() as db:
            await delete_pending_carry_over(db, tenant_id=tenant.id, session_id="sess_1")
        return claim

    monkeypatch.setattr(run_module, "_keep_recovery_notice", claimed_first)
    # A model that takes Daimon's words as a system message: the loss framing rides one.
    monkeypatch.setattr(handoff_context, "supports_system_message", lambda _model: True)
    outcome = await run_prepared(deps, prepared, tenant_id=tenant.id, thread_id="thread-3")
    assert outcome.recovered and outcome.state.error is None
    (text,) = _texts(batches, "sess_1")
    assert _NOTICE not in text, "the other turn told the notice"
    (events,) = [events for sid, events in batches if sid == "sess_1"]
    assert [e["type"] for e in events] == ["user.message", "system.message"], (
        "the loss framing is still sent"
    )


async def test_a_recovery_without_a_skill_notice_writes_no_carry_over(
    db_session, db_committing_engine, monkeypatch
):
    tenant, _, deps, prepared, _, batches = await _dead_session_turn(
        db_session, db_committing_engine, thread_id="thread-3", vault=False
    )
    writes = []

    async def spy(*_args, **kwargs):
        writes.append(kwargs)

    monkeypatch.setattr(run_module, "record_pending_carry_over", spy)
    outcome = await run_prepared(deps, prepared, tenant_id=tenant.id, thread_id="thread-3")
    assert outcome.recovered and outcome.state.error is None
    assert not writes, "nothing at Dynamic: no carry-over is kept"
    (text,) = _texts(batches, "sess_1")
    assert "daimon_notices" not in text, "and the message carries no skill notice"


async def _marked_turn_on_a_lost_session(db_session, db_committing_engine, way):
    """A marked turn whose session is gone. Its recovery creates the replacement, or
    adopts the one another turn's recovery makes while this turn is still sending."""
    world = await setup(db_session, db_committing_engine)
    tenant, account, factory, transport, deps, admitted, bind, _ = world
    first = await bind(admitted())
    del transport.state.sessions[first.ma_session_id]
    async with factory.begin() as db:
        await mark_turn_active(db, id=first.mapping_id, active_turn_message_id="card-1", now=_NOW)
    network, raced = deps.anthropic._client._transport, way == "creates"

    async def other_turn_recovers_first(request):
        nonlocal raced
        if not raced and request.url.path.endswith(f"/{first.ma_session_id}/events"):
            raced = True
            await _replace_dead_session(
                deps,
                first,
                tenant_id=tenant.id,
                platform="discord",
                thread_id="thread-1",
                dead_session_id=first.ma_session_id,
                dead_mapping_id=first.mapping_id,
            )
        return await network.handle_async_request(request)

    client = httpx.AsyncClient(transport=httpx.MockTransport(other_turn_recovers_first))
    racing = AsyncAnthropic(api_key="test", http_client=client)

    async def live():
        async with factory() as db:
            return await get_live_thread_session(
                db,
                tenant_id=tenant.id,
                platform="discord",
                thread_id="thread-1",
                account_id=account.id,
            )

    async def marker():
        """Whether the thread is on a replacement, and whose turn it says is running."""
        assert raced, "the other turn's recovery ran"
        assert transport.creates == 2, "the thread got one replacement"
        row = await live()
        return row.id != first.mapping_id, row.active_turn_message_id

    async def next_message():
        """What a message that needs another model gets: a running turn would hold it."""
        await set_policy(TenantAccessPolicy())
        moved = _agent(model_id="claude-opus-4-6")
        _register(transport.state, moved)
        try:
            bound = await bind(admitted(moved))
        except SessionBusyError:
            return "busy"
        return "waits" if bound.continuity.pending else "prepared"

    async def set_policy(policy):
        async with factory.begin() as db:
            await seed_access_policy(db, tenant_id=tenant.id, policy=policy)

    async def drive(reseed, prepared=first, **changes):
        """The turn, and the release its caller makes however it ends."""
        own = TurnMarker("card-1", {first.mapping_id})
        try:
            return await run_prepared(
                replace(deps, anthropic=racing, **changes),
                prepared,
                tenant_id=tenant.id,
                thread_id="thread-1",
                reseed_user_message=reseed,
                marker=own,
            )
        finally:
            await release_turn_marker(factory, deps.running_turns, own, turn_finished=False)

    return tenant, factory, transport, deps, first, live, marker, next_message, set_policy, drive


@pytest.mark.parametrize("way", ["adopts", "creates"])
async def test_a_message_that_needs_a_new_session_waits_while_a_recovered_turn_runs(
    db_session, db_committing_engine, way
):
    """Unmarked, the replacement would be replaced again under the turn it is running."""
    *_, next_message, _, drive = await _marked_turn_on_a_lost_session(
        db_session, db_committing_engine, way
    )
    got = []

    async def reseed():
        got.append(await next_message())
        raise RuntimeError("seen enough")

    with pytest.raises(RuntimeError, match="seen enough"):
        await drive(reseed)
    assert got == ["waits"]


#: How a recovered turn can end without an outcome, with the error its caller gets.
_ENDS = {
    "room-shared": SessionBusyError,
    "room-sealed": SessionBusyError,
    "agent-pinned-elsewhere": AdmissionDenied,
    "reseed-failed": RuntimeError,
    "binding-superseded": BindingSuperseded,
    "cancelled": asyncio.CancelledError,
    "cancelled-in-cleanup": asyncio.CancelledError,
}


@pytest.mark.parametrize("way", ["adopts", "creates"])
@pytest.mark.parametrize("end", _ENDS)
async def test_a_recovered_turn_that_ends_without_an_outcome_leaves_the_thread_free(
    db_session, db_committing_engine, way, end
):
    """Recovery notes the replacement on the turn's marker, so its caller releases that too."""
    (
        tenant,
        factory,
        transport,
        _,
        first,
        live,
        marker,
        next_message,
        set_policy,
        drive,
    ) = await _marked_turn_on_a_lost_session(db_session, db_committing_engine, way)
    held = []

    async def reseed():
        held.append(await marker())
        if end == "room-shared":
            await _mark_shared(factory, tenant)
        elif end == "room-sealed":
            await set_policy(TenantAccessPolicy(sealed_channel_ids=("vault",)))
        elif end == "agent-pinned-elsewhere":
            await set_policy(TenantAccessPolicy(agent_channel_pins={"daimon": ("elsewhere",)}))
        elif end == "cancelled":
            asyncio.current_task().cancel()
            await asyncio.Event().wait()
        elif end == "binding-superseded":
            raise BindingSuperseded("turn-1", "the turn's binding changed while it waited")
        elif end != "cancelled-in-cleanup":
            raise _ENDS[end]("the replacement's send never started")
        return "hello again"

    turn = asyncio.current_task()
    finish_cleanup = asyncio.Event()
    cleanup_task = None

    async def cleanup():
        nonlocal cleanup_task
        cleanup_task = asyncio.current_task()
        turn.cancel()
        await finish_cleanup.wait()

    prepared = replace(first, _finalize=cleanup) if end == "cancelled-in-cleanup" else first
    try:
        with pytest.raises(_ENDS[end]) as refused:
            await drive(reseed, prepared)
    finally:
        # The turn shields its finalizer. Let it finish before the test's loop closes.
        finish_cleanup.set()
        if cleanup_task is not None:
            await cleanup_task

    assert getattr(refused.value, "reason", None) != "membership_unavailable"
    assert held == [(True, "card-1")], "recovery moved the marker onto the replacement"
    sent = transport.paths("POST", f"/v1/sessions/{(await live()).ma_session_id}/events")
    if end == "cancelled-in-cleanup":
        assert len(sent) == 1
    else:
        assert len(sent) == 0
    assert await marker() == (True, None)
    assert await next_message() == "prepared"


@pytest.mark.parametrize("end", ["failed", "cancelled", "ceiling"])
async def test_a_turn_that_ends_as_its_recovery_commits_leaves_the_thread_free(
    db_session, db_committing_engine, end
):
    """The marker has moved, and the recovery has not yet said where."""
    _, _, _, _, first, _, marker, next_message, _, drive = await _marked_turn_on_a_lost_session(
        db_session, db_committing_engine, "creates"
    )

    class EndsAfterTheCommit(PreparationGate):
        @contextlib.asynccontextmanager
        async def hold(self):
            async with super().hold():
                yield
            if end == "failed":
                raise RuntimeError("ended between the commit and the return")
            if end == "ceiling":
                raise TimeoutError
            asyncio.current_task().cancel()
            await asyncio.Event().wait()

    async def reseed():
        raise AssertionError("the recovery never returned")

    gate = EndsAfterTheCommit(1)
    if end == "ceiling":  # the one end with an outcome: it names the lost record
        outcome = await drive(reseed, preparation_gate=gate)
        assert outcome.termination is TerminationReason.CEILING
        assert outcome.mapping_id == first.mapping_id
    else:
        with pytest.raises(RuntimeError if end == "failed" else asyncio.CancelledError):
            await drive(reseed, preparation_gate=gate)
    assert await marker() == (True, None)
    assert await next_message() == "prepared"


@pytest.mark.parametrize("kept", ["another-turn", "shutdown-drain"])
async def test_a_marker_that_is_not_the_ended_turns_to_release_stays(
    db_session, db_committing_engine, kept
):
    """Another turn's marker, and one the next process recovers the session through."""
    _, factory, _, deps, _, live, marker, _, _, drive = await _marked_turn_on_a_lost_session(
        db_session, db_committing_engine, "creates"
    )

    async def reseed():
        if kept == "another-turn":
            row = await live()
            async with factory.begin() as db:
                await mark_turn_active(db, id=row.id, active_turn_message_id="card-2", now=_NOW)
            raise RuntimeError("the replacement's send never started")
        deps.running_turns.begin_shutdown()
        asyncio.current_task().cancel()
        await asyncio.Event().wait()

    with pytest.raises(RuntimeError if kept == "another-turn" else asyncio.CancelledError):
        await drive(reseed)
    assert await marker() == (True, "card-2" if kept == "another-turn" else "card-1")
