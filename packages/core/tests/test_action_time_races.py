"""Regression: a policy change during a wait after a re-check applies before the effect."""

import asyncio
import uuid
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from unittest.mock import AsyncMock

import pytest
from daimon.core.access_policy import TenantAccessPolicy
from daimon.core.authz import (
    Place,
    Surface,
    build_agent_ref,
    build_subject,
    build_turn_place,
)
from daimon.core.continuity.messages import access_changed
from daimon.core.features.service import set_workspace_feature
from daimon.core.mcp_hold import hold_key
from daimon.core.membership import CachedMembershipResolver, Membership
from daimon.core.session_compat import ISOLATING_REASONS
from daimon.core.session_mutation import SessionRetired
from daimon.core.session_preparation import PreparedReplacement
from daimon.core.session_preparation_stages import lock_preparation
from daimon.core.stores.domain import FeatureTarget
from daimon.core.stores.feature_values import set_feature_value
from daimon.core.stores.identity import get_or_create_platform_principal, mark_principal_foreign
from daimon.core.stores.shared_channels import mark_channel_shared
from daimon.core.stores.thread_sessions import (
    clear_active_turn,
    get_thread_session_by_id,
    mark_turn_active,
    read_session_seals,
)
from daimon.core.turn.admission import (
    AdmissionDenied,
    AdmissionGrant,
    DmSource,
    reauthorize,
    reauthorize_in_room,
)
from daimon.core.turn.bookkeeping import TurnMarker
from daimon.core.turn.errors import SessionBusyError
from daimon.core.turn.output import OutputGate
from daimon.core.turn.prepare import bind_session
from daimon.core.turn.run import _install_audience_gate, _replace_dead_session
from daimon.core.turn_hold import TurnHold
from daimon.core.web_identity import place_of
from daimon.testing.access_policy import seed_access_policy
from daimon.testing.factories import make_web_person
from daimon.testing.hang_limit import hang_limit
from daimon.testing.room_spaces import TEAM_ROLE, put_room_in_space
from daimon.testing.turn_fakes import run_prepared
from sqlalchemy import event, text
from sqlalchemy.ext.asyncio import async_sessionmaker
from sqlalchemy.util import await_only

from .test_session_preparation import (
    _NOW,
    _admission,
    _agent,
    _deps,
    _insert_memory_pointers,
    _register,
    _seed_legacy_memory,
    _Transport,
)

#: A room stored facts can place: Spaces name rooms by numeric id.
_SPACE_ROOM = "720000000000000001"


async def setup(db_session, db_committing_engine, *, room="vault"):
    from daimon.testing.factories import make_account, make_tenant

    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    await db_session.commit()
    factory = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    transport = _Transport()
    deps = _deps(factory, transport)

    def admitted(agent=None, *, is_dm=False, memory_read_only=False):
        agent = agent or _agent()
        place = build_turn_place(channel_id=room, thread_id="thread-1")
        grant = AdmissionGrant(
            tenant_id=tenant.id,
            subject=build_subject(is_admin=False, platform_user_id="user-1"),
            surface=Surface.CHANNEL,
            turn_place=place,
            agent=build_agent_ref(agent.name, agent.metadata, "daimon"),
            run_place=place,
            channel_id=room,
            thread_id="thread-1",
            is_dm=is_dm,
            human_invocation=True,
            platform="discord",
        )
        return replace(
            _admission(account=account, agent=agent),
            origin_channel_id=room,
            origin_thread_id="thread-1",
            memory_read_only=memory_read_only,
            grant=grant,
        )

    async def no_transfer(**kwargs):
        return PreparedReplacement(
            extra_resources=(),
            transfer_file_id=None,
            transfer_kind="transcript",
            user_prefix="previous work",
        )

    async def bind(admission, transfer=no_transfer):
        return await bind_session(
            deps,
            admission,
            tenant_id=tenant.id,
            platform="discord",
            external_user_id="user-1",
            thread_id="thread-1",
            session_account_id=account.id,
            reuse_existing=True,
            transfer=transfer,
            now=lambda: _NOW,
        )

    async def policy(change):
        if change == "pin":
            value = TenantAccessPolicy(agent_channel_pins={"daimon": ("elsewhere",)})
        elif change == "tied":
            value = TenantAccessPolicy(agent_channel_pins={"daimon": (room,)})
        elif change == "dm_read_only":
            async with factory.begin() as session:
                await set_workspace_feature(
                    session,
                    None,
                    tenant_id=tenant.id,
                    platform="discord",
                    key="dm_memory_read_only",
                    value="on",
                    account_id=None,
                    surface="cli",
                )
            return
        else:
            value = TenantAccessPolicy(sealed_channel_ids=("vault",))
        async with factory.begin() as session:
            await seed_access_policy(session, tenant_id=tenant.id, policy=value)

    return tenant, account, factory, transport, deps, admitted, bind, policy


async def give_writable_store(factory, transport, prepared, *, tenant, account):
    """An older conversation: its record, the provider's session and its pointer row name a store."""
    async with factory.begin() as session:
        await _seed_legacy_memory(
            session, transport, prepared, shared_id="memstore_old", personal_id=None
        )
        await _insert_memory_pointers(
            session, tenant=tenant, account=account, shared_id="memstore_old", personal_id=None
        )


@pytest.mark.parametrize("change", ["pin", "seal"])
async def test_successor_policy_change_during_predecessor_fetch(
    db_session, db_committing_engine, change
):
    tenant, account, factory, transport, deps, admitted, bind, policy = await setup(
        db_session, db_committing_engine
    )
    first = await bind(admitted())
    moved = _agent(model_id="claude-opus-4-6")
    _register(transport.state, moved)
    armed = False

    async def transfer(**kwargs):
        nonlocal armed
        armed = True
        return PreparedReplacement(
            extra_resources=(),
            transfer_file_id=None,
            transfer_kind="transcript",
            user_prefix="previous work",
        )

    inner = deps.anthropic._client._transport

    async def changing(req):
        nonlocal armed
        if armed and req.method == "GET" and req.url.path == f"/v1/sessions/{first.ma_session_id}":
            armed = False
            await policy(change)
        return await inner.handle_async_request(req)

    import httpx
    from anthropic import AsyncAnthropic

    object.__setattr__(
        deps,
        "anthropic",
        AsyncAnthropic(
            api_key="test", http_client=httpx.AsyncClient(transport=httpx.MockTransport(changing))
        ),
    )
    before = transport.creates
    if change == "pin":
        with pytest.raises(AdmissionDenied):
            await bind(admitted(moved), transfer)
        assert transport.creates == before
    else:
        second = await bind(admitted(moved), transfer)
        assert second.admission.memory_read_only, (
            second.admission.memory_read_only,
            transport.state.sessions[second.ma_session_id].metadata,
        )
        assert (
            transport.state.sessions[second.ma_session_id].metadata.get("daimon_sealed") == "vault"
        )


@pytest.mark.parametrize("stored", [True, False], ids=["store", "no-store"])
@pytest.mark.parametrize("change", ["pin", "seal"])
async def test_reuse_after_real_preparation_lock_wait(
    db_session, db_committing_engine, monkeypatch, change, stored
):
    tenant, account, factory, transport, deps, admitted, bind, policy = await setup(
        db_session, db_committing_engine
    )
    first = await bind(admitted())
    if stored:
        await give_writable_store(factory, transport, first, tenant=tenant, account=account)
    from daimon.core import session_preparation

    original = session_preparation.lock_preparation
    entered = asyncio.Event()

    async def waiting(*args, **kwargs):
        entered.set()
        await original(*args, **kwargs)

    monkeypatch.setattr(session_preparation, "lock_preparation", waiting)
    async with factory() as holder, holder.begin():
        await lock_preparation(
            holder,
            tenant_id=tenant.id,
            platform="discord",
            thread_id="thread-1",
            account_id=account.id,
        )
        task = asyncio.create_task(bind(admitted()))
        await asyncio.wait_for(entered.wait(), 5)
        await policy(change)
        assert not task.done()
    if change == "pin":
        with pytest.raises(AdmissionDenied):
            await task
        return
    # Decided again inside the lock: a session with a writable store is not reused, and
    # the turn gets a sealed replacement. One with no store has nothing to write and is kept.
    bound = await task
    assert bound.admission.memory_read_only
    assert bound.admission.origin_seal_ids == frozenset({"vault"})
    if stored:
        assert not bound.reused
        assert bound.ma_session_id != first.ma_session_id
        assert (
            transport.state.sessions[bound.ma_session_id].metadata.get("daimon_sealed") == "vault"
        )
    else:
        assert bound.reused and bound.ma_session_id == first.ma_session_id
        # The provider applies an update from the session's next turn.
        pending = transport.state.pending_agent_update[bound.ma_session_id]
        assert pending["metadata"]["daimon_sealed"] == "vault"


@pytest.mark.parametrize("stored", [True, False], ids=["store", "no-store"])
@pytest.mark.parametrize("change", ["pin", "seal"])
async def test_recovery_adopt_rechecks_after_real_preparation_lock_wait(
    db_session, db_committing_engine, monkeypatch, change, stored
):
    tenant, account, factory, transport, deps, admitted, bind, policy = await setup(
        db_session, db_committing_engine
    )
    first = await bind(admitted())
    moved = _agent(model_id="claude-opus-4-6")
    _register(transport.state, moved)
    second = await bind(admitted(moved))
    assert second.ma_session_id != first.ma_session_id
    if stored:
        await give_writable_store(factory, transport, second, tenant=tenant, account=account)
    from daimon.core.turn import run

    original = run.lock_preparation
    entered = asyncio.Event()

    async def waiting(*args, **kwargs):
        entered.set()
        await original(*args, **kwargs)

    monkeypatch.setattr(run, "lock_preparation", waiting)
    async with factory() as holder, holder.begin():
        await lock_preparation(
            holder,
            tenant_id=tenant.id,
            platform="discord",
            thread_id="thread-1",
            account_id=account.id,
        )
        task = asyncio.create_task(
            _replace_dead_session(
                deps,
                first,
                tenant_id=tenant.id,
                platform="discord",
                thread_id="thread-1",
                dead_session_id=first.ma_session_id,
                dead_mapping_id=first.mapping_id,
            )
        )
        await asyncio.wait_for(entered.wait(), 5)
        await policy(change)
        assert not task.done()
        if change == "seal":
            # Each failed try for the lock decides the turn again before the next try. The
            # second try from here belongs to an attempt that began after the seal.
            for _ in range(2):
                entered.clear()
                async with hang_limit("the next try for the preparation lock"):
                    await entered.wait()
    if change == "seal" and not stored:
        adopted = await task
        assert adopted.adopted and adopted.ma_session_id == second.ma_session_id
        assert adopted.admission.memory_read_only
        assert adopted.admission.origin_seal_ids == frozenset({"vault"})
        async with factory() as session:
            assert await read_session_seals(
                session, tenant_id=tenant.id, ma_session_id=second.ma_session_id
            ) == frozenset({"vault"})
        # The provider applies an update from the session's next turn.
        pending = transport.state.pending_agent_update[second.ma_session_id]
        assert pending["metadata"]["daimon_sealed"] == "vault"
        return
    with pytest.raises(AdmissionDenied if change == "pin" else SessionBusyError):
        await task


@pytest.mark.parametrize("stored", [True, False], ids=["store", "no-store"])
@pytest.mark.parametrize("private", ["dm", "web", None], ids=["dm", "web", "room"])
async def test_recovery_adoption_checks_private_shared_memory(
    db_session, db_committing_engine, private, stored
):
    tenant, account, factory, transport, deps, admitted, bind, _ = await setup(
        db_session, db_committing_engine
    )
    first = await bind(admitted())
    moved = _agent(model_id="claude-opus-4-6")
    _register(transport.state, moved)
    second = await bind(admitted(moved))
    assert second.snapshot is not None and second.snapshot.memory_store_id is None
    if stored:
        await give_writable_store(factory, transport, second, tenant=tenant, account=account)
    assert not second.snapshot.memory_read_only and not second.snapshot.shared_memory_read_only

    current = first.admission
    if private == "dm":
        current = _in_dm(current)
    elif private == "web":
        async with factory.begin() as session:
            person = await make_web_person(session, tenant=tenant, account=account)
        own = place_of(person.id)
        place = build_turn_place(channel_id=own, thread_id="thread-1")
        current = replace(
            current,
            grant=replace(
                current.grant,
                platform="web",
                surface=Surface.WEB,
                turn_place=place,
                run_place=place,
                channel_id=own,
            ),
            origin_channel_id=own,
        )

    async def recover():
        return await _replace_dead_session(
            deps,
            replace(first, admission=current),
            tenant_id=tenant.id,
            platform="discord",
            thread_id="thread-1",
            dead_session_id=first.ma_session_id,
            dead_mapping_id=first.mapping_id,
        )

    if stored:
        with pytest.raises(SessionBusyError) as busy:
            await recover()
        assert busy.value.pending_reasons == ("seal",)
    else:
        replacement = await recover()
        assert replacement.adopted and replacement.ma_session_id == second.ma_session_id


_SCOPE = "channel:discord:vault"
_SHARED, _PERSONAL = (
    {"memory_store_id": "memstore_old"},
    {"personal_memory_store_id": "personal_old"},
)


async def _switch(factory, tenant, key, value):
    async with factory.begin() as session:
        await set_feature_value(
            session,
            tenant_id=tenant.id,
            target=FeatureTarget("workspace"),
            key=key,
            value=value,
            set_by=None,
            surface="cli",
        )


async def _put_in_space(factory, tenant, space, *, fresh_until=None, team_by_mark=False):
    """Stored facts put the room in `space`; they are fresh for the fixture's clock and ours,
    unless `fresh_until` says otherwise."""
    fresh_until = fresh_until or datetime.now(UTC) + timedelta(hours=1)
    async with factory.begin() as session:
        await put_room_in_space(
            session,
            tenant_id=tenant.id,
            guild_id=tenant.external_id,
            room=_SPACE_ROOM,
            space=space,
            people=["user-1"],
            threads=["thread-1"],
            now=_NOW,
            fresh_for=fresh_until - _NOW,
            team_by_mark=team_by_mark,
        )


_MEMBER, _CLIENT = "discord:vault:member", "discord:vault:client"
_RELAY = f"{_MEMBER}:relay"


def _by(admission, who):
    """What admission records of this requester and agent; `reauthorize` makes the hold.

    `client`: no standing could be verified for this one turn, so nothing is stored.
    `relay`: the agent has a signed-identity server, which only admission can see.
    """
    grant = admission.grant
    if who == "client":
        grant = replace(grant, subject=replace(grant.subject, client=True))
    elif who == "relay":
        grant = replace(grant, hold=TurnHold("discord", grant.channel_id, client=False, relay=True))
    return replace(admission, grant=grant, relay_scoped=who == "relay")


async def _raced_turns(
    db_session, db_committing_engine, *, space=None, held=False, made="member", turn="member"
):
    """A turn still bound to `first` after another turn replaced it with `second`."""
    tenant, account, factory, transport, deps, admitted, bind, _ = await setup(
        db_session, db_committing_engine, room="vault" if space is None else _SPACE_ROOM
    )
    if space is not None:
        await _put_in_space(factory, tenant, space)
    if held:
        await _mark_shared(factory, tenant, "vault" if space is None else _SPACE_ROOM)
    first = await bind(_by(admitted(), turn))
    moved = _agent(model_id="claude-opus-4-6")
    _register(transport.state, moved)
    other = _by(admitted(moved), made)
    if made == "relay":
        # Preparation retires what it replaces for a relay agent, so nobody recovers onto
        # that. Another turn's recovery is what leaves its conversation to adopt.
        second = await _replace_dead_session(
            deps,
            replace(first, admission=other),
            tenant_id=tenant.id,
            platform="discord",
            thread_id="thread-1",
            dead_session_id=first.ma_session_id,
            dead_mapping_id=first.mapping_id,
        )
        assert not second.adopted
    else:
        second = await bind(other)
    assert second.ma_session_id != first.ma_session_id
    async with factory.begin() as session:
        await mark_turn_active(
            session, id=first.mapping_id, active_turn_message_id="card-1", now=_NOW
        )

    async def recover(admission, *, before_reading=None, deps=deps, now=None):
        async def decide_in_room(*args, **kwargs):
            if before_reading is not None:
                await before_reading()
            if now is not None:
                kwargs["now"] = now
            return await reauthorize_in_room(*args, **kwargs)

        return await _replace_dead_session(
            deps,
            replace(first, admission=admission),
            tenant_id=tenant.id,
            platform="discord",
            thread_id="thread-1",
            dead_session_id=first.ma_session_id,
            dead_mapping_id=first.mapping_id,
            marker=TurnMarker("card-1", {first.mapping_id}),
            decide_in_room=decide_in_room,
        )

    async def rows():
        async with factory() as session:
            return [
                await get_thread_session_by_id(session, id=turn.mapping_id)
                for turn in (first, second)
            ]

    return tenant, account, factory, transport, deps, admitted, bind, first, second, recover, rows


async def _mark_shared(factory, tenant, room="vault"):
    async with factory.begin() as session:
        await mark_channel_shared(
            session, tenant_id=tenant.id, platform="discord", channel_id=room, source="client"
        )


async def _mark_foreign(factory, tenant):
    """The requester is verified to belong to another organisation."""
    async with factory.begin() as session:
        principal = await get_or_create_platform_principal(
            session, tenant_id=tenant.id, platform="discord", external_id="user-1"
        )
        await mark_principal_foreign(session, principal_id=principal.id, home_id="elsewhere")


def _in_dm(admission):
    """The same person's turn in a Discord DM, with the grant and places of one."""
    grant = replace(
        admission.grant,
        is_dm=True,
        surface=Surface.DM,
        turn_place=build_turn_place(channel_id="dm-1", thread_id="dm:thread-1"),
        run_place=Place(),
        channel_id="dm-1",
        thread_id="dm:thread-1",
    )
    return replace(
        admission,
        grant=grant,
        private_dm_id="dm:thread-1",
        origin_channel_id="dm-1",
        origin_thread_id="dm:thread-1",
    )


@pytest.mark.parametrize(
    ("place", "recorded", "pointer"),
    [
        pytest.param("held", _SHARED, "same", id="room-became-held"),
        pytest.param("dm", _SHARED | {"memory_scope": _SCOPE}, None, id="held-store-to-dm"),
        pytest.param("held", {}, None, id="room-became-held-no-store"),
        pytest.param("dm", {"memory_scope": _SCOPE}, None, id="held-to-dm-no-store"),
        pytest.param("room", {"memory_scope": _SCOPE}, None, id="held-to-open-no-store"),
        pytest.param("room", _SHARED, "same", id="shared-pointer-same"),
        pytest.param("room", _SHARED, "other", id="shared-pointer-changed"),
        pytest.param("room", _SHARED, None, id="shared-pointer-deleted"),
        pytest.param("room", _PERSONAL, "same", id="personal-pointer-same"),
        pytest.param("room", _PERSONAL, "other", id="personal-pointer-changed"),
        pytest.param("room", _PERSONAL, None, id="personal-pointer-deleted"),
        pytest.param("room", None, None, id="unknown-record"),
    ],
)
async def test_recovery_leaves_a_replacement_with_memory_to_preparation(
    db_session, db_committing_engine, place, recorded, pointer
):
    tenant, account, factory, transport, _, _, _, first, second, recover, rows = await _raced_turns(
        db_session, db_committing_engine
    )
    async with factory.begin() as session:
        await session.execute(
            text(
                "UPDATE thread_sessions SET effective_config = CAST(:config AS jsonb) WHERE id = :id"
            ),
            {
                "id": second.mapping_id,
                "config": None
                if recorded is None
                else second.snapshot.model_copy(update=recorded).model_dump_json(),
            },
        )
        if pointer is not None:
            await _insert_memory_pointers(
                session,
                tenant=tenant,
                account=account,
                **{
                    name: (store if pointer == "same" else "memstore_elsewhere")
                    if (store := (recorded or {}).get(field))
                    else None
                    for name, field in (
                        ("shared_id", "memory_store_id"),
                        ("personal_id", "personal_memory_store_id"),
                    )
                },
            )
    if place == "held":
        await _mark_shared(factory, tenant)
    before, calls = await rows(), len(transport.calls)

    with pytest.raises(SessionBusyError) as busy:
        await recover(_in_dm(first.admission) if place == "dm" else first.admission)

    assert busy.value.pending_reasons == ("seal",)
    assert transport.calls[calls:] == [], "the replacement is neither updated nor sent to"
    assert await rows() == before, "the turn's marker and both rows stay as they were"
    assert before[0].active_turn_message_id == "card-1"


@pytest.mark.parametrize(
    ("held", "mark", "recorded", "pending"),
    [
        pytest.param(False, _mark_shared, (None, None), ("seal",), id="room-marked-shared"),
        pytest.param(
            True,
            _mark_foreign,
            (_SCOPE, _MEMBER),
            ("credential_hold",),
            id="requester-marked-foreign",
        ),
    ],
)
async def test_recovery_refuses_a_turn_tightened_before_it_decides_again(
    db_session, db_committing_engine, held, mark, recorded, pending
):
    """There is no opposite case: a hold is never relaxed."""
    tenant, _, factory, transport, _, _, _, first, second, recover, rows = await _raced_turns(
        db_session, db_committing_engine, held=held
    )
    assert hold_key(first.admission.hold) == recorded[1]
    assert (second.snapshot.memory_scope, second.snapshot.mcp_hold) == recorded
    assert second.snapshot.memory_store_id is second.snapshot.personal_memory_store_id is None
    before, calls = await rows(), len(transport.calls)

    with pytest.raises(SessionBusyError) as busy:
        await recover(first.admission, before_reading=lambda: mark(factory, tenant))

    assert busy.value.pending_reasons == pending
    assert transport.calls[calls:] == []
    assert await rows() == before
    assert before[0].active_turn_message_id == "card-1"


async def test_recovery_refuses_a_replacement_of_the_space_its_room_just_left(
    db_session, db_committing_engine
):
    tenant, _, factory, transport, _, _, _, first, second, recover, rows = await _raced_turns(
        db_session, db_committing_engine, space="team"
    )
    assert second.snapshot.space_binding == "team"
    before, calls = await rows(), len(transport.calls)

    with pytest.raises(SessionBusyError) as busy:
        await recover(
            first.admission, before_reading=lambda: _put_in_space(factory, tenant, "south")
        )

    assert busy.value.pending_reasons == ("space_binding",)
    assert transport.calls[calls:] == []
    assert await rows() == before
    assert before[0].active_turn_message_id == "card-1"


@pytest.mark.parametrize("switch", ["shadow", "off"])
async def test_recovery_sees_spaces_turned_on_right_before_its_snapshot(
    db_session, db_committing_engine, switch
):
    tenant, _, factory, transport, _, _, _, first, second, recover, rows = await _raced_turns(
        db_session, db_committing_engine, space="north"
    )
    assert second.snapshot.space_binding == "north"
    await _switch(factory, tenant, "spaces", switch)
    before, calls = await rows(), len(transport.calls)
    waiting = []

    async def arm():
        waiting.append("the next snapshot")

    def turn_on(_conn, _cursor, statement, *_rest):
        if waiting and "REPEATABLE READ" in statement:
            waiting.clear()
            await_only(_put_in_space(factory, tenant, "south"))  # commits on its own connection

    engine = db_committing_engine.sync_engine
    event.listen(engine, "before_cursor_execute", turn_on)
    try:
        with pytest.raises(SessionBusyError) as busy:
            await recover(first.admission, before_reading=arm)
    finally:
        event.remove(engine, "before_cursor_execute", turn_on)

    assert waiting == [], "Spaces was turned on while recovery decided"

    assert busy.value.pending_reasons == ("space_binding",)
    assert transport.calls[calls:] == []
    assert await rows() == before
    assert before[0].active_turn_message_id == "card-1"


def _in_public_thread(admission):
    return replace(admission, grant=replace(admission.grant, public_thread=True))


async def test_facts_that_lapse_during_the_membership_lookup_still_show_the_changed_space(
    db_session, db_committing_engine
):
    tenant, _, factory, transport, deps, _, _, first, _, recover, rows = await _raced_turns(
        db_session, db_committing_engine, space="north"
    )
    time = datetime.now(UTC)
    await _put_in_space(
        factory, tenant, "south", fresh_until=time + timedelta(hours=1), team_by_mark=True
    )
    await _switch(factory, tenant, "audience_hold", "on")
    before, calls, lookups = await rows(), len(transport.calls), []

    async def fetch(*_key):
        nonlocal time
        lookups.append("lookup")
        if len(lookups) == 2:  # the one inside the snapshot of the second decision
            time += timedelta(hours=2)
        return Membership(is_member=True, role_ids=(TEAM_ROLE,))

    with pytest.raises(SessionBusyError) as busy:
        await recover(
            _in_public_thread(first.admission),
            deps=replace(deps, membership_resolver=CachedMembershipResolver(fetch)),
            now=lambda: time,
        )

    assert len(lookups) == 2
    assert busy.value.pending_reasons == ("space_binding",)
    assert transport.calls[calls:] == []
    assert await rows() == before


@pytest.mark.parametrize("hold", ["off", "on"])
async def test_facts_already_lapsed_leave_the_space_unknown(db_session, db_committing_engine, hold):
    """An unknown Space proves no change. With the outside-people hold On an unknown room is
    held, and that refuses the turn."""
    tenant, _, factory, _, _, _, _, first, second, recover, _ = await _raced_turns(
        db_session, db_committing_engine, space="north"
    )
    await _put_in_space(
        factory, tenant, "south", fresh_until=_NOW + timedelta(hours=1), team_by_mark=True
    )
    await _switch(factory, tenant, "audience_hold", hold)
    if hold == "on":
        with pytest.raises(SessionBusyError) as busy:
            await recover(_in_public_thread(first.admission))
        assert busy.value.pending_reasons == ("seal",)
    else:
        adopted = await recover(_in_public_thread(first.admission))
        assert adopted.adopted and adopted.ma_session_id == second.ma_session_id


async def test_deciding_again_judges_every_room_fact_at_one_time(db_session, db_committing_engine):
    """The facts are fresh only at the clock's first answer, long past for the real clock: a
    read that takes a time of its own finds them lapsed and seals, holds or loses the Space."""
    tenant, _, factory, _, deps, admitted, _, _ = await setup(
        db_session, db_committing_engine, room=_SPACE_ROOM
    )
    await _put_in_space(
        factory, tenant, "team", fresh_until=_NOW + timedelta(minutes=1), team_by_mark=True
    )
    await _switch(factory, tenant, "audience_hold", "on")
    asked, lookups = [], []

    def now():
        asked.append(_NOW + len(asked) * timedelta(days=1))
        return asked[-1]

    async def fetch(*_key):
        lookups.append("lookup")
        return Membership(is_member=True, role_ids=(TEAM_ROLE,))

    decided, space = await reauthorize_in_room(
        replace(deps, membership_resolver=CachedMembershipResolver(fetch)),
        _in_public_thread(admitted()),
        tenant_id=tenant.id,
        platform="discord",
        now=now,
    )

    assert (decided.origin_seal_ids, decided.hold, space) == (frozenset(), None, "team")
    assert asked == [_NOW]
    assert lookups == ["lookup"], "the lookup inside the snapshot ran, on its resolver's clock"


async def _in_open_room(factory, tenant, space, *, fresh_until):
    """The room in `space` with stored facts that open it to anyone, and the hold On."""
    await _put_in_space(factory, tenant, space, fresh_until=fresh_until, team_by_mark=True)
    async with factory.begin() as session:
        await session.execute(
            text("UPDATE discord_channel_audience SET team_by_mark = false WHERE tenant_id = :id"),
            {"id": tenant.id},
        )
    await _switch(factory, tenant, "audience_hold", "on")


async def test_facts_that_lapse_while_the_snapshot_opens_are_judged_lapsed(
    db_session, db_committing_engine
):
    tenant, _, factory, transport, _, _, _, first, _, recover, rows = await _raced_turns(
        db_session, db_committing_engine, space="north"
    )
    time = datetime.now(UTC)
    await _in_open_room(factory, tenant, "north", fresh_until=time + timedelta(hours=1))
    before, calls = await rows(), len(transport.calls)
    armed, snapshot, order = [], [], []

    async def arm():
        armed.append("the next snapshot")

    def record(conn, _cursor, statement, *_rest):
        if armed and "REPEATABLE READ" in statement:
            armed.clear()
            snapshot.append(conn.connection.driver_connection)
        if conn.connection.driver_connection in snapshot:
            order.append("SET" if statement.startswith("SET") else "query")

    def now():
        order.append("clock")
        return time + timedelta(hours=2) if snapshot else time

    engine = db_committing_engine.sync_engine
    event.listen(engine, "before_cursor_execute", record)
    try:
        with pytest.raises(SessionBusyError) as busy:
            await recover(_in_public_thread(first.admission), before_reading=arm, now=now)
    finally:
        event.remove(engine, "before_cursor_execute", record)

    assert busy.value.pending_reasons == ("seal",)
    assert order[:3] == ["SET", "query", "clock"] and order.count("clock") == 1
    assert transport.calls[calls:] == []
    assert await rows() == before
    assert before[0].active_turn_message_id == "card-1"


async def test_a_dm_from_a_room_is_decided_again_at_the_supplied_time(
    db_session, db_committing_engine
):
    """The source room's facts are fresh at the supplied time and long past for the real clock."""
    tenant, _, factory, _, deps, admitted, _, _ = await setup(
        db_session, db_committing_engine, room=_SPACE_ROOM
    )
    await _in_open_room(factory, tenant, "team", fresh_until=_NOW + timedelta(minutes=1))
    admission, asked = _in_dm(admitted()), []
    source = DmSource(channel_id=_SPACE_ROOM, thread_id=None)

    def now():
        asked.append(_NOW)
        return _NOW

    decided, space = await reauthorize_in_room(
        deps,
        replace(admission, grant=replace(admission.grant, dm_source=source)),
        tenant_id=tenant.id,
        platform="discord",
        now=now,
    )

    assert (decided.origin_seal_ids, decided.hold, space) == (frozenset(), None, None)
    assert asked == [_NOW]


async def test_a_space_changed_after_adoption_stops_the_posts_and_the_next_turn_moves(
    db_session, db_committing_engine
):
    """The documented limit: a change committed after the snapshot, here during a membership
    lookup, is not seen by adoption."""
    tenant, _, factory, _, deps, _, bind, first, second, recover, rows = await _raced_turns(
        db_session, db_committing_engine, space="team"
    )
    lookups = []

    async def fetch(*_key):
        lookups.append("lookup")
        if len(lookups) == 2:
            await _put_in_space(factory, tenant, "south")
        return Membership(is_member=True, role_ids=(TEAM_ROLE,))

    # Each lookup outlives the resolver's cache, so deciding again asks Discord again.
    resolver = CachedMembershipResolver(fetch, clock=lambda: 60.0 * len(lookups))
    grant = first.admission.grant
    member = replace(grant.subject, verified_membership=True)

    adopted = await recover(
        replace(first.admission, grant=replace(grant, subject=member)),
        deps=replace(deps, membership_resolver=resolver),
    )

    assert len(lookups) == 2
    assert adopted.adopted and adopted.ma_session_id == second.ma_session_id
    old, live = await rows()
    assert (old.active_turn_message_id, live.active_turn_message_id) == (None, "card-1")

    gate, send = OutputGate(), AsyncMock(return_value="sent")
    _install_audience_gate(
        deps,
        tenant_id=tenant.id,
        platform="discord",
        admission=adopted.admission,
        lifecycle=gate,
        prior=None,
        space_binding=adopted.snapshot.space_binding,
    )
    with pytest.raises(AdmissionDenied) as denied:
        await gate.guarded_output(send)()
    assert denied.value.detail == "room_access_changed"
    send.assert_not_awaited()

    async with factory.begin() as session:
        await clear_active_turn(session, id=live.id)
    following = await bind(second.admission)
    assert following.ma_session_id != second.ma_session_id
    assert following.snapshot.space_binding == "south"
    assert (await rows())[1].status == "superseded"


@pytest.mark.parametrize("place", ["open", "held", "dm"])
async def test_deciding_again_in_a_room_is_one_decision_from_one_snapshot(
    db_session, db_committing_engine, place
):
    tenant, _, factory, _, deps, admitted, _, _ = await setup(
        db_session, db_committing_engine, room=_SPACE_ROOM
    )
    await _put_in_space(factory, tenant, "team")
    if place == "held":
        await _mark_shared(factory, tenant, _SPACE_ROOM)
    admission = _in_dm(admitted()) if place == "dm" else admitted()
    alone = await reauthorize(deps, admission)
    seen = []

    def record(conn, _cursor, statement, parameters, *_rest):
        if "FROM feature_values" in statement and "spaces" in str(parameters):
            statement = "the Spaces switch"
        seen.append((conn.connection.driver_connection, conn.get_transaction(), statement))

    engine = db_committing_engine.sync_engine
    event.listen(engine, "before_cursor_execute", record)
    try:
        decided, space = await reauthorize_in_room(
            deps,
            admission,
            tenant_id=tenant.id,
            platform="discord",
            now=lambda: datetime.now(UTC),
        )
    finally:
        event.remove(engine, "before_cursor_execute", record)

    assert decided == alone
    assert (decided.hold is not None) is (place == "held")
    assert space == (None if place == "dm" else "team")

    def reads(table):
        return [(conn, tx) for conn, tx, statement in seen if f"FROM {table}" in statement]

    snapshots = [(conn, tx) for conn, tx, statement in seen if "REPEATABLE READ" in statement]
    policies = reads("tenant_access_policies")
    assert len(snapshots) == 1 and policies == snapshots, "one policy read, in the one snapshot"
    if place != "dm":
        assert reads("shared_channels") == snapshots
        assert reads("discord_guild_facts") == snapshots
        assert reads("space_rooms") == snapshots
        switch = [(conn, tx) for conn, tx, statement in seen if statement == "the Spaces switch"]
        assert switch == snapshots, "the Spaces switch is read once, in the snapshot"


@pytest.mark.parametrize("place", ["room", "held", "dm"])
async def test_recovery_adopts_a_replacement_without_memory_in_its_own_scope(
    db_session, db_committing_engine, place
):
    tenant, _, factory, transport, _, _, _, first, second, recover, rows = await _raced_turns(
        db_session, db_committing_engine
    )
    if place == "held":
        async with factory.begin() as session:
            await session.execute(
                text("UPDATE thread_sessions SET effective_config = :config WHERE id = :id"),
                {
                    "id": second.mapping_id,
                    "config": second.snapshot.model_copy(
                        update={"memory_scope": _SCOPE, "mcp_hold": _MEMBER}
                    ).model_dump_json(),
                },
            )
        await _mark_shared(factory, tenant)
    creates = transport.creates

    recovered = await recover(
        replace(
            _in_dm(first.admission) if place == "dm" else first.admission,
            origin_seal_ids=frozenset({"vault"}),
            memory_read_only=True,
        )
    )

    assert recovered.adopted and recovered.ma_session_id == second.ma_session_id
    assert transport.creates == creates
    pending = transport.state.pending_agent_update[second.ma_session_id]
    assert pending["metadata"]["daimon_sealed"] == "vault"
    old, live = await rows()
    assert old.active_turn_message_id is None
    assert live.active_turn_message_id == "card-1"


async def _rewrite(factory, second, **columns) -> None:
    """Record the replacement differently: row columns, or `config` fields of its snapshot."""
    config = columns.pop("config", {})
    columns["effective_config"] = second.snapshot.model_copy(update=config).model_dump_json()
    names = ", ".join(
        f"{name} = CAST(:{name} AS jsonb)" if name == "effective_config" else f"{name} = :{name}"
        for name in columns
    )
    async with factory.begin() as session:
        await session.execute(
            text(f"UPDATE thread_sessions SET {names} WHERE id = :id"),
            {"id": second.mapping_id, **columns},
        )


async def _assert_left_alone(recover, rows, transport, admission, pending) -> None:
    before, calls = await rows(), len(transport.calls)
    with pytest.raises(SessionBusyError) as busy:
        await recover(admission)
    assert busy.value.pending_reasons == pending
    assert transport.calls[calls:] == [], "the replacement is neither updated nor sent to"
    assert await rows() == before, "the turn's marker and both rows stay as they were"


@pytest.mark.parametrize(
    ("made", "turn", "holds"),
    [
        pytest.param("member", "foreign", (_MEMBER, _CLIENT), id="member-made-client-turn"),
        pytest.param("client", "member", (_CLIENT, _MEMBER), id="client-made-member-turn"),
        pytest.param("member", "relay", (_MEMBER, _RELAY), id="plain-made-relay-turn"),
        pytest.param("relay", "member", (_RELAY, _MEMBER), id="relay-made-plain-turn"),
    ],
)
async def test_recovery_leaves_a_replacement_made_under_another_hold(
    db_session, db_committing_engine, made, turn, holds
):
    """Two holds of one channel share its memory scope; only the credential differs."""
    tenant, _, factory, transport, deps, _, _, first, second, recover, rows = await _raced_turns(
        db_session, db_committing_engine, held=True, made=made, turn=turn
    )
    if turn == "foreign":
        await _mark_foreign(factory, tenant)
    current = await reauthorize(deps, first.admission)
    assert (second.snapshot.mcp_hold, hold_key(current.hold)) == holds
    assert second.snapshot.memory_scope == first.snapshot.memory_scope == _SCOPE
    await _assert_left_alone(recover, rows, transport, first.admission, ("credential_hold",))


@pytest.mark.parametrize(
    ("recorded", "shared", "adopted"),
    [
        pytest.param(_MEMBER, False, True, id="same-hold"),
        pytest.param(None, False, False, id="recorded-none-held-turn"),
        pytest.param(None, True, True, id="shared-thread"),
        pytest.param(_MEMBER, True, False, id="recorded-hold-shared-thread"),
    ],
)
async def test_recovery_compares_the_hold_preparation_would_record(
    db_session, db_committing_engine, recorded, shared, adopted
):
    """A shared thread's session mounts no caller credential, so it records no hold."""
    _, _, factory, transport, _, _, _, first, second, recover, rows = await _raced_turns(
        db_session, db_committing_engine, held=True
    )
    await _rewrite(factory, second, config={"mcp_hold": recorded})
    admission = replace(first.admission, shared_owner=uuid.uuid4() if shared else None)
    if not adopted:
        await _assert_left_alone(recover, rows, transport, admission, ("credential_hold",))
        return
    replacement = await recover(admission)
    assert replacement.adopted and replacement.ma_session_id == second.ma_session_id


@pytest.mark.parametrize(
    ("recorded", "adopted"),
    [("channel-a", True), ("", True), ("channel-b", False), (None, False)],
    ids=["same", "never-recorded", "another", "none"],
)
async def test_recovery_leaves_a_replacement_billed_to_another_channel(
    db_session, db_committing_engine, recorded, adopted
):
    _, _, factory, transport, _, _, _, first, second, recover, rows = await _raced_turns(
        db_session, db_committing_engine
    )
    await _rewrite(factory, second, budget_channel_id=recorded)
    admission = replace(first.admission, budget_channel_id="channel-a")
    if not adopted:
        await _assert_left_alone(recover, rows, transport, admission, ("budget_channel",))
        return
    replacement = await recover(admission)
    assert replacement.adopted and replacement.ma_session_id == second.ma_session_id


@pytest.mark.parametrize("place", ["channel", "dm"])
async def test_a_relay_agents_channel_turn_never_adopts(db_session, db_committing_engine, place):
    """Preparation starts each one fresh, so not even a replacement under its own hold."""
    who = "relay" if place == "channel" else "member"
    *_, transport, deps, _, _, first, second, recover, rows = await _raced_turns(
        db_session, db_committing_engine, made=who, turn=who
    )
    if place == "channel":
        current = await reauthorize(deps, first.admission)
        assert hold_key(current.hold) == second.snapshot.mcp_hold == _RELAY
        await _assert_left_alone(recover, rows, transport, first.admission, ())
        return
    # A private chat reaches one reader: admission records the agent but no hold.
    replacement = await recover(replace(_in_dm(first.admission), relay_scoped=True))
    assert replacement.adopted and replacement.ma_session_id == second.ma_session_id


#: How a replacement differs from the adopting turn in one respect only, and the refusal.
_DIFFERS = {
    "agent_identity": ({"ma_agent_id": "ag_other"}, None),
    "budget_channel": ({"budget_channel_id": "elsewhere"}, ("budget_channel",)),
    "credential_hold": (
        {"config": {"mcp_hold": f"discord:{_SPACE_ROOM}:client"}},
        ("credential_hold",),
    ),
    "memory": ({"config": _SHARED}, ("seal",)),
    "space_binding": ({"config": {"space_binding": "south"}}, ("space_binding",)),
}


def test_every_isolating_reason_has_an_adoption_row():
    assert set(_DIFFERS) == ISOLATING_REASONS | {"memory"}


@pytest.mark.parametrize("respect", sorted(ISOLATING_REASONS | {"memory"}))
async def test_recovery_never_adopts_across_an_isolating_reason(
    db_session, db_committing_engine, respect
):
    """What preparation never runs a turn on, recovery never adopts."""
    _, _, factory, transport, _, _, _, first, second, recover, rows = await _raced_turns(
        db_session, db_committing_engine, space="team", held=True
    )
    columns, pending = _DIFFERS[respect]
    assert second.snapshot.space_binding == "team"
    # As the other turn's recovery leaves it: dead, not superseded.
    async with factory.begin() as session:
        await session.execute(
            text("UPDATE thread_sessions SET status = 'dead' WHERE id = :id"),
            {"id": first.mapping_id},
        )

    await _rewrite(factory, second, **columns)
    if pending is None:
        before = await rows()
        with pytest.raises(SessionRetired, match="moved to another agent"):
            await recover(first.admission)
        assert await rows() == before
    else:
        await _assert_left_alone(recover, rows, transport, first.admission, pending)

    # Without that one difference the same replacement is adopted.
    await _rewrite(
        factory,
        second,
        ma_agent_id=first.admission.agent.id,
        budget_channel_id=first.admission.budget_channel_id,
    )
    replacement = await recover(first.admission)
    assert replacement.adopted and replacement.ma_session_id == second.ma_session_id


async def test_a_hold_changed_after_the_conversation_was_chosen_asks_to_send_again(
    db_session, db_committing_engine
):
    """The requester is marked foreign after preparation read the hold under its lock and
    before the reuse is authorized."""
    tenant, _, factory, transport, _, admitted, bind, _ = await setup(
        db_session, db_committing_engine
    )
    await _mark_shared(factory, tenant)
    first = await bind(admitted())
    assert hold_key(first.admission.hold) == _MEMBER
    seen = []

    def mark(_conn, _cursor, statement, *_rest):
        if "advisory_xact_lock(" in statement and not seen:
            seen.append("locked")
        elif "FROM shared_channels" in statement and seen == ["locked"]:
            seen.append("hold read")
        elif "FROM thread_sessions" in statement and seen == ["locked", "hold read"]:
            seen.append("marked")
            await_only(_mark_foreign(factory, tenant))  # commits on its own connection

    engine = db_committing_engine.sync_engine
    event.listen(engine, "before_cursor_execute", mark)
    try:
        with pytest.raises(SessionBusyError) as busy:
            await bind(admitted())
    finally:
        event.remove(engine, "before_cursor_execute", mark)

    assert seen == ["locked", "hold read", "marked"]
    assert busy.value.pending_reasons == ("audience",)
    assert access_changed(busy.value.pending_reasons), "the person is asked to send again"
    assert transport.creates == 1


@pytest.mark.parametrize(
    ("running", "arriving", "pending"),
    [
        ("member", "foreign", ("credential_hold",)),
        ("client", "member", ("credential_hold",)),
        # A relay agent's channel turn starts fresh whatever differs, so no reason is named.
        ("member", "relay", ()),
        ("relay", "member", ("credential_hold",)),
    ],
    ids=["member-client", "client-member", "plain-relay", "relay-plain"],
)
async def test_a_turn_under_another_hold_waits_and_never_reaches_recovery(
    db_session, db_committing_engine, running, arriving, pending
):
    """Deferred onto the running conversation, it could make the replacement the other adopts."""
    tenant, _, factory, transport, _, admitted, bind, _ = await setup(
        db_session, db_committing_engine
    )
    await _mark_shared(factory, tenant)
    first = await bind(_by(admitted(), running))
    async with factory.begin() as session:
        await mark_turn_active(
            session,
            id=first.mapping_id,
            active_turn_message_id="card-1",
            now=datetime.now(UTC),
        )
    if arriving == "foreign":
        await _mark_foreign(factory, tenant)
    creates = transport.creates
    with pytest.raises(SessionBusyError) as busy:
        await bind(_by(admitted(), arriving))
    assert busy.value.pending_reasons == pending
    assert transport.creates == creates


async def test_a_turn_refused_adoption_runs_on_that_conversation_once_prepared(
    db_session, db_committing_engine, monkeypatch
):
    """Both turns lose one session and the other's recovery wins, on an older process that
    still gave it a store. Its pointer names that store, so preparation reuses it."""
    from daimon.core.turn import run

    tenant, account, factory, transport, deps, admitted, bind, _ = await setup(
        db_session, db_committing_engine
    )
    first = await bind(admitted())
    transport.state.sessions[first.ma_session_id] = transport.state.sessions[
        first.ma_session_id
    ].model_copy(update={"archived_at": _NOW})
    original, winners = run._replace_dead_session, []

    async def lose_the_race(deps, prepared, **kwargs):
        winner = await original(deps, prepared, **{**kwargs, "marker": None})
        winners.append(winner)
        await give_writable_store(factory, transport, winner, tenant=tenant, account=account)
        return await original(deps, prepared, **kwargs)

    monkeypatch.setattr(run, "_replace_dead_session", lose_the_race)
    results = []

    async def drive(prepared):
        return await run_prepared(
            deps, prepared, tenant_id=tenant.id, thread_id="thread-1", user_message="hello"
        )

    try:
        await drive(first)
    except SessionBusyError as busy:
        results.append(("refused", busy.pending_reasons))
    (winner,) = winners
    creates = transport.creates
    retried = await bind(admitted())
    results.append(("prepared", retried.reused, retried.ma_session_id == winner.ma_session_id))
    outcome = await drive(retried)
    results.append(("ran", outcome.recovered, outcome.ma_session_id == winner.ma_session_id))

    assert results == [
        ("refused", ("seal",)),
        ("prepared", True, True),
        ("ran", False, True),
    ]
    assert outcome.state.error is None
    assert transport.creates == creates, "no further conversation is made"
    assert len(winners) == 1, "the retry never enters recovery again"
    async with factory() as session:
        live = await get_thread_session_by_id(session, id=winner.mapping_id)
    assert live.effective_config.memory_store_id == "memstore_old"


@pytest.mark.parametrize("change", ["pin", "seal", "hold"])
async def test_recovery_create_rechecks_after_transcript_replay(
    db_session, db_committing_engine, monkeypatch, change
):
    tenant, account, factory, transport, deps, admitted, bind, policy = await setup(
        db_session, db_committing_engine
    )
    first = await bind(admitted())
    from daimon.core.turn import run

    async def replay(*args, **kwargs):
        await (_mark_foreign(factory, tenant) if change == "hold" else policy(change))
        return None

    monkeypatch.setattr(run, "_replay_previous_session", replay)
    before = transport.creates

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

    if change == "pin":
        with pytest.raises(AdmissionDenied):
            await recover()
        assert transport.creates == before
    elif change == "hold":
        # The member's conversation was read for this successor: no guest's session gets it.
        with pytest.raises(SessionBusyError) as busy:
            await recover()
        assert busy.value.pending_reasons == ("credential_hold",)
        assert transport.creates == before
    else:
        recovered = await recover()
        assert (
            transport.state.sessions[recovered.ma_session_id].metadata.get("daimon_sealed")
            == "vault"
        )


@pytest.mark.parametrize("change", ["pin", "seal", "guest"])
async def test_create_rechecks_right_before_sessions_create(
    db_session, db_committing_engine, monkeypatch, change
):
    """A requester marked as an outside guest counts also for an agent tied to the room, where
    the turn asked before publishing already and nothing else it is made with changes."""
    tenant, account, factory, transport, deps, admitted, bind, policy = await setup(
        db_session, db_committing_engine
    )
    from daimon.core.turn import prepare

    original = prepare.agent_key_file
    if change == "guest":
        await policy("tied")

    async def env_hash_then_change(*args, **kwargs):
        result = await original(*args, **kwargs)
        await (_mark_foreign(factory, tenant) if change == "guest" else policy(change))
        return result

    monkeypatch.setattr(prepare, "agent_key_file", env_hash_then_change)
    before = transport.creates
    with pytest.raises(AdmissionDenied if change == "pin" else SessionBusyError):
        await bind(admitted())
    assert transport.creates == before


async def test_dm_source_sealed_during_replacement_is_not_a_preparation_failure(
    db_session, db_committing_engine
):
    from daimon.core.turn.admission import DmSource
    from daimon.core.turn.errors import DmSourceSealedError

    tenant, account, factory, transport, deps, admitted, bind, policy = await setup(
        db_session, db_committing_engine
    )

    def from_dm(agent=None):
        admission = admitted(agent)
        assert admission.grant is not None
        grant = replace(admission.grant, dm_source=DmSource(channel_id="source", thread_id=None))
        return replace(admission, grant=grant)

    await bind(from_dm())
    moved = _agent(model_id="claude-opus-4-6")
    _register(transport.state, moved)
    before = transport.creates

    async def seal_source_during_transfer(**kwargs):
        async with factory.begin() as session:
            await seed_access_policy(
                session,
                tenant_id=tenant.id,
                policy=TenantAccessPolicy(sealed_channel_ids=("source",)),
            )
        return PreparedReplacement(
            extra_resources=(),
            transfer_file_id=None,
            transfer_kind="transcript",
            user_prefix="previous work",
        )

    with pytest.raises(DmSourceSealedError):
        await bind(from_dm(moved), seal_source_during_transfer)
    assert transport.creates == before


@pytest.mark.parametrize(
    ("lands", "reason"),
    [("while the work is fetched", "credential_hold"), ("right before the create", "seal")],
)
async def test_a_hold_changed_after_the_carry_was_decided_refuses_the_successor(
    db_session, db_committing_engine, monkeypatch, lands, reason
):
    """The requester is marked foreign once the member's work was let into the successor. No
    session gets that work under the guest's hold; the next turn starts clean under it."""
    from daimon.core.turn import prepare

    tenant, _, factory, transport, _, admitted, bind, _ = await setup(
        db_session, db_committing_engine
    )
    await bind(admitted())
    moved = _agent(model_id="claude-opus-4-6")
    _register(transport.state, moved)
    changed = []

    async def change():
        if not changed:
            changed.append(lands)
            await _mark_foreign(factory, tenant)

    async def transfer(**kwargs):
        if lands == "while the work is fetched":
            await change()
        return PreparedReplacement(
            extra_resources=(),
            transfer_file_id=None,
            transfer_kind="transcript",
            user_prefix="previous work",
        )

    original = prepare.agent_key_file

    async def key_file(*args, **kwargs):
        found = await original(*args, **kwargs)
        if lands == "right before the create":
            await change()
        return found

    monkeypatch.setattr(prepare, "agent_key_file", key_file)
    before = transport.creates
    with pytest.raises(SessionBusyError) as busy:
        await bind(admitted(moved), transfer)
    assert busy.value.pending_reasons == (reason,)
    assert transport.creates == before

    again = await bind(admitted(moved), transfer)
    assert transport.creates == before + 1
    assert again.snapshot.mcp_hold == "discord:vault:client"
    assert again.continuity.clean_start and "previous work" not in again.continuity.user_prefix
