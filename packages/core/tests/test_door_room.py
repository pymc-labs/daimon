"""Routine room evidence and audience documents through the real stores."""

from dataclasses import replace
from typing import Literal
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest
from daimon.core import signed_evidence
from daimon.core._models import LeadIntakeExecution
from daimon.core.call_place import CallPlace
from daimon.core.caller_proof import (
    REFUSE_DISCORD_ACCESS_UNAVAILABLE,
    REFUSE_NO_ELIGIBLE_SPACE,
    CallerProof,
    CallerRefused,
    classify_caller,
)
from daimon.core.discord_admission import LiveGuild
from daimon.core.door_room import (
    RoomReadScope,
    room_read_document,
    room_read_scope,
    routine_thread_parent,
)
from daimon.core.door_routine import gather_routine_evidence
from daimon.core.mcp_auth import SessionCredential
from daimon.core.place_decision import OpenSpace, PlaceCalculation
from daimon.core.routine_approval import revision_now
from daimon.core.signed_evidence import (
    EvidenceRefused,
    RoutineRoomEvidence,
    routine_room_evidence_in,
    signed_evidence_in,
)
from daimon.core.stores.accounts import get_account
from daimon.core.stores.discord_raw_facts import MEMBER, Overwrite
from daimon.core.stores.lead_intake import read_routine_execution
from daimon.core.stores.routines import create_routine, get_routine
from daimon.core.stores.tenants import get_tenant
from daimon.testing.factories import make_platform_principal
from daimon.testing.shared_helpers import settings as core_settings
from daimon_door import LiveCaller, Person, Space, UnattendedCaller, document_text, read_document

from .test_door_routine import _guild
from .test_signed_evidence import (
    ASKER,
    GENERAL,
    GUILD,
    NONVIEWER,
    OPERATION,
    OTHER,
    SMALL,
    TEAM,
    THREAD,
    VR,
    CertifiedRoom,
    _at,
    _channel,
    _ordinary,
    _policy,
    _set_spaces,
    _set_tool,
)
from .test_signed_evidence import certified_room as certified_room
from .test_signed_evidence import sessions as sessions


@pytest.fixture(autouse=True)
def evidence_time(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(signed_evidence, "_monotonic", lambda: 100.0)


def _place(room: CertifiedRoom, *, thread: bool = False) -> CallPlace:
    return replace(
        room.caller,
        entry="routine",
        kind="thread" if thread else "channel",
        person=None,
        thread_id=THREAD if thread else None,
        public_thread=thread,
        attended=False,
        routine_id=uuid4(),
    )


async def _read(room: CertifiedRoom, *, live: LiveGuild) -> RoutineRoomEvidence | EvidenceRefused:
    async with room.snapshot() as db:
        return await routine_room_evidence_in(
            db, caller=_place(room), operation=OPERATION, live=live
        )


async def _scope(room: CertifiedRoom, *, live: LiveGuild) -> RoomReadScope | CallerRefused:
    proof = CallerProof("routine", False, None, _place(room), "space", GENERAL, None, own=False)
    async with room.snapshot() as db:
        return await room_read_scope(
            db, proof=proof, room_id=GENERAL, thread_id=None, operation=OPERATION, live=live
        )


def _guest_view(room: CertifiedRoom, user: str = OTHER, *, role: str = "91") -> CertifiedRoom:
    raw = replace(
        room.raw,
        roles={**room.raw.roles, role: VR},
        members=tuple(
            replace(member, role_ids=(role,)) if member.id == user else member
            for member in room.raw.members
        ),
    )
    return replace(room, raw=raw, rows=_ordinary(raw, team_rooms=(GENERAL,)))


@pytest.mark.parametrize(
    ("kind", "channel_type", "guest"),
    [
        ("channel", 0, False),
        ("channel", 5, False),
        ("thread", 0, False),
        ("channel", 0, True),
        ("thread", 0, True),
    ],
)
async def test_active_routine_room_document(
    certified_room: CertifiedRoom,
    monkeypatch: pytest.MonkeyPatch,
    kind: Literal["channel", "thread"],
    channel_type: int,
    guest: bool,
) -> None:
    room = _guest_view(certified_room) if guest else certified_room
    document_person = AsyncMock(side_effect=AssertionError("routine looked up a person"))
    monkeypatch.setattr(signed_evidence, "document_person", document_person)
    account_id = room.caller.person
    assert account_id is not None
    execution_id = uuid4()
    expires_at = _at(60)
    live = _guild(replace(room, raw=_channel(room.raw, GENERAL, type=channel_type)), 120, "valid")
    revision = await _set_spaces(
        room,
        {
            "north": {
                "member_roles": [TEAM],
                "rooms": [GENERAL] if guest else [],
                "guest_roles": ["91"] if guest else [],
                "mcp_servers": {"tools": {"family": "company"}},
            }
        },
        team_room_ids=(GENERAL,) if guest else (),
    )
    async with room.sessions.begin() as writer:
        tenant = await get_tenant(writer, room.tenant_id)
        account = await get_account(writer, account_id)
        assert tenant is not None and account is not None
        await make_platform_principal(
            writer, platform="discord", external_id=ASKER, tenant=tenant, account=account
        )
        routine = await create_routine(
            writer,
            tenant_id=room.tenant_id,
            created_by_user_id=ASKER,
            agent_id=OPERATION.agent,
            agent_name="example-agent",
            cron_expr="0 * * * *",
            timezone_="UTC",
            trigger_message="Summarize",
            channel_id=GENERAL,
            destination_kind=kind,
            destination_id=THREAD if kind == "thread" else GENERAL,
        )
        writer.add(
            LeadIntakeExecution(
                tenant_id=room.tenant_id,
                id=execution_id,
                routine_id=routine.id,
                expires_at=expires_at,
                routine_revision=await revision_now(writer, routine),
            )
        )
    claim = (routine.id, execution_id)
    credential = SessionCredential(
        room.tenant_id,
        account_id,
        uuid4(),
        str(uuid4()),
        None,
        uuid4(),
        expires_at,
        ASKER,
        routine_execution=claim,
    )
    async with room.snapshot() as reader:
        current = await get_routine(reader, routine.id, tenant_id=room.tenant_id)
        assert current is not None
        parent = routine_thread_parent(current, live)
        assert parent == (GENERAL if kind == "thread" else None)
        if kind == "thread":
            for changed in (
                _channel(room.raw, THREAD, type=12),
                _channel(room.raw, THREAD, parent_id=SMALL),
                replace(room.raw, channels=tuple(c for c in room.raw.channels if c.id != THREAD)),
            ):
                assert (
                    routine_thread_parent(current, _guild(replace(room, raw=changed), 120, "valid"))
                    != GENERAL
                )
        routine_evidence = await gather_routine_evidence(
            reader,
            settings=core_settings(),
            credential=credential,
            routine_execution=claim,
            routine=current,
            platform="discord",
            origin=None,
            thread_parent=parent,
            execution=await read_routine_execution(reader, room.tenant_id, *claim),
            now=_at(3),
        )
        proof = classify_caller(routine_evidence, tool_name="read", now=_at(3))
        assert isinstance(proof, CallerProof)
        assert proof.person is None and not proof.own and not proof.call_place.reach
        scope = await room_read_scope(
            reader,
            proof=proof,
            room_id=GENERAL,
            thread_id=proof.thread_id,
            operation=OPERATION,
            live=live,
        )
    assert isinstance(scope, RoomReadScope), scope
    assert scope.live is live and scope.deadline == 120
    document = read_document(document_text(room_read_document(scope)))
    assert document.server == "tools"
    assert document.caller == UnattendedCaller("routine", None)
    assert document.place.kind == "space"
    assert document.place.room == GENERAL
    assert document.place.thread == (THREAD if kind == "thread" else None)
    assert document.place.policy_rev == revision
    assert document.place.spaces == (Space("north", "member", {"family": "company"}),)
    assert document.place.all_readers_internal is not guest
    assert document.place.history.rooms == (f"discord:{GUILD}:{GENERAL}",)
    assert document.place.history.unlisted_threads == "closed"
    document_person.assert_not_called()


async def test_routine_refuses_noninternal_viewer(certified_room: CertifiedRoom) -> None:
    room = certified_room
    raw = _channel(room.raw, GENERAL, overwrites=(Overwrite(MEMBER, NONVIEWER, VR, 0),))
    live = _guild(replace(room, raw=raw), 120, "valid")
    assert await _read(room, live=live) == EvidenceRefused("not_internal")


@pytest.mark.parametrize(
    ("case", "reason"),
    [
        ("nonreader", "not_internal"),
        ("guest", "space_denied"),
        ("gone", "not_internal"),
        ("nonstaff member", "space_denied"),
    ],
)
async def test_routine_owner_must_read_and_belong(
    certified_room: CertifiedRoom, case: str, reason: str
) -> None:
    room = certified_room
    if case == "nonreader":
        room = replace(
            room, raw=_channel(room.raw, GENERAL, overwrites=(Overwrite(MEMBER, ASKER, 0, VR),))
        )
    elif case == "nonstaff member":
        room = _guest_view(room, ASKER)
        await _set_spaces(
            room,
            {"north": {"member_roles": [TEAM, "91"], "rooms": [GENERAL], "mcp_servers": ["tools"]}},
            team_room_ids=(GENERAL,),
        )
    elif case == "guest":
        member_role = "710000000000000002"
        room = replace(
            room,
            raw=replace(
                room.raw,
                roles={**room.raw.roles, member_role: 0},
                members=tuple(
                    replace(m, role_ids=(*m.role_ids, member_role)) if m.id == OTHER else m
                    for m in room.raw.members
                ),
            ),
        )
        await _set_spaces(
            room,
            {
                "north": {
                    "member_roles": [member_role],
                    "guest_roles": [TEAM],
                    "rooms": [GENERAL],
                    "mcp_servers": ["tools"],
                },
                # A member elsewhere passes placement, so only this Space's own rule refuses.
                "south": {"member_roles": [TEAM], "rooms": [SMALL]},
            },
        )
    live = _guild(room, 120, "absent" if case == "gone" else "valid")
    assert await _read(room, live=live) == EvidenceRefused(reason)
    # The person reads one of two sentences: this one, or that Discord can't be checked now.
    assert await _scope(room, live=live) == CallerRefused(
        "no_eligible_space", REFUSE_NO_ELIGIBLE_SPACE
    )
    assert await _scope(room, live=_guild(room, 100, "valid")) == CallerRefused(
        "discord_access_unavailable", REFUSE_DISCORD_ACCESS_UNAVAILABLE
    )


@pytest.mark.parametrize(
    ("case", "reason"),
    [
        ("excluded", "policy_denied"),
        ("unpinned", "space_denied"),
        ("no room pins", None),
        ("unattached", "space_denied"),
        ("missing settings", "space_denied"),
        ("deny", "policy_denied"),
        ("ask", "policy_denied"),
    ],
)
async def test_routine_needs_space_settings_and_tool_permission(
    certified_room: CertifiedRoom, monkeypatch: pytest.MonkeyPatch, case: str, reason: str | None
) -> None:
    room = certified_room
    if case in ("excluded", "unpinned", "unattached", "no room pins"):
        async with room.sessions.begin() as writer:
            if case == "excluded":
                await _policy(writer, room.tenant_id, (SMALL,), excluded_room_ids=[GENERAL])
            elif case == "unpinned":
                await _policy(writer, room.tenant_id, (SMALL,))
            elif case == "no room pins":
                await _policy(writer, room.tenant_id, ())
            else:
                await _policy(writer, room.tenant_id, attached=("other",))
    elif case == "missing settings":
        # The policy parser normally creates a settings block for every attachment.
        monkeypatch.setattr(
            PlaceCalculation, "open_spaces", lambda self, server: (OpenSpace("north", (server,)),)
        )
    else:
        await _set_tool(room, "tools/read", case)
    result = await _read(room, live=_guild(room, 120, "valid"))
    if reason is None:
        assert isinstance(result, RoutineRoomEvidence)
        assert result.all_readers_internal
    else:
        assert result == EvidenceRefused(reason)


@pytest.mark.parametrize(
    ("case", "reason"),
    [
        ("private", "not_public"),
        ("wrong parent", "not_public"),
        ("equal ids", "invalid"),
        ("missing thread", "not_public"),
        ("forum channel", "not_public"),
    ],
)
async def test_routine_room_destination_is_checked(
    certified_room: CertifiedRoom, case: str, reason: str
) -> None:
    room = certified_room
    caller = _place(room, thread=case != "forum channel")
    raw = room.raw
    if case == "private":
        raw = _channel(raw, THREAD, type=12)
    elif case == "wrong parent":
        raw = _channel(raw, THREAD, parent_id=SMALL)
    elif case == "equal ids":
        caller = replace(caller, thread_id=GENERAL)
    elif case == "missing thread":
        raw = replace(raw, channels=tuple(c for c in raw.channels if c.id != THREAD))
    else:
        raw = _channel(raw, GENERAL, type=15)
    async with room.snapshot() as db:
        result = await routine_room_evidence_in(
            db,
            caller=caller,
            operation=OPERATION,
            live=_guild(replace(room, raw=raw), 120, "valid"),
        )
    assert result == EvidenceRefused(reason)


async def test_room_evidence_paths_cannot_substitute_for_each_other(
    certified_room: CertifiedRoom,
) -> None:
    room = certified_room
    live = _guild(room, 120, "valid")
    async with room.snapshot() as db:
        assert await routine_room_evidence_in(
            db, caller=room.caller, operation=OPERATION, live=live
        ) == EvidenceRefused("invalid")
        assert await signed_evidence_in(
            db, caller=_place(room, thread=True), operation=OPERATION, live=live
        ) == EvidenceRefused("invalid")


async def test_routine_room_evidence_requires_a_live_observation(
    certified_room: CertifiedRoom,
) -> None:
    live = _guild(certified_room, 100, "valid")
    assert await _read(certified_room, live=live) == EvidenceRefused("unavailable")


@pytest.mark.parametrize("guest", [False, True])
async def test_room_scope_for_a_person_uses_the_proven_thread(
    certified_room: CertifiedRoom,
    guest: bool,
) -> None:
    room = _guest_view(certified_room) if guest else certified_room
    await _set_spaces(
        room,
        {
            "north": {
                "member_roles": [TEAM],
                "guest_roles": ["91"] if guest else [],
                "rooms": [GENERAL] if guest else [],
                "mcp_servers": ["tools"],
            }
        },
        team_room_ids=(GENERAL,) if guest else (),
    )
    proof = CallerProof(
        "live", True, room.caller.person, room.caller, "space", GENERAL, THREAD, own=False
    )
    live = _guild(room, 120, "valid")
    async with room.snapshot() as db:
        scope = await room_read_scope(
            db, proof=proof, room_id=GENERAL, thread_id=THREAD, operation=OPERATION, live=live
        )
        mismatch = await room_read_scope(
            db, proof=proof, room_id=GENERAL, thread_id=None, operation=OPERATION, live=live
        )
    assert isinstance(mismatch, CallerRefused) and mismatch.code == "no_eligible_space"
    assert isinstance(scope, RoomReadScope) and scope.live is live
    document = room_read_document(scope)
    assert document.caller == LiveCaller(Person(str(room.caller.person)))
    assert document.place.room == GENERAL and document.place.thread == THREAD
    assert document.place.all_readers_internal is not guest
