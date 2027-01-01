"""Private read evidence and documents through the real stores."""

from __future__ import annotations

import asyncio
from dataclasses import dataclass, replace
from datetime import UTC, datetime, timedelta
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest
from daimon.core import door_private
from daimon.core._models import ExecutionGrant, PlatformPrincipal, Routine
from daimon.core.audience_facts import AudienceChannel, AudienceMember
from daimon.core.caller import SessionTurn
from daimon.core.caller_proof import (
    REFUSE_DISCORD_ACCESS_UNAVAILABLE,
    REFUSE_NO_ELIGIBLE_SPACE,
    REFUSE_UNSUPPORTED_RUN_PERSONAL_GOOGLE,
    REFUSE_UNVERIFIED_COMPANY_EMAIL,
    REFUSE_UNVERIFIED_PRIVATE_CHAT,
    REFUSE_UNVERIFIED_ROUTINE_DESTINATION,
    CallerProof,
    CallerRefused,
    classify_caller,
)
from daimon.core.channel_visibility import DiscordOverwrite
from daimon.core.discord_admission import DiscordAdmission, LiveGuild
from daimon.core.discord_rest import GuildSnapshot
from daimon.core.door_private import PrivateReadScope, private_read_document, private_read_scope
from daimon.core.door_private_execution import PrivateExecutionPort
from daimon.core.door_registration import eligible_door_registrations
from daimon.core.door_routine import gather_routine_evidence
from daimon.core.door_selection import PERSONAL_GOOGLE_READS, PERSONAL_GOOGLE_TOOLS
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.mcp_auth import SessionCredential
from daimon.core.private_job import tools_digest
from daimon.core.private_job_words import SHARED_JOB_HINT
from daimon.core.routine_approval import proven_private_run, revision_now
from daimon.core.stores.accounts import get_account
from daimon.core.stores.domain import Role, TurnOriginRow
from daimon.core.stores.execution_grants import read_routine_execution
from daimon.core.stores.external_ids import unlink
from daimon.core.stores.routines import (
    PrivateRequester,
    create_routine,
    get_routine,
    update_routine,
)
from daimon.core.stores.tenants import get_tenant
from daimon.core.stores.turn_origins import bind_origin_session, create_origin, get_session_origin
from daimon.core.turn_hold import TurnHold
from daimon.testing.builders import set_routine_private
from daimon.testing.factories import make_account, make_platform_principal, make_routine
from daimon.testing.shared_helpers import settings as core_settings
from daimon_door import (
    History,
    LiveCaller,
    OwnerRead,
    Person,
    Placed,
    Read,
    Space,
    UnattendedCaller,
    document_text,
    read_document,
)
from sqlalchemy import update
from sqlalchemy.exc import MultipleResultsFound
from structlog.testing import capture_logs

from .test_caller_proof_matrix import ACCOUNT, NOW, ROUTINE_DM
from .test_door_decision import read_setup as read_setup
from .test_signed_evidence import (
    ASKER,
    BOT,
    GENERAL,
    GUILD,
    OTHER,
    SCAN_FACTS,
    SMALL,
    TEAM,
    THREAD,
    CertifiedRoom,
    _at,
    _set_spaces,
    _tie_address,
)
from .test_signed_evidence import certified_room as certified_room
from .test_signed_evidence import sessions as sessions


def test_room_routine_release_refuses_authority_that_ends_during_checks() -> None:
    from daimon.core.door_decision import ReadRefused
    from daimon.core.door_routine import (
        _room_routine_release_by,  # pyright: ignore[reportPrivateUsage]
    )

    with pytest.raises(ReadRefused, match="expired"):
        _room_routine_release_by(
            sampled_at=100.0,
            checked_at=NOW,
            expires_at=NOW + timedelta(seconds=1),
            by=200.0,
            current=102.0,
        )


def test_routine_private_document_keeps_its_wire_bytes(certified_room: CertifiedRoom) -> None:
    proof = classify_caller(ROUTINE_DM, tool_name="summary", now=NOW)
    assert isinstance(proof, CallerProof)
    scope = PrivateReadScope(
        proof,
        "tools",
        Person(str(ACCOUNT)),
        7,
        (Space("member", "member", {"enabled": True}),),
        History(),
        _guild(certified_room, 0, "valid"),
    )
    assert document_text(private_read_document(scope)) == (
        '{"caller":{"entry":"routine","kind":"unattended","person":'
        '{"account":"00000000-0000-0000-0000-000000000002","email":null,"email_how":null,'
        '"github_id":null}},"operation":{"kind":"read"},"place":{"all_readers_internal":false,'
        '"history":{"closed_threads":[],"open_threads":[],"rooms":[],"unlisted_threads":"closed"},'
        '"kind":"private","outcome":"placed","own":null,"policy_rev":7,"private_coverage":"checked",'
        '"reader_emails":null,"room":null,"spaces":[{"name":"member","settings":{"enabled":true},'
        '"standing":"member"}],"thread":null},"server":"tools","v":2}'
    )


async def _live_credential(
    room: CertifiedRoom, *, now: datetime, principal_state: str
) -> tuple[SessionCredential, TurnOriginRow]:
    account_id = room.caller.person
    assert account_id is not None
    agent_name, ma_agent_id = "example", "agent_example"
    channel_id, thread_id = "410", "dm:scope"
    expires_at = now + timedelta(hours=1)
    grant = str(uuid4())
    async with room.sessions.begin() as writer:
        tenant = await get_tenant(writer, room.tenant_id)
        account = await get_account(writer, account_id)
        assert tenant is not None and account is not None
        if principal_state == "foreign home":
            writer.add(
                PlatformPrincipal(
                    tenant_id=tenant.id,
                    platform="discord",
                    external_id=ASKER,
                    account_id=account_id,
                    foreign_home_id="foreign-workspace",
                )
            )
        elif principal_state != "missing":
            principal_account = (
                await make_account(writer, tenant=tenant)
                if principal_state == "different account"
                else account
            )
            await make_platform_principal(
                writer,
                platform="discord",
                external_id=ASKER,
                tenant=tenant,
                account=principal_account,
            )
        origin = await create_origin(
            writer,
            tenant_id=tenant.id,
            account_id=account_id,
            platform="discord",
            parent_channel_id=channel_id,
            thread_id=thread_id,
            responder_ma_agent_id=ma_agent_id,
            responder_name=agent_name,
            configuration_target_ma_agent_id=None,
            configuration_target_name=None,
            role=Role.USER,
            expires_at=expires_at,
            now=now,
            sender_foreign=False,
            shared_channel=False,
            attended=True,
            own_dm_reach=True,
            platform_channel_id=channel_id,
            platform_message_id="510",
        )
    credential = SessionCredential(
        room.tenant_id,
        account_id,
        derive_agent_uuid(tenant_id=room.tenant_id, ma_agent_id=ma_agent_id),
        grant,
        None,
        uuid4(),
        expires_at,
        ASKER,
        "private",
    )
    return credential, origin.model_copy(update={"human_invocation": True})


@pytest.mark.parametrize(
    "state",
    ["valid", "missing", "different account", "foreign home", "ambiguous", "held"],
)
async def test_live_turn_evidence(
    certified_room: CertifiedRoom, state: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    now = NOW
    credential, origin = await _live_credential(certified_room, now=now, principal_state=state)
    if state == "ambiguous":
        # The schema enforces uniqueness. Exercise the lookup's failure path directly.
        monkeypatch.setattr(
            door_private, "find_platform_principal", AsyncMock(side_effect=MultipleResultsFound)
        )
    if state == "held":
        credential = replace(credential, hold=TurnHold("discord", GENERAL, False))

    async with certified_room.sessions() as db:
        evidence = await door_private.live_turn_evidence(
            db, credential=credential, turn=SessionTurn(origin, granted=True)
        )
    assert evidence.person == credential.account_id and evidence.asker_user_id == ASKER
    assert evidence.held == (GENERAL if state == "held" else None)
    assert evidence.foreign_home is (
        state in ("missing", "different account", "foreign home", "ambiguous")
    )
    assert evidence.turn.granted and evidence.turn.origin is not None
    proof = classify_caller(evidence, tool_name="summary", now=now)
    if state == "valid":
        assert isinstance(proof, CallerProof)
        assert proof.call_place.reach is True
        assert (proof.caller_kind, proof.place, proof.own, proof.person) == (
            "live",
            "private",
            True,
            evidence.turn.origin.account_id,
        )
    else:
        assert proof == CallerRefused("unverified_private_chat", REFUSE_UNVERIFIED_PRIVATE_CHAT)


@pytest.mark.parametrize("state", ["valid", "mixed", "guest", "unavailable", "expired"])
async def test_live_private_document(certified_room: CertifiedRoom, state: str) -> None:
    room = certified_room
    now = NOW
    credential, origin = await _live_credential(room, now=now, principal_state="valid")
    async with room.sessions() as db:
        evidence = await door_private.live_turn_evidence(
            db, credential=credential, turn=SessionTurn(origin, granted=True)
        )
    proof = classify_caller(evidence, tool_name="summary", now=now)
    assert isinstance(proof, CallerProof)
    policy = {
        "guest": {
            "member_roles": ["74"],
            "guest_roles": [TEAM],
            "mcp_servers": {"tools": {"guest": True}},
        },
        "unattached": {"member_roles": [TEAM], "mcp_servers": {"other": {}}},
    }
    if state != "guest":
        policy["member"] = {"member_roles": [TEAM], "mcp_servers": {"tools": {"member": True}}}
    if state == "valid":
        policy["default"] = {"member_roles": [TEAM], "mcp_servers": {"tools": {"default": True}}}
    revision = await _set_spaces(room, policy)
    await _tie_address(room)
    ready_by = asyncio.get_running_loop().time() + 60
    discord = AsyncMock(spec=DiscordAdmission)
    discord.read.return_value = (
        "unavailable"
        if state == "unavailable"
        else _guild(room, 0 if state == "expired" else ready_by, state)
    )
    scope = await door_private.private_read_scope(
        room.sessions,
        discord=discord,
        proof=proof,
        guild_id=GUILD,
        server="tools",
        ready_by=ready_by,
    )
    if state in ("expired", "unavailable"):
        assert scope == CallerRefused(
            "discord_access_unavailable", REFUSE_DISCORD_ACCESS_UNAVAILABLE
        )
    elif state == "guest":
        assert scope == CallerRefused("no_eligible_space", REFUSE_NO_ELIGIBLE_SPACE)
    else:
        assert not isinstance(scope, CallerRefused)
        wire = document_text(door_private.private_read_document(scope))
        document = read_document(wire)
        assert document.server == "tools" and document.operation == Read()
        assert document.caller == LiveCaller(
            Person(str(credential.account_id), "reader@example.test", "imported")
        )
        assert isinstance(document.place, Placed)
        assert document.place.kind == "private"
        assert document.place.room is None and document.place.thread is None
        assert document.place.own is None
        assert document.place.private_coverage == "checked"
        assert document.place.policy_rev == revision
        expected = [("member", "member", {"member": True})]
        if state == "valid":
            expected.append(("default", "member", {"default": True}))
        assert [
            (space.name, space.standing, space.settings) for space in document.place.spaces
        ] == expected


async def _evidence(
    room: CertifiedRoom, state: str, *, private: bool = False, noted: bool = False
) -> CallerProof | CallerRefused:
    """`private` makes the routine a private job before its run; `noted` is the run's session
    having taken a private job's list."""
    now = datetime.now(UTC)
    account_id = room.caller.person
    assert account_id is not None
    execution_id = uuid4()
    grant = str(uuid4())
    now_expiry = now + timedelta(hours=1)
    credential = SessionCredential(
        room.tenant_id, account_id, uuid4(), grant, None, uuid4(), now_expiry, ASKER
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
            agent_id="agent-a",
            agent_name="example-agent",
            cron_expr="0 * * * *",
            timezone_="UTC",
            trigger_message="Summarize",
            destination_kind="dm",
        )
        routine_id = routine.id
        if private:
            await set_routine_private(writer, routine_id)
            made = await get_routine(writer, routine_id, tenant_id=room.tenant_id)
            assert made is not None
            routine = made
        execution_routine_id = routine_id
        if state == "other routine":
            execution_routine_id = (await make_routine(writer, tenant=tenant)).id
        credential = replace(
            credential,
            routine_execution=(execution_routine_id, execution_id),
            routine_started_private=private,
        )
        revision = await revision_now(writer, routine)
        writer.add(
            ExecutionGrant(
                tenant_id=room.tenant_id,
                id=execution_id,
                routine_id=execution_routine_id,
                expires_at=now if state == "expired execution" else now_expiry,
                routine_revision=None if state == "unknown revision" else revision,
                tools_digest=tools_digest(core_settings()) if noted else None,
            )
        )
        if state == "paused":
            assert await update_routine(writer, routine_id, tenant_id=room.tenant_id, enabled=False)
        if state == "edited":
            assert await update_routine(
                writer,
                routine_id,
                tenant_id=room.tenant_id,
                trigger_message="Edited",
                edited_by=ASKER,
            )
        dm = f"dm:{uuid4()}"
        origin = await create_origin(
            writer,
            tenant_id=room.tenant_id,
            account_id=account_id,
            platform="discord",
            parent_channel_id=dm,
            thread_id=dm,
            responder_ma_agent_id=routine.agent_id,
            responder_name=routine.agent_name,
            configuration_target_ma_agent_id=None,
            configuration_target_name=None,
            role=Role.USER,
            expires_at=now if state == "expired turn" else now_expiry,
            now=now,
            sender_foreign=False,
            shared_channel=False,
            attended=state == "attended",
            own_dm_reach=True,
        )
        await bind_origin_session(
            writer, origin_id=origin.id, chat_session_id=grant, human_invocation=state == "attended"
        )
    async with room.sessions() as reader:
        current = await get_routine(reader, routine_id, tenant_id=room.tenant_id)
        assert current is not None
        bound = await get_session_origin(
            reader,
            tenant_id=room.tenant_id,
            account_id=account_id,
            platform="discord",
            chat_session_id=grant,
            now=now,
        )
        evidence = await gather_routine_evidence(
            reader,
            settings=core_settings(),
            credential=credential,
            routine_execution=(routine_id, execution_id),
            routine=current,
            platform="discord",
            origin=bound,
            thread_parent=None,
            execution=await read_routine_execution(
                reader, room.tenant_id, routine_id, execution_id
            ),
            now=now,
        )
    assert evidence is not None
    assert (
        evidence.routine.id == routine_id and evidence.owner == evidence.run_account == account_id
    )
    assert evidence.execution_active is (state not in ("other routine", "expired execution"))
    assert evidence.unedited is (
        None if state == "unknown revision" else state in ("valid", "attended", "expired turn")
    )
    assert (evidence.origin is None) is (state == "expired turn")
    return classify_caller(evidence, tool_name="summary", now=now)


@pytest.mark.parametrize(
    "state",
    [
        "paused",
        "edited",
        "other routine",
        "expired execution",
        "expired turn",
        "attended",
    ],
)
async def test_invalid_routine_evidence(certified_room: CertifiedRoom, state: str) -> None:
    assert await _evidence(certified_room, state) == CallerRefused(
        "unverified_routine_destination", REFUSE_UNVERIFIED_ROUTINE_DESTINATION
    )


async def test_unknown_routine_revision_is_temporary(certified_room: CertifiedRoom) -> None:
    assert await _evidence(certified_room, "unknown revision") == CallerRefused(
        "routine_revision_unavailable", REFUSE_DISCORD_ACCESS_UNAVAILABLE
    )


def _guild(room: CertifiedRoom, ready_by: float, state: str) -> LiveGuild:
    raw = room.raw
    if state == "absent":
        raw = replace(raw, members=tuple(m for m in raw.members if m.id != ASKER))
    if state == "bot":
        raw = replace(
            raw, members=tuple(replace(m, is_bot=True) if m.id == ASKER else m for m in raw.members)
        )
    snapshot = GuildSnapshot(
        raw.guild_id,
        raw.owner_id,
        raw.roles,
        tuple(
            AudienceChannel(
                channel.id,
                channel.type,
                channel.name,
                channel.parent_id,
                tuple(
                    DiscordOverwrite(o.target_id, o.target_type, o.allow, o.deny)
                    for o in channel.overwrites
                ),
            )
            for channel in raw.channels
        ),
        tuple(
            AudienceMember(m.id, frozenset(m.role_ids), m.is_bot, m.id == raw.owner_id)
            for m in raw.members
        ),
        1,
    )
    return LiveGuild(snapshot, raw, SCAN_FACTS, BOT, ready_by)


@pytest.mark.parametrize(
    "state",
    [
        "valid",
        "mixed",
        "guest",
        "absent",
        "bot",
        "unavailable",
        "expired",
        "contradictory",
        "missing Space",
        "wrong Space id",
    ],
)
async def test_private_document_and_refusals(certified_room: CertifiedRoom, state: str) -> None:
    room = certified_room
    policy = {
        "guest": {
            "member_roles": ["74"],
            "guest_roles": [TEAM],
            "mcp_servers": {"tools": {"guest": True}},
        },
        "unattached": {"member_roles": [TEAM], "mcp_servers": {"other": {}}},
    }
    if state != "guest":
        policy["member"] = {"member_roles": [TEAM], "mcp_servers": {"tools": {"member": True}}}
        if state != "mixed":
            policy["default"] = {"member_roles": [TEAM], "mcp_servers": ["tools"]}
    revision = await _set_spaces(room, policy, channel_rules={SMALL: {"readers": "inside"}})
    proof = await _evidence(room, "valid")
    assert isinstance(proof, CallerProof)
    assert proof.own is True and proof.call_place.reach is False
    ready_by = asyncio.get_running_loop().time() + 60
    discord = AsyncMock(spec=DiscordAdmission)
    discord.read.return_value = (
        "unavailable"
        if state == "unavailable"
        else _guild(room, ready_by - 61 if state == "expired" else ready_by, state)
    )
    if state == "contradictory":
        await _tie_address(room, platform_user_id=OTHER)
    if state == "missing Space":
        await room.write("DELETE FROM spaces WHERE tenant_id=:tenant AND label='member'")
    if state == "wrong Space id":
        await room.write(
            "UPDATE spaces SET id=:id WHERE tenant_id=:tenant AND label='member'", id=uuid4()
        )

    with capture_logs() as logs:
        result = await private_read_scope(
            room.sessions,
            discord=discord,
            proof=proof,
            guild_id=GUILD,
            server="tools",
            ready_by=ready_by,
        )

    discord.read.assert_awaited_once_with(
        tenant_id=room.tenant_id, guild_id=GUILD, ready_by=ready_by
    )
    if state in ("unavailable", "expired", "missing Space", "wrong Space id"):
        assert result == CallerRefused(
            "discord_access_unavailable", REFUSE_DISCORD_ACCESS_UNAVAILABLE
        )
    elif state in ("guest", "absent", "bot"):
        assert result == CallerRefused("no_eligible_space", REFUSE_NO_ELIGIBLE_SPACE)
    else:
        assert isinstance(result, PrivateReadScope)
        document = read_document(document_text(private_read_document(result)))
        assert document.server == "tools"
        assert document.caller == UnattendedCaller("routine", Person(str(proof.person)))
        assert document.operation == Read()
        assert (document.place.kind, document.place.room, document.place.thread) == (
            "private",
            None,
            None,
        )
        assert document.place.private_coverage == "checked"
        assert document.place.policy_rev == revision
        expected_spaces = [("member", "member", {"member": True})]
        if state != "mixed":
            expected_spaces.append(("default", "member", {}))
        assert [(s.name, s.standing, s.settings) for s in document.place.spaces] == expected_spaces
        if state == "contradictory":
            assert {
                "event": "door.address_contradictory",
                "log_level": "warning",
                "workspace_id": GUILD,
                "account_id": str(proof.person),
            } in logs
        assert f"discord:{GUILD}:{GENERAL}" in document.place.history.rooms
        assert f"discord:{GUILD}:{SMALL}" not in document.place.history.rooms
        assert f"discord:{GUILD}:{THREAD}" in document.place.history.open_threads


@pytest.mark.parametrize(
    ("private", "noted", "whole"),
    [(True, True, True), (True, False, False), (False, True, False), (False, False, False)],
    ids=["private job", "private job, list not noted", "shared job, list noted", "shared job"],
)
async def test_only_a_proven_private_job_reads_the_copy_of_a_room_limited_by_hand(
    certified_room: CertifiedRoom, private: bool, noted: bool, whole: bool
) -> None:
    room = certified_room
    policy = {"member": {"member_roles": [TEAM], "mcp_servers": ["tools"]}}
    await _set_spaces(room, policy, channel_rules={GENERAL: {"readers": "inside"}})
    proof = await _evidence(room, "valid", private=private, noted=noted)
    assert isinstance(proof, CallerProof)
    assert (proof.caller_kind, proof.attended, proof.call_place.private_run) == (
        "routine",
        False,
        whole,
    )
    ready_by = asyncio.get_running_loop().time() + 60
    discord = AsyncMock(spec=DiscordAdmission)
    discord.read.return_value = _guild(room, ready_by, "valid")
    scope = await private_read_scope(
        room.sessions, discord=discord, proof=proof, guild_id=GUILD, server="tools",
        ready_by=ready_by,
    )  # fmt: skip
    assert isinstance(scope, PrivateReadScope)
    assert (f"discord:{GUILD}:{GENERAL}" in scope.history.rooms) is whole


async def start_fire(setup, *, digest, private=True, now=None, minutes=5):
    """A routine of the chat's person, reporting there, whose run is this session's turn."""
    from daimon.testing.builders import new_routine, new_routine_execution

    async with setup.sessions.begin() as db:
        made = await new_routine(
            db, setup.room.tenant_id, created_by_user_id=ASKER,
            agent_id=setup.origin.responder_ma_agent_id, agent_name="reader", destination_kind="dm",
        )  # fmt: skip
        if private:
            await set_routine_private(db, made.id)
        routine = await get_routine(db, made.id, tenant_id=made.tenant_id)
        assert routine is not None
        execution = await new_routine_execution(
            db, tenant_id=routine.tenant_id, routine_id=routine.id,
            expires_at=(now or datetime.now(UTC)) + timedelta(minutes=minutes),
            revision=await revision_now(db, routine), tools_digest=digest,
        )  # fmt: skip
    await setup.change_origin(
        human_invocation=False, attended=False, parent_channel_id=setup.origin.thread_id,
        platform_channel_id=None, platform_message_id=None,
    )  # fmt: skip
    claim = (routine.id, execution)
    return routine, replace(
        setup.issued.credential,
        routine_execution=claim,
        routine_started_private=private,
        connection=True,
    )


@dataclass(frozen=True)
class _OtherIdentified:
    origin: TurnOriginRow


@dataclass(frozen=True)
class _OtherPrepared:
    agent_id: str


@dataclass(frozen=True)
class _OtherAgent:
    name: str
    metadata: dict[str, str]


@dataclass(frozen=True)
class _OtherRecords:
    agent: _OtherAgent


class _OtherExecutionPort(PrivateExecutionPort):
    """A second implementation with only the origin and shared lease in its handles."""

    def __init__(self, lease, *, refuse_records: bool = False):
        self.lease = lease
        self.refuse_records = refuse_records
        self.origin = None
        self.calls = []

    async def identify(self, db, *, credential):
        from daimon.core.stores.turn_origins import read_execution_origin

        self.calls.append("identify")
        origin = await read_execution_origin(
            db,
            tenant_id=credential.tenant_id,
            account_id=credential.account_id,
            grant=credential.grant,
            lock="none",
        )
        assert not isinstance(origin, str)
        self.origin = origin
        return _OtherIdentified(origin)

    async def prepare(self, db, *, identified, settings, credential, registration, edits):
        self.calls.append("prepare")
        return _OtherPrepared(identified.origin.responder_ma_agent_id)

    async def records(
        self,
        client,
        *,
        saved,
        settings,
        credential,
        registration,
        declaration,
        tool_name,
        draft,
        edits,
        private,
        own_run,
        execution,
    ):
        from daimon.core.door_decision import ReadRefused

        self.calls.append("records")
        assert isinstance(saved, _OtherAgent)
        if self.refuse_records:
            raise ReadRefused("changed")
        return _OtherRecords(saved)

    async def lock(self, db, *, execution):
        self.calls.append("lock")
        return self.lease

    async def token_deadline(self, db, *, settings, execution):
        self.calls.append("token_deadline")
        return asyncio.get_running_loop().time() + 30

    async def stamp(self, db, *, execution, locked_lease):
        self.calls.append("stamp")
        assert self.origin is not None
        return self.origin

    def memory_permitted(self, *, execution, records, current):
        self.calls.append("memory_permitted")
        return True


@pytest.mark.parametrize("refuse_records", [False, True], ids=["allowed", "refused"])
@pytest.mark.parametrize("read_setup", ["private"], indirect=True)
async def test_another_execution_port_can_answer_without_managed_agent_records(
    read_setup, monkeypatch, refuse_records: bool
) -> None:
    from daimon.core import door_routine
    from daimon.core.door_decision import ReadRefused

    setup = read_setup
    monkeypatch.setattr(door_routine, "database_clock", setup.clock.read)
    port = _OtherExecutionPort(setup.lease, refuse_records=refuse_records)
    ready_by = asyncio.get_running_loop().time() + 30
    request = setup.request
    call = door_routine.decide_private_read(
        setup.sessions,
        settings=request["settings"],
        discord=request["discord"],
        client=request["client"],
        credential=setup.issued.credential,
        registration=request["registration"],
        tool_name="read",
        arguments={},
        arguments_json=b"{}",
        ready_by=ready_by,
        utc_now=lambda: datetime.now(UTC),
        saved=_OtherAgent("reader", {}),
        port=port,
    )
    if refuse_records:
        with pytest.raises(ReadRefused) as refused:
            await call
        assert (refused.value.reason, refused.value.message) == ("changed", None)
        assert port.calls == ["identify", "prepare", "records"]
    else:
        decision = await call
        assert decision.document.operation == Read()
        assert decision.tool == "read"
        assert port.calls == [
            "identify",
            "prepare",
            "records",
            "lock",
            "token_deadline",
            "stamp",
            "memory_permitted",
        ]


@pytest.mark.parametrize(
    ("case", "reason", "message"),
    [
        ("allowed", None, None),
        ("held", "access", REFUSE_UNVERIFIED_ROUTINE_DESTINATION),
        ("missing origin", "changed", REFUSE_UNVERIFIED_ROUTINE_DESTINATION),
        ("edited", "access", REFUSE_UNVERIFIED_ROUTINE_DESTINATION),
        ("record changed", "changed", None),
        ("personal tool", "access", REFUSE_UNSUPPORTED_RUN_PERSONAL_GOOGLE),
    ],
)
@pytest.mark.parametrize("read_setup", ["private"], indirect=True)
async def test_private_door_answers_keep_their_reason_and_message(
    read_setup, monkeypatch, case: str, reason: str | None, message: str | None
) -> None:
    from daimon.core import door_decision, door_routine

    setup = read_setup
    monkeypatch.setattr(door_routine, "database_clock", setup.clock.read)
    routine, credential = await start_fire(setup, digest=tools_digest(setup.request["settings"]))
    if case == "held":
        credential = replace(credential, hold=TurnHold("discord", GENERAL, client=False))
    elif case == "missing origin":
        credential = replace(credential, account_id=uuid4())
    elif case == "edited":
        async with setup.sessions.begin() as db:
            assert await update_routine(
                db,
                routine.id,
                tenant_id=routine.tenant_id,
                trigger_message="Other",
                edited_by=ASKER,
            )
    elif case == "record changed":
        setup.queue(saved={**setup.saved, "name": "other"}, agent_only=True)
    elif case == "allowed":
        setup.queue()
    tool_name = "google_mail_find" if case == "personal tool" else "read"
    if reason is None:
        decision = await setup.read(door_decision, token=credential, tool_name=tool_name)
        assert decision.document.operation == Read()
        assert decision.tool == tool_name
        assert decision.document_bytes == document_text(decision.document).encode("utf-8")
    else:
        with pytest.raises(door_decision.ReadRefused) as refused:
            await setup.read(door_decision, token=credential, tool_name=tool_name)
        assert (refused.value.reason, refused.value.message) == (reason, message)


@pytest.mark.parametrize("change", ["nothing", "email", "list", "switch"])
@pytest.mark.parametrize("read_setup", ["private"], indirect=True)
async def test_a_private_jobs_answer_is_checked_again_before_it_is_released(
    read_setup, monkeypatch, change: str
):
    from daimon.core import door_decision, door_routine

    setup = read_setup
    monkeypatch.setattr(door_routine, "database_clock", setup.clock.read)
    digest = tools_digest(setup.request["settings"])
    routine, credential = await start_fire(setup, digest=digest)
    setup.queue(agent_only=False)
    decision = await setup.read(door_decision, token=replace(credential, connection=False))
    assert decision.confirm_release is not None, "a shared job's answer is not checked again"
    by = asyncio.get_running_loop().time() + 30
    if change == "nothing":
        assert await decision.confirm_release(by) <= by
        return
    if change == "email":
        await _tie_address(setup.room)
    elif change == "list":
        async with setup.sessions.begin() as db:
            # No fire's proof is rewritten: this stands for a server that knows another list.
            await db.execute(
                update(ExecutionGrant)
                .where(ExecutionGrant.id == credential.routine_execution[1])
                .values(tools_digest="other")
            )
    else:
        async with setup.sessions.begin() as db:
            assert await update_routine(
                db,
                routine.id,
                tenant_id=routine.tenant_id,
                private=False,
                private_asking=PrivateRequester("owner", routine.created_by_user_id or "", True),
            )
    with pytest.raises(door_decision.ReadRefused) as refused:
        await decision.confirm_release(by)
    assert refused.value.reason == ("access" if change == "switch" else "changed")


def _with_own_google(settings):
    """The attached server, declaring every personal tool as the one it is."""
    from .test_door_decision import changed_declaration

    kinds = dict.fromkeys(PERSONAL_GOOGLE_TOOLS, "write")
    kinds |= dict.fromkeys(
        (*PERSONAL_GOOGLE_READS, "google_file_facts", "new_file_read", "google_workspace_read"),
        "read",
    )
    kinds |= dict.fromkeys((n for n in kinds if n.endswith("_edit")), "file_edit")
    files = {"google_doc_outline", "google_sheet_read", "google_slides_outline", "new_file_read"}
    files |= {name for name, kind in kinds.items() if kind == "file_edit"}
    writes = [name for name, kind in kinds.items() if kind == "write"]
    door = {
        "tools": [["read", "read"], *([name, kind] for name, kind in sorted(kinds.items()))],
        "from_apps": dict.fromkeys(files, "file")
        | dict.fromkeys(writes, "chat_only")
        | {"google_file_facts": "facts"},
        "personal_claims": True,
    }
    return changed_declaration(settings, door=door)


async def _ask(setup, monkeypatch, tool, credential, features=None):
    from daimon.core import door_decision, door_routine

    monkeypatch.setattr(door_routine, "database_clock", setup.clock.read)
    settings = _with_own_google(setup.request["settings"])
    if features is not None:
        settings = settings.model_copy(update={"features": features})
    (registration,) = eligible_door_registrations(settings)
    return await setup.read(
        door_decision, settings=settings, registration=registration, tool_name=tool,
        token=credential,
    )  # fmt: skip


@pytest.mark.parametrize(
    ("tool", "case", "expected"),
    [(tool, "proven", Read) for tool in sorted(PERSONAL_GOOGLE_READS)]
    + [
        ("google_workspace_read", "proven", OwnerRead),
        ("google_workspace_read", "shared", Read),
        ("google_workspace_read", "missing proof", Read),
        ("google_workspace_read", "stale proof", Read),
        ("google_workspace_read", "watch", None),
        ("google_workspace_read", "other person", None),
        ("google_workspace_read", "missing origin", None),
        ("google_workspace_read", "live", Read),
    ],
)
@pytest.mark.parametrize("read_setup", ["private"], indirect=True)
async def test_private_run_read_signing(read_setup, monkeypatch, tool, case, expected):
    from daimon.core.door_decision import ReadRefused

    setup = read_setup
    await _tie_address(setup.room)
    digest = tools_digest(_with_own_google(setup.request["settings"]))
    credential = replace(setup.issued.credential, connection=True)
    if case != "live":
        routine, credential = await start_fire(
            setup,
            digest="stale"
            if case == "stale proof"
            else None
            if case == "missing proof"
            else digest,
            private=case != "shared",
        )
    if case == "watch":
        credential = replace(credential, routine_execution=None)
    elif case == "other person":
        async with setup.sessions.begin() as db:
            # A DM routine's destination must match its owner.
            tenant = await get_tenant(db, routine.tenant_id)
            assert tenant is not None
            other_account = await make_account(db, tenant=tenant)
            await make_platform_principal(
                db, platform="discord", external_id=OTHER, tenant=tenant, account=other_account
            )
            await db.execute(
                update(Routine)
                .where(Routine.id == routine.id)
                .values(created_by_user_id=OTHER, destination_id=OTHER)
            )
            changed = await get_routine(db, routine.id, tenant_id=routine.tenant_id)
            assert changed is not None
            claim = credential.routine_execution
            assert claim is not None
            await db.execute(
                update(ExecutionGrant)
                .where(ExecutionGrant.id == claim[1])
                .values(routine_revision=await revision_now(db, changed))
            )
            assert await proven_private_run(
                db, _with_own_google(setup.request["settings"]), credential
            )
    elif case == "missing origin":
        credential = replace(credential, account_id=uuid4())
    if expected is None:
        with pytest.raises(ReadRefused) as refused:
            await _ask(setup, monkeypatch, tool, credential)
        if case == "other person":
            assert (refused.value.reason, refused.value.message) == (
                "access",
                REFUSE_UNVERIFIED_ROUTINE_DESTINATION,
            )
        elif case == "missing origin":
            assert refused.value.reason == "changed"
        return
    setup.queue()
    decision = await _ask(setup, monkeypatch, tool, credential)
    assert isinstance(decision.document.operation, expected)
    if case != "proven":
        return
    account = str(credential.account_id)
    document = decision.document
    assert document.caller == UnattendedCaller(
        "routine", Person(account, "reader@example.test", "imported")
    )
    assert (document.place.kind, document.place.room, document.place.thread) == (
        "private",
        None,
        None,
    )
    assert decision.asked is None, "nobody goes on from a run"

    assert decision.confirm_release is not None
    by = asyncio.get_running_loop().time() + 30
    assert await decision.confirm_release(by) <= by
    async with setup.sessions.begin() as db:
        await unlink(db, account_id=credential.account_id, kind="email")
    with pytest.raises(ReadRefused) as refused:
        await decision.confirm_release(by)
    assert refused.value.message == (
        REFUSE_UNVERIFIED_ROUTINE_DESTINATION
        if tool == "google_workspace_read"
        else REFUSE_UNVERIFIED_COMPANY_EMAIL
    )


@pytest.mark.parametrize(
    ("case", "tool", "message"),
    [
        ("shared", "google_mail_find", SHARED_JOB_HINT),
        ("shared", "google_doc_outline", SHARED_JOB_HINT),
        ("shared, list noted", "google_mail_find", SHARED_JOB_HINT),
        # No private job reads it either where its agent runs on Gemini.
        ("shared, on gemini", "google_mail_find", REFUSE_UNSUPPORTED_RUN_PERSONAL_GOOGLE),
        ("shared, on gemini, off", "google_mail_find", SHARED_JOB_HINT),
        ("shared", "new_file_read", REFUSE_UNSUPPORTED_RUN_PERSONAL_GOOGLE),
        ("shared, expired", "google_mail_find", REFUSE_UNSUPPORTED_RUN_PERSONAL_GOOGLE),
        ("shared, host clock ahead", "google_mail_find", SHARED_JOB_HINT),
        ("shared, held", "google_mail_find", REFUSE_UNSUPPORTED_RUN_PERSONAL_GOOGLE),
        ("list not noted", "google_mail_find", REFUSE_UNSUPPORTED_RUN_PERSONAL_GOOGLE),
        ("list not noted", "google_doc_outline", REFUSE_UNSUPPORTED_RUN_PERSONAL_GOOGLE),
        ("started shared", "google_mail_find", REFUSE_UNSUPPORTED_RUN_PERSONAL_GOOGLE),
        ("older credential", "google_mail_find", REFUSE_UNSUPPORTED_RUN_PERSONAL_GOOGLE),
        ("edited", "google_mail_find", REFUSE_UNSUPPORTED_RUN_PERSONAL_GOOGLE),
        ("expired", "google_mail_find", REFUSE_UNSUPPORTED_RUN_PERSONAL_GOOGLE),
        ("held", "google_mail_find", REFUSE_UNSUPPORTED_RUN_PERSONAL_GOOGLE),
        ("no private session", "google_mail_find", REFUSE_UNSUPPORTED_RUN_PERSONAL_GOOGLE),
        ("a watch or a timer", "google_mail_find", REFUSE_UNSUPPORTED_RUN_PERSONAL_GOOGLE),
        ("proven", "google_mail_draft", REFUSE_UNSUPPORTED_RUN_PERSONAL_GOOGLE),
        ("proven", "google_calendar_create", REFUSE_UNSUPPORTED_RUN_PERSONAL_GOOGLE),
        ("proven", "google_doc_edit", REFUSE_UNSUPPORTED_RUN_PERSONAL_GOOGLE),
        ("proven", "new_file_read", REFUSE_UNSUPPORTED_RUN_PERSONAL_GOOGLE),
        ("proven", "google_file_facts", None),
        ("no company email", "google_mail_find", REFUSE_UNVERIFIED_COMPANY_EMAIL),
        ("own email", "google_doc_outline", REFUSE_UNVERIFIED_COMPANY_EMAIL),
    ],
)
@pytest.mark.parametrize("read_setup", ["private"], indirect=True)
async def test_every_other_run_is_refused_personal_tools(
    read_setup, monkeypatch, case: str, tool: str, message: str | None
):
    from daimon.core.door_decision import ReadRefused

    setup, emails = read_setup, ("no company email", "own email")
    if case != "no company email":
        await _tie_address(setup.room, how="self" if case == "own email" else "imported")
    digest = tools_digest(_with_own_google(setup.request["settings"]))
    expired_at = None
    if case.endswith("expired"):
        async with setup.sessions() as db:
            expired_at = await setup.clock.read(db)
    routine, credential = await start_fire(
        setup,
        digest=None if case in ("shared", "list not noted") else digest,
        private=not case.startswith("shared"),
        now=expired_at,
        minutes=-1 if case.endswith("expired") or case == "shared, host clock ahead" else 5,
    )
    if case == "edited":
        async with setup.sessions.begin() as db:
            await update_routine(
                db, routine.id, tenant_id=routine.tenant_id, trigger_message="Other",
                edited_by=ASKER,
            )  # fmt: skip
    elif case.endswith("held"):
        credential = replace(credential, hold=TurnHold("discord", GENERAL, client=False))
    elif case == "no private session":
        credential = replace(credential, session_kind=None)
    elif case == "a watch or a timer":
        credential = replace(credential, routine_execution=None)
    elif case == "started shared":
        credential = replace(credential, routine_started_private=False)
    elif case == "older credential":
        credential = replace(credential, routine_started_private=None)
    features = None
    if "on gemini" in case:
        credential = replace(credential, provider="gemini")
        private_jobs = "off" if case.endswith("off") else "on"
        features = {"provider_private_jobs": private_jobs}
    if case in emails:
        setup.queue()
    with pytest.raises(ReadRefused) as refused:
        await _ask(setup, monkeypatch, tool, credential, features)
    assert (refused.value.reason, refused.value.message) == ("access", message)


@pytest.mark.parametrize("read_setup", [True, "private"], ids=["room", "owner-dm"], indirect=True)
async def test_a_routine_read_refuses_a_relay_scoped_after_session_creation(
    read_setup, monkeypatch
):
    from daimon.core import door_decision, door_routine
    from daimon.core.config import SignedIdentityServer
    from daimon.core.mcp_identity import relay_url
    from daimon.testing.builders import new_routine_execution

    setup = read_setup
    monkeypatch.setattr(door_routine, "database_clock", setup.clock.read)
    private = setup.issued.credential.session_kind == "private"
    async with setup.sessions.begin() as db:
        routine = await create_routine(
            db,
            tenant_id=setup.room.tenant_id,
            created_by_user_id=ASKER,
            agent_id=setup.origin.responder_ma_agent_id,
            agent_name="reader",
            cron_expr="0 9 * * *",
            timezone_="UTC",
            trigger_message="Summarize",
            destination_kind="dm" if private else "channel",
            destination_id=None if private else GENERAL,
            channel_id=None if private else GENERAL,
        )
        execution = await new_routine_execution(
            db,
            tenant_id=routine.tenant_id,
            routine_id=routine.id,
            expires_at=_at(90),
            revision=await revision_now(db, routine),
        )
    if private:
        await setup.change_origin(
            human_invocation=False,
            attended=False,
            parent_channel_id=setup.origin.thread_id,
            platform_channel_id=None,
            platform_message_id=None,
        )
    credential = replace(setup.issued.credential, routine_execution=(routine.id, execution))

    settings = setup.request["settings"]
    pack = SignedIdentityServer(
        name="pack",
        url="https://pack.example/mcp",
        issuer="example",
        audience="pack",
        channel_scoped=False,
    )
    settings.mcp_identity.servers.append(pack)
    attached = {
        "type": "url",
        "name": pack.name,
        "url": relay_url(str(settings.mcp.public_url), pack.name),
    }
    setup.saved["mcp_servers"].append(attached)
    setup.effective["agent"]["mcp_servers"].append(attached)

    setup.queue(agent_only=not private)
    assert (await setup.read(door_decision, token=credential)).tool == "read"

    settings.mcp_identity.servers[-1] = pack.model_copy(update={"channel_scoped": True})
    setup.queue(agent_only=not private)
    with pytest.raises(door_decision.ReadRefused) as refused:
        await setup.read(door_decision, token=credential)
    assert refused.value.reason == "access"
    setup.script.assert_consumed()
