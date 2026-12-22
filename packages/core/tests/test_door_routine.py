"""Routine evidence and private read documents through the real stores."""

from __future__ import annotations

import asyncio
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest
from daimon.core._models import LeadIntakeExecution
from daimon.core.audience_facts import AudienceChannel, AudienceMember
from daimon.core.caller import SessionTurn
from daimon.core.caller_proof import (
    REFUSE_DISCORD_ACCESS_UNAVAILABLE,
    REFUSE_NO_ELIGIBLE_SPACE,
    REFUSE_UNVERIFIED_ROUTINE_DESTINATION,
    CallerProof,
    CallerRefused,
    classify_caller,
)
from daimon.core.channel_visibility import DiscordOverwrite
from daimon.core.discord_admission import DiscordAdmission, LiveGuild
from daimon.core.discord_rest import GuildSnapshot
from daimon.core.door_private import PrivateReadScope, private_read_document, private_read_scope
from daimon.core.door_routine import gather_routine_evidence
from daimon.core.mcp_auth import SessionCredential
from daimon.core.routine_approval import revision_now
from daimon.core.stores.accounts import get_account
from daimon.core.stores.domain import Role
from daimon.core.stores.routines import create_routine, update_routine
from daimon.core.stores.tenants import get_tenant
from daimon.core.stores.turn_origins import bind_origin_session, create_origin
from daimon.testing.factories import make_platform_principal, make_routine
from daimon_door import LiveCaller, Person, Read, UnattendedCaller, document_text, read_document
from structlog.testing import capture_logs

from .test_caller_proof_matrix import LIVE_DM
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
    _set_spaces,
    _tie_address,
)
from .test_signed_evidence import certified_room as certified_room
from .test_signed_evidence import sessions as sessions


async def _evidence(room: CertifiedRoom, state: str) -> CallerProof | CallerRefused:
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
        execution_routine_id = routine_id
        if state == "other routine":
            execution_routine_id = (await make_routine(writer, tenant=tenant)).id
        revision = await revision_now(writer, routine)
        writer.add(
            LeadIntakeExecution(
                tenant_id=room.tenant_id,
                id=execution_id,
                routine_id=execution_routine_id,
                expires_at=now if state == "expired execution" else now_expiry,
                routine_revision=None if state == "unknown revision" else revision,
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
        evidence = await gather_routine_evidence(
            reader, credential=credential, routine_execution=(routine_id, execution_id), now=now
        )
    assert evidence is not None
    assert (
        evidence.routine.id == routine_id and evidence.owner == evidence.run_account == account_id
    )
    assert evidence.execution_active is (state not in ("other routine", "expired execution"))
    assert evidence.unedited is (state in ("valid", "attended", "expired turn"))
    assert (evidence.origin is None) is (state == "expired turn")
    return classify_caller(evidence, tool_name="summary", now=now)


@pytest.mark.parametrize(
    "state",
    [
        "paused",
        "unknown revision",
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

        if state == "valid":
            live_origin = LIVE_DM.turn.origin
            assert live_origin is not None
            live_evidence = replace(
                LIVE_DM,
                turn=SessionTurn(
                    live_origin.model_copy(
                        update={"tenant_id": room.tenant_id, "account_id": proof.person}
                    ),
                    granted=True,
                ),
                person=proof.person,
                asker_user_id=ASKER,
            )
            live_proof = classify_caller(
                live_evidence, tool_name="summary", now=live_origin.created_at
            )
            assert isinstance(live_proof, CallerProof)
            assert live_proof.call_place.reach is True
            live_scope = await private_read_scope(
                room.sessions,
                discord=discord,
                proof=live_proof,
                guild_id=GUILD,
                server="tools",
                ready_by=ready_by,
            )
            assert isinstance(live_scope, PrivateReadScope)
            live_document = read_document(document_text(private_read_document(live_scope)))
            assert live_document == replace(document, caller=LiveCaller(Person(str(proof.person))))
