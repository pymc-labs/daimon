"""Issue approvals against the executing turn in PostgreSQL."""

from __future__ import annotations

from copy import deepcopy
from dataclasses import replace
from uuid import uuid4

import pytest
from daimon.core._models import WriteProof
from daimon.core.caller_proof import REFUSE_WRITE_NEEDS_PERSON
from daimon.core.channel_visibility import DISCORD_READ_HISTORY, DISCORD_VIEW_CHANNEL
from daimon.core.config import McpIdentitySettings
from daimon.core.door_arguments import prepare_arguments
from daimon.core.door_registration import eligible_door_registrations
from daimon.core.door_write_face import Refusal, ThreadApproval
from daimon.core.mcp_auth import SessionCredential, mint_chat_mcp_token
from daimon.core.mux_backend import resource_scope
from daimon.core.session_snapshot import DeclaredReceiver, canonical_json
from daimon.core.stores import mux_state
from daimon.core.stores.domain import WriteProofRow
from daimon.core.stores.mcp_tokens import revoke_mcp_token
from daimon.core.stores.platform_names import KnownName, upsert_user_names
from daimon.core.tool_safety import ToolCall, ToolSafetyPolicy
from daimon_door import digest
from sqlalchemy import select
from structlog.testing import capture_logs

from .test_door_decision import SECRET, SESSION_PATH, ReadSetup
from .test_door_decision import read_setup as read_setup
from .test_signed_evidence import (
    ASKER,
    GENERAL,
    GUILD,
    OTHER,
    THREAD,
    _at,
    _set_tool,
    _stored_change,
)
from .test_signed_evidence import certified_room as certified_room
from .test_signed_evidence import sessions as sessions

pytestmark = pytest.mark.parametrize("read_setup", [True], indirect=True)


@pytest.fixture
async def issuer(read_setup: ReadSetup, request):
    setup = read_setup
    authority = setup.issued.facts.authority
    settings = setup.request["settings"]
    if getattr(request, "param", False):
        (declaration,) = settings.mcp_identity.doors
        amended = declaration.model_dump(mode="json")
        amended["door"]["tools"] = [
            [tool, "needs_a_person" if tool == "revise" else kind]
            for tool, kind in declaration.door.tools
        ]
        settings = settings.model_copy(
            update={"mcp_identity": McpIdentitySettings(servers=[amended])}
        )
    (registration,) = eligible_door_registrations(settings)
    address = registration.for_session(str(settings.mcp.public_url))
    snapshot = setup.snapshot.model_copy(
        update={
            "door_mount": None,
            "receiver_vault_id": "receiver",
            "has_declared_receiver": True,
            "declared_receivers": (
                DeclaredReceiver(
                    name=address.name,
                    digest=address.digest,
                    local_url=address.local_url,
                    channel_scoped=False,
                ),
            ),
        }
    )
    await setup.change_mapping(effective_config=snapshot.model_dump(mode="json"))
    for server in setup.effective["agent"]["mcp_servers"]:
        server["url"] = address.local_url
    setup.effective["vault_ids"] = ["ordinary", "receiver"]

    grant = authority.relay.grant
    assert grant is not None
    async with setup.sessions.begin() as db:
        _, jti, expires_at = await mint_chat_mcp_token(
            db,
            account_id=authority.account_id,
            agent_id=authority.agent_id,
            secret=SECRET.encode(),
            now=_at(1),
            chat_session_id=grant,
            session_kind="room",
        )
        await upsert_user_names(
            db,
            tenant_id=setup.room.tenant_id,
            platform="discord",
            names={ASKER: KnownName("Garden", None)},
        )
    credential = SessionCredential(
        authority.tenant_id,
        authority.account_id,
        authority.agent_id,
        grant,
        None,
        jti,
        expires_at,
        ASKER,
        "room",
    )
    return {
        "settings": settings,
        "discord": setup.discord.reader,
        "client": setup.request["client"],
        "policy": ToolSafetyPolicy(confirmation_timeout_s=30),
        "owner": setup.lease,
        "credential": credential,
        "origin_id": setup.origin.id,
        "registration": registration,
        "call": ToolCall(
            tool_use_id="use-revise",
            server_name="tools",
            tool_name="revise",
            input={"name": "First"},
        ),
        "turn_deadline": _at(20),
    }


async def _rows(setup: ReadSetup) -> list[WriteProofRow]:
    async with setup.sessions() as db:
        rows = await db.scalars(
            select(WriteProof).where(WriteProof.tenant_id == setup.room.tenant_id)
        )
        return [WriteProofRow.model_validate(row) for row in rows]


async def test_issue_stores_the_exact_write_and_replays_without_a_card(read_setup, issuer):
    from daimon.core.door_issue import IssuedApproval, issue_approval

    async def between_provider_reads(request):
        assert not read_setup.checkouts
        issuer["call"].input["name"] = "Second"

    async def on_discord(request):
        assert not read_setup.checkouts

    read_setup.interleave = between_provider_reads
    read_setup.discord.before = on_discord
    await _set_tool(read_setup.room, "tools/revise", "ask")
    read_setup.queue()
    result = await issue_approval(read_setup.sessions, **issuer)
    assert isinstance(result, IssuedApproval)
    assert isinstance(result.approval, ThreadApproval)
    assert result.approval.thread_id == THREAD
    row = result.row
    assert await _rows(read_setup) == [row]
    assert row.arguments == '{"name":"First"}'
    assert row.expires_at == _at(20)
    assert row.evidence.execution.recovery_deadline == _at(90)
    assert row.evidence.execution.origin_id == str(read_setup.origin.id)
    assert row.evidence.execution.mapping_id == str(read_setup.mapping.id)
    assert row.evidence.execution.token_id == str(issuer["credential"].jti)
    assert row.evidence.source.model_dump() == {
        "guild_id": GUILD,
        "parent_channel_id": GENERAL,
        "thread_id": THREAD,
        "message_id": read_setup.origin.platform_message_id,
        "provider_session_id": read_setup.mapping.ma_session_id,
        "principal_id": str(read_setup.principal.id),
    }
    registration = issuer["registration"]
    assert row.evidence.attachment.model_dump() == {
        "relay_url": registration.for_session(str(issuer["settings"].mcp.public_url)).local_url,
        "upstream_url": registration.upstream_url,
        "registration_digest": registration.digest,
    }
    assert row.evidence.declaration.kind == "write"
    assert row.evidence.authority.destination_key == "indistinguishable"
    exact = prepare_arguments("tools", "revise", {"name": "First"})
    assert row.evidence.authority.authority_digest == digest(
        canonical_json(["signed-write", 1, exact.match_hash])
    )
    assert read_setup.discord.server.reads["members"] == 1
    read_setup.interleave = None
    issuer["call"].input["name"] = "First"
    read_setup.queue()
    replay = await issue_approval(read_setup.sessions, **(issuer | {"turn_deadline": _at(25)}))
    assert isinstance(replay, IssuedApproval)
    assert replay.row == row and replay.approval is None
    assert await _rows(read_setup) == [row]


@pytest.mark.parametrize("case", ["permission", "seals", "memory"])
async def test_issue_checks_the_current_room_policy(read_setup, issuer, case):
    from daimon.core.door_issue import issue_approval

    effective = deepcopy(read_setup.effective)
    if case == "permission":
        await _stored_change(read_setup.room, agent_rules={"reader": {"runs_in": []}})
    elif case == "seals":
        await _stored_change(read_setup.room, channel_rules={GENERAL: {"readers": "inside"}})
    else:
        effective["resources"][0]["access"] = "read_write"
    read_setup.queue(session=effective)
    result = await issue_approval(read_setup.sessions, **issuer)
    assert isinstance(result, Refusal)
    assert await _rows(read_setup) == []


@pytest.mark.parametrize(
    "case", ["private", "held", "routine", "observer", "helper", "wrong-origin", "expired"]
)
async def test_ineligible_turns_get_the_fixed_refusal(read_setup, issuer, case):
    from daimon.core.door_issue import issue_approval

    if case == "private":
        issuer["credential"] = replace(issuer["credential"], session_kind="private")
    elif case == "held":
        from daimon.core.turn_hold import TurnHold

        issuer["credential"] = replace(
            issuer["credential"],
            hold=TurnHold(platform="discord", channel_id=GENERAL, client=False),
        )
    elif case == "routine":
        await read_setup.change_origin(attended=False)
    elif case == "observer":
        await read_setup.change_origin(human_invocation=False)
    elif case == "helper":
        await read_setup.change_origin(helper_of=uuid4())
    elif case == "wrong-origin":
        issuer["origin_id"] = uuid4()
    else:
        await read_setup.change_origin(expires_at=_at(2))
    with capture_logs() as logs:
        result = await issue_approval(read_setup.sessions, **issuer)
    assert isinstance(result, Refusal) and result.title == REFUSE_WRITE_NEEDS_PERSON
    assert await _rows(read_setup) == []
    assert len(logs) == 1
    assert logs[0].keys() == {"event", "reason", "log_level"}


@pytest.mark.parametrize(
    ("case", "reason"),
    [("stop", "cancelled"), ("lease", "expired"), ("token", "expired"), ("mapping", "changed")],
)
async def test_issue_rechecks_authority_after_provider_read(read_setup, issuer, case, reason):
    from daimon.core.door_issue import issue_approval

    async def change(request):
        if request.url.path != SESSION_PATH:
            return
        if case == "stop":
            credential = issuer["credential"]
            scope = resource_scope(
                tenant_id=str(credential.tenant_id),
                account_id=str(credential.account_id),
                authorization_id="admitted-turn",
            )
            async with read_setup.sessions.begin() as writer:
                await mux_state.begin_operation(
                    writer,
                    scope,
                    key="turn-1:cancel:0",
                    request_digest="stopped",
                    operation_id="stop",
                    now=read_setup.clock.now(),
                    slot=read_setup.lease.slot,
                )
        elif case == "lease":
            await read_setup.clock.set(_at(63))
        elif case == "token":
            async with read_setup.sessions.begin() as writer:
                await revoke_mcp_token(
                    writer, jti=issuer["credential"].jti, now=read_setup.clock.now()
                )
        else:
            await read_setup.change_mapping(ma_session_id="replacement")

    read_setup.queue()
    read_setup.interleave = change
    with capture_logs() as logs:
        result = await issue_approval(read_setup.sessions, **(issuer | {"turn_deadline": _at(89)}))
    assert isinstance(result, Refusal)
    assert [entry["reason"] for entry in logs if entry["event"] == "door.approval_refused"] == [
        reason
    ]
    assert await _rows(read_setup) == []


async def test_guest_visibility_refuses_with_a_reason_and_no_values(read_setup, issuer):
    from daimon.core.door_issue import issue_approval

    read_setup.discord.member(OTHER)["roles"] = []
    read_setup.discord.channel(GENERAL)["permission_overwrites"].append(
        {
            "id": OTHER,
            "type": 1,
            "allow": str(DISCORD_VIEW_CHANNEL | DISCORD_READ_HISTORY),
            "deny": "0",
        }
    )
    read_setup.queue()
    with capture_logs() as logs:
        result = await issue_approval(read_setup.sessions, **issuer)
    assert isinstance(result, Refusal)
    assert await _rows(read_setup) == []
    refusal = [entry for entry in logs if entry["event"] == "door.approval_refused"]
    assert len(refusal) == 1
    assert refusal[0].keys() == {"event", "reason", "log_level"}


@pytest.mark.parametrize("denial", ["space", "operator"])
async def test_deny_wins_over_ask(read_setup, issuer, denial):
    from daimon.core.door_issue import issue_approval

    await _set_tool(read_setup.room, "tools/revise", "ask")
    if denial == "space":
        await _set_tool(read_setup.room, "tools/*", "deny")
    else:
        issuer["policy"] = ToolSafetyPolicy(denied=("tools/revise",))
    read_setup.queue()
    with capture_logs() as logs:
        result = await issue_approval(read_setup.sessions, **issuer)
    assert isinstance(result, Refusal)
    assert await _rows(read_setup) == []
    assert [entry["reason"] for entry in logs if entry["event"] == "door.approval_refused"] == [
        "policy_denied"
    ]


async def test_render_refusal_leaves_an_expiring_pending_row(read_setup, issuer):
    from daimon.core.door_issue import IssuedApproval, issue_approval

    call = issuer["call"].model_copy(update={"input": {"unlabelled": "secret example"}})
    read_setup.queue()
    result = await issue_approval(read_setup.sessions, **(issuer | {"call": call}))
    assert isinstance(result, Refusal)
    (row,) = await _rows(read_setup)
    assert row.status == "pending"
    assert row.expires_at == _at(20)
    assert row.card.message_ids == ()

    read_setup.queue()
    replay = await issue_approval(read_setup.sessions, **(issuer | {"call": call}))
    assert isinstance(replay, IssuedApproval)
    assert replay.row == row and replay.approval is None


async def test_renewed_credential_cannot_reuse_the_original_approval(read_setup, issuer):
    from daimon.core.door_issue import IssuedApproval, issue_approval

    read_setup.queue()
    first = await issue_approval(read_setup.sessions, **issuer)
    assert isinstance(first, IssuedApproval)
    original = issuer["credential"]
    async with read_setup.sessions.begin() as writer:
        _, jti, expiry = await mint_chat_mcp_token(
            writer,
            account_id=original.account_id,
            agent_id=original.agent_id,
            secret=SECRET.encode(),
            now=read_setup.clock.now(),
            chat_session_id=original.grant,
            session_kind="room",
        )
    read_setup.queue()
    issuer["credential"] = replace(original, jti=jti, expires_at=expiry)
    result = await issue_approval(read_setup.sessions, **issuer)
    assert isinstance(result, Refusal)
    assert await _rows(read_setup) == [first.row]


@pytest.mark.parametrize("issuer", [True], indirect=True)
@pytest.mark.parametrize(("origin_expiry", "expected"), [(90, 33), (28, 23)])
async def test_needs_a_person_issues_a_card_with_bounded_timeout(
    read_setup, issuer, origin_expiry, expected
):
    from daimon.core.door_issue import IssuedApproval, issue_approval

    await read_setup.change_origin(expires_at=_at(origin_expiry))
    issuer["turn_deadline"] = _at(89)
    # Even a policy that allows unattended use for ordinary tools still asks here.
    issuer["policy"] = ToolSafetyPolicy(confirmation_timeout_s=30, unattended_writes=("*",))
    read_setup.queue()
    result = await issue_approval(read_setup.sessions, **issuer)
    assert isinstance(result, IssuedApproval)
    assert isinstance(result.approval, ThreadApproval)
    assert result.row.evidence.declaration.kind == "needs_a_person"
    assert result.row.expires_at == _at(expected)
    assert result.row.evidence.execution.recovery_deadline == _at(origin_expiry)
