"""Issue approvals against the executing turn in PostgreSQL."""

from __future__ import annotations

import asyncio
from copy import deepcopy
from dataclasses import replace
from datetime import timedelta
from unittest.mock import Mock
from uuid import uuid4

import pytest
from daimon.core._models import AgentMcpCredential, WriteProof
from daimon.core.caller_proof import (
    REFUSE_DISCORD_ACCESS_UNAVAILABLE,
    REFUSE_WRITE_NEEDS_PERSON,
)
from daimon.core.channel_visibility import DISCORD_READ_HISTORY, DISCORD_VIEW_CHANNEL
from daimon.core.config import McpIdentitySettings
from daimon.core.door_approval import REFUSE_WRITE_RETRY
from daimon.core.door_arguments import prepare_arguments
from daimon.core.door_registration import eligible_door_registrations
from daimon.core.door_write_face import Refusal, ThreadApproval
from daimon.core.mcp_auth import SessionCredential, mint_chat_mcp_token
from daimon.core.mux_backend import resource_scope
from daimon.core.session_snapshot import DeclaredReceiver, canonical_json
from daimon.core.stores import mux_state
from daimon.core.stores.discord_admission_kv import mark_material_change
from daimon.core.stores.domain import WriteProofRow
from daimon.core.stores.mcp_tokens import revoke_mcp_token
from daimon.core.stores.platform_names import KnownName, upsert_user_names
from daimon.core.tool_safety import ToolCall, ToolSafetyPolicy
from daimon_door import digest
from sqlalchemy import select, update
from structlog.testing import capture_logs

from .test_door_decision import (
    DECLARATION_SKEW,
    SECRET,
    SESSION_PATH,
    ReadSetup,
    skewed_declaration,
)
from .test_door_decision import read_setup as read_setup
from .test_signed_evidence import (
    ASKER,
    GENERAL,
    GUILD,
    OTHER,
    TEAM,
    THREAD,
    _at,
    _set_spaces,
    _set_tool,
    _stored_change,
)
from .test_signed_evidence import certified_room as certified_room
from .test_signed_evidence import sessions as sessions

pytestmark = pytest.mark.parametrize("read_setup", [True], indirect=True)


@pytest.fixture
async def issuer(read_setup: ReadSetup, request):
    return await build_issuer(read_setup, needs_person=getattr(request, "param", False))


async def build_issuer(
    setup: ReadSetup, *, needs_person=False, receiver_url=None, certificate=None
):
    authority = setup.issued.facts.authority
    settings = setup.request["settings"]
    if needs_person or receiver_url is not None:
        (declaration,) = settings.mcp_identity.doors
        amended = declaration.model_dump(mode="json")
        if needs_person:
            amended["door"]["tools"] = [
                [tool, "needs_a_person" if tool == "revise" else kind]
                for tool, kind in declaration.door.tools
            ]
        if receiver_url is not None:
            amended.update(url=receiver_url, ca_certificate=certificate)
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
    setup.snapshot = snapshot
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
        "turn_ends_at": asyncio.get_running_loop().time() + 90,
        "requester": KnownName("Garden"),
    }


async def _rows(setup: ReadSetup) -> list[WriteProofRow]:
    async with setup.sessions() as db:
        rows = await db.scalars(
            select(WriteProof).where(WriteProof.tenant_id == setup.room.tenant_id)
        )
        return [WriteProofRow.model_validate(row) for row in rows]


def test_write_subject_refuses_a_file_edit(issuer):
    from daimon.core.door_execution import ExecutionRefused, ReadPin
    from daimon.core.door_issue import write_subject

    (server,) = issuer["settings"].mcp_identity.doors
    door = server.door.model_copy(update={"tools": (("revise", "file_edit"),)})
    server = server.model_copy(update={"door": door})
    with pytest.raises(ExecutionRefused, match="^invalid$"):
        write_subject(
            ReadPin(execution=Mock(), stamp=Mock()),
            Mock(),
            issuer["registration"],
            server,
            GUILD,
            "revise",
            prepare_arguments("tools", "revise", {"file": "1AbC"}),
        )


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
    assert row.expires_at == _at(33)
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
    replay = await issue_approval(
        read_setup.sessions, **(issuer | {"turn_ends_at": issuer["turn_ends_at"] + 10})
    )
    assert isinstance(replay, IssuedApproval)
    assert replay.row == row and replay.approval is None
    assert await _rows(read_setup) == [row]


_GUEST_ROLE = "710000000000000091"


async def _place_write_room(setup, *, pinned: bool) -> None:
    await _set_spaces(
        setup.room,
        {
            "north": {
                "member_roles": [TEAM],
                "guest_roles": [_GUEST_ROLE] if pinned else [],
                "rooms": [GENERAL] if pinned else [],
                "mcp_servers": ["tools"],
            }
        },
        team_room_ids=(GENERAL,) if pinned else (),
    )


async def _invite_write_guest(setup) -> None:
    setup.discord.server.roles[int(_GUEST_ROLE)] = 0
    setup.discord.member(OTHER)["roles"] = [_GUEST_ROLE]
    setup.discord.channel(GENERAL)["permission_overwrites"].append(
        {
            "id": OTHER,
            "type": 1,
            "allow": str(DISCORD_VIEW_CHANNEL | DISCORD_READ_HISTORY),
            "deny": "0",
        }
    )
    await mark_material_change(setup.sessions, setup.room.tenant_id)


@pytest.mark.parametrize("case", ["staff", "post", "later page", "press"])
async def test_card_pages_and_press_need_a_staff_room(read_setup, issuer, case):
    from daimon.core.door_execution import ExecutionRefused
    from daimon.core.door_issue import IssuedApproval, issue_approval
    from daimon.core.stores import write_proofs as proof

    await _place_write_room(read_setup, pinned=case != "staff")
    if case == "post":
        await _invite_write_guest(read_setup)
    read_setup.queue()
    result = await issue_approval(read_setup.sessions, **issuer)
    if case == "post":
        assert isinstance(result, Refusal)
        assert not await _rows(read_setup)
        return
    assert isinstance(result, IssuedApproval) and result.apply_live is not None
    row_id = result.row.id
    if case == "later page":
        read_setup.queue()
        fragment = await result.apply_live(
            lambda compare: proof.Post(row_id, 0, "333", False, compare=compare)
        )
        assert fragment.outcome is proof.Outcome.FRAGMENT_RECORDED
        await _invite_write_guest(read_setup)
        read_setup.queue()
        with pytest.raises(ExecutionRefused):
            await result.apply_live(lambda compare: proof.BeforePost(row_id, 1, compare=compare))
        (stored,) = await _rows(read_setup)
        assert not stored.card.posted and stored.card.message_ids == ("333",)
        return
    for event, expected in (
        (lambda compare: proof.Post(row_id, 0, "333", True, compare=compare), proof.Outcome.POSTED),
        (lambda compare: proof.EnableAck(row_id, compare=compare), proof.Outcome.ENABLED),
    ):
        read_setup.queue()
        assert (await result.apply_live(event)).outcome is expected

    def press(compare):
        return proof.Press(
            row_id, ASKER, GUILD, THREAD, "333", True, proof.Answer.APPROVE, compare=compare
        )

    if case == "press":
        await _invite_write_guest(read_setup)
        read_setup.queue()
        with pytest.raises(ExecutionRefused):
            await result.apply_live(press)
        assert (await _rows(read_setup))[0].status == "pending"
        return
    read_setup.queue()
    assert (await result.apply_live(press)).outcome is proof.Outcome.ANSWERED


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
    ("case", "reason"),
    [
        ("private", "changed"),
        ("missing-kind", "changed"),
        ("wrong-origin", "changed"),
        ("expired-turn", "expired"),
        ("expired-credential", "expired"),
    ],
)
async def test_ineligible_turns_get_the_fixed_refusal(read_setup, issuer, case, reason):
    from daimon.core.door_issue import issue_approval

    if case in ("private", "missing-kind"):
        issuer["credential"] = replace(
            issuer["credential"], session_kind="private" if case == "private" else None
        )
    elif case == "wrong-origin":
        issuer["origin_id"] = uuid4()
    elif case == "expired-turn":
        issuer["turn_ends_at"] = asyncio.get_running_loop().time() - 1
    else:
        issuer["credential"] = replace(issuer["credential"], expires_at=_at(2))
    with capture_logs() as logs:
        result = await issue_approval(read_setup.sessions, **issuer)
    assert isinstance(result, Refusal) and result.title == REFUSE_WRITE_NEEDS_PERSON
    assert await _rows(read_setup) == []
    assert len(logs) == 1
    assert logs == [{"event": "door.approval_refused", "log_level": "info", "reason": reason}]
    assert read_setup.discord.bot_reads == 0


@pytest.mark.parametrize(
    ("case", "reason"),
    [
        ("stop", "cancelled"),
        ("lease", "expired"),
        ("token", "expired"),
        ("installation", "changed"),
    ],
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
            snapshot = read_setup.snapshot.model_copy(update={"agent_version": 4})
            await read_setup.change_mapping(effective_config=snapshot.model_dump(mode="json"))

    read_setup.queue()
    read_setup.interleave = change
    with capture_logs() as logs:
        result = await issue_approval(read_setup.sessions, **issuer)
    assert isinstance(result, Refusal)
    assert [entry["reason"] for entry in logs if entry["event"] == "door.approval_refused"] == [
        reason
    ]
    assert await _rows(read_setup) == []


@pytest.mark.parametrize("failure", ["timeout", "discord"])
async def test_a_failed_access_check_asks_the_person_to_try_again(
    read_setup, issuer, failure, monkeypatch
):
    from daimon.core import door_issue, door_send
    from daimon.core.door_decision import ReadRefused

    async def fail(*args, **kwargs):
        raise TimeoutError if failure == "timeout" else ReadRefused("unavailable")

    monkeypatch.setattr(door_issue, "_issue", fail)
    monkeypatch.setattr(door_send, "identify_write", fail)

    refused = await door_issue.issue_approval(read_setup.sessions, **issuer)
    assert isinstance(refused, Refusal) and refused.title == REFUSE_WRITE_RETRY

    refused = await door_send.claim_write(
        read_setup.sessions,
        settings=issuer["settings"],
        discord=issuer["discord"],
        client=issuer["client"],
        credential=issuer["credential"],
        registration=issuer["registration"],
        tool="revise",
        arguments=prepare_arguments("tools", "revise", {"name": "First"}),
        deadline=asyncio.get_running_loop().time() + 10,
    )
    assert isinstance(refused, Refusal)
    assert refused.title == REFUSE_DISCORD_ACCESS_UNAVAILABLE


@pytest.mark.parametrize(
    ("status", "message"), [(503, REFUSE_WRITE_RETRY), (403, REFUSE_WRITE_NEEDS_PERSON)]
)
async def test_only_a_temporary_credential_failure_asks_to_try_again(
    read_setup, issuer, monkeypatch, status, message
):
    import httpx
    from anthropic import APIStatusError
    from daimon.core import mcp_vault
    from daimon.core.door_execution import identify_read
    from daimon.core.turn.approvals import RoomWriteHost, decide_room_write

    async def fail(*args, **kwargs):
        response = httpx.Response(status, request=httpx.Request("GET", "https://provider.example"))
        raise APIStatusError("failed", response=response, body=None)

    async def wait(*args):
        pytest.fail("No card may be posted")

    monkeypatch.setattr(mcp_vault, "mounted_room_credential", fail)
    credential = issuer["credential"]
    async with read_setup.sessions() as db:
        pin, _ = await identify_read(db, facts=credential)
    (declaration,) = issuer["settings"].mcp_identity.doors
    result = await decide_room_write(
        issuer["call"],
        host=RoomWriteHost(issuer["discord"], issuer["requester"], wait),
        settings=issuer["settings"],
        registration=issuer["registration"],
        declaration=declaration,
        sessions=read_setup.sessions,
        client=issuer["client"],
        scope=resource_scope(
            tenant_id=str(credential.tenant_id),
            account_id=str(credential.account_id),
            authorization_id="approval",
        ),
        pin=pin.execution,
        asker_user_id=ASKER,
        owner=issuer["owner"],
        snapshot=read_setup.snapshot,
        stopped=asyncio.Event(),
        turn_ends_at=issuer["turn_ends_at"],
        clock=read_setup.clock.now,
    )
    assert not result.allow and result.deny_message == message


@pytest.mark.parametrize("promoted", [False, True], ids=["changed-card", "read-becomes-write"])
async def test_room_write_pause_uses_the_changed_declaration(
    read_setup, issuer, monkeypatch, promoted
):
    from daimon.core import door_decision, mcp_vault
    from daimon.core.turn.approvals import RoomWriteHost, decide_room_write
    from daimon.core.turn.posture import ToolConfirmationResult

    from .test_door_decision import _dispatch, _refused, changed_declaration

    pin = (await _dispatch(read_setup, door_decision)).pin.execution
    settings = skewed_declaration(issuer["settings"], "card-words")
    tool = "read" if promoted else "revise"
    if promoted:
        (declaration,) = settings.mcp_identity.doors
        door = declaration.door.model_dump(mode="json")
        door["tools"][0] = ["read", "write"]
        door["cards"]["read"] = door["cards"]["revise"]
        settings = changed_declaration(settings, door=door)
    (registration,) = eligible_door_registrations(settings)
    assert registration.digest != read_setup.snapshot.declared_receivers[0].digest
    (declaration,) = settings.mcp_identity.doors
    if promoted:
        await _refused(
            read_setup, door_decision, "access", settings=settings, registration=registration
        )

    credential = issuer["credential"]
    mounted = []

    async def mounted_credential(client, **options):
        mounted.append(options["url"])
        read_setup.queue()
        return credential

    waited = []
    answer = ToolConfirmationResult(allow=False, deny_message="Answered the card.")

    async def wait(issued, live_declaration, stopped):
        assert isinstance(issued.approval, ThreadApproval)
        assert live_declaration == declaration
        waited.append(issued.row)
        return answer

    monkeypatch.setattr(mcp_vault, "mounted_room_credential", mounted_credential)
    await _set_tool(read_setup.room, f"tools/{tool}", "ask")
    result = await decide_room_write(
        issuer["call"].model_copy(update={"tool_name": tool}),
        host=RoomWriteHost(issuer["discord"], issuer["requester"], wait),
        settings=settings,
        registration=registration,
        declaration=declaration,
        sessions=read_setup.sessions,
        client=issuer["client"],
        scope=resource_scope(
            tenant_id=str(credential.tenant_id),
            account_id=str(credential.account_id),
            authorization_id="approval",
        ),
        pin=pin,
        asker_user_id=ASKER,
        owner=issuer["owner"],
        snapshot=read_setup.snapshot,
        stopped=asyncio.Event(),
        turn_ends_at=issuer["turn_ends_at"],
        clock=read_setup.clock.now,
    )
    assert result == answer
    assert mounted == [read_setup.snapshot.declared_receivers[0].local_url]
    (row,) = waited
    assert await _rows(read_setup) == [row]
    assert row.evidence.attachment.registration_digest == registration.digest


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


@pytest.mark.parametrize("case", ["missing-name", "unlabelled-argument"])
async def test_unshowable_card_leaves_no_pending_row(read_setup, issuer, case):
    from daimon.core.door_issue import issue_approval

    if case == "missing-name":
        issuer["requester"] = None
    else:
        issuer["call"] = issuer["call"].model_copy(update={"input": {"unlabelled": "example"}})
    with capture_logs() as logs:
        result = await issue_approval(read_setup.sessions, **issuer)
    assert isinstance(result, Refusal)
    assert await _rows(read_setup) == []
    assert [entry["reason"] for entry in logs if entry["event"] == "door.approval_refused"] == [
        "card_unshowable"
    ]


@pytest.mark.parametrize(
    ("requester", "cached", "expected"),
    [
        (KnownName("Fresh Name"), None, "Fresh Name"),
        (KnownName("Fresh Name"), KnownName("Old Name"), "Fresh Name"),
        (KnownName("\u200b", "Fresh Handle"), KnownName("Old Name"), "Fresh Handle"),
        (None, KnownName("Stored Name"), "Stored Name"),
    ],
)
async def test_issue_uses_current_requester_with_cache_fallback(
    read_setup, issuer, requester, cached, expected
):
    from daimon.core.door_issue import IssuedApproval, issue_approval

    if cached is not None:
        async with read_setup.sessions.begin() as writer:
            await upsert_user_names(
                writer,
                tenant_id=read_setup.room.tenant_id,
                platform="discord",
                names={ASKER: cached},
            )
    read_setup.queue()
    result = await issue_approval(read_setup.sessions, **(issuer | {"requester": requester}))
    assert isinstance(result, IssuedApproval)
    assert isinstance(result.approval, ThreadApproval)
    (line,) = [line for line in result.approval.card.lines if line.label == "Requester"]
    assert line.value.rows == (f"┃ {expected}",)


@pytest.mark.parametrize(("case", "reason"), [("connection", "changed"), ("read-only", "access")])
async def test_issue_requires_the_installed_write_without_connection_conflict(
    read_setup, issuer, case, reason
):
    from daimon.core.door_issue import issue_approval

    effective = deepcopy(read_setup.effective)
    if case == "connection":
        async with read_setup.sessions.begin() as writer:
            writer.add(
                AgentMcpCredential(
                    tenant_id=read_setup.room.tenant_id,
                    agent_id=issuer["credential"].agent_id,
                    mcp_server_url=issuer["registration"].upstream_url,
                    encrypted_token=b"example",
                )
            )
    else:
        configs = effective["agent"]["tools"][0]["configs"]
        configs[:] = [config for config in configs if config["name"] != "revise"]
    read_setup.queue(session=effective)
    with capture_logs() as logs:
        result = await issue_approval(read_setup.sessions, **issuer)
    assert isinstance(result, Refusal)
    assert await _rows(read_setup) == []
    assert [entry["reason"] for entry in logs if entry["event"] == "door.approval_refused"] == [
        reason
    ]


@pytest.mark.parametrize("bound", ["turn", "credential", "ends-during-read"])
async def test_issue_measures_turn_time_left_after_provider_read(
    read_setup, issuer, monkeypatch, bound
):
    from daimon.core.door_issue import IssuedApproval, issue_approval

    loop = asyncio.get_running_loop()
    now = loop.time()
    monkeypatch.setattr(loop, "time", lambda: now)
    issuer["turn_ends_at"] = now + 10
    if bound == "credential":
        issuer["credential"] = replace(issuer["credential"], expires_at=_at(8))

    async def advance(request):
        nonlocal now
        if request.url.path == SESSION_PATH:
            now += 11 if bound == "ends-during-read" else 4

    read_setup.interleave = advance
    read_setup.queue()
    with capture_logs() as logs:
        result = await issue_approval(read_setup.sessions, **issuer)
    if bound == "ends-during-read":
        assert isinstance(result, Refusal)
        assert [entry["reason"] for entry in logs if entry["event"] == "door.approval_refused"] == [
            "expired"
        ]
        assert await _rows(read_setup) == []
    else:
        assert isinstance(result, IssuedApproval)
        expected = issuer["credential"].expires_at if bound == "credential" else _at(9)
        assert result.row.expires_at == expected
        assert result.hold_until == expected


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
@pytest.mark.parametrize(("credential_expiry", "expected"), [(90, 33), (13, 13)])
async def test_needs_a_person_issues_a_card_with_bounded_timeout(
    read_setup, issuer, credential_expiry, expected
):
    from daimon.core.door_issue import IssuedApproval, issue_approval

    issuer["credential"] = replace(issuer["credential"], expires_at=_at(credential_expiry))
    read_setup.queue()
    result = await issue_approval(read_setup.sessions, **issuer)
    assert isinstance(result, IssuedApproval)
    assert isinstance(result.approval, ThreadApproval)
    assert result.row.evidence.declaration.kind == "needs_a_person"
    assert result.row.expires_at == _at(expected)
    assert result.row.evidence.execution.recovery_deadline == _at(90)


async def stop_write_turn(read_setup, credential):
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


async def approve_write(read_setup, row, *, deny=False):
    from daimon.core.stores import write_proofs

    async def compare(db, tenant, reference, records):
        # Seed the result of a press through the real store. The send must establish its own authority.
        live = write_proofs.Live(read_setup.origin.expires_at, read_setup.lease.expires_at)
        return write_proofs.LockedAuthority(live, {key: live for key in records})

    async def apply(event):
        async with read_setup.sessions.begin() as writer:
            return await write_proofs.apply(
                writer,
                tenant=row.tenant_id,
                run=row.run_id,
                event=event,
                clock=read_setup.clock.read,
            )

    assert (await apply(write_proofs.Post(row.id, 0, "333", True, compare=compare))).row.card.posted
    await apply(write_proofs.EnableAck(row.id, compare=compare))
    await apply(
        write_proofs.Press(
            row.id,
            ASKER,
            GUILD,
            THREAD,
            "333",
            True,
            write_proofs.Answer.DENY if deny else write_proofs.Answer.APPROVE,
            compare=compare,
        )
    )
    assert (await _rows(read_setup))[0].status == ("denied" if deny else "approved")


@pytest.mark.parametrize(
    "case",
    [
        "success",
        "lost",
        "stop",
        "renewed",
        "changed",
        "expired",
        "denied",
        "card_denied",
        "stored_rendering",
        "guest",
        "permission",
        "seals",
        "memory",
    ],
)
async def test_send_claims_the_approved_write_once(read_setup, issuer, case):
    from daimon.core.door_issue import IssuedApproval, issue_approval
    from daimon.core.door_send import ClaimedWrite, claim_write, settle_write
    from daimon.core.stores import write_proofs

    issuer["call"].input["name"] = 1
    if case in {"success", "guest"}:
        await _place_write_room(read_setup, pinned=case == "guest")
    read_setup.queue()
    result = await issue_approval(read_setup.sessions, **issuer)
    assert isinstance(result, IssuedApproval)
    row = result.row

    await approve_write(read_setup, row, deny=case == "card_denied")

    if case == "stored_rendering":
        async with read_setup.sessions.begin() as writer:
            await writer.execute(
                update(WriteProof).where(WriteProof.id == row.id).values(arguments='{ "name":1}')
            )

    credential = issuer["credential"]
    if case == "stop":
        await stop_write_turn(read_setup, credential)
    elif case == "renewed":
        async with read_setup.sessions.begin() as writer:
            _, jti, expiry = await mint_chat_mcp_token(
                writer,
                account_id=credential.account_id,
                agent_id=credential.agent_id,
                secret=SECRET.encode(),
                now=_at(4),
                chat_session_id=credential.grant,
                session_kind="room",
            )
        credential = replace(credential, jti=jti, expires_at=expiry)
    elif case == "expired":
        await read_setup.clock.set(_at(91))
    elif case == "denied":
        await _set_tool(read_setup.room, "tools/revise", "deny")
    elif case == "guest":
        await _invite_write_guest(read_setup)
    elif case == "permission":
        await _stored_change(read_setup.room, agent_rules={"reader": {"runs_in": []}})
    elif case == "seals":
        await _stored_change(read_setup.room, channel_rules={GENERAL: {"readers": "inside"}})
    elif case == "memory":
        read_setup.effective["resources"][0]["access"] = "read_write"

    async def claim():
        if case not in {"stop", "expired"}:
            read_setup.queue()
        return await claim_write(
            read_setup.sessions,
            settings=issuer["settings"],
            discord=issuer["discord"],
            client=issuer["client"],
            credential=credential,
            registration=issuer["registration"],
            tool="revise",
            arguments=prepare_arguments(
                "tools",
                "revise",
                {"name": 2 if case == "changed" else 1.0},
            ),
            deadline=asyncio.get_running_loop().time() + 60,
        )

    if case not in {"success", "lost"}:
        assert isinstance(await claim(), Refusal)
        (stored,) = await _rows(read_setup)
        if case == "stored_rendering":
            assert stored.status == "failed" and stored.receipt.reason == "not_sent"
        else:
            assert stored.claimed_at is None
        return
    first, second = await asyncio.gather(claim(), claim())
    assert sum(isinstance(item, ClaimedWrite) for item in (first, second)) == 1
    claimed = first if isinstance(first, ClaimedWrite) else second
    assert isinstance(claimed, ClaimedWrite)
    assert claimed.arguments.ordered == '{"name":1}'
    assert claimed.document.operation.op == claimed.arguments.op
    assert claimed.document.operation.id == str(row.id)
    resolution = (
        write_proofs.Success("Updated") if case == "success" else write_proofs.WriteResolution.LOST
    )
    await settle_write(read_setup.sessions, claimed.row, resolution)
    assert (await _rows(read_setup))[0].status == ("done" if case == "success" else "unconfirmed")
    assert isinstance(await claim(), Refusal)


@pytest.mark.parametrize("case", DECLARATION_SKEW)
async def test_write_claim_follows_the_live_declaration(read_setup, issuer, case):
    from daimon.core.door_issue import IssuedApproval, issue_approval
    from daimon.core.door_send import ClaimedWrite, claim_write

    settings = skewed_declaration(issuer["settings"], case)
    (registration,) = eligible_door_registrations(settings)
    assert registration.digest != read_setup.snapshot.declared_receivers[0].digest

    # For allowed changes, issue the card under the live declaration with the old
    # installation. For removal, the card was approved before the agent lost access.
    if case != "remove-agent":
        issuer.update(settings=settings, registration=registration)
    read_setup.queue()
    approval = await issue_approval(read_setup.sessions, **issuer)
    assert isinstance(approval, IssuedApproval)
    await approve_write(read_setup, approval.row)

    if case != "remove-agent":
        read_setup.queue()
    with capture_logs() as logs:
        claim = await claim_write(
            read_setup.sessions,
            settings=settings,
            discord=issuer["discord"],
            client=issuer["client"],
            credential=issuer["credential"],
            registration=registration,
            tool="revise",
            arguments=prepare_arguments("tools", "revise", issuer["call"].input),
            deadline=asyncio.get_running_loop().time() + 60,
        )
    if case == "remove-agent":
        assert isinstance(claim, Refusal)
        assert any(
            row["event"] == "door.write_refused" and row["reason"] == "access" for row in logs
        )
        assert (await _rows(read_setup))[0].claimed_at is None
    else:
        assert isinstance(claim, ClaimedWrite)
        assert claim.row.id == approval.row.id


async def test_claim_dispatch_uses_the_lease_renewed_during_the_provider_read(read_setup, issuer):
    from daimon.core.door_issue import IssuedApproval, issue_approval
    from daimon.core.door_send import ClaimedWrite, claim_write

    read_setup.queue()
    approval = await issue_approval(read_setup.sessions, **issuer)
    assert isinstance(approval, IssuedApproval)
    await approve_write(read_setup, approval.row)
    # Start with seven dispatch seconds after the lease margin. Renew the same
    # acquisition while the claim is collecting the provider records.
    async with read_setup.sessions.begin() as writer:
        lease = await mux_state.renew_lease(
            writer,
            read_setup.lease,
            clock=read_setup.clock.read,
            ttl=timedelta(seconds=37),
        )

    async def renew(request):
        if request.url.path == SESSION_PATH:
            await read_setup.clock.set(_at(16))
            async with read_setup.sessions.begin() as writer:
                await mux_state.renew_lease(
                    writer,
                    lease,
                    clock=read_setup.clock.read,
                    ttl=timedelta(seconds=90),
                )

    read_setup.interleave = renew
    read_setup.queue()
    deadline = asyncio.get_running_loop().time() + 10
    result = await claim_write(
        read_setup.sessions,
        settings=issuer["settings"],
        discord=issuer["discord"],
        client=issuer["client"],
        credential=issuer["credential"],
        registration=issuer["registration"],
        tool="revise",
        arguments=prepare_arguments("tools", "revise", {"name": "First"}),
        deadline=deadline,
    )
    assert isinstance(result, ClaimedWrite)
    assert result.dispatch_deadline == deadline
