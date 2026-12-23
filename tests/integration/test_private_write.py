"""Keep installed data tools in private chats while private writes are unavailable."""

from __future__ import annotations

import asyncio
import json
from datetime import UTC, datetime
from decimal import Decimal

import pytest
from daimon.core.caller_proof import REFUSE_WRITE_NEEDS_PERSON
from daimon.core.direct_messages import admit_cold_dm, reply_to_dm_result, start_cold_dm, start_dm
from daimon.core.door_comparison import (
    effective_session_matches,
    installed_door_pairs,
    same_installation,
)
from daimon.core.door_execution import (
    ExecutionRefused,
    identify_execution,
    identify_read,
    require_write_dispatch,
)
from daimon.core.door_selection import PRIVATE_DRAFT, DoorChoice
from daimon.core.door_write_face import ThreadApproval
from daimon.core.stores import write_proofs as proofs
from daimon.core.stores.direct_messages import set_dm_enabled
from daimon.core.stores.domain import Role
from daimon.core.stores.platform_names import KnownName
from daimon.core.stores.tenants import get_tenant
from daimon.core.stores.thread_sessions import get_live_thread_session
from daimon.core.stores.turn_origins import revoke_origin_read_stamp
from daimon.core.turn.approvals import RoomWriteHost
from daimon.core.turn.posture import ToolConfirmationResult
from daimon.core.turn.run import run_prepared_turn
from daimon.core.turn_origin import turn_origin
from daimon.testing.builders import admit_chat
from daimon.testing.factories import make_ledger_entry, make_tenant_config
from daimon.testing.ma_sessions import session_turn_sse
from daimon.testing.turn_fakes import RecordingLifecycle
from sqlalchemy import text

from packages.core.tests.test_door_decision import MESSAGE
from packages.core.tests.test_signed_evidence import (
    ASKER,
    GENERAL,
    GUILD,
    TEAM,
    THREAD,
    _set_spaces,
    _tie_address,
)
from packages.core.tests.turn.conftest import (
    make_agent_message,
    make_end_turn,
    make_mcp_tool_use,
    make_requires_action,
    make_status_idle,
)

from .test_signed_read import DRAFT_ARGUMENTS, World, _verified_dm_credential, relay
from .test_signed_read import db_committing_engine as db_committing_engine
from .test_signed_read import db_committing_pool as db_committing_pool
from .test_signed_read import wire as wire
from .test_signed_read import world as world

ROUTE = "730000000000000090"
ARGUMENTS = {"name": "First"}
#: A turn with any of these is not the person's own private turn.
NOT_PRIVATE = (
    "helper_of = id",
    "helper_key = 'lane'",
    "own_dm_reach = false",
    "public_thread = true",
    "platform_channel_id = '730000000000000099'",
    "direct_mention_message_id = platform_message_id, direct_mention_user_id = 'someone'",
)
#: A second conversation row that claims the same message.
TWO_CHATS = """
    INSERT INTO direct_message_conversations
    SELECT (jsonb_populate_record(chat, '{"route_key": "another"}')).*
    FROM direct_message_conversations chat
"""
#: The person's own card, and one a room may show too.
WRITES = ("share", "revise")


def _card(*, private):
    return {
        "question": "Save this change?",
        "button": "Save",
        "done": "Shared with the team" if private else "Saved",
        "private": private,
        "fields": [["name", "Name"]],
    }


CARDS = {"share": _card(private=True), "revise": _card(private=False)}


@pytest.fixture
def offered(monkeypatch):
    """Install the private writes as the offer will. No server offers them yet."""
    from daimon.core import door_selection

    placed = door_selection.placed_doors

    async def with_private_writes(sessions, request, **options):
        choices = await placed(sessions, request, **options)
        if request.caller.kind != "dm" or not request.caller.attended:
            return choices
        return tuple(
            DoorChoice(choice.registration, choice.reads, (PRIVATE_DRAFT, *WRITES))
            for choice in choices
        )

    monkeypatch.setattr(door_selection, "placed_doors", with_private_writes)


async def _start(world: World, *, management=True):
    writes = (PRIVATE_DRAFT, *WRITES)
    await world.start(dm=True, reads=("read",), writes=writes, cards=CARDS, management=management)
    world.catalogue = json.dumps(
        {
            "jsonrpc": "2.0",
            "id": 9,
            "result": {
                "tools": [
                    {"name": name, "inputSchema": {"type": "object"}}
                    for name in ("read", *writes, "unlisted")
                ]
            },
        }
    ).encode()
    tenant_id = world.room.tenant_id
    async with world.sessions.begin() as db:
        tenant = await get_tenant(db, tenant_id)
        await make_tenant_config(db, tenant=tenant, agent_name="reader", environment_name="default")
        await make_ledger_entry(db, tenant=tenant, delta_usd=Decimal("100"))
        await set_dm_enabled(db, tenant_id=tenant_id, enabled=True)
    await _set_spaces(world.room, {"member": _space()})
    await _tie_address(world.room)


def _space(role=TEAM):
    return {"member_roles": [role], "mcp_servers": {"tools": {"integrations": ["google"]}}}


async def _open(world: World, *, sourced=False):
    tenant_id = world.room.tenant_id
    if sourced:
        admission = await admit_chat(
            world.deps,
            tenant_id,
            external_user_id=ASKER,
            channel_id=GENERAL,
            role=Role.USER,
            role_ids=(TEAM,),
            verified_membership=True,
            is_dm=True,
            dm_source_channel_id=GENERAL,
            now=datetime.now(UTC),
        )
        return await start_dm(
            world.deps,
            admission,
            tenant_id=tenant_id,
            platform="discord",
            workspace_id=GUILD,
            route_key=ROUTE,
            channel_id=ROUTE,
            external_user_id=ASKER,
            source_url="https://discord.com/channels/source",
            source_channel_id=GENERAL,
            source_thread_id=None,
            context=[],
        )
    admission = await admit_cold_dm(
        world.deps,
        tenant_id=tenant_id,
        external_user_id=ASKER,
        channel_id=ROUTE,
        role=Role.USER,
        role_ids=(TEAM,),
        verified_membership=True,
        agent_name="reader",
    )
    return await start_cold_dm(
        world.deps,
        admission,
        tenant_id=tenant_id,
        workspace_id=GUILD,
        route_key=ROUTE,
        external_user_id=ASKER,
        expected_scope_id=None,
    )


async def _say(world: World, chat, suffix):
    reply = await reply_to_dm_result(
        world.deps,
        platform="discord",
        route_key=ROUTE,
        external_user_id=ASKER,
        message_id=f"73000000000000009{suffix}",
        expected_scope_id=chat.scope_id,
        text="Save this change",
        role=Role.USER,
        role_ids=(TEAM,),
        verified_membership=True,
        platform_channel_id=ROUTE,
    )
    assert reply is not None
    return reply


def _asks(tool, arguments=ARGUMENTS):
    return session_turn_sse(
        make_mcp_tool_use(event_id="ask", name=tool, mcp_server_name="tools", input=arguments),
        make_status_idle(event_id="pause", stop_reason=make_requires_action(event_ids=["ask"])),
        make_agent_message(event_id="answer", text="Finished"),
        make_status_idle(event_id="end", stop_reason=make_end_turn()),
    )


async def _during_a_turn(world: World, chat, work, *, suffix=1):
    """Run `work` while the person's own private turn is live, as an approved call would."""
    failed = []

    async def reported():
        # The turn handles a provider failure, so keep a failed check for this test.
        try:
            await work()
        except BaseException as error:
            failed.append(error)

    world.while_running = reported
    world.own_connector_call = True
    world.next_stream = _asks("read", relay.CALL["params"]["arguments"])
    await _say(world, chat, suffix)
    world.while_running = None
    if failed:
        raise failed[0]
    assert _decisions(world)[-1]["result"] == "allow"


async def _rows(world):
    async with world.sessions() as db:
        keys = await db.execute(
            text("select tenant_id, run_id, id from write_proofs order by created_at, id")
        )
        found = [
            await proofs.read_card_proof(db, tenant=tenant, run=run, proof=proof)
            for tenant, run, proof in keys.all()
        ]
    return [row for row, _ in found]


async def _send(world, tool, arguments=ARGUMENTS):
    assert world.shared_auth, "the chat was opened without the data server"
    status, content = await world.at_relay(
        relay.CALL | {"params": {"name": tool, "arguments": arguments}},
        token=world.shared_auth["token"],
    )
    assert status == 200
    return json.loads(content)["result"]


def _decisions(world):
    return [
        event
        for _, batch in world.transport.state.sent_batches
        for event in batch
        if event["type"] == "user.tool_confirmation"
    ]


def _sent(world):
    """Each call the real `Door.token`, `Door.call` and `Door.recheck` accepted."""
    return [call for envelope, _, call in world.wire.calls if envelope["method"] == "tools/call"]


def _installed(world):
    toolset = world.creates[-1]["agent"]["tools"][-1]
    return [config["name"] for config in toolset["configs"]]


@pytest.mark.usefixtures("offered")
@pytest.mark.parametrize("management", [True, False], ids=["with-daimon", "receiver-only"])
async def test_a_chat_that_holds_private_writes_still_reads_and_drafts(world, management):
    """A newer server may have prepared this chat. Every check must expect its tools."""
    await _start(world, management=management)
    chat = await _open(world)
    results = []

    async def read():
        world.wire.replies.append(relay._json_reply(relay.RESULT))
        results.append(await _send(world, "read", relay.CALL["params"]["arguments"]))

    async def draft():
        world.wire.replies.append(relay._json_reply(relay.RESULT))
        results.append(await _send(world, PRIVATE_DRAFT, DRAFT_ARGUMENTS))

    await _during_a_turn(world, chat, read)
    assert _installed(world) == ["read", PRIVATE_DRAFT, *WRITES]
    world.while_running = draft
    world.next_stream = _asks(PRIVATE_DRAFT, DRAFT_ARGUMENTS)
    await _say(world, chat, 2)
    assert [item["result"] for item in _decisions(world)] == ["allow", "allow"]
    assert [call.tool for call in _sent(world)] == ["read", PRIVATE_DRAFT]
    assert len(world.creates) == 1 and not await _rows(world)
    # An update of the agent's own tools in the running session keeps the receiver too.
    async with world.sessions() as db:
        mapping = await get_live_thread_session(
            db,
            tenant_id=world.room.tenant_id,
            platform="discord",
            thread_id=chat.scope_id,
            account_id=chat.account_id,
        )
    kept, trimmed = installed_door_pairs(
        world.settings,
        mapping.effective_config,
        world.admission.agent,
        world.transport.state.sessions[mapping.ma_session_id],
        servers=[],
        tools=[],
    )
    ((server, toolset),) = kept
    assert server.name == "tools" and not trimmed
    assert [config.name for config in toolset.configs] == ["read", PRIVATE_DRAFT, *WRITES]


@pytest.mark.parametrize("tool", WRITES)
async def test_private_writes_stay_shut(world, offered, tool):
    """Nothing lists, asks about or sends one, even in a chat that already holds the tools."""
    await _start(world)
    chat = await _open(world)
    results = []

    async def send_directly():
        results.append(await _send(world, tool))

    await _during_a_turn(world, chat, send_directly)
    listed = json.loads(world.discovered[3][2])["result"]["tools"]
    assert [item["name"] for item in listed] == ["read", PRIVATE_DRAFT]
    assert results[0]["isError"]
    assert results[0]["content"][0]["text"] == REFUSE_WRITE_NEEDS_PERSON

    world.next_stream = _asks(tool)
    await _say(world, chat, 2)
    refused = _decisions(world)[-1]
    assert refused["result"] == "deny" and refused["deny_message"] == REFUSE_WRITE_NEEDS_PERSON
    assert not await _rows(world) and not _sent(world)


async def test_no_server_offers_a_private_write_yet(world):
    await _start(world)
    await _say(world, await _open(world), 1)
    assert _installed(world) == ["read", PRIVATE_DRAFT]


@pytest.mark.usefixtures("offered")
@pytest.mark.parametrize("sourced", [False, True], ids=["cold", "dm-me"])
async def test_a_private_turn_is_pinned_and_stop_ends_it(world, sourced):
    await _start(world)
    chat = await _open(world, sourced=sourced)
    checked = []

    async def pin_then_stop():
        credential = await _verified_dm_credential(world)
        async with world.sessions.begin() as db:
            read, facts = await identify_read(db, facts=credential)
            pin = read.execution
            assert pin.private and pin.thread_id == chat.scope_id and pin.parent_id == ROUTE
            assert pin.message_id == "730000000000000091" and read.stamp.author_id == ASKER
            assert facts.origin.direct_mention_message_id is None
            await require_write_dispatch(db, pin=pin)
        session = await world.deps.anthropic.beta.sessions.retrieve(pin.ma_session_id)
        assert effective_session_matches(session, facts)
        # The same session with another chat's private stamp is not this one.
        moved = {**session.metadata, "daimon_private_dm": "dm:another"}
        for broken in ({"metadata": moved}, {"agent": None}, {"resources": None}):
            assert not effective_session_matches(session.model_copy(update=broken), facts)
        assert same_installation(facts.mapping, facts.mapping)
        for change in NOT_PRIVATE:
            async with world.sessions() as db:
                await db.execute(
                    text(f"UPDATE turn_origins SET {change} WHERE id = :id"), {"id": pin.origin_id}
                )
                with pytest.raises(ExecutionRefused):
                    await identify_execution(db, facts=credential)
        async with world.sessions() as db:
            await db.execute(text(TWO_CHATS))
            with pytest.raises(ExecutionRefused):
                await identify_read(db, facts=credential)
        await _stop(world, chat)
        async with world.sessions.begin() as db:
            with pytest.raises(ExecutionRefused):
                await require_write_dispatch(db, pin=pin)
            with pytest.raises(ExecutionRefused):
                await identify_read(db, facts=credential)
        checked.append(True)

    await _during_a_turn(world, chat, pin_then_stop)
    assert checked


async def _stop(world, chat):
    async with world.sessions.begin() as db:
        stamp = (
            await db.execute(
                text(
                    "SELECT id, chat_session_id, lease_holder, lease_fence FROM turn_origins "
                    "WHERE thread_id = :thread AND lease_fence IS NOT NULL"
                ),
                {"thread": chat.scope_id},
            )
        ).one()
        await revoke_origin_read_stamp(db, origin_id=stamp[0], expected_binding=tuple(stamp[1:]))


async def test_a_private_card_is_refused_in_a_room(world):
    await world.start(management=True, writes=WRITES, cards=CARDS)
    prepared = await world.bind()
    assert _installed(world) == ["read", "revise"]
    assert prepared.snapshot.declared_receivers[0].writes == ("revise",)
    issued = []

    async def wait(approval, _server, _stopped):
        issued.append(approval)
        return ToolConfirmationResult(allow=False, deny_message="Cancelled")

    async def run(tool):
        world.transport.state.stream_scripts[prepared.ma_session_id] = [_asks(tool)]
        mention = {"direct_mention_message_id": MESSAGE, "mention_check": lambda: True}
        async with turn_origin(
            world.sessions,
            tenant_id=world.room.tenant_id,
            account_id=prepared.admission.account_id,
            platform="discord",
            parent_channel_id=GENERAL,
            thread_id=THREAD,
            responder_ma_agent_id=prepared.admission.agent.id,
            responder_name="reader",
            role=Role.USER,
            sender_foreign=False,
            shared_channel=False,
            public_thread=True,
            platform_message_id=MESSAGE,
            direct_mention_user_id=ASKER,
            **mention,
        ):
            await run_prepared_turn(
                world.deps,
                prepared,
                tenant_id=world.room.tenant_id,
                platform="discord",
                thread_id=THREAD,
                external_user_id=ASKER,
                user_message="Save this change",
                reseed_user_message="Save this change",
                lifecycle=RecordingLifecycle(),
                cancel=asyncio.Event(),
                recovery_lifecycle=lambda _: RecordingLifecycle(),
                attended=True,
                room_write=RoomWriteHost(world.discord.reader, KnownName("Garden"), wait),
                **mention,
            )
        return _decisions(world)[-1]

    # The public card reaches a person in this very room, so the next refusal is the card's.
    assert (await run("revise"))["deny_message"] == "Cancelled"
    assert len(issued) == 1
    assert isinstance(issued[0].approval, ThreadApproval)
    refused = await run("share")
    assert refused["result"] == "deny" and refused["deny_message"] == REFUSE_WRITE_NEEDS_PERSON
    assert len(issued) == 1 and [row.tool for row in await _rows(world)] == ["revise"]
    assert (await _send(world, "share"))["isError"] and not _sent(world)
