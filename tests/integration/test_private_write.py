"""Keep installed data tools in private chats while private writes are unavailable."""

from __future__ import annotations

import asyncio
import json
from collections.abc import Callable
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from functools import partial
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import discord
import pytest
from daimon.adapters.discord.bot import DaimonBot
from daimon.adapters.discord.commands.direct_messages import DirectMessageCog
from daimon.adapters.discord.file_edit_card import FileEditCards
from daimon.adapters.discord.room_write_approval import RoomWriteApprovals
from daimon.adapters.mcp.server import create_mcp_app
from daimon.adapters.scheduler.main import _build_fire
from daimon.core import door_issue
from daimon.core.audience_facts import RoomFacts
from daimon.core.authz import Subject
from daimon.core.caller_proof import (
    REFUSE_DISCORD_ACCESS_UNAVAILABLE,
    REFUSE_UNVERIFIED_COMPANY_EMAIL,
    REFUSE_WRITE_NEEDS_PERSON,
    CallerRefused,
)
from daimon.core.config import DirectMessagePolicy, McpIdentitySettings
from daimon.core.direct_messages import (
    DirectMessageAccessRevoked,
    admit_cold_dm,
    reply_to_dm_result,
    require_dm_delivery,
    start_cold_dm,
    start_dm,
)
from daimon.core.door_approval import (
    APPROVAL_ACCESS_CHANGED,
    APPROVAL_ENDED,
    APPROVAL_EXPIRED,
    APPROVAL_UNAVAILABLE,
    REFUSE_WRITE_RETRY,
    WRITE_ALREADY_DONE,
    approval_refusal_message,
)
from daimon.core.door_arguments import prepare_arguments
from daimon.core.door_comparison import (
    effective_session_matches,
    installed_door_pairs,
    recorded_door_registration,
    same_installation,
)
from daimon.core.door_execution import (
    ExecutionRefused,
    identify_execution,
    identify_read,
    require_write_dispatch,
)
from daimon.core.door_issue import IssuedApproval, issue_approval
from daimon.core.door_registration import eligible_door_registrations
from daimon.core.door_selection import PRIVATE_DRAFT
from daimon.core.door_send import claim_write
from daimon.core.door_write_face import PrivateApproval, Refusal, ThreadApproval
from daimon.core.features.service import FeatureActor, change_feature
from daimon.core.features.snapshot import FeaturePlace
from daimon.core.membership import Membership
from daimon.core.routine_service import RoutineCaller, RoutineEnv, run_now
from daimon.core.scheduler import RoutineDispatcher, run_one_tick
from daimon.core.scope import DeploymentDefault
from daimon.core.session_snapshot import fingerprint_identity, fingerprint_mutable
from daimon.core.stores import dm_access
from daimon.core.stores import write_proofs as proofs
from daimon.core.stores.audience_facts import StoredRoom, publish_facts
from daimon.core.stores.direct_messages import set_dm_enabled
from daimon.core.stores.domain import Role
from daimon.core.stores.identity import find_platform_principal, mark_principal_foreign
from daimon.core.stores.mux_state import fixed_clock
from daimon.core.stores.routines import create_routine
from daimon.core.stores.shared_channels import mark_channel_shared
from daimon.core.stores.spaces import named_space_id
from daimon.core.stores.tenants import get_tenant, set_provision_status
from daimon.core.stores.thread_sessions import get_live_thread_session, record_snapshot
from daimon.core.stores.turn_origins import revoke_origin_read_stamp
from daimon.core.tool_safety import ToolCall
from daimon.core.turn.approvals import RoomWriteHost
from daimon.core.turn.errors import AdmissionDenied
from daimon.core.turn.posture import ToolConfirmationResult
from daimon.core.turn.run import run_prepared_turn
from daimon.core.turn_origin import turn_origin
from daimon.core.turn_queue import TurnQueue
from daimon.testing.builders import admit_chat
from daimon.testing.factories import make_ledger_entry, make_tenant_config
from daimon.testing.ma_sessions import session_turn_sse
from daimon.testing.membership import FixtureMembershipResolver
from daimon.testing.turn_fakes import RecordingLifecycle
from daimon_door import CardWrite, Document, History, LiveCaller, Placed, UnattendedCaller
from sqlalchemy import event as sql_event
from sqlalchemy import text

from packages.core.tests.test_door_decision import MESSAGE
from packages.core.tests.test_place_decision import _rule, _switch
from packages.core.tests.test_signed_evidence import (
    AGENT,
    ASKER,
    GENERAL,
    GUILD,
    OTHER,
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


@pytest.fixture(autouse=True)
def outputs_settle_immediately(monkeypatch):
    """The provider stand-in has no output files to settle."""
    monkeypatch.setattr("daimon.core.output_delivery._MIN_SETTLE_S", 0)


async def _start(world: World, *, management=True, file_edits=()):
    writes = (PRIVATE_DRAFT, *WRITES)
    reads = ("read", "report") if file_edits else ("read",)
    await world.start(
        dm=True,
        reads=reads,
        writes=writes,
        cards=CARDS,
        file_edits=file_edits,
        management=management,
    )
    world.catalogue = json.dumps(
        {
            "jsonrpc": "2.0",
            "id": 9,
            "result": {
                "tools": [
                    {"name": name, "inputSchema": {"type": "object"}}
                    for name in (*reads, *writes, *file_edits, "unlisted")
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
        await _switch(db, tenant_id, "0", key="dm_debounce_seconds")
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


async def _say(world: World, chat, suffix, *, on_agent=None):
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
        on_agent=on_agent,
    )
    assert reply is not None
    return reply


def _asks(tool, arguments=ARGUMENTS, *, server="tools"):
    return session_turn_sse(
        make_mcp_tool_use(event_id="ask", name=tool, mcp_server_name=server, input=arguments),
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
            await proofs.observe_card_proof(db, tenant=tenant, run=run, proof=proof)
            for tenant, run, proof in keys.all()
        ]
    return [card.row for card in found if card is not None]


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


async def _issue(world: World, tool, arguments=ARGUMENTS, *, tool_use_id="ask"):
    """Ask for one approval, as the provider pause of this live turn does."""
    credential = await _verified_dm_credential(world)
    async with world.sessions() as db:
        pin, facts = await identify_read(db, facts=credential)
    (registration,) = eligible_door_registrations(world.settings)
    return await issue_approval(
        world.sessions,
        settings=world.settings,
        discord=world.discord.reader,
        client=world.deps.anthropic,
        policy=world.settings.tool_safety,
        owner=facts.lease,
        credential=credential,
        origin_id=pin.execution.origin_id,
        registration=registration,
        call=ToolCall(
            tool_use_id=tool_use_id, server_name="tools", tool_name=tool, input=arguments
        ),
        turn_ends_at=asyncio.get_running_loop().time() + 30,
    )


async def _approve(world: World, chat, tool, relay_calls, *, suffix=1, arguments=ARGUMENTS):
    """Issue, press, and run `relay_calls`, all while the person's own turn is live."""

    async def press_then_call():
        issued = await _issue(world, tool, arguments)
        assert isinstance(issued, IssuedApproval), issued
        row, live = issued.row, issued.apply_live
        assert row.status == "pending" and json.loads(row.arguments) == arguments
        assert row.evidence.source.private
        assert row.evidence.source.thread_id == chat.scope_id
        assert isinstance(issued.approval, PrivateApproval)
        assert issued.approval.channel_id == ROUTE
        posted = await live(lambda c: proofs.Post(row.id, 0, "333", True, compare=c))
        assert posted.outcome is proofs.Outcome.POSTED
        enabled = await live(lambda c: proofs.EnableAck(row.id, compare=c))
        assert enabled.outcome is proofs.Outcome.ENABLED

        async def answer(user, guild, place):
            return await live(
                lambda c: proofs.Press(
                    row.id, user, guild, place, "333", True, proofs.Answer.APPROVE, compare=c
                )
            )

        # Another person, a made-up server press, and the row's own scope are not this chat.
        for wrong in ((OTHER, None, ROUTE), (ASKER, GUILD, ROUTE), (ASKER, None, chat.scope_id)):
            assert (await answer(*wrong)).outcome is not proofs.Outcome.ANSWERED
        assert (await _rows(world))[-1].status == "pending"
        assert (await answer(ASKER, None, ROUTE)).outcome is proofs.Outcome.ANSWERED
        await relay_calls()

    await _during_a_turn(world, chat, press_then_call, suffix=suffix)


@pytest.mark.parametrize("sourced", [False, True], ids=["cold", "dm-me"])
@pytest.mark.parametrize("tool", WRITES)
async def test_an_approved_private_write_is_sent_once_with_a_private_document(world, tool, sourced):
    await _start(world)
    chat = await _open(world, sourced=sourced)
    results = []

    async def send():
        world.wire.replies.append(relay._json_reply(relay.RESULT))
        results.append(await _send(world, tool))

    await _approve(world, chat, tool, send)

    assert results[0].get("isError") is not True
    (row,) = await _rows(world)
    assert row.status == "done"
    (verified,) = _sent(world)
    assert verified.tool == tool and verified.arguments == ARGUMENTS
    document = verified.document
    assert isinstance(document.caller, LiveCaller)
    assert document.caller.person.account == str(chat.account_id)
    assert isinstance(document.operation, CardWrite) and document.operation.id == str(row.id)
    assert isinstance(document.place, Placed) and document.place.kind == "private"
    assert document.place.room is None and document.place.thread is None
    assert document.place.private_coverage is None
    assert [space.name for space in document.place.spaces] == ["member"]
    # The approval ended with its turn.
    assert (await _send(world, tool))["isError"] and len(_sent(world)) == 1


@pytest.mark.parametrize("imported", [True, False], ids=["imported", "missing"])
async def test_a_personal_google_write_needs_a_company_email(world, monkeypatch, imported):
    monkeypatch.setattr(door_issue, "PERSONAL_GOOGLE_TOOLS", frozenset({"share"}))
    await _start(world)
    if not imported:
        async with world.sessions.begin() as db:
            await db.execute(text("DELETE FROM account_external_ids WHERE kind = 'email'"))
    chat = await _open(world)
    issued = []

    async def ask():
        issued.append(await _issue(world, "share"))
        issued.append(await _issue(world, "revise") if not imported else None)

    await _during_a_turn(world, chat, ask)
    if imported:
        assert isinstance(issued[0], IssuedApproval)
        return
    assert issued[0] == Refusal(REFUSE_UNVERIFIED_COMPANY_EMAIL, "")
    assert isinstance(issued[1], IssuedApproval), "other private writes ask for no company email"
    assert [row.tool for row in await _rows(world)] == ["revise"]


async def test_a_company_email_taken_away_after_the_press_sends_nothing(world, monkeypatch):
    await _start(world)
    chat = await _open(world)
    results = []

    async def lose_it_then_send():
        monkeypatch.setattr(door_issue, "PERSONAL_GOOGLE_TOOLS", frozenset({"share"}))
        async with world.sessions.begin() as db:
            await db.execute(text("DELETE FROM account_external_ids WHERE kind = 'email'"))
        results.append(await _send(world, "share"))

    await _approve(world, chat, "share", lose_it_then_send)
    assert results[0]["isError"] and not _sent(world)
    assert results[0]["content"][0]["text"] == REFUSE_UNVERIFIED_COMPANY_EMAIL


@pytest.mark.parametrize("after_send", ["same", "stop", "lost_email", "lookup_unavailable"])
async def test_a_second_claim_of_the_same_approval_sends_nothing(world, after_send):
    await _start(world)
    chat = await _open(world)
    results = []

    def fail_lookup(_connection, _cursor, statement, *_):
        if "FROM write_proofs" in statement and "write_proofs.answered_at IS NOT NULL" in statement:
            raise OSError("database unavailable")

    async def send_twice():
        world.wire.replies.append(relay._json_reply(relay.RESULT))
        results.extend(await asyncio.gather(_send(world, "share"), _send(world, "share")))
        if after_send in ("stop", "lookup_unavailable"):
            await _stop(world, chat)
        elif after_send == "lost_email":
            async with world.sessions.begin() as db:
                await db.execute(text("DELETE FROM account_external_ids WHERE kind = 'email'"))
        engine = world.sessions.kw["bind"].sync_engine
        if after_send == "lookup_unavailable":
            sql_event.listen(engine, "before_cursor_execute", fail_lookup)
        try:
            results.append(await _send(world, "share"))
        finally:
            if after_send == "lookup_unavailable":
                sql_event.remove(engine, "before_cursor_execute", fail_lookup)

    await _approve(world, chat, "share", send_twice)
    assert sum(result.get("isError") is not True for result in results) == 1
    expected = APPROVAL_UNAVAILABLE if after_send == "lookup_unavailable" else WRITE_ALREADY_DONE
    assert results[2]["content"][0]["text"] == expected
    assert len(_sent(world)) == 1 and len(await _rows(world)) == 1


async def test_changed_arguments_are_not_the_approved_write(world):
    await _start(world)
    chat = await _open(world)
    results = []

    async def send_changed():
        results.append(await _send(world, "share", {"name": "Second"}))
        # Same arguments, another tool of the same receiver.
        results.append(await _send(world, "revise"))
        results.append((await _rows(world))[0].status)

    await _approve(world, chat, "share", send_changed)
    assert results[0]["isError"] and results[1]["isError"] and results[2] == "approved"
    # The unused approval does not outlive the turn as something that can be sent.
    assert (await _send(world, "share"))["isError"] and not _sent(world)


@pytest.mark.parametrize(
    ("change", "approved"),
    [("stop", False), ("stop", True), ("space", True), ("rule", True), ("expired", True)],
)
async def test_access_lost_before_send(world, change, approved):
    await _start(world)
    chat = await _open(world)
    results = []

    async def change_then_send():
        if change == "stop":
            await _stop(world, chat)
        elif change == "space":
            await _set_spaces(world.room, {"member": _space("799")})
        elif change == "expired":
            (row,) = await _rows(world)
            async with world.sessions.begin() as db:
                expired = await proofs.apply(
                    db,
                    tenant=row.tenant_id,
                    run=row.run_id,
                    event=proofs.Expire(row.id),
                    clock=fixed_clock(row.expires_at),
                )
            assert expired.outcome is proofs.Outcome.EXPIRED
        else:
            tenant_id = world.room.tenant_id
            (registration,) = eligible_door_registrations(world.settings)
            async with world.sessions.begin() as db:
                db.add(
                    _rule(
                        tenant_id,
                        named_space_id(tenant_id, "member"),
                        "tools/share",
                        "deny",
                        url=registration.local_url,
                        agent=AGENT,
                    )
                )
        results.append(await _send(world, "share"))

    if approved:
        await _approve(world, chat, "share", change_then_send)
    else:
        await _during_a_turn(world, chat, change_then_send)
    assert results[0]["isError"] and not _sent(world)
    expected = {
        "stop": APPROVAL_ENDED,
        "space": APPROVAL_ACCESS_CHANGED,
        "rule": APPROVAL_ACCESS_CHANGED,
        "expired": APPROVAL_EXPIRED,
    }[change]
    assert results[0]["content"][0]["text"] == (
        expected if approved else "A person needs to request and confirm this in chat."
    )


@pytest.mark.parametrize(
    ("change", "sourced", "audience_on", "reply_refusal"),
    [
        pytest.param("private_chat_off", False, False, "delivery_access_revoked", id="chat-off"),
        pytest.param("invoker_removed", False, False, "delivery_access_revoked", id="invoker"),
        pytest.param("excluded", False, False, "delivery_dm_grant", id="excluded"),
        pytest.param("delisted", False, False, "delivery_dm_grant", id="delisted"),
        pytest.param("locked_to_another_agent", False, False, "delivery_dm_grant", id="locked"),
        pytest.param("agent_private_chat_off", False, False, "delivery_dm_grant", id="agent-off"),
        pytest.param("settings_allowlist", False, False, "delivery_dm_grant", id="env-allowlist"),
        pytest.param("sealed_source", True, False, "source_sealed", id="written-seal"),
        pytest.param("source_narrow", True, True, "source_sealed", id="automatic-seal"),
        pytest.param("source_facts_expired", True, True, "source_sealed", id="expired-facts"),
        pytest.param("lost_internal_role", False, True, "delivery_outsider", id="outsider"),
        pytest.param("source_shared", True, False, "source_sealed", id="shared-source"),
        pytest.param("source_outsider", True, True, "source_sealed", id="source-outsider"),
        pytest.param("foreign_home", False, False, "client_requester", id="foreign-home"),
        pytest.param("workspace_unready", False, False, "delivery_access_revoked", id="unready"),
        pytest.param("workspace_archived", False, False, "delivery_access_revoked", id="archived"),
        pytest.param("cold_chat_with_sealed_channel", False, False, None, id="cold-chat"),
        pytest.param("moved_chat_admin", True, False, None, id="moved-admin"),
    ],
)
@pytest.mark.parametrize("when", ["reply", "before_press", "before_claim"])
async def test_private_chat_checks_current_access(
    world, private_chat, change, sourced, audience_on, reply_refusal, when
):
    await _start(world)
    tenant_id = world.room.tenant_id
    if audience_on or change == "moved_chat_admin":
        async with world.sessions.begin() as db:
            await _switch(db, tenant_id, "on" if audience_on else "shadow", key="audience_hold")
    resolver = world.deps.membership_resolver
    assert isinstance(resolver, FixtureMembershipResolver)
    resolver.members[ASKER] = Membership(is_member=True, role_ids=(TEAM,))
    if change == "moved_chat_admin":
        admin_role = "730000000000000078"
        raw = world.room.raw
        world.discord.load(
            replace(
                raw,
                roles=raw.roles | {admin_role: 8},
                members=tuple(
                    replace(member, role_ids=(*member.role_ids, admin_role))
                    if member.id == ASKER
                    else member
                    for member in raw.members
                ),
            )
        )
        resolver.members[ASKER] = Membership(
            is_member=True, role_ids=(TEAM, admin_role), is_admin=True
        )
    chat = await _open(world, sourced=sourced)

    async def revoke_access():
        if change in ("invoker_removed", "moved_chat_admin"):
            await _set_spaces(world.room, {"member": _space()}, invoker_user_ids=(OTHER,))
        elif change in ("sealed_source", "cold_chat_with_sealed_channel"):
            await _set_spaces(
                world.room, {"member": _space()}, channel_rules={GENERAL: {"readers": "inside"}}
            )
        elif change == "lost_internal_role":
            await _set_spaces(world.room, {"member": _space()}, internal_role_ids=(OTHER,))
        elif change in ("source_narrow", "source_outsider", "source_facts_expired"):
            now = datetime.now(UTC)
            async with world.sessions.begin() as db:
                await publish_facts(
                    db,
                    tenant_id=tenant_id,
                    rooms=world.room.rows
                    | {
                        GENERAL: StoredRoom(
                            RoomFacts(
                                contained=change == "source_outsider",
                                narrow=change == "source_narrow",
                            )
                        ),
                    },
                    now=now - timedelta(minutes=2),
                    fresh_until=now
                    + (
                        timedelta(seconds=-1)
                        if change == "source_facts_expired"
                        else timedelta(minutes=2)
                    ),
                )
        elif change in ("workspace_unready", "workspace_archived"):
            await set_provision_status(
                world.sessions,
                tenant_id=tenant_id,
                status="pending" if change == "workspace_unready" else None,
                archive=change == "workspace_archived",
            )
        elif change == "settings_allowlist":
            world.settings.direct_message_policies[tenant_id] = DirectMessagePolicy(
                mode="allowlist", recipient_ids=[OTHER]
            )
        elif change == "agent_private_chat_off":

            async def is_admin(_agent_id):
                return True

            await change_feature(
                world.sessions,
                world.settings,
                FeatureActor(tenant_id, None, "web", None, is_admin),
                key="direct_messages",
                tier="agent",
                value="off",
                place=FeaturePlace(tenant_id, "discord", agent_id=AGENT),
            )
        else:
            async with world.sessions.begin() as db:
                if change == "private_chat_off":
                    await set_dm_enabled(db, tenant_id=tenant_id, enabled=False)
                elif change == "source_shared":
                    await mark_channel_shared(
                        db,
                        tenant_id=tenant_id,
                        platform="discord",
                        channel_id=GENERAL,
                        source="platform",
                    )
                elif change == "foreign_home":
                    principal = await find_platform_principal(
                        db, tenant_id=tenant_id, platform="discord", external_id=ASKER
                    )
                    assert principal is not None
                    await mark_principal_foreign(db, principal_id=principal.id, home_id=OTHER)
                elif change == "locked_to_another_agent":
                    await dm_access.add_rule(
                        db, tenant_id=tenant_id, subject="user", subject_id=ASKER,
                        agent_name="other", locked=True, set_by=None, now=datetime.now(UTC),
                    )  # fmt: skip
                else:
                    await dm_access.set_grant(
                        db, tenant_id=tenant_id, agent_name="reader",
                        who="excluded" if change == "excluded" else "listed",
                        user_ids=[ASKER if change == "excluded" else OTHER],
                        group_ids=[], set_by=None, now=datetime.now(UTC),
                    )  # fmt: skip

    if when == "reply":
        if change in ("source_shared", "source_outsider", "foreign_home"):
            # These facts are rechecked when the admitted turn binds its session.
            async def change_after_admission(_agent):
                await revoke_access()

            error = AdmissionDenied if change == "foreign_home" else DirectMessageAccessRevoked
            with pytest.raises(error) as denied:
                await _say(world, chat, 1, on_agent=change_after_admission)
            assert denied.value.reason == reply_refusal
        else:
            reply = await _say(world, chat, 1)
            await revoke_access()
            if reply_refusal is None:
                await require_dm_delivery(world.deps, reply)
            else:
                with pytest.raises(DirectMessageAccessRevoked) as denied:
                    await require_dm_delivery(world.deps, reply)
                assert denied.value.reason == reply_refusal
        return

    http, bot, cog = private_chat()
    # Progress updates also check delivery and can quarantine the chat while
    # the provider is claiming the approval. Exercise that guard in the reply cases.
    world.monkeypatch.setattr(cog, "_turn_card", lambda *_args: lambda *_args: RecordingLifecycle())
    cards = bot._room_write_cards
    results = []
    waiting_for_press = asyncio.Event()
    run_proof_transaction = door_issue.run_proof_transaction

    async def observe_enable(*args, **kwargs):
        result = await run_proof_transaction(*args, **kwargs)
        if result.outcome is proofs.Outcome.ENABLED:
            waiting_for_press.set()
        return result

    # Discord can show the button before the transaction that enables it finishes.
    world.monkeypatch.setattr(door_issue, "run_proof_transaction", observe_enable)

    async def claim():
        if when == "before_claim":
            await revoke_access()
        world.wire.replies.append(relay._json_reply(relay.RESULT))
        try:
            results.append(await _send(world, "share"))
        finally:
            world.wire.replies.clear()

    world.while_running = claim
    world.own_connector_call = True
    world.next_stream = _asks("share")
    async with asyncio.timeout(10), asyncio.TaskGroup() as tasks:
        turn = tasks.create_task(cog.on_message(http.says("Save this change", 730000000000000091)))
        ready = tasks.create_task(waiting_for_press.wait())
        await asyncio.wait({turn, ready}, return_when=asyncio.FIRST_COMPLETED)
        if not ready.done():
            ready.cancel()
            await turn
            pytest.fail("the turn ended with no card")
        (row,) = await _rows(world)
        assert row.status == "pending" and row.evidence.source.thread_id == chat.scope_id
        message, _ = http.button("approve")
        if when == "before_press":
            await revoke_access()
        assert await cards.handle_press(http.press("approve"))
        await turn
        await asyncio.gather(*cards._refreshing.values())

    decision = _decisions(world)[-1]
    if reply_refusal is None:
        assert decision["result"] == "allow"
        assert results[0].get("isError") is not True
        assert len(_sent(world)) == 1
        return
    if when == "before_press":
        assert decision["result"] == "deny"
        refusal = {
            "workspace_archived": REFUSE_WRITE_RETRY,
            "source_facts_expired": REFUSE_WRITE_RETRY,
            "foreign_home": APPROVAL_ACCESS_CHANGED,
        }.get(change, approval_refusal_message(reply_refusal))
        assert decision["deny_message"] == refusal
        assert any(
            refusal in item["content"]
            for container in http.messages[message["id"]]["components"]
            for item in container["components"]
            if item["type"] == 10
        )
        assert not results
    else:
        assert decision["result"] == "allow"
        (result,) = results
        assert result.get("isError") is True
        refusal = (
            REFUSE_WRITE_RETRY
            if change in ("workspace_archived", "source_facts_expired")
            else approval_refusal_message(reply_refusal)
        )
        assert result["content"] == [{"type": "text", "text": refusal}]
    assert not _sent(world)


async def test_a_passing_failure_says_to_try_again(world, monkeypatch):
    await _start(world)
    chat = await _open(world)
    unavailable = CallerRefused("discord_access_unavailable", REFUSE_DISCORD_ACCESS_UNAVAILABLE)
    answers = []

    async def fail_then_ask():
        with monkeypatch.context() as patch:
            patch.setattr(door_issue, "private_scope_in", AsyncMock(return_value=unavailable))
            answers.append(await _issue(world, "share"))

    async def fail_then_send():
        with monkeypatch.context() as patch:
            patch.setattr(door_issue, "private_scope_in", AsyncMock(return_value=unavailable))
            answers.append(await _send(world, "share"))

    await _during_a_turn(world, chat, fail_then_ask)
    await _approve(world, chat, "share", fail_then_send, suffix=2)
    asked, sent = answers
    assert isinstance(asked, Refusal) and asked.title == REFUSE_WRITE_RETRY
    assert sent["isError"] and sent["content"][0]["text"] == REFUSE_WRITE_RETRY
    assert not _sent(world)


async def test_a_private_write_carries_every_space_of_the_person(world):
    await _start(world)
    await _set_spaces(world.room, {name: _space() for name in ("member", "second")})
    chat = await _open(world)

    async def send():
        world.wire.replies.append(relay._json_reply(relay.RESULT))
        await _send(world, "share")

    await _approve(world, chat, "share", send)
    (verified,) = _sent(world)
    assert [space.name for space in verified.document.place.spaces] == ["member", "second"]


async def _run_private_routine(world: World, during_the_fire, stream):
    """Run the asker's own routine in their private chat. `during_the_fire` runs inside it."""
    from daimon.core.ma_resolver import new_resolver_cache

    world.monkeypatch.setattr("daimon.core.output_delivery._MIN_SETTLE_S", 0)
    tenant_id = world.room.tenant_id
    async with world.sessions.begin() as db:
        routine = await create_routine(
            db,
            tenant_id=tenant_id,
            created_by_user_id=ASKER,
            agent_id=AGENT,
            agent_name="reader",
            cron_expr="0 9 * * *",
            timezone_="UTC",
            trigger_message="Save this change",
            destination_kind="dm",
            source_channel_id=None,
            source_provenance_known=True,
        )
    await run_now(
        RoutineEnv(world.sessions, world.deps.anthropic),
        RoutineCaller(tenant_id, Subject(platform_user_id=ASKER), "discord", is_admin=True),
        routine.id,
    )

    async def open_dm(_token, _owner):
        return ROUTE

    world.monkeypatch.setattr("daimon.adapters.scheduler.main.open_discord_dm", open_dm)
    checked = []

    async def reported():
        await during_the_fire()
        checked.append(True)

    world.while_routine_running = reported
    world.next_stream = stream
    fire = await _build_fire(
        client=world.deps.anthropic,
        sm=world.sessions,
        settings=world.deps.settings,
        deployment_default=DeploymentDefault(),
        resolver_cache=new_resolver_cache(),
        membership_resolver=world.deps.membership_resolver,
        dm_turn_deps=world.deps,
    )
    await run_one_tick(
        now=datetime.now(UTC),
        sm=world.sessions,
        fire=fire,
        max_age=timedelta(minutes=5),
        max_concurrent_fires=1,
        dispatch_timeout_s=30,
        dispatcher=RoutineDispatcher(1),
        wait_for_completion=True,
    )
    assert checked


async def test_a_routine_in_a_private_chat_can_ask_for_no_write(world):
    await _start(world)

    async def during_the_fire():
        credential = await _verified_dm_credential(world)
        assert credential.session_kind == "private" and credential.routine_execution is not None
        listed = json.loads(world.discovered[3][2])["result"]["tools"]
        assert [tool["name"] for tool in listed] == ["read"]
        for tool in CARDS:
            refused = await _send(world, tool)
            assert refused["isError"]
            assert refused["content"][0]["text"] == REFUSE_WRITE_NEEDS_PERSON
        (registration,) = eligible_door_registrations(world.settings)
        # Past the relay: the claim itself, then a credential that hides its routine claim.
        for token in (credential, replace(credential, routine_execution=None)):
            claim = await claim_write(
                world.sessions,
                settings=world.settings,
                discord=world.discord.reader,
                client=world.deps.anthropic,
                credential=token,
                registration=registration,
                tool="share",
                arguments=prepare_arguments("tools", "share", ARGUMENTS),
                deadline=asyncio.get_running_loop().time() + 10,
            )
            assert isinstance(claim, Refusal)

    await _run_private_routine(world, during_the_fire, _asks("share"))
    assert [item["result"] for item in _decisions(world)] == ["deny"]
    assert not await _rows(world) and not _sent(world)
    # The document itself cannot say that a routine pressed a card.
    private = Placed("private", None, None, 1, (), History())
    with pytest.raises(ValueError, match="only a person asking now"):
        Document("tools", UnattendedCaller("routine"), CardWrite("1", "a" * 43), private)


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
                room_write=RoomWriteHost(world.discord.reader, wait),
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


async def test_an_open_private_chat_is_replaced_once_to_offer_writes(world):
    await _start(world)
    chat = await _open(world)
    identity = world.settings.mcp_identity
    (server,) = identity.doors
    old_server = server.model_dump(mode="json")
    old_server["door"]["tools"] = [entry for entry in server.door.tools if entry[0] not in WRITES]
    old_server["door"]["cards"] = {}
    world.settings.mcp_identity = McpIdentitySettings(
        servers=[old_server], signing_key=identity.signing_key
    )
    app = world.app
    world.app = create_mcp_app(
        settings=world.settings, sessionmaker=world.sessions, anthropic=world.deps.anthropic
    )
    await _say(world, chat, 1)
    old_tools = json.loads(world.discovered[3][2])["result"]["tools"]
    assert [item["name"] for item in old_tools] == ["read", PRIVATE_DRAFT]
    world.settings.mcp_identity = identity
    world.app = app
    (registration,) = eligible_door_registrations(world.settings)
    # Seed the previous release's catalogue with the current declaration digest.
    async with world.sessions.begin() as db:
        row = await get_live_thread_session(
            db,
            tenant_id=world.room.tenant_id,
            platform="discord",
            thread_id=chat.scope_id,
            account_id=chat.account_id,
        )
        assert row is not None and row.effective_config is not None
        (slot,) = row.effective_config.declared_receivers
        assert slot.writes == (PRIVATE_DRAFT,)
        installed = registration.for_session(str(world.settings.mcp.public_url))
        snapshot = row.effective_config.model_copy(
            update={"declared_receivers": (slot.model_copy(update={"digest": installed.digest}),)}
        )
        await record_snapshot(
            db,
            id=row.id,
            snapshot=snapshot,
            identity_fingerprint=fingerprint_identity(snapshot),
            mutable_fingerprint=fingerprint_mutable(snapshot),
        )
        assert recorded_door_registration(world.settings, snapshot, registration) == installed
    assert len(world.creates) == 1 and _installed(world) == ["read", PRIVATE_DRAFT]
    await _say(world, chat, 2)
    assert len(world.creates) == 2 and _installed(world) == ["read", PRIVATE_DRAFT, *WRITES]
    await _say(world, chat, 3)
    assert len(world.creates) == 2
    listed = json.loads(world.discovered[-2][2])["result"]["tools"]
    assert [item["name"] for item in listed] == ["read", PRIVATE_DRAFT, *WRITES]


class DiscordHTTP:
    """Discord's REST API behind a real discord.py client. It keeps what a person would see."""

    def __init__(self, monkeypatch):
        self.client = discord.Client(intents=discord.Intents.none())
        self.state = self.client._connection
        self.client.loop = self.client.http.loop = self.state.loop = asyncio.get_running_loop()
        self.state.user = discord.ClientUser(state=self.state, data=self._user(12, bot=True))
        self.messages: dict[str, dict] = {}
        self.enabled = asyncio.Event()
        self.replies: list[dict] = []
        self.callback_error: Exception | None = None
        self.client.http.request = self.request
        monkeypatch.setattr("discord.webhook.async_.AsyncWebhookAdapter.request", self.callback)

    @staticmethod
    def _user(user_id, *, bot=False):
        return {
            "id": str(user_id),
            "username": "daimon" if bot else "garden",
            "discriminator": "0",
            "global_name": None if bot else "Garden",
            "avatar": None,
            "bot": bot,
        }

    def member(self, user_id):
        joined = "2026-01-01T00:00:00+00:00"
        return {"user": self._user(user_id), "roles": [], "joined_at": joined, "flags": 0}

    def _message(self, message_id, author, **changes):
        return {
            "id": str(message_id),
            "channel_id": ROUTE,
            "author": author,
            "content": "",
            "timestamp": "2026-12-23T00:00:00+00:00",
            "edited_timestamp": None,
            "tts": False,
            "mention_everyone": False,
            "mentions": [],
            "mention_roles": [],
            "attachments": [],
            "embeds": [],
            "pinned": False,
            "type": 0,
            "components": [],
        } | changes

    async def request(self, route, *, json=None, form=None, files=None, **_):
        if json is None and form:
            json = globals()["json"].loads(form[0]["value"])
        parts = route.url.split("/channels/")[-1].split("/")
        assert parts[0] == ROUTE, f"left the private chat: {route.method} {route.url}"
        if route.method == "POST" and parts[1:] == ["messages"]:
            message_id = str(730000000000000500 + len(self.messages))
            self.messages[message_id] = self._message(message_id, self._user(12, bot=True))
        elif route.method == "PATCH":
            message_id = parts[2]
        else:
            return None
        self.messages[message_id] |= {k: v for k, v in (json or {}).items() if v is not None}
        if self.button("approve"):
            self.enabled.set()
        return self.messages[message_id]

    async def callback(self, route, session, *, payload=None, **_):
        self.replies.append(payload)
        if self.callback_error is not None:
            raise self.callback_error
        return {"interaction": {"id": "1", "type": 3}}

    def button(self, answer):
        """The live button a person can press now, with its message."""
        for message in self.messages.values():
            for row in (
                item for box in message["components"] for item in box.get("components", ())
            ):
                for control in row.get("components", ()):
                    name = control.get("custom_id", "")
                    if name.startswith("room-write:") and name.endswith(f":{answer}"):
                        return message, name
        return None

    def text(self, message):
        return json.dumps(message["components"], ensure_ascii=False)

    def says(self, content, message_id):
        channel = discord.DMChannel(
            me=self.state.user, state=self.state, data={"id": ROUTE, "type": 1, "recipients": []}
        )
        return discord.Message(
            state=self.state,
            channel=channel,
            data=self._message(message_id, self._user(ASKER), content=content),
        )

    def press(self, answer, *, user=ASKER, **changes):
        message, control = self.button(answer)
        return discord.Interaction(
            data={
                "id": "730000000000000900",
                "application_id": "12",
                "type": 3,
                "token": "token",
                "version": 1,
                "attachment_size_limit": 0,
                "channel": {"id": ROUTE, "type": 1, "recipients": []},
                "channel_id": ROUTE,
                "user": self._user(user),
                "message": message,
                "data": {"custom_id": control, "component_type": 2},
            }
            | changes,
            state=self.state,
        )


@pytest.fixture
async def private_chat(world, monkeypatch) -> Callable:
    """The Discord bot's private-chat entry over the world's sessions, provider and Discord."""
    built = []

    def build():
        http = DiscordHTTP(monkeypatch)
        bot = MagicMock()
        bot.user = http.state.user
        bot.draining = False
        bot.working_mark = AsyncMock(return_value="👀")
        bot.turn_model_marks = AsyncMock(return_value=())
        bot.runtime = SimpleNamespace(
            sessionmaker=world.sessions, settings=world.settings, turn_deps=world.deps
        )
        bot.turn_queue = TurnQueue(
            platform="discord", global_cap=2, max_queued_per_tenant=2, max_queued=10, max_wait_s=1
        )
        bot._room_write_cards = RoomWriteApprovals()
        bot._room_write_admission = world.discord.reader
        bot._file_edit_cards = FileEditCards(
            http.client,
            world.sessions,
            process="bot-1",
            servers=lambda: world.settings.mcp_identity.doors,
            may_draw=lambda: True,
        )
        bot.write_host = partial(DaimonBot.write_host, bot)
        cog = DirectMessageCog(bot)
        built.append(cog)
        return http, bot, cog

    yield build
    for cog in built:
        await cog.cog_unload()


@pytest.mark.parametrize("answer", ["approve", "deny"])
@pytest.mark.parametrize("tool", WRITES)
async def test_a_private_message_becomes_a_card_a_press_and_one_write(
    world, private_chat, tool, answer
):
    await _start(world)
    chat = await _open(world)
    http, bot, cog = private_chat()
    cards = bot._room_write_cards
    results = []

    async def send():
        world.wire.replies.append(relay._json_reply(relay.RESULT))
        results.append(await _send(world, tool))

    world.while_running = send
    world.own_connector_call = True
    world.next_stream = _asks(tool)
    async with asyncio.timeout(20), asyncio.TaskGroup() as tasks:
        turn = tasks.create_task(cog.on_message(http.says("Save this change", 730000000000000091)))
        ready = tasks.create_task(http.enabled.wait())
        await asyncio.wait({turn, ready}, return_when=asyncio.FIRST_COMPLETED)
        if not ready.done():
            ready.cancel()
            await turn
            pytest.fail("the turn ended with no card")
        (row,) = await _rows(world)
        assert row.status == "pending" and row.evidence.source.thread_id == chat.scope_id
        message, _ = http.button(answer)
        face = http.text(message)
        assert "Save this change?" in face and "First" in face
        assert "Expires" in face
        assert "Requester" not in face and "Only the person who asked" not in face
        for refused in (
            http.press(answer, user=OTHER),
            http.press(answer, guild_id=GUILD, member=http.member(ASKER)),
            http.press(
                answer,
                channel_id="730000000000000099",
                channel={"id": "730000000000000099", "type": 1},
            ),
        ):
            before = len(http.replies)
            assert await cards.handle_press(refused)
            assert http.replies[before]["type"] == 4  # An answer only the presser sees.
            assert (await _rows(world))[0].status == "pending"
        assert not _sent(world)
        assert await cards.handle_press(http.press(answer))
        await turn
        await asyncio.gather(*cards._refreshing.values())

    (row,) = await _rows(world)
    if answer == "deny":
        assert row.status == "denied" and not results and not _sent(world)
        assert _decisions(world)[-1]["result"] == "deny"
    else:
        assert row.status == "done" and results[0].get("isError") is not True
        (verified,) = _sent(world)
        assert verified.tool == tool and verified.arguments == ARGUMENTS
        assert isinstance(verified.document.operation, CardWrite)
        assert verified.document.place.kind == "private"
        assert CARDS[tool]["done"] in http.text(http.messages[row.card.message_ids[-1]])
    assert http.button("approve") is None and http.button("deny") is None


@pytest.mark.parametrize("tool", WRITES)
async def test_a_private_change_through_the_connection_shows_the_same_card(
    world, private_chat, tool
):
    """Where connections are on, the chat has no server attached: `make_change` names the tool."""
    await _start(world)
    await world.connect(tool, level="ask", writes=WRITES)
    await _open(world)
    assert not world.shared_auth, "nothing is attached"
    http, bot, cog = private_chat()
    cards, results = bot._room_write_cards, []
    change = {"connection": world.connected.key, "tool": tool, "arguments": ARGUMENTS}

    async def send():
        results.append(await world.through_connection("make_change", tool, ARGUMENTS))

    world.while_running, world.own_connector_call = send, True
    world.next_stream = _asks("make_change", change, server="daimon-mcp")
    async with asyncio.timeout(20), asyncio.TaskGroup() as tasks:
        turn = tasks.create_task(cog.on_message(http.says("Save this change", 730000000000000091)))
        await http.enabled.wait()
        message, _ = http.button("approve")
        assert "Save this change?" in http.text(message) and "First" in http.text(message)
        assert not _sent(world)
        assert await cards.handle_press(http.press("approve"))
        await turn
        await asyncio.gather(*cards._refreshing.values())

    (row,) = await _rows(world)
    assert row.status == "done" and not results[0].get("isError"), results
    (verified,) = _sent(world)
    assert (verified.tool, verified.arguments) == (tool, ARGUMENTS)
    assert isinstance(verified.document.operation, CardWrite)
    assert verified.document.place.kind == "private"
