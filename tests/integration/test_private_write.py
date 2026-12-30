"""Reads and changes of the company data server in a person's own private chat.

The agent has the server as a connection: it reads with `use_tool`, and `make_change` shows the
server's own card."""

from __future__ import annotations

import asyncio
import json
from collections.abc import Callable
from copy import deepcopy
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
from daimon.adapters.discord.press import LINE_ID
from daimon.adapters.discord.room_write_approval import RoomWriteApprovals
from daimon.adapters.scheduler.main import _build_fire
from daimon.core import door_issue
from daimon.core.audience_facts import RoomFacts
from daimon.core.authz import Subject
from daimon.core.caller_proof import (
    REFUSE_DISCORD_ACCESS_UNAVAILABLE,
    REFUSE_UNVERIFIED_COMPANY_EMAIL,
    CallerRefused,
)
from daimon.core.config import DirectMessagePolicy, McpIdentitySettings
from daimon.core.connections.agent_use import NOBODY, PRIVATE_ONLY, SPACES_UNREAD, UNKNOWN
from daimon.core.connections.calls import NOT_IN_THIS_PLACE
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
    same_installation,
)
from daimon.core.door_execution import (
    ExecutionRefused,
    identify_execution,
    identify_read,
    require_write_dispatch,
)
from daimon.core.door_registration import eligible_door_registrations
from daimon.core.door_selection import PRIVATE_DRAFT
from daimon.core.door_send import claim_write
from daimon.core.door_write_face import Refusal, ThreadApproval
from daimon.core.features.service import FeatureActor, change_feature
from daimon.core.features.snapshot import FeaturePlace
from daimon.core.membership import Membership
from daimon.core.routine_service import RoutineCaller, RoutineEnv, run_now
from daimon.core.scheduler import RoutineDispatcher, run_one_tick
from daimon.core.scope import DeploymentDefault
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
from daimon.core.stores.turn_origins import revoke_origin_read_stamp
from daimon.core.turn.approvals import RoomWriteHost
from daimon.core.turn.errors import AdmissionDenied
from daimon.core.turn.posture import ToolConfirmationResult
from daimon.core.turn.run import run_prepared_turn
from daimon.core.turn_origin import turn_origin
from daimon.core.turn_queue import TurnQueue
from daimon.testing.builders import admit_chat
from daimon.testing.factories import make_ledger_entry, make_tenant_config
from daimon.testing.hang_limit import hang_limit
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

from .test_signed_read import DRAFT_ARGUMENTS, World, _reported, _verified_dm_credential, relay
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
#: One that needs the person's own company email.
PERSONAL = "google_calendar_create"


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


async def _start(world: World, *, reads=("read",), cards=CARDS, file_edits=(), **levels):
    await world.start(
        dm=True,
        reads=(*reads, "report") if file_edits else reads,
        writes=(PRIVATE_DRAFT, *cards),
        cards=cards,
        file_edits=file_edits,
        management=True,
    )
    tenant_id = world.room.tenant_id
    async with world.sessions.begin() as db:
        tenant = await get_tenant(db, tenant_id)
        await make_tenant_config(db, tenant=tenant, agent_name="reader", environment_name="default")
        await make_ledger_entry(db, tenant=tenant, delta_usd=Decimal("100"))
        await set_dm_enabled(db, tenant_id=tenant_id, enabled=True)
        await _switch(db, tenant_id, "0", key="dm_debounce_seconds")
    await _set_spaces(world.room, {"member": _space()})
    await _tie_address(world.room)
    await world.connect(**levels)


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
        event_role_ids=(TEAM,),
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


def _change(world, tool, arguments=ARGUMENTS):
    return {"connection": world.connected.key, "tool": tool, "arguments": arguments}


def _asks(world, tool, arguments=ARGUMENTS, *, times=1):
    """The agent asks for one change, and the provider pauses on it. Again after each answer."""
    change = _change(world, tool, arguments)
    asks = [
        event
        for ask in ["ask", "again"][:times]
        for event in (
            make_mcp_tool_use(
                event_id=ask, name="make_change", mcp_server_name="daimon-mcp", input=change
            ),
            make_status_idle(
                event_id=f"p_{ask}", stop_reason=make_requires_action(event_ids=[ask])
            ),
        )
    ]
    return session_turn_sse(*asks, *_answers())


def _answers():
    return (
        make_agent_message(event_id="answer", text="Finished"),
        make_status_idle(event_id="end", stop_reason=make_end_turn()),
    )


async def _during_a_turn(world: World, chat, work, *, suffix=1):
    """Run `work` while the person's own private turn is live, as the agent's reads do."""
    world.while_routine_running, ended = _reported(work)
    world.next_stream = session_turn_sse(*_answers())
    await _say(world, chat, suffix)
    world.while_routine_running = None
    (error,) = ended
    if error is not None:
        raise error


async def _card_turn(
    world: World, discord, tool, arguments=ARGUMENTS, *,
    first=None, press="approve", shown=None, before_press=None, sent=None, suffix=1,
    times=1,
):  # fmt: skip
    """One message of the person: the agent does `first`, then asks for a change. They answer its
    card with `press`, and after a yes the agent does `sent`. Answers what the turn decided last."""
    http, bot, cog = discord
    cards, decided = bot._room_write_cards, len(_decisions(world))
    http.enabled.clear()
    works = [_reported(work) if work else (None, []) for work in (first, sent)]
    (world.while_routine_running, _), (world.while_running, _) = works
    world.own_connector_call = True
    world.next_stream = _asks(world, tool, arguments, times=times)
    message = http.says("Save this change", 730000000000000090 + suffix)
    async with hang_limit("the private write approval"), asyncio.TaskGroup() as tasks:
        turn = tasks.create_task(cog.on_message(message))
        ready = tasks.create_task((shown or http.enabled).wait())
        await asyncio.wait({turn, ready}, return_when=asyncio.FIRST_COMPLETED)
        if ready.done():
            if before_press is not None:
                await before_press()
            assert await cards.handle_press(http.press(press))
        ready.cancel()
        await turn
        await asyncio.gather(*cards._refreshing.values())
    world.while_routine_running = world.while_running = None
    for error in (error for _, ended in works for error in ended if error is not None):
        raise error
    decisions = _decisions(world)[decided:]
    assert len(decisions) == times
    return decisions[-1]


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


async def _send(world, tool, arguments=ARGUMENTS, *, by=None, app=None):
    """The agent's own call: `use_tool` for a read, `make_change` for the rest."""
    kinds = dict(world.settings.mcp_identity.doors[0].door.tools)
    by = by or ("use_tool" if kinds[tool] == "read" else "make_change")
    return await world.through_connection(by, tool, arguments, app=app)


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


@pytest.mark.parametrize("draft_level", ["full", "ask"])
async def test_a_chat_that_holds_private_writes_still_reads_and_drafts(world, draft_level):
    await _start(world, **{PRIVATE_DRAFT: draft_level})
    chat = await _open(world)
    results = []

    async def read_and_draft():
        results.append(await _send(world, "read", relay.CALL["params"]["arguments"]))
        results.append(await _send(world, PRIVATE_DRAFT, DRAFT_ARGUMENTS, by="use_tool"))

    await _during_a_turn(world, chat, read_and_draft)
    assert not world.shared_auth, "nothing is attached"
    read, draft = results
    assert not read.get("isError")
    # A draft runs with no press only where an admin gave it full access.
    assert bool(draft.get("isError")) is (draft_level == "ask"), draft
    drafted = [PRIVATE_DRAFT] if draft_level == "full" else []
    assert [call.tool for call in _sent(world)] == ["read", *drafted]
    assert len(world.creates) == 1 and not await _rows(world)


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
        for tool in ("read", "share"):
            assert (await _send(world, tool, {"question": "?"}))["isError"]
        assert not _sent(world)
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


async def _approve(world: World, discord, chat, tool, sent, *, suffix=1, arguments=ARGUMENTS):
    """Ask for a change, press its card, and run `sent`, all in one message of the person."""

    async def check():
        row = (await _rows(world))[-1]
        assert row.status == "pending" and json.loads(row.arguments) == arguments
        assert row.evidence.source.private and row.evidence.source.thread_id == chat.scope_id

    decision = await _card_turn(
        world, discord, tool, arguments, before_press=check, sent=sent, suffix=suffix
    )
    assert decision["result"] == "allow"


@pytest.mark.parametrize("sourced", [False, True], ids=["cold", "dm-me"])
@pytest.mark.parametrize("tool", WRITES)
async def test_an_approved_private_write_is_sent_once_with_a_private_document(
    world, private_chat, tool, sourced
):
    await _start(world)
    chat = await _open(world, sourced=sourced)
    results = []

    async def send():
        results.append(await _send(world, tool))

    await _approve(world, private_chat(), chat, tool, send)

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


async def _without_company_email(world):
    async with world.sessions.begin() as db:
        await db.execute(text("DELETE FROM account_external_ids WHERE kind = 'email'"))


@pytest.mark.parametrize("imported", [True, False], ids=["imported", "missing"])
async def test_a_personal_google_write_needs_a_company_email(world, private_chat, imported):
    await _start(world, cards=CARDS | {PERSONAL: _card(private=True)})
    if not imported:
        await _without_company_email(world)
    await _open(world)
    discord = private_chat()
    asked = await _card_turn(world, discord, PERSONAL)
    if imported:
        assert asked["result"] == "allow"
        return
    assert (asked["result"], asked["deny_message"]) == ("deny", REFUSE_UNVERIFIED_COMPANY_EMAIL)
    other = await _card_turn(world, discord, "revise", suffix=2)
    assert other["result"] == "allow", "other private writes ask for no company email"
    assert [row.tool for row in await _rows(world)] == ["revise"]


async def test_a_company_email_taken_away_after_the_press_sends_nothing(world, private_chat):
    await _start(world, cards={PERSONAL: _card(private=True)})
    chat = await _open(world)
    results = []

    async def lose_it_then_send():
        await _without_company_email(world)
        results.append(await _send(world, PERSONAL))

    await _approve(world, private_chat(), chat, PERSONAL, lose_it_then_send)
    assert results[0]["isError"] and not _sent(world)
    assert results[0]["content"][0]["text"] == REFUSE_UNVERIFIED_COMPANY_EMAIL


@pytest.mark.parametrize("after_send", ["same", "stop", "lost_email", "lookup_unavailable"])
async def test_a_second_claim_of_the_same_approval_sends_nothing(world, private_chat, after_send):
    await _start(world)
    chat = await _open(world)
    results = []

    def fail_lookup(_connection, _cursor, statement, *_):
        if "FROM write_proofs" in statement and "write_proofs.answered_at IS NOT NULL" in statement:
            raise OSError("database unavailable")

    async def send_twice():
        # At once, in two processes.
        apps = [world.app, world.new_app()]
        results.extend(await asyncio.gather(*(_send(world, "share", app=app) for app in apps)))
        if after_send in ("stop", "lookup_unavailable"):
            await _stop(world, chat)
        elif after_send == "lost_email":
            await _without_company_email(world)
        engine = world.sessions.kw["bind"].sync_engine
        if after_send == "lookup_unavailable":
            sql_event.listen(engine, "before_cursor_execute", fail_lookup)
        try:
            results.append(await _send(world, "share"))
        finally:
            if after_send == "lookup_unavailable":
                sql_event.remove(engine, "before_cursor_execute", fail_lookup)

    await _approve(world, private_chat(), chat, "share", send_twice)
    assert sum(result.get("isError") is not True for result in results) == 1
    expected = APPROVAL_UNAVAILABLE if after_send == "lookup_unavailable" else WRITE_ALREADY_DONE
    assert results[2]["content"][0]["text"] == expected
    assert len(_sent(world)) == 1 and len(await _rows(world)) == 1


async def test_changed_arguments_are_not_the_approved_write(world, private_chat):
    await _start(world)
    chat = await _open(world)
    results = []

    async def send_changed():
        results.append(await _send(world, "share", {"name": "Second"}))
        # Same arguments, another tool of the same receiver.
        results.append(await _send(world, "revise"))
        results.append((await _rows(world))[0].status)

    await _approve(world, private_chat(), chat, "share", send_changed)
    assert results[0]["isError"] and results[1]["isError"] and results[2] == "approved"
    # The unused approval does not outlive the turn as something that can be sent.
    assert (await _send(world, "share"))["isError"] and not _sent(world)


@pytest.mark.parametrize(
    ("change", "approved"),
    [("stop", False), ("stop", True), ("space", True), ("rule", True), ("expired", True)],
)
async def test_access_lost_before_send(world, private_chat, change, approved):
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
        await _approve(world, private_chat(), chat, "share", change_then_send)
    else:
        await _during_a_turn(world, chat, change_then_send)
    assert results[0]["isError"] and not _sent(world)
    expected = {
        "stop": APPROVAL_ENDED,
        "space": UNKNOWN,  # the connection went with its Space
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

    discord = http, bot, cog = private_chat()
    # Progress updates also check delivery and can quarantine the chat while
    # the provider is claiming the approval. Exercise that guard in the reply cases.
    world.monkeypatch.setattr(
        cog, "_turn_card", lambda *_args: AsyncMock(side_effect=lambda *_args: RecordingLifecycle())
    )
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

    async def before_press():
        (row,) = await _rows(world)
        assert row.status == "pending" and row.evidence.source.thread_id == chat.scope_id
        if when == "before_press":
            await revoke_access()

    async def claim():
        if when == "before_claim":
            await revoke_access()
        results.append(await _send(world, "share"))

    decision = await _card_turn(
        world, discord, "share", shown=waiting_for_press, before_press=before_press, sent=claim
    )
    (row,) = await _rows(world)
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
            for container in http.messages[row.card.message_ids[-1]]["components"]
            for item in container["components"]
            if item["type"] == 10
        )
        assert not results
    else:
        assert decision["result"] == "allow"
        (result,) = results
        assert result.get("isError") is True
        refusal = {
            "workspace_archived": REFUSE_WRITE_RETRY,
            # Nobody can say who is in the Space until the facts are read again.
            "source_narrow": SPACES_UNREAD,
            "source_facts_expired": SPACES_UNREAD,
            "source_outsider": SPACES_UNREAD,
            "lost_internal_role": SPACES_UNREAD,
            "foreign_home": NOBODY,
        }.get(change, approval_refusal_message(reply_refusal))
        assert result["content"] == [{"type": "text", "text": refusal}]
    assert not _sent(world)


async def test_a_passing_failure_says_to_try_again(world, private_chat, monkeypatch):
    await _start(world)
    chat = await _open(world)
    discord = private_chat()
    unavailable = CallerRefused("discord_access_unavailable", REFUSE_DISCORD_ACCESS_UNAVAILABLE)
    answers = []

    async def fail_then_send():
        with monkeypatch.context() as patch:
            patch.setattr(door_issue, "private_scope_in", AsyncMock(return_value=unavailable))
            answers.append(await _send(world, "share"))

    with monkeypatch.context() as patch:
        patch.setattr(door_issue, "private_scope_in", AsyncMock(return_value=unavailable))
        asked = await _card_turn(world, discord, "share")
    assert (asked["result"], asked["deny_message"]) == ("deny", REFUSE_WRITE_RETRY)
    await _approve(world, discord, chat, "share", fail_then_send, suffix=2)
    (sent,) = answers
    assert sent["isError"] and sent["content"][0]["text"] == REFUSE_WRITE_RETRY
    assert not _sent(world)


async def test_a_private_write_carries_every_space_of_the_person(world, private_chat):
    await _start(world)
    await _set_spaces(world.room, {name: _space() for name in ("member", "second")})
    chat = await _open(world)

    async def send():
        await _send(world, "share")

    await _approve(world, private_chat(), chat, "share", send)
    (verified,) = _sent(world)
    assert [space.name for space in verified.document.place.spaces] == ["member", "second"]


async def _run_private_routine(world: World, during_the_fire, stream):
    """Run the asker's own routine in their private chat. It has their yes for the connection,
    and `during_the_fire` runs inside it."""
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
        assert not (await _send(world, "read", relay.CALL["params"]["arguments"])).get("isError")
        world.wire.calls.clear()
        for tool in CARDS:
            for by in ("make_change", "use_tool"):
                refused = await _send(world, tool, by=by)
                assert refused["isError"]
                assert refused["content"][0]["text"] == NOT_IN_THIS_PLACE.format(name="tools")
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

    await _run_private_routine(world, during_the_fire, _asks(world, "share"))
    assert [item["result"] for item in _decisions(world)] == ["deny"]
    assert not await _rows(world) and not _sent(world)
    # The document itself cannot say that a routine pressed a card.
    private = Placed("private", None, None, 1, (), History())
    with pytest.raises(ValueError, match="only a person asking now"):
        Document("tools", UnattendedCaller("routine"), CardWrite("1", "a" * 43), private)


async def test_a_private_card_is_refused_in_a_room(world):
    await world.start(management=True, writes=WRITES, cards=CARDS)
    await world.connect()
    prepared = await world.bind()
    assert not world.shared_auth, "nothing is attached"
    issued = []

    async def wait(approval, _server, _stopped):
        issued.append(approval)
        return ToolConfirmationResult(allow=False, deny_message="Cancelled")

    async def run(tool):
        world.transport.state.stream_scripts[prepared.ma_session_id] = [_asks(world, tool)]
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
    assert refused["result"] == "deny"
    assert refused["deny_message"] == PRIVATE_ONLY
    assert len(issued) == 1 and [row.tool for row in await _rows(world)] == ["revise"]
    assert (await _send(world, "share"))["isError"] and not _sent(world)


async def test_an_open_private_chat_offers_a_change_the_server_gains(world, private_chat):
    """The same session goes on: what it may use is read at each call."""
    await _start(world)
    await _open(world)
    identity, app = world.settings.mcp_identity, world.app
    (server,) = identity.doors
    old_server = server.model_dump(mode="json")
    old_server["door"]["tools"] = [entry for entry in server.door.tools if entry[0] not in WRITES]
    old_server["door"]["cards"] = {}
    world.settings.mcp_identity = McpIdentitySettings(
        servers=[old_server], signing_key=identity.signing_key
    )
    world.app = world.new_app()
    await world.connect()
    discord = private_chat()
    assert (await _card_turn(world, discord, "share"))["result"] == "deny"
    assert not await _rows(world)

    world.settings.mcp_identity, world.app = identity, app
    await world.connect()
    assert (await _card_turn(world, discord, "share", suffix=2))["result"] == "allow"
    assert len(world.creates) == 1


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
        self.pressed: dict[str, dict] = {}
        self.lines: dict[str, str] = {}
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
        """An answer to a press, or the pressed message as it is now."""
        if route.path.endswith("/messages/@original"):
            message = self.pressed[route.webhook_token]
            if route.method == "PATCH":
                message |= {k: v for k, v in payload.items() if v is not None}
                parts = [part for box in message["components"] for part in box["components"]]
                [line] = [part["content"] for part in parts if part.get("id") == LINE_ID]
                self.lines[route.webhook_token] = line
            return message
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

    def press(self, answer, **changes):
        return self.press_on(*self.button(answer), **changes)

    def press_on(self, posted, control, *, user=ASKER, **changes):
        data = {
            "id": "730000000000000900",
            "application_id": "12",
            "type": 3,
            "token": f"token{len(self.pressed)}",
            "version": 1,
            "attachment_size_limit": 0,
            "channel": {"id": ROUTE, "type": 1, "recipients": []},
            "channel_id": ROUTE,
            "user": self._user(user),
            "message": posted,
            "data": {"custom_id": control, "component_type": 2},
        } | changes
        # A press that names another place or message is on that one, not on the card here.
        is_here = data["channel_id"] == ROUTE and data["message"] is posted
        self.pressed[data["token"]] = posted if is_here else deepcopy(data["message"])
        return discord.Interaction(data=data, state=self.state)

    def line(self, press):
        """What this press put under the words of the pressed message, if anything."""
        return self.lines.get(press.token)


@pytest.fixture
async def private_chat(world, monkeypatch, approval_card_work_budget) -> Callable:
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
            sessionmaker=world.sessions,
            settings=world.settings,
            turn_deps=world.deps,
            owner_key=1,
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
    discord = http, bot, _ = private_chat()
    results = []

    async def look_and_press_wrongly():
        (row,) = await _rows(world)
        assert row.status == "pending" and row.evidence.source.thread_id == chat.scope_id
        message, _ = http.button(answer)
        face = http.text(message)
        assert "Save this change?" in face and "First" in face
        assert "Expires" in face
        assert "Requester" not in face and "Only the person who asked" not in face
        elsewhere = {"id": "730000000000000099", "type": 1}
        for refused, in_place in (
            (http.press(answer, user=OTHER), True),
            (http.press(answer, guild_id=GUILD, member=http.member(ASKER)), False),
            (http.press(answer, channel_id=elsewhere["id"], channel=elsewhere), True),
        ):
            before = len(http.replies)
            assert await bot._room_write_cards.handle_press(refused)
            (reply,) = http.replies[before:]
            if in_place:  # The pressed message says why.
                assert reply["type"] == 6 and http.line(refused)
            else:
                assert reply["type"] == 4  # An answer only the presser sees.
            assert (await _rows(world))[0].status == "pending"
            assert http.button(answer), "the card still takes the right press"
        assert not _sent(world)

    async def send():
        results.append(await _send(world, tool))

    decision = await _card_turn(
        world, discord, tool, press=answer, before_press=look_and_press_wrongly, sent=send
    )
    assert not world.shared_auth, "nothing is attached"
    (row,) = await _rows(world)
    if answer == "deny":
        assert row.status == "denied" and not results and not _sent(world)
        assert decision["result"] == "deny"
    else:
        assert row.status == "done" and results[0].get("isError") is not True
        (verified,) = _sent(world)
        assert verified.tool == tool and verified.arguments == ARGUMENTS
        assert isinstance(verified.document.operation, CardWrite)
        assert verified.document.place.kind == "private"
        assert CARDS[tool]["done"] in http.text(http.messages[row.card.message_ids[-1]])
    assert http.button("approve") is None and http.button("deny") is None
