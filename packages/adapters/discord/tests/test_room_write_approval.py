"""Discord card lifecycle with the real proof store and a fake Discord transport."""

from __future__ import annotations

import asyncio
from dataclasses import replace
from datetime import datetime
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import uuid4

import discord
import pytest
from daimon.adapters.discord.room_write_approval import RoomWriteApprovals
from daimon.core.caller_proof import REFUSE_WRITE_NEEDS_PERSON
from daimon.core.config import DoorServer
from daimon.core.door_approval import run_id
from daimon.core.door_issue import IssuedApproval
from daimon.core.door_registration import registration_digest
from daimon.core.door_write_face import Facts, Requester, ThreadApproval, render_stored_approval
from daimon.core.stores import write_proofs as proofs
from daimon.core.stores.domain import ProofEvidence
from daimon.core.stores.host_call_cards import MAX_OPEN_PER_ORIGIN
from daimon.core.stores.mux_state import fixed_clock
from daimon.testing.factories import make_platform_principal
from sqlalchemy.ext.asyncio import async_sessionmaker

from packages.core.tests.factories.write_proofs import proof_evidence
from packages.core.tests.write_proof_support import Case, at, compare


def _text(view):
    return "\n".join(
        item.content for item in view.walk_children() if isinstance(item, discord.ui.TextDisplay)
    )


def _buttons(view):
    return [item for item in view.walk_children() if isinstance(item, discord.ui.Button)]


class DiscordTransport:
    def __init__(self):
        self.guild = SimpleNamespace(id=11)
        self.id = 22
        self.parent_id = 33
        self.sent = []
        self.edits = []
        self.enabled = asyncio.Event()
        self.before_enable_ack = None
        self.message = SimpleNamespace(id=44, edit=self.edit)

    async def send(self, *, view, allowed_mentions):
        assert allowed_mentions.to_dict()["parse"] == []
        assert view.to_components()[0]["type"] == 17
        self.sent.append(view)
        self.message = SimpleNamespace(id=43 + len(self.sent), edit=self.edit)
        return self.message

    async def edit(self, *, view, allowed_mentions):
        assert allowed_mentions.to_dict()["parse"] == []
        self.edits.append(view)
        if any(not button.disabled for button in _buttons(view)):
            if self.before_enable_ack is not None:
                await self.before_enable_ack(view)
            self.enabled.set()
        return self.message

    def click(self, button, *, user=55, thread=None, message=None):
        return SimpleNamespace(
            type=discord.InteractionType.component,
            guild_id=self.guild.id,
            channel_id=self.id if thread is None else thread,
            message=self.message if message is None else SimpleNamespace(id=message),
            user=SimpleNamespace(id=user),
            data={"custom_id": button.custom_id, "component_type": 2},
            response=SimpleNamespace(defer=AsyncMock(), send_message=AsyncMock()),
        )


@pytest.fixture
async def card_case(db_committing_engine, db_clean, request):
    server = DoorServer.model_validate(
        {
            "name": "sample",
            "url": "https://example.com/mcp",
            "issuer": "https://example.org",
            "audience": "sample",
            "workspaces": ["discord:11"],
            "agents": ["sample"],
            "channel_scoped": False,
            "door": {
                "tools": [["change", "write"]],
                "cards": {
                    "change": {
                        "question": "Save this change?",
                        "button": "Save change",
                        "done": "Change saved",
                        "fields": [["person.name", "Name"], ["person.n", "Number"]],
                        "private": False,
                    }
                },
            },
        }
    )
    sessions = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    async with sessions.begin() as db:
        principal = await make_platform_principal(db, platform="discord", external_id="55")
    evidence = proof_evidence(principal.id)
    evidence["source"].update(
        guild_id="11", parent_channel_id="33", thread_id="22", message_id="66"
    )
    evidence["attachment"]["registration_digest"] = registration_digest(server)
    subject = proofs.Subject(
        principal.account_id,
        "55",
        uuid4(),
        "sample",
        "change",
        ProofEvidence.model_validate(evidence),
    )
    case = Case(
        sessions, principal.tenant_id, run_id(principal.tenant_id, "11", "33", "22", "66"), subject
    )
    if mode := getattr(request, "param", None):
        args = (
            {"name": "a ``` b", "n": 1}
            if mode == "fence"
            else {"name": "a" * 2500, "n": "b" * 2500}
        )
        issue = replace(case.issue(), arguments={"person": args})
        row = (await case.commit(issue)).row
        assert row is not None
    else:
        row = await case.issue_row()
    approval = render_stored_approval(
        row,
        server=server,
        facts=Facts(Requester("55", "Garden"), "pending", int(row.expires_at.timestamp())),
    )
    assert isinstance(approval, ThreadApproval)
    return case, IssuedApproval(row, approval), server


class RunningCard:
    def __init__(self, card_case):
        self.case, self.issued, self.server = card_case
        self.transport = DiscordTransport()
        self.cards = RoomWriteApprovals()
        self.stopped = asyncio.Event()
        self.now: datetime = at(1)
        self.events = []
        self.ack = asyncio.Event()

    async def apply_live(self, build):
        event = build(compare)
        self.events.append(event)
        result = await self.case.commit(event, clock=fixed_clock(self.now))
        if isinstance(event, proofs.EnableAck):
            self.ack.set()
        return result

    async def run(self):
        return await self.cards.wait_for_answer(
            self.issued,
            server=self.server,
            thread=self.transport,
            sessions=self.case.factory,
            apply_live=self.apply_live,
            stopped=self.stopped,
            clock=lambda: self.now,
            db_clock=lambda db: fixed_clock(self.now)(db),
        )

    async def press(self, button, **route):
        press = self.transport.click(button, **route)
        assert await self.cards.handle_press(press)
        return press

    async def stored(self):
        return (await self.case.rows())[self.issued.row.id]


@pytest.mark.parametrize(
    ("answer_index", "state", "notice"), [(0, "approved", "Approved."), (1, "denied", "Cancelled")]
)
async def test_only_the_asker_can_answer_once(card_case, answer_index, state, notice):
    card = RunningCard(card_case)

    async with asyncio.timeout(4), asyncio.TaskGroup() as tasks:
        result = tasks.create_task(card.run())
        await card.ack.wait()
        assert all(button.disabled for button in _buttons(card.transport.sent[0]))
        enabled = _buttons(card.transport.edits[0])
        assert [button.label for button in enabled] == ["Save change", "Cancel"]
        assert '"item-a"' in _text(card.transport.edits[0])

        for route, expected in [
            ({"user": 56}, "Only the person who asked can answer this."),
            ({"thread": 23}, "This request has ended. Ask again."),
            ({"message": 45}, "This request has ended. Ask again."),
        ]:
            click = await card.press(enabled[0], **route)
            private = click.response.send_message.await_args.kwargs
            assert private["ephemeral"] is True
            assert expected in _text(private["view"])
            assert (await card.stored()).status == "pending"

        first = await card.press(enabled[answer_index])
        second = await card.press(enabled[1 - answer_index])
        first.response.defer.assert_awaited_once()
        second.response.defer.assert_awaited_once()

    assert (await card.stored()).status == state
    assert [type(event) for event in card.events] == [proofs.Post, proofs.EnableAck, proofs.Press]
    assert notice in _text(card.transport.edits[-1])
    assert not _buttons(card.transport.edits[-1])
    assert result.result().allow is (state == "approved")
    if state == "denied":
        reason = result.result().deny_message
        assert reason is not None and reason.startswith("The user denied ")
        assert (
            await card.case.commit(card.case.claim(), seconds=2)
        ).outcome is not proofs.Outcome.CLAIMED
    else:
        assert (
            await card.case.commit(card.case.claim(), seconds=2)
        ).outcome is proofs.Outcome.CLAIMED
        assert (
            await card.case.commit(card.case.claim(), seconds=3)
        ).outcome is not proofs.Outcome.CLAIMED


@pytest.mark.parametrize("end", ["stop", "expiry"])
async def test_turn_ends_with_the_stored_notice(card_case, end):
    card = RunningCard(card_case)

    async def end_on_enable(_view):
        if end == "stop":
            card.stopped.set()
        else:
            card.now = card.issued.row.expires_at

    card.transport.before_enable_ack = end_on_enable
    result = await card.run()
    assert not result.allow and result.deny_message is not None
    if end == "stop":
        assert result.deny_message == REFUSE_WRITE_NEEDS_PERSON
    else:
        assert result.deny_message.startswith("Nobody approved ")
    assert not any(isinstance(event, proofs.Press) for event in card.events)
    assert (await card.stored()).status == ("retired" if end == "stop" else "expired")
    notice = "This approval is no longer available." if end == "stop" else "Expired"
    assert notice in _text(card.transport.edits[-1])


@pytest.mark.parametrize("card_case", ["multipart"], indirect=True)
async def test_last_fragment_gets_controls_and_waits_for_enable_ack(card_case):
    card = RunningCard(card_case)

    async def press_as_enable_arrives(view):
        stored = await card.stored()
        assert stored.status == "pending" and stored.card.posted
        assert stored.card.message_ids == ("44", "45")
        click = await card.press(_buttons(view)[0])
        click.response.defer.assert_awaited_once()
        assert (await card.stored()).status == "pending"

    card.transport.before_enable_ack = press_as_enable_arrives
    result = await card.run()
    assert result.allow and result.on_card
    assert [type(event) for event in card.events] == [
        proofs.Post,
        proofs.Post,
        proofs.EnableAck,
        proofs.Press,
    ]
    first, last = card.transport.sent
    assert "a" * 2500 in _text(first) and not _buttons(first)
    assert "b" * 2500 in _text(last) and all(button.disabled for button in _buttons(last))
    assert "Approved." in _text(card.transport.edits[-1])


async def test_stop_after_approval_retires_the_unsent_answer(card_case):
    card = RunningCard(card_case)
    async with asyncio.timeout(4), asyncio.TaskGroup() as tasks:
        result = tasks.create_task(card.run())
        await card.ack.wait()
        await card.press(_buttons(card.transport.edits[0])[0])

    approval = result.result()
    assert approval.allow and approval.on_card and approval.retire_unsent is not None
    assert (await card.stored()).status == "approved"
    card.stopped.set()
    await approval.retire_unsent()
    assert (await card.stored()).status == "retired"
    assert "This approval is no longer available." in _text(card.transport.edits[-1])
    assert (
        await card.case.commit(card.case.claim(), seconds=2)
    ).outcome is not proofs.Outcome.CLAIMED


async def test_restarted_process_answers_privately_without_touching_the_row(card_case):
    card = RunningCard(card_case)
    async with asyncio.timeout(4), asyncio.TaskGroup() as tasks:
        tasks.create_task(card.run())
        await card.ack.wait()
        pending = await card.stored()
        click = card.transport.click(_buttons(card.transport.edits[0])[0])
        restarted = RoomWriteApprovals()
        assert await restarted.handle_press(click)
        response = click.response.send_message.await_args.kwargs
        assert response["ephemeral"] is True
        assert "This request has ended. Ask again." in _text(response["view"])
        assert await card.stored() == pending
        card.stopped.set()


@pytest.mark.parametrize("card_case", ["fence"], indirect=True)
async def test_unshowable_card_does_not_block_the_next_request(card_case):
    card = RunningCard(card_case)
    result = await card.run()
    assert not result.allow and result.deny_message == REFUSE_WRITE_NEEDS_PERSON
    assert not card.transport.sent and not card.events
    assert (await card.stored()).status == "retired"

    for index in range(MAX_OPEN_PER_ORIGIN - 1):
        await card.case.issue_row(f"other-{index}", seconds=40)
    next_ask = card.case.issue("next")
    assert (await card.case.commit(next_ask, seconds=1)).outcome is proofs.Outcome.ISSUED
