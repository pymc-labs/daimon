"""Discord card lifecycle with the real proof store and a fake Discord transport."""

from __future__ import annotations

import asyncio
import random
import re
import unicodedata
from dataclasses import replace
from datetime import datetime, timedelta
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import UUID, uuid4

import discord
import pytest
from daimon.adapters.discord.room_write_approval import (
    RoomWriteApprovals,
    _pages,
    _posted_request,
    _stored_notice,
    _view,
)
from daimon.core.caller_proof import REFUSE_WRITE_NEEDS_PERSON
from daimon.core.config import DoorServer
from daimon.core.door_approval import (
    APPROVAL_ACCESS_CHANGED,
    APPROVAL_EXPIRED,
    APPROVAL_UNAVAILABLE,
    REFUSE_WRITE_RETRY,
    WRITE_ALREADY_DONE,
    WRITE_CHECK_FIRST,
    run_id,
)
from daimon.core.door_arguments import prepare_arguments
from daimon.core.door_execution import ExecutionRefused
from daimon.core.door_issue import IssuedApproval, WriteAuthorityRefused
from daimon.core.door_registration import registration_digest
from daimon.core.door_teams import TEAM_LEFT, TEAM_LEFT_NOTICE
from daimon.core.door_write_face import (
    NO_UNDO,
    Card,
    Facts,
    Line,
    Notice,
    PrivateApproval,
    Quote,
    Refusal,
    ThreadApproval,
    render_stored_approval,
    render_write_face,
    write_notices,
)
from daimon.core.posted_controls.lifecycle import drain_card_edits, queue_card_edit
from daimon.core.stores import mux_state, turn_origins
from daimon.core.stores import write_proofs as proofs
from daimon.core.stores.access_policy import lock_policy_writes_exclusive
from daimon.core.stores.domain import ProofEvidence, Role
from daimon.core.stores.host_call_cards import MAX_OPEN_PER_ORIGIN
from daimon.core.stores.mux_state import fixed_clock
from daimon.core.turn.posture import PolicyApproval, tool_approval_may_wait
from daimon.testing.factories import bind_origin_to_lease, make_platform_principal
from daimon.testing.hang_limit import hang_limit
from daimon.testing.turn_fakes import FakeAnthropic, YieldEvent, run_turn_on_leg
from mux.contracts.ids import ChannelRef, ThreadRef
from mux.state.lease import Lease, Slot
from sqlalchemy import event as sql_event
from sqlalchemy import text
from sqlalchemy.ext.asyncio import async_sessionmaker
from structlog.testing import capture_logs

from packages.core.tests.factories.write_proofs import proof_evidence
from packages.core.tests.turn.conftest import make_end_turn, make_status_idle
from packages.core.tests.turn.test_driver_policy_approval import _confirmations, _script
from packages.core.tests.write_proof_support import LIVE, Case, at, compare, only, settlement


def _text(view):
    return "\n".join(
        item.content for item in view.walk_children() if isinstance(item, discord.ui.TextDisplay)
    )


def _texts(view):
    return [
        item.content for item in view.walk_children() if isinstance(item, discord.ui.TextDisplay)
    ]


def _copy(text):
    """Compare notice words when the same notice has different layout by place."""
    return " ".join(text.replace("**", "").split())


def _response():
    """What a press can call; it is answered once, after which the message is edited."""
    answered = []

    async def answer(*args, **kwargs):
        answered.append(True)

    return SimpleNamespace(
        is_done=lambda: bool(answered),
        defer=AsyncMock(side_effect=answer),
        send_message=AsyncMock(side_effect=answer),
        edit_message=AsyncMock(side_effect=answer),
    )


def _old_view(text, controls=()):
    """A card as it was posted when one text held the request, the warning and the outcome."""
    view = discord.ui.LayoutView(timeout=None)
    view.add_item(discord.ui.Container(discord.ui.TextDisplay(text), *controls))
    return view


def _buttons(view):
    return [item for item in view.walk_children() if isinstance(item, discord.ui.Button)]


class DiscordTransport:
    def __init__(self):
        self.guild = SimpleNamespace(id=11)
        self.id = 22
        self.parent_id = 33
        self.sent = []
        self.edits = []
        self.visible = {}
        self.reject_delete = False
        self.enabled = asyncio.Event()
        self.before_enable_ack = None
        self.before_send = None
        self.before_edit = None
        self.before_delete = None
        self.message = SimpleNamespace(id=44, edit=self.edit, content="")

    async def send(self, *, view, allowed_mentions):
        assert allowed_mentions.to_dict()["parse"] == []
        self.check_payload(view)
        if self.before_send is not None:
            await self.before_send(view)
        self.sent.append(view)
        message_id = 43 + len(self.sent)
        self.visible[message_id] = view

        async def edit(**kwargs):
            result = await self.edit(**kwargs)
            self.visible[message_id] = kwargs["view"]
            return result

        async def delete():
            if self.before_delete is not None:
                await self.before_delete(message_id)
            if self.reject_delete:
                raise discord.HTTPException(SimpleNamespace(status=403, reason="Forbidden"), None)
            del self.visible[message_id]

        self.message = SimpleNamespace(id=message_id, edit=edit, delete=delete, content="")
        return self.message

    async def edit(self, *, view, allowed_mentions):
        assert allowed_mentions.to_dict()["parse"] == []
        self.check_payload(view)
        if self.before_edit is not None:
            await self.before_edit(view)
        self.edits.append(view)
        if any(not button.disabled for button in _buttons(view)):
            if self.before_enable_ack is not None:
                await self.before_enable_ack(view)
            self.enabled.set()
        return self.message

    @staticmethod
    def check_payload(view):
        assert view.is_finished()
        assert view.to_components()[0]["type"] == 17
        assert len(_text(view).encode("utf-16-le")) // 2 <= 4000
        assert view.total_children_count <= 40
        for button in _buttons(view):
            assert 0 < len(button.custom_id) <= 100
            assert len(button.label.encode("utf-16-le")) // 2 <= 80

    def click(self, button, *, user=55, thread=None, message=None):
        return SimpleNamespace(
            type=discord.InteractionType.component,
            guild_id=self.guild.id,
            channel_id=self.id if thread is None else thread,
            message=self.message if message is None else SimpleNamespace(id=message, content=""),
            user=SimpleNamespace(id=user),
            data={"custom_id": button.custom_id, "component_type": 2},
            response=_response(),
        )


class PrivateTransport(DiscordTransport, discord.DMChannel):
    """A real DMChannel as the gateway builds it: no server and no known recipient."""

    guild = None

    def __init__(self):
        super().__init__()
        self.guild = None
        self.id = 33
        self.recipients = []

    def click(self, button, *, user=55, guild=None, channel=33, message=None):
        pressed = self.message if message is None else SimpleNamespace(id=message, content="")
        return SimpleNamespace(
            type=discord.InteractionType.component,
            guild_id=guild,
            channel_id=channel,
            message=pressed,
            user=SimpleNamespace(id=user),
            data={"custom_id": button.custom_id, "component_type": 2},
            response=_response(),
            original_response=AsyncMock(return_value=pressed),
            edit_original_response=AsyncMock(),
        )


@pytest.fixture
async def card_case(db_committing_engine, db_clean, request, approval_card_work_budget):
    # These card tests exercise the database outcome, not the live edit deadline.
    mode = getattr(request, "param", None)
    private = mode == "private"
    thread = "dm:chat" if private else "22"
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
                "titles": {"change": "Save a change"},
                "cards": {
                    "change": {
                        "question": "Save this change?",
                        "button": "Save change",
                        "done": "Change saved in the data server",
                        "fields": [
                            ["person.name", "Name"],
                            ["person.n", "Number"],
                            ["person.note", "Note"],
                        ],
                        "private": private,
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
        guild_id="11", parent_channel_id="33", thread_id=thread, message_id="66"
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
        sessions,
        principal.tenant_id,
        run_id(principal.tenant_id, "11", "33", thread, "66"),
        subject,
    )
    if mode not in (None, "private"):
        args = {
            "fence": {"name": "a ``` b", "n": 1},
            "multipart": {"name": "a" * 2500, "n": "b" * 2500},
            "largest": {"name": "a" * 7999 + "𐐀", "n": "b" * 3800},
            "single_long": {"name": "a" * 3500},
            "three_long": {"name": "a" * 3450, "n": "b" * 3450, "note": "c" * 3450},
        }[mode]
        issue = replace(case.issue(), arguments={"person": args})
        row = (await case.commit(issue)).row
        assert row is not None
    else:
        row = await case.issue_row()
    approval = render_stored_approval(
        row,
        server=server,
        facts=Facts("55", "pending", int(row.expires_at.timestamp())),
    )
    assert isinstance(approval, PrivateApproval if private else ThreadApproval)
    return case, IssuedApproval(row, approval), server


class RunningCard:
    def __init__(self, card_case):
        self.case, self.issued, self.server = card_case
        private = self.issued.row.evidence.source.private
        self.transport = PrivateTransport() if private else DiscordTransport()
        self.cards = RoomWriteApprovals(timeout_at=self.timeout_at)
        self.timer = None
        self.invalidate_on = None
        self.lose_lease_on = None
        self.after_press = None
        self.stopped = asyncio.Event()
        self.now: datetime = at(1)
        self.db_available = True
        self.db_failures = 0
        self.events = []
        self.ack = asyncio.Event()

    def timeout_at(self, deadline):
        self.timer = asyncio.timeout_at(deadline)
        return self.timer

    async def apply_live(self, build):
        event = build(compare)
        if isinstance(event, self.lose_lease_on or ()):
            raise ExecutionRefused("changed")
        if isinstance(event, self.invalidate_on or ()):
            event = build(only(LIVE, {self.issued.row.id: proofs.Unavailable.INVALIDATED}))
        self.events.append(event)
        result = await self.case.commit(event, clock=fixed_clock(self.now))
        if isinstance(event, proofs.Press) and self.after_press is not None:
            self.after_press()
        if isinstance(event, proofs.EnableAck):
            self.ack.set()
        return result

    async def db_clock(self, db):
        if not self.db_available or self.db_failures:
            self.db_failures = max(0, self.db_failures - 1)
            raise OSError("database unavailable")
        return await fixed_clock(self.now)(db)

    async def run(self):
        return await self.cards.wait_for_answer(
            self.issued,
            server=self.server,
            thread=self.transport,
            sessions=self.case.factory,
            apply_live=self.apply_live,
            stopped=self.stopped,
            db_clock=self.db_clock,
        )

    async def press(self, button, **route):
        press = self.transport.click(button, **route)
        assert await self.cards.handle_press(press)
        return press

    async def stored(self):
        return (await self.case.rows())[self.issued.row.id]


@pytest.mark.parametrize(
    "loss", ["before_send", "before_enable", "queued_enable", "before_delete", "before_retry"]
)
async def test_card_writes_stop_at_lease_loss(card_case, loss):
    card = RunningCard(card_case)
    held = loss != "before_send"
    card.cards = RoomWriteApprovals(
        may_edit=lambda: held,
        wait_for_edit_retry=lambda _: lose_lease(),
    )

    async def lose_lease():
        nonlocal held
        held = False

    original_apply = card.apply_live
    edit_attempts = []

    async def apply(build):
        event = build(compare)
        if isinstance(event, proofs.Post):
            if loss == "before_delete":
                await lose_lease()
                raise ExecutionRefused("changed")
            if loss == "before_retry":
                raise ExecutionRefused("changed")
            result = await original_apply(build)
            if loss == "before_enable":
                await lose_lease()
            return result
        return await original_apply(build)

    async def stop_if_enabled(_view):
        card.stopped.set()

    async def edit_if_held(_view):
        edit_attempts.append(held)
        raise OSError("Discord disconnected")

    card.apply_live = apply
    card.transport.before_enable_ack = stop_if_enabled
    if loss == "before_retry":
        card.transport.reject_delete = True
        card.transport.before_edit = edit_if_held
    async with hang_limit("approval card work"), asyncio.TaskGroup() as tasks:
        if loss == "queued_enable":
            release = asyncio.Event()
            blocker = queue_card_edit(
                release.wait(), card_key=("discord", 44), failure_errors=(), failed_event="blocked"
            )
            run = tasks.create_task(card.run())
            try:
                while not card.cards._waiters:
                    await asyncio.sleep(0)
                await lose_lease()
            finally:
                release.set()
                await blocker
            assert not (await run).allow
        else:
            assert not (await card.run()).allow
        assert await drain_card_edits(1) == 0
    assert len(card.transport.sent) == int(loss != "before_send")
    assert len(card.transport.visible) == len(card.transport.sent)
    assert not card.transport.edits
    assert edit_attempts == ([True] if loss == "before_retry" else [])
    assert not any(isinstance(event, proofs.EnableAck) for event in card.events)


@pytest.mark.parametrize(
    ("answer_index", "state", "notice"), [(0, "approved", "Approved."), (1, "denied", "Cancelled")]
)
async def test_only_the_asker_can_answer_once(card_case, answer_index, state, notice):
    card = RunningCard(card_case)
    card.issued = replace(card.issued, hold_until=at(60))

    async with hang_limit("approval card work"), asyncio.TaskGroup() as tasks:
        result = tasks.create_task(card.run())
        await card.ack.wait()
        assert all(button.disabled for button in _buttons(card.transport.sent[0]))
        enabled = _buttons(card.transport.edits[0])
        assert [button.label for button in enabled] == ["Save change", "Cancel"]
        opening = _texts(card.transport.edits[0])
        assert opening[:3] == [
            "### Save this change?",
            "**Name**\n\u2068item-a\u2069",
            "**Number**\n\u20681\u2069",
        ]
        assert (
            opening[-1]
            == f"-# Only <@55> can answer. Expires <t:{int(card.issued.row.expires_at.timestamp())}:R>"
        )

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

    stored = await card.stored()
    assert stored.status == state
    assert stored.expires_at == card.issued.row.expires_at
    assert [type(event) for event in card.events] == [
        proofs.Post,
        proofs.EnableAck,
        proofs.Press,
    ]
    ending = _texts(card.transport.edits[-1])
    assert ending[:-2] == opening[:-1]
    assert ending[-2] == "-# Asked by <@55>"
    assert ending[-1].startswith(f"**{notice}**")
    assert not _buttons(card.transport.edits[-1])
    assert result.result().allow is (state == "approved")
    if state == "denied":
        reason = result.result().deny_message
        assert reason is not None and reason.startswith('The user denied "Save a change";')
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


@pytest.mark.parametrize("card_case", [None, "private"], indirect=True)
@pytest.mark.parametrize(
    "answer",
    [
        "expired",
        "press_at_deadline",
        "denied",
        "approved",
        "first_refused",
        "authority_refused",
        "permission",
        "lease",
        "stop",
        "turn_end",
        "approval_expired",
    ],
)
async def test_approved_change_survives_the_other_card(card_case, answer):
    first = RunningCard(card_case)
    first.issued = replace(first.issued, hold_until=at(60))
    args = {"person": {"name": "item-b", "n": 2}}
    issue = replace(first.case.issue("second"), arguments=args)
    row = (await first.case.commit(issue, seconds=2)).row
    assert row is not None
    approval = render_stored_approval(
        row,
        server=first.server,
        facts=Facts("55", "pending", int(row.expires_at.timestamp())),
    )
    assert isinstance(approval, ThreadApproval | PrivateApproval)
    second = RunningCard(
        (first.case, IssuedApproval(row, approval, hold_until=at(60)), first.server)
    )
    second.now = at(3)

    provider = FakeAnthropic()
    _script(provider, ("first", "sample", "change"), ("second", "sample", "change"))
    provider.beta.sessions.events.stream_scripts.append(
        [YieldEvent(make_status_idle(event_id="ack", stop_reason=make_end_turn()))]
    )
    cards = {"first": first, "second": second}
    approved = asyncio.Event()
    approval_text = []
    second_approved = answer in ("approved", "first_refused", "authority_refused")

    async def record_approval(view):
        body = _text(view)
        if "Approved." in body:
            approval_text.append(body)
            approved.set()

    async def decide(call):
        return await cards[call.tool_use_id].run()

    first.transport.before_edit = record_approval
    original_apply = first.apply_live

    async def slow_first_recheck(build):
        if isinstance(build(compare), proofs.CheckApproved):
            if answer == "authority_refused":
                raise WriteAuthorityRefused("policy_denied")
            if second_approved:
                first.now = second.now = at(23)
            elif answer == "approval_expired":
                first.now = at(60)
        return await original_apply(build)

    first.apply_live = slow_first_recheck
    if answer == "press_at_deadline":
        apply_second = second.apply_live

        async def wait_for_timeout(build):
            event = build(compare)
            result = await apply_second(build)
            if isinstance(event, proofs.Press):
                assert result.row is not None and result.row.status == "approved"
                assert result.row.expires_at == at(60)
                second.now = row.expires_at
                assert second.timer is not None
                second.timer.reschedule(asyncio.get_running_loop().time() - 1)
                await asyncio.Future()
            return result

        second.apply_live = wait_for_timeout
    async with hang_limit("approval card work"), asyncio.TaskGroup() as tasks:
        turn = tasks.create_task(
            run_turn_on_leg(
                provider,
                user_message="Save both",
                tool_confirmation=PolicyApproval(decide),
                cancel=first.stopped,
                interrupt_timeout_s=0.05,
            )
        )
        await first.ack.wait()
        await second.ack.wait()
        await first.press(_buttons(first.transport.edits[0])[0])
        await approved.wait()
        assert _confirmations(provider) == []
        assert (await first.stored()).expires_at == at(60)
        assert (await second.stored()).expires_at == row.expires_at

        first.now = second.now = at(22 if answer == "expired" else 21)
        if second_approved:
            first.now = second.now = row.expires_at - timedelta(seconds=5)
        if answer == "stop":
            first.stopped.set()
        elif answer == "turn_end":
            turn.cancel()
        elif answer == "expired":
            assert second.timer is not None
            second.timer.reschedule(asyncio.get_running_loop().time() - 1)
        elif answer == "press_at_deadline":
            second.now = row.expires_at - timedelta(microseconds=1)
            await second.press(_buttons(second.transport.edits[0])[0])
        else:
            if answer in ("permission", "first_refused"):
                first.invalidate_on = proofs.CheckApproved
            if answer == "lease":
                first.lose_lease_on = proofs.CheckApproved
            await second.press(_buttons(second.transport.edits[0])[int(not second_approved)])

    if answer == "approval_expired":
        assert all(event["result"] == "deny" for event in _confirmations(provider))
        assert any(
            event.get("deny_message") == APPROVAL_EXPIRED for event in _confirmations(provider)
        )
        assert (await first.stored()).status == "expired"
        assert APPROVAL_EXPIRED in _copy(_text(first.transport.edits[-1]))
        return

    if answer in {"permission", "lease", "stop", "turn_end"}:
        assert all(event["result"] == "deny" for event in _confirmations(provider))
        assert (await first.stored()).status == "retired"
        assert "Nothing changed." in _text(first.transport.edits[-1])
        return

    assert turn.result().error is None
    if answer == "press_at_deadline":
        assert (
            await second.case.commit(second.case.claim(args), clock=fixed_clock(second.now))
        ).outcome is not proofs.Outcome.CLAIMED
        assert (await second.stored()).status == "retired"
        assert all("Approved." not in _text(view) for view in second.transport.edits)
        assert "Nothing changed." in _text(second.transport.edits[-1])
        assert any(
            event["tool_use_id"] == "second" and event.get("deny_message") == REFUSE_WRITE_RETRY
            for event in _confirmations(provider)
        )
    else:
        assert (await second.stored()).status == ("approved" if second_approved else answer)
    batches = [
        batch
        for _, batch in provider.beta.sessions.events.sent_events
        if any(event["type"] == "user.tool_confirmation" for event in batch)
    ]
    assert len(batches) == 1
    allowed = [event["tool_use_id"] for event in batches[0] if event["result"] == "allow"]
    expected = ["first"] if answer not in ("first_refused", "authority_refused") else []
    if second_approved:
        expected.append("second")
    assert allowed == expected
    if second_approved:
        second_row = await second.stored()
        assert second_row.answered_at == row.expires_at - timedelta(seconds=5)
        assert second_row.expires_at == at(60)
        assert "The change will start in a moment." in _text(second.transport.edits[-1])
        assert all(
            "It starts when every other request" not in _text(view)
            for view in second.transport.edits
        )
        assert (
            await second.case.commit(second.case.claim(args), clock=fixed_clock(second.now))
        ).outcome is proofs.Outcome.CLAIMED
    if answer == "authority_refused":
        assert (await first.stored()).status == "retired"
        assert APPROVAL_ACCESS_CHANGED in _copy(_text(first.transport.edits[-1]))
        assert any(
            event.get("deny_message") == APPROVAL_ACCESS_CHANGED
            for event in _confirmations(provider)
        )
        return
    if answer == "first_refused":
        assert (await first.stored()).status == "retired"
        assert "Nothing changed." in _text(first.transport.edits[-1])
        return
    claim = await first.case.commit(first.case.claim(), clock=fixed_clock(first.now))
    assert claim.outcome is proofs.Outcome.CLAIMED
    assert (await first.case.commit(first.case.claim(), clock=fixed_clock(first.now))).outcome is (
        proofs.Outcome.WAIT
    )
    assert "It starts when every other request is answered or expires." in approval_text[0]
    assert "The change will start in a moment." in approval_text[-1]


@pytest.mark.parametrize("end", ["stop", "expiry", "early_expiry"])
async def test_turn_ends_with_the_stored_notice(card_case, end, monkeypatch):
    card = RunningCard(card_case)
    tick = timedelta(milliseconds=20)
    sleeps = []
    real_sleep = asyncio.sleep

    async def sleep_and_advance_db(delay):
        if delay == tick.total_seconds():
            sleeps.append(delay)
            card.now += tick
            await real_sleep(0)
        else:
            await real_sleep(delay)

    if end == "early_expiry":
        monkeypatch.setattr(asyncio, "sleep", sleep_and_advance_db)
    async with hang_limit("approval card work"), asyncio.TaskGroup() as tasks:
        running = tasks.create_task(card.run())
        await card.ack.wait()
        if end == "stop":
            card.stopped.set()
        else:
            assert card.timer is not None
            card.now = card.issued.row.expires_at
            if end == "early_expiry":
                card.now -= tick
            card.timer.reschedule(asyncio.get_running_loop().time() - 1)
    result = running.result()
    assert sleeps == ([tick.total_seconds()] if end == "early_expiry" else [])
    assert not result.allow and result.deny_message is not None
    if end == "stop":
        assert result.deny_message == REFUSE_WRITE_NEEDS_PERSON
    else:
        assert result.deny_message.startswith('Nobody approved "Save a change" in time,')
    assert not any(isinstance(event, proofs.Press) for event in card.events)
    assert (await card.stored()).status == ("retired" if end == "stop" else "expired")
    notice = "Nothing changed." if end == "stop" else "Expired"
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
        proofs.BeforePost,
        proofs.Post,
        proofs.EnableAck,
        proofs.Press,
    ]
    first, last = card.transport.sent
    assert "a" * 2500 in _text(first) and not _buttons(first)
    assert "b" * 2500 in _text(last) and all(button.disabled for button in _buttons(last))
    assert "Approved." in _text(card.transport.edits[-1])


@pytest.mark.parametrize("interruption", [None, "stop", "failure"])
@pytest.mark.parametrize("card_case", ["multipart"], indirect=True)
async def test_pages_from_same_thread_are_posted_together(card_case, interruption):
    first = RunningCard(card_case)
    case = first.case.another_run()
    event = replace(case.issue(), arguments={"person": {"name": "x" * 2500, "n": "y" * 2500}})
    row = (await case.commit(event)).row
    face = render_stored_approval(row, server=first.server, facts=Facts("55", "pending", 1))
    second = RunningCard((case, IssuedApproval(row, face), first.server))
    second.cards = first.cards
    second.transport = first.transport
    sending_second_page = asyncio.Event()
    release = asyncio.Event()
    second_is_ready = asyncio.Event()

    class ObservedLock(asyncio.Lock):
        async def acquire(self):
            if self.locked():
                second_is_ready.set()
            return await super().acquire()

    lock = ObservedLock()
    first.cards._posting[first.transport.id] = lock

    async def hold_first_card(view):
        if "x" * 2500 in _text(view):
            second_is_ready.set()
        if "b" * 2500 in _text(view):
            sending_second_page.set()
            await release.wait()
            if interruption == "failure":
                raise discord.HTTPException(SimpleNamespace(status=503, reason="Unavailable"), None)

    first.transport.before_send = hold_first_card
    async with hang_limit("approval card work"), asyncio.TaskGroup() as tasks:
        first_task = tasks.create_task(first.run())
        await sending_second_page.wait()
        tasks.create_task(second.run())
        await second_is_ready.wait()
        assert len(first.transport.sent) == 1
        if interruption == "stop":
            first.stopped.set()
        else:
            release.set()
        await second.ack.wait()
        sent = [_text(view) for view in first.transport.sent]
        first_pages = 2 if interruption is None else 1
        assert ["Page 1 of 2" in page for page in sent] == (
            [True, False, True, False] if interruption is None else [True, True, False]
        )
        for approval, pages in ((first, sent[:first_pages]), (second, sent[first_pages:])):
            for number, page in enumerate(pages, start=1):
                assert page.startswith("### Save this change?\n")
                assert f"-# Request {approval.issued.row.id.hex[:8]}. Page {number} of 2" in page
                assert page.splitlines()[-1].startswith(
                    "-# Request " if number == 1 else "-# Only <@55>"
                )
        if interruption is None:
            await first.ack.wait()
            assert not first_task.done()
        first.stopped.set()
        second.stopped.set()


@pytest.mark.parametrize("status", [503, 429, "sdk429", 400, 401, 403, 404])
async def test_final_edit_retries_without_holding_the_turn(card_case, status):
    card = RunningCard(card_case)
    delays = asyncio.Queue()
    sleeps = []
    attempts = 0

    async def wait_for_edit_retry(delay):
        sleeps.append(delay)
        resume = asyncio.get_running_loop().create_future()
        delays.put_nowait(resume)
        await resume

    card.cards = RoomWriteApprovals(wait_for_edit_retry=wait_for_edit_retry)
    finished = asyncio.Event()
    retry_after = 1.75

    async def fail_final_edit(view):
        nonlocal attempts
        if _buttons(view):
            return
        attempts += 1
        if attempts < 3:
            if status == "sdk429":
                raise discord.RateLimited(retry_after)
            response = SimpleNamespace(
                status=status, reason="Test", headers={"Retry-After": str(retry_after)}
            )
            raise discord.HTTPException(response, None)
        finished.set()

    card.transport.before_edit = fail_final_edit
    async with hang_limit("approval card work"), asyncio.TaskGroup() as tasks:
        running = tasks.create_task(card.run())
        await card.ack.wait()
        card.stopped.set()
        assert not (await running).allow
        assert (await card.stored()).status == "retired"
        if status in (400, 401, 403, 404):
            assert attempts == 1 and sleeps == []
        else:
            for _ in range(2):
                (await delays.get()).set_result(None)
            await finished.wait()
            assert attempts == 3
            if status in (429, "sdk429"):
                assert sleeps == [retry_after, retry_after]
            else:
                assert 0 < sleeps[0] < sleeps[1]
            assert "Nothing changed." in _text(card.transport.edits[-1])
            assert not _buttons(card.transport.edits[-1])


@pytest.mark.parametrize("end", ["stop", "already_expired", "database_unavailable", "contended"])
async def test_retire_unsent_always_replaces_approved(
    card_case, end, db_committing_engine, monkeypatch
):
    card = RunningCard(card_case)
    async with hang_limit("approval card work"), asyncio.TaskGroup() as tasks:
        result = tasks.create_task(card.run())
        await card.ack.wait()
        await card.press(_buttons(card.transport.edits[0])[0])

    approval = result.result()
    assert approval.allow and approval.on_card and approval.retire_unsent is not None
    assert (await card.stored()).status == "approved"
    if end == "stop":
        card.stopped.set()
    elif end == "already_expired":
        await card.case.commit(proofs.Expire(card.issued.row.id), seconds=20)
        card.now = card.issued.row.expires_at
    elif end == "database_unavailable":
        card.db_available = False

    if end == "contended":
        # Hold the real PostgreSQL policy fence until the close first tries it.
        # Remove jitter so the retry is driven by the lock release alone.
        monkeypatch.setattr(random, "uniform", lambda *_args: 0)
        attempted = asyncio.Event()
        attempts = 0

        def observe(_conn, _cursor, statement, params, *_args):
            nonlocal attempts
            if "pg_try_advisory_xact_lock_shared" in statement and any(
                str(value).startswith("policy_writes:") for value in params
            ):
                attempts += 1
                attempted.set()

        engine = db_committing_engine.sync_engine
        sql_event.listen(engine, "after_cursor_execute", observe)
        try:
            async with (
                hang_limit("approval card work"),
                asyncio.TaskGroup() as tasks,
                card.case.factory.begin() as db,
            ):
                await lock_policy_writes_exclusive(db, tenant_id=card.issued.row.tenant_id)
                tasks.create_task(approval.retire_unsent())
                await attempted.wait()
            assert attempts >= 2
        finally:
            sql_event.remove(engine, "after_cursor_execute", observe)
    else:
        await approval.retire_unsent()

    text = _text(card.transport.edits[-1])
    assert "Approved." not in text
    if end == "database_unavailable":
        assert APPROVAL_UNAVAILABLE in _copy(text)
        assert (await card.stored()).status == "approved"
        card.cards.stop_refreshes()
        return
    assert (await card.stored()).status == ("expired" if end == "already_expired" else "retired")
    assert "Nothing changed." in text
    assert (
        await card.case.commit(card.case.claim(), seconds=21)
    ).outcome is not proofs.Outcome.CLAIMED


async def test_restarted_process_answers_privately_without_touching_the_row(card_case):
    card = RunningCard(card_case)
    async with hang_limit("approval card work"), asyncio.TaskGroup() as tasks:
        tasks.create_task(card.run())
        await card.ack.wait()
        pending = await card.stored()
        button = _buttons(card.transport.edits[0])[0]
        # Verify the SDK dispatches the component gateway event with no registered view.
        client = discord.Client(intents=discord.Intents.none())
        sdk = client._connection
        dispatched = []
        sdk.dispatch = lambda event, interaction: dispatched.append((event, interaction))
        sdk.parse_interaction_create(
            {
                "version": 1,
                "type": 3,
                "id": "123",
                "token": "test-token",
                "application_id": "71",
                "attachment_size_limit": 0,
                "data": {"component_type": 2, "custom_id": button.custom_id},
            }
        )
        ((event, interaction),) = dispatched
        assert event == "interaction" and interaction.data["custom_id"] == button.custom_id
        click = card.transport.click(button)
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


@pytest.mark.parametrize("failure", ["send", "edit", "enable_authority", "press_authority"])
async def test_failed_card_cannot_approve(card_case, failure):
    card = RunningCard(card_case)
    http_error = discord.HTTPException(SimpleNamespace(status=403, reason="Forbidden"), None)

    async def refuse(_view):
        raise http_error

    async def early_press(view):
        await card.press(_buttons(view)[0])

    async def press_during_cleanup(view):
        if _buttons(view):
            return
        enabled = _buttons(card.transport.edits[0])
        for user in (55, 56):
            click = await card.press(enabled[0], user=user)
            reply = click.response.send_message.await_args.kwargs
            assert reply["ephemeral"] is True
            assert "This request has ended. Ask again." in _text(reply["view"])

    if failure in ("enable_authority", "press_authority"):
        card.transport.before_edit = press_during_cleanup

    if failure == "send":
        card.transport.before_send = refuse
    elif failure == "edit":

        async def refuse_enable(view):
            if _buttons(view):
                await refuse(view)

        card.transport.before_edit = refuse_enable
    elif failure == "enable_authority":
        card.invalidate_on = proofs.EnableAck
        card.transport.before_enable_ack = early_press
    else:
        card.invalidate_on = proofs.Press
        card.transport.before_enable_ack = early_press

    async with hang_limit("approval card work"):
        result = await card.run()

    assert not result.allow
    assert (await card.stored()).status == "retired"
    assert sum(isinstance(event, proofs.Press) for event in card.events) == (
        1 if failure == "press_authority" else 0
    )
    if failure != "send":
        assert "Nothing changed." in _text(card.transport.edits[-1])
        assert not _buttons(card.transport.edits[-1])


@pytest.mark.parametrize("card_case", [None, "private"], indirect=True, ids=["room", "private"])
@pytest.mark.parametrize("callback_first", [True, False], ids=["callback-first", "watcher-first"])
async def test_stop_after_press_with_database_down_keeps_a_retirement_callback(
    card_case, callback_first
):
    card = RunningCard(card_case)
    ticks = asyncio.Queue()

    async def poll():
        tick = asyncio.get_running_loop().create_future()
        ticks.put_nowait(tick)
        await tick

    card.cards = RoomWriteApprovals(wait_for_poll=poll)

    def stop_after_commit():
        card.stopped.set()
        card.db_available = False

    card.after_press = stop_after_commit
    async with hang_limit("approval card work"), asyncio.TaskGroup() as tasks:
        running = tasks.create_task(card.run())
        await card.ack.wait()
        await card.press(_buttons(card.transport.edits[0])[0])

    result = running.result()
    assert not result.allow and result.deny_message == APPROVAL_UNAVAILABLE
    assert APPROVAL_UNAVAILABLE in _copy(_text(card.transport.edits[-1]))
    assert not any("Approved." in _text(view) for view in card.transport.edits)
    assert (await card.stored()).status == "approved"

    assert result.retire_unsent is not None
    async with hang_limit("approval card work"):
        tick = await ticks.get()
        (watcher,) = card.cards._refreshing.values()
        card.db_available = True
        if callback_first:
            await result.retire_unsent()
            assert (await card.stored()).status == "retired"
            assert "Nothing changed." in _text(card.transport.edits[-1])
        tick.set_result(None)
        await watcher
        if not callback_first:
            await result.retire_unsent()
    assert (await card.stored()).status == "retired"
    assert "Nothing changed." in _text(card.transport.edits[-1])


@pytest.mark.parametrize(
    "during", ["enable", "approved", "approved_outage", "approved_brief_outage"]
)
async def test_cancel_during_edit_retires_and_replaces_it(card_case, during):
    card = RunningCard(card_case)
    approved_edit = asyncio.Event()
    release_edit = asyncio.Event()
    database_recovered = asyncio.Event()
    card.cards = RoomWriteApprovals(wait_for_poll=database_recovered.wait)

    async def delay_approved(view):
        reached = bool(_buttons(view)) if during == "enable" else "Approved." in _text(view)
        if reached:
            approved_edit.set()
            await release_edit.wait()

    card.transport.before_edit = delay_approved
    async with hang_limit("approval card work"), asyncio.TaskGroup() as tasks:
        running = tasks.create_task(card.run())
        if during != "enable":
            await card.ack.wait()
            await card.press(_buttons(card.transport.edits[0])[0])
        await approved_edit.wait()
        assert (await card.stored()).status == ("pending" if during == "enable" else "approved")
        if during == "approved_outage":
            card.db_available = False
        elif during == "approved_brief_outage":
            card.db_failures = 1  # the cancellation isn't stored, and the next read works
        running.cancel()
        release_edit.set()

    assert running.cancelled()
    assert _buttons(card.transport.edits[0])
    if during in ("approved_outage", "approved_brief_outage"):
        assert (await card.stored()).status == "approved"
        assert APPROVAL_UNAVAILABLE in _copy(_text(card.transport.edits[-1]))
        card.db_available = True
        database_recovered.set()
        async with hang_limit("approval card work"):
            await asyncio.gather(*card.cards._refreshing.values())
    assert (await card.stored()).status == "retired"
    assert "Nothing changed." in _text(card.transport.edits[-1])
    assert not _buttons(card.transport.edits[-1])


@pytest.mark.parametrize("loss", ["before_press", "after_acknowledgement"])
async def test_gateway_lease_loss_drops_approval_press(card_case, loss):
    card = RunningCard(card_case)
    held = True
    card.cards = RoomWriteApprovals(may_edit=lambda: held)

    async def lose_lease():
        nonlocal held
        held = False

    async with hang_limit("approval card work"), asyncio.TaskGroup() as tasks:
        running = tasks.create_task(card.run())
        await card.ack.wait()
        click = card.transport.click(_buttons(card.transport.edits[0])[0])
        if loss == "before_press":
            await lose_lease()
        else:
            click.response.defer.side_effect = lose_lease
        assert await card.cards.handle_press(click)
        if loss == "before_press":
            # With no press delivered, the turn still waits for its stop signal.
            card.stopped.set()

    if loss == "before_press":
        click.response.defer.assert_not_awaited()
    else:
        click.response.defer.assert_awaited_once()
    click.response.send_message.assert_not_awaited()
    assert not running.result().allow
    assert not any(isinstance(event, proofs.Press) for event in card.events)


@pytest.mark.parametrize("card_case", ["multipart"], indirect=True)
async def test_second_send_failure_keeps_first_page(card_case):
    card = RunningCard(card_case)

    async def refuse_second(_view):
        if card.transport.sent:
            raise discord.HTTPException(SimpleNamespace(status=403, reason="Forbidden"), None)

    card.transport.before_send = refuse_second
    async with hang_limit("approval card work"):
        assert not (await card.run()).allow
    assert len(card.transport.sent) == 1
    assert _text(card.transport.edits[-1]).startswith(_text(card.transport.sent[0]))


@pytest.mark.parametrize(
    ("card_case", "position", "cleanup"),
    [
        ("multipart", 0, "delete"),
        ("three_long", 2, "delete"),
        ("three_long", 2, "edit"),
        ("three_long", 2, "retry and isolate"),
    ],
    indirect=["card_case"],
)
@pytest.mark.parametrize("refusal", ["returned", "raised"])
async def test_refused_page_removes_posted_details(card_case, position, cleanup, refusal):
    card = RunningCard(card_case)
    card.transport.reject_delete = cleanup != "delete"
    live = card.apply_live
    event_type = proofs.BeforePost if position else proofs.Post
    posted = position or 1
    retried = asyncio.Event()
    retry_delays = []

    async def apply_live(build):
        event = build(compare)
        if isinstance(event, event_type) and event.position == position:
            assert len(card.transport.visible) == posted
            if refusal == "raised":
                raise ExecutionRefused("changed")
            card.invalidate_on = event_type
        return await live(build)

    async def before_send(_view):
        assert len(card.transport.sent) < posted, "a page was shown after authority was lost"

    if cleanup == "retry and isolate":

        async def fail_one_delete(message_id):
            if message_id == 44:
                raise RuntimeError("unexpected failure")

        async def retry_edit(_view):
            if not retry_delays:
                raise discord.HTTPException(SimpleNamespace(status=503, reason="Unavailable"), None)
            retried.set()

        async def wait_for_edit_retry(delay):
            retry_delays.append(delay)

        card.cards = RoomWriteApprovals(wait_for_edit_retry=wait_for_edit_retry)
        card.transport.before_delete = fail_one_delete
        card.transport.before_edit = retry_edit

    card.apply_live = apply_live
    card.transport.before_send = before_send
    with capture_logs() as logs:
        async with hang_limit("approval card work"):
            assert not (await card.run()).allow
            if cleanup == "retry and isolate":
                await retried.wait()
    assert len(card.transport.sent) == posted
    assert (await card.stored()).status == "retired"
    if cleanup == "retry and isolate":
        assert retry_delays == [0.25]
        assert any(
            entry["event"] == "door.approval_page_cleanup_failed" and entry["message_id"] == 44
            for entry in logs
        )
        assert _text(card.transport.visible[45]) == "This request has ended. Ask again."
    elif cleanup == "edit":
        assert len(card.transport.visible) == posted
        for view in card.transport.visible.values():
            assert _text(view) == "This request has ended. Ask again."
            assert not _buttons(view)
    else:
        assert not card.transport.visible


@pytest.mark.parametrize(
    ("card_case", "values"),
    [
        ("largest", ("a" * 7999 + "𐐀", "b" * 3800)),
        ("single_long", ("a" * 3500,)),
        ("three_long", ("a" * 3450, "b" * 3450, "c" * 3450)),
    ],
    indirect=["card_case"],
    ids=["unicode_and_size_limit", "single_3500", "three_3450"],
)
async def test_long_field_preserves_every_character_in_discord_limits(card_case, values):
    card = RunningCard(card_case)

    async def press(view):
        await card.press(_buttons(view)[0])

    card.transport.before_enable_ack = press
    async with hang_limit("approval card work"):
        assert (await card.run()).allow
    assert "Name" in _text(card.transport.sent[0])
    assert '┃ "' + "a" * 100 in _text(card.transport.sent[0])
    fragments = [
        text.split("\u2069")[0]
        for view in card.transport.sent
        for text in _text(view).split("\u2068")[1:]
    ]
    for value in values:
        letter = value[0]
        copied = "".join(
            fragment
            for fragment in fragments
            if fragment.startswith(
                ('┃ "' + letter, letter, "𐐀") if letter == "a" else ('┃ "' + letter, letter)
            )
        )
        assert copied == '┃ "' + value + '"'
    assert 2 <= len(card.transport.sent) <= 6
    for view in card.transport.sent[:-1]:
        assert len(_text(view).encode("utf-16-le")) // 2 <= 3400


@pytest.mark.parametrize("card_case", ["private"], indirect=True)
async def test_a_card_tells_the_person_about_the_team_in_their_own_words(card_case):
    card = RunningCard(card_case)
    apply = card.apply_live

    async def apply_until_the_press(build):
        if isinstance(build(compare), proofs.Press):
            raise WriteAuthorityRefused("team_left")
        return await apply(build)

    card.apply_live = apply_until_the_press
    card.transport.before_enable_ack = lambda view: card.press(_buttons(view)[0])
    result = await card.run()

    assert not result.allow and result.deny_message == TEAM_LEFT
    shown = _text(card.transport.edits[-1])
    assert TEAM_LEFT_NOTICE in shown and "connected_teams" not in shown


@pytest.mark.parametrize("card_case", [None, "private"], indirect=True, ids=["room", "private"])
@pytest.mark.parametrize("saved", [False, True], ids=["unconfirmed", "done"])
@pytest.mark.parametrize("when", ["press", "recheck", "stop"])
async def test_a_twin_outcome_reaches_the_card_and_the_agent(card_case, saved, when):
    first = RunningCard(card_case)
    case = first.case
    row = (await case.commit(case.issue("second"), seconds=1)).row
    assert row is not None
    approval = render_stored_approval(
        row,
        server=first.server,
        facts=Facts("55", "pending", int(row.expires_at.timestamp())),
    )
    second = RunningCard((case, IssuedApproval(row, approval, hold_until=at(60)), first.server))
    first.now = second.now = at(3)
    first.transport.before_enable_ack = lambda view: first.press(_buttons(view)[0])
    assert (await first.run()).allow
    claimed = await case.claimed(seconds=4)
    assert claimed.id == first.issued.row.id

    async def settle_twin():
        outcome = proofs.Success("saved") if saved else proofs.WriteResolution.LOST
        await case.commit(settlement(claimed, outcome), seconds=5)
        second.now = at(6)

    token = tool_approval_may_wait.set(lambda: True)
    try:
        async with hang_limit("approval card work"), asyncio.TaskGroup() as tasks:
            running = tasks.create_task(second.run())
            await second.ack.wait()
            if when in ("press", "stop"):
                await settle_twin()
            else:
                second.now = at(4)
            if when == "stop":
                second.stopped.set()
            else:
                await second.press(_buttons(second.transport.edits[0])[0])
    finally:
        tool_approval_may_wait.reset(token)

    result = running.result()
    if when == "recheck":
        assert result.allow and result.recheck_before_send is not None
        await settle_twin()
        message = await result.recheck_before_send()
    else:
        assert not result.allow
        message = result.deny_message
    assert ("Already handled." if saved else "Check whether it was saved") in _text(
        second.transport.edits[-1]
    )
    assert message == (WRITE_ALREADY_DONE if saved else WRITE_CHECK_FIRST)


@pytest.mark.parametrize("card_case", [None, "private"], indirect=True, ids=["room", "private"])
@pytest.mark.parametrize(
    ("order", "outcome"),
    [
        ("stop", "unknown"),
        ("turn_end", "unknown"),
        ("lost_answer", "unknown"),
        ("sweep", "unknown"),
        ("expired", "unknown"),
        ("suppressed", "unknown"),
        ("before_sweep", "unknown"),
        ("lost_answer", "saved"),
        ("restart_pending", "saved"),
        ("lost_answer", "refused"),
        ("other_change", "unknown"),
        ("lookup_failed", "unknown"),
        ("deleted", "unknown"),
    ],
)
async def test_unsent_card_tracks_its_twin(card_case, order, outcome, monkeypatch):
    first = RunningCard(card_case)
    issue = first.case.issue("second", seconds=9 if order == "expired" else 20)
    if order in ("other_change", "lookup_failed"):
        issue = replace(issue, arguments={"person": {"name": "item-b", "n": 2}})
    created = -1 if order == "suppressed" else 1
    row = (await first.case.commit(issue, seconds=created)).row
    assert row is not None
    approval = render_stored_approval(
        row,
        server=first.server,
        facts=Facts("55", "pending", int(row.expires_at.timestamp())),
    )
    second = RunningCard((first.case, IssuedApproval(row, approval), first.server))
    second.transport = first.transport
    case = first.case

    ticks = {}
    changed = asyncio.Event()

    async def poll():
        tick = asyncio.get_running_loop().create_future()
        ticks[asyncio.current_task()] = tick
        changed.set()
        await tick

    async def refresh(cards):
        watches = set(cards._refreshing.values())
        for task in watches:
            task.add_done_callback(lambda _: changed.set())

        async def parked():
            while not all(task.done() or task in ticks for task in watches):
                changed.clear()
                await changed.wait()

        await parked()
        for task in watches & ticks.keys():
            ticks.pop(task).set_result(None)
        await parked()

    async def approve(card):
        card.now = at(3)
        card.transport.before_enable_ack = lambda view: card.press(_buttons(view)[0])
        decision = await card.run()
        assert decision.allow and decision.retire_unsent is not None
        return decision.retire_unsent

    second.cards = RoomWriteApprovals(wait_for_poll=poll, timeout_at=second.timeout_at)
    restarted = RoomWriteApprovals(
        wait_for_poll=poll, wait_for_edit_retry=lambda _: asyncio.sleep(0)
    )
    check = "Check whether it was saved before asking again."
    private = row.evidence.source.private
    unchanged = (
        "Nothing changed.\n\nAsk again if you still want this."
        if private
        else "**Nothing changed.**\nAsk again if you still want this."
    )
    handled = (
        "Already handled.\n\nThis request was not sent again."
        if private
        else "**Already handled.**\nThis request was not sent again."
    )
    try:
        async with hang_limit("approval card work"):
            await approve(first)
            deleted_snapshot = None
            if order == "restart_pending":
                await first.transport.send(
                    view=_view(
                        "Request" if private else ("### Request",),
                        asker=None if private else "55",
                        notice=approval.card.decision,
                        card=approval.card,
                        proof=row.id,
                    ),
                    allowed_mentions=discord.AllowedMentions.none(),
                )
                assert (
                    await case.commit(
                        proofs.Post(row.id, 0, "45", True, compare=compare), seconds=4
                    )
                ).outcome is proofs.Outcome.POSTED
            if order == "expired":

                async def expire(_view):
                    second.now = at(10)
                    second.timer.reschedule(asyncio.get_running_loop().time())

                second.transport.before_enable_ack = expire

            if order == "suppressed":
                retire_second = await approve(second)
                suppressed = await case.claimed(seconds=4)
                assert suppressed.id == row.id
                await case.commit(
                    settlement(suppressed, proofs.WriteResolution.SUPPRESSED), seconds=5
                )
            if order == "expired":
                assert not (await second.run()).allow
                assert (await second.stored()).status == "expired"
                # Poll past expiry before a claim that started earlier becomes visible.
                second.now = at(21)
                await refresh(second.cards)
                claimed = await case.claimed(seconds=19)
                assert claimed.id == first.issued.row.id
            else:
                if order not in ("suppressed", "restart_pending"):
                    retire_second = await approve(second)
                claimed = await case.claimed(seconds=6)
                assert claimed.id == first.issued.row.id
                if order == "stop":
                    second.stopped.set()
                if order in ("lost_answer", "other_change", "lookup_failed", "deleted"):
                    await case.commit(settlement(claimed, proofs.WriteResolution.LOST), seconds=7)
                if order == "lookup_failed":
                    fail_once = True
                    read = proofs.observe_card_proof

                    async def fail_for_unsent_card(db, *, proof, **kwargs):
                        nonlocal fail_once
                        if proof == row.id and fail_once:
                            fail_once = False
                            raise OSError("database unavailable")
                        return await read(db, proof=proof, **kwargs)

                    monkeypatch.setattr(proofs, "observe_card_proof", fail_for_unsent_card)
                second.now = at(8)
                if order == "deleted":
                    async with case.factory.begin() as db:
                        deleted_snapshot = await proofs.recent_posted_cards(
                            db, clock=second.db_clock
                        )
                        assert row.id in {candidate.id for candidate in deleted_snapshot}
                        await db.execute(
                            text("DELETE FROM write_proofs WHERE id = :id"), {"id": row.id}
                        )
                if order != "restart_pending":
                    await retire_second()
                if order == "deleted":
                    assert row.id not in await case.rows()

            live_initial = _text(first.transport.visible[45])
            first.now = at(37 if order in ("sweep", "before_sweep") else 22)
            if order == "sweep":
                assert await proofs.sweep(case.factory, clock=first.db_clock) == 0
            elif order in ("stop", "turn_end", "expired", "suppressed"):
                await case.commit(
                    settlement(claimed, proofs.WriteResolution.LOST), clock=first.db_clock
                )
            second.now = first.now
            await refresh(second.cards)
            live_unresolved = _text(first.transport.visible[45])
            author, original_views = SimpleNamespace(id=12), dict(first.transport.visible)
            messages = {
                message_id: SimpleNamespace(
                    id=message_id,
                    author=author,
                    components=[discord.Container(view.to_components()[0], None)],
                    edit=AsyncMock(),
                )
                for message_id, view in original_views.items()
            }
            channel = SimpleNamespace(fetch_message=AsyncMock(side_effect=messages.__getitem__))
            async with case.factory() as db:
                candidates = await proofs.recent_posted_cards(db, clock=first.db_clock)
            if order == "lookup_failed":
                # A finished card gets one failed startup read too.
                fail_once = True
            await restarted.reconcile_startup(
                deleted_snapshot if deleted_snapshot is not None else candidates,
                client=SimpleNamespace(
                    user=author, get_partial_messageable=lambda *_, **__: channel
                ),
                servers=(first.server,),
                sessions=case.factory,
                db_clock=first.db_clock,
            )

            def displayed(message_id):
                edit = messages[message_id].edit.await_args
                return _text(edit.kwargs["view"] if edit else original_views[message_id])

            if order == "restart_pending":
                assert displayed(45).endswith(check)
                assert (await second.stored()).status == "pending"
                await case.commit(settlement(claimed, proofs.Success("saved")), seconds=23)
                await refresh(restarted)
                assert displayed(45).endswith(handled)
                return
            assert displayed(44).endswith(check)
            if order == "deleted":
                assert _copy(live_initial).endswith(APPROVAL_UNAVAILABLE)
                messages[45].edit.assert_not_awaited()
                return
            if order == "lookup_failed":
                assert live_initial.endswith(check)
                assert live_unresolved.endswith(unchanged)
                assert [call.args[0] for call in channel.fetch_message.await_args_list].count(
                    45
                ) == 2
                assert displayed(45).endswith(unchanged)
                messages[45].edit.assert_not_awaited()
                return
            expected = unchanged if order == "other_change" else check
            assert live_unresolved.endswith(expected) and displayed(45).endswith(expected)
            if order == "expired":
                assert live_initial.endswith("Nothing changed. Ask again if you still want this.")
            elif order != "other_change":
                assert live_initial.endswith(check)
            if outcome != "unknown":
                resolution = (
                    proofs.Success("saved")
                    if outcome == "saved"
                    else proofs.WriteResolution.REFUSED
                )
                await case.commit(settlement(claimed, resolution), seconds=23)
                first.now = second.now = at(23)
                await refresh(second.cards)
                await refresh(restarted)
                expected = handled if outcome == "saved" else unchanged
                assert _text(first.transport.visible[45]).endswith(expected)
                assert displayed(45).endswith(expected)
    finally:
        tasks = [*second.cards._refreshing.values(), *restarted._refreshing.values()]
        second.cards.stop_refreshes()
        restarted.stop_refreshes()
        await asyncio.gather(*tasks, return_exceptions=True)


@pytest.mark.parametrize("state", ["done", "unknown_retirement"])
async def test_terminal_notice_uses_the_stored_outcome(card_case, state):
    _, issued, server = card_case
    assert issued.approval is not None
    row = issued.row.model_copy(
        update={
            "status": "done" if state == "done" else "retired",
            "claimed_at": at(1),
            "finished_at": at(2),
        }
    )
    notice = _stored_notice(row, server)
    texts = _texts(_view(("### Request",), asker="55", notice=notice, proof=row.id))
    assert texts[:2] == ["### Request", "-# Asked by <@55>"]
    text = texts[-1]
    if state == "done":
        assert text == f"**Change saved in the data server** at <t:{int(at(2).timestamp())}:F>"
    else:
        assert "**I couldn't confirm whether the change was saved.**" in text
        assert "Nothing changed." not in text


@pytest.mark.parametrize("card_case", ["private", None], indirect=True)
async def test_an_unanswered_card_says_so_in_a_private_chat_only(card_case):
    _, issued, server = card_case
    row = issued.row.model_copy(update={"status": "expired", "finished_at": at(2)})
    notice = _stored_notice(row, server)
    private = row.evidence.source.private
    assert (notice.lead == "Not answered in time.") is private
    assert (notice.lead == "Expired") is not private


async def _start_card_lease(card: RunningCard, *, ttl: int) -> Lease:
    row = card.issued.row
    source = row.evidence.source
    origin_id = UUID(row.evidence.execution.origin_id)
    slot = Slot(
        thread=ThreadRef(
            channel=ChannelRef(
                tenant_id=str(row.tenant_id), platform="discord", channel_id="lease-channel"
            ),
            thread_id=source.thread_id,
        ),
        account_id=str(row.account_id),
    )
    async with card.case.factory.begin() as db:
        lease = await mux_state.acquire_lease(
            db,
            slot,
            holder="worker",
            turn_id="first",
            clock=fixed_clock(at(0)),
            ttl=timedelta(seconds=ttl),
        )
        await turn_origins.create_origin(
            db,
            origin_id=origin_id,
            tenant_id=row.tenant_id,
            account_id=row.account_id,
            platform="discord",
            parent_channel_id=source.parent_channel_id,
            thread_id=source.thread_id,
            responder_ma_agent_id="agent",
            responder_name="Agent",
            configuration_target_ma_agent_id=None,
            configuration_target_name=None,
            role=Role.USER,
            expires_at=at(120),
            now=at(0),
            sender_foreign=False,
            shared_channel=False,
            platform_message_id=source.message_id,
        )
        await bind_origin_to_lease(db, origin_id=origin_id, holder=lease.holder, fence=lease.fence)
    return lease


@pytest.mark.parametrize("card_case", [None, "private"], indirect=True)
@pytest.mark.parametrize("loss", ["lease_expires", "new_turn", "origin_gone", "long_expired"])
async def test_restart_reconciles_held_card_beside_open_sibling(card_case, loss):
    card = RunningCard(card_case)
    row, approval = card.issued.row, card.issued.approval
    lease = await _start_card_lease(card, ttl=20)
    card.now = at(200 if loss == "long_expired" else 10)
    guild, place = proofs.press_route(row.evidence.source)
    await card.case.commit(proofs.Post(row.id, 0, "44", True, compare=compare), seconds=1)
    held = await card.case.commit(
        proofs.Press(
            row.id, "55", guild, place, "44", True, proofs.Answer.APPROVE, at(60), compare=compare
        ),
        seconds=2,
    )
    assert held.row is not None and held.row.expires_at == at(60)
    sibling = await card.case.issue_row("second", created=3)
    posted = await card.case.commit(
        proofs.Post(sibling.id, 0, "45", True, compare=compare), seconds=4
    )
    assert posted.row is not None

    def message(id, view):
        return SimpleNamespace(
            id=id,
            author=SimpleNamespace(id=12),
            components=[discord.Container(view.to_components()[0], None)],
            edit=AsyncMock(),
        )

    held_message = message(
        44,
        _view(
            "First request",
            notice=Notice(
                "Approved.", "It starts when every other request is answered or expires."
            ),
            proof=row.id,
        ),
    )
    open_message = message(
        45,
        _view(
            "Second request",
            notice=approval.card.decision,
            card=approval.card,
            proof=sibling.id,
            enabled=True,
        ),
    )
    ticks = asyncio.Queue()

    async def wait_for_poll():
        tick = asyncio.get_running_loop().create_future()
        ticks.put_nowait((asyncio.current_task(), tick))
        await tick

    restarted = RoomWriteApprovals(wait_for_poll=wait_for_poll)
    if loss == "new_turn":
        async with card.case.factory.begin() as db:
            await mux_state.release_lease(db, lease)
            await mux_state.acquire_lease(
                db,
                lease.slot,
                holder=lease.holder,
                turn_id="second",
                clock=card.db_clock,
                ttl=timedelta(seconds=90),
            )
    if loss == "origin_gone":
        async with card.case.factory.begin() as db:
            await turn_origins.delete_origin(db, origin_id=UUID(row.evidence.execution.origin_id))

    async with card.case.factory() as db:
        rows = await proofs.recent_posted_cards(db, clock=card.db_clock)
    assert [item.id for item in rows] == [sibling.id, row.id]

    try:
        await restarted.reconcile_startup(
            rows,
            client=SimpleNamespace(
                user=held_message.author,
                get_partial_messageable=lambda *_, **__: SimpleNamespace(
                    fetch_message=AsyncMock(side_effect={44: held_message, 45: open_message}.get)
                ),
            ),
            servers=(card.server,),
            sessions=card.case.factory,
            db_clock=card.db_clock,
        )
        if loss == "lease_expires":
            assert "couldn't confirm" in _text(open_message.edit.await_args.kwargs["view"])
            async with hang_limit("approval card work"):
                polling = dict([await ticks.get(), await ticks.get()])
                held_message.edit.assert_not_awaited()
                assert (await card.stored()).status == "approved"
                card.now = at(21)
                for proof_id in (row.id, sibling.id):
                    watch = restarted._refreshing[proof_id]
                    polling[watch].set_result(None)
                    await asyncio.shield(watch)
        assert "This request has ended." in _text(open_message.edit.await_args.kwargs["view"])
        assert (await card.stored()).status == ("expired" if loss == "long_expired" else "retired")
        assert "Nothing changed." in _text(held_message.edit.await_args.kwargs["view"])
    finally:
        watches = list(restarted._refreshing.values())
        restarted.stop_refreshes()
        await asyncio.gather(*watches, return_exceptions=True)


@pytest.mark.parametrize(
    ("state", "notice", "status"),
    [
        ("pending", "This request has ended.", "pending"),
        ("approved_claimed", "Change saved", "done"),
        ("approved_buttons", "Change saved", "done"),
        ("approved_expires", "Expired", "expired"),
        ("expired_at_start", "Expired", "expired"),
        ("claimed", "Change saved", "done"),
        ("claim_ages", "Change saved", "done"),
        ("stale_claim", "Change saved", "done"),
        ("unconfirmed", "Change saved", "done"),
        ("old_unconfirmed", "couldn't confirm", "unconfirmed"),
        ("settled_after_snapshot", "Change saved", "done"),
        ("already_closed", "Change saved in the data server", "done"),
        ("shutdown", "Approved.", "approved"),
        ("watch_timeout", "Approved.", "approved"),
    ],
)
async def test_startup_closes_recent_cards_from_stored_message_ids(
    card_case, state, notice, status, monkeypatch
):
    card = RunningCard(card_case)
    await _start_card_lease(card, ttl=120)
    row, approval = card.issued.row, card.issued.approval
    assert approval is not None
    [request] = _pages(approval.card, row.id)
    if state == "pending":
        await card.case.commit(proofs.Post(row.id, 0, "44", True, compare=compare), seconds=1)
        active_view = _view(
            request, asker="55", notice=approval.card.decision, card=approval.card, proof=row.id
        )
    else:
        card.transport.before_enable_ack = lambda view: card.press(_buttons(view)[0])
        async with hang_limit("approval card work"):
            assert (await card.run()).allow
        active_view = card.transport.edits[0 if state in ("approved_buttons", "claim_ages") else -1]
    claimed = None
    if state in (
        "claimed",
        "claim_ages",
        "stale_claim",
        "unconfirmed",
        "old_unconfirmed",
        "settled_after_snapshot",
        "already_closed",
    ):
        claimed = await card.case.claimed()
        if state in ("unconfirmed", "old_unconfirmed"):
            await card.case.commit(
                settlement(claimed, proofs.WriteResolution.LOST),
                seconds=92 if state == "old_unconfirmed" else 4,
            )
        if state == "already_closed":
            await card.case.commit(settlement(claimed, proofs.Success("saved")), seconds=5)
            active_view = _view(
                request,
                asker="55",
                notice=_stored_notice(await card.stored(), card.server),
                proof=row.id,
            )

    message = SimpleNamespace(
        id=44,
        author=SimpleNamespace(id=12),
        components=[discord.Container(active_view.to_components()[0], None)],
    )

    async def edit(*, view, allowed_mentions):
        DiscordTransport.check_payload(view)
        assert allowed_mentions.to_dict()["parse"] == []
        if status == "expired":
            assert (await card.stored()).status == "expired"
        message.components = [discord.Container(view.to_components()[0], None)]
        return message

    message.edit = AsyncMock(side_effect=edit)
    fetch = AsyncMock(return_value=message)
    channel = SimpleNamespace(fetch_message=fetch)
    client = SimpleNamespace(user=message.author, get_partial_messageable=lambda *_, **__: channel)
    ticks = asyncio.Queue()
    poller = None
    timer = None

    async def wait_for_poll():
        nonlocal poller
        poller = asyncio.current_task()
        tick = asyncio.get_running_loop().create_future()
        ticks.put_nowait(tick)
        await tick

    def timeout_at(deadline):
        nonlocal timer
        timer = asyncio.timeout_at(deadline)
        return timer

    restarted = RoomWriteApprovals(wait_for_poll=wait_for_poll, timeout_at=timeout_at)
    card.now = at(40 if state in ("stale_claim", "expired_at_start") else 10)
    if state == "old_unconfirmed":
        card.now = at(93)  # The claim is 90 seconds old. The loss is only one second old.
    read = AsyncMock(wraps=proofs.observe_card_proof)
    monkeypatch.setattr(proofs, "observe_card_proof", read)
    async with card.case.factory() as db:
        assert await proofs.recent_posted_cards(db, clock=fixed_clock(at(3601))) == []
        candidates = await proofs.recent_posted_cards(db, clock=card.db_clock)
    assert [row.id for row in candidates] == [row.id]

    if state == "settled_after_snapshot":

        async def settle_before_returning_message(_message_id):
            assert claimed is not None
            await card.case.commit(settlement(claimed, proofs.Success("saved")), seconds=5)
            return message

        fetch.side_effect = settle_before_returning_message

    server = card.server
    if state == "already_closed":
        server = server.model_copy(update={"agents": (*server.agents, "another")})

    async def recover():
        await restarted.reconcile_startup(
            candidates,
            client=client,
            servers=(server,),
            sessions=card.case.factory,
            db_clock=card.db_clock,
        )

    def displayed():
        (container,) = message.components
        assert all(isinstance(item, discord.TextDisplay) for item in container.children)
        return "\n".join(item.content for item in container.children)

    await recover()
    fetch.assert_awaited_once_with(44)
    fetch.side_effect = None
    if state == "old_unconfirmed":
        assert not restarted._refreshing
    if state in ("approved_buttons", "claim_ages"):
        message.edit.assert_awaited_once()
        expected = "Approved." if state == "approved_buttons" else "Making the change…"
        assert expected in displayed()
    async with hang_limit("approval card work"):
        if state in (
            "approved_claimed",
            "approved_buttons",
            "approved_expires",
            "shutdown",
            "watch_timeout",
        ):
            tick = await ticks.get()
            if state != "approved_buttons":
                message.edit.assert_not_awaited()
            assert (await card.stored()).status == "approved"
            if state in ("approved_claimed", "approved_buttons"):
                claimed = await card.case.claimed(seconds=11)
                tick.set_result(None)
                tick = await ticks.get()
                assert message.edit.await_count == int(state == "approved_buttons")
                await card.case.commit(settlement(claimed, proofs.Success("saved")), seconds=12)
                tick.set_result(None)
            elif state == "approved_expires":
                card.now = row.expires_at
                tick.set_result(None)
            elif state == "shutdown":
                # Stop startup and live watchers while their reads are blocked.
                entered = []
                reads_blocked = asyncio.Event()
                hold = asyncio.Event()

                async def hold_read(_db, *, proof, **_kwargs):
                    entered.append(proof)
                    if len(entered) == 6:
                        reads_blocked.set()
                    await hold.wait()

                read.side_effect = hold_read
                approved = await card.stored()
                for startup in (True, True, True, True, True, False):
                    restarted._start_settlement_refresh(
                        proofs.CardObservation(
                            approved.model_copy(update={"id": uuid4()}),
                            card.now,
                            twin_watch_at=approved.expires_at,
                        ),
                        sessions=card.case.factory,
                        show=AsyncMock(),
                        startup=startup,
                        db_clock=card.db_clock,
                    )
                other_ticks = [await ticks.get() for _ in range(6)]
                for resume in (tick, *other_ticks):
                    resume.set_result(None)
                await reads_blocked.wait()
                assert len(entered) == 6
                watches = set(restarted._refreshing.values())
                assert len(watches) == 7
                restarted.stop_refreshes()
                outcomes = await asyncio.gather(*watches, return_exceptions=True)
                assert all(isinstance(outcome, asyncio.CancelledError) for outcome in outcomes)
            else:
                assert timer is not None
                timer.reschedule(asyncio.get_running_loop().time() - 1)
        elif state in ("claimed", "claim_ages", "stale_claim", "unconfirmed"):
            tick = await ticks.get()
            if state in ("stale_claim", "unconfirmed"):
                assert "couldn't confirm" in displayed()
            elif state != "claim_ages":
                message.edit.assert_not_awaited()
            if state == "claim_ages":
                read.reset_mock()
                card.now = at(33)
                tick.set_result(None)
                tick = await ticks.get()
                assert "couldn't confirm" in displayed()
                assert (await card.stored()).status == "claimed"
                read.assert_awaited_once()
            assert claimed is not None
            await card.case.commit(settlement(claimed, proofs.Success("saved")), seconds=41)
            tick.set_result(None)

        if poller is not None:
            result = (await asyncio.gather(poller, return_exceptions=True))[0]
            if state == "shutdown":
                assert isinstance(result, asyncio.CancelledError)
            elif state == "watch_timeout":
                assert isinstance(result, TimeoutError)
            else:
                assert result is None

    assert displayed().startswith("\n".join(request) + "\n-# Asked by <@55>")
    assert notice in _copy(displayed())
    if state in ("approved_expires", "expired_at_start"):
        assert APPROVAL_EXPIRED in _copy(displayed())
    assert "Only the person who asked" not in displayed()
    assert (await card.stored()).status == status
    edits = message.edit.await_count
    if state not in ("shutdown", "watch_timeout"):
        await recover()
        assert message.edit.await_count == edits
    if state == "already_closed":
        message.edit.assert_not_awaited()


async def test_settlement_refresh_survives_disconnect_and_overlapping_retirement(
    card_case, db_committing_engine
):
    card = RunningCard(card_case)
    ticks = asyncio.Queue()
    pollers = set()

    async def wait_for_poll():
        pollers.add(asyncio.current_task())
        tick = asyncio.get_running_loop().create_future()
        ticks.put_nowait(tick)
        await tick

    card.cards = RoomWriteApprovals(wait_for_poll=wait_for_poll)
    card.transport.before_enable_ack = lambda view: card.press(_buttons(view)[0])
    async with hang_limit("approval card work"):
        approval = await card.run()
        assert approval.allow and approval.retire_unsent is not None
        claimed = await card.case.claimed()
        card.now = at(4)
        editing, release = asyncio.Event(), asyncio.Event()

        async def hold_first_notice(_view):
            editing.set()
            await release.wait()

        card.transport.before_edit = hold_first_notice
        async with asyncio.TaskGroup() as tasks:
            tasks.create_task(approval.retire_unsent())
            await editing.wait()
            tasks.create_task(approval.retire_unsent())
            release.set()

        failed = asyncio.Event()

        def disconnect(_connection, _cursor, statement, *_):
            if "FROM write_proofs" in statement and not failed.is_set():
                failed.set()
                raise OSError("database unavailable")

        engine = db_committing_engine.sync_engine
        sql_event.listen(engine, "before_cursor_execute", disconnect)
        try:
            (await ticks.get()).set_result(None)
            await failed.wait()
            next_tick = await ticks.get()
        finally:
            sql_event.remove(engine, "before_cursor_execute", disconnect)

        await card.case.commit(settlement(claimed, proofs.Success("saved")), seconds=5)
        next_tick.set_result(None)
        await asyncio.gather(*pollers)
    assert len(pollers) == 1
    assert "Change saved" in _text(card.transport.edits[-1])


@pytest.mark.parametrize(
    ("card_case", "transport"),
    [("private", DiscordTransport), (None, PrivateTransport)],
    indirect=["card_case"],
)
async def test_card_is_not_posted_in_the_other_kind_of_place(card_case, transport):
    card = RunningCard(card_case)
    card.transport = transport()
    assert not (await card.run()).allow
    assert not card.transport.sent and (await card.stored()).status == "pending"


@pytest.mark.parametrize("card_case", ["private"], indirect=True)
@pytest.mark.parametrize(("answer_index", "state"), [(0, "approved"), (1, "denied")])
async def test_private_card_is_answered_from_its_own_channel(card_case, answer_index, state):
    card = RunningCard(card_case)
    ended = "This request has ended. Ask again."

    async with hang_limit("approval card work"), asyncio.TaskGroup() as tasks:
        result = tasks.create_task(card.run())
        await card.ack.wait()
        [opening] = _texts(card.transport.edits[0])
        assert opening.startswith('**Save this change?**\nName\n```\n\u2068┃ "item-a"\u2069')
        assert opening.endswith(f"\n\nExpires <t:{int(card.issued.row.expires_at.timestamp())}:R>")
        enabled = _buttons(card.transport.edits[0])
        for route, expected in [
            ({"user": 56}, "Only the person who asked can answer this."),
            ({"channel": 34}, ended),
            ({"message": 45}, ended),
            # A server id, even the authorizing one, does not belong on a private press.
            ({"guild": 11}, ended),
        ]:
            click = await card.press(enabled[0], **route)
            if "guild" in route:
                refusal = click.response.send_message.await_args.kwargs
                assert refusal["ephemeral"] is True and expected in _text(refusal["view"])
            else:  # in a private chat the refusal is a line on the pressed message
                assert expected in click.edit_original_response.await_args.kwargs["content"]
            assert (await card.stored()).status == "pending"
        click = await card.press(enabled[answer_index])
        click.response.defer.assert_awaited_once()

    assert (await card.stored()).status == state
    assert result.result().allow is (state == "approved")
    press = card.events[-1]
    assert (press.guild, press.thread) == (None, "33")
    assert not _buttons(card.transport.edits[-1])


@pytest.mark.parametrize("card_case", ["private"], indirect=True)
async def test_startup_closes_an_open_private_card(card_case):
    card = RunningCard(card_case)
    row, approval = card.issued.row, card.issued.approval
    await card.case.commit(proofs.Post(row.id, 0, "44", True, compare=compare), seconds=1)
    active = _view(
        "Request", notice=approval.card.decision, card=approval.card, proof=row.id, enabled=True
    )
    message = SimpleNamespace(
        id=44,
        author=SimpleNamespace(id=12),
        components=[discord.Container(active.to_components()[0], None)],
        edit=AsyncMock(),
    )
    places = []

    def place(channel_id, *, guild_id):
        places.append((channel_id, guild_id))
        return SimpleNamespace(fetch_message=AsyncMock(return_value=message))

    restarted = RoomWriteApprovals()
    await restarted.reconcile_startup(
        [await card.stored()],
        client=SimpleNamespace(user=message.author, get_partial_messageable=place),
        servers=(card.server,),
        sessions=card.case.factory,
        db_clock=card.db_clock,
    )
    assert places == [(33, None)]
    message.edit.assert_awaited_once()
    view = message.edit.await_args.kwargs["view"]
    assert "This request has ended." in _text(view) and not _buttons(view)
    click = card.transport.click(_buttons(active)[0])
    assert await restarted.handle_press(click)
    edit = click.edit_original_response.await_args.kwargs
    assert "This request has ended. Ask again." in edit["content"] and edit["view"] is None
    assert (await card.stored()).status == "pending"


async def test_public_card_shows_a_heading_and_the_stored_requester_tag(card_case):
    card = RunningCard(card_case)
    async with hang_limit("approval card work"), asyncio.TaskGroup() as tasks:
        tasks.create_task(card.run())
        await card.ack.wait()
        view = card.transport.edits[-1]
        texts = [
            item.content
            for item in view.walk_children()
            if isinstance(item, discord.ui.TextDisplay)
        ]
        await card.press(_buttons(view)[1])
    assert texts[0].startswith("### ")
    assert any(text.startswith("-# Only <@55> can answer. Expires <t:") for text in texts)


_LABELS = {"name": "Name", "before": "Before: now", "tags[]": "Tag {n}", "note": "Note"}
_PROOF = UUID("12345678123456781234567812345678")
_TITLE = "### Save this change?"
#: What Discord can format or link: the rules in its published Android parser
#: (discord/SimpleAST), simple-markdown's lists and links, and the message formats it documents.
_FORMATTED = re.compile(
    r"\*|_|~~|\|\||`|\\|<|>|\[|\]|@|#|:|/|=|^\s*(?:[-+]|\d+[.)])(?:\s|$)|\w\.\w|\n",
)


def _face(arguments, *, irreversible=True):
    server = DoorServer.model_validate(
        {
            "name": "sample",
            "url": "https://example.com/mcp",
            "issuer": "https://example.org",
            "audience": "sample",
            "workspaces": ["discord:11"],
            "door": {
                "tools": [["change", "write"]],
                "cannot_undo": ["change"] if irreversible else [],
                "cards": {
                    "change": {
                        "question": "Save this change?",
                        "button": "Save change",
                        "done": "Saved",
                        "fields": list(_LABELS.items()),
                        "private": False,
                    }
                },
            },
        }
    )
    return render_write_face(
        server=server,
        tool="change",
        arguments=prepare_arguments("sample", "change", arguments).ordered,
        facts=Facts("55", "pending", 100),
    )


def _drawn(arguments, *, irreversible=True):
    card = _face(arguments, irreversible=irreversible)
    assert isinstance(card, Card)
    return _pages(card, _PROOF)


def _refuses(arguments, *, irreversible=True):
    """Refused before it is recorded, by the card, or by the drawing."""
    try:
        card = _face(arguments, irreversible=irreversible)
        return isinstance(card, Refusal) or not _pages(card, _PROOF)
    except ValueError:
        return True


def _plain(shown):
    return f"\u2068{shown}\u2069"


def _box(shown):
    return "```\n" + "\n".join(f"\u2068┃ {row}\u2069" for row in shown.split("\n")) + "\n```"


def _size(texts):
    return sum(len(text.encode("utf-16-le")) // 2 for text in texts)


@pytest.mark.parametrize("irreversible", [False, True], ids=["can-undo", "cannot-undo"])
@pytest.mark.parametrize(
    ("value", "drawn"),
    [
        ("Garden study", "plain"),
        ("José", "plain"),
        ("Łódź", "plain"),
        ("Müller", "plain"),
        ("Leo", "plain"),
        ("Léo", "plain"),
        ("Lili", "plain"),
        ("Oil", "plain"),
        ("Öl", "plain"),
        ("Oxide", "plain"),
        ("Ill", "plain"),
        ("Ill.", "plain"),
        ("Ơ", "plain"),
        ("ơ", "plain"),
        ("Ư", "plain"),
        ("ư", "plain"),
        ("Hương", "plain"),
        ("Cần Thơ", "plain"),
        ("Ægir", "plain"),
        ("Ĳssel", "plain"),
        ("Załącznik", "plain"),
        ("José O'Brien", "plain"),
        ("Zoë’s plan, part 2", "plain"),
        ("Garden 2 (north) – final", "plain"),
        ("R&D plan", "plain"),
        ("Dr. Lee", "plain"),
        ("Read chapters 2 and 3.", "plain"),
        ("item-a", "plain"),
        ("2026-01-15", "plain"),
        ("2024-02-29", "plain"),
        ("2026-12-24T09:00:00Z", "date-time"),
        ("2026-12-24T17:00+08:00", "date-time"),
        ("2026-12-24T09:00:00.250Z", "date-time"),
        ("2026-12-24T09:00", "date-time"),
        ("2026-12-24T09:00:00.123456-08:00", "date-time"),
        ("2026-02-31T09:00:00Z", "box"),
        ("2026-12-24T25:00:00Z", "box"),
        ("2026-12-24T09:00.5Z", "box"),
        ("2026-12-24T09:00:00Z call +63 917 555 0101", "box"),
        ("09:00", "box"),
        ("Meet at 09:00", "box"),
        ("a:b", "box"),
        ("2026-12-24T09:00:00Z\n2026-12-25T09:00:00Z", "box"),
        ("２０２６-１２-２４T０９:００:００Z", "box"),
        ("2026-12-24T09:00:00+08:00[Asia/Manila]", "box"),
        ("5550-99-99", "box"),
        ("Recorded 5550-99-99", "box"),
        ("Recorded 2026-02-29", "box"),
        ("Recorded 0000-01-01", "box"),
        ("Recorded 2024-04-31", "box"),
        ("Planting from 2026-01-15 to 2026-02-15", "plain"),
        # Every kind of Discord formatting.
        ("**bold**", "box"),
        ("a *b* c", "box"),
        ("_a_~~b~~||c||", "box"),
        ("snake_case", "box"),
        ("<@123>", "box"),
        ("<@&123>", "box"),
        ("<#123>", "box"),
        ("@everyone", "box"),
        ("[masked](https://example.com)", "box"),
        ("<t:1700000000:R>", "box"),
        ("<:wave:123>", "box"),
        (":wave:", "box"),
        ("</deploy:123>", "box"),
        ("-# small", "box"),
        ("# Heading", "box"),
        ("a # b", "box"),
        ("> quoted", "box"),
        (">>> quoted", "box"),
        ("- item", "box"),
        ("* item", "box"),
        ("+ item", "box"),
        ("1. item", "box"),
        ("1) item", "box"),
        ("tail\\", "box"),
        ("a`b", "box"),
        ("``", "box"),
        ("`", "box"),
        # Anything Discord or a phone could link.
        ("https://example.com/a_b_c", "box"),
        ("<https://example.com>", "box"),
        ("example.com", "box"),
        ("see example.com now", "box"),
        ("www.example.com", "box"),
        ("discord.gg/abc", "box"),
        ("me@example.org", "box"),
        ("mailto:me", "box"),
        ("Call 555 0100 22", "box"),
        ("Call (555) 010-0022", "box"),
        # Reads as another kind of value.
        ("", "box"),
        ("null", "box"),
        ("None", "box"),
        ("true", "box"),
        ("FALSE", "box"),
        ("5", "box"),
        ("-5", "box"),
        ("007", "box"),
        ("12.5", "box"),
        ("1,200", "box"),
        ("1e5", "box"),
        ("0x1F", "box"),
        ("NaN", "box"),
        ("[]", "box"),
        ("{}", "box"),
        # Other signs stay out of the safe set.
        ('a "b', "box"),
        ("a/b", "box"),
        ("a+b", "box"),
        ("a=b", "box"),
        ("(a)", "box"),
        ("2026-01-15 10:00", "box"),
        # Spaces, rows, direction and other scripts.
        (" ", "box"),
        (" a", "box"),
        ("a ", "box"),
        ("a  b", "box"),
        ("a\u00a0b", "box"),
        ("a\tb", "box"),
        ("a\nb", "box"),
        ("a\n\n**b**", "box"),
        ("a\n---", "box"),
        ("\n", "box"),
        ("שלום", "box"),
        ("مرحبا", "box"),
        ("Привет", "box"),
        ("你好", "box"),
        ("Thanks ❤️", "box"),
        ("👩\u200d💻", "box"),
        ("Requеster", "box"),
        # Daimon's words, a label or a button, first or later.
        ("Name", "box"),
        ("approved", "box"),
        ("Cancelled", "box"),
        ("Requester", "box"),
        ("a Requester Bob", "box"),
        ("Asked by Bob", "box"),
        ("Bob can answer", "box"),
        ("x name", "box"),
        ("You can't undo this change.", "box"),
        ("x You can't undo this change.", "box"),
        ("x You can’t undo this change", "box"),
        ("a Save change", "box"),
        ("press Cancel", "box"),
        ("x-Cancel", "box"),
        ("Save this change?", "box"),
        ("ok Approved.", "box"),
        ("it is cancelled", "box"),
        ("x Making the change", "box"),
        ("x Nothing changed", "box"),
        ("x Only the person who asked can answer", "box"),
        ("it Expires", "box"),
        ("Only Alex", "box"),
        ("Page 1 of 2", "box"),
        ("Request abc12345.", "box"),
        ("Request abc12345. Page 1 of 2", "box"),
        ("please ask again", "box"),
        # Latin letters that resemble card copy, typed values, or punctuation.
        ("You can't undo thıs change.", "box"),
        ("Nothıng changed.", "box"),
        ("Expıred", "box"),
        ("Requẹster", "box"),
        ("Apprọved", "box"),
        ("Appr0ved", "box"),
        ("nụll", "box"),
        ("trụe", "box"),
        ("nuII", "box"),
        ("1ẹ5", "box"),
        ("0xḟ5", "box"),
        ("l2", "box"),
        ("lO", "box"),
        ("Il", "box"),
        ("ſalse", "box"),
        ("ẛalse", "box"),
        ("ẜalse", "box"),
        ("ẝalse", "box"),
        ("0x1ẜ", "box"),
        ("Ask again iẜ you still want this.", "box"),
        ("1e–5", "box"),
        ("1e—5", "box"),
        ("null.", "box"),
        ("true.", "box"),
        ("1e5.", "box"),
        ("null,", "box"),
        ("ᴀpproved", "box"),
        ("Requeſter", "box"),
        ("Maȷa", "box"),
        ("aʰb", "box"),
        ("aǃb", "box"),
        ("aǀb", "box"),
        ("aŀb", "box"),
        ("aŉb", "box"),
        ("aẚb", "box"),
        ("aẟb", "box"),
        ("Keep working in that channel.", "box"),
        ("Mention me there.", "box"),
        # A row the card does not have.
        ("x Approver: Bob", "box"),
        ("Approver: Bob", "box"),
        ("x Approver :Bob", "box"),
        # Refused whole, as before.
        ("```", "refused"),
        ("a ``` b", "refused"),
        ("```\nCancel", "refused"),
        ("a\u202eb", "refused"),
        ("a\u2066b", "refused"),
        ("a\u2069b", "refused"),
        ("a\u200fb", "refused"),
        ("a\u200bb", "refused"),
        ("a\u200db", "refused"),
        ("a\ufeffb", "refused"),
        ("a\rb\x00", "refused"),
        ("aא", "refused"),
        ("e\u0301", "refused"),
        ("a\u2003b", "refused"),
        ("a\u2028b", "refused"),
    ],
)
def test_a_value_is_plain_only_when_discord_cannot_change_it(irreversible, value, drawn):
    # Text of mixed direction is refused, so right-to-left text grows in its own script.
    more = value[-1:] if value and unicodedata.bidirectional(value[-1]) in ("R", "AL") else "x"
    for recorded, form in (
        (value, drawn),
        (value + more * 61, "box"),
        (value + more * 2000, "box"),
    ):
        if drawn == "refused":
            assert _refuses({"name": recorded}, irreversible=irreversible)
            continue
        shown = _plain(recorded) if form in ("plain", "date-time") else _box(f'"{recorded}"')
        assert _drawn({"name": recorded}, irreversible=irreversible) == [
            (_TITLE, f"**Name**\n{shown}")
        ]
        if form == "plain":
            assert not _FORMATTED.search(recorded)


@pytest.mark.parametrize(
    ("value", "shown"),
    [
        (None, _plain("null")),
        (True, _plain("true")),
        (False, _plain("false")),
        (0, _plain("0")),
        (-5, _plain("-5")),
        (5400, _plain("5400")),
        (12.5, _plain("12.5")),
        (12345678, _box("12345678")),
    ],
)
def test_a_value_that_is_not_text_never_looks_like_text(value, shown):
    assert _drawn({"name": value}) == [(_TITLE, f"**Name**\n{shown}")]
    [[_, as_text]] = _drawn({"name": str(value) if not isinstance(value, bool) else shown[1:-1]})
    assert as_text.startswith('**Name**\n```\n\u2068┃ "')


def test_outcome_words_and_other_scripts_keep_their_boxes():
    for value in (
        "Saved",
        "Change saved",
        "Already handled",
        "Ask again",
        "Your access or a rule changed after you approved",
        "The approval ran out before it could be sent",
        "This request ended before the change could be sent",
        "Please try again shortly",
        "ἀγορά",
    ):
        assert _drawn({"name": value}) == [(_TITLE, "**Name**\n" + _box(f'"{value}"'))]


def test_a_label_is_bold_and_alone_on_its_line():
    [page] = _drawn({"before": 1, "tags": ["1", 1, None, "null", "soil"]})
    assert page == (
        _TITLE,
        f"**Before: now**\n{_plain('1')}",
        "**Tag 1**\n" + _box('"1"'),
        f"**Tag 2**\n{_plain('1')}",
        f"**Tag 3**\n{_plain('null')}",
        "**Tag 4**\n" + _box('"null"'),
        f"**Tag 5**\n{_plain('soil')}",
    )
    # Registration refuses most of these labels. The drawing does not depend on it.
    card = _face({})
    assert isinstance(card, Card)
    for label, escaped in (
        ("a`", "a\\`"),
        ("a ``", "a \\`\\`"),
        ("**a", "\\*\\*a"),
        ("1. Name", "1\\. Name"),
        ("a||", "a\\|\\|"),
    ):
        hostile = replace(card, lines=(Line(Quote((f"│ {label}",)), Quote(('┃ "b"',))),))
        assert _pages(hostile, _PROOF) == [(_TITLE, f"**{escaped}**\n{_plain('b')}")]

    accented_label = replace(card, lines=(Line(Quote(("│ Skrót",)), Quote(('┃ "Skrot"',))),))
    assert _pages(accented_label, _PROOF) == [(_TITLE, "**Skrót**\n" + _box('"Skrot"'))]


def test_different_short_values_never_share_a_page():
    values = [None, "null", "", "{}", [], ["[]"], 0, 0.0, "0", "0.0", False, "false", True, "true"]
    values += [" ", "  ", "a", "a ", "a.", "a\nb", "a b", "`", "a`", '"', '""', '"a"', "\u00a0"]
    values += [1, "1", 12345678, "12345678", "2026-01-15"]
    pages = [_drawn({"tags" if isinstance(value, list) else "name": value})[0] for value in values]
    assert len(set(pages)) == len(values)


def _shown(view):
    """A card as Discord returns it."""
    return discord.Container(view.to_components()[0], None)


def _count(component):
    return 1 + sum(map(_count, component.get("components", ())))


@pytest.mark.parametrize("first", [False, True], ids=["", "after_a_full_page"])
@pytest.mark.parametrize("fields", [0, 1, *range(30, 40), 63, 120, 300])
def test_every_page_fits_discord_with_any_number_of_fields(fields, first):
    """40 components and 4,000 characters. No field is split or lost."""
    tags = [f"tag{number}" for number in range(fields)]
    # A full first page leaves the buttons on a page that also has a page line.
    long = {"name": "n" * 3250} if first else {"note": "n" * 1500}
    card = _face({"tags": tags, **long})
    assert isinstance(card, Card) and card.warning
    pages = _pages(card, _PROOF)
    assert len(pages) <= 6
    outcome = write_notices("x" * 254, 100, 90)["done"]
    for number, page in enumerate(pages, 1):
        assert page[0] == _TITLE
        if len(pages) > 1:
            assert page[-1] == f"-# Request 12345678. Page {number} of {len(pages)}"
        for view in (
            _view(page, asker="5" * 20, notice=card.decision, card=card, proof=_PROOF),
            _view(page, asker="5" * 20, warning=NO_UNDO, notice=outcome, proof=_PROOF),
        ):
            assert _count(view.to_components()[0]) <= 40
            assert _size(_texts(view)) <= 4000
            texts = [item.content for item in _shown(view).children if hasattr(item, "content")]
            assert _posted_request(texts) == (page, True)
    drawn = [
        field
        for page in pages
        for text in page[1:]
        for field in text.split("\n\n")
        if field[0] == "*"
    ]
    expected = [f"**Tag {number}**\n{_plain(tag)}" for number, tag in enumerate(tags, 1)]
    expected = expected or ["**Tag**\n" + _box("[]")]
    name, value = next(iter(long.items()))
    boxed = f"**{_LABELS[name]}**\n" + _box(f'"{value}"')
    assert drawn == ([boxed, *expected] if first else [*expected, boxed])
    if fields <= 30 and not first:
        assert len(pages) == 1 and len(pages[0]) == 2 + max(fields, 1), "one block for each field"


def test_the_longest_question_still_pages():
    card = _face({"name": "a" * 7900, "note": "b" * 3400})
    assert isinstance(card, Card)
    pages = _pages(replace(card, title=Quote(("│ " + "Q" * 253 + "?",))), _PROOF)
    assert len(pages) <= 6
    assert all(page[0] == "### " + "Q" * 253 + "?" for page in pages)
    assert all(_size(page) <= 3400 for page in pages)


@pytest.mark.parametrize(
    ("status", "done", "text"),
    [
        ("done", "Change saved", "**Change saved** at <t:90:F>"),
        ("done", "It was saved. Look there.", "**It was saved. Look there.** <t:90:F>"),
        ("approved", "", "**Approved.**\nThe change will start in a moment."),
        ("claimed", "", "**Making the change…**"),
        ("failed", "", "**Couldn't save the change.**\nAsk again to retry."),
        (
            "unconfirmed",
            "",
            "**I couldn't confirm whether the change was saved.**\n"
            "Check whether it was saved before asking again.",
        ),
        ("denied", "", "**Cancelled**"),
        ("expired", "", "**Expired**\nNothing changed. Ask again if you still want this."),
    ],
)
def test_an_outcome_comes_last_in_bold(status, done, text):
    notice = write_notices(done, 100, 90)[status]
    view = _view(("Request",), asker="55", warning=NO_UNDO, notice=notice, proof=_PROOF)
    assert _texts(view) == ["Request", NO_UNDO, "-# Asked by <@55>", text]


def test_a_pending_card_names_the_asker_and_has_the_warning_above_its_buttons():
    card = _face({})
    assert isinstance(card, Card)

    def pending(asker):
        return _view(("Request",), asker=asker, notice=card.decision, card=card, proof=_PROOF)

    # 10 is text, 14 a separator and 1 a row of buttons.
    children = pending("55").to_components()[0]["components"]
    assert [child["type"] for child in children] == [10, 10, 10, 14, 1]
    assert _texts(pending("55")) == [
        "Request",
        "-# Only <@55> can answer. Expires <t:100:R>",
        NO_UNDO,
    ]
    # Only an id makes a tag. A name, a role or a whole mention does not.
    for asker in ("Garden", "&55", "55> <@56", "@everyone", "", "５５"):
        with pytest.raises(ValueError):
            pending(asker)


_OLD_REQUEST = (
    '**Save this change?**\nName\n```\n\u2068┃ "item-a"\u2069\n```\n'
    "Requester\n```\n\u2068┃ Garden\u2069\n```\nYou can't undo this change."
)


@pytest.mark.parametrize("form", ["new", "grouped", "misleading_label", "old", "old_page"])
async def test_a_restart_reads_back_the_same_request(card_case, form):
    card = RunningCard(card_case)
    row, approval = card.issued.row, card.issued.approval
    assert approval is not None
    await card.case.commit(proofs.Post(row.id, 0, "44", True, compare=compare), seconds=1)
    face = replace(approval.card, warning=NO_UNDO)
    if form == "grouped":
        face = replace(
            face, lines=tuple(Line(Quote((f"│ Tag {n}",)), Quote(("┃ 1",))) for n in range(90))
        )
    elif form == "misleading_label":
        face = replace(face, lines=(Line(Quote(("│ Expired",)), Quote(('┃ "a\n\nb"',))),) * 2)
    [request] = _pages(face, row.id)
    view = _view(request, asker="55", notice=face.decision, card=face, proof=row.id, enabled=True)
    expected = [*request, NO_UNDO, "-# Asked by <@55>"]
    if form.startswith("old"):
        old = _OLD_REQUEST
        if form == "old_page":
            old = f"Request {row.id.hex[:8]}. Page 2 of 2\n{old}"
        rows = [item for item in view.walk_children() if isinstance(item, discord.ui.ActionRow)]
        view = _old_view(f"{old}\n\nOnly the person who asked can answer. Expires <t:100:R>", rows)
        expected = [old]  # It names the asker already, and holds its own warning.
    message = SimpleNamespace(id=44, author=SimpleNamespace(id=12), components=[_shown(view)])

    async def edit(*, view, allowed_mentions):
        assert allowed_mentions.to_dict()["parse"] == []
        DiscordTransport.check_payload(view)
        message.components = [_shown(view)]

    message.edit = AsyncMock(side_effect=edit)
    channel = SimpleNamespace(fetch_message=AsyncMock(return_value=message))
    client = SimpleNamespace(user=message.author, get_partial_messageable=lambda *_, **__: channel)
    restarted = RoomWriteApprovals()
    card.now = at(2)
    for _ in range(2):  # The second restart reads the card that the first one wrote.
        await restarted.reconcile_startup(
            [await card.stored()],
            client=client,
            servers=(card.server,),
            sessions=card.case.factory,
            db_clock=card.db_clock,
        )
        actual = [item.content for item in message.components[0].children]
        if form.startswith("old"):
            assert actual == [expected[0] + "\n\nThis request has ended. Ask again."]
        else:
            assert actual == [*expected, "**This request has ended.**\nAsk again."]
    message.edit.assert_awaited_once()

    # A press on the buttons as they were posted is still taken, and answered in private.
    press = card.transport.click(_buttons(view)[0], message=44)
    assert await restarted.handle_press(press)
    reply = press.response.send_message.await_args.kwargs
    assert reply["ephemeral"] is True and "This request has ended." in _text(reply["view"])
