"""Each Teams message runs at most once, and each restart notice is sent at most once.

Each app here is a process of its own: it registers on its first claim (`teams_claims`) and
counts as alive until `_exit`. Only then may a second app take what it left.
"""

from __future__ import annotations

import asyncio
import dataclasses
import uuid
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from daimon.adapters.teams import admissions as admissions_module
from daimon.adapters.teams import app as app_module
from daimon.adapters.teams.admissions import HOLDING, NOT_HELD, TeamsAdmissions
from daimon.adapters.teams.app import TeamsApp
from daimon.adapters.teams.commands import fresh_start
from daimon.adapters.teams.identity import DENIED, TeamsInbound
from daimon.core.defaults.provisioning import provision_tenant
from daimon.core.errors import DaimonError
from daimon.core.ma_identity import derive_tenant_uuid
from daimon.core.stores.tenants import set_provision_status
from daimon.core.turn import steering
from daimon.core.turn.protection import ProtectionState
from daimon.testing.db import db_nullpool_engine as db_nullpool_engine
from daimon.testing.eventually import eventually
from daimon.testing.teams_claims import end_process
from microsoft_teams.api import MessageActivity
from sqlalchemy import text
from sqlalchemy.exc import OperationalError
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

from .conftest import (
    CONVERSATION_ID,
    ENTRA_TENANT_ID,
    SERVICE_URL,
    THREAD_ID,
    FakeSender,
    bot_token,
    build_teams_runtime,
    make_channel_activity,
    make_inbound,
    make_message_activity,
    shown_text,
)

TENANT = derive_tenant_uuid(platform="teams", workspace_id=ENTRA_TENANT_ID)


@pytest.fixture
async def db_session_factory(
    db_session: AsyncSession, db_nullpool_engine: AsyncEngine
) -> async_sessionmaker[AsyncSession]:
    """A connection per session, as in production: replays and turns overlap here.

    `db_session` wipes the schema first.
    """
    factory = async_sessionmaker(db_nullpool_engine, expire_on_commit=False)
    await provision_tenant(factory, platform="teams", workspace_id=ENTRA_TENANT_ID)
    return factory


def _app(db_factory: async_sessionmaker[AsyncSession], sender: FakeSender) -> TeamsApp:
    runtime = build_teams_runtime(db_factory)
    return TeamsApp(
        runtime=runtime, sender=sender, commands={"new": fresh_start}, bot_token=bot_token
    )


def _message(payload: dict[str, object]) -> Any:
    activity = MessageActivity.model_validate(payload)
    return SimpleNamespace(
        activity=activity, conversation_ref=SimpleNamespace(service_url=SERVICE_URL), reply=None
    )


def _sent(
    text: str, seconds: int, activity_id: str | None = None, *, now: bool = False
) -> TeamsInbound:
    base = datetime.now(UTC) if now else datetime(2026, 1, 1, tzinfo=UTC)
    sent = base + timedelta(seconds=seconds)
    inbound = dataclasses.replace(make_inbound(text), timestamp=sent.isoformat())
    return dataclasses.replace(inbound, activity_id=activity_id) if activity_id else inbound


async def _left_by_exited_process(
    db_factory: async_sessionmaker[AsyncSession], *inbounds: TeamsInbound
) -> None:
    gate = TeamsAdmissions(db_factory, TENANT, owner_key=uuid.uuid4().int >> 66)
    for inbound in inbounds:
        assert await gate.claim(inbound, now=datetime.now(UTC)), "admitted, never handled"
    await end_process(db_factory, gate.owner_key)


async def _exit(teams: TeamsApp) -> None:
    await end_process(teams.runtime.sessionmaker, teams.runtime.owner_key)


async def _settle(teams: TeamsApp) -> None:
    async with asyncio.timeout(10):
        while teams._tasks:
            await asyncio.gather(*list(teams._tasks))
            await asyncio.sleep(0)  # lets a finished task's done callback drop it


async def _boot(teams: TeamsApp) -> None:
    await teams.start()
    await _settle(teams)


def _texts(sender: FakeSender) -> list[str | None]:
    return [shown_text(a) for a in sender.activities]


async def test_a_drain_tells_the_chat_once_about_queued_messages_even_when_repeated(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    sender = FakeSender()
    teams = _app(db_session_factory, sender)
    started = asyncio.Event()

    async def _turn(self: TeamsApp, inbound: TeamsInbound, tenant_id: uuid.UUID) -> None:
        started.set()
        await asyncio.Event().wait()

    with patch.object(TeamsApp, "_run_turn", _turn):
        teams.spawn(teams._admit(make_inbound("one")), name="turn")
        await started.wait()
        two, three = _sent("two", 2), _sent("three", 3)
        await teams._admit(two)
        await teams._admit(three)
        await teams.drain(timeout=0.0)
        await teams._hold([two, three])  # a second drain pass

    assert _texts(sender) == [HOLDING], "one notice for the chat, however often it drains"
    [held] = sender.activities
    assert held.attachments[0].content.body[0].type == "TextBlock", "a hold is information, not red"


async def test_a_drain_tells_a_chat_once_when_a_message_arrives_behind_a_queued_one(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    sender = FakeSender()
    teams = _app(db_session_factory, sender)
    started, release = asyncio.Event(), asyncio.Event()

    async def _turn(self: TeamsApp, inbound: TeamsInbound, tenant_id: uuid.UUID) -> None:
        started.set()
        await release.wait()

    with patch.object(TeamsApp, "_run_turn", _turn):
        teams.spawn(teams._admit(make_inbound("one")), name="turn")
        await started.wait()
        await teams._admit(_sent("two", 2))
        drain = asyncio.create_task(teams.drain(timeout=5.0))
        await asyncio.sleep(0)
        await teams.handle_message(_message(make_message_activity(text="three", activity_id="a-3")))
        release.set()
        await drain

    assert _texts(sender) == [HOLDING], "the queued message and the arrival share one notice"


async def test_a_turn_ending_during_the_drain_starts_no_queued_turn(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """A queued turn started now would be cut off: the next boot runs it instead."""
    teams = _app(db_session_factory, FakeSender())
    started, release = asyncio.Event(), asyncio.Event()
    ran: list[str] = []

    async def _turn(self: TeamsApp, inbound: TeamsInbound, tenant_id: uuid.UUID) -> None:
        ran.append(inbound.text)
        started.set()
        await release.wait()

    with patch.object(TeamsApp, "_run_turn", _turn):
        teams.spawn(teams._admit(make_inbound("one")), name="turn")
        await started.wait()
        await teams._admit(make_inbound("two"))
        drain = asyncio.create_task(teams.drain(timeout=5.0))
        await asyncio.sleep(0)
        release.set()
        await drain
        assert ran == ["one"], "nothing queued starts once the drain began"
        await _exit(teams)
        await _boot(_app(db_session_factory, FakeSender()))

    assert ran == ["one", "two"], "the next process runs the held message"


async def test_a_message_arriving_during_the_drain_is_held_unless_unaddressed(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    sender = FakeSender()
    teams = _app(db_session_factory, sender)
    teams.draining = True

    await teams.handle_message(_message(make_message_activity(text="later", activity_id="a-2")))
    chatter = make_channel_activity(mention_bot=False, conversation_id=THREAD_ID, activity_id="a-3")
    await teams.handle_message(_message(chatter))
    await _exit(teams)
    ran: list[str] = []

    async def _turn(self: TeamsApp, inbound: TeamsInbound, tenant_id: uuid.UUID) -> None:
        ran.append(inbound.activity_id)

    with patch.object(TeamsApp, "_run_turn", _turn):
        await _boot(_app(db_session_factory, FakeSender()))

    assert _texts(sender) == [HOLDING], "only the asker is told"
    assert ran == ["a-2"], "the addressed message is replayed; chatter is not held"


def _policy_unread_once() -> AsyncMock:
    """The access policy read fails once (`UNKNOWN`), then reads unprotected."""
    states = [ProtectionState.UNKNOWN]
    return AsyncMock(
        side_effect=lambda *_, **__: states.pop() if states else ProtectionState.UNPROTECTED
    )


async def test_an_unread_access_policy_retries_the_message_instead_of_dropping_it(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    sender = FakeSender()
    teams = _app(db_session_factory, sender)

    with (
        patch.object(app_module, "protection_state", _policy_unread_once()),
        patch.object(TeamsApp, "_run_turn", AsyncMock()) as turn,
    ):
        await teams._admit(_sent("hi", 0, now=True))
        await _settle(teams)
        turn.assert_not_awaited()
        await teams._retry_unfenced()
        await _settle(teams)

    turn.assert_awaited_once()
    assert _texts(sender) == [], "nothing is said while the policy is unread"


async def test_an_arrival_during_the_drain_with_an_unread_policy_is_kept_untold(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    sender = FakeSender()
    teams = _app(db_session_factory, sender)
    teams.draining = True

    with patch.object(app_module, "protection_state", _policy_unread_once()):
        await teams.handle_message(_message(make_message_activity(activity_id="a-2")))
    await _exit(teams)
    with patch.object(TeamsApp, "_run_turn", AsyncMock()) as turn:
        await _boot(_app(db_session_factory, FakeSender()))

    assert _texts(sender) == [], "no notice into a chat whose policy went unread"
    turn.assert_awaited_once()


@pytest.mark.parametrize("draining", [True, False])
async def test_an_unrecorded_arrival_is_not_answered(
    db_session_factory: async_sessionmaker[AsyncSession], draining: bool
) -> None:
    """The write may have landed after all: a notice could precede its own replay."""
    sender = FakeSender()
    teams = _app(db_session_factory, sender)
    teams.draining = draining
    down = OperationalError("INSERT", {}, Exception("database is down"))

    with (
        patch.object(TeamsAdmissions, "claim", AsyncMock(side_effect=down)),
        patch.object(TeamsApp, "_run_turn", AsyncMock()) as turn,
    ):
        await teams.handle_message(_message(make_message_activity(activity_id="a-1")))
        await _settle(teams)

    turn.assert_not_awaited()
    assert _texts(sender) == [], "silent: nothing said without a recorded admission"


async def test_a_message_arriving_during_a_slow_boot_sweep_survives_a_drain(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """It is claimed before it waits for the sweep, so the next boot replays it."""
    teams = _app(db_session_factory, FakeSender())
    claimed = asyncio.Event()
    claim = TeamsAdmissions.claim

    async def _claim(self: TeamsAdmissions, inbound: TeamsInbound, *, now: datetime) -> bool:
        try:
            return await claim(self, inbound, now=now)
        finally:
            claimed.set()

    with (
        patch.object(app_module, "retire_orphaned_turns", lambda **_: asyncio.Event().wait()),
        patch.object(TeamsAdmissions, "claim", _claim),
    ):
        teams.start()
        await teams.handle_message(_message(make_message_activity(text="hi", activity_id="a-1")))
        await claimed.wait()
        await teams.drain(timeout=0.0)
    await _exit(teams)
    ran: list[str] = []

    async def _turn(self: TeamsApp, inbound: TeamsInbound, tenant_id: uuid.UUID) -> None:
        ran.append(inbound.text)

    with patch.object(TeamsApp, "_run_turn", _turn):
        await _boot(_app(db_session_factory, FakeSender()))

    assert ran == ["hi"], "the next process runs it"


async def test_boot_replays_unhandled_messages_once_in_order(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """The later message waits behind the first's turn, as a live one would."""
    first, second = _sent("one", 1), _sent("two", 2)
    await _left_by_exited_process(db_session_factory, second, first)
    sender = FakeSender()
    teams = _app(db_session_factory, sender)
    started, release = asyncio.Event(), asyncio.Event()
    ran: list[str] = []

    async def _turn(self: TeamsApp, inbound: TeamsInbound, tenant_id: uuid.UUID) -> None:
        ran.append(inbound.text)
        started.set()
        await release.wait()

    with patch.object(TeamsApp, "_run_turn", _turn):
        await teams.start()
        async with asyncio.timeout(5):
            await started.wait()
        await asyncio.sleep(0.05)
        assert ran == ["one"], "the second message queues behind the first"
        release.set()
        await _settle(teams)
        await _exit(teams)
        await _boot(_app(db_session_factory, FakeSender()))

    assert ran == ["one", "two"], "each message runs once, oldest first, across boots"


async def test_a_stopping_process_takes_nothing_over(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """It stops within seconds: what it took would only wait for the next one again."""
    await _left_by_exited_process(db_session_factory, _sent("one", 1))
    stopping, ran = _app(db_session_factory, FakeSender()), list[str]()
    stopping.draining = True

    async def _turn(self: TeamsApp, inbound: TeamsInbound, tenant_id: uuid.UUID) -> None:
        ran.append(inbound.text)

    with patch.object(TeamsApp, "_run_turn", _turn):
        await _boot(stopping)
        assert ran == []
        await _boot(_app(db_session_factory, FakeSender()))

    assert ran == ["one"], "a running one takes it, with the stopping one still alive"


@pytest.mark.parametrize("same_process", [True, False])
async def test_a_replayed_message_redelivered_later_runs_once(
    db_session_factory: async_sessionmaker[AsyncSession], same_process: bool
) -> None:
    await _left_by_exited_process(db_session_factory, _sent("hi", 1, activity_id="a-1"))
    teams = _app(db_session_factory, FakeSender())
    ran: list[str] = []

    async def _turn(self: TeamsApp, inbound: TeamsInbound, tenant_id: uuid.UUID) -> None:
        ran.append(inbound.activity_id)

    with patch.object(TeamsApp, "_run_turn", _turn):
        await _boot(teams)
        late = teams if same_process else _app(db_session_factory, FakeSender())
        payload = make_message_activity(activity_id="a-1", conversation_id=CONVERSATION_ID)
        await late.handle_message(_message(payload))
        await _settle(late)

    assert ran == ["a-1"], "the redelivery is the same message: no second turn"


async def test_a_message_delivered_to_two_processes_runs_once(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    ran: list[str] = []

    async def _turn(self: TeamsApp, inbound: TeamsInbound, tenant_id: uuid.UUID) -> None:
        ran.append(inbound.activity_id)

    payload = make_message_activity(activity_id="a-1")
    with patch.object(TeamsApp, "_run_turn", _turn):
        for teams in (
            _app(db_session_factory, FakeSender()),
            _app(db_session_factory, FakeSender()),
        ):
            await teams.handle_message(_message(payload))
            await teams.handle_message(_message(payload))
            await _settle(teams)

    assert ran == ["a-1"], "one turn, whichever process and however often it arrives"


async def test_a_stale_message_is_not_replayed_and_the_chat_is_told_once(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    await _left_by_exited_process(db_session_factory, make_inbound("old"))
    senders = [FakeSender(), FakeSender()]

    with (
        patch.object(admissions_module, "REPLAY_MAX_AGE", timedelta(minutes=-1)),
        patch.object(TeamsApp, "_run_turn", AsyncMock()) as turn,
    ):
        for sender in senders:
            teams = _app(db_session_factory, sender)
            await _boot(teams)
            await _exit(teams)

    turn.assert_not_awaited()
    assert [_texts(s) for s in senders] == [[NOT_HELD], []], "asked to resend, once"


@pytest.mark.parametrize("state", [ProtectionState.PROTECTED, ProtectionState.UNKNOWN])
async def test_a_stale_message_where_daimon_may_not_post_is_closed_untold(
    db_session_factory: async_sessionmaker[AsyncSession], state: ProtectionState
) -> None:
    await _left_by_exited_process(db_session_factory, make_inbound("old"))
    sender = FakeSender()

    with (
        patch.object(admissions_module, "REPLAY_MAX_AGE", timedelta(minutes=-1)),
        patch.object(app_module, "protection_state", AsyncMock(return_value=state)),
    ):
        await _boot(_app(db_session_factory, sender))

    assert _texts(sender) == [], "no resend notice into a protected or unread channel"


async def test_a_retry_older_than_the_replay_window_is_closed_not_cycled(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """A policy that stays unread does not keep a message cycling through the retry."""
    sender = FakeSender()
    teams = _app(db_session_factory, sender)
    unread = AsyncMock(return_value=ProtectionState.UNKNOWN)

    with (
        patch.object(app_module, "protection_state", unread),
        patch.object(TeamsApp, "_run_turn", AsyncMock()) as turn,
    ):
        await teams._admit(old := _sent("old", 0))
        await _settle(teams)
        assert len(teams._unfenced) == 1, "kept for the retry"
        await teams._retry_unfenced()
        await _settle(teams)

    assert teams._unfenced == [], "closed, not queued again"
    assert await teams._admissions.unhandled([old]) == [], "its row is handled"
    turn.assert_not_awaited()
    assert _texts(sender) == [], "and nothing said where the policy is unread"


async def test_stale_retries_in_two_chats_are_each_closed_and_told_once(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    sender = FakeSender()
    teams = _app(db_session_factory, sender)
    first = _sent("a", 0)
    other = dataclasses.replace(
        _sent("b", 1), conversation_id="a:conversation-2", channel_id="a:conversation-2"
    )

    unread = AsyncMock(return_value=ProtectionState.UNKNOWN)
    with patch.object(app_module, "protection_state", unread):
        await teams._admit(first)
        await teams._admit(other)
        await _settle(teams)
    unread.return_value = ProtectionState.UNPROTECTED
    with patch.object(app_module, "protection_state", unread):
        await teams._retry_unfenced()
        await _settle(teams)

    assert sorted(chat for chat, _, _ in sender.sent) == [CONVERSATION_ID, "a:conversation-2"]
    assert _texts(sender) == [NOT_HELD, NOT_HELD], "each chat told once"
    assert await teams._admissions.unhandled([first, other]) == [], "both fenced"


async def test_a_replay_goes_through_admission_like_a_fresh_message(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """The tenant went away during the restart: the replay is refused, not run."""
    await _left_by_exited_process(db_session_factory, make_inbound("hi"))
    await set_provision_status(db_session_factory, tenant_id=TENANT, status="failed")
    sender = FakeSender()

    with patch.object(TeamsApp, "_run_turn", AsyncMock()) as turn:
        await _boot(_app(db_session_factory, sender))

    turn.assert_not_awaited()
    assert _texts(sender) == [DENIED], "refused as a fresh message is"


async def test_a_process_that_lost_its_message_to_a_reclaim_neither_runs_nor_answers_it(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """The finish fence: the old process resumes after another took its message over."""
    old_sender = FakeSender()
    old = _app(db_session_factory, old_sender)
    inbound = make_inbound("hi")
    assert await old._admissions.claim(inbound, now=datetime.now(UTC))
    await _exit(old)
    ran: list[str] = []

    async def _turn(self: TeamsApp, inbound: TeamsInbound, tenant_id: uuid.UUID) -> None:
        ran.append(inbound.activity_id)

    with patch.object(TeamsApp, "_run_turn", _turn):
        await _boot(_app(db_session_factory, FakeSender()))
        await old._intake(inbound)

    assert ran == [inbound.activity_id], "only the reclaiming process runs it"
    assert _texts(old_sender) == [], "and the old one says nothing"


async def test_a_turn_about_to_start_when_the_process_is_lost_runs_once_in_the_next(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """Its fence waits for a row lock; a forced exit right after would leave no answer."""
    first_sender = FakeSender()
    first = _app(db_session_factory, first_sender)
    inbound = make_inbound("hi")
    assert await first._admissions.claim(inbound, now=datetime.now(UTC))
    ran: list[tuple[TeamsApp, str]] = []

    async def _turn(self: TeamsApp, inbound: TeamsInbound, tenant_id: uuid.UUID) -> None:
        ran.append((self, inbound.text))

    with patch.object(TeamsApp, "_run_turn", _turn):
        async with db_session_factory() as holder:
            await holder.execute(text("SELECT 1 FROM teams_message_admissions FOR UPDATE"))
            pid = await holder.scalar(text("SELECT pg_backend_pid()"))

            async def fence_waits() -> bool:
                async with db_session_factory() as session:
                    waiting = text(
                        "SELECT count(*) FROM pg_stat_activity WHERE :pid = ANY(pg_blocking_pids(pid))"
                    )
                    return bool(await session.scalar(waiting, {"pid": pid}))

            first.spawn(first._intake(inbound), name="teams.turn")
            assert await eventually(fence_waits)
            first.runtime.heartbeat.lost.set()
            await holder.rollback()
        await _settle(first)
        assert ran == [] and _texts(first_sender) == []

        await _exit(first)
        second = _app(db_session_factory, FakeSender())
        await _boot(second)

    assert ran == [(second, "hi")], "one answer, by the next process"


async def test_a_follow_up_the_running_reply_took_is_closed_though_the_process_is_lost(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """The reply answers it too: left waiting, the next process would answer it again."""
    teams = _app(db_session_factory, FakeSender())
    one, two = make_inbound("one"), make_inbound("two")
    for inbound in (one, two):
        assert await teams._admissions.claim(inbound, now=datetime.now(UTC))
    ran: list[str] = []

    async def _turn(self: TeamsApp, inbound: TeamsInbound, tenant_id: uuid.UUID) -> None:
        ran.append(inbound.text)
        if self is teams:
            teams._pending[one.conversation_id] = [two]
            steering._taken[two.activity_id] = None  # pyright: ignore[reportPrivateUsage]
            teams.runtime.heartbeat.lost.set()

    with patch.object(TeamsApp, "_run_turn", _turn):
        await teams._run_turns(one.conversation_id, TENANT, [one])
        await _exit(teams)
        await _boot(_app(db_session_factory, FakeSender()))

    assert ran == ["one"]


async def test_an_arrival_during_a_shutdown_leaves_a_dead_process_its_message(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """Taken over, it would wait for this process to be gone too."""
    left = dataclasses.replace(make_inbound("hi"), activity_id="a-1")
    await _left_by_exited_process(db_session_factory, left)
    sender = FakeSender()
    stopping = _app(db_session_factory, sender)
    stopping.draining = True
    payload = make_message_activity(activity_id="a-1", conversation_id=CONVERSATION_ID)
    await stopping.handle_message(_message(payload))

    ran: list[str] = []

    async def _turn(self: TeamsApp, inbound: TeamsInbound, tenant_id: uuid.UUID) -> None:
        ran.append(inbound.activity_id)

    with patch.object(TeamsApp, "_run_turn", _turn):
        await _boot(_app(db_session_factory, FakeSender()))

    assert _texts(sender) == []
    assert ran == ["a-1"], "a running process takes it at once, with the stopping one still there"


async def test_a_refusal_during_a_shutdown_takes_no_message_over(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    left = make_inbound("hi")
    await _left_by_exited_process(db_session_factory, left)
    stopping = _app(db_session_factory, FakeSender())
    stopping.draining = True
    receipt = stopping._admissions.claim_receipt
    now = datetime.now(UTC)
    assert not await receipt(left.conversation_id, left.activity_id, now=now), "not to be answered"
    assert await receipt(left.conversation_id, "a-new", now=now), "a new one may be"

    with patch.object(TeamsApp, "_run_turn", AsyncMock()) as turn:
        await _boot(_app(db_session_factory, FakeSender()))
    turn.assert_awaited_once()


async def test_an_unreadable_message_is_left_when_the_process_is_lost(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """The next process may be a version that can read it."""
    await _left_by_exited_process(db_session_factory, make_inbound("hi"))
    async with db_session_factory.begin() as session:
        await session.execute(text("UPDATE teams_message_admissions SET message = '{}'"))
    teams = _app(db_session_factory, FakeSender())
    decode = TeamsAdmissions._decode

    def lost_meanwhile(self: TeamsAdmissions, row: Any) -> TeamsInbound | None:
        teams.runtime.heartbeat.lost.set()
        return decode(self, row)

    with patch.object(TeamsAdmissions, "_decode", lost_meanwhile):
        taken = await teams._admissions.reclaim(now=datetime.now(UTC))
    assert (taken.replay, taken.stale) == ([], [])
    async with db_session_factory() as session:
        rows = await session.execute(text("SELECT handled FROM teams_message_admissions"))
        assert rows.scalars().all() == [False]


async def test_a_failed_turn_start_answers_once(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """An error notice is fenced too: a redelivery after it is refused, not retried."""
    sender = FakeSender()
    teams = _app(db_session_factory, sender)
    payload = make_message_activity(activity_id="a-1")
    down = OperationalError("SELECT", {}, Exception("database is down"))

    with patch.object(app_module, "live_tenant_id", AsyncMock(side_effect=down)):
        await teams.handle_message(_message(payload))
        await _settle(teams)
    with patch.object(TeamsApp, "_run_turn", AsyncMock()) as turn:
        again = _app(db_session_factory, sender)
        await again.handle_message(_message(payload))
        await _settle(again)

    turn.assert_not_awaited()
    assert _texts(sender) == [app_module._FAILED], "one error notice, then nothing"


async def test_an_error_notice_that_cannot_be_fenced_is_not_sent_and_the_message_replays(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """Sent unfenced, the notice would go out and the message replay after it as well."""
    sender = FakeSender()
    teams = _app(db_session_factory, sender)
    inbound = make_inbound("hi")
    down = OperationalError("SELECT", {}, Exception("database is down"))

    with (
        patch.object(app_module, "live_tenant_id", AsyncMock(side_effect=down)),
        patch.object(TeamsAdmissions, "finish", AsyncMock(side_effect=down)),
    ):
        await teams._admit(inbound)
    await _exit(teams)
    with patch.object(TeamsApp, "_run_turn", AsyncMock()) as turn:
        await _boot(_app(db_session_factory, FakeSender()))

    assert _texts(sender) == [], "no notice without a finished admission"
    turn.assert_awaited_once()


async def test_a_queued_message_another_process_has_drops_alone_from_the_batch(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    sender = FakeSender()
    teams = _app(db_session_factory, sender)
    started, release = asyncio.Event(), asyncio.Event()
    ran: list[str] = []
    two, three = _sent("two", 2), _sent("three", 3)
    finish = admissions_module.finish_teams_messages

    async def _finish(session: AsyncSession, **kwargs: Any) -> set[str]:
        return await finish(session, **kwargs) - {two.activity_id}

    async def _turn(self: TeamsApp, inbound: TeamsInbound, tenant_id: uuid.UUID) -> None:
        ran.append(inbound.text)
        started.set()
        await release.wait()

    with (
        patch.object(TeamsApp, "_run_turn", _turn),
        patch.object(admissions_module, "finish_teams_messages", _finish),
    ):
        teams.spawn(teams._admit(make_inbound("one")), name="turn")
        await started.wait()
        await teams._admit(two)
        await teams._admit(three)
        release.set()
        await _settle(teams)

    assert ran == ["one", "three"], "the batch's turn runs without the other process's message"
    assert _texts(sender) == [], "and nothing is said about it"


async def test_a_batch_whose_fence_fails_stays_silent_and_runs_on_the_retry(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """A database error leaves the whole batch unhandled; the reclaim loop runs it again."""
    sender = FakeSender()
    teams = _app(db_session_factory, sender)
    started, release = asyncio.Event(), asyncio.Event()
    ran: list[str] = []
    two, three = _sent("two", 2), _sent("three", 3)
    finish = TeamsAdmissions.finish

    async def _finish(
        self: TeamsAdmissions, items: list[TeamsInbound], **how: Any
    ) -> list[TeamsInbound]:
        if two in items:
            raise OperationalError("UPDATE", {}, Exception("database is down"))
        return await finish(self, items, **how)

    async def _turn(self: TeamsApp, inbound: TeamsInbound, tenant_id: uuid.UUID) -> None:
        ran.append(inbound.text)
        started.set()
        await release.wait()

    with (
        patch.object(TeamsApp, "_run_turn", _turn),
        patch.object(admissions_module, "REPLAY_MAX_AGE", timedelta(days=3650)),
    ):
        with patch.object(TeamsAdmissions, "finish", _finish):
            teams.spawn(teams._admit(make_inbound("one")), name="turn")
            await started.wait()
            await teams._admit(two)
            await teams._admit(three)
            release.set()
            await _settle(teams)
        assert ran == ["one"], "no part of the batch runs unfenced"
        await teams._retry_unfenced()
        await _settle(teams)
        await teams._retry_unfenced()
        await _settle(teams)

    assert ran == ["one", "two", "three"], "the retry runs each held message once, in order"
    assert _texts(sender) == [], "and nothing was said while it waited"


async def test_the_retry_never_reruns_a_started_turn(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """A failed fence after the turn (its error notice's) leaves a done message done."""
    teams = _app(db_session_factory, FakeSender())
    inbound = make_inbound("hi")

    with patch.object(TeamsApp, "_run_turn", AsyncMock()) as turn:
        await teams._admit(inbound)
        teams._unfenced.append(inbound)
        await teams._retry_unfenced()
        await _settle(teams)

    turn.assert_awaited_once()


async def test_a_typed_name_thread_reply_is_kept_for_a_replay(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    reply = dataclasses.replace(
        make_inbound("@daimon look", kind="channel"), unprompted=True, by_name=True
    )
    await _left_by_exited_process(db_session_factory, reply)
    gate = TeamsAdmissions(db_session_factory, TENANT, owner_key=uuid.uuid4().int >> 66)

    reclaimed = await gate.reclaim(now=datetime.now(UTC))

    assert reclaimed.replay == [reply], "it may start a turn, so a restart must not lose it"


@pytest.mark.parametrize("switch_on", [True, False])
async def test_a_stale_typed_name_reply_is_told_only_while_its_switch_is_on(
    db_session_factory: async_sessionmaker[AsyncSession], switch_on: bool
) -> None:
    reply = dataclasses.replace(
        make_inbound("@daimon look", kind="channel"), unprompted=True, by_name=True
    )
    await _left_by_exited_process(db_session_factory, reply)
    sender = FakeSender()

    with (
        patch.object(admissions_module, "REPLAY_MAX_AGE", timedelta(minutes=-1)),
        patch.object(TeamsApp, "_plain_text_mentions_on", AsyncMock(return_value=switch_on)),
    ):
        await _boot(_app(db_session_factory, sender))

    assert _texts(sender) == ([NOT_HELD] if switch_on else []), "told only if it still asks"


async def test_a_message_reaching_its_turn_during_the_drain_is_held_not_started(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """Admitted before the drain, routed after: a turn started now would be cut off."""
    sender = FakeSender()
    teams = _app(db_session_factory, sender)
    inbound = make_inbound("hi")
    assert await teams._admissions.claim(inbound, now=datetime.now(UTC))
    teams.draining = True
    ran: list[str] = []

    async def _turn(self: TeamsApp, inbound: TeamsInbound, tenant_id: uuid.UUID) -> None:
        ran.append(inbound.text)

    with patch.object(TeamsApp, "_run_turn", _turn):
        await teams._intake(inbound)
        assert ran == [], "no turn starts once the drain began"
        await _exit(teams)
        await _boot(_app(db_session_factory, FakeSender()))

    assert ran == ["hi"], "the next process runs it"
    assert _texts(sender) == [HOLDING], "and the chat is told once it is held"


async def test_a_reader_parses_a_failed_command_only_after_its_fence(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """A message another process has by now is not looked into any more."""
    teams = TeamsApp(
        runtime=build_teams_runtime(db_session_factory),
        sender=FakeSender(),
        commands={},
        bot_token=bot_token,
    )
    command = MagicMock(return_value=None)
    with (
        patch.object(TeamsApp, "_route", AsyncMock(side_effect=DaimonError("no"))),
        patch.object(TeamsApp, "_finish", AsyncMock(return_value=[])),
        patch.object(teams._private, "command", command),  # pyright: ignore[reportPrivateUsage]
    ):
        await teams._handle(make_inbound("hi"))  # pyright: ignore[reportPrivateUsage]
    command.assert_not_called()
