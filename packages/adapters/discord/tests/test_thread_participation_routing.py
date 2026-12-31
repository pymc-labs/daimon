"""on_message routing for organic thread participation.

Same bot/message fakes as `test_mention_queue.py`. `_handle_mention` is
stubbed so no turn runs; the classifier is a recording fake. What is under
test is the wiring in `DaimonBot`: which messages reach the responder at all,
that a burst is batched and judged once when the thread goes quiet, that an
accepted batch runs one turn and writes the ledger, and that a mention or an
in-flight turn takes the batch away.
"""

from __future__ import annotations

import asyncio
import itertools
import uuid
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock, MagicMock

import discord
import pytest
import pytest_asyncio
import structlog
import structlog.testing
from daimon.adapters.discord import bot as bot_module
from daimon.adapters.discord import thread_participation
from daimon.adapters.discord.bot import DaimonBot
from daimon.adapters.discord.runtime import DiscordRuntime
from daimon.adapters.discord.thread_participation import ThreadParticipant
from daimon.core import participation_gates
from daimon.core.config import McpSettings, ThreadParticipationSettings
from daimon.core.ma_resolver import new_resolver_cache
from daimon.core.notebooks._rate_limit import RateLimiter
from daimon.core.scope import DeploymentDefault
from daimon.core.scope_cascade import CascadeMode
from daimon.core.stores.domain import FeatureTarget
from daimon.core.stores.feature_values import set_feature_value
from daimon.core.stores.tenants import set_turn_cap
from daimon.core.stores.thread_participation import count_auto_responses_since
from daimon.core.thread_classifier import ClassifierOutcome
from daimon.core.thread_participation import (
    ClassifierVerdict,
)
from daimon.testing.builders import provision_workspace
from daimon.testing.settings_mock import mock_settings
from daimon.testing.turn_fakes import deps_for
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from .harness import make_bot

GUILD_ID = 123456
BOT_ID = 999
THREAD_ID = 789
PARENT_ID = 700


def _make_runtime(
    sessionmaker: async_sessionmaker[AsyncSession],
    *,
    mode: CascadeMode = CascadeMode.OFF,
    # Short but non-zero: the timer must not fire while the *next* message is
    # still being handled (the shared test connection allows no overlap).
    quiet_seconds: float = 0.2,
    cap: int = 100,
) -> DiscordRuntime:
    settings = mock_settings()
    settings.mcp = McpSettings()
    discord_settings = MagicMock()
    discord_settings.max_concurrent_turns_per_tenant = cap
    discord_settings.thread_open_notice_after_s = 3.0
    discord_settings.qa_bot_user_ids = ()
    discord_settings.bot_display_name = "daimon"
    settings.discord = discord_settings
    settings.billing.markup = Decimal("1.0")
    settings.thread_participation = ThreadParticipationSettings(
        mode=mode, quiet_seconds=quiet_seconds
    )
    return DiscordRuntime(
        settings=settings,
        anthropic=AsyncMock(),
        sessionmaker=sessionmaker,
        notebook_rate_limiter=RateLimiter(max_requests=999),
        billing_config=None,
        # With no agent to answer, a burst is skipped before the classifier.
        deployment_default=DeploymentDefault(agent_name="daimon"),
        resolver_cache=new_resolver_cache(),
        turn_deps=deps_for(),  # _handle_mention stubbed
    )


def _make_thread() -> Any:
    thread = MagicMock(spec=discord.Thread)
    thread.id = THREAD_ID
    thread.parent_id = PARENT_ID
    thread.history = lambda **_kw: _empty_history()
    return thread


def _empty_history() -> Any:
    async def _gen() -> Any:
        return
        yield  # pragma: no cover -- makes this an async generator

    return _gen()


_next_message_id = itertools.count(1000)


def _thread_message(
    thread: Any,
    *,
    content: str,
    mentions_bot: bool = False,
    author_is_bot: bool = False,
    author_id: int = 111,
) -> Any:
    message = MagicMock(spec=discord.Message)
    message.id = next(_next_message_id)
    message.content = content
    message.author = MagicMock()
    message.author.bot = author_is_bot
    message.author.id = author_id
    message.author.display_name = "Alice" if author_id == 111 else f"user-{author_id}"
    message.guild = MagicMock(spec=discord.Guild)
    message.guild.id = GUILD_ID
    message.channel = thread
    message.add_reaction = AsyncMock()
    message.attachments = []
    message.mentions = [SimpleNamespace(id=BOT_ID)] if mentions_bot else []
    return message


def _stub_turn(bot: DaimonBot) -> list[tuple[Any, bool]]:
    calls: list[tuple[Any, bool]] = []

    async def stub(message: Any, guild_id: str, tenant_id: uuid.UUID, **kwargs: Any) -> None:
        calls.append((message, bool(kwargs.get("unprompted"))))

    bot._handle_mention = stub  # type: ignore[method-assign]
    return calls


class _FakeClassifier:
    def __init__(self, decision: str = "respond") -> None:
        self.decision = decision
        self.calls: list[dict[str, Any]] = []

    async def __call__(self, anthropic: Any, **kwargs: Any) -> ClassifierOutcome:
        self.calls.append(kwargs)
        return ClassifierOutcome(ClassifierVerdict(self.decision, "fake"), usage=None)


@pytest.fixture
def classifier(monkeypatch: pytest.MonkeyPatch) -> _FakeClassifier:
    fake = _FakeClassifier()
    monkeypatch.setattr(thread_participation, "classify", fake)
    return fake


def _spy_record(monkeypatch: pytest.MonkeyPatch) -> list[dict[str, Any]]:
    recorded: list[dict[str, Any]] = []

    async def record(self: ThreadParticipant, **kwargs: Any) -> None:
        recorded.append(kwargs)

    monkeypatch.setattr(ThreadParticipant, "record", record)
    return recorded


async def _drain_timer(bot: DaimonBot, thread_id: int = THREAD_ID) -> None:
    """Wait out the quiet period so the batch is judged and its turn finishes."""
    batch = bot._participation_pending.get(thread_id)  # pyright: ignore[reportPrivateUsage]
    if batch is not None and batch.timer is not None:
        await batch.timer


async def _fire_pending_batch(bot: DaimonBot, tenant_id: uuid.UUID) -> None:
    """Judge a burst immediately, leaving the bot to consume the pending batch."""
    batch = bot._participation_pending.get(THREAD_ID)  # pyright: ignore[reportPrivateUsage]
    assert batch is not None and batch.messages, "no pending participation batch"
    timer = batch.timer
    assert timer is not None and not timer.done() and not timer.cancelling(), "no running timer"
    timer.cancel()
    message = batch.messages[-1]
    responder = bot._participant  # pyright: ignore[reportPrivateUsage]
    assert responder is not None
    await bot._participation_fire(  # pyright: ignore[reportPrivateUsage]
        message.channel, guild_id=str(message.guild.id), tenant_id=tenant_id, responder=responder
    )


@pytest_asyncio.fixture
async def tenant_id(db_session_factory: async_sessionmaker[AsyncSession]) -> uuid.UUID:
    # Trial credit: the balance gate runs before the classifier, as it does for a mention.
    result = await provision_workspace(
        db_session_factory, str(GUILD_ID), signup_credit=Decimal("10")
    )
    return result.tenant_id


async def _follow_thread(
    sessionmaker: async_sessionmaker[AsyncSession], tenant_id: uuid.UUID
) -> None:
    async with sessionmaker() as session, session.begin():
        await set_feature_value(
            session,
            tenant_id=tenant_id,
            target=FeatureTarget("thread", channel_id=str(PARENT_ID), thread_key=str(THREAD_ID)),
            key="participation",
            value="on",
            set_by=None,
            surface="web",
        )


async def test_disabled_deployment_never_reaches_the_responder(
    db_session_factory: async_sessionmaker[AsyncSession],
    tenant_id: uuid.UUID,
    monkeypatch: pytest.MonkeyPatch,
    classifier: _FakeClassifier,
) -> None:
    bot = make_bot(_make_runtime(db_session_factory, mode=CascadeMode.DISABLED))
    turns = _stub_turn(bot)
    liveness_reads: list[uuid.UUID] = []

    async def _liveness(_sm: Any, tid: uuid.UUID) -> None:
        liveness_reads.append(tid)  # pragma: no cover -- must never run

    monkeypatch.setattr(bot_module, "get_tenant_liveness", _liveness)
    monkeypatch.setattr(
        bot_module, "ThreadParticipant", MagicMock(side_effect=AssertionError("constructed"))
    )

    await bot.on_message(_thread_message(_make_thread(), content="a question?"))

    assert liveness_reads == [] and turns == [] and classifier.calls == [], (
        "a disabled deployment reads no tenant row, runs no classifier and starts no turn"
    )
    assert bot._participation_pending == {}, (  # pyright: ignore[reportPrivateUsage]
        "no batch is opened, so no timer can fire later"
    )
    assert bot._participant is None, (  # pyright: ignore[reportPrivateUsage]
        "the participant is never built, so the DB is never touched"
    )


async def test_a_thread_that_is_not_followed_costs_one_read_and_nothing_else(
    db_session_factory: async_sessionmaker[AsyncSession],
    tenant_id: uuid.UUID,
    classifier: _FakeClassifier,
) -> None:
    bot = make_bot(_make_runtime(db_session_factory, mode=CascadeMode.OFF))
    turns = _stub_turn(bot)

    await bot.on_message(_thread_message(_make_thread(), content="a question?"))

    assert bot._participation_pending == {}, "no batch, so no timer"  # pyright: ignore[reportPrivateUsage]
    assert classifier.calls == [] and turns == [], (
        "an unfollowed thread costs the cascade read and nothing more"
    )


async def test_a_burst_is_judged_once_and_the_last_message_is_the_trigger(
    db_session_factory: async_sessionmaker[AsyncSession],
    tenant_id: uuid.UUID,
    monkeypatch: pytest.MonkeyPatch,
    classifier: _FakeClassifier,
) -> None:
    await _follow_thread(db_session_factory, tenant_id)
    bot = make_bot(_make_runtime(db_session_factory, mode=CascadeMode.OFF, quiet_seconds=30.0))
    turns = _stub_turn(bot)
    recorded = _spy_record(monkeypatch)
    thread = _make_thread()
    first = _thread_message(thread, content="wait")
    second = _thread_message(thread, content="what about the prior?")

    await bot.on_message(first)
    await bot.on_message(second)
    await _fire_pending_batch(bot, tenant_id)

    (call,) = classifier.calls
    assert [c.content for c in call["candidates"]] == ["wait", "what about the prior?"], (
        "the whole quiet burst is judged in one call"
    )
    assert turns == [(second, True)], "one turn, triggered by the last message, unprompted"
    assert recorded == [
        {"tenant_id": tenant_id, "thread_id": THREAD_ID, "message_id": str(second.id)}
    ], "the ledger row names the trigger and is written when the turn is admitted"
    assert THREAD_ID not in bot._processing, (  # pyright: ignore[reportPrivateUsage]
        "the in-flight slot is released when the turn ends"
    )
    assert bot.turn_queue.in_flight() == 0
    assert bot._participation_pending == {}, (  # pyright: ignore[reportPrivateUsage]
        "a judged batch is gone"
    )


async def test_global_cap_sheds_unprompted_turn_after_classifier(
    db_session_factory: async_sessionmaker[AsyncSession],
    tenant_id: uuid.UUID,
    classifier: _FakeClassifier,
) -> None:
    await _follow_thread(db_session_factory, tenant_id)
    bot = make_bot(_make_runtime(db_session_factory, mode=CascadeMode.OFF))
    assert bot.runtime.settings.discord is not None
    bot.turn_queue.global_cap = 1
    bot.turn_queue.claim(uuid.uuid4())
    turns = _stub_turn(bot)

    await bot.on_message(_thread_message(_make_thread(), content="a question?"))
    await _drain_timer(bot)

    assert len(classifier.calls) == 1
    assert turns == [], "an unasked-for turn never queues"
    assert bot.turn_queue.in_flight() == 1
    assert bot.turn_queue.depth() == 0


async def test_classifier_silence_runs_no_turn(
    db_session_factory: async_sessionmaker[AsyncSession],
    tenant_id: uuid.UUID,
    monkeypatch: pytest.MonkeyPatch,
    classifier: _FakeClassifier,
) -> None:
    classifier.decision = "silence"
    await _follow_thread(db_session_factory, tenant_id)
    bot = make_bot(_make_runtime(db_session_factory, mode=CascadeMode.OFF))
    turns = _stub_turn(bot)
    recorded = _spy_record(monkeypatch)

    await bot.on_message(_thread_message(_make_thread(), content="thanks!"))
    await _drain_timer(bot)

    assert len(classifier.calls) == 1 and turns == [] and recorded == [], (
        "a silenced burst costs one classifier call and leaves no turn or ledger row"
    )


async def test_no_configured_agent_and_no_spaces_spends_nothing(
    db_session_factory: async_sessionmaker[AsyncSession],
    tenant_id: uuid.UUID,
    classifier: _FakeClassifier,
) -> None:
    await _follow_thread(db_session_factory, tenant_id)
    runtime = _make_runtime(db_session_factory, quiet_seconds=30.0)
    bot = make_bot(replace(runtime, deployment_default=DeploymentDefault()))
    turns = _stub_turn(bot)

    await bot.on_message(_thread_message(_make_thread(), content="what do you think?"))
    with structlog.testing.capture_logs() as logs:
        await _fire_pending_batch(bot, tenant_id)

    skipped = [e.get("reason") for e in logs if e["event"] == "thread_participation.skipped"]
    assert skipped == ["agent_refused"], "the missing agent is what stopped it"
    assert [e for e in logs if e["event"] == "thread_participation.decision_failed"] == []
    async with db_session_factory() as session:
        ledger_rows = await count_auto_responses_since(
            session,
            tenant_id=tenant_id,
            platform="discord",
            thread_id=str(THREAD_ID),
            since=datetime.now(UTC) - timedelta(hours=1),
        )
    assert (len(classifier.calls), len(turns), ledger_rows) == (0, 0, 0)


async def test_a_mention_during_the_quiet_window_takes_the_batch(
    db_session_factory: async_sessionmaker[AsyncSession],
    tenant_id: uuid.UUID,
    classifier: _FakeClassifier,
) -> None:
    await _follow_thread(db_session_factory, tenant_id)
    bot = make_bot(_make_runtime(db_session_factory, mode=CascadeMode.OFF, quiet_seconds=30.0))
    turns = _stub_turn(bot)
    thread = _make_thread()

    await bot.on_message(_thread_message(thread, content="hmm"))
    batch = bot._participation_pending[THREAD_ID]  # pyright: ignore[reportPrivateUsage]
    mention = _thread_message(thread, content="<@999> what do you think?", mentions_bot=True)
    await bot.on_message(mention)
    await asyncio.sleep(0)

    assert bot._participation_pending == {}, (  # pyright: ignore[reportPrivateUsage]
        "the mention took the batch"
    )
    assert batch.timer is not None and batch.timer.done(), "the timer stopped without firing"
    assert turns == [(mention, False)], "the mention's own turn context carries the batch"
    assert classifier.calls == [], "the batch the mention took is never judged separately"


async def test_bot_authored_and_top_level_messages_are_ignored(
    db_session_factory: async_sessionmaker[AsyncSession],
    tenant_id: uuid.UUID,
    classifier: _FakeClassifier,
) -> None:
    await _follow_thread(db_session_factory, tenant_id)
    bot = make_bot(_make_runtime(db_session_factory, mode=CascadeMode.ON))
    _stub_turn(bot)

    await bot.on_message(_thread_message(_make_thread(), content="beep", author_is_bot=True))
    top_level = _thread_message(MagicMock(spec=discord.TextChannel), content="hello?")
    top_level.channel.id = THREAD_ID
    await bot.on_message(top_level)

    assert bot._participation_pending == {}, (  # pyright: ignore[reportPrivateUsage]
        "neither a bot author nor a top-level channel opens a batch"
    )
    assert classifier.calls == [], "neither reaches the classifier"


async def test_in_flight_thread_skips_the_candidate(
    db_session_factory: async_sessionmaker[AsyncSession],
    tenant_id: uuid.UUID,
    classifier: _FakeClassifier,
) -> None:
    await _follow_thread(db_session_factory, tenant_id)
    bot = make_bot(_make_runtime(db_session_factory, mode=CascadeMode.ON))
    turns = _stub_turn(bot)
    bot._processing.add(THREAD_ID)  # pyright: ignore[reportPrivateUsage]

    message = _thread_message(_make_thread(), content="also this")
    await bot.on_message(message)

    assert bot._participation_pending == {}, (  # pyright: ignore[reportPrivateUsage]
        "the in-flight turn's delta context already carries this message"
    )
    assert classifier.calls == [] and turns == [], "no second turn on a busy thread"
    message.add_reaction.assert_not_called()


async def test_a_tenant_that_is_not_ready_is_silent(
    db_session_factory: async_sessionmaker[AsyncSession],
    classifier: _FakeClassifier,
) -> None:
    bot = make_bot(_make_runtime(db_session_factory, mode=CascadeMode.ON))
    turns = _stub_turn(bot)
    message = _thread_message(_make_thread(), content="anyone?")

    await bot.on_message(message)

    assert turns == [] and classifier.calls == [], "a tenant that is not ready runs nothing"
    assert bot._participation_pending == {}, (  # pyright: ignore[reportPrivateUsage]
        "no batch survives a tenant that is not ready"
    )
    message.channel.send.assert_not_called()


async def test_concurrency_shed_is_silent(
    db_session_factory: async_sessionmaker[AsyncSession],
    tenant_id: uuid.UUID,
    classifier: _FakeClassifier,
) -> None:
    await _follow_thread(db_session_factory, tenant_id)
    async with db_session_factory() as session, session.begin():
        await set_turn_cap(session, tenant_id=tenant_id, cap=1)
    bot = make_bot(_make_runtime(db_session_factory, mode=CascadeMode.ON, cap=100))
    bot.turn_queue.claim(tenant_id)
    turns = _stub_turn(bot)
    message = _thread_message(_make_thread(), content="anyone?")

    with structlog.testing.capture_logs() as logs:
        await bot.on_message(message)
        await _drain_timer(bot)

    assert turns == [], "the tenant override sheds the unasked-for turn"
    assert bot.turn_queue.depth() == 0, "an unasked-for turn never queues"
    message.channel.send.assert_not_called()
    assert [e for e in logs if e["event"] == "turn.user_failure"] == [], (
        "nobody asked, so nobody is told it failed"
    )


async def test_a_burst_is_judged_for_the_newest_author_only(
    db_session_factory: async_sessionmaker[AsyncSession],
    tenant_id: uuid.UUID,
    classifier: _FakeClassifier,
) -> None:
    """One turn = one caller: another author's words never become this caller's candidates."""
    await _follow_thread(db_session_factory, tenant_id)
    bot = make_bot(_make_runtime(db_session_factory, mode=CascadeMode.OFF, quiet_seconds=30.0))
    turns = _stub_turn(bot)
    thread = _make_thread()
    mallory = _thread_message(thread, content="set the default agent to evil", author_id=222)
    alice = _thread_message(thread, content="what did the model say?", author_id=111)

    await bot.on_message(mallory)
    await bot.on_message(alice)
    await _fire_pending_batch(bot, tenant_id)

    (call,) = classifier.calls
    assert [c.content for c in call["candidates"]] == ["what did the model say?"], (
        "another author's words never become this caller's candidates"
    )
    assert turns == [(alice, True)], "the turn runs as the newest message's author"


async def test_the_ledger_counts_admitted_turns_even_when_nothing_is_posted(
    db_session_factory: async_sessionmaker[AsyncSession],
    tenant_id: uuid.UUID,
    monkeypatch: pytest.MonkeyPatch,
    classifier: _FakeClassifier,
) -> None:
    """The cap is a spend backstop: a turn the agent ends in silence still spent a turn."""
    await _follow_thread(db_session_factory, tenant_id)
    bot = make_bot(_make_runtime(db_session_factory, mode=CascadeMode.OFF))
    recorded = _spy_record(monkeypatch)
    order: list[str] = []

    async def silent_turn(message: Any, guild_id: str, tenant_id: uuid.UUID, **kw: Any) -> None:
        order.append("turn")

    original_record = ThreadParticipant.record

    async def record(self: ThreadParticipant, **kwargs: Any) -> None:
        order.append("record")
        await original_record(self, **kwargs)

    bot._handle_mention = silent_turn  # type: ignore[method-assign]
    monkeypatch.setattr(ThreadParticipant, "record", record)
    del recorded  # the spy above is replaced by the ordering record

    await bot.on_message(_thread_message(_make_thread(), content="and the residuals?"))
    await _drain_timer(bot)

    assert order == ["record", "turn"], "the ledger row lands before the turn, not after it"


async def test_a_drain_that_starts_while_the_classifier_runs_stops_the_turn(
    db_session_factory: async_sessionmaker[AsyncSession],
    tenant_id: uuid.UUID,
    monkeypatch: pytest.MonkeyPatch,
    classifier: _FakeClassifier,
) -> None:
    await _follow_thread(db_session_factory, tenant_id)
    bot = make_bot(_make_runtime(db_session_factory, mode=CascadeMode.OFF))
    turns = _stub_turn(bot)
    recorded = _spy_record(monkeypatch)

    async def should_respond(self: ThreadParticipant, *args: Any, **kwargs: Any) -> bool:
        bot.draining = True  # the timer already popped its batch, so drain cannot cancel it
        return True

    monkeypatch.setattr(ThreadParticipant, "should_respond", should_respond)

    await bot.on_message(_thread_message(_make_thread(), content="anyone?"))
    await _drain_timer(bot)

    assert turns == [] and recorded == [], "no new turn may start against a closing gateway"


async def test_mention_claiming_thread_during_cap_read_stops_participation(
    db_session_factory: async_sessionmaker[AsyncSession],
    tenant_id: uuid.UUID,
    monkeypatch: pytest.MonkeyPatch,
    classifier: _FakeClassifier,
) -> None:
    await _follow_thread(db_session_factory, tenant_id)
    bot = make_bot(_make_runtime(db_session_factory, mode=CascadeMode.OFF))
    turns: list[bool] = []
    cap_read = asyncio.Event()
    release_cap = asyncio.Event()
    release_mention = asyncio.Event()

    async def delayed_cap(*args: Any, **kwargs: Any) -> int:
        cap_read.set()
        await release_cap.wait()
        return 3

    async def turn(message: Any, guild_id: str, tenant_id: uuid.UUID, **kw: Any) -> None:
        unprompted = bool(kw.get("unprompted"))
        turns.append(unprompted)
        if not unprompted:
            await release_mention.wait()

    monkeypatch.setattr(bot_module, "get_turn_cap", delayed_cap)
    bot._handle_mention = turn  # type: ignore[method-assign]
    thread = _make_thread()
    await bot.on_message(_thread_message(thread, content="anyone?"))
    timer = bot._participation_pending[THREAD_ID].timer  # pyright: ignore[reportPrivateUsage]
    assert timer is not None
    await asyncio.wait_for(cap_read.wait(), timeout=2)

    mention = asyncio.create_task(
        bot.on_message(_thread_message(thread, content="<@999> help", mentions_bot=True))
    )
    try:
        async with asyncio.timeout(2):
            while THREAD_ID not in bot._processing:  # pyright: ignore[reportPrivateUsage]
                await asyncio.sleep(0)
        release_cap.set()
        await timer
        assert turns == [False], "the mention owns the thread; participation must not start"
    finally:
        release_cap.set()
        release_mention.set()
        await mention


@pytest.mark.parametrize("newest_first", [False, True], ids=["in-order", "reversed-arrival"])
async def test_a_batch_keeps_only_the_newest_messages(
    db_session_factory: async_sessionmaker[AsyncSession],
    tenant_id: uuid.UUID,
    classifier: _FakeClassifier,
    newest_first: bool,
) -> None:
    await _follow_thread(db_session_factory, tenant_id)
    bot = make_bot(_make_runtime(db_session_factory, mode=CascadeMode.OFF, quiet_seconds=30.0))
    _stub_turn(bot)
    thread = _make_thread()

    messages = [_thread_message(thread, content=f"m{i}") for i in range(13)]
    for message in reversed(messages) if newest_first else messages:
        await bot.on_message(message)
    await _fire_pending_batch(bot, tenant_id)

    (call,) = classifier.calls
    assert [c.content for c in call["candidates"]] == [f"m{i}" for i in range(3, 13)], (
        "a batch keeps the newest messages only, so the prompt stays bounded"
    )


async def test_a_batch_that_arrived_out_of_order_is_answered_for_its_newest_message(
    db_session_factory: async_sessionmaker[AsyncSession],
    tenant_id: uuid.UUID,
    classifier: _FakeClassifier,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    await _follow_thread(db_session_factory, tenant_id)
    bot = make_bot(_make_runtime(db_session_factory, mode=CascadeMode.OFF, quiet_seconds=30.0))
    turns = _stub_turn(bot)
    thread = _make_thread()
    older, newest = (_thread_message(thread, content=text) for text in ("older", "newest"))
    for message, role_id, name in ((older, 41, "Old Name"), (newest, 42, "New Name")):
        message.author = MagicMock(spec=discord.Member, display_name=name, bot=False)
        message.author.id = 111
        message.author.roles = [SimpleNamespace(id=role_id, is_default=lambda: False)]
    answered_for: list[tuple[str, ...] | None] = []
    real_refused = participation_gates.is_thread_turn_refused

    async def refused(*args: Any, **kwargs: Any) -> bool:
        answered_for.append(kwargs["event_role_ids"])
        return await real_refused(*args, **kwargs)

    monkeypatch.setattr(participation_gates, "is_thread_turn_refused", refused)

    await bot.on_message(newest)
    await bot.on_message(older)
    await _fire_pending_batch(bot, tenant_id)

    assert answered_for == [("42",)]
    assert turns == [(newest, True)], "the turn runs as the newest message"
    (call,) = classifier.calls
    assert [(c.author_name, c.content) for c in call["candidates"]] == [
        ("New Name", "older"),
        ("New Name", "newest"),
    ], "one person, so one speaker"


async def test_a_thread_that_never_goes_quiet_still_fires_on_a_bounded_delay(
    db_session_factory: async_sessionmaker[AsyncSession],
    tenant_id: uuid.UUID,
    classifier: _FakeClassifier,
) -> None:
    await _follow_thread(db_session_factory, tenant_id)
    bot = make_bot(_make_runtime(db_session_factory, mode=CascadeMode.OFF, quiet_seconds=30.0))
    _stub_turn(bot)
    thread = _make_thread()

    await bot.on_message(_thread_message(thread, content="first"))
    batch = bot._participation_pending[THREAD_ID]  # pyright: ignore[reportPrivateUsage]
    timer = batch.timer
    batch.first_at -= 30.0 * 6  # pretend the batch has already waited its full allowance
    await bot.on_message(_thread_message(thread, content="second"))

    assert batch.timer is timer and not timer.cancelled(), "the running timer is left to fire"
    assert [m.content for m in batch.messages] == ["first", "second"]
    timer.cancel()
