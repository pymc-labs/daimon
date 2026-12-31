"""The desk that serves a turn's helper asks: stopping, failing, the card, the folder."""

import asyncio
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast

import pytest
from daimon.core import helpers
from daimon.core.helper_folder import FOLDER_FULL, MAX_FOLDER_BYTES, MAX_FOLDER_FILES
from daimon.core.helper_spend import UNREPORTED_USD
from daimon.core.helpers import (
    MAX_REPLY_CHARS,
    MAX_RUNNING,
    _Desk,  # pyright: ignore[reportPrivateUsage]
)
from daimon.core.output_runtime import SessionOutput
from daimon.core.self_helpers import TURN_BUDGET_USD
from daimon.core.stores import helper_asks, helper_folder
from daimon.core.stores.domain import HelperAskRow, Role, TurnOriginRow
from daimon.core.stores.file_uploads import MAX_UPLOAD_BYTES
from daimon.core.stores.turn_origins import create_origin, mark_serving_helpers
from daimon.core.turn.admission import AdmitRequest
from daimon.core.turn.outcomes import HelperLine, TurnObservation
from daimon.testing.eventually import eventually
from daimon.testing.factories import make_account, make_tenant
from daimon.testing.gemini_outputs import gemini_outputs
from daimon.testing.session_outputs import SessionOutputs
from daimon.testing.turn_fakes import deps_for
from daimon.testing.usage_calls import MODEL_CALL_USD, model_call
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

pytestmark = pytest.mark.usefixtures("fast_poll")

LEAD = "ag_lead"
TOKEN = "folder-token"


async def _origin(sm: async_sessionmaker[AsyncSession], *, folder: bool = False) -> TurnOriginRow:
    async with sm.begin() as session:
        tenant = await make_tenant(session)
        account = await make_account(session, tenant=tenant)
        now = datetime.now(UTC)
        origin = await create_origin(
            session,
            tenant_id=tenant.id,
            account_id=account.id,
            platform="slack",
            parent_channel_id="C1",
            thread_id="1.2",
            responder_ma_agent_id=LEAD,
            responder_name="lead",
            configuration_target_ma_agent_id=None,
            configuration_target_name=None,
            role=Role.USER,
            sender_foreign=False,
            shared_channel=False,
            expires_at=now + timedelta(minutes=10),
            now=now,
        )
        if folder:
            await mark_serving_helpers(session, origin_id=origin.id, folder_token=TOKEN)
        return origin


async def _ask(
    sm: async_sessionmaker[AsyncSession],
    origin: TurnOriginRow,
    text: str,
    *,
    agent: str = "ag_a",
    name: str | None = None,
    title: str | None = None,
    lane_kind: Any = None,
    lane: str | None = None,
) -> HelperAskRow:
    async with sm.begin() as session:
        return await helper_asks.create_ask(
            session,
            tenant_id=origin.tenant_id,
            origin_id=origin.id,
            helper_agent_id=agent,
            helper_name=name or agent,
            message=text,
            now=datetime.now(UTC),
            title=title,
            lane_kind=lane_kind,
            lane=lane,
        )


def _desk(
    sm: async_sessionmaker[AsyncSession],
    origin: TurnOriginRow,
    runner: Any,
    *,
    folder: bool = False,
    observation: TurnObservation | None = None,
) -> _Desk:
    return _Desk(
        deps=deps_for(sm=sm),
        request=cast(
            AdmitRequest,
            SimpleNamespace(
                tenant_id=origin.tenant_id, platform="slack", channel_id="C1", external_user_id="U"
            ),
        ),
        origin=origin,
        asker_name="lead",
        deadline=datetime.now(UTC) + timedelta(minutes=5),
        confirm_write=None,
        provider_action=None,
        self_id=LEAD,
        folder_token=TOKEN if folder else None,
        observation=observation,
        runner=runner,
    )


async def _statuses(sm: async_sessionmaker[AsyncSession], origin: TurnOriginRow) -> dict[str, str]:
    async with sm() as session:
        asks = await helper_asks.list_asks(session, tenant_id=origin.tenant_id, origin_id=origin.id)
    return {ask.message: ask.status for ask in asks}


async def _until(
    sm: async_sessionmaker[AsyncSession], origin: TurnOriginRow, want: dict[str, str]
) -> None:
    async def check() -> bool:
        return await _statuses(sm, origin) == want

    assert await eventually(check), f"asks should reach {want}, not {await _statuses(sm, origin)}"


async def test_a_stopped_helper_is_cancelled_and_frees_its_place(
    db_committing_engine: AsyncEngine,
) -> None:
    sm = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    origin = await _origin(sm)
    cancelled: list[str] = []

    async def runner(ask: HelperAskRow, cancel: asyncio.Event, lane: str | None):
        if ask.message == "quick":
            return "done", "ok"
        await cancel.wait()
        cancelled.append(ask.message)
        raise RuntimeError("cut off")  # Told to stop, it is stopped however its turn ended.

    for number in range(MAX_RUNNING):
        await _ask(sm, origin, f"slow{number}", agent=f"ag_{number}")
    await _ask(sm, origin, "quick", agent="ag_quick")
    desk = _desk(sm, origin, runner)
    serving = asyncio.create_task(desk.serve())
    try:
        await _until(
            sm,
            origin,
            {"slow0": "running", "slow1": "running", "slow2": "running", "quick": "queued"},
        )
        async with sm.begin() as session:
            await helper_asks.request_stop(
                session, origin_id=origin.id, conversation="ag_0", now=datetime.now(UTC)
            )
        await _until(
            sm,
            origin,
            {"slow0": "stopped", "slow1": "running", "slow2": "running", "quick": "done"},
        )
        assert cancelled == ["slow0"], "only the stopped helper's turn is cancelled"
    finally:
        serving.cancel()
        await asyncio.gather(serving, return_exceptions=True)
        await desk.stop()


async def test_a_message_to_a_running_helper_waits_until_its_reply_ends(
    db_committing_engine: AsyncEngine,
) -> None:
    sm = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    origin = await _origin(sm)
    first_over = asyncio.Event()

    async def runner(ask: HelperAskRow, cancel: asyncio.Event, lane: str | None):
        if ask.message == "first":
            await first_over.wait()
        return "done", ask.message

    await _ask(sm, origin, "first")
    await _ask(sm, origin, "second")
    desk = _desk(sm, origin, runner)
    serving = asyncio.create_task(desk.serve())
    try:
        await _until(sm, origin, {"first": "running", "second": "queued"})
        first_over.set()
        await _until(sm, origin, {"first": "done", "second": "done"})
    finally:
        serving.cancel()
        await asyncio.gather(serving, return_exceptions=True)
        await desk.stop()


async def test_a_helper_still_running_when_its_turn_ends_is_stopped(
    db_committing_engine: AsyncEngine,
) -> None:
    sm = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    origin = await _origin(sm)

    async def runner(ask: HelperAskRow, cancel: asyncio.Event, lane: str | None):
        await cancel.wait()
        return "stopped", "stopped"

    await _ask(sm, origin, "slow")
    desk = _desk(sm, origin, runner)
    serving = asyncio.create_task(desk.serve())
    await _until(sm, origin, {"slow": "running"})
    serving.cancel()
    await asyncio.gather(serving, return_exceptions=True)
    await desk.stop()

    assert await _statuses(sm, origin) == {"slow": "stopped"}, "its work ends with the turn"


async def test_helpers_are_told_to_stop_before_time_is_up_and_none_starts_after(
    db_committing_engine: AsyncEngine, monkeypatch: pytest.MonkeyPatch
) -> None:
    """One that somebody had stopped already says so, not that it ran out of time."""
    sm = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    origin = await _origin(sm)
    told, end = list[str](), asyncio.Event()

    async def runner(ask: HelperAskRow, cancel: asyncio.Event, lane: str | None):
        await cancel.wait()
        told.append(ask.message)
        await end.wait()
        raise RuntimeError("cut off")

    async def heard(*asks: str) -> bool:
        async def check() -> bool:
            return told == [*asks]

        return await eventually(check)

    for name in ("unwanted", "slow"):
        await _ask(sm, origin, name, agent=f"ag_{name}")
    desk = _desk(sm, origin, runner)
    serving = asyncio.create_task(desk.serve())
    try:
        await _until(sm, origin, {"unwanted": "running", "slow": "running"})
        async with sm.begin() as session:
            await helper_asks.request_stop(
                session, origin_id=origin.id, conversation="ag_unwanted", now=datetime.now(UTC)
            )
        assert await heard("unwanted")
        loop = asyncio.get_running_loop()  # 290 of the desk's 300 seconds pass.
        monkeypatch.setattr(loop, "time", lambda now=loop.time: now() + 290)
        assert await heard("unwanted", "slow")
        await _ask(sm, origin, "another", agent="ag_another")
        await _until(sm, origin, {"unwanted": "running", "slow": "running", "another": "failed"})
        end.set()
        await _until(sm, origin, {"unwanted": "stopped", "slow": "failed", "another": "failed"})
    finally:
        serving.cancel()
        await asyncio.gather(serving, return_exceptions=True)
        await desk.stop()
    async with sm() as session:
        asks = await helper_asks.list_asks(session, tenant_id=origin.tenant_id, origin_id=origin.id)
    assert {ask.message: ask.reply for ask in asks} == {
        "unwanted": "ag_unwanted was stopped before it finished.",
        "slow": "ag_slow ran out of time before it finished.",
        "another": helpers.NO_TIME_LEFT,
    }
    assert told == ["unwanted", "slow"], "the last one never started"


async def test_a_helper_stopped_by_its_turns_end_is_not_asked_for_files(
    db_committing_engine: AsyncEngine,
) -> None:
    """The folder goes with the turn, and on Claude looking would hold its end for seconds."""
    sm = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    origin = await _origin(sm, folder=True)

    async def runner(ask: HelperAskRow, cancel: asyncio.Event, lane: str | None):
        desk.outputs[ask.id] = SessionOutputs({"half.txt": b"half"})
        await cancel.wait()
        return "stopped", "stopped"

    await _ask(sm, origin, "slow")
    desk = _desk(sm, origin, runner, folder=True)
    serving = asyncio.create_task(desk.serve())
    await _until(sm, origin, {"slow": "running"})
    serving.cancel()
    await asyncio.gather(serving, return_exceptions=True)
    await desk.stop()

    assert await _statuses(sm, origin) == {"slow": "stopped"}
    async with sm() as session:
        assert await helper_folder.list_files(session, origin_id=origin.id) == []


async def test_a_helper_that_fails_frees_its_place_for_its_next_ask(
    db_committing_engine: AsyncEngine,
) -> None:
    sm = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    origin = await _origin(sm)

    async def runner(ask: HelperAskRow, cancel: asyncio.Event, lane: str | None):
        if ask.message == "boom":
            raise RuntimeError("the provider fell over")
        return "done", "ok"

    await _ask(sm, origin, "boom")
    await _ask(sm, origin, "again")
    desk = _desk(sm, origin, runner)
    serving = asyncio.create_task(desk.serve())
    try:
        await _until(sm, origin, {"boom": "failed", "again": "done"})
    finally:
        serving.cancel()
        await asyncio.gather(serving, return_exceptions=True)
        await desk.stop()


async def test_an_ask_no_task_serves_is_closed_by_the_next_poll(
    db_committing_engine: AsyncEngine,
) -> None:
    """A turn whose task died without closing its ask (the database was away) does not hold
    its place for ever."""
    sm = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    origin = await _origin(sm)
    await _ask(sm, origin, "lost")
    async with sm.begin() as session:
        await helper_asks.claim_queued(session, origin_id=origin.id, skip_conversations=(), limit=1)
    desk = _desk(sm, origin, None)
    serving = asyncio.create_task(desk.serve())
    try:
        await _until(sm, origin, {"lost": "failed"})
    finally:
        serving.cancel()
        await asyncio.gather(serving, return_exceptions=True)
        await desk.stop()


async def test_the_card_shows_each_conversation_once_first_asked_first(
    db_committing_engine: AsyncEngine,
) -> None:
    sm = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    origin = await _origin(sm)
    observation = TurnObservation(sm, origin.tenant_id, "slack")

    async def runner(ask: HelperAskRow, cancel: asyncio.Event, lane: str | None):
        return "done", "ok"

    await _ask(sm, origin, "one", name="Ada", title="Check sources")
    await _ask(sm, origin, "two", agent=LEAD, name="Your copy", lane_kind="self")
    await _ask(sm, origin, "three", name="Ada", title="Check sources again")
    desk = _desk(sm, origin, runner, observation=observation)
    serving = asyncio.create_task(desk.serve())
    try:

        async def shown() -> bool:
            return observation.helpers == (
                HelperLine("Ada", "Check sources again", "done"),
                HelperLine("Copy", None, "done"),
            )

        assert await eventually(shown), f"one line per conversation: {observation.helpers}"
    finally:
        serving.cancel()
        await asyncio.gather(serving, return_exceptions=True)
        await desk.stop()


async def test_what_each_asks_turn_used_goes_on_the_asking_turn_until_the_desk_stops(
    db_committing_engine: AsyncEngine,
) -> None:
    sm = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    origin = await _origin(sm)
    observation = TurnObservation(sm, origin.tenant_id, "slack")
    turns: dict[str, TurnObservation] = {}

    async def runner(ask: HelperAskRow, cancel: asyncio.Event, lane: str | None):
        turn = turns[ask.message] = TurnObservation(
            sm, origin.tenant_id, "slack", session_id="helper"
        )
        turn.note_usage(
            model_call(origin.tenant_id, ask.message, session_id="helper"), metered=True
        )
        desk.turns[ask.id] = turn
        return "done", "ok"

    # One helper asked twice: each of its turns counts.
    await _ask(sm, origin, "one", name="Ada")
    await _ask(sm, origin, "two", name="Ada")
    desk = _desk(sm, origin, runner, observation=observation)
    serving = asyncio.create_task(desk.serve())
    call = Decimal(MODEL_CALL_USD)

    async def counted(usd: Decimal) -> bool:
        return observation.side_cost(Decimal(1)) == (usd, True)

    try:
        assert await eventually(lambda: counted(2 * call)), (
            f"both turns of one helper count: {observation.side_costs}"
        )
        # A provider that reports late: the next poll counts it.
        turns["one"].note_usage(model_call(origin.tenant_id, "late", session_id="helper"))
        assert await eventually(lambda: counted(3 * call)), (
            f"a cost reported after the turn ended is counted: {observation.side_costs}"
        )
    finally:
        serving.cancel()
        await asyncio.gather(serving, return_exceptions=True)
        turns["two"].note_usage(model_call(origin.tenant_id, "last", session_id="helper"))
        await desk.stop()
    assert observation.side_cost(Decimal(1)) == (4 * call, True), "stopping counts it once more"


async def test_an_ask_from_the_previous_releases_tool_runs_as_a_fresh_copy(
    db_committing_engine: AsyncEngine,
) -> None:
    """That tool has no lanes: each ask to the asking agent itself is a copy of its own."""
    sm = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    origin = await _origin(sm)
    lanes: list[tuple[str, str | None]] = []

    async def runner(ask: HelperAskRow, cancel: asyncio.Event, lane: str | None):
        lanes.append((ask.message, ask.lane))
        return "done", "ok"

    await _ask(sm, origin, "first", agent=LEAD)
    await _ask(sm, origin, "second", agent=LEAD)
    desk = _desk(sm, origin, runner)
    serving = asyncio.create_task(desk.serve())
    try:
        await _until(sm, origin, {"first": "done", "second": "done"})
    finally:
        serving.cancel()
        await asyncio.gather(serving, return_exceptions=True)
        await desk.stop()
    assert lanes == [("first", "self~1"), ("second", "self~2")]


async def _running(
    sm: async_sessionmaker[AsyncSession], origin: TurnOriginRow, ask: HelperAskRow
) -> HelperAskRow:
    async with sm.begin() as session:
        [claimed] = await helper_asks.claim_queued(
            session, origin_id=origin.id, skip_conversations=(), limit=20
        )
    assert claimed.id == ask.id
    return claimed


async def test_what_a_helper_saves_as_outputs_goes_to_its_own_directory(
    db_committing_engine: AsyncEngine,
) -> None:
    sm = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    origin = await _origin(sm, folder=True)
    desk = _desk(sm, origin, None, folder=True)
    first = await _running(
        sm, origin, await _ask(sm, origin, "m", agent="ag_a", title="Check sources")
    )
    async with sm.begin() as session:
        await helper_folder.write_files(
            session,
            access=helper_folder.FolderAccess(origin.id, origin.tenant_id, first.id),
            files=_files({"pushed.png": b"PNG"}),
            keep_newer=False,
            now=datetime.now(UTC),
        )
    second = await _running(
        sm, origin, await _ask(sm, origin, "n", agent="ag_b", title="Check sources")
    )

    outputs = SessionOutputs({"pushed.png": b"PNG", "chart.png": b"PNG2", "notes.md": b"hi"})
    note = await desk._collect(first, outputs)  # pyright: ignore[reportPrivateUsage]
    await desk._collect(second, SessionOutputs({"chart.png": b"other"}))  # pyright: ignore[reportPrivateUsage]

    async with sm() as session:
        held = {
            f.path: f.ask_id for f in await helper_folder.list_files(session, origin_id=origin.id)
        }
    assert note == ""
    assert held == {
        "pushed.png": first.id,
        "Check_sources/chart.png": first.id,
        "Check_sources/notes.md": first.id,
        "Check_sources-2/chart.png": second.id,
    }, (
        "a file the helper already put in the folder is not added again; two helpers, two directories"
    )


async def test_files_that_cannot_be_added_are_named_and_the_rest_still_come(
    db_committing_engine: AsyncEngine, monkeypatch: pytest.MonkeyPatch
) -> None:
    sm = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    origin = await _origin(sm, folder=True)
    desk = _desk(sm, origin, None, folder=True)
    ask = await _running(sm, origin, await _ask(sm, origin, "m", agent="ag_a"))
    big = b"x" * (MAX_UPLOAD_BYTES + 1)

    outputs = SessionOutputs({"big.bin": big, "x" * 300: b"no path", "ok.txt": b"fine"})
    note = await desk._collect(ask, outputs)  # pyright: ignore[reportPrivateUsage]
    assert note == f"\n\nNot added to the folder: big.bin, {'x' * 300}."

    monkeypatch.setattr(helper_folder, "MAX_FOLDER_FILES", 1)
    note = await desk._collect(ask, SessionOutputs({"more.txt": b"too many"}))  # pyright: ignore[reportPrivateUsage]
    assert note == f"\n\nThe folder could not take all its files. {FOLDER_FULL}"

    async with sm() as session:
        paths = [f.path for f in await helper_folder.list_files(session, origin_id=origin.id)]
    assert paths == ["ag_a/ok.txt"], "what fit was kept"


async def test_a_long_reply_is_kept_in_the_folder_and_a_stopped_ask_writes_nothing(
    db_committing_engine: AsyncEngine,
) -> None:
    sm = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    origin = await _origin(sm, folder=True)
    desk = _desk(sm, origin, None, folder=True)
    ask = await _running(sm, origin, await _ask(sm, origin, "m", agent="ag_a", title="Research"))
    long = "word " * MAX_REPLY_CHARS

    await desk._keep_long_reply(ask, "short")  # pyright: ignore[reportPrivateUsage]
    await desk._keep_long_reply(ask, long)  # pyright: ignore[reportPrivateUsage]
    async with sm() as session:
        kept = await helper_folder.read_file(session, origin_id=origin.id, path="Research/reply.md")
    assert kept == long.encode()

    async with sm.begin() as session:
        await helper_asks.stop_open_asks(session, origin_id=origin.id, now=datetime.now(UTC))
    await desk._keep_long_reply(ask, long + "more")  # pyright: ignore[reportPrivateUsage]
    async with sm() as session:
        again = await helper_folder.read_file(
            session, origin_id=origin.id, path="Research/reply.md"
        )
    assert again == long.encode(), "a stopped helper's link no longer writes"


async def test_without_a_folder_nothing_is_added(db_committing_engine: AsyncEngine) -> None:
    """A turn the previous release serves has no folder: the desk keeps nothing in one."""
    sm = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    origin = await _origin(sm)
    desk = _desk(sm, origin, None)
    ask = await _running(sm, origin, await _ask(sm, origin, "m"))

    assert await desk._collect(ask, SessionOutputs({"a.txt": b"x"})) == ""  # pyright: ignore[reportPrivateUsage]
    await desk._keep_long_reply(ask, "word " * MAX_REPLY_CHARS)  # pyright: ignore[reportPrivateUsage]
    async with sm() as session:
        assert await helper_folder.list_files(session, origin_id=origin.id) == []


class _Flaky:
    """A sessionmaker that fails while `down` is set: the database going away."""

    def __init__(self, sm: async_sessionmaker[AsyncSession]) -> None:
        self.sm, self.down, self.failed = sm, False, 0

    def _reach(self) -> None:
        if self.down:
            self.failed += 1
            raise ConnectionError("the database went away")

    def __call__(self) -> Any:
        self._reach()
        return self.sm()

    def begin(self) -> Any:
        self._reach()
        return self.sm.begin()


def _flaky_desk(
    sm: async_sessionmaker[AsyncSession], origin: TurnOriginRow, runner: Any, **kw: Any
) -> tuple[_Desk, _Flaky]:
    flaky = _Flaky(sm)
    return _desk(cast(Any, flaky), origin, runner, **kw), flaky


async def test_a_failed_poll_leaves_the_card_as_it_was(db_committing_engine: AsyncEngine) -> None:
    sm = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    origin = await _origin(sm)
    observation = TurnObservation(sm, origin.tenant_id, "slack")

    async def runner(ask: HelperAskRow, cancel: asyncio.Event, lane: str | None):
        return "done", "ok"

    await _ask(sm, origin, "one", name="Ada", title="Check sources")
    desk, flaky = _flaky_desk(sm, origin, runner, observation=observation)
    serving = asyncio.create_task(desk.serve())
    try:

        async def shown() -> bool:
            return observation.helpers == (HelperLine("Ada", "Check sources", "done"),)

        assert await eventually(shown), f"the card shows the helper: {observation.helpers}"
        flaky.down = True

        async def polled_while_down() -> bool:
            return flaky.failed >= 3

        assert await eventually(polled_while_down)
        assert observation.helpers == (HelperLine("Ada", "Check sources", "done"),)
    finally:
        flaky.down = False
        serving.cancel()
        await asyncio.gather(serving, return_exceptions=True)
        await desk.stop()


async def test_a_copy_asked_for_between_the_poll_and_the_claim_still_starts(
    db_committing_engine: AsyncEngine,
) -> None:
    sm = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    origin = await _origin(sm, folder=True)
    lanes: list[str | None] = []

    async def runner(ask: HelperAskRow, cancel: asyncio.Event, lane: str | None):
        lanes.append(lane)
        return "done", "ok"

    desk = _desk(sm, origin, runner, folder=True)
    ask = await _running(sm, origin, await _ask(sm, origin, "m", agent=LEAD, name="Your copy"))

    await desk._start(ask, [])  # pyright: ignore[reportPrivateUsage]
    await asyncio.gather(*desk.running.values())

    assert lanes == ["self~1"], "the poll that listed the asks had not seen it"


async def test_a_reply_that_could_not_be_kept_whole_is_still_handed_back(
    db_committing_engine: AsyncEngine,
) -> None:
    sm = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    origin = await _origin(sm, folder=True)
    desk, flaky = _flaky_desk(sm, origin, None, folder=True)
    ask = await _running(sm, origin, await _ask(sm, origin, "m", agent="ag_a"))

    flaky.down = True
    await desk._keep_long_reply(ask, "word " * MAX_REPLY_CHARS)  # pyright: ignore[reportPrivateUsage]

    assert flaky.failed == 1, "it tried, and said nothing more"


async def test_a_file_that_cannot_be_saved_is_named_not_dropped(
    db_committing_engine: AsyncEngine,
) -> None:
    sm = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    origin = await _origin(sm, folder=True)
    desk, flaky = _flaky_desk(sm, origin, None, folder=True)
    ask = await _running(sm, origin, await _ask(sm, origin, "m", agent="ag_a"))
    async with sm.begin() as session:
        await helper_folder.write_files(
            session,
            access=helper_folder.FolderAccess(origin.id, origin.tenant_id, ask.id),
            files=_files({"ag_a/notes.md/inner.txt": b"x"}),
            keep_newer=False,
            now=datetime.now(UTC),
        )

    class GoneOnceRead(SessionOutputs):
        async def read_output(self, output_id: str) -> bytes:
            flaky.down = True
            return await super().read_output(output_id)

    blocked = await desk._collect(  # pyright: ignore[reportPrivateUsage]
        ask, SessionOutputs({"notes.md": b"a file where a folder is", "ok.txt": b"fine"})
    )
    failed = await desk._collect(ask, GoneOnceRead({"late.txt": b"later"}))  # pyright: ignore[reportPrivateUsage]

    assert blocked == "\n\nNot added to the folder: notes.md."
    assert failed == "\n\nNot added to the folder: late.txt."


async def test_files_that_cannot_be_looked_up_are_said_not_raised(
    db_committing_engine: AsyncEngine,
) -> None:
    sm = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    origin = await _origin(sm, folder=True)
    desk, flaky = _flaky_desk(sm, origin, None, folder=True)
    ask = await _running(sm, origin, await _ask(sm, origin, "m", agent="ag_a"))

    flaky.down = True
    note = await desk._collect(ask, SessionOutputs({"a.txt": b"x"}))  # pyright: ignore[reportPrivateUsage]

    assert note == "\n\nThe folder could not take all its files."


async def test_a_reply_is_handed_back_though_its_files_never_come(
    db_committing_engine: AsyncEngine, monkeypatch: pytest.MonkeyPatch
) -> None:
    sm = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    origin = await _origin(sm, folder=True)

    class NeverListed(SessionOutputs):
        async def list_outputs(self) -> tuple[SessionOutput, ...]:
            await asyncio.Event().wait()
            return ()

    async def runner(ask: HelperAskRow, cancel: asyncio.Event, lane: str | None):
        desk.outputs[ask.id] = NeverListed({"a.txt": b"x"})
        return "done", "Its reply."

    asked = await _ask(sm, origin, "m")
    desk = _desk(sm, origin, runner, folder=True)
    with monkeypatch.context() as patched:
        patched.setattr(helpers, "COLLECT_S", 0.0)
        serving = asyncio.create_task(desk.serve())
        try:
            await _until(sm, origin, {"m": "done"})
        finally:
            serving.cancel()
            await asyncio.gather(serving, return_exceptions=True)
            await desk.stop()
    async with sm() as session:
        [ask] = await helper_asks.list_asks(
            session, tenant_id=origin.tenant_id, origin_id=origin.id
        )
    assert ask.id == asked.id
    assert ask.reply == "The folder could not take all its files.\n\nIts reply."


async def test_a_helper_stopped_while_its_files_come_says_the_folder_took_no_more(
    db_committing_engine: AsyncEngine,
) -> None:
    sm = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    origin = await _origin(sm, folder=True)
    desk = _desk(sm, origin, None, folder=True)
    ask = await _running(sm, origin, await _ask(sm, origin, "m", agent="ag_a"))
    async with sm.begin() as session:
        await helper_asks.stop_open_asks(session, origin_id=origin.id, now=datetime.now(UTC))

    note = await desk._collect(ask, SessionOutputs({"a.txt": b"x"}))  # pyright: ignore[reportPrivateUsage]

    assert note == "\n\nThe folder could not take all its files.", "not that there is no room"


async def test_files_past_what_a_reply_can_take_are_said_in_words_not_as_a_blank_name(
    db_committing_engine: AsyncEngine,
) -> None:
    sm = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    origin = await _origin(sm, folder=True)
    desk = _desk(sm, origin, None, folder=True)
    ask = await _running(sm, origin, await _ask(sm, origin, "m", agent="ag_a"))
    runtime, _ = await gemini_outputs({f"f{n:02}.txt": f"{n}".encode() for n in range(12)})

    note = await desk._collect(ask, runtime)  # pyright: ignore[reportPrivateUsage]

    assert note == "\n\nSome files were not added to the folder: there were too many at once."
    async with sm() as session:
        assert len(await helper_folder.list_files(session, origin_id=origin.id)) == 10


async def test_two_outputs_with_one_name_are_both_kept(db_committing_engine: AsyncEngine) -> None:
    sm = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    origin = await _origin(sm, folder=True)
    desk = _desk(sm, origin, None, folder=True)
    ask = await _running(sm, origin, await _ask(sm, origin, "m", agent="ag_a"))
    runtime, _ = await gemini_outputs({"a/out.csv": b"first", "b/out.csv": b"second"})

    note = await desk._collect(ask, runtime)  # pyright: ignore[reportPrivateUsage]

    assert note == ""
    async with sm() as session:
        got = {
            f.path: await helper_folder.read_file(session, origin_id=origin.id, path=f.path)
            for f in await helper_folder.list_files(session, origin_id=origin.id)
        }
    assert got == {"ag_a/out.csv": b"first", "ag_a/out-2.csv": b"second"}


async def _files(entries: dict[str, bytes]):
    for path, content in entries.items():
        yield path, content


def test_the_limits_the_docs_promise_are_the_ones_enforced() -> None:
    page = " ".join((Path(__file__).resolve().parents[3] / "docs/helpers.md").read_text().split())
    for promise, limit, enforced in (
        ("Three helpers run at once", 3, MAX_RUNNING),
        ("at most 20 asks", 20, helper_asks.MAX_ASKS),
        ("The folder holds 200 MB", 200_000_000, MAX_FOLDER_BYTES),
        ("and 1,000 files", 1_000, MAX_FOLDER_FILES),
        ("at most 24 MB a file", 24_000_000, MAX_UPLOAD_BYTES),
        ("share a $10 budget", 10, TURN_BUDGET_USD),
        ("counts as $1.", 1, UNREPORTED_USD),
    ):
        assert promise in page, f"docs/helpers.md no longer says {promise!r}"
        assert enforced == limit, promise
