"""The desk that serves a turn's helper asks: stopping, failing, the card, the folder."""

import asyncio
import uuid
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from types import SimpleNamespace
from typing import Any, cast

import pytest
from daimon.core import helpers
from daimon.core.helpers import (
    MAX_REPLY_CHARS,
    MAX_RUNNING,
    _Desk,  # pyright: ignore[reportPrivateUsage]
)
from daimon.core.stores import helper_asks, helper_folder
from daimon.core.stores.domain import HelperAskRow, Role, TurnOriginRow
from daimon.core.stores.file_uploads import MAX_UPLOAD_BYTES
from daimon.core.stores.turn_origins import create_origin, mark_serving_helpers
from daimon.core.turn.admission import AdmitRequest
from daimon.core.turn.outcomes import HelperLine, TurnObservation
from daimon.testing.eventually import eventually
from daimon.testing.factories import make_account, make_tenant
from daimon.testing.session_outputs import SessionOutputs
from daimon.testing.turn_fakes import deps_for
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

LEAD = "ag_lead"
TOKEN = "folder-token"


@pytest.fixture(autouse=True)
def fast_poll(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(helpers, "POLL_S", 0.02)
    monkeypatch.setattr(helpers, "IDLE_POLL_S", 0.02)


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
            return "done", "ok", None
        await cancel.wait()
        cancelled.append(ask.message)
        return "stopped", "stopped", None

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
            await helper_asks.stop_open_asks(
                session, origin_id=origin.id, now=datetime.now(UTC), conversation="ag_0"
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


async def test_a_helper_that_fails_frees_its_place_for_its_next_ask(
    db_committing_engine: AsyncEngine,
) -> None:
    sm = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    origin = await _origin(sm)

    async def runner(ask: HelperAskRow, cancel: asyncio.Event, lane: str | None):
        if ask.message == "boom":
            raise RuntimeError("the provider fell over")
        return "done", "ok", None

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
        return "done", "ok", Decimal("0.1")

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


async def test_an_ask_from_the_previous_releases_tool_runs_as_a_fresh_copy(
    db_committing_engine: AsyncEngine,
) -> None:
    """That tool has no lanes: an ask to the asking agent itself is a copy, one at a time."""
    sm = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    origin = await _origin(sm)
    lanes: list[tuple[str, str | None]] = []
    running = 0

    async def runner(ask: HelperAskRow, cancel: asyncio.Event, lane: str | None):
        nonlocal running
        running += 1
        assert running == 1, "its asks run one at a time"
        lanes.append((ask.message, ask.lane))
        await asyncio.sleep(0)
        running -= 1
        return "done", "ok", Decimal("0.1")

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


def test_a_copy_never_continues_a_conversation_an_earlier_turn_left() -> None:
    desk = _desk(
        cast(Any, None), cast(TurnOriginRow, SimpleNamespace(tenant_id=uuid.uuid4())), None
    )

    def ask(lane: str | None) -> HelperAskRow:
        return HelperAskRow(
            id=uuid.uuid4(),
            tenant_id=uuid.uuid4(),
            origin_id=uuid.uuid4(),
            helper_agent_id="ag_a",
            helper_name="a",
            lane=lane,
            message="m",
            status="running",
            reply=None,
            created_at=datetime.now(UTC),
            finished_at=None,
        )

    assert desk.reuses_session(ask(None)), "a saved agent keeps its conversation"
    assert not desk.reuses_session(ask("self~1")), "a copy's first ask this turn starts fresh"
    desk.bound.add("self~1")
    assert desk.reuses_session(ask("self~1")), "its follow-up continues the session this turn bound"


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

    note = await desk._collect(ask, SessionOutputs({"big.bin": big, "ok.txt": b"fine"}))  # pyright: ignore[reportPrivateUsage]
    assert note == "\n\nNot added to the folder: big.bin."

    monkeypatch.setattr(helper_folder, "MAX_FOLDER_FILES", 1)
    note = await desk._collect(ask, SessionOutputs({"more.txt": b"too many"}))  # pyright: ignore[reportPrivateUsage]
    assert note == "\n\nThe folder could not take all its files: it is full."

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


async def _files(entries: dict[str, bytes]):
    for path, content in entries.items():
        yield path, content
