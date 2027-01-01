"""A process that gave up hands no follow-up to its running reply: the next one answers it.

Real turns through the real service, down to what reaches the model's provider. A second
service over the same database is the next process. The scripted provider cannot take a
message into a running reply, so the test opens that way in the turn's own `Reply`; whether
it is used is the real path's choice.
"""

from __future__ import annotations

import asyncio
import contextvars
import dataclasses
import itertools
import json
import time
from collections.abc import AsyncIterator, Awaitable, Callable, Sequence
from contextlib import asynccontextmanager
from datetime import UTC, datetime
from decimal import Decimal
from types import SimpleNamespace
from typing import Any, cast
from unittest.mock import AsyncMock

import httpx
import pytest
from daimon.adapters.teams.admissions import TeamsAdmissions
from daimon.adapters.teams.http_service import TeamsHttpService
from daimon.adapters.teams.identity import TeamsInbound
from daimon.core.ma_identity import derive_tenant_uuid
from daimon.core.stores.worker_ownership import OWNER_REVIVAL_LIMIT_S
from daimon.core.turn import steering
from daimon.core.turn.hosted_io import SelfHostedTurnIO
from daimon.testing.builders import provision_workspace
from daimon.testing.db import db_committing_engine as db_committing_engine
from daimon.testing.db import db_committing_pool as db_committing_pool
from daimon.testing.eventually import eventually
from daimon.testing.hang_limit import hang_limit
from daimon.testing.teams_claims import end_process
from daimon.testing.turn_router import build_turn_router, turn_events
from microsoft_teams.api import FILE_DOWNLOAD_INFO_CONTENT_TYPE
from mux.contracts.ids import ResourceRef, Scope
from mux.contracts.receipts import SendReceipt
from mux.drivers.selfhosted import wire
from mux.drivers.selfhosted.normalize import normalize
from mux.testing.drivers.anthropic.ma import MARouter, build_fake_anthropic
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

from .conftest import (
    CONVERSATION_ID,
    ENTRA_TENANT_ID,
    THREAD_ID,
    TeamsApiFake,
    build_teams_runtime,
    make_channel_activity,
    make_inbound,
    make_message_activity,
    post_activity,
    running_service,
    settle,
)
from .test_turn_wire import (
    NOW,
    TURN_DEFAULT,
    _echo_sessions,  # pyright: ignore[reportPrivateUsage]
    _held_stream,  # pyright: ignore[reportPrivateUsage]
)

pytestmark = pytest.mark.usefixtures("entra_env", "stub_bot_token")

TENANT = derive_tenant_uuid(platform="teams", workspace_id=ENTRA_TENANT_ID)
ONE, TWO = "question-one", "question-two"
PNG = b"\x89PNG\r\n\x1a\n" + b"\x00" * 16
IMAGE_URL = "https://contoso-my.sharepoint.com/personal/u/_layouts/15/download.aspx?tempauth=t"


@pytest.fixture
async def db_session_factory(
    db_clean: None,
    db_committing_engine: AsyncEngine,
) -> async_sessionmaker[AsyncSession]:
    """A connection per session, as in production: the two processes overlap here."""
    factory = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    await provision_workspace(
        factory, ENTRA_TENANT_ID, platform="teams", signup_credit=Decimal("100")
    )
    return factory


class Provider:
    """The model's provider, shared by both processes: each question it was sent, and how."""

    def __init__(self) -> None:
        self.sent: list[tuple[str, str]] = []
        self.answering, self.answer = asyncio.Event(), asyncio.Event()
        self.reading, self.read = asyncio.Event(), asyncio.Event()
        self.on_steer: Callable[[], None] = lambda: None
        self._streams = 0
        router = MARouter()
        router.add("GET", r"/v1/sessions/[^/]+/events/stream", lambda _r, _m: self._stream())
        _echo_sessions(router)
        self.anthropic = build_fake_anthropic(
            build_turn_router(str(TENANT), router=router, sent_event_bodies=self).dispatch  # pyright: ignore[reportArgumentType]
        )

    def append(self, body: dict[str, Any]) -> None:
        self._record("turn", json.dumps(body))

    def _record(self, how: str, words: str) -> None:
        self.sent += [(how, question) for question in (ONE, TWO) if question in words]

    def _stream(self) -> httpx.Response:
        """The first reply runs until `answer`; later ones answer at once."""
        self._streams += 1
        events = turn_events(now=NOW, event_id_suffix=f"_{self._streams}")
        at_once = asyncio.Event()
        at_once.set()
        until = self.answer if self._streams == 1 else at_once
        return _held_stream(self.answering, until, [], events)

    async def steer(self, words: str, _key: str, _media: Sequence[Any]) -> str:
        """Nothing is delivered when `on_steer` raises, as when the connection fails."""
        self.on_steer()
        self._record("into the running reply", words)
        return "processed"

    async def files(self, request: httpx.Request) -> httpx.Response:
        """The second question's image: in a channel, Graph's copy of its message names it."""
        if request.url != IMAGE_URL and not request.url.path.endswith("/activity-2"):
            return httpx.Response(404)
        self.reading.set()
        await self.read.wait()
        return httpx.Response(200, content=PNG) if request.url == IMAGE_URL else httpx.Response(404)


@asynccontextmanager
async def _process(
    sessions: async_sessionmaker[AsyncSession],
    fake: TeamsApiFake,
    provider: Provider,
    *,
    wait: str = "0",
    writes: bool = False,
) -> AsyncIterator[TeamsHttpService]:
    """`wait` is the admin's setting for how long a personal chat waits for more messages."""
    async with httpx.AsyncClient(transport=httpx.MockTransport(provider.files)) as http:
        runtime = build_teams_runtime(
            sessions,
            anthropic=provider.anthropic,
            deployment_default=TURN_DEFAULT,
            http_client=http,
            writes_messages=writes,
        )
        runtime.settings.features["dm_debounce_seconds"] = wait
        async with running_service(runtime, fake) as service:
            yield service


async def _start_a_reply(
    service: TeamsHttpService, provider: Provider, place: str, *, hosted: Hosted | None = None
) -> None:
    """A real turn answers the first question, and can take more of them."""
    await post_activity(service, _activity(place, ONE, "activity-1"))
    async with hang_limit("the first reply"):
        await provider.answering.wait()
    conversation = THREAD_ID if place == "channel" else CONVERSATION_ID
    reply = service.turns._processing._replies[conversation]  # pyright: ignore[reportPrivateUsage]
    session = reply.session or ""

    async def end() -> None: ...

    def open_() -> None:
        steering.current.set(reply)  # as in the turn, whose context each steer runs in
        steer = provider.steer if hosted is None else hosted.io(session)._steer  # pyright: ignore[reportPrivateUsage]
        reply.open(session, steer, end, reports_inputs=service.turns.runtime.writes_messages)

    turn = contextvars.copy_context()
    turn.run(open_)
    if hosted is not None:
        hosted.turn = turn


class Hosted:
    """The real self-hosted turn transport, over a harness that takes the follow-up. Its HTTP
    answer may be lost; the first journal write fails."""

    def __init__(self, provider: Provider, *, answer_lost: bool) -> None:
        self._provider, self._answer_lost = provider, answer_lost
        self._has = False
        self.turn = contextvars.copy_context()
        self.journal = AsyncMock(side_effect=[ConnectionError("database"), *[None] * 9])

    def io(self, session_id: str) -> SelfHostedTurnIO:
        owner = {"account_scope_id": "t", "tenant_id": "t", "account_id": "a"}
        self._session = ResourceRef(id=session_id, kind="session", provider="selfhosted", **owner)
        backend = SimpleNamespace(
            events=SimpleNamespace(send=self._send),
            capabilities=lambda: SimpleNamespace(profile_id="selfhosted.loop"),
        )
        self._io = SelfHostedTurnIO(
            cast(Any, backend),
            Scope(tenant_id="t", account_id="a", principal_id="p", authorization_id="z"),
            self._session,
            persistence=cast(Any, SimpleNamespace(record=self.journal)),
            root_turn_id="r",
        )
        return self._io

    async def _send(
        self, _scope: object, _session: object, events: Sequence[Any], *, key: str, **_: object
    ) -> SendReceipt:
        if self._has:
            return SendReceipt(operation_id=key, status="processed", input_ids=(key,))
        self._has = True
        await self._provider.steer(events[0].content[0].text, key, [])
        if self._answer_lost:
            raise ConnectionError("the answer was lost")
        return SendReceipt(operation_id=key, status="queued", input_ids=(key,))

    async def show(self, input_id: str) -> None:
        """The harness's own event that its loop took the input, as the reply's stream reads it."""
        event = wire.Event(
            seq=1,
            session_id=self._session.id,
            turn_id="r",
            at=datetime.now(UTC),
            type="user_input",
            data={"input_id": input_id},
        )
        accept = self._io.accept_record(normalize(event, self._session))
        await asyncio.create_task(accept, context=self.turn)


def _activity(place: str, words: str, activity_id: str, *, file: bool = False) -> dict[str, object]:
    if place != "channel":
        activity = make_message_activity(text=words, activity_id=activity_id)
    else:
        activity = make_channel_activity(
            text=words, activity_id=activity_id, conversation_id=THREAD_ID
        )
    if file:
        activity["attachments"] = [
            {
                "contentType": FILE_DOWNLOAD_INFO_CONTENT_TYPE,
                "name": "shot.png",
                "content": {"downloadUrl": IMAGE_URL, "uniqueId": "u", "fileType": "png"},
            }
        ]
    return activity


async def _next_process_runs(
    first: TeamsHttpService,
    sessions: async_sessionmaker[AsyncSession],
    fake: TeamsApiFake,
    provider: Provider,
) -> None:
    """Others count the first process as dead, and the next boots and takes what waits. A
    reply of the first that still runs ends after that: the next needs its session."""
    await end_process(sessions, first.turns.runtime.owner_key)
    provider.read.set()
    async with _process(sessions, fake, provider) as second:
        provider.answer.set()
        await settle(first.turns)
        await settle(second.turns)


@asynccontextmanager
async def _holding_up(
    sessions: async_sessionmaker[AsyncSession], statement: str
) -> AsyncIterator[Callable[[], Awaitable[bool]]]:
    """Run `statement` and keep its locks; yields whether something waits for them."""
    async with sessions() as holder:
        await holder.execute(text(statement))
        pid = await holder.scalar(text("SELECT pg_backend_pid()"))

        async def waited_for() -> bool:
            async with sessions() as session:
                waiting = (
                    "SELECT count(*) FROM pg_stat_activity WHERE :pid = ANY(pg_blocking_pids(pid))"
                )
                return bool(await session.scalar(text(waiting), {"pid": pid}))

        yield waited_for
        await holder.rollback()


async def _rows(sessions: async_sessionmaker[AsyncSession]) -> dict[str, bool]:
    async with sessions() as session:
        rows = await session.execute(
            text("SELECT message_id, handled FROM teams_message_admissions")
        )
        return {row.message_id: row.handled for row in rows}


async def _offered(service: TeamsHttpService, follow_up: dict[str, object]) -> None:
    """The follow-up's whole intake, while the first reply still runs."""
    earlier = set(service.turns._tasks)  # pyright: ignore[reportPrivateUsage]
    await post_activity(service, follow_up)
    async with hang_limit("the follow-up's intake"):
        await asyncio.gather(*(service.turns._tasks - earlier))  # pyright: ignore[reportPrivateUsage]


@pytest.mark.parametrize("loss", ["told", "silent"])
@pytest.mark.parametrize("place", ["personal", "personal burst", "channel"])
@pytest.mark.parametrize("wait", ["agent lookup", "image"])
async def test_a_process_lost_before_it_offers_a_follow_up_leaves_it_to_the_next(
    db_session_factory: async_sessionmaker[AsyncSession],
    teams_api_fake: TeamsApiFake,
    monkeypatch: pytest.MonkeyPatch,
    place: str,
    wait: str,
    loss: str,
) -> None:
    """Given to the running reply, the message stays unhandled until that reply ends, so the
    next process takes it over and it is answered twice. A personal chat that waits for more
    messages offers from its burst, any other chat from its queue. A process paused past the
    limit wakes `silent`: its watch has not told it yet."""
    provider = Provider()
    burst = place == "personal burst"
    if burst:  # each reading is ten seconds later, so the wait is over at once
        readings = itertools.count(time.monotonic(), 10)
        monkeypatch.setattr("daimon.core.dm_debounce.monotonic", lambda: next(readings))

    def lose(service: TeamsHttpService) -> None:
        heartbeat = service.turns.runtime.heartbeat
        if loss == "told":
            heartbeat.lost.set()
        else:
            heartbeat.confirmed_at = time.monotonic() - OWNER_REVIVAL_LIMIT_S

    async with _process(
        db_session_factory, teams_api_fake, provider, wait="1" if burst else "0"
    ) as first:
        await _start_a_reply(first, provider, place)
        follow_up = _activity(place, TWO, "activity-2", file=wait == "image")
        if wait == "image":
            offer = asyncio.create_task(_offered(first, follow_up))
            async with hang_limit("the follow-up's image to be read"):
                await provider.reading.wait()
            lose(first)
            provider.read.set()
        else:
            # Only the lookup of who answers now reads this table.
            lock = "LOCK TABLE workspace_members IN ACCESS EXCLUSIVE MODE"
            async with _holding_up(db_session_factory, lock) as waited_for:
                offer = asyncio.create_task(_offered(first, follow_up))
                assert await eventually(waited_for)
                lose(first)
        await offer
        assert (await _rows(db_session_factory))["activity-2"] is False, "stored for the next"
        first.turns.runtime.heartbeat.lost.set()  # the watch's next look tells a silent one
        await _next_process_runs(first, db_session_factory, teams_api_fake, provider)

    assert provider.sent == [("turn", ONE), ("turn", TWO)]
    assert await _rows(db_session_factory) == {"activity-1": True, "activity-2": True}


async def test_an_offer_that_failed_to_arrive_is_not_sent_again_after_the_loss(
    db_session_factory: async_sessionmaker[AsyncSession], teams_api_fake: TeamsApiFake
) -> None:
    """The ending reply asks about it again, which would deliver it for the first time."""
    provider = Provider()
    async with _process(db_session_factory, teams_api_fake, provider) as first:
        await _start_a_reply(first, provider, "personal")
        attempts: list[str] = []

        def connection_fails_once() -> None:
            attempts.append("tried")
            if len(attempts) == 1:
                first.turns.runtime.heartbeat.lost.set()
                raise ConnectionError("no connection")

        provider.on_steer = connection_fails_once
        await _offered(first, _activity("personal", TWO, "activity-2"))
        await _next_process_runs(first, db_session_factory, teams_api_fake, provider)

    assert provider.sent == [("turn", ONE), ("turn", TWO)]
    assert attempts == ["tried"]
    assert await _rows(db_session_factory) == {"activity-1": True, "activity-2": True}


async def test_a_follow_up_the_running_reply_took_is_closed_though_the_process_is_lost(
    db_session_factory: async_sessionmaker[AsyncSession], teams_api_fake: TeamsApiFake
) -> None:
    """The reply answers it too: left waiting, the next process would answer it again."""
    provider = Provider()
    async with _process(db_session_factory, teams_api_fake, provider) as first:
        await _start_a_reply(first, provider, "personal")
        provider.on_steer = first.turns.runtime.heartbeat.lost.set
        await _offered(first, _activity("personal", TWO, "activity-2"))
        provider.answer.set()
        await settle(first.turns)
        await _next_process_runs(first, db_session_factory, teams_api_fake, provider)

    assert provider.sent == [("turn", ONE), ("into the running reply", TWO)]


async def test_a_process_that_only_drains_still_offers_a_follow_up_to_its_running_reply(
    db_session_factory: async_sessionmaker[AsyncSession], teams_api_fake: TeamsApiFake
) -> None:
    """It finishes its replies, and nobody else counts it as dead."""
    provider = Provider()
    async with _process(db_session_factory, teams_api_fake, provider) as service:
        await _start_a_reply(service, provider, "personal")
        lock = "LOCK TABLE workspace_members IN ACCESS EXCLUSIVE MODE"
        async with _holding_up(db_session_factory, lock) as waited_for:
            offer = asyncio.create_task(_offered(service, _activity("personal", TWO, "activity-2")))
            assert await eventually(waited_for)
            service.turns.draining = True
        await offer
        provider.answer.set()
        await settle(service.turns)

    assert provider.sent == [("turn", ONE), ("into the running reply", TWO)]
    assert await _rows(db_session_factory) == {"activity-1": True, "activity-2": True}


@pytest.mark.parametrize("known_by", ["the answer to the post", "the reply's stream"])
async def test_a_follow_up_the_harness_has_is_closed_though_its_journal_write_failed(
    db_session_factory: async_sessionmaker[AsyncSession],
    teams_api_fake: TeamsApiFake,
    known_by: str,
) -> None:
    """The harness has it, this process could not write that down, and then it was lost: the
    running reply still answers the message, so the next process must not."""
    provider = Provider()
    hosted = Hosted(provider, answer_lost=known_by == "the reply's stream")
    async with _process(db_session_factory, teams_api_fake, provider) as first:
        await _start_a_reply(first, provider, "personal", hosted=hosted)
        await _offered(first, _activity("personal", TWO, "activity-2"))
        if known_by == "the reply's stream":
            with pytest.raises(ConnectionError, match="database"):
                await hosted.show("activity-2")
        assert hosted.journal.await_count == 1, "the write that failed"
        first.turns.runtime.heartbeat.lost.set()
        provider.answer.set()
        await settle(first.turns)
        await _next_process_runs(first, db_session_factory, teams_api_fake, provider)

    assert provider.sent == [("turn", ONE), ("into the running reply", TWO)]
    assert await _rows(db_session_factory) == {"activity-1": True, "activity-2": True}


@pytest.mark.parametrize(
    ("known_by", "sent", "ending"),
    [
        ("the answer to the post", [("into the running reply", TWO)], "taken"),
        ("the reply's stream", [("into the running reply", TWO)], "taken"),
        ("nothing", [("into the running reply", TWO)], "unknown"),
        ("it never arrived", [], "unknown"),
    ],
)
async def test_a_recorded_follow_up_is_never_sent_twice_whatever_was_lost(
    db_session_factory: async_sessionmaker[AsyncSession],
    teams_api_fake: TeamsApiFake,
    known_by: str,
    sent: list[tuple[str, str]],
    ending: str,
) -> None:
    """With the messages' ends recorded, over the real self-hosted transport: the cursor write
    fails, then the process is lost. What it knows it writes down; what it does not know is
    never asked about, as asking could deliver it, and the next process tells the person."""
    provider = Provider()
    hosted = Hosted(provider, answer_lost=known_by != "the answer to the post")
    async with _process(db_session_factory, teams_api_fake, provider, writes=True) as first:
        await _start_a_reply(first, provider, "channel", hosted=hosted)
        attempts: list[str] = []

        def tried() -> None:
            attempts.append("tried")
            if known_by == "it never arrived":
                first.turns.runtime.heartbeat.lost.set()
                raise ConnectionError("no connection")

        provider.on_steer = tried
        await _offered(first, _activity("channel", TWO, "activity-2"))
        if known_by == "the reply's stream":
            with pytest.raises(ConnectionError, match="database"):
                await hosted.show("activity-2")
        if ending == "taken":
            assert hosted.journal.await_count == 1, "the write that failed"
        first.turns.runtime.heartbeat.lost.set()
        provider.answer.set()
        await end_process(db_session_factory, first.turns.runtime.owner_key)
        async with _process(db_session_factory, teams_api_fake, provider, writes=True) as second:
            await settle(first.turns)
            for _ in range(2):
                await second.turns._run_pass()  # pyright: ignore[reportPrivateUsage]
                await settle(second.turns)

    assert attempts == ["tried"]
    assert provider.sent == [("turn", ONE), *sent]
    async with db_session_factory() as session:
        found = await session.execute(
            text("SELECT message_id, ending FROM teams_message_admissions")
        )
        assert {row.message_id: row.ending for row in found} == {
            "activity-1": "card",
            "activity-2": ending,
        }


async def _left_by_a_gone_process(
    sessions: async_sessionmaker[AsyncSession], *message_ids: str
) -> list[TeamsInbound]:
    now = datetime.now(UTC)
    left = [
        dataclasses.replace(make_inbound(ONE), activity_id=i, timestamp=now.isoformat())
        for i in message_ids
    ]
    gone = TeamsAdmissions(sessions, TENANT, owner_key=1)
    for inbound in left:
        assert await gone.claim(inbound, now=now)
    await end_process(sessions, 1)
    return left


async def _owners(sessions: async_sessionmaker[AsyncSession]) -> list[tuple[int, bool]]:
    async with sessions() as session:
        rows = await session.execute(
            text("SELECT owner_key, handled FROM teams_message_admissions")
        )
        return [(row.owner_key, row.handled) for row in rows]


async def test_a_stop_during_a_reclaim_leaves_every_row_to_the_next_process(
    db_session_factory: async_sessionmaker[AsyncSession], teams_api_fake: TeamsApiFake
) -> None:
    """The stop lands while the first row's new owner is being written."""
    async with _process(db_session_factory, teams_api_fake, Provider()) as service:
        await _left_by_a_gone_process(db_session_factory, "a-1", "a-2")
        # It lets the reclaim lock its rows, and holds up its first write.
        lock = "LOCK TABLE teams_message_admissions IN SHARE MODE"
        async with _holding_up(db_session_factory, lock) as waited_for:
            reclaim = asyncio.create_task(service.turns._reclaim())  # pyright: ignore[reportPrivateUsage]
            assert await eventually(waited_for)
            service.turns.taking_over_ended = True
        await reclaim
        assert await _owners(db_session_factory) == [(1, False), (1, False)]


@pytest.mark.parametrize("by", ["a redelivery", "a refusal"])
async def test_a_stop_before_a_take_over_is_committed_undoes_it(
    db_session_factory: async_sessionmaker[AsyncSession], by: str
) -> None:
    """The stop lands right after the check that let the row be written."""
    (left,) = await _left_by_a_gone_process(db_session_factory, "a-1")
    stopped = iter([False])
    here = TeamsAdmissions(
        db_session_factory, TENANT, owner_key=2, stopping=lambda: next(stopped, True)
    )
    now = datetime.now(UTC)
    if by == "a redelivery":
        assert not await here.claim(left, now=now)
    else:
        assert not await here.claim_receipt(left.conversation_id, left.activity_id, now=now)
    assert await _owners(db_session_factory) == [(1, False)]
