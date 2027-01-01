"""A web turn releases its own marker, wherever it is, and never another turn's.

The other platforms' half is `tests/parity/test_turn_marker_ownership.py`.
"""

from __future__ import annotations

import asyncio
import json
import re
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path

import httpx
import pytest
from daimon.adapters.web.boot_sweep import sweep_orphaned_web_turns
from daimon.adapters.web.stream import TurnStream
from daimon.adapters.web.turns import WebTurns
from daimon.core.stores.domain import WebThreadRow
from daimon.core.stores.thread_sessions import (
    create_thread_session,
    get_live_thread_session,
    list_orphaned_turns,
    mark_dead,
    mark_turn_active,
)
from daimon.core.web_identity import principal_of, thread_key
from daimon.testing.db_faults import MARK_TURN, commit_reply_lost, database_refuses
from daimon.testing.hang_limit import hang_limit
from daimon.testing.turn_router import (
    AGENT_ID,
    AGENT_TEXT,
    ENV_ID,
    act_before_answer,
    build_turn_router,
)
from mux.testing.drivers.anthropic.ma import (
    MARouter,
    json_body,
    not_found_response,
    send_events_response,
)
from mux.testing.drivers.anthropic.ma_models import ma_session
from pydantic import SecretStr
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from .chat_support import (
    Workspace,
    build_turns,
    funded_workspace,
    new_thread,
    own_transactions,  # noqa: F401
)

pytestmark = pytest.mark.usefixtures("provider_keys")

_OTHER_TURN = "the-other-turns-reply"


def _stream(session_id: str) -> str:
    return f"/v1/sessions/{session_id}/events/stream"


@dataclass
class _Chat:
    """One person's chat, whose first provider session is `sess_1`."""

    factory: async_sessionmaker[AsyncSession]
    router: MARouter
    turns: WebTurns
    ws: Workspace
    thread: WebThreadRow
    question: TurnStream
    interrupted: list[str]

    async def marked(self) -> list[tuple[str, str | None]]:
        async with self.factory() as session:
            rows = await list_orphaned_turns(session, platform="web")
        return [(row.ma_session_id, row.active_turn_message_id) for row in rows]

    async def answer(self) -> str:
        """What the person reads once the turn has ended."""
        async with hang_limit("the reply"):
            events = [event async for _, event in self.question.segment(0)]
        await self.turns.drain(10)
        return events[-1]["message"]["content"]

    async def other_turn_marks(self, *, on_a_replacement: bool) -> None:
        """Another turn marks the chat's session, or one it moved the chat onto."""
        async with self.factory.begin() as session:
            row = await get_live_thread_session(
                session,
                tenant_id=self.ws.tenant_id,
                platform="web",
                thread_id=thread_key(self.thread.id),
                account_id=self.ws.person.account_id,
            )
            assert row is not None
            if on_a_replacement:
                await mark_dead(session, id=row.id)
                row = await create_thread_session(
                    session,
                    tenant_id=row.tenant_id,
                    platform="web",
                    thread_id=row.thread_id,
                    account_id=self.ws.person.account_id,
                    ma_session_id="sess_other",
                    ma_agent_id=AGENT_ID,
                    budget_channel_id=row.budget_channel_id,
                    effective_config=row.effective_config,
                )
            await mark_turn_active(
                session, id=row.id, active_turn_message_id=_OTHER_TURN, now=datetime.now(UTC)
            )


async def _ask(
    factory: async_sessionmaker[AsyncSession], tmp_path: Path, *, first_session_gone: bool = False
) -> _Chat:
    """The question is asked; nothing of its turn has run yet."""
    ws = await funded_workspace(factory)
    router = MARouter()
    interrupted: list[str] = []
    created: list[str] = []

    def take(request: httpx.Request, match: re.Match[str]) -> httpx.Response:
        events = json.loads(request.content)["events"]
        interrupted.extend(match["id"] for e in events if e["type"] == "user.interrupt")
        return send_events_response()

    def create(request: httpx.Request, _match: re.Match[str]) -> httpx.Response:
        created.append(f"sess_{len(created) + 1}")
        session = ma_session(
            id=created[-1],
            agent_id=AGENT_ID,
            environment_id=ENV_ID,
            metadata=json_body(request)["metadata"],
        )
        return httpx.Response(200, json=session.model_dump(mode="json"))

    if first_session_gone:
        router.add("GET", _stream("sess_1"), lambda _r, _m: not_found_response("gone"))
    router.add("POST", r"/v1/sessions/(?P<id>[^/]+)/events", take)
    build_turn_router(str(ws.tenant_id), router=router)
    router.add("POST", "/v1/sessions", create)
    turns = build_turns(factory, router, tmp_path)
    assert turns.deps.settings is not None
    turns.deps.settings.anthropic.api_key = SecretStr("test")
    thread, message = await new_thread(factory, ws)
    async with factory() as session:
        principal = await principal_of(session, ws.person, "member")
    question = turns.start(person=ws.person, principal=principal, thread=thread, message=message)
    return _Chat(factory, router, turns, ws, thread, question, interrupted)


@pytest.mark.parametrize("adopts", [False, True], ids=["same-session", "adopted-replacement"])
async def test_an_answered_turn_leaves_the_marker_of_another_turn(
    db_session_factory: async_sessionmaker[AsyncSession], tmp_path: Path, adopts: bool
) -> None:
    chat = await _ask(db_session_factory, tmp_path, first_session_gone=adopts)
    before: list[str] = []

    async def other_turn() -> None:
        before.extend(session_id for session_id, _ in await chat.marked())
        await chat.other_turn_marks(on_a_replacement=adopts)

    act_before_answer(chat.router, _stream("sess_1"), other_turn)

    assert await chat.answer() == AGENT_TEXT
    assert before == ["sess_1"], "the turn had marked its record"
    assert ("sess_other" if adopts else "sess_1", _OTHER_TURN) in await chat.marked()


async def test_a_marker_whose_commit_reply_was_lost_is_released(
    db_session_factory: async_sessionmaker[AsyncSession], tmp_path: Path
) -> None:
    with commit_reply_lost(MARK_TURN) as lost:
        chat = await _ask(db_session_factory, tmp_path)
        await chat.answer()
    assert lost == [MARK_TURN], "the marker was written, and the turn failed there"
    assert await chat.marked() == []


async def test_a_recovered_turn_whose_origin_cannot_be_deleted_leaves_the_chat_free(
    db_session_factory: async_sessionmaker[AsyncSession], tmp_path: Path
) -> None:
    """The turn has answered on its replacement, and then its caller fails."""
    chat = await _ask(db_session_factory, tmp_path, first_session_gone=True)
    before: list[str] = []

    async def note() -> None:
        before.extend(session_id for session_id, _ in await chat.marked())

    act_before_answer(chat.router, _stream("sess_2"), note)
    with database_refuses("DELETE FROM turn_origins", after="INSERT INTO turn_origins") as refused:
        await chat.answer()
    assert (before, refused) == (["sess_2"], ["DELETE FROM turn_origins"])
    assert await chat.marked() == []


@pytest.mark.parametrize("ending", [False, True], ids=["serving", "ending"])
async def test_only_a_turn_cancelled_as_the_process_ends_keeps_its_marker(
    db_session_factory: async_sessionmaker[AsyncSession], tmp_path: Path, ending: bool
) -> None:
    """The drain has begun and cancelled nothing yet."""
    chat = await _ask(db_session_factory, tmp_path)
    running, never = asyncio.Event(), asyncio.Event()

    async def hold() -> None:
        running.set()
        await never.wait()

    act_before_answer(chat.router, _stream("sess_1"), hold)
    async with hang_limit("the running turn"):
        await running.wait()
        [turn] = chat.turns.deps.running_turns.tasks()
        before = await chat.marked()
        if ending:
            stopping = asyncio.create_task(chat.turns.drain(60))
            await asyncio.sleep(0)
        turn.cancel()
        await asyncio.wait({turn})
        if ending:
            await stopping
    assert [session_id for session_id, _ in before] == ["sess_1"]
    assert await chat.marked() == (before if ending else [])


async def test_a_forced_shutdown_leaves_a_recovered_turn_for_the_next_start(
    db_session_factory: async_sessionmaker[AsyncSession], tmp_path: Path
) -> None:
    chat = await _ask(db_session_factory, tmp_path, first_session_gone=True)
    running, never = asyncio.Event(), asyncio.Event()

    async def hold() -> None:
        running.set()
        await never.wait()

    act_before_answer(chat.router, _stream("sess_2"), hold)
    async with hang_limit("the turn on its replacement"):
        await running.wait()
        [(session_id, reply)] = await chat.marked()
        await chat.turns.drain(0, stop_grace_s=0)
        async for _ in chat.question.segment(0):
            pass

    assert session_id == "sess_2"
    assert await chat.marked() == [("sess_2", reply)]
    chat.interrupted.clear()
    await sweep_orphaned_web_turns(chat.turns.deps.anthropic, db_session_factory)
    assert chat.interrupted == ["sess_2"]
    assert await chat.marked() == []


async def test_a_finished_turn_cut_before_it_releases_leaves_no_marker(
    db_session_factory: async_sessionmaker[AsyncSession], tmp_path: Path
) -> None:
    """The reply is saved and read; the turn waits for a lock on its card's row."""
    chat = await _ask(db_session_factory, tmp_path)
    async with hang_limit("the cut"), db_session_factory() as holder:
        running, go_on = asyncio.Event(), asyncio.Event()

        async def hold() -> None:
            running.set()
            await go_on.wait()

        act_before_answer(chat.router, _stream("sess_1"), hold)
        await running.wait()
        [(session_id, _)] = await chat.marked()
        [turn] = chat.turns.deps.running_turns.tasks()
        await holder.execute(text("SELECT 1 FROM turn_card_intents FOR UPDATE"))
        go_on.set()
        events = [event async for _, event in chat.question.segment(0)]
        await chat.turns.drain(0, stop_grace_s=0)
        assert turn.done(), "the database is closed right after the drain"
    assert session_id == "sess_1"
    assert events[-1]["message"]["content"] == AGENT_TEXT
    assert await chat.marked() == []
    await sweep_orphaned_web_turns(chat.turns.deps.anthropic, db_session_factory)
    assert chat.interrupted == []
