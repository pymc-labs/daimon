"""A stop signal over a real server: a deploy waits for the answer that is being written."""

from __future__ import annotations

import asyncio
import re
import signal
from collections.abc import Iterator
from pathlib import Path
from types import SimpleNamespace
from typing import cast

import httpx
import pytest
import uvicorn
from daimon.adapters.web.__main__ import _Server  # pyright: ignore[reportPrivateUsage]
from daimon.adapters.web.turns import WebTurns
from daimon.core.stores import web_chat as chat_store
from daimon.core.web_identity import principal_of
from daimon.testing.turn_router import AGENT_TEXT, build_turn_router
from fastapi import FastAPI
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from structlog.testing import capture_logs

from .chat_support import (
    STREAM,
    build_turns,
    funded_workspace,
    new_thread,
    one_session,
    own_transactions,  # noqa: F401
)

pytestmark = [pytest.mark.usefixtures("provider_keys"), pytest.mark.timeout(30)]

ENDED = "the signal reached the process, which ends it before the cleanup after `serve`"


@pytest.fixture
def raised() -> Iterator[list[int]]:
    """The signals that would have ended the process: uvicorn raises its own again."""
    caught: list[int] = []
    before = signal.signal(signal.SIGTERM, lambda sig, _frame: caught.append(sig))
    yield caught
    signal.signal(signal.SIGTERM, before)


async def _serving(turns: WebTurns) -> tuple[_Server, asyncio.Task[None]]:
    server = _Server(uvicorn.Config(FastAPI(), port=0, log_config=None), turns)
    serving = asyncio.create_task(server.serve())
    while not server.started:
        await asyncio.sleep(0)
    return server, serving


async def test_the_app_stays_up_until_a_running_answer_is_saved(
    db_session_factory: async_sessionmaker[AsyncSession], tmp_path: Path, raised: list[int]
) -> None:
    ws = await funded_workspace(db_session_factory)
    router = build_turn_router(str(ws.tenant_id))
    asked, answer = asyncio.Event(), asyncio.Event()

    async def held(request: httpx.Request) -> httpx.Response:
        if re.fullmatch(STREAM, request.url.path):
            asked.set()
            await answer.wait()
        return router.dispatch(request)

    turns = build_turns(db_session_factory, router, tmp_path, held)
    thread, message = await new_thread(db_session_factory, ws)
    async with db_session_factory() as session:
        principal = await principal_of(session, ws.person, "member")
    with one_session():
        server, serving = await _serving(turns)
        turns.start(person=ws.person, principal=principal, thread=thread, message=message)
        await asked.wait()
        signal.raise_signal(signal.SIGTERM)
        signal.raise_signal(signal.SIGTERM)  # a second one changes nothing
        while not turns.draining:
            await asyncio.sleep(0)
        closing = server.should_exit
        answer.set()
        await serving

    assert not closing, "the app stops taking requests while an answer is still being written"
    async with db_session_factory() as session:
        reply = (await chat_store.list_messages(session, thread_id=thread.id))[-1]
    assert (reply.content, reply.status) == (AGENT_TEXT, "done"), "the answer was cut off"
    assert raised == [], ENDED


async def test_the_app_stops_when_the_drain_fails(raised: list[int]) -> None:
    async def drain(_timeout_s: float) -> None:
        raise ConnectionRefusedError("database gone")

    _server, serving = await _serving(cast(WebTurns, SimpleNamespace(drain=drain)))
    with capture_logs() as logs:
        signal.raise_signal(signal.SIGTERM)
        await serving

    assert raised == [], ENDED
    assert "web.drain_failed" in [entry["event"] for entry in logs], (
        "nobody hears why answers ended"
    )
