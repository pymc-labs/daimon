"""What a person gets when the harness refuses, fails or goes away."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator
from dataclasses import replace
from datetime import timedelta
from pathlib import Path
from typing import Any

import httpx
import pytest
from daimon.core.stores.mux_state import PostgresStateStore
from daimon.core.turn import selfhosted_host, steering
from daimon.core.turn.errors import AdmissionDenied
from daimon.core.turn.notices import (
    RefusalNouns,
    admission_refusal_lines,
    render_termination_notice,
)
from daimon.core.turn.termination import termination_reason
from daimon.testing.hang_limit import hang_limit
from daimon.testing.turn_fakes import RecordingLifecycle
from mux.contracts.events import Event, TextPart, UserMessagePayload
from mux.state.lease import Lease
from sqlalchemy.ext.asyncio import AsyncEngine, async_sessionmaker
from starlette.requests import Request
from starlette.responses import JSONResponse, Response

from .selfhosted_e2e import E2E, PERSON, CallNext, Fault, replying, selfhosted_e2e


@pytest.fixture
async def e2e(
    db_committing_engine: AsyncEngine,
    db_clean: None,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> AsyncIterator[E2E]:
    sm = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    monkeypatch.setenv("HARNESS_SESSION_MODE", "multi")  # one home hosts each conversation
    async with selfhosted_e2e(sm, tmp_path, monkeypatch) as kit:
        yield kit


def refusing(status: int, detail: Any, *, session: str = "") -> Fault:
    """The harness's own refusal of every request about `session`, or about any."""

    async def answer(request: Request, call_next: CallNext) -> Response:
        about = request.url.path + str(request.query_params) + (await request.body()).decode()
        if request.url.path == "/v0/healthz" or session not in about:
            return await call_next(request)
        return JSONResponse({"detail": detail}, status, headers={"Retry-After": "0"})

    return answer


def served_by(harness: httpx.AsyncClient, session: str) -> Fault:
    """`harness` answers every request about `session`."""

    async def answer(request: Request, call_next: CallNext) -> Response:
        body = await request.body()
        if session not in str(request.url) + body.decode():
            return await call_next(request)
        sent = await harness.request(
            request.method, str(request.url), content=body, headers=dict(request.headers)
        )
        return Response(sent.content, sent.status_code, dict(sent.headers))

    return answer


UNREADABLE = {"kind": "durability_unavailable", "message": "unavailable", "retryable": True}
AGENT_SERVER_AWAY = ("Daimon's agent server isn't available right now.", "Try again in a minute.")


async def refused(e2e: E2E, text: str, *, wake: str | None = None) -> tuple[str, str]:
    """What the person reads when `text` is refused before it reaches the agent."""
    with pytest.raises(AdmissionDenied) as denied:
        await e2e.reply(text, wake=wake)
    return admission_refusal_lines(
        denied.value.reason,
        RefusalNouns.for_platform("slack"),
        cause=denied.value.cause,
        provider=denied.value.provider,
    )


@pytest.mark.parametrize(("status", "detail"), [(503, UNREADABLE), (409, "session_bound")])
async def test_a_conversation_the_harness_refuses_for_good_goes_on_in_a_new_one(
    e2e: E2E, monkeypatch: pytest.MonkeyPatch, status: int, detail: Any
) -> None:
    e2e.pi.script(replying("The plan is ready"))
    first = await e2e.reply("Plan the launch")
    e2e.fault = refusing(status, detail, session=first.outcome.ma_session_id)

    assert await refused(e2e, "Go on") == AGENT_SERVER_AWAY
    monkeypatch.setattr(selfhosted_host, "REFUSED_FOR", timedelta(0))
    e2e.pi.script(replying("Going on"))
    second = await e2e.reply("Go on")
    third = await e2e.reply("And then")

    assert "Going on" in second.text and "Going on" in third.text
    assert second.outcome.ma_session_id == third.outcome.ma_session_id
    assert second.outcome.continuity.applied == ("history_unreadable",)
    [_, resumed, _] = [c["message"] for c in e2e.pi.records("command") if c["type"] == "prompt"]
    assert "Plan the launch" in resumed and "The plan is ready" in resumed


@pytest.mark.parametrize("record", ["wal/*.json", "reservations/*"])
async def test_a_conversation_whose_saved_record_is_damaged_goes_on_in_a_new_one(
    e2e: E2E, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, record: str
) -> None:
    """Each conversation has a harness of its own in the pool: this one's cannot restore it, and
    the others work."""
    monkeypatch.setenv("HARNESS_SESSION_MODE", "single")
    monkeypatch.setenv("HARNESS_CHECKPOINT_DIR", str(tmp_path / "checkpoints"))
    await e2e.start_harness()
    e2e.pi.script(replying("The plan is ready"))
    first = await e2e.reply("Plan the launch")
    await e2e.stop_harness()
    for path in (saved := list((tmp_path / "checkpoints").rglob(record))):
        path.write_bytes(b"\0" * path.stat().st_size)
    assert saved
    damaged = e2e.app()
    e2e.home = tmp_path / "others"
    e2e.home.mkdir()
    monkeypatch.setenv("HARNESS_SESSION_MODE", "multi")
    monkeypatch.delenv("HARNESS_CHECKPOINT_DIR")
    await e2e.start_harness()
    async with (
        damaged.router.lifespan_context(damaged),
        httpx.AsyncClient(transport=httpx.ASGITransport(damaged), base_url="http://own") as own,
    ):
        e2e.fault = served_by(own, first.outcome.ma_session_id)

        assert await refused(e2e, "Go on") == AGENT_SERVER_AWAY
        monkeypatch.setattr(selfhosted_host, "REFUSED_FOR", timedelta(0))
        e2e.pi.script(replying("Going on"))
        second = await e2e.reply("Go on")

    assert "Going on" in second.text
    assert second.outcome.continuity.applied == ("history_unreadable",)


async def test_an_outage_never_replaces_a_conversation(
    e2e: E2E, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Storage that is down fails a new conversation too, so the thread keeps its own."""
    monkeypatch.setattr(selfhosted_host, "REFUSED_FOR", timedelta(0))
    e2e.pi.script(replying("Done"))
    first = await e2e.reply("Work")
    e2e.fault = refusing(503, UNREADABLE)
    for _ in range(2):
        await refused(e2e, "Go on")
    e2e.fault = None
    second = await e2e.reply("Go on")
    assert second.outcome.ma_session_id == first.outcome.ma_session_id


@pytest.mark.parametrize("kind", ["workers_active", "pool_start_failed", "checkpoint_newer"])
async def test_a_refusal_that_clears_by_itself_never_replaces_a_conversation(
    e2e: E2E, monkeypatch: pytest.MonkeyPatch, kind: str
) -> None:
    monkeypatch.setattr(selfhosted_host, "REFUSED_FOR", timedelta(0))
    e2e.pi.script(replying("Done"))
    first = await e2e.reply("Work")
    detail = kind if kind.startswith("pool") else {**UNREADABLE, "kind": kind}
    e2e.fault = refusing(503, detail, session=first.outcome.ma_session_id)
    for _ in range(2):
        assert await refused(e2e, "Go on") == AGENT_SERVER_AWAY
    e2e.fault = None
    second = await e2e.reply("Go on")
    assert second.outcome.ma_session_id == first.outcome.ma_session_id


async def test_two_refusals_far_apart_never_replace_a_conversation(
    e2e: E2E, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(selfhosted_host, "REFUSED_FOR", timedelta(microseconds=1))
    monkeypatch.setattr(selfhosted_host, "REFUSAL_FORGOTTEN_AFTER", timedelta(0))
    e2e.pi.script(replying("Done"))
    first = await e2e.reply("Work")
    e2e.fault = refusing(503, UNREADABLE, session=first.outcome.ma_session_id)
    for _ in range(2):
        assert await refused(e2e, "Go on") == AGENT_SERVER_AWAY


@pytest.mark.parametrize(("status", "detail"), [(503, UNREADABLE), (409, "session_bound")])
async def test_only_a_persons_message_replaces_a_conversation(
    e2e: E2E, monkeypatch: pytest.MonkeyPatch, status: int, detail: Any
) -> None:
    monkeypatch.setattr(selfhosted_host, "REFUSED_FOR", timedelta(0))
    e2e.pi.script(replying("Done"))
    first = await e2e.reply("Work")
    e2e.fault = refusing(status, detail, session=first.outcome.ma_session_id)
    for _ in range(2):
        assert await refused(e2e, "Time is up", wake="timer") == AGENT_SERVER_AWAY
    e2e.pi.script(replying("Going on"))
    second = await e2e.reply("Go on")
    assert second.outcome.ma_session_id != first.outcome.ma_session_id


def losing(path: str, *, arrives: bool = True) -> Fault:
    """The first answer to a POST that ends in `path` is lost, after the harness got it or
    before."""
    left = 1

    async def answer(request: Request, call_next: CallNext) -> Response:
        nonlocal left
        if request.method != "POST" or not request.url.path.endswith(path) or not left:
            return await call_next(request)
        left -= 1
        if arrives:
            await call_next(request)
        return JSONResponse({"detail": "bad gateway"}, 502, headers={"Retry-After": "0"})

    return answer


async def test_a_message_the_harness_never_got_is_sent_again(e2e: E2E) -> None:
    e2e.fault = losing("/v0/turns", arrives=False)
    e2e.pi.script(replying("Done"))
    reply = await e2e.reply("Work")
    assert "Done" in reply.text and reply.lifecycle.terminal_failures == []


async def test_a_decision_the_harness_never_got_is_sent_again(e2e: E2E) -> None:
    write = {"call_id": "c1", "name": "write", "arguments": {"path": "a.txt", "content": "x"}}
    prompted, asked, *said = replying("Done")
    e2e.pi.script([prompted, asked, {"tool": write}, *said])
    e2e.fault = losing("/actions", arrives=False)
    asks: list[object] = []

    async def approve(proposed: object) -> Any:
        asks.append(proposed)
        return "approved"

    async with hang_limit("the harness decision to finish"):
        reply = await e2e.reply("Write a file", confirm=approve)
    assert "Done" in reply.text and len(asks) == 1


class Running(RecordingLifecycle):
    """Tells when the harness runs the reply, and so can be steered or stopped."""

    def __init__(self, e2e: E2E) -> None:
        super().__init__()
        self.e2e, self.ready, self.completed = e2e, asyncio.Event(), asyncio.Event()

    async def on_provider_event(self, event: Event) -> None:
        if event.type == "session.status_running" and self.e2e.steering is not None:
            self.ready.set()
        if event.type == "session.turn_ended":
            self.completed.set()


class HeldRelease(PostgresStateStore):
    """Let the database release the fence while the caller still holds its lease object."""

    def __init__(self, sessions: async_sessionmaker[Any]) -> None:
        super().__init__(sessions)
        self.released, self.finish_release = asyncio.Event(), asyncio.Event()

    async def release_lease(self, lease: Lease) -> None:
        await super().release_lease(lease)
        self.released.set()
        await self.finish_release.wait()


async def test_a_message_the_running_reply_took_is_known_as_taken(e2e: E2E) -> None:
    """Though the harness's answer was lost: else the message is answered a second time."""
    prompted, asked, *said = replying("Both")
    taken = {"role": "user", "content": [{"type": "text", "text": "{prompt}"}]}
    took = {"emit": {"type": "message_start", "message": taken}}
    e2e.pi.script([prompted, asked, {"expect": "steer"}, took, *said])
    e2e.fault = losing("/input")
    running = Running(e2e)
    reply = asyncio.create_task(e2e.reply("First", lifecycle=running))
    await asyncio.wait_for(running.ready.wait(), 30)
    assert e2e.steering is not None
    offered = await steering.offer(e2e.steering, PERSON, "Also this", "m2")
    assert "Both" in (await reply).text
    assert offered and await steering.took("m2")


async def test_a_completed_reply_records_the_message_it_took(e2e: E2E) -> None:
    """The database released the completed turn's fence before its offer records the input."""
    store = HeldRelease(e2e.sessionmaker)
    e2e.deps = replace(e2e.deps, state_store=store)
    prompted, asked, *said = replying("Both")
    taken = {"role": "user", "content": [{"type": "text", "text": "{prompt}"}]}
    e2e.pi.script(
        [
            prompted,
            asked,
            {"expect": "steer"},
            {"emit": {"type": "message_start", "message": taken}},
            *said,
        ]
    )
    retried, answer = asyncio.Event(), asyncio.Event()
    posts = 0

    async def lost_then_held(request: Request, call_next: CallNext) -> Response:
        nonlocal posts
        if request.method != "POST" or not request.url.path.endswith("/input"):
            return await call_next(request)
        posts += 1
        response = await call_next(request)
        if posts == 1:
            return JSONResponse({"detail": "bad gateway"}, 502, headers={"Retry-After": "0"})
        if posts == 2:
            retried.set()
            await answer.wait()
        return response

    e2e.fault = lost_then_held
    running = Running(e2e)
    reply = asyncio.create_task(e2e.reply("First", lifecycle=running))
    await asyncio.wait_for(running.ready.wait(), 30)
    assert e2e.steering is not None
    offered = asyncio.create_task(steering.offer(e2e.steering, PERSON, "Also this", "m2"))
    try:
        await asyncio.wait_for(retried.wait(), 30)
        await asyncio.wait_for(running.completed.wait(), 30)
        await asyncio.wait_for(store.released.wait(), 30)
        answer.set()
        was_offered = await asyncio.wait_for(offered, 30)
    finally:
        answer.set()
        store.finish_release.set()
    assert "Both" in (await reply).text
    assert was_offered and await steering.took("m2")
    assert not await steering.took("m2"), "the next reply must not answer it again"
    events = await e2e.deps.state_store.read_events(e2e.steering.session)
    steered = [
        UserMessagePayload.model_validate(event.payload)
        for event in events
        if event.type == "user.message" and event.payload.get("mode") == "steer"
    ]
    assert len(steered) == 1
    assert [part.text for part in steered[0].content if isinstance(part, TextPart)] == ["Also this"]


async def test_a_stop_that_never_got_through_says_so_and_the_thread_goes_on(e2e: E2E) -> None:
    prompted, asked, *_ = replying("")
    e2e.pi.script([prompted, asked, {"expect": "steer"}])
    running, stop = Running(e2e), asyncio.Event()
    reply = asyncio.create_task(e2e.reply("First", lifecycle=running, cancel=stop))
    await asyncio.wait_for(running.ready.wait(), 30)
    e2e.fault = refusing(503, "down")
    stop.set()
    [(state, error)] = (await reply).lifecycle.terminal_failures
    notice = render_termination_notice(termination_reason(error), state=state)
    assert notice is not None and notice.title.startswith("Stopping, but not confirmed")

    e2e.fault = None
    e2e.pi.script(replying("Going on"))
    assert "Going on" in (await e2e.reply("Second")).text
