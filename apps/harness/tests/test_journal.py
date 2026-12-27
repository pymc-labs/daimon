"""Durability, indexed polling and interrupted side-effect recovery."""

from __future__ import annotations

import asyncio
import time
from pathlib import Path
from threading import Event

import httpx
import pytest
from daimon.testing.hang_limit import hang_limit
from daimon_harness.errors import HarnessError
from daimon_harness.journal import ConflictError, Journal
from daimon_harness.runtime import TurnContext
from daimon_harness.service import create_app
from mux.drivers.selfhosted.wire import TurnRequest
from pydantic import JsonValue

from .conftest import FakeModelAdapter, turn


@pytest.mark.parametrize("kind", ["tool_use", "tool_result", "requires_action"])
def test_ended_turn_refuses_tool_events_without_changing_history(tmp_path, kind):
    journal = Journal(tmp_path)
    request = TurnRequest.model_validate(turn())
    try:
        journal.claim(request)
        journal.append(request, "turn_ended", {"outcome": "interrupted"})
        events, history = journal.events(request.session_id), journal.history(request.session_id)
        with pytest.raises(ConflictError, match="already ended"):
            journal.append(request, kind, {})
        assert journal.events(request.session_id) == events
        assert journal.history(request.session_id) == history
    finally:
        journal.close()


def test_ended_turn_takes_late_usage_once_for_a_request_closed_without_usage(
    tmp_path: Path,
) -> None:
    journal = Journal(tmp_path)
    request = TurnRequest.model_validate(turn())
    lost: dict[str, JsonValue] = {
        "kind": "usage_unavailable",
        "message": "m",
        "retryable": False,
        "request_id": "r1",
    }
    late: dict[str, JsonValue] = {
        "request_id": "r1",
        "model": "m",
        "input_tokens": 4,
        "cached_input_tokens": 0,
        "output_tokens": 2,
        "reasoning_tokens": 0,
    }
    try:
        journal.claim(request)
        for kind, data in (
            ("model_request_started", {"request_id": "r1", "model": "m"}),
            ("error", lost),
            ("model_request_started", {"request_id": "r2", "model": "m"}),
            ("usage", {**late, "request_id": "r2"}),
            ("turn_ended", {"outcome": "interrupted"}),
        ):
            journal.append(request, kind, data)
        journal.append(request, "usage", late)
        assert journal.events(request.session_id)[-1].data == late
        for data in (late, {**late, "request_id": "r2"}, {**late, "request_id": "r3"}):
            with pytest.raises(ConflictError, match="already ended"):
                journal.append(request, "usage", data)
    finally:
        journal.close()


def test_unsettled_lists_each_estimated_loss_not_billed_since_with_its_model(
    tmp_path: Path,
) -> None:
    journal = Journal(tmp_path)
    request = TurnRequest.model_validate(turn())

    def lost(request_id: str | None, **more: JsonValue) -> dict[str, JsonValue]:
        return (
            {"kind": "usage_unavailable", "message": "m", "retryable": False}
            | ({"request_id": request_id} if request_id else {})
            | more
        )

    usage: dict[str, JsonValue] = {
        "request_id": "r2",
        "model": "m",
        "input_tokens": 4,
        "cached_input_tokens": 0,
        "output_tokens": 0,
        "reasoning_tokens": 0,
    }
    estimate: JsonValue = {"input_tokens": 4}
    try:
        journal.claim(request)
        for kind, data in (
            ("model_request_started", {"request_id": "r1", "model": "m1"}),
            ("model_request_started", {"request_id": "r2", "model": "m2"}),
            ("error", lost("r1", estimate=estimate)),  # listed
            ("error", lost("r2", estimate=estimate)),  # billed since
            ("usage", usage),
            ("error", lost("r3")),  # no estimate
            ("error", lost("r4", estimate=estimate)),  # listed, no start
            ("error", lost(None, estimate=estimate)),  # listed, names no request
        ):
            journal.append(request, kind, data)
        found = [(e.data.get("request_id"), model) for _, e, model in journal.unsettled()]
        assert found == [("r1", "m1"), ("r4", ""), (None, "")]
    finally:
        journal.close()


@pytest.mark.parametrize("unusable", [False, True])
def test_an_ended_turn_takes_the_record_of_a_request_billed_by_its_estimate_once(
    tmp_path: Path, unusable: bool
) -> None:
    """Or, for an unusable record, the estimate naming no generation: nothing asks again."""
    journal = Journal(tmp_path)
    request = TurnRequest.model_validate(turn())
    usage: dict[str, JsonValue] = {
        "request_id": "r1",
        "model": "m",
        "input_tokens": 4,
        "cached_input_tokens": 0,
        "output_tokens": 0,
        "reasoning_tokens": 0,
        "generation_id": "gen-1",
    }
    estimate, record = {**usage, "estimated": True}, {**usage, "output_tokens": 2}
    if unusable:
        record = {**estimate, "generation_id": None}
    try:
        journal.claim(request)
        journal.append(request, "model_request_started", {"request_id": "r1", "model": "m"})
        journal.append(request, "usage", estimate)
        journal.append(request, "turn_ended", {"outcome": "interrupted"})
        assert [each[0].turn_id for each in journal.estimated()] == [request.turn_id]
        with pytest.raises(ConflictError, match="already ended"):
            journal.append(request, "usage", estimate)  # an estimate never follows one
        journal.append(request, "usage", record)
        assert journal.events(request.session_id)[-1].data == record
        assert journal.estimated() == []
        for again in (record, estimate):
            with pytest.raises(ConflictError, match="already ended"):
                journal.append(request, "usage", again)
    finally:
        journal.close()


def test_a_settled_cost_held_back_by_a_failed_reservation_is_kept(tmp_path: Path) -> None:
    journal = Journal(tmp_path)
    request = TurnRequest.model_validate(turn())
    record: dict[str, JsonValue] = {
        "request_id": "r1",
        "model": "m",
        "input_tokens": 4,
        "cached_input_tokens": 0,
        "output_tokens": 2,
        "reasoning_tokens": 0,
        "generation_id": "gen-1",
    }
    estimate = {**record, "estimated": True}

    def unavailable(session_id: str, high_water: int) -> None:
        raise OSError("sequence store unavailable")

    try:
        journal.claim(request)
        journal.append(request, "usage", estimate)
        journal.append(request, "turn_ended", {"outcome": "completed"})
        journal.reserve = unavailable
        with pytest.raises(HarnessError, match="reservation"):
            journal.append(request, "usage", record)
        journal.reserve = None
        with pytest.raises(ConflictError, match="already ended"):  # the held one goes first
            journal.append(request, "usage", record)
        found = [e.data for e in journal.events(request.session_id) if e.type == "usage"]
        assert found == [estimate, record]
    finally:
        journal.close()


def test_usage_held_back_by_a_failed_reservation_keeps_its_thread(tmp_path: Path) -> None:
    """A worker's usage that could not take a sequence is appended after a restart, still
    under the worker's thread."""
    journal = Journal(tmp_path)
    request = TurnRequest.model_validate(turn())
    journal.claim(request)

    def unavailable(session_id: str, high_water: int) -> None:
        raise OSError("sequence store unavailable")

    journal.reserve = unavailable
    usage: dict[str, JsonValue] = {
        "request_id": "r1",
        "model": "gpt-6-luna",
        "input_tokens": 10,
        "cached_input_tokens": 0,
        "output_tokens": 2,
        "reasoning_tokens": 0,
    }
    with pytest.raises(HarnessError, match="reservation"):
        journal.append(request, "usage", usage, "w1")
    journal.close()
    journal = Journal(tmp_path)
    try:
        journal.flush_inventory(request.session_id)
        (event,) = [e for e in journal.events(request.session_id) if e.type == "usage"]
        assert (event.thread_id, event.data) == ("w1", usage)
    finally:
        journal.close()


def test_polling_indexes_and_wal_durability(tmp_path: Path) -> None:
    journal = Journal(tmp_path)
    for index in range(100):
        request = TurnRequest.model_validate(turn(turn_id=f"turn-{index}", key=f"key-{index}"))
        journal.claim(request)
        for _ in range(39):
            journal.append(request, "status_running", {})
        journal.append(request, "turn_ended", {"outcome": "completed"})
    assert journal.db.execute("PRAGMA journal_mode").fetchone()[0] == "wal"
    assert journal.db.execute("PRAGMA synchronous").fetchone()[0] == 2
    connection = journal.connection("session-1")
    assert connection.execute("PRAGMA journal_mode").fetchone()[0] == "wal"
    assert connection.execute("PRAGMA synchronous").fetchone()[0] == 2
    queries: list[str] = []
    journal.db.set_trace_callback(queries.append)
    started = time.perf_counter()
    assert journal.complete("session-1")
    assert journal.ended("turn-99")
    assert journal.events("session-1", 3998)[-1].seq == 4000
    assert time.perf_counter() - started < 0.1
    assert len(queries) == 2
    assert all("request" not in query for query in queries)
    assert journal.events("unknown-session") == []
    assert not (journal.root / "sessions/unknown-session").exists()
    journal.close()


async def test_slow_sqlite_does_not_block_event_loop(tmp_path: Path) -> None:
    app = create_app(home=tmp_path, token="test", adapter=FakeModelAdapter())
    supervisor = app.state.supervisor
    entered, release = asyncio.Event(), Event()
    loop = asyncio.get_running_loop()

    def blocked_io() -> None:
        loop.call_soon_threadsafe(entered.set)
        assert release.wait(30), "the event loop did not run while I/O was blocked"

    try:
        async with (
            hang_limit("the journal write to enter blocked I/O"),
            asyncio.TaskGroup() as tasks,
        ):
            waiting = tasks.create_task(supervisor.io(blocked_io))
            try:
                await entered.wait()
                assert not waiting.done(), "the event loop ran while I/O was still blocked"
            finally:
                release.set()
    finally:
        await supervisor.close()


async def test_cancelled_tool_side_effects_reach_next_turn_history(tmp_path: Path) -> None:
    class InterruptedModel(FakeModelAdapter):
        async def run(self, context: TurnContext, history: list[JsonValue]) -> list[JsonValue]:
            if self.calls:
                return await super().run(context, history)
            await super().run(context, history)

            async def execute() -> JsonValue:
                context.write("effect.txt", "changed")
                side_effect.set()
                await asyncio.Event().wait()
                return None

            self.started.clear()
            await context.tool("effect", "write", {"path": "effect.txt"}, execute)
            return []

    model = InterruptedModel()
    side_effect = asyncio.Event()
    app = create_app(home=tmp_path, token="test", adapter=model)
    async with (
        app.router.lifespan_context(app),
        httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            base_url="http://test",
            headers={"Authorization": "Bearer test", "Accept": "application/json"},
        ) as client,
    ):
        assert (await client.post("/v0/turns", json=turn())).status_code == 202
        await asyncio.wait_for(side_effect.wait(), 5)
        await client.post("/v0/turns/turn-1/cancel")
        journal = Journal(tmp_path)
        history = journal.history("session-1")
        assert "effect.txt" in str(history)
        assert "side effects may have occurred" in str(history)
        journal.close()
        await client.post("/v0/turns", json=turn(turn_id="next", key="next"))
        await app.state.supervisor.tasks["next"]
        assert model.histories[-1] == history


def test_session_uids_are_stable_distinct_and_bounded(tmp_path):
    from daimon_harness.journal import ConflictError

    journal = Journal(tmp_path)
    first = journal.sandbox("first")
    for _ in range(5):
        assert journal.sandbox("first") == first
    second = journal.sandbox("second")
    assert first[1] == 10001
    assert second[1] == 10002
    journal.close()
    journal = Journal(tmp_path)
    try:
        assert journal.sandbox("first") == first
        assert journal.sandbox("second") == second
        with journal.db:
            journal.db.execute("INSERT INTO sandboxes VALUES (50000, 'last')")
        assert journal.sandbox("last")[1] == 60000
        with pytest.raises(ConflictError, match="session_uid_exhausted"):
            journal.sandbox("exhausted")
        assert (
            journal.db.execute("SELECT 1 FROM sandboxes WHERE session_id='exhausted'").fetchone()
            is None
        )
    finally:
        journal.close()


async def test_cancel_during_finalization_finishes_journal_and_accepts_next_turn(
    tmp_path, monkeypatch
):
    app = create_app(home=tmp_path, token="test", adapter=FakeModelAdapter())
    supervisor = app.state.supervisor
    entered, release = asyncio.Event(), asyncio.Event()
    original_io = supervisor.io
    first = True

    async def gated_io(operation, *args):
        nonlocal first
        if operation == supervisor.journal.pending_requests and first:
            first = False
            entered.set()
            await release.wait()
        return await original_io(operation, *args)

    monkeypatch.setattr(supervisor, "io", gated_io)
    async with (
        app.router.lifespan_context(app),
        httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            base_url="http://test",
            headers={"Authorization": "Bearer test", "Accept": "application/json"},
        ) as client,
    ):
        assert (await client.post("/v0/turns", json=turn())).status_code == 202
        await asyncio.wait_for(entered.wait(), 5)
        credentials = supervisor.contexts["turn-1"].credentials
        cancelling = asyncio.create_task(client.post("/v0/turns/turn-1/cancel"))
        async with asyncio.timeout(5):
            while not supervisor.tasks["turn-1"].cancelling():
                await asyncio.sleep(0)
            assert not cancelling.done()
            release.set()
            assert (await cancelling).json() == {"cancelled": True}
        response = (await client.get("/v0/sessions/session-1/events")).json()
        assert response["complete"] is True
        assert response["events"][-1]["type"] == "turn_ended"
        assert response["events"][-1]["data"]["outcome"] == "interrupted"
        assert not credentials
        assert "turn-1" not in supervisor.contexts
        assert (
            await client.post("/v0/turns", json=turn(turn_id="next", key="next"))
        ).status_code == 202
        await supervisor.tasks["next"]
