"""Workers on the pi loop: `delegate` runs each task as a child pi process, through the same
gate and relay as the turn, under its own thread id."""

from __future__ import annotations

import asyncio
import json

import httpx
import pytest
from mux.drivers.selfhosted.wire import Event
from mux.testing.fake_model_server import call_tool, say
from pydantic import JsonValue

from .test_pi_turns import (
    REQUEST,
    SETTLED,
    alive,
    assert_one_usage_outcome_each,
    of,
    pi_loop,
    pi_turn,
    real_binary,
    reply,
    session,
)
from .test_service import stream_events

TASKS = ["first", "second"]
DELEGATE: JsonValue = {"tool": {"call_id": "d1", "name": "delegate", "arguments": {"tasks": TASKS}}}
MAIN: list[JsonValue] = [
    {"expect": "prompt"},
    DELEGATE,
    REQUEST,
    *reply("Done"),
    session("hi", "Done"),
    SETTLED,
]
WRITE: JsonValue = {
    "tool": {
        "call_id": "c-{prompt}",
        "name": "write",
        "arguments": {"path": "{prompt}.txt", "content": "x"},
    }
}
WORKER: list[JsonValue] = [{"expect": "prompt"}, WRITE, REQUEST, *reply("wrote {prompt}"), SETTLED]


def workers_turn(max_parallel: int = 2, **fields: object) -> dict[str, object]:
    return pi_turn(**{"workers": {"max_parallel": max_parallel}, "open_events": True, **fields})


def thread(events: list[Event], thread_id: str | None, kind: str) -> list[dict[str, JsonValue]]:
    return [e.data for e in events if e.thread_id == thread_id and e.type == kind]


async def pending_actions(client: httpx.AsyncClient, count: int) -> list[Event]:
    async with asyncio.timeout(10):
        while True:
            body = (await client.get("/v0/sessions/session-1/events")).json()
            events = [Event.model_validate(event) for event in body["events"]]
            if len(asked := [e for e in events if e.type == "requires_action"]) >= count:
                return asked
            await asyncio.sleep(0.02)


def worker_starts(starts: list[dict[str, JsonValue]]) -> list[dict[str, JsonValue]]:
    return [start for start in starts if '"delegate"' not in str(start["bridge"])]


@pytest.mark.parametrize("open_events", [True, False])
async def test_workers_answer_from_their_own_process_grant_and_thread(
    tmp_path, monkeypatch, open_events
):
    """Each task runs in a fresh pi with its own directory, capability and empty session, on the
    turn's model and system prompt without `delegate`. Every event and model request of a worker
    carries its thread id; thread events only when asked for. The result is each last answer."""
    async with pi_loop(tmp_path, monkeypatch) as (client, server, fake):
        server.script([say("one"), say("two"), say("Done")])
        worker = [{"expect": "prompt"}, REQUEST, *reply("done {prompt}"), SETTLED]
        fake.script({"main": MAIN, "worker": worker})
        body = workers_turn(open_events=open_events)
        events = stream_events(await client.post("/v0/turns", json=body))
        starts = fake.records("start")
    assert of(events, "turn_ended") == [{"outcome": "completed"}]
    (result,) = thread(events, None, "tool_result")
    assert result["output"] == "Task 1 answer:\ndone first\n\nTask 2 answer:\ndone second"
    assert result["is_error"] is False
    for number, task in enumerate(TASKS, 1):
        thread_id = f"w{number}"
        assert len(thread(events, thread_id, "model_request_started")) == 1
        assert len(thread(events, thread_id, "usage")) == 1, "metered once under its thread"
        (message,) = thread(events, thread_id, "agent_message")
        assert message["message_id"] == f"turn-1:{thread_id}:1"
        expected = [{"thread_id": thread_id, "title": task}] if open_events else []
        assert thread(events, thread_id, "thread_started") == expected
        ended = [{"thread_id": thread_id, "outcome": "completed"}] if open_events else []
        assert thread(events, thread_id, "thread_ended") == ended
    assert len(thread(events, None, "usage")) == 1, "the main thread's own request"
    assert_one_usage_outcome_each(events)
    (main,) = [start for start in starts if start not in worker_starts(starts)]
    workers = worker_starts(starts)
    assert len(workers) == 2

    def tools(start: dict[str, JsonValue]) -> list[JsonValue]:
        return json.loads(str(start["bridge"]))["tools"]

    def capability(start: dict[str, JsonValue]) -> str:
        return json.loads(str(start["models"]))["providers"]["proof"]["apiKey"]

    def argv(start: dict[str, JsonValue]) -> list[str]:
        return [str(arg).replace(str(start["cwd"]), "") for arg in start["argv"]]  # type: ignore[union-attr]

    assert len({start["cwd"] for start in starts}) == 3, "a directory each"
    assert len({capability(start) for start in starts}) == 3, "a grant each"
    for start in workers:
        assert tools(start) == [t for t in tools(main) if t["name"] != "delegate"]  # type: ignore[index]
        assert argv(start) == argv(main), "same model, effort and arguments"
        assert start["system"] == main["system"], "same system prompt"
        assert "session" not in start, "an empty session"
        assert not alive(start["pid"]), "gone with its task"


async def test_a_turn_held_to_hosts_holds_its_workers_and_takes_their_limits(tmp_path, monkeypatch):
    hosts = {"only": ["acme"], "no_retention": True, "context_window": 9000}
    async with pi_loop(tmp_path, monkeypatch, extras="host_choice = true\n") as (
        client,
        server,
        fake,
    ):
        server.script([say("one"), say("two"), say("Done")])
        worker = [{"expect": "prompt"}, REQUEST, *reply("done {prompt}"), SETTLED]
        fake.script({"main": MAIN, "worker": worker})
        body = workers_turn(hosts=hosts)
        events = stream_events(await client.post("/v0/turns", json=body))
        starts = fake.records("start")
    assert of(events, "turn_ended") == [{"outcome": "completed"}]
    sent = [request.body["provider"] for request in server.requests]
    assert sent == [{"only": ["acme"], "zdr": True}] * 3, "the turn and both workers"
    for start in starts:
        (model,) = json.loads(str(start["models"]))["providers"]["proof"]["models"]
        assert model["contextWindow"] == 9000


async def test_workers_run_in_parallel_and_their_approvals_wait_while_they_live(
    tmp_path, monkeypatch
):
    """Both workers wait on an approval at once, each alive; the gate's policy applies to them
    and the decision reaches the worker that asked."""
    async with pi_loop(tmp_path, monkeypatch) as (client, server, fake):
        server.script([say("a"), say("b"), say("Done")])
        fake.script({"main": MAIN, "worker": WORKER})
        body = workers_turn(tool_policy={"write": "ask"})
        stream = asyncio.create_task(client.post("/v0/turns", json=body))
        asked = await pending_actions(client, 2)
        assert {event.thread_id for event in asked} == {"w1", "w2"}, "asked under each thread"
        workers = worker_starts(fake.records("start"))
        assert all(alive(start["pid"]) for start in workers), "both run at once"
        for event in asked:
            decision = {"action_id": event.data["action_id"], "decision": "allow"}
            response = await client.post("/v0/turns/turn-1/actions", json=decision)
            assert response.status_code == 200
        events = stream_events(await stream)
    assert of(events, "turn_ended") == [{"outcome": "completed"}]
    for number, task in enumerate(TASKS, 1):
        (written,) = thread(events, f"w{number}", "tool_result")
        assert written["is_error"] is False
        assert list((tmp_path / "home").rglob(f"work/{task}.txt")), "the allowed call ran"
    assert_one_usage_outcome_each(events)


@pytest.mark.parametrize("stop", ["cancel", "deadline"])
async def test_cancel_and_deadline_stop_every_worker(tmp_path, monkeypatch, stop):
    async with pi_loop(tmp_path, monkeypatch) as (client, _, fake):
        fake.script({"main": MAIN, "worker": WORKER})
        limits = {"max_tool_calls": 3, "deadline_s": 30 if stop == "cancel" else 3}
        body = workers_turn(tool_policy={"write": "ask"}, limits=limits)
        stream = asyncio.create_task(client.post("/v0/turns", json=body))
        await pending_actions(client, 2)
        if stop == "cancel":
            assert (await client.post("/v0/turns/turn-1/cancel")).json()["cancelled"] is True
        events = stream_events(await stream)
        starts = fake.records("start")
        commands = [command["type"] for command in fake.records("command")]
    reason = {"cancel": "cancelled", "deadline": "deadline"}[stop]
    assert of(events, "turn_ended") == [{"outcome": "interrupted", "reason": reason}]
    assert [data["outcome"] for data in of(events, "thread_ended")] == ["interrupted"] * 2
    assert commands.count("abort") == 3, "the turn's pi and each worker were asked to stop"
    assert not any(alive(start["pid"]) for start in starts), "and are gone"


async def test_a_failed_turn_stops_every_worker(tmp_path, monkeypatch):
    """A worker's request that cannot reach the provider fails the turn and stops the other
    worker."""
    async with pi_loop(tmp_path, monkeypatch, reachable=False) as (client, _, fake):
        fake.script({"main": MAIN, "worker": WORKER})
        body = workers_turn(tool_policy={"write": "ask"})
        stream = asyncio.create_task(client.post("/v0/turns", json=body))
        first, _ = await pending_actions(client, 2)
        decision = {"action_id": first.data["action_id"], "decision": "allow"}
        assert (await client.post("/v0/turns/turn-1/actions", json=decision)).status_code == 200
        events = stream_events(await stream)
        starts = fake.records("start")
    (ended,) = of(events, "turn_ended")
    assert (ended["outcome"], ended["error"]["kind"]) == ("errored", "model_failed")  # type: ignore[index]
    outcomes = {e.thread_id: e.data["outcome"] for e in events if e.type == "thread_ended"}
    other = "w2" if first.thread_id == "w1" else "w1"
    assert outcomes == {first.thread_id: "errored", other: "interrupted"}
    (unsent,) = [e for e in events if e.type == "usage"]  # never sent: metered as nothing
    assert (unsent.thread_id, unsent.data["input_tokens"]) == (first.thread_id, 0)
    assert not thread(events, None, "agent_message"), "the turn's own pi stops at the failure"
    assert_one_usage_outcome_each(events)
    assert not any(alive(start["pid"]) for start in starts)


async def test_a_failed_worker_never_reads_as_success_and_shares_the_tool_budget(
    tmp_path, monkeypatch
):
    """The delegate call, the first worker's call and the second worker's call share a budget of
    two: the second worker fails, its task says so, the result is an error, the turn goes on."""
    async with pi_loop(tmp_path, monkeypatch) as (client, server, fake):
        server.script([say("one"), say("Done")])
        fake.script({"main": MAIN, "worker": WORKER})
        limits = {"max_tool_calls": 2, "deadline_s": 30}
        body = workers_turn(max_parallel=1, limits=limits)
        events = stream_events(await client.post("/v0/turns", json=body))
    assert of(events, "turn_ended") == [{"outcome": "completed"}]
    (result,) = thread(events, None, "tool_result")
    assert result["is_error"] is True
    assert result["output"] == (
        "Task 1 answer:\nwrote first\n\nTask 2 failed:\nMaximum tool calls exceeded"
    )
    assert thread(events, "w2", "thread_ended") == [{"thread_id": "w2", "outcome": "errored"}]
    assert_one_usage_outcome_each(events)


async def test_a_worker_cut_at_the_output_limit_says_so(tmp_path, monkeypatch):
    """Half an answer never reads as a whole one to the turn that asked for it."""
    async with pi_loop(tmp_path, monkeypatch) as (client, server, fake):
        server.script([say("one"), say("two"), say("Done")])
        worker = [{"expect": "prompt"}, REQUEST, *reply("half", stop="length"), SETTLED]
        fake.script({"main": MAIN, "worker": worker})
        events = stream_events(await client.post("/v0/turns", json=workers_turn()))
    assert of(events, "turn_ended") == [{"outcome": "completed"}]
    (result,) = thread(events, None, "tool_result")
    assert str(result["output"]).count("half\n[cut off at the output limit]") == 2


async def test_real_pi_runs_a_worker_and_reads_its_answer(tmp_path, monkeypatch):
    binary = real_binary()
    async with pi_loop(tmp_path, monkeypatch, binary=binary) as (client, server, _):
        delegate = call_tool("delegate", {"tasks": ["first"]})
        server.script([delegate, say("worker-answer-3b9d"), say("Done")])
        events = stream_events(await client.post("/v0/turns", json=workers_turn(1)))
    assert of(events, "turn_ended") == [{"outcome": "completed"}]
    (result,) = thread(events, None, "tool_result")
    assert result["output"] == "Task 1 answer:\nworker-answer-3b9d", "the worker's last answer"
    assert len(thread(events, "w1", "usage")) == 1, "metered under its thread"
    assert "worker-answer-3b9d" in json.dumps(server.requests[-1].body), "the turn reads it"
    assert_one_usage_outcome_each(events)
