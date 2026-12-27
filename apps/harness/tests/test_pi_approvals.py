"""Approvals that outlive a harness restart on the pi loop: a turn parked on a main-thread
approval waits through a restart and continues from its snapshot once decided."""

from __future__ import annotations

import asyncio
import base64
import json
import re
from pathlib import Path

import httpx
import pytest
from daimon_harness import service
from daimon_harness.journal import Journal, Parked
from daimon_harness.pi_history import append_message, open_tool_calls
from mux.drivers.selfhosted.wire import Event
from mux.testing.fake_model_server import call_tool, say
from pydantic import JsonValue

from .test_pi_turns import (
    HEADER,
    REQUEST,
    SETTLED,
    of,
    pending_action,
    pi_loop,
    pi_turn,
    real_binary,
    reply,
)
from .test_steer import commands, user

KEY = "key-value-7c2f9e1d"
TOKEN = "ghs_token7c2f9e1d"
URL = "https://127.0.0.1:9/owner/name"  # refused at once: the clone fails, the turn goes on
CONTENT = b"parked-file-7c2f9e1d"
CALL: JsonValue = {
    "type": "toolCall",
    "id": "c1",
    "name": "write",
    "arguments": {"path": "a.txt", "content": "x"},
}


def asked(call: JsonValue = CALL) -> JsonValue:
    """pi's session as it stands when the bridge asks: the prompt and the call."""
    entries = append_message(
        [HEADER], {"role": "user", "content": [{"type": "text", "text": "hi"}]}
    )
    text = {"type": "text", "text": f"saw {KEY}"}
    return {
        "write_session": append_message(entries, {"role": "assistant", "content": [text, call]})
    }


async def park(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    call: JsonValue = CALL,
    sent: JsonValue = None,
    tokens: dict[str, str] | None = None,
    **fields: object,
) -> str:
    """A turn parked on its `call` approval, then a harness shutdown; the action id. The
    bridge sends `sent` as the call's arguments (default: those in pi's session)."""
    assert isinstance(call, dict)
    part = {
        "type": "file",
        "media_type": "text/plain",
        "filename": "notes.txt",
        "data_b64": base64.b64encode(CONTENT).decode(),
    }
    body = pi_turn(
        input=[{"type": "text", "text": "hi"}, part],
        tool_policy={str(call["name"]): "ask"},
        secrets={"keys_file": f'export API_KEY="{KEY}"\n', "repository_tokens": tokens or {}},
        **fields,
    )
    async with pi_loop(tmp_path, monkeypatch) as (client, server, fake):
        server.script([say("Asked")])
        arguments = call["arguments"] if sent is None else sent
        tool = {"call_id": call["id"], "name": call["name"], "arguments": arguments}
        fake.script([{"expect": "prompt"}, REQUEST, asked(call), {"tool": tool}])
        stream = asyncio.create_task(client.post("/v0/turns", json=body))
        action = await pending_action(client)
        stream.cancel()  # the client goes; the turn waits on
    return str(action["action_id"])


def journal_state(home: Path) -> tuple[Parked | None, list[JsonValue], bool]:
    journal = Journal(home)
    try:
        request = journal.find("turn-1")
        assert request is not None
        parked = journal.parked(request)
        return parked, journal.history("session-1"), journal.ended("turn-1")
    finally:
        journal.close()


async def ended(client: httpx.AsyncClient) -> list[Event]:
    async with asyncio.timeout(10):
        while True:
            response = await client.get("/v0/sessions/session-1/events")
            events = [Event.model_validate(e) for e in response.json()["events"]]
            if of(events, "turn_ended"):
                return events
            await asyncio.sleep(0.02)


def written(tmp_path: Path) -> bool:
    return bool(list((tmp_path / "home").rglob("work/a.txt")))


@pytest.mark.parametrize("decision", ["allow", "deny"])
async def test_an_approval_outlives_a_restart_and_its_call_runs_once(
    tmp_path, monkeypatch, decision
):
    action_id = await park(tmp_path, monkeypatch)
    parked, history, done = journal_state(tmp_path / "home")
    assert parked is not None and not done, "parked, undecided, not ended"
    assert (parked.action_id, parked.tool_call_id) == (action_id, "c1")
    assert parked.arguments == CALL["arguments"] and parked.call_id not in ("", "c1")
    assert parked.decision is None
    assert [call["id"] for call in open_tool_calls(history)] == ["c1"], "the snapshot waits"
    for path in (tmp_path / "home").rglob("*"):
        if path.is_file() and path.name != ".env" and "uploads" not in path.parts:
            data = path.read_bytes()
            assert CONTENT not in data and KEY.encode() not in data, path.name

    async with pi_loop(tmp_path, monkeypatch) as (client, server, fake):
        server.script([say("Done")])
        fake.script([{"expect": "prompt"}, REQUEST, *reply("Done"), SETTLED])
        events = (await client.get("/v0/sessions/session-1/events")).json()["events"]
        assert not [e for e in events if e["type"] == "turn_ended"], "still waiting"
        body = {"action_id": action_id, "decision": decision}
        response = await client.post("/v0/turns/turn-1/actions", json=body)
        assert response.json() == {"accepted": True}
        again = await client.post("/v0/turns/turn-1/actions", json=body)
        other = {**body, "decision": "deny" if decision == "allow" else "allow"}
        conflict = await client.post("/v0/turns/turn-1/actions", json=other)
        events = await ended(client)
        starts = fake.records("start")
        (prompt,) = commands(fake, "prompt")[1:]
    assert again.json() == {"accepted": True} and conflict.status_code == 409
    assert of(events, "turn_ended") == [{"outcome": "completed"}], "the turn goes on"
    assert len(of(events, "status_running")) == len(of(events, "tool_use")) == 1
    assert len(of(events, "requires_action")) == 1, "never asked again"
    (result,) = of(events, "tool_result")
    assert result["call_id"] == parked.call_id, "the call runs under the id it parked with"
    assert result["is_error"] is (decision == "deny") and written(tmp_path) is (decision == "allow")
    resumed = [json.loads(line) for line in str(starts[1]["session"]).splitlines()]
    (answer,) = [e["message"] for e in resumed if e.get("message", {}).get("role") == "toolResult"]
    assert answer["toolCallId"] == "c1" and answer["isError"] is (decision == "deny")
    resume = json.loads(str(starts[1]["bridge"]))["resume"]
    assert prompt["message"] == f"/{resume}", "pi continues after the result, by the bridge"
    assert resume != json.loads(str(starts[0]["bridge"]))["resume"], "under a name nobody types"


async def test_an_approval_outlives_its_container_before_the_first_checkpoint(
    tmp_path, monkeypatch
):
    """The pool makes room by removing a conversation's container and keeps its volume."""
    monkeypatch.setenv("HARNESS_SESSION_MODE", "single")
    monkeypatch.setenv("HARNESS_CHECKPOINT_DIR", str(tmp_path / "checkpoints"))
    action_id = await park(tmp_path, monkeypatch)
    saved = [path.suffix for path in (tmp_path / "checkpoints").rglob("*") if path.is_file()]
    assert ".json" in saved and ".zst" not in saved, "only the turn's claim is saved"
    async with pi_loop(tmp_path, monkeypatch) as (client, server, fake):
        server.script([say("Done")])
        fake.script([{"expect": "prompt"}, REQUEST, *reply("Done"), SETTLED])
        body = {"action_id": action_id, "decision": "allow"}
        response = await client.post(
            "/v0/turns/turn-1/actions", params={"session_id": "session-1"}, json=body
        )
        assert response.json() == {"accepted": True}
        events = await ended(client)
    assert of(events, "turn_ended") == [{"outcome": "completed"}] and written(tmp_path)


async def test_a_resumed_call_runs_the_arguments_the_bridge_sent(tmp_path, monkeypatch):
    raw = {**CALL, "arguments": {"path": "a.txt", "content": "raw"}}
    action_id = await park(tmp_path, monkeypatch, call=raw, sent=CALL["arguments"])
    async with pi_loop(tmp_path, monkeypatch) as (client, server, fake):
        server.script([say("Done")])
        fake.script([{"expect": "prompt"}, REQUEST, *reply("Done"), SETTLED])
        body = {"action_id": action_id, "decision": "allow"}
        assert (await client.post("/v0/turns/turn-1/actions", json=body)).status_code == 200
        await ended(client)
    (path,) = (tmp_path / "home").rglob("work/a.txt")
    assert path.read_text() == "x", "what the person approved, not the session's copy"


async def test_a_decision_recorded_before_a_crash_ends_the_turn_without_the_call(
    tmp_path, monkeypatch
):
    action_id = await park(tmp_path, monkeypatch)
    journal = Journal(tmp_path / "home")
    request = journal.find("turn-1")
    assert request is not None
    journal.decide(request, action_id, "allow")  # durable, then the process died
    journal.close()
    async with pi_loop(tmp_path, monkeypatch) as (client, _, fake):
        events = await ended(client)
        body = {"action_id": action_id, "decision": "allow"}
        response = await client.post("/v0/turns/turn-1/actions", json=body)
        starts = fake.records("start")
    assert of(events, "turn_ended")[0]["reason"] == "restart"
    assert response.status_code == 404 and len(starts) == 1, "never asked or run again"
    assert not written(tmp_path) and journal_state(tmp_path / "home")[0] is None


@pytest.mark.parametrize("stop", ["cancel", "late"])
async def test_cancel_or_a_late_decision_ends_a_parked_turn(tmp_path, monkeypatch, stop):
    action_id = await park(tmp_path, monkeypatch, open_events=True)
    async with pi_loop(tmp_path, monkeypatch) as (client, _, fake):
        steered = await client.post(
            "/v0/turns/turn-1/input",
            json={"input_id": "in-1", "input": [{"type": "text", "text": "more"}]},
        )
        if stop == "cancel":
            response = await client.post("/v0/turns/turn-1/cancel")
            assert response.json() == {"cancelled": True}
        else:
            monkeypatch.setattr(service, "remaining", lambda *_: 0.0)  # the deadline passed
            body = {"action_id": action_id, "decision": "allow"}
            response = await client.post("/v0/turns/turn-1/actions", json=body)
            assert response.status_code == 404
        events = await ended(client)
        starts = fake.records("start")
    assert steered.status_code == 202, "a parked turn takes inputs"
    (end,) = of(events, "turn_ended")
    assert end["outcome"] == "interrupted" and end["undelivered_inputs"] == ["in-1"]
    assert end["reason"] == ("cancelled" if stop == "cancel" else "deadline")
    assert len(starts) == 1 and not written(tmp_path)
    assert journal_state(tmp_path / "home")[0] is None, "the row goes with the turn"


async def test_an_input_steered_while_parked_reaches_the_continuation(tmp_path, monkeypatch):
    action_id = await park(tmp_path, monkeypatch, open_events=True)
    async with pi_loop(tmp_path, monkeypatch) as (client, server, fake):
        server.script([say("Done")])
        fake.script([{"expect": "prompt"}, user("more"), REQUEST, *reply("Done"), SETTLED])
        steer = {"input_id": "in-1", "input": [{"type": "text", "text": "more"}]}
        response = await client.post("/v0/turns/turn-1/input", json=steer)
        assert response.json()["state"] == "queued"
        body = {"action_id": action_id, "decision": "allow"}
        assert (await client.post("/v0/turns/turn-1/actions", json=body)).status_code == 200
        events = await ended(client)
        (prompt,) = commands(fake, "prompt")[1:]
    assert prompt["message"] == "more", "the held input is the continuation's prompt"
    assert of(events, "user_input") == [{"input_id": "in-1"}], "and is delivered"
    assert of(events, "turn_ended") == [{"outcome": "completed"}]


async def test_a_continued_turn_hides_the_keys_file_as_its_first_run_did(tmp_path, monkeypatch):
    read = {"type": "toolCall", "id": "c1", "name": "read", "arguments": {"path": ".daimon/.env"}}
    action_id = await park(tmp_path, monkeypatch, call=read)
    async with pi_loop(tmp_path, monkeypatch) as (client, server, fake):
        server.script([say("Done")])
        fake.script([{"expect": "prompt"}, REQUEST, *reply("Done"), SETTLED])
        body = {"action_id": action_id, "decision": "allow"}
        assert (await client.post("/v0/turns/turn-1/actions", json=body)).status_code == 200
        events = await ended(client)
    (result,) = of(events, "tool_result")
    assert "[redacted]" in str(result["output"]) and KEY not in str(result["output"])
    for path in (tmp_path / "home").rglob("*"):
        if path.is_file() and path.name != ".env":
            assert KEY.encode() not in path.read_bytes(), path.name


async def test_a_continued_turn_reaches_its_repository_through_a_new_grant(tmp_path, monkeypatch):
    """The restart revoked the first run's grant; the continuation grants again from the
    tokens the service kept, and no file a tool can read holds one."""
    read = {
        "type": "toolCall",
        "id": "c1",
        "name": "read",
        "arguments": {"path": ".daimon/gitconfig"},
    }
    repositories = [{"url": URL, "path": "owner/name"}]
    action_id = await park(
        tmp_path, monkeypatch, call=read, repositories=repositories, tokens={URL: TOKEN}
    )
    (config,) = (tmp_path / "home").rglob("work/.daimon/gitconfig")
    capability = re.compile(r"127\.0\.0\.1:[0-9]+/([0-9a-f]{32})")
    (first,) = capability.findall(config.read_text())
    async with pi_loop(tmp_path, monkeypatch) as (client, server, fake):
        server.script([say("Done")])
        fake.script([{"expect": "prompt"}, REQUEST, *reply("Done"), SETTLED])
        body = {"action_id": action_id, "decision": "allow"}
        assert (await client.post("/v0/turns/turn-1/actions", json=body)).status_code == 200
        events = await ended(client)
    (result,) = of(events, "tool_result")
    (second,) = capability.findall(str(result["output"]))
    assert second != first and URL in str(result["output"])
    for path in (tmp_path / "home").rglob("*"):
        if path.is_file() and path.name != "repository-tokens.json":
            assert TOKEN.encode() not in path.read_bytes(), path


def blocks(message: dict[str, JsonValue]) -> list[dict[str, JsonValue]]:
    content = message["content"]
    if isinstance(content, str):
        return [{"type": "text", "text": content}]
    assert isinstance(content, list)
    return [block for block in content if isinstance(block, dict)]


def blocks_of(content: list[dict[str, JsonValue]], kind: str) -> list[dict[str, JsonValue]]:
    return [block for block in content if block["type"] == kind]


def assert_messages_api_accepts(messages: list[JsonValue]) -> None:
    """The request shape the Anthropic Messages API accepts: it joins consecutive messages of one
    role into one turn, the first turn is the user's, every `tool_use` is answered by a
    `tool_result` that opens the next user turn, and no `tool_result` follows other content."""
    turns: list[tuple[str, list[dict[str, JsonValue]]]] = []
    for message in messages:
        assert isinstance(message, dict)
        role, content = str(message["role"]), blocks(message)
        if turns and turns[-1][0] == role:
            turns[-1][1].extend(content)
        else:
            turns.append((role, content))
    assert turns[0][0] == "user", "the first turn is the user's"
    for index, (role, content) in enumerate(turns):
        results = [b for b in content if b["type"] == "tool_result"]
        assert content[: len(results)] == results, "tool results come before any other content"
        if role == "assistant":
            assert not results, "only the user answers a call"
            calls = [b["id"] for b in content if b["type"] == "tool_use"]
            if calls:
                assert index + 1 < len(turns), "a call is answered in the next turn"
                answers = [b["tool_use_id"] for b in blocks_of(turns[index + 1][1], "tool_result")]
                assert answers == calls, "every call has its result, in the next user turn"


async def test_real_pi_resumes_a_parked_turn_with_a_request_the_messages_api_accepts(
    tmp_path, monkeypatch
):
    """After a restart pi gets the call's result and a separate continue message: two user
    messages in a row, which the Messages API joins into one turn."""
    binary = real_binary()
    body = pi_turn(tool_policy={"write": "ask"})
    async with pi_loop(tmp_path, monkeypatch, api="messages", binary=binary) as (client, server, _):
        server.script([call_tool("write", {"path": "a.txt", "content": "x"})])
        stream = asyncio.create_task(client.post("/v0/turns", json=body))
        action = await pending_action(client)
        stream.cancel()
    async with pi_loop(tmp_path, monkeypatch, api="messages", binary=binary) as (client, server, _):
        server.script([say("Done")])
        decision = {"action_id": action["action_id"], "decision": "allow"}
        await client.post("/v0/turns/turn-1/actions", json=decision)
        events = await ended(client)
        (request,) = server.requests
    assert of(events, "turn_ended") == [{"outcome": "completed"}], "the turn goes on"
    messages = request.body["messages"]
    assert [m["role"] for m in messages][-3:] == ["assistant", "user", "user"], "the shape pi sends"
    assert_messages_api_accepts(messages)


async def test_real_pi_waits_on_an_approval_dialog_and_runs_the_approved_call(
    tmp_path, monkeypatch
):
    binary = real_binary()
    body = pi_turn("write a.txt", tool_policy={"write": "ask"})
    async with pi_loop(tmp_path, monkeypatch, binary=binary) as (client, server, _):
        server.script([call_tool("write", {"path": "a.txt", "content": "x"}), say("Done")])
        stream = asyncio.create_task(client.post("/v0/turns", json=body))
        action = await pending_action(client)
        decision = {"action_id": action["action_id"], "decision": "allow"}
        assert (await client.post("/v0/turns/turn-1/actions", json=decision)).status_code == 200
        events = await ended(client)
        stream.cancel()
    assert of(events, "turn_ended") == [{"outcome": "completed"}], "the turn goes on"
    (result,) = of(events, "tool_result")
    assert result["is_error"] is False and written(tmp_path), "the approved call ran"
    assert len(server.requests) == 2, "and pi sent its result back"
