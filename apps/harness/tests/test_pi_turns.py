"""Whole turns on the pi loop: the service, the adapter and the fake pi (`fake_pi.py`). The relay
forwards the fake's model requests to the fake model server; tool calls go through the gate."""

from __future__ import annotations

import asyncio
import json
import os
import socket
import sys
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from pathlib import Path

import httpx
import pytest
from daimon_harness.journal import Journal
from daimon_harness.model_adapter import INTERRUPTED_INPUT, placeholder
from daimon_harness.pi_adapter import PiModelAdapter
from daimon_harness.pi_history import append_message, from_jsonl, is_pi_history
from daimon_harness.providers import load_registry
from daimon_harness.relay import provider_auth
from daimon_harness.tools import HarnessTool, ToolOutput
from mux.drivers.selfhosted.wire import Event, TurnRequest
from mux.testing.fake_model_server import FakeModelServer, Usage, call_tool, fail, say
from mux.testing.fake_model_server.runner import serve
from pydantic import JsonValue

from .conftest import FakeModelAdapter, serve_harness, turn
from .test_service import stream_events

FAKE = Path(__file__).with_name("fake_pi.py")
KEY = "sk-proof-provider-key"
HEADER: dict[str, JsonValue] = {"type": "session", "version": 3, "id": "s1", "cwd": "/old"}
REQUEST: JsonValue = {"request": {"body": {"messages": [{"role": "user", "content": "hi"}]}}}
SETTLED: JsonValue = {"emit": {"type": "agent_settled"}}
EXTRAS = 'web_search_tool = { type = "proof:search" }\n'


def reply(text: str, stop: str = "stop") -> list[JsonValue]:
    """pi's events for one assistant message, streamed as one text delta."""
    message = {"role": "assistant", "content": [{"type": "text", "text": text}], "stopReason": stop}
    delta = {"type": "text_delta", "delta": text}
    return [
        {"emit": {"type": "message_start", "message": {"role": "assistant", "content": []}}},
        {"emit": {"type": "message_update", "assistantMessageEvent": delta}},
        {"emit": {"type": "message_end", "message": message}},
    ]


def session(*texts: str, header: bool = True) -> JsonValue:
    """A `write_session` step: alternate user and assistant messages."""
    entries: list[JsonValue] = [HEADER]
    for number, text in enumerate(texts):
        role = "assistant" if number % 2 else "user"
        content: list[JsonValue] = [{"type": "text", "text": text}]
        entries = append_message(entries, {"role": role, "content": content})
    return {"write_session": entries if header else entries[1:]}


def free_port() -> int:
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        return probe.getsockname()[1]


class Fake:
    """The fake pi's script and log, next to its executable."""

    def __init__(self, directory: Path) -> None:
        directory.mkdir(exist_ok=True)  # a restarted harness keeps the script and log
        self.directory = directory
        self.binary = directory / "fake-pi"
        self.binary.write_text(f"#!{sys.executable}\n" + FAKE.read_text())
        self.binary.chmod(0o755)

    def script(self, steps: JsonValue) -> None:
        (self.directory / "fake_pi.json").write_text(json.dumps(steps))

    def records(self, kind: str) -> list[dict[str, JsonValue]]:
        log = self.directory / "fake_pi.log"
        lines = log.read_text().splitlines() if log.exists() else []
        return [record[kind] for line in lines if kind in (record := json.loads(line))]


@asynccontextmanager
async def pi_loop(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    *,
    extras: str = "",
    reachable: bool = True,
    api: str = "chat_completions",
    binary: str | None = None,
) -> AsyncIterator[tuple[httpx.AsyncClient, FakeModelServer, Fake]]:
    """The harness on `HARNESS_LOOP=pi` with provider `proof` at the fake model server (or at a
    closed port) and the fake pi as its binary."""
    async with serve() as (url, server):
        upstream = url if reachable else f"http://127.0.0.1:{free_port()}"
        # Messages providers name their base URL without `/v1`.
        base_url = upstream if api == "messages" else upstream + "/v1"
        providers = tmp_path / "providers.toml"
        providers.write_text(
            f'[[provider]]\nid = "proof"\napi = "{api}"\nbase_url = "{base_url}"\n'
            f'key_env = "PROOF_KEY"\nprice = "free"\n{extras}'
        )
        monkeypatch.setenv("HARNESS_PROVIDERS_FILE", str(providers))
        monkeypatch.setenv("HARNESS_LOOP", "pi")
        monkeypatch.setenv("HARNESS_CONFIRM_TOOLS", "")
        monkeypatch.setenv("PROOF_KEY", KEY)
        fake = Fake(tmp_path / "bin")
        registry = load_registry(os.environ)
        adapter = PiModelAdapter(
            registry,
            provider_auth(registry, os.environ),
            binary or str(fake.binary),
            tmp_path / "pi",
            None,
        )
        adapter.abort_wait = 2
        async with serve_harness(tmp_path / "home", adapter) as (client, _, _):
            yield client, server, fake


def pi_turn(text: str = "hi", **fields: object) -> dict[str, object]:
    return {**turn(text), "model": "proof/up-model", **fields}


def of(events: list[Event], kind: str) -> list[dict[str, JsonValue]]:
    return [event.data for event in events if event.type == kind]


def assert_one_usage_outcome_each(events: list[Event]) -> None:
    """Every model request has one usage, or `usage_unavailable` and at most its estimate."""
    started = [data["request_id"] for data in of(events, "model_request_started")]
    usages = [data["request_id"] for data in of(events, "usage")]
    unknown = [d["request_id"] for d in of(events, "error") if d["kind"] == "usage_unavailable"]
    assert len(set(started)) == len(started) and len(set(usages)) == len(usages)
    assert len(set(unknown)) == len(unknown), "one outcome per request"
    assert set(usages) | set(unknown) == set(started), "one outcome per request"


async def pending_action(client: httpx.AsyncClient) -> dict[str, JsonValue]:
    async with asyncio.timeout(10):
        while True:
            events = (await client.get("/v0/sessions/session-1/events")).json()["events"]
            if pending := [e["data"] for e in events if e["type"] == "requires_action"]:
                return pending[0]
            await asyncio.sleep(0.02)


def alive(pid: JsonValue) -> bool:
    try:
        os.kill(int(str(pid)), 0)
    except ProcessLookupError:
        return False
    return True


async def test_events_map_to_harness_events_and_pi_gets_no_key(tmp_path, monkeypatch):
    """Text deltas and the final message under one message id; thinking is dropped. pi's whole
    view (environment, arguments, files) holds no key; the relay adds it upstream."""
    async with pi_loop(tmp_path, monkeypatch) as (client, server, fake):
        server.script([say("Hello")])
        thinking = {"type": "thinking_delta", "delta": "secret plan"}
        fake.script(
            [
                {"expect": "prompt"},
                REQUEST,
                {"emit": {"type": "message_start", "message": {"role": "assistant"}}},
                {"emit": {"type": "message_update", "assistantMessageEvent": thinking}},
                *reply("Hello")[1:],
                session("hi", "Hello"),
                SETTLED,
            ]
        )
        events = stream_events(await client.post("/v0/turns", json=pi_turn()))
        (start,) = fake.records("start")
    assert of(events, "turn_ended") == [{"outcome": "completed"}], "the turn completes"
    assert of(events, "agent_message_delta") == [
        {"message_id": "turn-1:main:1", "text": "Hello"}
    ], "text deltas only, under the message's id"
    assert of(events, "agent_message") == [
        {"message_id": "turn-1:main:1", "parts": [{"type": "text", "text": "Hello"}]}
    ], "the finished message"
    assert "secret plan" not in json.dumps([event.data for event in events]), "no thinking"
    assert len(of(events, "usage")) == 1, "the relay metered the request"
    assert_one_usage_outcome_each(events)
    assert KEY not in json.dumps(start), "pi never sees the provider key"
    assert "authorization" in server.requests[0].headers, "the relay adds it"


async def test_prompt_carries_text_and_images(tmp_path, monkeypatch):
    async with pi_loop(tmp_path, monkeypatch) as (client, server, fake):
        server.script([say("Seen")])
        fake.script([{"expect": "prompt"}, REQUEST, *reply("Seen"), session("hi", "Seen"), SETTLED])
        image = {"type": "image", "media_type": "image/png", "data_b64": "aGk="}
        body = pi_turn(input=[{"type": "text", "text": "look"}, image])
        stream_events(await client.post("/v0/turns", json=body))
        (prompt, *_) = fake.records("command")
    assert prompt == {
        "type": "prompt",
        "id": prompt["id"],
        "message": "look",
        "images": [{"type": "image", "data": "aGk=", "mimeType": "image/png"}],
    }, "pi's prompt holds the text and the images in its own form"


async def test_history_is_converted_written_before_and_read_back_after(tmp_path, monkeypatch):
    """Another loop's history reaches pi converted; pi's session is what the next turn gets."""
    async with serve_harness(tmp_path / "home", FakeModelAdapter()) as (client, _, _):
        stream_events(await client.post("/v0/turns", json=turn("before")))
    async with pi_loop(tmp_path, monkeypatch) as (client, server, fake):
        server.script([say("Ok"), say("Ok")])
        fake.script(
            [
                {"expect": "prompt"},
                REQUEST,
                *reply("Ok"),
                session("again", "Ok", header=False),
                SETTLED,
            ]
        )
        for number in (2, 3):
            body = {**pi_turn(), "turn_id": f"turn-{number}", "idempotency_key": f"key-{number}"}
            stream_events(await client.post("/v0/turns", json=body))
        second, third = (
            from_jsonl(str(start["session"]).encode()) for start in fake.records("start")
        )
        saved = Journal(tmp_path / "home").history("session-1")

    def texts(history: list[JsonValue]) -> list[tuple[str, str]]:
        messages = [entry["message"] for entry in history[1:] if isinstance(entry, dict)]
        return [(m["role"], m["content"][0]["text"]) for m in messages]  # type: ignore[index]

    assert texts(second) == [("user", "before"), ("assistant", "done")], "converted"
    assert texts(third) == [*texts(second), ("user", "again"), ("assistant", "Ok")], "read back"
    assert is_pi_history(saved) and texts(saved) == [*texts(third), *texts(third)[2:]], "saved"


async def test_placeholder_is_a_pi_entry_once_the_history_is_pi(tmp_path):
    """A crash mid-turn leaves the input in the history, in the history's own form."""
    adapter = PiModelAdapter(load_registry({}), {}, "pi", tmp_path, None)
    request = TurnRequest.model_validate(pi_turn("asked"))
    generic = adapter.placeholder([{"role": "user", "content": "x"}], request)
    pi = adapter.placeholder([HEADER], request)
    assert generic[-1] == placeholder([], request)[0], "other loops' form for their history"
    assert is_pi_history(pi) and len(pi) == 2, "one pi entry after the header"
    message = pi[1]["message"]  # type: ignore[index]
    assert message["role"] == "user", "a user message"  # type: ignore[index]
    text = message["content"][0]["text"]  # type: ignore[index]
    assert text.startswith(INTERRUPTED_INPUT) and "asked" in text, "marked, with the input"


async def test_replayed_turn_never_starts_pi(tmp_path, monkeypatch):
    async with pi_loop(tmp_path, monkeypatch) as (client, server, fake):
        server.script([say("Once")])
        fake.script([{"expect": "prompt"}, REQUEST, *reply("Once"), session("hi", "Once"), SETTLED])
        first = stream_events(await client.post("/v0/turns", json=pi_turn()))
        again = stream_events(await client.post("/v0/turns", json=pi_turn()))
    assert of(again, "turn_ended") == of(first, "turn_ended") == [{"outcome": "completed"}]
    assert len(fake.records("start")) == 1, "a replay answers from the journal"
    assert len(server.requests) == 1, "and makes no model request"


WRITE: JsonValue = {
    "tool": {"call_id": "c1", "name": "write", "arguments": {"path": "a.txt", "content": "x"}}
}


@pytest.mark.parametrize("decision", ["allow", "deny"])
async def test_bridge_calls_go_through_the_gate_while_pi_waits(tmp_path, monkeypatch, decision):
    """An `ask` tool waits for the decision with pi running; pi gets the gate's answer as
    plain text, and only an allowed call runs."""
    async with pi_loop(tmp_path, monkeypatch) as (client, server, fake):
        server.script([say("Asked"), say("Done")])
        fake.script(
            [
                {"expect": "prompt"},
                REQUEST,
                WRITE,
                REQUEST,
                *reply("Done"),
                session("hi", "Done"),
                SETTLED,
            ]
        )
        stream = asyncio.create_task(
            client.post("/v0/turns", json=pi_turn(tool_policy={"write": "ask"}))
        )
        action = await pending_action(client)
        (start,) = fake.records("start")
        assert alive(start["pid"]), "pi lives while the call waits for approval"
        body = {"action_id": action["action_id"], "decision": decision}
        assert (await client.post("/v0/turns/turn-1/actions", json=body)).status_code == 200
        events = stream_events(await stream)
        (answer,) = [c for c in fake.records("command") if c["type"] == "extension_ui_response"]
    value = json.loads(str(answer["value"]))
    (result,) = of(events, "tool_result")
    assert of(events, "turn_ended") == [{"outcome": "completed"}], "the turn goes on"
    assert value["is_error"] is result["is_error"] is (decision == "deny"), "the gate decides"
    assert value["content"] == [{"type": "text", "text": result["output"]}], "plain text"
    written = list((tmp_path / "home").rglob("work/a.txt"))
    assert bool(written) is (decision == "allow"), "only an allowed call runs"
    assert_one_usage_outcome_each(events)


async def test_each_bridge_call_runs_under_its_own_harness_id(tmp_path, monkeypatch):
    """A model may leave a call's id empty or repeat it: each call still runs, under an id
    of the harness's own that no two calls share."""
    calls = [
        {"tool": {"call_id": "", "name": "write", "arguments": {"path": path, "content": "x"}}}
        for path in ("a.txt", "b.txt")
    ]
    async with pi_loop(tmp_path, monkeypatch) as (client, server, fake):
        server.script([say("Asked"), say("Done")])
        fake.script(
            [
                {"expect": "prompt"},
                REQUEST,
                *calls,
                REQUEST,
                *reply("Done"),
                session("hi", "Done"),
                SETTLED,
            ]
        )
        events = stream_events(await client.post("/v0/turns", json=pi_turn()))
    ids = [use["call_id"] for use in of(events, "tool_use")]
    assert of(events, "turn_ended") == [{"outcome": "completed"}], "the turn goes on"
    assert len(set(ids)) == 2 and "" not in ids, "two calls, two ids"
    assert [result["call_id"] for result in of(events, "tool_result")] == ids
    assert len(list((tmp_path / "home").rglob("work/*.txt"))) == 2, "both ran"


async def test_bridge_answer_carries_tool_images(tmp_path):
    """Images a tool returns reach pi as image blocks after the text."""

    class Replies:
        def __init__(self) -> None:
            self.sent: list[tuple[str, str | None]] = []

        async def reply(self, request_id: str, value: str | None) -> None:
            self.sent.append((request_id, value))

    async def shot(call_id: str, arguments: dict[str, JsonValue]) -> ToolOutput:
        return ToolOutput(json.dumps({"saved": True}), images=(("image/png", "aGk="),))

    tool = HarnessTool("shot", "shot", "Screenshot.", {"type": "object"}, shot)
    adapter = PiModelAdapter(load_registry({}), {}, "pi", tmp_path, None)
    call = json.dumps({"call_id": "c1", "name": "shot", "arguments": {}})
    event = {"id": "d1", "method": "input", "title": "daimon.tool", "placeholder": call}
    pi = Replies()
    await adapter.answer(pi, {"shot": tool}, {}, event)  # type: ignore[arg-type]
    ((request_id, value),) = pi.sent
    assert request_id == "d1" and json.loads(str(value)) == {
        "content": [
            {"type": "text", "text": '{"saved": true}'},
            {"type": "image", "data": "aGk=", "mimeType": "image/png"},
        ],
        "is_error": False,
    }, "the text, then the images"


@pytest.mark.parametrize("stop", ["cancel", "deadline"])
async def test_cancel_and_deadline_end_interrupted(tmp_path, monkeypatch, stop):
    """pi is asked to abort while it waits on an approval and is gone after. The cancelled
    turn's model request failed at the relay first: interrupted still wins over that failure.
    A deadline that passes before the approval is asked (a slow machine) is tried again longer."""
    for deadline in (1, 4, 16) if stop == "deadline" else (30,):
        root = tmp_path / str(deadline)
        root.mkdir()
        async with pi_loop(root, monkeypatch, reachable=stop == "deadline") as (
            client,
            server,
            fake,
        ):
            server.script([say("Asked")])
            fake.script([{"expect": "prompt"}, REQUEST, WRITE])
            limits = {"max_tool_calls": 3, "deadline_s": deadline}
            body = pi_turn(tool_policy={"write": "ask"}, limits=limits)
            stream = asyncio.create_task(client.post("/v0/turns", json=body))
            asked = asyncio.create_task(pending_action(client))
            await asyncio.wait({stream, asked}, return_when=asyncio.FIRST_COMPLETED)
            if not asked.done():
                asked.cancel()
                await stream
                continue
            if stop == "cancel":
                assert (await client.post("/v0/turns/turn-1/cancel")).json()["cancelled"] is True
            events = stream_events(await stream)
            (start,) = fake.records("start")
            commands = [command["type"] for command in fake.records("command")]
        break
    else:
        pytest.fail("the approval was never asked")
    reason = {"cancel": "cancelled", "deadline": "deadline"}[stop]
    assert of(events, "turn_ended") == [{"outcome": "interrupted", "reason": reason}]
    assert commands == ["prompt", "abort"], "pi was asked to abort"
    assert not alive(start["pid"]), "and is gone"
    assert len(of(events, "usage" if stop == "deadline" else "model_request_started")) == 1
    assert_one_usage_outcome_each(events)


@pytest.mark.parametrize("text", ["Half a", ""])
async def test_an_answer_cut_at_the_output_limit_says_so_and_can_be_carried_on(
    tmp_path, monkeypatch, text
):
    """The turn fails with its own kind; the next one starts from what the model wrote."""
    async with pi_loop(tmp_path, monkeypatch) as (client, server, fake):
        server.script([say(text), say("Rest")])
        cut = [REQUEST, *reply(text, stop="length"), session("hi", text)]
        fake.script([{"expect": "prompt"}, *cut, SETTLED])
        events = stream_events(await client.post("/v0/turns", json=pi_turn()))
        rest = [REQUEST, *reply("Rest"), SETTLED]
        fake.script([{"expect": "prompt"}, *rest])
        again = stream_events(
            await client.post(
                "/v0/turns", json=pi_turn("carry on", turn_id="turn-2", idempotency_key="key-2")
            )
        )
    (ended,) = of(events, "turn_ended")
    assert (ended["outcome"], ended["error"]["kind"]) == ("errored", "model_incomplete")
    assert [m["parts"][0]["text"] for m in of(events, "agent_message")] == [text] * bool(text)
    assert of(again, "turn_ended") == [{"outcome": "completed"}]
    kept = [json.loads(line) for line in str(fake.records("start")[1]["session"]).splitlines()]
    assert [e["message"]["content"][0]["text"] for e in kept[1:]] == ["hi", text]


@pytest.mark.parametrize(
    ("steps", "kind"),
    [
        (reply("", stop="error"), "model_failed"),
        ([{"emit": {"type": "auto_retry_start"}}], "pi_protocol"),
        ([{"tool": {"call_id": "c1", "name": "nope", "arguments": {}}}], "pi_protocol"),
        (
            [{"emit": {"type": "extension_ui_request", "id": "d", "method": "select"}}],
            "pi_protocol",
        ),
        ([{"emit": {"type": "extension_error", "error": "boom"}}], "pi_extension"),
        ([{"exit": 1}], "pi_exit"),
    ],
)
async def test_model_and_protocol_failures_end_errored(tmp_path, monkeypatch, steps, kind):
    """A model error, a retry, an unknown tool, another dialog, a failed bridge and an early
    exit each end the turn errored, after one metered request; no tool runs."""
    async with pi_loop(tmp_path, monkeypatch) as (client, server, fake):
        server.script([say("Hm")])
        fake.script([{"expect": "prompt"}, REQUEST, *steps, SETTLED])
        events = stream_events(await client.post("/v0/turns", json=pi_turn()))
    (ended,) = of(events, "turn_ended")
    assert (ended["outcome"], ended["error"]["kind"]) == ("errored", kind)  # type: ignore[index]
    assert of(events, "tool_use") == [], "nothing reached the gate"
    assert len(of(events, "usage")) == 1, "the request was metered once"
    assert_one_usage_outcome_each(events)


TOO_LONG_TEXT = "This endpoint's maximum context length is 131072 tokens."
REFUSED = [
    {"expect": "prompt"},
    REQUEST,
    {
        "emit": {
            "type": "message_end",
            "message": {
                "role": "assistant",
                "content": [],
                "stopReason": "error",
                "errorMessage": f"400: {TOO_LONG_TEXT}",
            },
        }
    },
    SETTLED,
]


async def test_a_thread_too_long_to_summarize_goes_on_without_its_old_messages(
    tmp_path, monkeypatch
):
    """History pi could not shorten fails one attempt, never the reply: it runs once more on the
    message alone, told what is missing. The next turn carries on from there."""
    async with pi_loop(tmp_path, monkeypatch) as (client, server, fake):
        server.script([say("One"), fail(400, TOO_LONG_TEXT), say("Two")])
        fake.script([{"expect": "prompt"}, REQUEST, *reply("One"), session("a", "One"), SETTLED])
        await client.post("/v0/turns", json=pi_turn("a"))
        answer = [{"expect": "prompt"}, REQUEST, *reply("Two"), session("b", "Two"), SETTLED]
        fake.script({"continued": REFUSED, "fresh": answer})
        body = {**pi_turn("b"), "turn_id": "turn-2", "idempotency_key": "key-2"}
        events = stream_events(await client.post("/v0/turns", json=body))
        _, first, second = fake.records("start")
        history = json.dumps(Journal(tmp_path / "home").history("session-1"))
    assert of(events, "turn_ended") == [{"outcome": "completed"}], "the person is answered"
    assert [e["kind"] for e in of(events, "error")] == ["context_truncated"]
    assert "session" in first and "session" not in second, "the second try starts empty"
    assert "do not see them" in str(second["system"]), "and says so to the model"
    assert "Two" in history and "One" not in history
    assert_one_usage_outcome_each(events)


async def test_a_message_too_long_by_itself_says_so_and_leaves_the_thread_as_it_was(
    tmp_path, monkeypatch
):
    async with pi_loop(tmp_path, monkeypatch) as (client, server, fake):
        server.script([say("One"), fail(400, TOO_LONG_TEXT), fail(400, TOO_LONG_TEXT)])
        fake.script([{"expect": "prompt"}, REQUEST, *reply("One"), session("a", "One"), SETTLED])
        await client.post("/v0/turns", json=pi_turn("a"))
        before = Journal(tmp_path / "home").history("session-1")
        fake.script(REFUSED)
        body = {**pi_turn("huge"), "turn_id": "turn-2", "idempotency_key": "key-2"}
        events = stream_events(await client.post("/v0/turns", json=body))
        after = Journal(tmp_path / "home").history("session-1")
    (ended,) = of(events, "turn_ended")
    assert ended["error"]["kind"] == "thread_too_long"  # type: ignore[index]
    assert after == before, "the next message does not carry the one that was too long"


async def test_relay_failure_ends_errored_whatever_pi_says(tmp_path, monkeypatch):
    """An upstream that cannot be reached fails the turn even when pi answers; one outcome."""
    async with pi_loop(tmp_path, monkeypatch, reachable=False) as (client, _, fake):
        fake.script([{"expect": "prompt"}, REQUEST, *reply("Fine"), session("hi", "Fine"), SETTLED])
        events = stream_events(await client.post("/v0/turns", json=pi_turn()))
    (ended,) = of(events, "turn_ended")
    assert (ended["outcome"], ended["error"]["kind"]) == ("errored", "model_failed")  # type: ignore[index]
    # The request never left, so it is metered as nothing rather than unknown.
    assert [(e["input_tokens"], e["output_tokens"]) for e in of(events, "usage")] == [(0, 0)]
    assert_one_usage_outcome_each(events)


async def test_pi_capabilities_reach_pi_and_the_request(tmp_path, monkeypatch):
    """effort is pi's thinking level; web_search reaches the upstream body; a denied
    search tool is left out of the bridge (search_tools); a provider id routes (providers)."""
    async with pi_loop(tmp_path, monkeypatch, extras=EXTRAS) as (client, server, fake):
        server.script([say("Ok")])
        fake.script([{"expect": "prompt"}, REQUEST, *reply("Ok"), session("hi", "Ok"), SETTLED])
        body = pi_turn(
            effort="high",
            web_search=True,
            tool_policy={"glob": "deny", "grep": "ask"},
        )
        events = stream_events(await client.post("/v0/turns", json=body))
        (start,) = fake.records("start")
        health = (await client.get("/v0/healthz")).json()["capabilities"]
    assert of(events, "turn_ended") == [{"outcome": "completed"}]
    argv = [str(arg) for arg in start["argv"]]  # type: ignore[union-attr]
    assert argv[argv.index("--thinking") + 1] == "high", "effort is the thinking level"
    (upstream,) = server.requests
    assert {"type": "proof:search"} in upstream.body["tools"], "the search tool is added"
    tools = [tool["name"] for tool in json.loads(str(start["bridge"]))["tools"]]
    assert "grep" in tools and "glob" not in tools, "a denied tool is never offered"
    assert set(health) >= {"effort", "web_search", "search_tools", "providers"}


async def test_a_model_that_can_skip_thinking_does_unless_asked(tmp_path, monkeypatch):
    extras = 'quiet_efforts = { up-model = "none", must = "low" }\n'
    asked = [("up-model", None), ("up-model", "high"), ("must", None)]
    async with pi_loop(tmp_path, monkeypatch, extras=extras) as (client, server, fake):
        for number, (model, effort) in enumerate(asked):
            server.script([say("Ok")])
            fake.script([{"expect": "prompt"}, REQUEST, *reply("Ok"), session("hi"), SETTLED])
            fields = {"model": f"proof/{model}", "turn_id": f"turn-{number}"}
            fields |= {"idempotency_key": f"key-{number}"} | ({"effort": effort} if effort else {})
            body = pi_turn(**fields)
            await client.post("/v0/turns", json=body)
        argvs = [start["argv"] for start in fake.records("start")]
    levels = [a[a.index("--thinking") + 1] if "--thinking" in a else None for a in argvs]  # type: ignore[union-attr,operator,index]
    assert levels == ["off", "high", None]


async def test_a_refused_search_answers_422_before_the_turn(tmp_path, monkeypatch):
    async with pi_loop(tmp_path, monkeypatch) as (client, _, fake):
        response = await client.post("/v0/turns", json=pi_turn(web_search=True))
    assert (response.status_code, response.json()["detail"]) == (422, "unsupported_field")
    assert fake.records("start") == [], "pi never started"


APIS = ["chat_completions", "responses", "messages"]


def real_binary() -> str:
    binary = os.environ.get("HARNESS_PI_BINARY")
    if not binary:
        pytest.skip("set HARNESS_PI_BINARY to the pinned pi to run the real binary tests")
    return binary


@pytest.mark.parametrize("api", APIS)
async def test_real_pi_runs_a_whole_turn_with_a_tool_call(tmp_path, monkeypatch, api):
    """The pinned binary, through the relay and the gate, against the fake model server."""
    binary = real_binary()
    async with pi_loop(tmp_path, monkeypatch, api=api, binary=binary) as (client, server, _):
        server.script([call_tool("write", {"path": "a.txt", "content": "x"}), say("Done")])
        events = stream_events(await client.post("/v0/turns", json=pi_turn("write a.txt")))
        saved = Journal(tmp_path / "home").history("session-1")
    assert of(events, "turn_ended") == [{"outcome": "completed"}], "the turn completes"
    (result,) = of(events, "tool_result")
    assert result["is_error"] is False, "the call ran through the gate"
    assert list((tmp_path / "home").rglob("work/a.txt")), "and wrote the file"
    first, second = server.requests
    assert "write" in first.tool_names, "the bridge offers the harness tools"
    assert str(result["output"]) in json.dumps(second.body), "pi sends the result back"
    assert len(of(events, "usage")) == 2, "both requests are metered"
    assert_one_usage_outcome_each(events)
    assert of(events, "agent_message")[-1]["parts"] == [{"type": "text", "text": "Done"}]
    assert is_pi_history(saved), "pi's session is the history"


@pytest.mark.parametrize("api", APIS)
async def test_real_pi_never_retries_a_failed_request(tmp_path, monkeypatch, api):
    binary = real_binary()
    async with pi_loop(tmp_path, monkeypatch, api=api, binary=binary) as (client, server, _):
        server.script([fail(500), say("Too late")])
        events = stream_events(await client.post("/v0/turns", json=pi_turn()))
    assert of(events, "turn_ended")[0]["outcome"] == "errored", "the failure ends the turn"
    assert len(server.requests) == 1, "nothing is retried"
    assert_one_usage_outcome_each(events)


async def test_real_pi_gives_the_model_a_message_that_names_the_bridge_command(
    tmp_path, monkeypatch
):
    """pi runs a prompt that starts with a command's name as that command; a member's text
    never does, so it reaches the model as written."""
    binary = real_binary()
    async with pi_loop(tmp_path, monkeypatch, binary=binary) as (client, server, _):
        server.script([say("Done")])
        text = "/daimon-continue with the report"
        events = stream_events(await client.post("/v0/turns", json=pi_turn(text)))
    assert of(events, "turn_ended") == [{"outcome": "completed"}], "the turn completes"
    (request,) = server.requests
    assert text in json.dumps(request.body), "the model reads the member's text"


async def test_real_pi_gives_the_model_a_failed_call_and_its_reason(tmp_path, monkeypatch):
    binary = real_binary()
    async with pi_loop(tmp_path, monkeypatch, binary=binary) as (client, server, _):
        edit = {"path": "a.txt", "old": "x", "new": "y"}
        server.script([call_tool("edit", edit), say("No such file")])
        events = stream_events(await client.post("/v0/turns", json=pi_turn("edit a.txt")))
    assert of(events, "turn_ended") == [{"outcome": "completed"}], "a failed call is a result"
    (result,) = of(events, "tool_result")
    assert result["is_error"] is True, "and it reads as failed"
    assert "no such file or directory" in json.dumps(server.requests[1].body), "with why"


async def test_real_pi_compacts_a_long_conversation_through_the_relay(tmp_path, monkeypatch):
    """Past its window, pi summarizes the conversation through the relay, metered; the next
    turn's request carries the summary."""
    binary = real_binary()
    extras = '[[provider.model]]\nid = "up-model"\ncontext_window = 65536\n'
    full = Usage(input_tokens=60_000)  # past the window less what pi reserves
    async with pi_loop(tmp_path, monkeypatch, binary=binary, extras=extras) as (client, server, _):
        # More than pi keeps unsummarized, in few stream chunks: each is a durable event.
        long = say(("word" * 250 + " ") * 100, usage=full)
        server.script([long, say("summary-5e1f"), say("Done")])
        first = stream_events(await client.post("/v0/turns", json=pi_turn("start")))
        body = {**pi_turn("go on"), "turn_id": "turn-2", "idempotency_key": "key-2"}
        second = stream_events(await client.post("/v0/turns", json=body))
        history = Journal(tmp_path / "home").history("session-1")
    for events in (first, second):
        assert of(events, "turn_ended") == [{"outcome": "completed"}]
        assert_one_usage_outcome_each(events)
    assert len(of(first, "usage")) == 2, "the summary request is metered too"
    assert any(entry.get("type") == "compaction" for entry in history), "pi kept its summary"
    assert "summary-5e1f" in json.dumps(server.requests[-1].body), "and sends it on"


async def test_real_pi_leaves_room_for_a_summary_of_text_with_long_words(tmp_path, monkeypatch):
    """pi guesses a request's tokens from its characters. Text with many characters per token
    looks like a full window, so the summary request asked for one token and every later message
    failed. The summary has room, and the thread goes on."""
    binary = real_binary()
    extras = '[[provider.model]]\nid = "up-model"\ncontext_window = 131072\n'
    async with pi_loop(tmp_path, monkeypatch, binary=binary, extras=extras) as (client, server, _):
        server.script(
            [
                say("got block 0", usage=Usage(input_tokens=60_000)),
                say("got block 1", usage=Usage(input_tokens=72_000)),  # past half the window
                say("summary-5e1f"),
                say("Done"),
            ]
        )
        for number, text in enumerate(("internationalization " * 21_500, "word " * 16_000, "go")):
            keys = {"turn_id": f"turn-{number}", "idempotency_key": f"key-{number}"}
            response = await client.post("/v0/turns", json={**pi_turn(text), **keys})
            assert of(stream_events(response), "turn_ended") == [{"outcome": "completed"}]
    summary, last = server.requests[2:]
    limit = summary.body.get("max_completion_tokens") or summary.body.get("max_tokens")
    assert limit == 4096, "the summary request has room for a summary"
    assert "summary-5e1f" in json.dumps(last.body), "and the next message carries it"
