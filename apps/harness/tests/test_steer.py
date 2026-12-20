"""Steer inputs: `POST /v0/turns/{id}/input`, delivery in the pi loop, and what a turn's end and
a restart say about the inputs it never took."""

from __future__ import annotations

import asyncio
import base64
import hashlib
import json
import struct
import zlib

import pytest
from daimon_harness.journal import ConflictError, Journal
from daimon_harness.runtime import TurnContext, thread_emit
from daimon_harness.service import create_app
from mux.drivers.selfhosted.wire import TurnRequest
from mux.testing.fake_model_server import say
from pydantic import JsonValue

from .conftest import FakeModelAdapter, serve_harness, turn
from .test_pi_turns import (
    REQUEST,
    SETTLED,
    Fake,
    of,
    pi_loop,
    pi_turn,
    real_binary,
    reply,
    session,
)
from .test_service import stream_events

INPUT = "/v0/turns/turn-1/input"
KEY = "key-value-5d1e8b4a"
CONTENT = b"steer-file-5d1e8b4a"


def user(text: str) -> JsonValue:
    """pi starting a user message, as it does for a prompt or a steer it takes."""
    message = {"role": "user", "content": [{"type": "text", "text": text}]}
    return {"emit": {"type": "message_start", "message": message}}


def steer(input_id: str = "in-1", text: str = "more", *parts: JsonValue) -> dict[str, JsonValue]:
    return {"input_id": input_id, "input": [{"type": "text", "text": text}, *parts]}


def png(width: int, height: int) -> JsonValue:
    """A blank grayscale PNG as an image part."""

    def chunk(kind: bytes, data: bytes) -> bytes:
        body = kind + data
        return struct.pack(">I", len(data)) + body + struct.pack(">I", zlib.crc32(body))

    header = struct.pack(">IIBBBBB", width, height, 8, 0, 0, 0, 0)
    rows = zlib.compress(bytes(height * (width + 1)))
    data = (
        b"\x89PNG\r\n\x1a\n" + chunk(b"IHDR", header) + chunk(b"IDAT", rows) + chunk(b"IEND", b"")
    )
    return {"type": "image", "media_type": "image/png", "data_b64": base64.b64encode(data).decode()}


async def prompted(fake: Fake) -> None:
    """pi has its prompt, so the turn runs."""
    async with asyncio.timeout(10):
        while not fake.records("command"):
            await asyncio.sleep(0.02)


def commands(fake: Fake, kind: str) -> list[dict[str, JsonValue]]:
    return [command for command in fake.records("command") if command["type"] == kind]


async def test_a_steer_reaches_pi_once_is_announced_and_is_idempotent(tmp_path, monkeypatch):
    async with pi_loop(tmp_path, monkeypatch) as (client, server, fake):
        server.script([say("Done")])
        fake.script(
            [
                {"expect": "prompt"},
                {"expect": "steer"},
                user("more"),
                REQUEST,
                *reply("Done"),
                session("hi", "Done"),
                SETTLED,
            ]
        )
        stream = asyncio.create_task(client.post("/v0/turns", json=pi_turn(open_events=True)))
        await prompted(fake)
        first = await client.post(INPUT, json=steer())
        events = stream_events(await stream)
        again = await client.post(INPUT, json=steer())
        other = await client.post(INPUT, json=steer(text="other"))
        late = await client.post(INPUT, json=steer("in-2"))
        unknown = await client.post("/v0/turns/nope/input", json=steer())
        steers = commands(fake, "steer")
    assert (first.status_code, first.json()) == (202, {"input_id": "in-1", "state": "queued"})
    assert [c["message"] for c in steers] == ["more"], "pi got the steer once"
    assert of(events, "user_input") == [{"input_id": "in-1"}], "delivered once, announced"
    assert of(events, "turn_ended") == [{"outcome": "completed"}], "nothing left undelivered"
    assert again.json() == {"input_id": "in-1", "state": "delivered"}, "a retry reads its state"
    assert [other.status_code, late.status_code, unknown.status_code] == [409, 409, 404]


async def test_a_steer_with_an_image_is_delivered_once_whatever_pi_notes_on_it(
    tmp_path, monkeypatch
):
    """pi appends a note to the text of a message whose image it resized; that is still the
    steer, delivered, and nothing is left for core to answer again."""
    note = "more\n\n[Image: original 3000x2000, displayed at 2000x1333.]"
    async with pi_loop(tmp_path, monkeypatch) as (client, server, fake):
        server.script([say("Done")])
        fake.script(
            [
                {"expect": "prompt"},
                {"expect": "steer"},
                user(note),
                REQUEST,
                *reply("Done"),
                session("hi", "Done"),
                SETTLED,
            ]
        )
        stream = asyncio.create_task(client.post("/v0/turns", json=pi_turn(open_events=True)))
        await prompted(fake)
        assert (await client.post(INPUT, json=steer("in-1", "more", png(8, 8)))).status_code == 202
        events = stream_events(await stream)
    assert of(events, "user_input") == [{"input_id": "in-1"}], "delivered"
    assert of(events, "turn_ended") == [{"outcome": "completed"}], "nothing left undelivered"


async def test_real_pi_delivers_a_steer_with_a_large_image_once(tmp_path, monkeypatch):
    """The pinned binary resizes the image and notes it in the text; the steer is delivered."""
    binary = real_binary()
    extras = '[[provider.model]]\nid = "up-model"\ninput = ["text", "image"]\n'
    async with pi_loop(tmp_path, monkeypatch, binary=binary, extras=extras) as (client, server, _):
        server.script([say("First", delay_s=2), say("Second")])
        stream = asyncio.create_task(client.post("/v0/turns", json=pi_turn(open_events=True)))
        await server.wait_for_requests(1)
        body = steer("in-1", "look at this", png(3000, 2000))
        assert (await client.post(INPUT, json=body)).status_code == 202
        events = stream_events(await stream)
    assert of(events, "user_input") == [{"input_id": "in-1"}], "delivered"
    assert of(events, "turn_ended") == [{"outcome": "completed"}], "nothing left undelivered"
    assert len(server.requests) == 2, "pi answered the steer in the same turn"
    assert "[Image:" in json.dumps(server.requests[1].body), "pi noted the resize"


@pytest.mark.parametrize("held", [True, False])
async def test_a_steer_held_as_pi_settled_is_cleared_then_prompted_or_undelivered(
    tmp_path, monkeypatch, held
):
    """pi keeps a steer that came as it settled; the loop clears it before any new prompt."""
    after: list[JsonValue] = [{"expect": "prompt"}, user("late"), *reply("Again"), SETTLED]
    async with pi_loop(tmp_path, monkeypatch) as (client, server, fake):
        server.script([say("Done")])
        fake.script(
            [
                {"expect": "prompt"},
                {"expect": "steer"},
                REQUEST,
                *reply("Done"),
                session("hi", "Done"),
                SETTLED,
                {"expect": "clear_queue", "data": {"steering": ["late"] if held else []}},
                *(after if held else []),
            ]
        )
        stream = asyncio.create_task(client.post("/v0/turns", json=pi_turn(open_events=True)))
        await prompted(fake)
        assert (await client.post(INPUT, json=steer(text="late"))).status_code == 202
        events = stream_events(await stream)
        kinds = [c["type"] for c in fake.records("command")]
        prompts = [c["message"] for c in commands(fake, "prompt")]
    if held:
        assert prompts == ["hi", "late"], "prompted again"
        assert kinds.index("clear_queue") < len(kinds) - 1 - kinds[::-1].index("prompt"), "cleared"
        assert of(events, "user_input") == [{"input_id": "in-1"}]
        assert of(events, "turn_ended") == [{"outcome": "completed"}]
    else:
        assert prompts == ["hi"], "never prompted again without a cleared steer"
        assert of(events, "user_input") == []
        assert of(events, "turn_ended") == [
            {"outcome": "completed", "undelivered_inputs": ["in-1"]}
        ]


async def test_steer_files_are_saved_and_no_bytes_or_secrets_reach_the_journal(
    tmp_path, monkeypatch, capfd
):
    part: JsonValue = {
        "type": "file",
        "media_type": "text/plain",
        "filename": "notes.txt",
        "data_b64": base64.b64encode(CONTENT).decode(),
    }
    markers = (CONTENT, part["data_b64"].encode(), KEY.encode())  # type: ignore[union-attr]
    secrets = {"keys_file": f'export API_KEY="{KEY}"\n'}
    async with pi_loop(tmp_path, monkeypatch) as (client, server, fake):
        server.script([say("Done")])
        fake.script([{"expect": "prompt"}, {"expect": "steer"}, REQUEST, *reply("Done"), SETTLED])
        body = pi_turn(open_events=True, secrets=secrets)
        stream = asyncio.create_task(client.post("/v0/turns", json=body))
        await prompted(fake)
        response = await client.post(INPUT, json=steer("in-1", f"use {KEY}", part))
        events = stream_events(await stream)
        (sent,) = commands(fake, "steer")
    home = tmp_path / "home"
    work = home / "sessions" / hashlib.sha256(b"session-1").hexdigest()[:32] / "work"
    saved, private = work / "uploads/notes.txt", work / ".daimon/.env"
    assert response.status_code == 202 and saved.read_bytes() == CONTENT, "saved as a turn's"
    assert "~/uploads/notes.txt" in str(sent["message"]), "pi is told where the file is"
    assert of(events, "turn_ended")[0]["undelivered_inputs"] == ["in-1"]
    for path in home.rglob("*"):
        if path.is_file() and path not in (saved, private):
            assert not any(marker in path.read_bytes() for marker in markers), path.name
    assert not any(marker.decode() in json.dumps([e.data for e in events]) for marker in markers)
    captured = capfd.readouterr()
    assert not any(marker.decode() in captured.out + captured.err for marker in markers)


async def test_a_steered_file_over_the_disk_limit_is_refused_as_a_turns_is(tmp_path, monkeypatch):
    part: JsonValue = {
        "type": "file",
        "media_type": "text/plain",
        "filename": "notes.txt",
        "data_b64": base64.b64encode(CONTENT).decode(),
    }

    async def full(self: TurnContext, limit: int) -> float:
        return limit

    async with pi_loop(tmp_path, monkeypatch) as (client, server, fake):
        server.script([say("Done")])
        fake.script([{"expect": "prompt"}, {"expect": "steer"}, REQUEST, *reply("Done"), SETTLED])
        stream = asyncio.create_task(client.post("/v0/turns", json=pi_turn(open_events=True)))
        await prompted(fake)
        monkeypatch.setattr(TurnContext, "disk_usage", full)
        refused = await client.post(INPUT, json=steer("in-1", "see this", part))
        plain = await client.post(INPUT, json=steer("in-2"))
        events = stream_events(await stream)
        steers = commands(fake, "steer")
    detail = refused.json()["detail"]
    assert (refused.status_code, detail["kind"]) == (503, "workspace_setup_failed")
    assert detail["message"].startswith("Files sent with this message were not saved.")
    assert plain.status_code == 202 and [c["message"] for c in steers] == ["more"]
    assert "in-1" not in json.dumps([e.data for e in events]), "nothing of it was queued"


async def test_inputs_a_restart_left_queued_are_listed_undelivered(tmp_path):
    request = TurnRequest.model_validate({**turn(), "open_events": True})
    journal = Journal(tmp_path)
    assert journal.claim(request)
    for input_id in ("in-1", "in-2"):
        journal.queue_input(request, input_id, input_id, "{}")
    journal.deliver_input(request, "in-1", announce=True)
    journal.close()
    app = create_app(home=tmp_path, token="test", adapter=FakeModelAdapter())
    async with app.router.lifespan_context(app):
        pass
    journal = Journal(tmp_path)
    try:
        events = journal.events("session-1")
        with pytest.raises(ConflictError, match="turn_not_running"):
            journal.queue_input(request, "in-3", "in-3", "{}")
    finally:
        journal.close()
    assert of(events, "user_input") == [{"input_id": "in-1"}]
    (ended,) = of(events, "turn_ended")
    assert ended["undelivered_inputs"] == ["in-2"], "each input ends delivered or undelivered"


async def test_another_threads_events_carry_its_id(tmp_path):
    class Threaded(FakeModelAdapter):
        async def run(self, context: TurnContext, history: list[JsonValue]) -> list[JsonValue]:
            worker = thread_emit(context.emit, "w1")
            await worker("agent_message", {"message_id": "w1:1", "parts": []})
            return await super().run(context, history)

    async with serve_harness(tmp_path, Threaded()) as (client, _, _):
        events = stream_events(await client.post("/v0/turns", json=turn()))
    messages = [event.thread_id for event in events if event.type == "agent_message"]
    assert messages[0] == "w1" and set(messages[1:]) == {None}, "the main thread has none"


async def test_input_is_refused_when_the_loop_does_not_steer(tmp_path):
    async with serve_harness(tmp_path, FakeModelAdapter()) as (client, _, _):
        response = await client.post(INPUT, json=steer())
    assert response.status_code == 422, "the other loops do not list steer"
