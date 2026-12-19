"""A clip a person shares is saved and reaches a chat model through the relay with its message."""

from __future__ import annotations

import asyncio
import base64
import hashlib
import json
import re
from pathlib import Path

import pytest
from daimon_harness import service
from daimon_harness.relay import MAX_VIDEO_BYTES, MAX_VIDEOS
from daimon_harness.runtime import TurnContext, Video, discard_event
from daimon_harness.service import Supervisor
from daimon_harness.workspace_setup import keep_clips, keep_tokens, kept_clips, watched
from mux.drivers.selfhosted.wire import FilePart, TextPart, TurnRequest
from mux.testing.fake_model_server import RecordedRequest, say
from pydantic import JsonValue

from .conftest import FakeModelAdapter, turn
from .test_pi_approvals import CALL, asked, ended
from .test_pi_turns import SETTLED, of, pending_action, pi_loop, pi_turn, reply
from .test_service import stream_events
from .test_steer import INPUT, commands, prompted, steer

CLIP = b"\x00\x00\x00\x18ftypmp42-clip-7c1d9e"
B64 = base64.b64encode(CLIP).decode()
SHARED: JsonValue = {
    "type": "file",
    "media_type": "video/mp4",
    "filename": "clip.mp4",
    "data_b64": B64,
    "watch": True,
}
# pi sends the person's text as it got it, marker included.
PROMPTED: JsonValue = {"request": {"body": {"messages": [{"role": "user", "content": "{prompt}"}]}}}
VIDEO_MODEL = '[[provider.model]]\nid = "up-model"\ninput = ["text", "video"]\n'
MARKER = re.compile(r"\[video clip\.mp4 #[0-9a-f]{12}\]")
ASK: JsonValue = {"write": "ask"}


def videos(request: RecordedRequest) -> list[str]:
    return [
        part["video_url"]["url"]
        for message in request.body["messages"]
        if isinstance(message["content"], list)
        for part in message["content"]
        if part["type"] == "video_url"
    ]


def assert_saved_and_never_journaled(home: Path, events: list[object]) -> None:
    work = home / "sessions" / hashlib.sha256(b"session-1").hexdigest()[:32] / "work"
    saved = work / "uploads/clip.mp4"
    assert saved.read_bytes() == CLIP, "a watched clip is saved like any file"
    for path in home.rglob("*"):
        if path.is_file() and path != saved:
            assert CLIP not in path.read_bytes() and B64.encode() not in path.read_bytes(), path
    assert B64 not in json.dumps(events, default=str)


async def test_a_shared_clip_is_saved_and_shown_with_its_message(tmp_path, monkeypatch):
    async with pi_loop(tmp_path, monkeypatch, extras=VIDEO_MODEL) as (client, server, fake):
        server.script([say("Seen")])
        fake.script([{"expect": "prompt"}, PROMPTED, *reply("Seen"), SETTLED])
        body = pi_turn(input=[{"type": "text", "text": "look"}, SHARED])
        events = stream_events(await client.post("/v0/turns", json=body))
        (prompt, *_) = commands(fake, "prompt")
    assert MARKER.search(str(prompt["message"])) and "images" not in prompt
    assert videos(server.requests[0]) == [f"data:video/mp4;base64,{B64}"]
    assert_saved_and_never_journaled(tmp_path / "home", [e.data for e in events])


async def test_a_steered_clip_is_bound_to_the_running_turn(tmp_path, monkeypatch):
    async with pi_loop(tmp_path, monkeypatch, extras=VIDEO_MODEL) as (client, server, fake):
        server.script([say("Seen")])
        fake.script([{"expect": "prompt"}, {"expect": "steer"}, PROMPTED, *reply("Seen"), SETTLED])
        stream = asyncio.create_task(client.post("/v0/turns", json=pi_turn(open_events=True)))
        await prompted(fake)
        assert (await client.post(INPUT, json=steer("in-1", "and this", SHARED))).status_code == 202
        events = stream_events(await stream)
        (sent,) = commands(fake, "steer")
    assert MARKER.search(str(sent["message"]))
    assert videos(server.requests[0]) == [f"data:video/mp4;base64,{B64}"]
    assert_saved_and_never_journaled(tmp_path / "home", [e.data for e in events])


async def test_a_turn_parked_on_an_approval_shows_its_clip_again_after_a_restart(
    tmp_path, monkeypatch
):
    async with pi_loop(tmp_path, monkeypatch, extras=VIDEO_MODEL) as (client, server, fake):
        server.script([say("Asked")])
        tool = {"call_id": "c1", "name": "write", "arguments": CALL["arguments"]}
        fake.script([{"expect": "prompt"}, PROMPTED, asked(), {"tool": tool}])
        body = pi_turn(input=[{"type": "text", "text": "look"}, SHARED], tool_policy=ASK)
        stream = asyncio.create_task(client.post("/v0/turns", json=body))
        action = await pending_action(client)
        stream.cancel()  # then a shutdown: the turn waits on
        (prompt,) = commands(fake, "prompt")
    marker = MARKER.search(str(prompt["message"]))
    assert marker is not None and videos(server.requests[0]), "the first run showed the clip"
    request = {"request": {"body": {"messages": [{"role": "user", "content": marker[0]}]}}}
    async with pi_loop(tmp_path, monkeypatch, extras=VIDEO_MODEL) as (client, server, fake):
        server.script([say("Done")])
        fake.script([{"expect": "prompt"}, request, *reply("Done"), SETTLED])
        decision = {"action_id": action["action_id"], "decision": "allow"}
        assert (await client.post("/v0/turns/turn-1/actions", json=decision)).status_code == 200
        events = await ended(client)
    assert videos(server.requests[0]) == [f"data:video/mp4;base64,{B64}"], "shown again"
    assert of(events, "turn_ended") == [{"outcome": "completed"}]
    assert_saved_and_never_journaled(tmp_path / "home", [e.data for e in events])


@pytest.mark.parametrize("parked", [True, False])
async def test_recovery_removes_the_clips_of_a_turn_it_ends(tmp_path, monkeypatch, parked):
    supervisor = Supervisor(tmp_path, FakeModelAdapter())
    request = TurnRequest.model_validate(turn())
    await supervisor.io(supervisor.journal.claim, request)
    state_dir = supervisor.state_dir(request.session_id)
    keep_clips(state_dir, request.turn_id, {"[video a #1]": Video("video/mp4", B64, len(CLIP))})
    if parked:  # waiting on an approval whose deadline passed while the service was down
        monkeypatch.setattr(Supervisor, "resumable", lambda *_: object())
        monkeypatch.setattr(service, "remaining", lambda *_: 0.0)
    supervisor.recover()
    assert supervisor.journal.ended(request.turn_id)
    assert kept_clips(state_dir, request.turn_id) == {}
    assert not (state_dir / "clips.json").exists(), "the person's clip goes with the turn"
    await supervisor.close()


def test_a_clips_file_is_written_whole_and_a_damaged_one_is_no_clips(tmp_path, monkeypatch):
    clip = {"[video a #1]": Video("video/mp4", B64, len(CLIP))}
    keep_clips(tmp_path, "t1", clip)
    assert kept_clips(tmp_path, "t1") == clip and kept_clips(tmp_path, "t2") == {}

    def cut(payload: object, output: object) -> None:
        output.write('{"turn_id": "t1", "vid')  # type: ignore[attr-defined]
        raise OSError("killed")

    monkeypatch.setattr("daimon_harness.workspace_setup.json.dump", cut)
    with pytest.raises(OSError):
        keep_clips(tmp_path, "t1", {"[video b #2]": clip["[video a #1]"]})
    assert kept_clips(tmp_path, "t1") == clip, "a write that died leaves the file it replaced"
    for damaged in ('{"turn_id": "t1", "vid', "{}", '{"turn_id": "t1", "videos": {"m": 1}}'):
        (tmp_path / "clips.json").write_text(damaged)
        assert kept_clips(tmp_path, "t1") == {}, damaged


async def test_a_model_without_video_gets_no_clip_but_the_saved_file(tmp_path, monkeypatch):
    async with pi_loop(tmp_path, monkeypatch) as (client, server, fake):
        server.script([say("Seen")])
        fake.script([{"expect": "prompt"}, PROMPTED, *reply("Seen"), SETTLED])
        body = pi_turn(input=[{"type": "text", "text": "look"}, SHARED])
        stream_events(await client.post("/v0/turns", json=body))
    assert videos(server.requests[0]) == [], "the relay attaches only for a model listing video"
    assert "~/uploads/clip.mp4" in json.dumps(server.requests[0].body)


def test_removing_a_kept_file_removes_its_leftover_temporary_too(tmp_path):
    """A crash between a write's create and its replace leaves `<name>.tmp`, which holds the
    same secrets; the removal of the file takes it too."""
    from types import SimpleNamespace

    context = SimpleNamespace(state_dir=tmp_path)
    for name, remove in (
        ("repository-tokens.json", lambda: keep_tokens(context, {})),
        ("clips.json", lambda: keep_clips(tmp_path, "t", {})),
    ):
        (tmp_path / f"{name}.tmp").write_text("{}")
        (tmp_path / name).write_text("{}")
        remove()
        assert list(tmp_path.iterdir()) == []


def test_clips_past_the_turns_caps_are_only_saved(tmp_path):
    context = TurnContext(TurnRequest.model_validate(turn()), tmp_path, discard_event)
    small = FilePart.model_validate({**SHARED, "data_b64": B64})  # type: ignore[dict-item]
    big = small.model_copy(
        update={"data_b64": base64.b64encode(b"x" * (MAX_VIDEO_BYTES + 1)).decode()}
    )
    parts = watched(context, [TextPart(text="look"), big, *[small] * (MAX_VIDEOS + 1)])
    markers = [part.text for part in parts[1:] if isinstance(part, TextPart)]
    assert len(markers) == MAX_VIDEOS and len(set(markers)) == len(markers), "a fresh nonce each"
    assert list(context.videos) == markers and not any(isinstance(p, FilePart) for p in parts)
