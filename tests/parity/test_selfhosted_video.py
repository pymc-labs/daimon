"""A clip a person shares reaches a self-hosted chat model with its message, as on Gemini.

Executable record of the whole path, each half run through its own code: Daimon turns the clip
into a video block (`daimon.core.media.video`), the codec into a neutral video part under the
person's file name, and the driver sends it as one file part to watch, only to a harness that
lists `video` (`packages/mux/tests/drivers/selfhosted/test_turn_options.py`). The harness saves
it, leaves a marker with a fresh nonce in its place on the turn and steer paths, and its model
relay attaches the clip to the chat request whose user message holds that marker
(`apps/harness/tests/test_pi_video.py` runs it through the fake pi and model server).
"""

import ast
import base64
import json
from pathlib import Path

import pytest
from daimon.core.media.video import build_video_block
from daimon.core.turn.io import neutral_inputs
from daimon_harness.journal import stored_request
from daimon_harness.providers import ProviderRegistry
from daimon_harness.relay import with_videos
from daimon_harness.runtime import TurnContext, discard_event
from daimon_harness.service import capabilities
from daimon_harness.workspace_setup import watched
from mux.contracts.events import VideoPart
from mux.drivers.selfhosted.wire import FilePart, TextPart, TurnRequest, required_capabilities

ROOT = Path(__file__).resolve().parents[2]
CLIP = b"\x00\x00\x00\x18ftypisom-shared-clip"


def shared_part() -> FilePart:
    """The file part the driver sends for a clip shared as `my clip.mp4`."""
    block = build_video_block(CLIP, "video/mp4", "my clip.mp4")
    [message] = neutral_inputs([{"type": "user.message", "content": [block]}])  # type: ignore[list-item]
    [video] = message.content
    assert isinstance(video, VideoPart) and video.filename == "my_clip.mp4"
    return FilePart(
        media_type=video.media_type,
        filename=video.filename,
        data_b64=video.data_base64,
        watch=True,
    )


def turn(*parts: FilePart | TextPart) -> TurnRequest:
    return TurnRequest.model_validate(
        {
            "session_id": "s",
            "turn_id": "t",
            "idempotency_key": "k",
            "model": "m",
            "instructions": "",
            "input": [part.model_dump(mode="json") for part in parts],
            "mcp_servers": [],
            "skills": [],
            "limits": {"max_tool_calls": 1, "deadline_s": 30},
        }
    )


def chat(content: str) -> bytes:
    return json.dumps({"model": "m", "messages": [{"role": "user", "content": content}]}).encode()


def test_only_the_pi_loop_lists_video_so_the_driver_sends_the_others_the_line() -> None:
    request = turn(shared_part())
    assert "video" in required_capabilities(request)
    registry = ProviderRegistry({}, None)
    assert "video" in capabilities("pi", registry)
    assert not any("video" in capabilities(loop, registry) for loop in ("agents_sdk", "codex"))


def test_the_harness_shows_the_clip_with_its_message_and_journals_no_bytes(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("HARNESS_TEST_MODE", "1")  # no separate tool UID here
    part = shared_part()
    request = turn(TextPart(text="look"), part)
    context = TurnContext(request, tmp_path, discard_event)
    look, marker = watched(context, request.input)
    assert isinstance(marker, TextPart) and marker.text.startswith("[video my_clip.mp4 #")
    sent = json.loads(with_videos(chat(f"look {marker.text}"), context.videos))
    clip = f"data:video/mp4;base64,{base64.b64encode(CLIP).decode()}"
    assert sent["messages"][0]["content"][-1] == {"type": "video_url", "video_url": {"url": clip}}
    forged = chat("[video my_clip.mp4 #000000000000]")
    assert with_videos(forged, context.videos) == forged, "a marker the model wrote attaches none"
    assert part.data_b64 not in stored_request(request).model_dump_json()


@pytest.mark.parametrize("caller", ["prepare_workspace", "save_input_files"])
def test_the_turn_and_steer_paths_both_bind_clips(caller: str) -> None:
    source = (ROOT / "apps/harness/src/daimon_harness/workspace_setup.py").read_text()
    [function] = [
        node
        for node in ast.walk(ast.parse(source))
        if isinstance(node, ast.AsyncFunctionDef) and node.name == caller
    ]
    calls = {
        node.func.id
        for node in ast.walk(function)
        if isinstance(node, ast.Call) and isinstance(node.func, ast.Name)
    }
    assert "watched" in calls, f"{caller} must turn shared clips into markers"
