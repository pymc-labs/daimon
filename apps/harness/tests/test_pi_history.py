"""pi session files: round trip, conversion from other loops, harness entries, open tool calls."""

from __future__ import annotations

import json
from datetime import UTC, datetime

import pytest
from daimon_harness.errors import HarnessError
from daimon_harness.pi_history import (
    ModelRef,
    append_message,
    from_jsonl,
    from_responses_items,
    is_pi_history,
    open_tool_calls,
    parse_line,
    to_jsonl,
)
from hypothesis import given
from hypothesis import strategies as st
from pydantic import JsonValue

AT = datetime(2026, 12, 17, 10, 0, tzinfo=UTC)
MODEL = ModelRef("openai-completions", "proof", "up-model")
HEADER: dict[str, JsonValue] = {
    "type": "session",
    "version": 3,
    "id": "s1",
    "timestamp": "2026-12-17T10:00:00.000Z",
    "cwd": "/old",
}
# What pi 1.10.0 wrote after a turn on a harness-written file: its own entry types interleaved.
PI_WRITTEN: list[JsonValue] = [
    HEADER,
    {"type": "model_change", "id": "a1", "parentId": None, "provider": "proof", "modelId": "m"},
    {"type": "thinking_level_change", "id": "a2", "parentId": "a1", "thinkingLevel": "off"},
    {
        "type": "message",
        "id": "a3",
        "parentId": "a2",
        "message": {"role": "system", "sections": {"cwd": "/w"}, "toolsAdded": ["echo"]},
    },
    {"type": "custom_message", "id": "a4", "parentId": "a3", "customType": "daimon-resume"},
    {"type": "compaction", "id": "a5", "parentId": "a4", "summary": "s", "tokensBefore": 9},
]


def assistant(*blocks: JsonValue) -> dict[str, JsonValue]:
    return {"role": "assistant", "content": list(blocks), "timestamp": 1797500000000}


def call(call_id: str) -> dict[str, JsonValue]:
    return {"type": "toolCall", "id": call_id, "name": "echo", "arguments": {}}


def result(call_id: str) -> dict[str, JsonValue]:
    return {"role": "toolResult", "toolCallId": call_id, "timestamp": 1797500001000}


def test_round_trip_keeps_pi_entries_and_names_the_new_directory():
    """Every entry pi writes comes back unchanged; only the header's cwd follows the process."""
    data = to_jsonl(PI_WRITTEN, "/pi/abc")
    parsed = from_jsonl(data)
    assert parsed[1:] == PI_WRITTEN[1:], "pi's own entries must pass through unchanged"
    assert parsed[0] == {**HEADER, "cwd": "/pi/abc"}, "pi exits when the header's cwd is missing"
    assert data.endswith(b"\n") and data.count(b"\n") == len(PI_WRITTEN), "one line per entry"


def test_from_jsonl_keeps_text_holding_other_line_separators():
    """pi escapes only what JSON must, so a PDF's or a web page's separators arrive raw."""
    entry = {"type": "message", "id": "a", "text": "one\u2028two\u2029three\x85four\u2028"}
    lines = [json.dumps(each, ensure_ascii=False) + "\n" for each in (HEADER, entry)]
    assert from_jsonl("".join(lines).encode())[1] == entry, "one line is one entry"


@pytest.mark.parametrize(
    ("written", "read"),
    [
        (r"a\ud83d", "a?"),
        (r"\uDE00b", "?b"),
        (r"\ud83d\ude00", "\U0001f600"),
        (r"\\ud83d", r"\ud83d"),
    ],
)
def test_parse_line_replaces_only_half_a_character(written: str, read: str):
    """The journal stores events as UTF-8, so a text pi cut inside an emoji must not reach it."""
    assert parse_line(f'{{"text":"{written}"}}') == {"text": read}


@pytest.mark.parametrize(
    "data",
    [b"", b'{"type":"message"}\n', b'{"type":"session"}\n[1]\n', b"{not json\n", b"\xff\n"],
)
def test_from_jsonl_refuses_a_file_that_is_not_a_session(data: bytes):
    """No header, a non-object entry, bad JSON or bad UTF-8 is the one `pi_history` error."""
    with pytest.raises(HarnessError) as refused:
        from_jsonl(data)
    assert refused.value.kind == "pi_history", "a bad session file must fail as pi_history"


@given(st.binary())
def test_from_jsonl_parses_or_raises_pi_history_for_any_bytes(data: bytes):
    """A file pi wrote is outside input: it either parses or raises the documented error."""
    try:
        entries = from_jsonl(data)
    except HarnessError as error:
        assert error.kind == "pi_history", "only the pi_history error may escape"
    else:
        assert is_pi_history(entries), "a parsed file always starts with its header"


def test_append_message_gives_a_new_id_parented_on_the_last_entry():
    """Harness-written entries chain on the last entry with an 8-hex id unused in the file."""
    entries = append_message([HEADER, {"type": "message", "id": "00000002"}], result("c1"))
    added = entries[-1]
    assert isinstance(added, dict), "the entry is an object"
    assert added["parentId"] == "00000002", "the parent is the last entry"
    assert added["id"] == "00000003", "the id skips ids already in the file"
    assert added["timestamp"] == "2026-12-17T09:33:21.000Z", "the entry is dated by its message"
    first = append_message([HEADER], result("c1"))[-1]
    assert isinstance(first, dict) and first["parentId"] is None, "the header is no parent"


@pytest.mark.parametrize(
    ("messages", "expected"),
    [
        ([assistant(call("c1"), call("c2"))], ["c1", "c2"]),
        ([assistant(call("c1"), call("c2")), result("c1")], ["c2"]),
        ([assistant(call("c1")), result("c1")], []),
        ([assistant(call("c1")), assistant({"type": "text", "text": "done"})], []),
        ([assistant(call("a|item")), {"role": "user", "content": "go on"}], ["a|item"]),
        ([], []),
    ],
)
def test_open_tool_calls_are_the_last_assistant_calls_without_a_result(messages, expected):
    """Only the last assistant message counts; call ids are opaque strings."""
    entries: list[JsonValue] = [HEADER, *PI_WRITTEN[1:]]
    for message in messages:
        entries = append_message(entries, message)
    found = [call["id"] for call in open_tool_calls(entries)]
    assert found == expected, "open calls must be the unanswered calls of the last answer"


def test_from_responses_items_converts_another_loops_history():
    """Text, data-URL images, calls and outputs carry over; reasoning and system items do not."""
    items: list[JsonValue] = [
        {"role": "system", "content": "be terse"},
        {"role": "user", "content": "Interrupted turn input: {}"},
        {
            "role": "user",
            "content": [
                {"type": "input_text", "text": "look"},
                {
                    "type": "input_image",
                    "image_url": "data:image/png;base64,iVBO",
                    "detail": "auto",
                },
                {"type": "input_image", "image_url": "https://example.com/a.png"},
            ],
        },
        {"type": "reasoning", "id": "r1", "summary": []},
        {
            "type": "message",
            "role": "assistant",
            "content": [{"type": "output_text", "text": "ok"}],
        },
        {"type": "function_call", "call_id": "c1", "name": "echo", "arguments": '{"text":"hi"}'},
        {"type": "function_call", "call_id": "c2", "name": "echo", "arguments": "not json"},
        {"type": "function_call_output", "call_id": "c1", "output": "hi"},
        {
            "type": "function_call_output",
            "call_id": "c2",
            "output": [{"type": "input_text", "text": "x"}],
        },
        {
            "type": "message",
            "role": "assistant",
            "content": [{"type": "output_text", "text": "done"}],
        },
    ]
    entries = from_responses_items(items, "session-1", MODEL, AT)
    header, *rest = entries
    assert isinstance(header, dict) and header["type"] == "session", "a pi history has a header"
    assert header["version"] == 3, "pi 1.10.0 reads session version 3"
    messages = [entry["message"] for entry in rest if isinstance(entry, dict)]
    assert [m["role"] for m in messages if isinstance(m, dict)] == [
        "user",
        "user",
        "assistant",
        "toolResult",
        "toolResult",
        "assistant",
    ], "output and calls of one response form one assistant message"
    image_user, first_answer, second_output = messages[1], messages[2], messages[4]
    assert isinstance(image_user, dict) and image_user["content"] == [
        {"type": "text", "text": "look"},
        {"type": "image", "data": "iVBO", "mimeType": "image/png"},
    ], "only base64 images carry over, as pi image blocks"
    assert isinstance(first_answer, dict) and first_answer["content"] == [
        {"type": "text", "text": "ok"},
        {"type": "toolCall", "id": "c1", "name": "echo", "arguments": {"text": "hi"}},
        {"type": "toolCall", "id": "c2", "name": "echo", "arguments": {}},
    ], "calls keep their ids and get object arguments"
    assert (first_answer["stopReason"], first_answer["api"], first_answer["model"]) == (
        "toolUse",
        "openai-completions",
        "up-model",
    ), "the assistant message is attributed to the turn's model"
    assert isinstance(second_output, dict) and second_output["toolName"] == "echo", "named call"
    assert open_tool_calls(entries) == [], "every converted call has its result"
    again = from_responses_items(items, "session-1", MODEL, AT)
    assert json.dumps(again) == json.dumps(entries), "conversion is deterministic"
