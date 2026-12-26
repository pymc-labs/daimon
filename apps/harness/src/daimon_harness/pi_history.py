"""pi session files: the journal history of a pi conversation, and conversion into one.

A pi history is the list of entries of pi's session JSONL file, header first. pi adds
entries of its own (`model_change`, `thinking_level_change`, `system`, `custom_message`,
compaction); they are kept as they are and passed back unchanged.
"""

from __future__ import annotations

import json
import uuid
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import cast

from pydantic import JsonValue

from .errors import HarnessError

SESSION_VERSION = 3
ZERO_USAGE: dict[str, JsonValue] = {
    "input": 0,
    "output": 0,
    "cacheRead": 0,
    "cacheWrite": 0,
    "totalTokens": 0,
    "cost": {"input": 0, "output": 0, "cacheRead": 0, "cacheWrite": 0, "total": 0},
}

Entry = dict[str, JsonValue]


@dataclass(frozen=True)
class ModelRef:
    """The model an assistant message is attributed to, in pi's own terms."""

    api: str  # openai-completions | openai-responses | anthropic-messages
    provider: str
    model: str


def to_jsonl(entries: list[JsonValue], cwd: str) -> bytes:
    """Serialize a history for `--session`.

    pi exits when the header's directory does not exist, and each process gets a new
    directory, so the header always names the one pi is about to run in.
    """
    lines = [
        json.dumps(
            {**cast(Entry, entry), "cwd": cwd} if is_header(entry) else entry,
            separators=(",", ":"),
        )
        for entry in entries
    ]
    return "".join(line + "\n" for line in lines).encode()


def from_jsonl(data: bytes) -> list[JsonValue]:
    """Parse a session file; anything but a header followed by JSON objects is `pi_history`."""
    try:
        entries: list[JsonValue] = [
            parse_line(line)
            # Not `splitlines`: JSON holds U+2028, U+2029 and U+0085 unescaped.
            for line in data.decode().split("\n")
            if line.strip()
        ]
    except (UnicodeDecodeError, ValueError, RecursionError) as error:
        # The message never quotes the file: it holds the conversation.
        raise HarnessError("pi_history", "pi session file is not JSON lines") from error
    if not is_pi_history(entries) or not all(isinstance(entry, dict) for entry in entries):
        raise HarnessError("pi_history", "pi session file has no header or a non-object entry")
    return entries


def parse_line(line: str) -> JsonValue:
    """Parse a line pi wrote; half a character, which UTF-8 cannot hold, becomes `?`.

    JavaScript cuts text by UTF-16 unit, so a shortened text can end inside an emoji.
    """
    value: JsonValue = json.loads(line, parse_constant=reject_constant)
    if "\\ud" not in line.lower():
        return value
    return json.loads(json.dumps(value, ensure_ascii=False).encode("utf-8", "replace"))


def reject_constant(name: str) -> JsonValue:
    raise ValueError(f"{name} is not JSON")


def is_header(entry: JsonValue) -> bool:
    return isinstance(entry, dict) and entry.get("type") == "session"


def is_pi_history(history: list[JsonValue]) -> bool:
    return bool(history) and is_header(history[0])


def entry_ids(entries: list[JsonValue]) -> set[str]:
    return {str(entry.get("id")) for entry in entries if isinstance(entry, dict)}


def append_message(entries: list[JsonValue], message: Entry) -> list[JsonValue]:
    """Add a message entry pi will read: a new 8-hex id, parented on the last entry.

    `message["timestamp"]` (Unix milliseconds) also dates the entry.
    """
    used = entry_ids(entries)
    number = len(entries)
    while f"{number:08x}" in used:
        number += 1
    last = entries[-1] if entries else None
    parent = last.get("id") if isinstance(last, dict) and not is_header(last) else None
    stamp = message.get("timestamp")
    at = (
        datetime.fromtimestamp(stamp / 1000, UTC)
        if isinstance(stamp, int | float)
        else datetime.now(UTC)
    )
    return [
        *entries,
        {
            "type": "message",
            "id": f"{number:08x}",
            "parentId": parent,
            "timestamp": iso(at),
            "message": message,
        },
    ]


def iso(at: datetime) -> str:
    return at.astimezone(UTC).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def message_of(entry: JsonValue) -> Entry | None:
    if isinstance(entry, dict) and entry.get("type") == "message":
        message = entry.get("message")
        if isinstance(message, dict):
            return message
    return None


def open_tool_calls(entries: list[JsonValue]) -> list[Entry]:
    """The last assistant message's tool calls that have no result yet, in call order."""
    calls: list[Entry] = []
    answered: set[str] = set()
    for entry in entries:
        message = message_of(entry)
        if message is None:
            continue
        if message.get("role") == "assistant":
            content = message.get("content")
            blocks = content if isinstance(content, list) else []
            calls = [
                block
                for block in blocks
                if isinstance(block, dict) and block.get("type") == "toolCall"
            ]
            answered = set()
        elif message.get("role") == "toolResult":
            answered.add(str(message.get("toolCallId")))
    return [call for call in calls if str(call.get("id")) not in answered]


def from_responses_items(
    items: list[JsonValue], session_id: str, model: ModelRef, at: datetime
) -> list[JsonValue]:
    """Convert another loop's history (Responses input items) into a pi history.

    User and assistant text, data-URL images, function calls and their outputs carry over;
    reasoning, system and other items are dropped. Consecutive assistant output and calls
    form one assistant message, as one model response did.
    """
    stamp = int(at.timestamp() * 1000)
    names: dict[str, str] = {}
    messages: list[Entry] = []
    assistant: Entry | None = None
    for item in items:
        if not isinstance(item, dict):
            continue
        kind, role = item.get("type", "message"), item.get("role")
        if kind == "function_call" or (kind == "message" and role == "assistant"):
            if assistant is None:
                assistant = {
                    "role": "assistant",
                    "content": [],
                    "api": model.api,
                    "provider": model.provider,
                    "model": model.model,
                    "usage": ZERO_USAGE,
                    "stopReason": "stop",
                    "timestamp": stamp,
                }
                messages.append(assistant)
            blocks = cast(list[JsonValue], assistant["content"])
            if kind == "function_call":
                call_id = str(item.get("call_id"))
                names[call_id] = str(item.get("name"))
                blocks.append(
                    {
                        "type": "toolCall",
                        "id": call_id,
                        "name": names[call_id],
                        "arguments": arguments(item.get("arguments")),
                    }
                )
                assistant["stopReason"] = "toolUse"
            else:
                blocks.extend(content_blocks(item.get("content")))
        elif kind == "message" and role == "user":
            assistant = None
            if content := content_blocks(item.get("content")):
                messages.append({"role": "user", "content": content, "timestamp": stamp})
        elif kind == "function_call_output":
            assistant = None
            call_id = str(item.get("call_id"))
            messages.append(
                {
                    "role": "toolResult",
                    "toolCallId": call_id,
                    "toolName": names.get(call_id, ""),
                    "content": content_blocks(item.get("output")),
                    "isError": False,
                    "timestamp": stamp,
                }
            )
    entries: list[JsonValue] = [
        {
            "type": "session",
            "version": SESSION_VERSION,
            "id": str(uuid.uuid5(uuid.NAMESPACE_URL, session_id)),
            "timestamp": iso(at),
            "cwd": "",
        }
    ]
    for message in messages:
        entries = append_message(entries, message)
    return entries


def arguments(value: JsonValue) -> JsonValue:
    """Responses carries arguments as a JSON string; pi wants an object."""
    try:
        parsed: JsonValue = json.loads(value) if isinstance(value, str) else value
    except (ValueError, RecursionError):
        return {}
    return parsed if isinstance(parsed, dict) else {}


def content_blocks(content: JsonValue) -> list[JsonValue]:
    """Responses text and data-URL image parts as pi text and image blocks."""
    if isinstance(content, str):
        return [{"type": "text", "text": content}] if content else []
    blocks: list[JsonValue] = []
    for part in content if isinstance(content, list) else []:
        if not isinstance(part, dict):
            continue
        text, image = part.get("text"), part.get("image_url")
        if part.get("type") in {"input_text", "output_text", "text"} and isinstance(text, str):
            blocks.append({"type": "text", "text": text})
        elif part.get("type") == "input_image" and isinstance(image, str):
            header, _, data = image.partition(",")
            if header.startswith("data:") and header.endswith(";base64") and data:
                blocks.append({"type": "image", "data": data, "mimeType": header[5:].split(";")[0]})
    return blocks
