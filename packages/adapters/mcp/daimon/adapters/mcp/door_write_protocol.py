"""Admit exact write arguments and interpret one completed receiver answer."""

from __future__ import annotations

import json
from collections.abc import Iterator
from dataclasses import dataclass
from typing import Literal, Never, cast

from daimon.adapters.mcp.door_transport import (
    REFUSED_BEFORE_RUNNING,
    BufferedDoorReply,
    DoorRequest,
    public_door_answer,
)
from daimon.core.door_arguments import ExactArguments, prepare_arguments
from daimon.core.mcp_rpc import MAX_RESPONSE_BYTES, PROTOCOL_VERSION
from daimon.core.stores.domain import ProofReceipt
from daimon.core.stores.write_proofs import Success, WriteResolution
from daimon_door import UNCONFIRMED, JsonValue, strict_json

_INVALID = "invalid write request"
_SPACE = " \t\r\n"
_ENVELOPE = frozenset({"jsonrpc", "id", "method", "params"})
_PARAMS = frozenset({"name", "arguments", "_meta"})
_MAX_JSON_DEPTH = 10
_MAX_INTEGER_DIGITS = 640
_INTEGER_LIMIT = 10**_MAX_INTEGER_DIGITS
_MAX_EXPONENT_DIGITS = 7


@dataclass(frozen=True, slots=True)
class WriteRequest:
    request_id: int | str
    server: str
    tool: str
    arguments: ExactArguments


class WriteRequestTooLarge(ValueError):
    """The entire request exceeds the signed receiver's byte limit."""


type WriteAnswer = (
    tuple[Success, dict[str, JsonValue]]
    | tuple[Literal[WriteResolution.REFUSED], str | None]
    | tuple[Literal[WriteResolution.LOST], str | None]
)


def _bad_constant(_: str) -> Never:
    raise ValueError(_INVALID)


def _wire_numbers(data: bytes) -> Iterator[bytes]:
    """Bound JSON value depth and yield unsigned number spellings before decoding."""
    depth = 0
    index = 0
    while index < len(data):
        byte = data[index]
        index += 1
        if byte in b" \t\r\n":
            continue
        if byte in b"}]":
            depth -= 1
            if depth < 0:
                raise ValueError(_INVALID)
            continue
        if depth > _MAX_JSON_DEPTH:
            raise ValueError(_INVALID)
        if byte in b"{[":
            depth += 1
        elif byte == 34:  # Opening quote.
            while index < len(data):
                current = data[index]
                index += 1
                if current == 34:
                    break
                if current == 92:  # Skip the escaped byte.
                    index += 1
        elif byte in b"0123456789":
            start = index - 1
            while index < len(data) and data[index] in b"0123456789.eE+-":
                index += 1
            yield data[start:index]


def _check_number(token: bytes) -> None:
    coefficient, marker, exponent = token.lower().partition(b"e")
    if marker and len(exponent.lstrip(b"+-0")) > _MAX_EXPONENT_DIGITS:
        raise ValueError(_INVALID)
    if not marker and b"." not in coefficient and len(coefficient) > _MAX_INTEGER_DIGITS:
        raise ValueError(_INVALID)


def _check_pairs(pairs: list[tuple[str, object]]) -> None:
    if len({key for key, _ in pairs}) != len(pairs):
        raise ValueError(_INVALID)


def _skip_space(text: str, index: int) -> int:
    while index < len(text) and text[index] in _SPACE:
        index += 1
    return index


def _members(text: str, decoder: json.JSONDecoder) -> dict[str, str]:
    """Keep the original value spans of one nonempty object."""
    index = _skip_space(text, 0)
    if not text.startswith("{", index):
        raise ValueError(_INVALID)
    index += 1
    members: dict[str, str] = {}
    while True:
        index = _skip_space(text, index)
        if not text.startswith('"', index):
            raise ValueError(_INVALID)
        key, end = decoder.raw_decode(text, index)
        key = cast("str", key)
        if key in members:
            raise ValueError(_INVALID)
        index = _skip_space(text, end)
        if not text.startswith(":", index):
            raise ValueError(_INVALID)
        start = _skip_space(text, index + 1)
        _, end = decoder.raw_decode(text, start)
        members[key] = text[start:end]
        index = _skip_space(text, end)
        if text.startswith("}", index):
            if _skip_space(text, index + 1) != len(text):
                raise ValueError(_INVALID)
            return members
        if not text.startswith(",", index):
            raise ValueError(_INVALID)
        index += 1


def _request(server: str, text: str) -> WriteRequest:
    # The span reader keeps number tokens as strings. Only the argument
    # preparer interprets the original fractional spelling.
    decoder = json.JSONDecoder(
        parse_int=str,
        parse_float=str,
        parse_constant=_bad_constant,
        object_pairs_hook=_check_pairs,
    )
    envelope = _members(text, decoder)
    if envelope.keys() != _ENVELOPE:
        raise ValueError(_INVALID)
    params = _members(envelope["params"], decoder)
    if "name" not in params or params.keys() - _PARAMS:
        raise ValueError(_INVALID)
    # The span reader validates caller metadata along with the other JSON members.
    # Only the approved arguments and server-generated metadata go to the receiver.
    if strict_json(envelope["jsonrpc"]) != "2.0" or strict_json(envelope["method"]) != "tools/call":
        raise ValueError(_INVALID)
    request_id = strict_json(envelope["id"])
    if type(request_id) is not int and type(request_id) is not str:
        raise ValueError(_INVALID)
    tool = strict_json(params["name"])
    if type(tool) is not str:
        raise ValueError(_INVALID)
    if "arguments" in params:
        raw = params["arguments"]
        if not raw.startswith("{"):
            raise ValueError(_INVALID)
        arguments = prepare_arguments(server, tool, raw.encode("utf-8"))
    else:
        arguments = prepare_arguments(server, tool)
    return WriteRequest(request_id, server, tool, arguments)


def parse_write_request(*, server: str, body: bytes) -> WriteRequest:
    """Parse the original bounded request before framework JSON conversion."""
    if type(body) is not bytes:
        raise ValueError(_INVALID)
    if len(body) > MAX_RESPONSE_BYTES:
        raise WriteRequestTooLarge("write request too large")
    if type(server) is not str:
        raise ValueError(_INVALID)
    try:
        for token in _wire_numbers(body):
            _check_number(token)
        return _request(server, body.decode("utf-8"))
    except (ValueError, RecursionError):
        raise ValueError(_INVALID) from None


def _events(text: str) -> Iterator[str]:
    """Read every field of a complete signed response stream."""
    text = text.replace("\r\n", "\n").replace("\r", "\n")
    if not text.endswith("\n\n"):
        raise ValueError("invalid receiver response")
    data: list[str] = []
    fields: set[str] = set()
    for line in text.split("\n"):
        if not line:
            if fields and not data:
                raise ValueError("invalid receiver response")
            if data:
                yield "\n".join(data)
            data.clear()
            fields.clear()
            continue
        if line.startswith(":"):
            continue
        name, separator, value = line.partition(":")
        if not separator:
            raise ValueError("invalid receiver response")
        value = value.removeprefix(" ")
        if name == "data":
            data.append(value)
            continue
        if name in fields:
            raise ValueError("invalid receiver response")
        fields.add(name)
        if name == "event" and value == "message":
            continue
        if name == "id" and "\0" not in value:
            continue
        if name == "retry" and value.isascii() and value.isdecimal():
            continue
        raise ValueError("invalid receiver response")


def _answer_object(body: bytes, content_type: str) -> dict[str, JsonValue]:
    text = body.decode("utf-8")
    if content_type == "text/event-stream":
        (text,) = _events(text)
    elif content_type != "application/json":
        raise ValueError("invalid receiver response")
    for token in _wire_numbers(text.encode("utf-8")):
        _check_number(token)
        if token.isdigit():
            continue
        coefficient = token.lower().partition(b"e")[0]
        if coefficient.strip(b"0.") and float(token) == 0.0:
            raise ValueError("invalid receiver response")
    answer = strict_json(text)
    if not isinstance(answer, dict) or set(answer) - {"jsonrpc", "id", "result", "error"}:
        raise ValueError("invalid receiver response")
    return answer


def _visible_content(result: dict[str, JsonValue]) -> str | None:
    content = result.get("content")
    if not isinstance(content, list):
        raise ValueError("invalid receiver response")
    blocks: list[JsonValue] = []
    texts: list[str] = []
    for block in content:
        if not isinstance(block, dict):
            raise ValueError("invalid receiver response")
        kind = block.get("type")
        if kind in ("resource", "resource_link"):
            continue
        if kind == "text":
            text = block.get("text")
            if not isinstance(text, str):
                raise ValueError("invalid receiver response")
            texts.append(text)
        blocks.append(block)
    receipt = ProofReceipt(text="\n".join(texts)) if texts else ProofReceipt()
    result["content"] = blocks
    return receipt.text


def _classify(request_id: int | str, answer: dict[str, JsonValue]) -> WriteAnswer:
    original = answer.get("result")
    uncertain = False
    if isinstance(original, dict) and "_meta" in original:
        metadata = original["_meta"]
        if not isinstance(metadata, dict):
            raise ValueError("invalid receiver response")
        uncertain = all(metadata.get(key) == value for key, value in UNCONFIRMED.items())

    admitted = DoorRequest(
        {"jsonrpc": "2.0", "method": "tools/call", "id": request_id},
        PROTOCOL_VERSION,
    )
    public = public_door_answer(admitted, BufferedDoorReply(200, answer))
    if public is None:
        raise ValueError("invalid receiver response")
    if isinstance(error := public.get("error"), dict):
        if error.get("code") not in REFUSED_BEFORE_RUNNING:
            return WriteResolution.LOST, None
        message = error.get("message")
        assert isinstance(message, str)
        return WriteResolution.REFUSED, ProofReceipt(text=message).text
    result = public.get("result")
    if not isinstance(result, dict):
        raise ValueError("invalid receiver response")
    if result.get("isError") is True:
        if uncertain:
            # The words say what is known; a stopped list says it item by item.
            return WriteResolution.LOST, _visible_content(result)
        return WriteResolution.REFUSED, _visible_content(result)
    return Success(_visible_content(result)), result


type WriteEffect = Literal["changed", "unchanged", "needs_input", "partial"]
_EFFECTS: tuple[WriteEffect, ...] = ("changed", "unchanged", "needs_input", "partial")


def write_effect(body: bytes, content_type: str) -> WriteEffect | None:
    """What a receiver says its tool did. None: it did not say, so nothing may be assumed."""
    try:
        answer = _answer_object(body, content_type)
    except ValueError:
        return None
    result = None if "error" in answer else answer.get("result")
    meta = result.get("_meta") if isinstance(result, dict) else None
    said = meta.get("daimon/effect") if isinstance(meta, dict) else None
    return next((effect for effect in _EFFECTS if effect == said), None)


def classify_write_response(
    *,
    request_id: int | str,
    status_code: int,
    content_type: str,
    mcp_session_id_present: bool,
    body: bytes,
) -> WriteAnswer:
    """Interpret one complete answer from the original authenticated exchange."""
    if (
        type(request_id) not in (int, str)
        or type(status_code) is not int
        or type(content_type) is not str
        or mcp_session_id_present is not False
        or type(body) is not bytes
        or len(body) > MAX_RESPONSE_BYTES
    ):
        return WriteResolution.LOST, None
    try:
        if isinstance(request_id, str):
            request_id.encode("utf-8")
        elif not -_INTEGER_LIMIT < request_id < _INTEGER_LIMIT:
            return WriteResolution.LOST, None
        if status_code == 403 and content_type == "application/json" and body == b"{}":
            return WriteResolution.REFUSED, None
        if status_code != 200:
            return WriteResolution.LOST, None
        return _classify(request_id, _answer_object(body, content_type))
    except ValueError:
        return WriteResolution.LOST, None
