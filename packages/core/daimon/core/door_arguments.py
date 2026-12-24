"""Prevent an approval from changing the values the public receiver interprets."""

from __future__ import annotations

import json
import re
from collections.abc import Iterator
from dataclasses import dataclass
from decimal import Decimal
from enum import Enum
from typing import Final, cast

import regex
from daimon.core.config import SignedServerName
from daimon.core.confirmation import is_control_or_format
from daimon.core.observability import is_approval_secret_name
from daimon.core.stores.agent_tool_rules import valid_tool_name
from daimon.core.tool_safety import WILDCARD_TOOL
from daimon_door import FILE_ID, digest, strict_json
from pydantic import TypeAdapter, ValidationError

_SERVER_NAME: TypeAdapter[str] = TypeAdapter(SignedServerName)
_MAX_VALUE_CHARS = 8_000
# Allow escaped Unicode in raw JSON, and bound the whole encoded tree separately.
_MAX_INPUT_BYTES = 128 * 1024
_MAX_RENDERED_CHARS = 6 * _MAX_VALUE_CHARS
#: One visible emoji. Only here may a person's text hold a hidden selector or joiner.
_PICTURE = r"\p{Extended_Pictographic}[\uFE0F\p{Emoji_Modifier}]?"
_EMOJI = regex.compile(rf"[0-9#*]\uFE0F\u20E3|{_PICTURE}(?:\u200D{_PICTURE})*")
_HIDDEN_UNICODE = regex.compile(r"[\p{Default_Ignorable_Code_Point}\p{Cs}]")


class Missing(Enum):
    ARGUMENTS = 0


@dataclass(frozen=True)
class ExactArguments:
    ordered: str
    comparison: bytes
    match_hash: str
    op: str

    def matches(self, other: ExactArguments) -> bool:
        return self.match_hash == other.match_hash and self.comparison == other.comparison


def _pairs(pairs: list[tuple[str, object]]) -> dict[str, object]:
    result = dict(pairs)
    if len(result) != len(pairs):
        raise ValueError("duplicate argument key")
    return result


def validate_argument_text(value: str, *, multiline: bool = False) -> None:
    """Refuse text that cannot safely appear in the exact values shown for approval."""
    rest = _EMOJI.sub("", value)
    if (
        len(value) > _MAX_VALUE_CHARS
        or _HIDDEN_UNICODE.search(rest)
        or any(
            (not multiline or char not in "\n\t") and is_control_or_format(char) for char in rest
        )
    ):
        raise ValueError("unsafe argument text")


def _quoted(value: str, *, key: bool = False) -> str:
    validate_argument_text(value, multiline=not key)
    if key and (is_approval_secret_name(value) or any(char in value for char in "[]")):
        raise ValueError("unsafe argument key")
    return (
        json.dumps(value, ensure_ascii=False)
        .replace("\u2028", "\\u2028")
        .replace("\u2029", "\\u2029")
    )


def _number(value: int | Decimal, *, compare: bool) -> str:
    if isinstance(value, int) and not compare:
        return str(value)
    decimal = Decimal(value)
    if not decimal.is_finite():
        raise ValueError("nonfinite argument")
    sign, digits, exponent = decimal.as_tuple()
    assert isinstance(exponent, int)
    if not compare:
        # Bound the fixed-point expansion before formatting an exponent.
        width = (
            max(1, len(digits) + exponent) + 1 + max(1, -exponent) + sign
            if exponent < 0
            else len(digits) + exponent + 2 + sign
        )
        if width > _MAX_VALUE_CHARS:
            raise ValueError("argument number expands beyond the display limit")
        fixed = format(decimal, "f")
        return fixed if "." in fixed else fixed + ".0"
    if not decimal:
        return "0"
    coefficient = "".join(map(str, digits))
    stripped = coefficient.rstrip("0")
    return f"{'-' if sign else ''}{stripped}e{exponent + len(coefficient) - len(stripped)}"


def _pieces(value: object, *, compare: bool, raw: bool, depth: int = 0) -> Iterator[str]:
    if depth > 8:
        raise ValueError("arguments nested too deeply")
    match value:
        case None | bool():
            yield json.dumps(value)
        case str():
            if len(value) > 2 * _MAX_VALUE_CHARS:
                raise ValueError("argument text exceeds the display limit")
            yield _quoted(value.replace("\r\n", "\n").replace("\r", "\n"))
        case Decimal() if raw:
            yield _number(value, compare=compare)
        case int():
            yield _number(value, compare=compare)
        case float():
            decimal = Decimal(repr(value))
            if value.is_integer() and decimal != int(value):
                raise ValueError("receiver would read a different integer")
            yield _number(decimal, compare=compare)
        case list():
            yield "["
            for index, item in enumerate(cast("list[object]", value)):
                if index:
                    yield ","
                yield from _pieces(item, compare=compare, raw=raw, depth=depth + 1)
            yield "]"
        case dict():
            members = cast("dict[object, object]", value)
            if len(members) > _MAX_RENDERED_CHARS // 5 or any(
                type(key) is not str for key in members
            ):
                raise ValueError("invalid argument members")
            obj = cast("dict[str, object]", members)
            yield "{"
            for index, key in enumerate(sorted(obj) if compare else obj):
                if index:
                    yield ","
                yield _quoted(key, key=True)
                yield ":"
                yield from _pieces(obj[key], compare=compare, raw=raw, depth=depth + 1)
            yield "}"
        case _:
            raise ValueError("not a JSON argument")


def _encode(value: object, *, compare: bool, raw: bool = False) -> str:
    parts: list[str] = []
    size = 0
    for part in _pieces(value, compare=compare, raw=raw):
        size += len(part)
        if size > _MAX_RENDERED_CHARS:
            raise ValueError("arguments exceed the display limit")
        parts.append(part)
    return "".join(parts)


def prepare_arguments(server: str, tool: str, value: object = Missing.ARGUMENTS) -> ExactArguments:
    try:
        _SERVER_NAME.validate_python(server, strict=True)
    except ValidationError:
        raise ValueError("unsafe server name") from None
    if tool == WILDCARD_TOOL or not valid_tool_name(tool):
        raise ValueError("unsafe tool name")
    raw = isinstance(value, bytes)
    if value is Missing.ARGUMENTS:
        value = {}
    elif isinstance(value, bytes):
        if len(value) > _MAX_INPUT_BYTES:
            raise ValueError("argument input is too large")
        try:
            value = json.loads(
                value.decode("utf-8"),
                parse_float=Decimal,
                object_pairs_hook=_pairs,
            )
        except (RecursionError, ArithmeticError):
            raise ValueError("invalid arguments") from None
    if type(value) is not dict:
        raise ValueError("arguments must be a JSON object")
    arguments = cast("dict[str, object]", value)
    ordered = _encode(arguments, compare=False, raw=raw)
    canonical = _encode(arguments, compare=True, raw=raw)
    if canonical != _encode(strict_json(ordered), compare=True):
        raise ValueError("receiver would read different arguments")
    comparison = f"[{_quoted(server)},{_quoted(tool)},{canonical}]"
    return ExactArguments(
        ordered, comparison.encode(), digest(comparison), digest(f"{server}\n{tool}\n{ordered}")
    )


@dataclass(frozen=True, slots=True)
class EditArguments:
    """The signed form of one edit's arguments, and the file it names."""

    ordered: str
    file: str
    op: str


MAX_EDIT_BYTES: Final = 131_072
_MAX_EDIT_DEPTH: Final = 32


def prepare_edit_arguments(server: str, tool: str, value: bytes) -> EditArguments:
    """An edit made under one permission for its file. No person reads it, so it may be longer
    and deeper than an approved change, but it carries no text that hides or reorders itself."""
    if len(value) > MAX_EDIT_BYTES:
        raise ValueError("this edit is too large")
    arguments = strict_json(value.decode("utf-8"))
    if not isinstance(arguments, dict):
        raise ValueError("arguments must be a JSON object")
    waiting: list[tuple[object, int]] = [(arguments, 0)]
    while waiting:
        item, depth = waiting.pop()
        if depth > _MAX_EDIT_DEPTH:
            raise ValueError("arguments nested too deeply")
        if isinstance(item, dict):
            members = cast("dict[str, object]", item)
            waiting += [(part, depth + 1) for pair in members.items() for part in pair]
        elif isinstance(item, list):
            waiting += [(part, depth + 1) for part in cast("list[object]", item)]
        elif isinstance(item, str) and _HIDDEN.search(item):
            raise ValueError("the text hides or reorders characters")
    file = arguments.get("file")
    if not isinstance(file, str) or FILE_ID.fullmatch(file) is None:
        raise ValueError("file must be a file id")
    ordered = json.dumps(arguments, ensure_ascii=False, separators=(",", ":"))
    if strict_json(ordered) != arguments:
        raise ValueError("receiver would read different arguments")
    return EditArguments(ordered, file, digest(f"{server}\n{tool}\n{ordered}"))


_HIDDEN: Final = re.compile("[\U000e0000-\U000e007f\u202a-\u202e\u2066-\u2069]")


def edit_words(wrong: Exception) -> str:
    """Say why an edit was refused before it was sent."""
    if "edit is too large" in str(wrong):
        return "This edit is too large. Split it into smaller edits."
    if "file id" in str(wrong):
        return "Use the file id that you read."
    return "Nothing changed. I can't send this edit exactly as written."
