"""JSON with one meaning in every language: what the door reads from Daimon."""

from __future__ import annotations

import json
import math
from collections.abc import Mapping
from typing import NoReturn, cast

type JsonValue = None | bool | int | float | str | list[JsonValue] | dict[str, JsonValue]
"""A value as JSON gives it."""


def strict_json(text: str) -> JsonValue:
    """`text` as JSON with no repeated key, no NaN or Infinity, no number too large to be finite
    (`1e400`), and the rules of `json_value`. Raises `ValueError` otherwise, and for a nesting
    deeper than this machine's reader goes."""
    try:
        parsed: object = json.loads(
            text,
            object_pairs_hook=_no_repeats,
            parse_constant=_no_constant,
            parse_float=_finite,
        )
    except RecursionError:
        raise ValueError("nested too deep") from None
    return json_value(parsed)


def json_value(value: object) -> JsonValue:
    """`value`, a Python object a framework parsed, if it is JSON, as a copy of plain lists and
    dictionaries (any mapping is read as an object), every string and key with UTF-8 bytes;
    `ValueError` when it is not, or is nested deeper than Python's recursion limit lets it be
    walked."""
    try:
        return _walk(value)
    except RecursionError:
        raise ValueError("nested too deep") from None


def _walk(value: object) -> JsonValue:
    match value:
        case None | bool():
            return value
        case str():
            return _utf8(value)
        case int():
            str(value)  # `ValueError` past the digits Python reads and writes JSON integers with
            return value
        case float() if math.isfinite(value):
            return value
        case list():
            return [_walk(item) for item in cast("list[object]", value)]
        case Mapping():
            members = cast("Mapping[object, object]", value)
            if not all(isinstance(key, str) for key in members):
                raise ValueError("an object with a key that is not text")
            return {_utf8(cast("str", key)): _walk(item) for key, item in members.items()}
        case _:
            raise ValueError("not JSON")


def _utf8(text: str) -> str:
    """`text`, which has UTF-8 bytes: a string with an unpaired surrogate has none."""
    try:
        text.encode("utf-8")
    except UnicodeEncodeError:
        raise ValueError("a string without UTF-8 bytes") from None
    return text


def _no_repeats(pairs: list[tuple[str, JsonValue]]) -> dict[str, JsonValue]:
    found = dict(pairs)
    if len(found) != len(pairs):
        raise ValueError("a repeated key")
    return found


def _finite(text: str) -> float:
    value = float(text)
    if not math.isfinite(value):
        raise ValueError(f"{text} is too large to be a finite number")
    return value


def _no_constant(name: str) -> NoReturn:
    raise ValueError(f"{name} has no single meaning")
