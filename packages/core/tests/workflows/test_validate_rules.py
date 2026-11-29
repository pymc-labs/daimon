"""One table of the validator's static rules: each case changes one value in a clean spec and
names the problems it must raise, none when the change is fine."""

from __future__ import annotations

import copy
from typing import Any

import pytest
from daimon.core.workflows.validate import validate_document
from pydantic import JsonValue

BASE: dict[str, Any] = {
    "schema": "daimon.workflow/v1",
    "name": "T",
    "start": "a",
    "inputs": {
        "type": "object",
        "required": ["q"],
        "properties": {"q": {"type": "string"}, "opt": {"type": "string"}},
    },
    "nodes": {
        "a": {"kind": "transform", "set": {"x": "${{ inputs.q }}"}, "next": "done"},
        "done": {"kind": "finish"},
    },
}


def _with(changes: dict[str, JsonValue]) -> dict[str, Any]:
    """BASE with each dotted path set to its value; a `None` removes the key."""
    spec = copy.deepcopy(BASE)
    for path, value in changes.items():
        *parents, last = path.split(".")
        target = spec
        for key in parents:
            target = target[key]
        if value is None:
            target.pop(last, None)
        else:
            target[last] = value
    return spec


def _codes(spec: dict[str, Any]) -> set[str]:
    result = validate_document(spec, None)
    return {f"{p.severity}:{p.code}" for p in [*result.errors, *result.warnings]}


def _set(expression: str) -> dict[str, JsonValue]:
    return {"nodes.a.set.x": expression}


CASES: list[tuple[str, dict[str, JsonValue], set[str]]] = [
    ("a known input", _set("${{ inputs.q }}"), set()),
    ("M52 a misspelled root", _set("${{ inptus.q }}"), {"error:unknown_name"}),
    ("M52 a macro variable is fine", _set("${{ [1, 2].map(v, v + 1) }}"), set()),
    (
        "M53 a function that does not exist",
        _set("${{ split(inputs.q, ' ') }}"),
        {"error:unknown_function"},
    ),
    ("M53 the wrong number of values", _set("${{ last(inputs.q) }}"), {"error:unknown_function"}),
]


@pytest.mark.parametrize(("changes", "expected"), [c[1:] for c in CASES], ids=[c[0] for c in CASES])
def test_each_rule_raises_exactly_its_problems(
    changes: dict[str, JsonValue], expected: set[str]
) -> None:
    assert _codes(_with(changes)) == expected, "the problems a change raises"


def test_a_for_each_name_exists_only_inside_its_loop() -> None:
    each: dict[str, JsonValue] = {
        "kind": "for_each",
        "items": "${{ [1, 2] }}",
        "as": "row",
        "do": {"kind": "post", "to": "home", "message": "${{ row }}"},
        "next": "done",
    }
    inside = _with({"nodes.a": each, "home": {"channel": "1"}})
    outside = _with({"nodes.a": {**each, "items": "${{ row }}"}, "home": {"channel": "1"}})

    assert "error:unknown_name" not in _codes(inside), "the item's own name"
    assert "error:unknown_name" in _codes(outside), "the loop's name outside the loop"
