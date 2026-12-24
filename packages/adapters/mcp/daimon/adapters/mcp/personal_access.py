"""Tool policy for a caller whose personal access has already been established."""

from __future__ import annotations

from typing import cast

from daimon.core.config import DoorSettings
from daimon.core.door_approval import Decision, decide
from daimon_door import JsonValue, ToolKind, is_write


def _declared_kind(door: DoorSettings, name: str) -> ToolKind | None:
    return next((kind for tool_name, kind in door.tools if tool_name == name), None)


def personal_tool_decision(
    door: DoorSettings,
    name: str,
    *,
    denied: frozenset[str],
    asks: frozenset[str],
    operator_writes: frozenset[str],
) -> Decision:
    return decide(
        reserved=True,
        verified=True,
        declared=_declared_kind(door, name),
        denied=name in denied,
        read_only=True,
        explicit_ask=name in asks,
        operator_write=name in operator_writes,
        attended_write=False,
        automatic=False,
    )


def personal_read_names(
    door: DoorSettings,
    *,
    denied: frozenset[str],
    asks: frozenset[str],
    operator_writes: frozenset[str],
) -> tuple[str, ...]:
    reads: list[str] = []
    for name, _ in door.tools:
        if name in door.from_apps:
            continue  # One file the person opened first, from a Daimon conversation.
        decision = personal_tool_decision(
            door, name, denied=denied, asks=asks, operator_writes=operator_writes
        )
        if decision is Decision.READ:
            reads.append(name)
    return tuple(reads)


def personal_tool_refusal(
    request_id: int | str,
    door: DoorSettings,
    name: str,
    *,
    denied: frozenset[str],
    asks: frozenset[str],
    operator_writes: frozenset[str],
) -> dict[str, JsonValue]:
    if not isinstance(cast(object, request_id), int | str) or isinstance(request_id, bool):
        raise ValueError("invalid request ID")

    decision = personal_tool_decision(
        door, name, denied=denied, asks=asks, operator_writes=operator_writes
    )
    if decision is Decision.READ:
        raise ValueError("cannot refuse an admitted read")

    error: dict[str, JsonValue]
    if decision is Decision.UNDECLARED:
        error = {
            "code": -32003,
            "message": "This is not set up yet. Nothing changed. An admin can fix it.",
            "data": {"changed": False, "code": "not_set_up", "reason": "tool_unclassified"},
        }
    elif name not in denied and is_write(_declared_kind(door, name)):
        error = {
            "code": -32003,
            "message": "Nothing changed. Ask in a Daimon chat so you can approve it.",
            "data": {"changed": False, "code": "change_needs_chat"},
        }
    else:
        message = "You can't use this tool here."
        if name not in denied and name in asks:
            message = "This tool needs approval. Ask in a Daimon chat."
        error = {"code": -32000, "message": message}

    return {"jsonrpc": "2.0", "id": request_id, "error": error}
