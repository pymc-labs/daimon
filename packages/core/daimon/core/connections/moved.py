"""What an agent's definition said of a server before the move, and what the connection makes
of it.

`said` reads the saved entry (`connection_moves.entry`) into one level for each tool. Whatever
else needs to know, reads it from there: how the agent may use the server (`terms`), and which
tools are off once the server lists them (`review`).
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
from typing import Any, Literal

from daimon.core.stores.connections import EVERY_TOOL, Changes

Level = Literal["off", "ask", "run"]
"""Turned off, always asks (`always_ask`), or runs as the other rules let it (`always_allow`)."""


@dataclass(frozen=True, slots=True)
class Said:
    """`tools` are those the definition named, `others` the rest. `trusted_hints`: the operator
    lets the server say for itself which tools only read."""

    tools: Mapping[str, Level]
    others: Level
    trusted_hints: bool = False

    def level(self, tool: str) -> Level:
        return self.tools.get(tool, self.others)


def _level(config: Mapping[str, Any]) -> Level:
    if config.get("enabled") is False:
        return "off"
    policy: Mapping[str, Any] = config.get("permission_policy") or {}
    return "run" if policy.get("type") == "always_allow" else "ask"


def said(entry: Mapping[str, Any]) -> Said:
    """Each tool's level. As the provider does: a server with no toolset, or two, has every tool
    off, and a tool named twice follows the default."""
    toolsets: Sequence[Mapping[str, Any]] = entry["toolsets"]
    trusted = entry.get("trusted_hints") is True
    if len(toolsets) != 1:
        return Said({}, "off", trusted)
    configs: Sequence[Mapping[str, Any]] = toolsets[0].get("configs") or ()
    names = [config["name"] for config in configs]
    return Said(
        {c["name"]: _level(c) for c in configs if names.count(c["name"]) == 1},
        _level(toolsets[0].get("default_config") or {}),
        trusted,
    )


def terms(what: Said, *, late: bool, asked: bool) -> tuple[Changes, tuple[str, ...]]:
    """The connection's `changes`, and what asks first for this agent
    (`ConnectionAgentRow.asks`). `late` is a server nobody reviewed, found after the workspace's
    first sweep. `asked` is whether `always_ask` asked a person until now: on the providers
    Daimon runs itself it did; on Claude Daimon's own rules answered it."""
    changes: Changes = "ask" if late else "allowed"
    if not asked:
        return changes, ()
    every = what.others == "ask"
    named = sorted(name for name, level in what.tools.items() if (level == "ask") is not every)
    return changes, ((EVERY_TOOL, *named) if every else tuple(named))


def same_tools(one: Said, other: Said) -> bool:
    """Whether both leave the same tools on, whichever the server lists."""
    return one.trusted_hints == other.trusted_hints and all(
        (one.level(tool) == "off") == (other.level(tool) == "off")
        for tool in ("", *one.tools, *other.tools)
    )


def switched_off(entries: Iterable[Mapping[str, Any]], tool: str) -> bool:
    """Whether any agent's definition had the tool off."""
    return any(said(entry).level(tool) == "off" for entry in entries)
