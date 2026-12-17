"""The types the connection rules share."""

from __future__ import annotations

import uuid
from dataclasses import dataclass
from typing import Final, Literal

from daimon.core.connector_relay import Permission
from daimon.core.stores.connections import (
    Audience,
    Changes,
    ConnectionRow,
    ShareState,
    SignIn,
    SkillsMode,
    SkillState,
    ToolKind,
    ToolState,
)
from pydantic import JsonValue

#: Sign-in kinds only an admin may add: they reach servers an operator named.
ADMIN_ONLY_SIGN_IN: Final[frozenset[SignIn]] = frozenset({"signed", "door"})

_CHANGE_PERMISSION: Final[dict[Changes, Permission]] = {
    "reads": "disabled",
    "ask": "ask",
    "allowed": "auto",
}


@dataclass(frozen=True, slots=True)
class Person:
    """One signed-in person in one workspace: who a connection rule is decided for."""

    tenant_id: uuid.UUID
    account_id: uuid.UUID
    platform: str
    platform_user_id: str
    workspace_id: str | None = None


@dataclass(frozen=True, slots=True)
class Reach:
    """A connection a person reaches. `tester` is the person who added it, before anyone
    it was shared with can use it: they try it out, and every tool is offered to them."""

    connection: ConnectionRow
    tester: bool


@dataclass(frozen=True, slots=True)
class Offered:
    """A tool a person may be given: what the server lists, and whether it changes anything."""

    name: str
    description: str
    schema: dict[str, JsonValue]
    kind: ToolKind


@dataclass(frozen=True, slots=True)
class Held:
    """A tool the server lists that an admin has not approved, or turned off."""

    name: str
    why: Literal["waiting", "off"]


def tool_permission(changes: Changes, kind: ToolKind) -> Permission:
    """What a connection's `changes` setting allows for a tool of this kind: a read runs;
    a change is refused under `reads`, needs the person's OK under `ask`, runs under
    `allowed`."""
    if kind == "read":
        return "auto"
    return _CHANGE_PERMISSION[changes]


__all__ = [
    "ADMIN_ONLY_SIGN_IN",
    "Audience",
    "Changes",
    "Held",
    "Offered",
    "Person",
    "Reach",
    "ShareState",
    "SignIn",
    "SkillState",
    "SkillsMode",
    "ToolKind",
    "ToolState",
    "tool_permission",
]
