"""The types the connection rules share."""

from __future__ import annotations

import uuid
from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Final, Literal
from urllib.parse import urlsplit

from anthropic import AsyncAnthropic
from cryptography.fernet import MultiFernet
from daimon.core.config import McpIdentitySettings
from daimon.core.connector_relay import Permission
from daimon.core.stores.connection_requests import ConnectionRequestRow
from daimon.core.stores.connections import (
    Audience,
    Changes,
    ConnectionRow,
    ShareRow,
    ShareState,
    SignIn,
    SkillsMode,
    SkillState,
    ToolKind,
    ToolState,
)
from pydantic import JsonValue
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

#: How long what could not go out yet (a card, an answer) waits before it is
#: tried again.
RETRY_AFTER: Final = timedelta(minutes=10)

#: What a refusal says to someone who may not change a connection they did not add.
NOT_YOURS: Final = (
    "Only the person who added this connection, or an admin, can do this. Ask an admin."
)
#: What a refusal says where only an admin may act.
ADMIN_ONLY: Final = "Only an admin can do this. Ask an admin."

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
class GivenTo:
    """An agent using a connection given to it, as itself: it has no account, so no person's
    sign-in or key can stand in for it."""

    tenant_id: uuid.UUID


@dataclass(frozen=True, slots=True)
class Actor:
    """Who changes a connection. `admin` is worked out fresh by the caller for this call
    only; the rules trust it for this call and keep nothing."""

    person: Person
    admin: bool


@dataclass(frozen=True, slots=True)
class Deps:
    """What the rules that change a connection use: the database, the model client that
    holds agents, the key that seals saved keys, the operator's servers and the clock."""

    sessions: async_sessionmaker[AsyncSession]
    client: AsyncAnthropic
    fernet: MultiFernet
    identity: McpIdentitySettings
    public_url: str | None
    clock: Callable[[], datetime]


@dataclass(frozen=True, slots=True)
class Done:
    """The change was made."""

    text: str = ""
    connection: ConnectionRow | None = None
    share: ShareRow | None = None


@dataclass(frozen=True, slots=True)
class Waiting:
    """An admin has to decide; `request` is theirs to find."""

    request: ConnectionRequestRow
    text: str = (
        "Waiting for an admin. An admin gets a private message to decide it, "
        "and you get one with the decision."
    )


@dataclass(frozen=True, slots=True)
class Refused:
    """Nothing changed. `text` is plain words and ends with a next step."""

    text: str


Outcome = Done | Waiting | Refused


@dataclass(frozen=True, slots=True)
class Decided:
    """An admin decided a request about `name`. `told` is what the requester is to be told."""

    request: ConnectionRequestRow
    name: str
    told: str


def manages(actor: Actor, conn: ConnectionRow) -> bool:
    """The person who added the connection, and admins, manage it."""
    return actor.admin or conn.added_by == actor.person.account_id


def may_resume(actor: Actor, conn: ConnectionRow, *, shared: bool) -> bool:
    """An admin turns a paused connection back on; so does the person who added it while
    nothing is shared. Resuming gives back the reach others had, so it counts as approving."""
    return actor.admin or (conn.added_by == actor.person.account_id and not shared)


def shown_host(conn: ConnectionRow) -> str:
    """Where a connection lives, as everyone who sees it reads it: the host of its address, or
    the name an operator gave their own server, whose address is the operator's to know."""
    return conn.signed_server or urlsplit(conn.url).hostname or conn.name


def shown_address(actor: Actor, conn: ConnectionRow) -> str | None:
    """The whole address, for whoever manages the connection. An address can carry a key, so
    everyone else reads `shown_host`; nobody reads the address of an operator's server."""
    return conn.url if conn.signed_server is None and manages(actor, conn) else None


@dataclass(frozen=True, slots=True)
class Reach:
    """A connection a person reaches. `tester` is the person who added it, before anyone
    it was shared with can use it: they try it out, and every tool is offered to them.
    `shares` are the approved shares that name the person. `given` marks one an agent holds."""

    connection: ConnectionRow
    tester: bool
    shares: tuple[ShareRow, ...] = ()
    given: bool = False

    @property
    def handle(self) -> str:
        """The key, which is only its own in a workspace."""
        return self.connection.key

    @property
    def names(self) -> tuple[str, ...]:
        """What people call it. A name can be another connection's too."""
        return (self.connection.name, self.connection.key)


@dataclass(frozen=True, slots=True)
class Offered:
    """A tool a person may be given: what the server lists, and whether it changes anything.
    `digest` names the wording it was offered as. `known` is False where `kind` is only a guess
    from the name: no admin reviewed the tool and its server does not mark it as a read, so it
    never counts as one."""

    name: str
    description: str
    schema: dict[str, JsonValue]
    kind: ToolKind
    digest: str = ""
    known: bool = True

    @property
    def reads(self) -> bool:
        """It is a read, by an admin's review or, for the tester, by the server's mark."""
        return self.known and self.kind == "read"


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
    "ADMIN_ONLY",
    "Actor",
    "Audience",
    "Changes",
    "Decided",
    "Deps",
    "Done",
    "GivenTo",
    "Held",
    "NOT_YOURS",
    "Offered",
    "Outcome",
    "RETRY_AFTER",
    "Person",
    "Reach",
    "Refused",
    "ShareState",
    "SignIn",
    "SkillState",
    "SkillsMode",
    "ToolKind",
    "ToolState",
    "Waiting",
    "manages",
    "may_resume",
    "shown_address",
    "shown_host",
    "tool_permission",
]
