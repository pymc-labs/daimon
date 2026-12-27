"""The types the connection rules share."""

from __future__ import annotations

import re
import uuid
from collections.abc import Callable, Collection, Iterable, Mapping
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from typing import Final, Literal
from urllib.parse import urlsplit

from anthropic import AsyncAnthropic
from cryptography.fernet import MultiFernet
from daimon.core.config import McpIdentitySettings
from daimon.core.stores.connections import (
    Audience,
    ConnectionRow,
    Level,
    ShareRow,
    SignIn,
    ToolKind,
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
#: What a refusal says of a connection that is not there, or not theirs to know of.
GONE: Final = "This connection is gone. Ask an admin."
#: What a refusal says where only an admin may act.
ADMIN_ONLY: Final = "Only an admin can do this. Ask an admin."
#: What a refusal says where this Daimon has no keys to seal a saved key or sign-in with.
KEYS_OFF: Final = "Keys are not set up. Ask whoever runs Daimon."


#: The private messages Daimon sends about connections and workflow publish requests (`messages`):
#: to the admins picked for the kind, and to whoever a task runs for.
AdminKind = Literal["ownerless", "publish"]
PersonalKind = Literal["routines"]
MessageKind = AdminKind | PersonalKind
MESSAGE_LABELS: Final[dict[MessageKind, str]] = {
    "ownerless": "Tasks with no owner",
    "publish": "Publish requests",
    "routines": "Your routines, watches and workflows",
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
class Actor:
    """Who changes a connection. `admin` is worked out fresh by the caller for this call
    only; the rules trust it for this call and keep nothing."""

    person: Person
    admin: bool


@dataclass(frozen=True, slots=True)
class Deps:
    """What the rules that change a connection use: the database, the model client that
    holds agents, the key that seals saved keys (None where none is set up: `keys_missing`), the
    operator's servers and the clock."""

    sessions: async_sessionmaker[AsyncSession]
    client: AsyncAnthropic
    fernet: MultiFernet | None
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
class Refused:
    """Nothing changed. `text` is plain words and ends with a next step. `again` says a later
    try may get past it, `sent` that a change went out and may have happened, `notice` that it is
    an answer to show only the presser, not a refusal."""

    text: str
    again: bool = field(default=False, compare=False)
    sent: bool = field(default=False, compare=False)
    notice: bool = field(default=False, compare=False)


Outcome = Done | Refused


def keys_missing(fernet: MultiFernet | None, sign_in: SignIn) -> str | None:
    """Why a connection with this sign-in cannot be used on a Daimon without encryption keys:
    a saved key or a person's sign-in is only ever kept sealed."""
    return KEYS_OFF if fernet is None and sign_in in ("key", "person") else None


def manages(actor: Actor, conn: ConnectionRow) -> bool:
    """The person who added the connection, and admins, manage it."""
    return actor.admin or conn.added_by == actor.person.account_id


def may_resume(actor: Actor, conn: ConnectionRow) -> bool:
    """An admin turns a paused connection back on; so does whoever paused it."""
    return actor.admin or conn.paused_by == actor.person.account_id


def needs_yes(conn: ConnectionRow, account_id: uuid.UUID, approved: Collection[uuid.UUID]) -> bool:
    """Whether the person is asked before anything uses the connection for them, whoever asks:
    somebody else added it, no admin lets it in for everyone, and it is none of the connections
    they `approved` (`connection_approvals.of_person`)."""
    return not (conn.preapproved or conn.added_by == account_id or conn.id in approved)


def own_account(conn: ConnectionRow) -> bool:
    """Whether a connection answers with what the person who asks may see: they sign in
    themselves, or the operator's server is told who asks and answers by it."""
    return conn.sign_in == "person" or conn.answers_per_person


def free_key(name: str, taken: Collection[str]) -> str:
    """The key for a connection called `name`, with a number where it is `taken`."""
    base = re.sub(r"[^a-z0-9]+", "-", name.lower()).strip("-")[:58].strip("-") or "connection"
    key, number = base, 2
    while key in taken:
        key, number = f"{base}-{number}", number + 1
    return key


def room_names(
    connections: Iterable[ConnectionRow], taken: Collection[str] = ()
) -> dict[uuid.UUID, str]:
    """Each connection by its name, numbered only among these and `taken`. Where people from
    outside read, a key like `crm-2` would tell of a `crm` that is hidden there."""
    used = set(taken)
    names: dict[uuid.UUID, str] = {}
    for conn in connections:
        names[conn.id] = free_key(conn.name, used)
        used.add(names[conn.id])
    return names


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
    """A connection a person reaches. `needs_yes`: they never said yes to it, so nothing uses it
    for them and an agent knows only its name; `shared_by` is then who added it, where that is
    known. `shares` are the shares that name the person. `called` is an agent's older name for it,
    where it had one. `shown` is its name in a room people from outside read, numbered only among
    what is there, so a key never tells of a connection that is hidden. `reads_only`: guests read
    the answer, so nothing is changed."""

    connection: ConnectionRow
    shares: tuple[ShareRow, ...] = ()
    needs_yes: bool = False
    shared_by: str = ""
    called: str | None = None
    shown: str | None = None
    reads_only: bool = False

    @property
    def own_account(self) -> bool:
        """Whether using it uses the person's own account on the server."""
        return own_account(self.connection)

    @property
    def handle(self) -> str:
        """The one name that is only its own for whoever reaches it, as a caller says it."""
        return self.shown or self.rule_name

    @property
    def rule_name(self) -> str:
        """The name tool rules go by: never the room's, which may be another connection's key."""
        return self.called or self.connection.key

    @property
    def names(self) -> tuple[str, ...]:
        """What people call it. A name can be another connection's too."""
        return (self.connection.name, self.connection.key)


@dataclass(frozen=True, slots=True)
class Offered:
    """A tool the server lists, as one person finds it: whether it changes anything, and its
    level for them. `hints` are what its server says of it, as sent."""

    name: str
    description: str
    schema: dict[str, JsonValue]
    kind: ToolKind
    level: Level
    hints: Mapping[str, JsonValue] = field(default_factory=dict[str, JsonValue])

    @property
    def reads(self) -> bool:
        return self.kind == "read"


__all__ = [
    "ADMIN_ONLY",
    "Actor",
    "AdminKind",
    "Audience",
    "Deps",
    "Done",
    "GONE",
    "KEYS_OFF",
    "Level",
    "MESSAGE_LABELS",
    "MessageKind",
    "NOT_YOURS",
    "Offered",
    "Outcome",
    "RETRY_AFTER",
    "Person",
    "PersonalKind",
    "Reach",
    "Refused",
    "SignIn",
    "ToolKind",
    "free_key",
    "keys_missing",
    "manages",
    "may_resume",
    "needs_yes",
    "own_account",
    "room_names",
    "shown_address",
    "shown_host",
]
