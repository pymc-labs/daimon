"""The types the connection rules share."""

from __future__ import annotations

import re
import uuid
from collections.abc import Callable, Collection, Mapping
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from typing import Final, Literal
from urllib.parse import urlsplit

from anthropic import AsyncAnthropic
from cryptography.fernet import MultiFernet
from daimon.core.config import McpIdentitySettings
from daimon.core.stores.connection_requests import ConnectionRequestRow
from daimon.core.stores.connections import (
    Audience,
    ConnectionRow,
    Level,
    ShareRow,
    ShareState,
    SignIn,
    SkillsMode,
    SkillState,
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
#: to the admins picked for the kind, and to the person they are about.
AdminKind = Literal["share", "review", "ownerless", "publish"]
PersonalKind = Literal["answers", "routines"]
MessageKind = AdminKind | PersonalKind
MESSAGE_LABELS: Final[dict[MessageKind, str]] = {
    "share": "Share requests",
    "review": "New and changed tools",
    "ownerless": "Tasks with no owner",
    "publish": "Publish requests",
    "answers": "Answers to your requests",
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
class Waiting:
    """An admin has to decide; `request` is theirs to find."""

    request: ConnectionRequestRow
    text: str = "Waiting for an admin. An admin can approve it in the web app or by asking Daimon."


@dataclass(frozen=True, slots=True)
class Refused:
    """Nothing changed. `text` is plain words and ends with a next step. `again` says a later
    try may get past it, `sent` that a change went out and may have happened, `notice` that it is
    an answer to show only the presser, not a refusal."""

    text: str
    again: bool = field(default=False, compare=False)
    sent: bool = field(default=False, compare=False)
    notice: bool = field(default=False, compare=False)


Outcome = Done | Waiting | Refused


@dataclass(frozen=True, slots=True)
class Decided:
    """An admin decided a request about `name`. `told` is what the requester is to be told."""

    request: ConnectionRequestRow
    name: str
    told: str


def keys_missing(fernet: MultiFernet | None, sign_in: SignIn) -> str | None:
    """Why a connection with this sign-in cannot be used on a Daimon without encryption keys:
    a saved key or a person's sign-in is only ever kept sealed."""
    return KEYS_OFF if fernet is None and sign_in in ("key", "person") else None


def manages(actor: Actor, conn: ConnectionRow) -> bool:
    """The person who added the connection, and admins, manage it."""
    return actor.admin or conn.added_by == actor.person.account_id


def may_resume(actor: Actor, conn: ConnectionRow, *, shared: bool) -> bool:
    """An admin turns a paused connection back on; so does the person who added it while
    nothing is shared. Resuming gives back the reach others had, so it counts as approving."""
    return actor.admin or (conn.added_by == actor.person.account_id and not shared)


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
    """A connection a person reaches. `tester` is the person who added it, while nothing is
    shared and until an admin has reviewed its tools: they use the tools no admin has checked.
    `shares` are the approved shares that name the person. `called` is an agent's older name
    for it, where it had one. `reads_only`: guests read the answer, so nothing is changed."""

    connection: ConnectionRow
    tester: bool
    shares: tuple[ShareRow, ...] = ()
    called: str | None = None
    reads_only: bool = False

    @property
    def own_account(self) -> bool:
        """Whether using it uses the person's own account on the server."""
        return own_account(self.connection)

    @property
    def handle(self) -> str:
        """The one name that is only its own for whoever reaches it. Tool rules and call records
        go by it."""
        return self.called or self.connection.key

    @property
    def names(self) -> tuple[str, ...]:
        """What people call it. A name can be another connection's too."""
        return (self.connection.name, self.connection.key)


@dataclass(frozen=True, slots=True)
class Offered:
    """A tool the server lists, as one person finds it: whether it changes anything, and its
    level for them, None while it waits for an admin. `digest` names the wording it was offered
    as, `hints` are what its server says of it, as sent."""

    name: str
    description: str
    schema: dict[str, JsonValue]
    kind: ToolKind
    level: Level | None
    digest: str = ""
    hints: Mapping[str, JsonValue] = field(default_factory=dict[str, JsonValue])

    @property
    def reads(self) -> bool:
        return self.kind == "read"


__all__ = [
    "ADMIN_ONLY",
    "Actor",
    "AdminKind",
    "Audience",
    "Decided",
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
    "ShareState",
    "SignIn",
    "SkillState",
    "SkillsMode",
    "ToolKind",
    "Waiting",
    "free_key",
    "keys_missing",
    "manages",
    "may_resume",
    "own_account",
    "shown_address",
    "shown_host",
]
