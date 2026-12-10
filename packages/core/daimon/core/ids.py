"""Ids and keys: one type per id, the room keys, and core's request-id source.

Every id has its own type here, so a signature says which id it holds: `TenantId` (a
workspace), `AccountId`, `SourceId`, `AgentId` against `ProviderAgentId`, `SessionId`,
`RoomKey`, `ThreadKey`, `MessageKey`, `RecordId`, `ReceiptId`, `ChangeId`, `BotId`,
`HolderKey`, `IdentityRef` and `PlatformKey` (an install or a person by the platform's own
id). A raw `str`, `int` or `UUID` id exists only where input is parsed, and is wrapped there.
An existing id never changes; new code adds its own id to this file (`scripts/ratchet.py`
checks both, and reads each `NewType` here as the type of the parameter named after it:
`tenant_id: TenantId`).

`generate_request_id` is core's own correlation id for logs and Sentry: the scheduler binds
one per fire, and cannot import the Discord adapter's ULID-based generator (adapters are not
imported by core, and `python-ulid` is not a core dependency). The two are independent
opaque tokens, never parsed.
"""

from __future__ import annotations

import re
import uuid
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Literal, NewType

from daimon.core.errors import DaimonError

TenantId = NewType("TenantId", uuid.UUID)
"""A workspace: `tenants.id`, one chat install and the whole unit of separation."""
AccountId = NewType("AccountId", uuid.UUID)
"""`accounts.id`: one person in one workspace."""
SourceId = NewType("SourceId", uuid.UUID)
"""A configured source: one connection of one source kind in one workspace."""
AgentId = NewType("AgentId", uuid.UUID)
"""Daimon's own id for an agent (the `agent_id` UUID columns)."""
ProviderAgentId = NewType("ProviderAgentId", str)
"""The id the model provider gives an agent (`ma_agent_id`), never Daimon's `AgentId`."""
SessionId = NewType("SessionId", str)
"""A model session's id, as the provider gives it."""
RoomKey = NewType("RoomKey", str)
"""A room qualified by its platform and the platform's workspace (`discord_room`)."""
ThreadKey = NewType("ThreadKey", str)
"""A thread: its parent room's key and the thread's id."""
MessageKey = NewType("MessageKey", str)
"""A message: its room's key and the message's id, which is unique only inside the room."""
RecordId = NewType("RecordId", uuid.UUID)
"""A record in the data store (`data.records.id`): one item a source stored, such as a chat
room's messages for one day."""
ReceiptId = NewType("ReceiptId", uuid.UUID)
"""A read receipt in the data store (`data.read_receipts.id`): one call of a Server history tool."""
ChangeId = NewType("ChangeId", uuid.UUID)
"""A change in the change journal (`change_journal.id`): one change a tool made on a person's
behalf, or the undo of one."""
BotId = NewType("BotId", str)
"""A chat app bot's own user id (a Discord snowflake), which keys the bot's rate budget; never
its token."""
HolderKey = str
"""One holder in an access expression (`daimon.core.audience.access`): `public`, `g:<group>`,
`p:<identity key>`, `r:<room key>` or `in:<room key>`. A plain string, so stored rows and the
read rule share one form."""

Platform = Literal["discord", "cli", "slack", "teams", "web"]
"""Where a person reaches Daimon; the same values as `daimon.core.stores.domain.Platform`."""
ChatPlatform = Literal["discord", "slack", "teams"]
"""A chat app; the same values as `daimon.core.stores.domain.ChatPlatform`."""


class InvalidId(DaimonError, ValueError):
    """Parts that cannot make the id or key asked for; `code` names the rule they break."""

    def __init__(
        self,
        code: Literal[
            "empty_provider",
            "colon_in_provider",
            "empty_subject",
            "colon_in_namespace",
            "no_install",
            "not_an_identity_key",
            "not_a_room_key",
            "not_a_platform_key",
            "unknown_platform",
            "empty_external_id",
            "wrong_id_shape",
            "colon_in_workspace",
        ],
        detail: str,
    ) -> None:
        super().__init__(detail)
        self.code = code


@dataclass(frozen=True, slots=True)
class IdentityRef:
    """One account on a platform or a provider, by its key `<provider>:<namespace>:<subject>`.

    The provider list is open: any non-empty name without a ':'. The namespace comes from
    `namespace_for`: the install for `web` and `cli`, otherwise the platform's own workspace
    id where the provider scopes its ids by one, or empty; it holds no ':' either. The
    subject may hold ':', so a key splits on its first two.
    """

    provider: str
    namespace: str
    subject: str

    def __post_init__(self) -> None:
        _check_provider(self.provider)
        if not self.subject:
            raise InvalidId("empty_subject", f"a {self.provider} identity needs a subject")
        if ":" in self.namespace:
            raise InvalidId("colon_in_namespace", f"a namespace holds no ':': {self.namespace!r}")
        if self.provider in ("web", "cli") and not self.namespace:
            raise InvalidId("no_install", f"a {self.provider} identity names its install")

    def key(self) -> str:
        return f"{self.provider}:{self.namespace}:{self.subject}"

    @staticmethod
    def parse(key: str) -> IdentityRef:
        """The identity a `key()` names."""
        parts = key.split(":", 2)
        if len(parts) != 3:
            raise InvalidId("not_an_identity_key", f"not provider:namespace:subject: {key!r}")
        return IdentityRef(parts[0], parts[1], parts[2])


IdKind = Literal["workspace", "person"]
"""What a `PlatformKey` names: a chat install or a person there."""


@dataclass(frozen=True, slots=True)
class IdShape:
    """How a chat app writes one kind of its ids, and the words that describe it to a person."""

    pattern: re.Pattern[str]
    words: str


_DIGITS = IdShape(re.compile(r"[0-9]+"), "digits")
_UUID = IdShape(
    re.compile(r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}"),
    "a lowercase UUID",
)

#: The one place each chat app's id shapes are declared: what Daimon stores in
#: `tenants.external_id` (a workspace) and `platform_principals.external_id` (a person).
#: A Discord guild or user id is digits; a Slack team id starts T (E for an Enterprise Grid
#: organisation) and a user id U or W; a Teams organisation and a Teams person are the
#: lowercase UUIDs of their Entra tenant and Entra object. No workspace shape holds a ':'.
ID_SHAPES: Mapping[ChatPlatform, Mapping[IdKind, IdShape]] = {
    "discord": {"workspace": _DIGITS, "person": _DIGITS},
    "slack": {
        "workspace": IdShape(
            re.compile(r"[TE][A-Z0-9]+"), "T or E, then capital letters and digits"
        ),
        "person": IdShape(re.compile(r"[UW][A-Z0-9]+"), "U or W, then capital letters and digits"),
    },
    "teams": {"workspace": _UUID, "person": _UUID},
}


def _chat_app(written: str) -> ChatPlatform:
    """The chat app `written` names, where a key's text is parsed."""
    match written:
        case "discord" | "slack" | "teams":
            return written
        case _:
            raise InvalidId("unknown_platform", f"not a chat app Daimon knows: {written!r}")


@dataclass(frozen=True, slots=True)
class PlatformKey:
    """One thing a chat app names by its own id, written `<platform>:<external id>`: a chat
    install (`discord:100`, a workspace's `tenants` row) or a person there
    (`discord:1234567890`). The platform never holds a ':', so a key splits at its first one
    and the rest is the id, which must have one of its platform's shapes (`ID_SHAPES`)."""

    platform: ChatPlatform
    external_id: str

    def __post_init__(self) -> None:
        shapes = ID_SHAPES[_chat_app(self.platform)]
        if not self.external_id:
            raise InvalidId("empty_external_id", f"a {self.platform} key needs an id after ':'")
        if not any(shape.pattern.fullmatch(self.external_id) for shape in shapes.values()):
            raise InvalidId("wrong_id_shape", f"not a {self.platform} id: {self.external_id!r}")

    def key(self) -> str:
        return f"{self.platform}:{self.external_id}"

    @staticmethod
    def parse(text: str, *, kind: IdKind | None = None) -> PlatformKey:
        """The key `text` writes: `discord:100` is `("discord", "100")`. With `kind`, the id
        must have that kind's shape; a workspace's id never holds a ':'."""
        platform, colon, external_id = text.partition(":")
        if not colon:
            raise InvalidId("not_a_platform_key", f"not <platform>:<id>: {text!r}")
        app = _chat_app(platform)
        if kind == "workspace" and ":" in external_id:
            raise InvalidId("colon_in_workspace", f"a workspace id holds no ':': {text!r}")
        if kind is not None and not (shape := ID_SHAPES[app][kind]).pattern.fullmatch(external_id):
            raise InvalidId(
                "wrong_id_shape", f"a {app} {kind} id is {shape.words}: {external_id!r}"
            )
        return PlatformKey(app, external_id)


def namespace_for(
    provider: str, *, workspace: str | None = None, install: TenantId | None = None
) -> str:
    """The namespace of an identity from `provider`: its install for `web` and `cli`, empty
    for `discord` (a Discord user id names one person in every guild), otherwise the
    platform's workspace id given (a Slack team id), or empty."""
    _check_provider(provider)
    if provider in ("web", "cli"):
        if install is None:
            raise InvalidId("no_install", f"a {provider} identity is namespaced by its install")
        return str(install)
    if provider == "discord":
        return ""
    namespace = workspace or ""
    if ":" in namespace:
        raise InvalidId("colon_in_namespace", f"a namespace holds no ':': {namespace!r}")
    return namespace


def platform_of(raw: str | None) -> Platform | None:
    """`raw` as a platform; None for none or another value."""
    match raw:
        case "discord" | "cli" | "slack" | "teams" | "web" as platform:
            return platform
        case _:
            return None


def person_identity(platform: ChatPlatform, workspace: str, user: str) -> IdentityRef:
    """A person on a chat app, from the app's workspace id (a Discord guild, a Slack team)
    and their user id there. Every person's identity is made here, so one person has one key:
    the namespace is `namespace_for`'s, and a Discord person is `discord::<user id>` in every
    guild."""
    return IdentityRef(platform, namespace_for(platform, workspace=workspace), user)


def cli_identity(tenant_id: TenantId, os_user: str) -> IdentityRef:
    """A command-line principal: the operating-system user a workspace's `daimon` command
    runs as (`cli_principals`), namespaced by the install it belongs to."""
    return IdentityRef("cli", namespace_for("cli", install=tenant_id), os_user)


def _check_provider(provider: str) -> None:
    if not provider:
        raise InvalidId("empty_provider", "an identity needs a provider")
    if ":" in provider:
        raise InvalidId("colon_in_provider", f"a provider holds no ':': {provider!r}")


def discord_room(guild: str, channel: str, thread: str | None = None) -> RoomKey:
    """`discord:<guild>:<channel>`, or `discord:<guild>:<channel>/<thread>` for a thread.

    It joins the parts and checks nothing."""
    return RoomKey(f"discord:{guild}:{channel}" + (f"/{thread}" if thread else ""))


def slack_room(team: str, channel: str) -> RoomKey:
    """`slack:<team>:<channel>`. A Slack thread is not a room: the channel reads all of it.

    It joins the parts and checks nothing."""
    return RoomKey(f"slack:{team}:{channel}")


def room_platform(key: RoomKey) -> Platform:
    """The platform a room key names."""
    if (platform := platform_of(key.partition(":")[0])) is None:
        raise InvalidId("not_a_room_key", f"names no platform: {key!r}")
    return platform


def room_workspace(key: RoomKey) -> str:
    """The platform's own workspace id a room key names: a Discord guild id or a Slack team
    id, not a `TenantId`."""
    parts = key.split(":", 2)
    if len(parts) != 3:
        raise InvalidId("not_a_room_key", f"not platform:workspace:room: {key!r}")
    return parts[1]


_DISCORD_ROOM = re.compile(r"discord:\d+:\d+(/\d+)?")


def check_room(key: str) -> RoomKey:
    """The room key `key` is, as `discord_room` makes it from numeric ids: the only rooms a
    stored record names so far. Anything else is refused (`not_a_room_key`)."""
    if not _DISCORD_ROOM.fullmatch(key):
        raise InvalidId(
            "not_a_room_key",
            f"not a room key this check can read (numeric workspace, room and thread ids): {key!r}",
        )
    return RoomKey(key)


def generate_request_id() -> str:
    """Return a fresh opaque request id (hex of a random UUID4)."""
    return uuid.uuid4().hex
