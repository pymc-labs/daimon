"""Spaces: who may use which of a workspace's things, and where.

A workspace names zero or more Spaces under `spaces:` in its access policy file. Each
Space lists who belongs to it and what it holds:

- `member_roles`: Discord roles whose holders belong to the Space. They may use it in a
  private place and in its rooms.
- `guest_roles`: more roles allowed to view the Space's rooms without closing them. A
  guest role alone never lets a person use the Space; a guest role that is another
  Space's member role lets its holder use this Space inside its own rooms.
- `rooms` (optional): Discord channels pinned to the Space. A Space without rooms holds
  every room that is pinned to no Space and whose viewers all hold its roles.
- what it holds: `meetings` (recorder collections), `drive` (`folders`, and
  `personal_access`: its members' files shared with them by name, in their private place,
  `Audience.personal_drive`), `integrations` (the builtin ones, by name), `mcp_servers`,
  `repos_read` and `repos_write` (GitHub repository ids, opened to rooms only) and
  `agent`.

`excluded_rooms` names rooms whose chat is never read. A workspace that names no Space has
one open Space, `WORKSPACE`, that holds its keys and repositories and attaches nothing else.

`decide` is the one rule. It takes a facts snapshot (below) and one `Call` and returns the
`Audience`: the place, the Spaces open there, the Discord rooms whose chat may be read, and
what the Spaces open. Four outcomes:

1. A private place (a Discord DM, the web app, a personal MCP connection, an owner-DM routine
   or watch): every Space whose member roles the person holds, without its repositories (a person's
   own GitHub access decides those), and the rooms outside pinned Spaces they read whole.
2. A pinned room whose viewers all hold that Space's roles, asked by someone who may use
   the Space: that Space alone, and chat from its rooms.
3. A room pinned to no Space whose viewers all hold the roles of exactly one Space without
   rooms, asked by one of its members: that Space alone, and chat from rooms outside pinned
   Spaces that every viewer reads whole.
4. Anything else: no Space, and only the room's own chat. Stale or missing facts, an
   unreadable policy, a room Daimon has no facts for, a viewer from outside, more than one
   matching Space, and a guest who asks all land here.

Chat follows Discord's own read rule. A room of a Space without rooms reads every room
outside pinned Spaces that the asker and all its viewers read whole, even a room with outside
viewers of its own. Pinned Spaces are fenced both ways: their rooms read only their own Space's
rooms, and no other room or Space reads them.

The facts snapshot is a JSON object, read in one database snapshot:

- `now`: ISO time; `state`: `{"complete": bool, "fresh_until": ISO time | null}`.
- `guild`: `{"id", "owner"}`; `roles`: role id -> permission bits.
- `rooms`: `[{"id", "type", "parent", "overwrites": [[type, id, allow, deny], ...]}]`.
- `members`: `[{"id", "roles", "bot", "timed_out_until"}]`.
- `copied_threads` (optional): thread id -> `[parent id, Discord channel type]`, for
  threads the history copy stored before the facts listed them.
- `asker` (optional): `{"account": id | null}`.
- `audience_hold`: the `audience_hold` feature's value; with `on`, `room_facts` (room id ->
  narrow) and `public_threads` (thread id -> parent id) carry the automatic room rule.
- `policy`: the stored access policy, `spaces` and `excluded_room_ids` included.

Pure: no I/O. Callers read the facts and pass them in.
"""

from __future__ import annotations

import hashlib
import json
from collections.abc import Collection, Iterable, Mapping
from dataclasses import dataclass, field, replace
from datetime import datetime
from typing import Any, Final, Literal, NamedTuple, Protocol, cast

from daimon.core import integration_registry
from daimon.core.access_policy import (
    TenantAccessPolicy,
    attach_automatic_rules,
    is_discord_snowflake,
    room_fact_rules,
    with_public_thread_room,
)
from daimon.core.audience_facts import PUBLIC_THREAD_TYPES
from daimon.core.authz import Action, OwnDmRead, Subject, authorize
from daimon.core.authz import Place as AuthzPlace
from daimon.core.channel_visibility import (
    DISCORD_ADMINISTRATOR,
    DISCORD_MANAGE_THREADS,
    DISCORD_READ_HISTORY,
    DISCORD_VIEW_CHANNEL,
    DiscordMember,
    DiscordOverwrite,
    discord_base_permissions,
    discord_channel_permissions,
)
from daimon.core.permissions import home_of, limited_ids, readable_from
from pydantic import ValidationError

#: The one open Space of a workspace that names none.
WORKSPACE: Final = "*"
#: The builtin integrations a Space may attach by name (`daimon.core.integration_registry`).
INTEGRATIONS: Final = frozenset(integration_registry.BY_KEY)

# Why a call got its answer; for operators and logs, never shown to a person as is.
UNREADABLE: Final = "the permissions could not be read, so nothing is open"
NO_PATH: Final = "an entry point with no row in PATHS"
NO_PERSON: Final = "a call for nobody: no verified person and no valid owner"
NO_DISCORD: Final = "a person with no linked account where the Space roles are kept"
STALE: Final = "the room facts are missing or past their freshness"
UNKNOWN_ROOM: Final = "a room Daimon holds no facts for"
HELD_ELSEWHERE: Final = "held to a room, but asked where people who cannot read that room see it"
OPEN_WORKSPACE: Final = "the team names no Space: its one Space is open"
MEMBER: Final = "the person holds member roles of these Spaces"
NOT_MEMBER: Final = "the person holds no member role of any Space"
IN_SPACE: Final = "every viewer holds this Space's roles"
KEPT_APART: Final = "a room kept apart for its own agents"
OUTSIDE: Final = "a viewer holds no Space's roles"
OUTSIDE_SPACE: Final = "a viewer is not allowed in this Space's rooms"
AMBIGUOUS: Final = "the viewers match more than one Space without pinned rooms"
GUEST_ONLY: Final = "the person asking is only a guest of this Space"
NO_FACTS: Final = "no room facts on this chat app: Daimon cannot learn who reads a channel here"

PlaceKind = Literal["private", "space", "outside", "unknown"]
_FACTS: Final = "facts"

PathKey = tuple[str, str | None, str | None]
"""(entry point, platform, place kind): `("turn", "discord", "channel")`."""


class PathRow(NamedTuple):
    evidence: str
    """What tells the entry point which place it is in."""
    kind: str
    """`private`, `outside` or `unknown`; `facts` reads the room's facts."""
    why: str


#: Every entry point Daimon answers on. A row says how the place is known; a path with no row
#: gets nothing.
PATHS: Final[Mapping[PathKey, PathRow]] = {
    ("turn", "discord", "dm"): PathRow("channel type", "private", "a DM with the person asking"),
    ("turn", "discord", "channel"): PathRow("room facts", _FACTS, "a channel or thread"),
    ("turn", "discord", "group"): PathRow(
        "none", "unknown", "a bot is never added to a group DM here"
    ),
    ("turn", "slack", "dm"): PathRow("channel id D...", "private", "a direct message"),
    ("turn", "slack", "channel"): PathRow("none", "outside", NO_FACTS),
    ("turn", "slack", "group"): PathRow("none", "outside", NO_FACTS),
    ("turn", "teams", "dm"): PathRow("conversation kind", "private", "a one-to-one chat"),
    ("turn", "teams", "channel"): PathRow("none", "outside", NO_FACTS),
    ("turn", "teams", "group"): PathRow("none", "outside", NO_FACTS),
    ("turn", "web", "web"): PathRow("one place per person", "private", "a web app chat"),
    ("routine", "discord", "dm"): PathRow("destination kind", "private", "the owner's DM"),
    ("routine", "discord", "channel"): PathRow("room facts", _FACTS, "the room it posts to"),
    ("routine", "discord", "thread"): PathRow("room facts", _FACTS, "the thread it posts to"),
    ("routine", "discord", None): PathRow("none", "unknown", "no destination recorded"),
    ("routine", "slack", "dm"): PathRow("destination kind", "private", "the owner's DM"),
    ("routine", "slack", "channel"): PathRow("none", "outside", NO_FACTS),
    ("routine", "slack", "thread"): PathRow("none", "outside", NO_FACTS),
    ("routine", "slack", None): PathRow("none", "unknown", "no destination recorded"),
    ("routine", "teams", "dm"): PathRow("destination kind", "private", "the owner's DM"),
    ("routine", "teams", "channel"): PathRow("none", "outside", NO_FACTS),
    ("routine", "teams", "thread"): PathRow("none", "outside", NO_FACTS),
    ("routine", "teams", None): PathRow("none", "unknown", "no destination recorded"),
    ("run", "discord", "dm"): PathRow("delivery", "private", "the DM of the person it runs as"),
    ("run", "discord", "channel"): PathRow("room facts", _FACTS, "the room it posts to"),
    ("run", "discord", "thread"): PathRow("room facts", _FACTS, "the thread it posts to"),
    ("run", "slack", "dm"): PathRow("delivery", "private", "the DM of the person it runs as"),
    ("run", "slack", "channel"): PathRow("none", "outside", NO_FACTS),
    ("run", "slack", "thread"): PathRow("none", "outside", NO_FACTS),
    ("run", "teams", "dm"): PathRow("delivery", "private", "the DM of the person it runs as"),
    ("run", "teams", "channel"): PathRow("none", "outside", NO_FACTS),
    ("run", "teams", "thread"): PathRow("none", "outside", NO_FACTS),
    ("handle", "mcp", "personal"): PathRow(
        "one person's credential", "private", "a personal connection from an AI app"
    ),
    ("handle", "discord", "bound"): PathRow("room facts", _FACTS, "a key bound to a room"),
    ("handle", "slack", "bound"): PathRow("none", "outside", NO_FACTS),
    ("handle", "teams", "bound"): PathRow("none", "outside", NO_FACTS),
    ("unknown", None, None): PathRow("none", "unknown", "a gone origin, a workflow, a key"),
}
#: A call held to a room is decided as from inside that room.
HELD_PATH: Final[PathKey] = ("turn", "discord", "channel")

_VIEW: Final = DISCORD_VIEW_CHANNEL
_READ: Final = DISCORD_VIEW_CHANNEL | DISCORD_READ_HISTORY
_THREADS: Final = frozenset({10, 11, 12})
_PRIVATE_THREAD: Final = 12


# ---- The policy file ----------------------------------------------------------------------


@dataclass(frozen=True)
class SpaceSpec:
    """One Space as the policy names it. Ids are strings; repositories are numeric GitHub
    repository ids once resolved."""

    name: str
    rooms: tuple[str, ...] = ()
    member_roles: tuple[str, ...] = ()
    guest_roles: tuple[str, ...] = ()
    meetings: tuple[str, ...] = ()
    folders: tuple[str, ...] = ()
    personal_access: bool = False
    integrations: tuple[str, ...] = ()
    mcp_servers: tuple[str, ...] = ()
    repos_read: tuple[str, ...] = ()
    repos_write: tuple[str, ...] = ()
    agent: str | None = None

    @property
    def pinned(self) -> bool:
        return bool(self.rooms)

    @property
    def members(self) -> frozenset[str]:
        return frozenset(self.member_roles)

    @property
    def viewers(self) -> frozenset[str]:
        """Roles whose holders may view the Space's rooms without closing them."""
        return frozenset((*self.member_roles, *self.guest_roles))

    def to_json(self) -> dict[str, Any]:
        """The stored form: the YAML's own keys, so reading it back is the same check."""
        return {
            "rooms": list(self.rooms),
            "member_roles": list(self.member_roles),
            "guest_roles": list(self.guest_roles),
            "meetings": list(self.meetings),
            "drive": {"folders": list(self.folders), "personal_access": self.personal_access},
            "integrations": list(self.integrations),
            "mcp_servers": list(self.mcp_servers),
            "repos_read": list(self.repos_read),
            "repos_write": list(self.repos_write),
            "agent": self.agent,
        }


_SPACE_KEYS: Final = frozenset(
    {
        "rooms",
        "member_roles",
        "guest_roles",
        "meetings",
        "drive",
        "integrations",
        "mcp_servers",
        "repos_read",
        "repos_write",
        "agent",
    }
)
_DRIVE_KEYS: Final = frozenset({"folders", "personal_access"})
_DOC_KEYS: Final = frozenset(
    {"why", "approved_by", "excluded_rooms", "spaces", "resolved_repo_ids"}
)


@dataclass(frozen=True)
class SpacesDocument:
    """A YAML Spaces file, checked: the policy part to store and the note for its revision."""

    policy: dict[str, Any]
    why: str | None = None
    approved_by: str | None = None


def _entries(value: object, *, where: str) -> list[object]:
    if value is None:
        return []
    if isinstance(value, list | tuple):
        return list(cast("list[object] | tuple[object, ...]", value))
    raise ValueError(f"{where} must be a list")


def _mapping(value: object, *, where: str) -> Mapping[str, object]:
    if value is None:
        return {}
    if isinstance(value, Mapping):
        return cast("Mapping[str, object]", value)
    raise ValueError(f"{where} must be a mapping")


def _json(value: object) -> Mapping[str, Any]:
    """A JSON object from the facts snapshot; a missing one reads as empty."""
    return cast("Mapping[str, Any]", value or {})


def _text(value: object, *, where: str) -> str:
    if isinstance(value, bool) or not isinstance(value, str | int):
        raise ValueError(f"{where} holds {value!r}, which is not an id or a name")
    text = str(value).strip()
    if not text:
        raise ValueError(f"{where} holds an empty entry")
    return text


def _discord_ids(value: object, *, where: str, strict: bool) -> tuple[str, ...]:
    ids: list[str] = []
    for entry in _entries(value, where=where):
        text = _text(entry, where=where)
        if strict and not is_discord_snowflake(text):
            raise ValueError(f"{where} holds {text!r}, which is not a numeric id")
        ids.append(text)
    return tuple(dict.fromkeys(ids))


def _names(value: object, *, where: str) -> tuple[str, ...]:
    return tuple(dict.fromkeys(_text(entry, where=where) for entry in _entries(value, where=where)))


def _repo_id_map(repo_ids: Mapping[str, object] | None) -> dict[str, str]:
    """`owner/name` (any case) -> numeric repository id."""
    out: dict[str, str] = {}
    for name, raw in (repo_ids or {}).items():
        text = _text(raw, where=f"resolved_repo_ids[{name!r}]")
        if not text.isdecimal() or int(text) <= 0:
            raise ValueError(f"resolved_repo_ids maps {name!r} to {text!r}, not a repository id")
        out[str(name).strip().casefold()] = str(int(text))
    return out


def _repos(
    value: object, *, where: str, repo_ids: Mapping[str, str], strict: bool
) -> tuple[str, ...]:
    out: list[str] = []
    for entry in _entries(value, where=where):
        text = _text(entry, where=where)
        if text.isdecimal():
            out.append(str(int(text)))
        elif text.casefold() in repo_ids:
            out.append(repo_ids[text.casefold()])
        elif strict:
            raise ValueError(f"{where} names {text!r}, which has no numeric GitHub repository id")
        else:
            out.append(text)
    return tuple(dict.fromkeys(out))


def _space(
    name: str,
    raw: Mapping[str, object],
    *,
    strict_ids: bool,
    repo_ids: Mapping[str, str],
    strict_repo_ids: bool,
) -> SpaceSpec:
    unknown = set(raw) - _SPACE_KEYS
    if unknown:
        raise ValueError(f"space {name!r} has unknown keys: {sorted(unknown)}")
    at = f"space {name!r}"
    members = _discord_ids(raw.get("member_roles"), where=f"{at} member_roles", strict=strict_ids)
    guests = tuple(
        role
        for role in _discord_ids(
            raw.get("guest_roles"), where=f"{at} guest_roles", strict=strict_ids
        )
        if role not in members
    )
    if not members and not guests:
        raise ValueError(f"{at} names no member_roles or guest_roles: nobody could use it")
    drive_map = _mapping(raw.get("drive"), where=f"{at} drive")
    unknown_drive = set(drive_map) - _DRIVE_KEYS
    if unknown_drive:
        raise ValueError(f"{at} drive has unknown keys: {sorted(unknown_drive)}")
    personal = drive_map.get("personal_access", False)
    if not isinstance(personal, bool):
        raise ValueError(f"{at} drive.personal_access must be true or false")
    integrations = _names(raw.get("integrations"), where=f"{at} integrations")
    unknown_integrations = [i for i in integrations if i not in INTEGRATIONS]
    if unknown_integrations:
        raise ValueError(f"{at} names unknown integrations: {unknown_integrations}")
    agent = raw.get("agent")
    return SpaceSpec(
        name=name,
        rooms=_discord_ids(raw.get("rooms"), where=f"{at} rooms", strict=strict_ids),
        member_roles=members,
        guest_roles=guests,
        meetings=_names(raw.get("meetings"), where=f"{at} meetings"),
        folders=_names(drive_map.get("folders"), where=f"{at} drive.folders"),
        personal_access=personal,
        integrations=integrations,
        mcp_servers=_names(raw.get("mcp_servers"), where=f"{at} mcp_servers"),
        repos_read=_repos(
            raw.get("repos_read"),
            where=f"{at} repos_read",
            repo_ids=repo_ids,
            strict=strict_repo_ids,
        ),
        repos_write=_repos(
            raw.get("repos_write"),
            where=f"{at} repos_write",
            repo_ids=repo_ids,
            strict=strict_repo_ids,
        ),
        agent=None if agent is None else _text(agent, where=f"{at} agent"),
    )


def _specs(
    yaml_spaces: object,
    *,
    excluded: Collection[str],
    strict_ids: bool,
    repo_ids: Mapping[str, str],
    strict_repo_ids: bool,
) -> dict[str, SpaceSpec]:
    out: dict[str, SpaceSpec] = {}
    pinned_by: dict[str, str] = {}
    for raw_name, raw in _mapping(yaml_spaces, where="spaces").items():
        name = _text(raw_name, where="a Space name")
        if name == WORKSPACE or any(c.isspace() for c in name):
            raise ValueError(f"{name!r} is not a usable Space name")
        if name in out:
            raise ValueError(f"space {name!r} is named twice")
        spec = _space(
            name,
            _mapping(raw, where=f"space {name!r}"),
            strict_ids=strict_ids,
            repo_ids=repo_ids,
            strict_repo_ids=strict_repo_ids,
        )
        for room in spec.rooms:
            if room in pinned_by:
                raise ValueError(
                    f"room {room!r} is pinned in both {pinned_by[room]!r} and {name!r}"
                )
            if room in excluded:
                raise ValueError(f"room {room!r} is pinned in {name!r} and also excluded")
            pinned_by[room] = name
        out[name] = spec
    return out


def from_yaml_spaces(
    yaml_spaces: Mapping[str, object] | None,
    *,
    excluded_rooms: Iterable[object] = (),
    strict_ids: bool = True,
    repo_ids: Mapping[str, object] | None = None,
    strict_repo_ids: bool = True,
) -> dict[str, Any]:
    """Check a `spaces:` mapping and compile it to the policy's stored form:
    `{"spaces": {name: ...}, "excluded_room_ids": [...]}`.

    Raises `ValueError` on an unknown key, an unknown integration, a room pinned twice or
    both pinned and excluded, a Space with no roles, a Discord id that is not numeric
    (`strict_ids`), and a repository name with no numeric id (`strict_repo_ids`).
    `repo_ids` maps `owner/name` to its numeric GitHub repository id."""
    excluded = _discord_ids(list(excluded_rooms), where="excluded_rooms", strict=strict_ids)
    specs = _specs(
        yaml_spaces,
        excluded=frozenset(excluded),
        strict_ids=strict_ids,
        repo_ids=_repo_id_map(repo_ids),
        strict_repo_ids=strict_repo_ids,
    )
    return {
        "spaces": {name: spec.to_json() for name, spec in specs.items()},
        "excluded_room_ids": list(excluded),
    }


def load_yaml_spaces_doc(
    doc: Mapping[str, object],
    *,
    repo_ids: Mapping[str, object] | None = None,
    strict_ids: bool = True,
    strict_repo_ids: bool = True,
) -> SpacesDocument:
    """Check a whole YAML Spaces file (`why`, `approved_by`, `excluded_rooms`, `spaces`,
    `resolved_repo_ids`). `repo_ids` adds to and overrides the file's `resolved_repo_ids`."""
    unknown = set(doc) - _DOC_KEYS
    if unknown:
        raise ValueError(f"the Spaces file has unknown top-level keys: {sorted(unknown)}")
    resolved = _mapping(doc.get("resolved_repo_ids"), where="resolved_repo_ids")
    policy = from_yaml_spaces(
        _mapping(doc.get("spaces"), where="spaces"),
        excluded_rooms=_entries(doc.get("excluded_rooms"), where="excluded_rooms"),
        strict_ids=strict_ids,
        repo_ids={**resolved, **(repo_ids or {})},
        strict_repo_ids=strict_repo_ids,
    )
    why, approved_by = doc.get("why"), doc.get("approved_by")
    return SpacesDocument(
        policy,
        None if why is None else _text(why, where="why"),
        None if approved_by is None else _text(approved_by, where="approved_by"),
    )


def canonical_policy_sha256(compiled_policy: Mapping[str, Any]) -> str:
    """SHA-256 hex digest of the compiled policy as canonical JSON (sorted keys, compact
    separators, UTF-8): what a dry run prints and an apply checks."""
    payload = json.dumps(compiled_policy, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


def _excluded(policy: Mapping[str, Any]) -> frozenset[str]:
    ids = policy.get("excluded_room_ids")
    return frozenset(_discord_ids(ids, where="excluded_room_ids", strict=True))


def spaces_of(policy: Mapping[str, Any]) -> dict[str, SpaceSpec]:
    """The Spaces a stored policy names, in file order. Raises `ValueError` when its
    `spaces` part does not pass the file's checks."""
    return _specs(
        policy.get("spaces"),
        excluded=_excluded(policy),
        strict_ids=True,
        repo_ids={},
        strict_repo_ids=False,
    )


# ---- The call and the answer ----------------------------------------------------------------


class ReadCheck(Protocol):
    """The entry point's own read context (`ChannelReadPolicy.allows`): whether it lets this
    call read a channel, or a thread under `parent_channel_id`."""

    def __call__(
        self,
        channel_id: str,
        parent_channel_id: str | None,
        *,
        caller_checked: bool,
        public_thread: bool,
    ) -> bool: ...


@dataclass(frozen=True)
class Call:
    path: PathKey
    asker_discord: str | None
    """The Discord id of the person the call is for: the verified asker, or a routine's owner."""
    channel: str | None = None
    """The Discord channel it speaks in, for rows that read room facts."""
    parent: str | None = None
    """What Daimon's turn record says of `channel` when it is a thread: its parent."""
    public_thread: bool = False
    """Whether Discord called that thread public; used when the facts lack it."""
    reads: ReadCheck | None = field(default=None, compare=False)
    held: str | None = None
    """The room the call is held to (a held credential's, or an agent kept to its own room)."""
    reach: bool = False
    """Whether the turn origin holds own-DM reach (`TurnOriginRow.own_dm_reach`)."""


class Share(NamedTuple):
    """One thing a Space opens here."""

    kind: Literal["meetings", "folder", "repository", "repository:write"]
    id: str
    space: str


@dataclass(frozen=True)
class Audience:
    place: PlaceKind
    spaces: tuple[str, ...]
    """The Spaces whose things may be used here, in policy order; `(WORKSPACE,)` in a
    workspace that names none. Empty is no Space."""
    chat_rooms: tuple[str, ...]
    """History keys (`discord:<guild>:<channel>`) of the rooms whose chat may show here."""
    readers: tuple[str, ...]
    """Who can view the room, by Discord id; empty outside a room."""
    reason: str
    shares: tuple[Share, ...] = ()
    closed_threads: tuple[str, ...] = ()
    """Threads (keys) under a room in `chat_rooms` that the room rule leaves out here."""
    open_threads: tuple[str, ...] | None = None
    """With the rule an allow-list: these threads, and no other, are read here."""
    personal_drive: bool = False
    """Drive files shared with the person by name, beyond the folders the Spaces open here,
    may show: only in their private place, as a member of a Space whose
    `drive.personal_access` is on. Never in a room."""

    @property
    def own(self) -> bool:
        """A person's own narrower things (a file or meeting shared with them) may show."""
        return self.place == "private"

    def shut(self, thread: str) -> bool:
        """Whether the room rule leaves this thread (a key) out here."""
        if self.open_threads is not None:
            return thread not in self.open_threads
        return thread in self.closed_threads

    def threads_arg(self) -> list[str]:
        """The thread rule as one list: the closed threads, or `*` and the threads let
        through when every other thread is closed."""
        if self.open_threads is None:
            return list(self.closed_threads)
        return ["*", *self.open_threads]


# ---- Discord's facts and its read rule ------------------------------------------------------

_Group = tuple[frozenset[str], bool, bool]


@dataclass
class _Facts:
    guild_id: str
    roles: dict[str, int]
    rooms: dict[str, tuple[DiscordOverwrite, ...]]
    meta: dict[str, tuple[int, str | None]]
    """channel -> (Discord channel type, parent)"""
    people: dict[str, DiscordMember]
    groups: dict[_Group, list[str]] = field(default_factory=dict[_Group, list[str]])
    named: dict[str, frozenset[str]] = field(default_factory=dict[str, frozenset[str]])
    _bits: dict[tuple[_Group, str], int] = field(default_factory=dict[tuple[_Group, str], int])
    _base: dict[_Group, int] = field(default_factory=dict[_Group, int])

    def __post_init__(self) -> None:
        for p in self.people.values():
            self.groups.setdefault(_key(p), []).append(p.user_id)
        self.named = {
            c: frozenset(o.id for o in ows if o.type == 1) for c, ows in self.rooms.items()
        }

    def bits(self, person: DiscordMember, channel: str) -> int:
        """View and read-history bits the person holds in the channel; people with the same
        roles share one answer unless an overwrite names them."""
        if person.user_id in self.named[channel]:
            return self._compute(person, channel)
        key = (_key(person), channel)
        found = self._bits.get(key)
        if found is None:
            found = self._bits[key] = self._compute(person, channel)
        return found

    def _compute(self, person: DiscordMember, channel: str) -> int:
        group = _key(person)
        base = self._base.get(group)
        if base is None:
            base = self._base[group] = discord_base_permissions(
                person, guild_id=self.guild_id, role_permissions=self.roles
            )
        held = discord_channel_permissions(
            person, guild_id=self.guild_id, base_permissions=base, overwrites=self.rooms[channel]
        )
        return _READ if held & DISCORD_ADMINISTRATOR else held & _READ

    def open(self, channel: str) -> bool:
        """Whether every member reads the channel whole."""
        if not self.people:
            return False
        named = self.named[channel]
        for members in self.groups.values():
            for uid in members:
                if uid not in named:
                    if self.bits(self.people[uid], channel) != _READ:
                        return False
                    break
        return all(self.bits(self.people[u], channel) == _READ for u in named if u in self.people)

    def viewers(self, channel: str) -> tuple[str, ...]:
        return tuple(sorted(u for u, p in self.people.items() if self.bits(p, channel) & _VIEW))

    def sees_private_threads(self, person: DiscordMember, channel: str) -> bool:
        """Whether the person views every private thread of `channel`'s room: Manage Threads
        there, or an administrator. Who was added to one private thread is not in the facts,
        so a thread's own members are not known from them."""
        base = discord_base_permissions(person, guild_id=self.guild_id, role_permissions=self.roles)
        held = discord_channel_permissions(
            person, guild_id=self.guild_id, base_permissions=base, overwrites=self.rooms[channel]
        )
        return bool(held & DISCORD_ADMINISTRATOR) or (
            bool(held & _VIEW) and bool(held & DISCORD_MANAGE_THREADS)
        )

    def here(self, channel: str) -> str:
        """The room a channel belongs to: a thread's parent, or the channel itself."""
        kind, parent = self.meta[channel]
        return (
            parent if kind in _THREADS and parent is not None and parent in self.rooms else channel
        )


def _key(p: DiscordMember) -> _Group:
    return (p.role_ids, p.is_owner, p.timed_out)


def _usable(facts: Mapping[str, Any]) -> bool:
    """The facts are complete and not past `fresh_until`."""
    state = _json(facts.get("state"))
    fresh_until = state.get("fresh_until")
    return (
        bool(state.get("complete"))
        and fresh_until is not None
        and datetime.fromisoformat(fresh_until) > datetime.fromisoformat(facts["now"])
    )


def _parse(facts: Mapping[str, Any]) -> _Facts | None:
    guild = facts.get("guild")
    if not guild:
        return None
    guild_id, owner = str(guild["id"]), guild.get("owner")
    now = datetime.fromisoformat(facts["now"])
    meta: dict[str, tuple[int, str | None]] = {}
    own: dict[str, tuple[DiscordOverwrite, ...]] = {}
    for room in facts["rooms"]:
        rid = str(room["id"])
        parent = room.get("parent")
        meta[rid] = (int(room["type"]), None if parent is None else str(parent))
        own[rid] = tuple(
            DiscordOverwrite(str(o[1]), int(o[0]), int(o[2]), int(o[3])) for o in room["overwrites"]
        )
    # A thread the history copy stored is known by the kind Discord gave it then; a row in
    # the facts wins.
    for thread, (parent, kind) in _json(facts.get("copied_threads")).items():
        meta.setdefault(thread, (int(kind), str(parent)))
    # A thread reads with its parent's overwrites. One whose parent the facts lack has no
    # readers Daimon can know, so it is left out: a call from it is unknown.
    rooms: dict[str, tuple[DiscordOverwrite, ...]] = {}
    for c, (kind, parent) in meta.items():
        source = parent if kind in _THREADS else c
        if source is not None and source in own:
            rooms[c] = own[source]
    people: dict[str, DiscordMember] = {}
    for m in facts["members"]:
        if m.get("bot"):
            continue
        uid = str(m["id"])
        until = m.get("timed_out_until")
        people[uid] = DiscordMember(
            uid,
            frozenset(str(r) for r in m["roles"]) - {guild_id},
            is_owner=uid == owner,
            timed_out=until is not None and datetime.fromisoformat(until) > now,
        )
    roles = {str(k): int(v) for k, v in facts["roles"].items()}
    return _Facts(guild_id, roles, rooms, meta, people)


def _fresh(facts: Mapping[str, Any]) -> _Facts | None:
    return _parse(facts) if _usable(facts) else None


def _all_read(f: _Facts, by_group: dict[_Group, list[str]], listed: frozenset[str], c: str) -> bool:
    named = f.named[c]
    for uids in by_group.values():
        rep = next((u for u in uids if u not in named), None)
        if rep is not None and f.bits(f.people[rep], c) != _READ:
            return False
    return all(f.bits(f.people[u], c) == _READ for u in named & listed)


def _chat_rooms(f: _Facts, asker: str | None, channel: str | None) -> tuple[str, ...]:
    """Discord's read rule. In a room: the rooms the asker reads whole that every viewer of
    the room reads whole. In a person's own place: the rooms the asker reads whole."""
    me = f.people.get(asker or "")
    if me is None:
        return ()
    prefix = f"discord:{f.guild_id}:"
    mine = [c for c in f.rooms if f.meta[c][0] not in _THREADS and f.bits(me, c) == _READ]
    if channel is None:
        return tuple(prefix + c for c in mine)
    here = f.here(channel)
    if f.open(here):
        return tuple(prefix + c for c in mine if c == here or f.open(c))
    listed = f.viewers(here)
    by_group: dict[_Group, list[str]] = {}
    for u in listed:
        by_group.setdefault(_key(f.people[u]), []).append(u)
    return tuple(prefix + c for c in mine if _all_read(f, by_group, frozenset(listed), c))


def _room_of(key: str) -> str:
    return key.rpartition(":")[2]


# ---- The room rule the policy adds ----------------------------------------------------------


@dataclass(frozen=True)
class _Policy:
    rules: TenantAccessPolicy
    """The stored policy with the automatic room rule attached when the hold is on."""
    spaces: dict[str, SpaceSpec]
    excluded: frozenset[str]

    @property
    def pinned_rooms(self) -> frozenset[str]:
        return frozenset(r for sp in self.spaces.values() for r in sp.rooms)

    def pinned_at(self, room: str) -> SpaceSpec | None:
        return next((sp for sp in self.spaces.values() if room in sp.rooms), None)

    @property
    def member_roles(self) -> frozenset[str]:
        return frozenset(r for sp in self.spaces.values() for r in sp.member_roles)


_SPACE_POLICY_KEYS: Final = ("spaces", "excluded_room_ids")


def _policy(facts: Mapping[str, Any]) -> _Policy | None:
    """The facts' policy, or None when any part of it cannot be read."""
    if not isinstance(facts.get("policy"), Mapping):
        return None
    raw = _json(facts.get("policy"))
    stored = {k: v for k, v in raw.items() if k not in _SPACE_POLICY_KEYS}
    mode = facts.get("audience_hold")
    if mode not in ("off", "shadow", "on"):
        return None
    try:
        rules = TenantAccessPolicy.model_validate(stored)
        spaces = spaces_of(raw)
        excluded = _excluded(raw)
    except (ValidationError, ValueError):
        return None
    if mode == "on" and facts.get("guild"):
        automatic, unknown_narrow, missing, public = room_fact_rules(
            dict(facts.get("room_facts") or {}),
            usable=_usable(facts),
            public_threads=dict(facts.get("public_threads") or {}),
        )
        rules = attach_automatic_rules(
            rules,
            automatic,
            unknown_narrow=unknown_narrow,
            facts_missing=missing,
            public_threads=public,
        )
    return _Policy(rules, spaces, excluded)


def _policy_reads(
    pol: TenantAccessPolicy,
    origin: set[str],
    c: str,
    p: str | None,
    *,
    public: bool,
    asker: str | None,
    reach: bool,
) -> bool:
    """The policy's room rule for one channel: `readable_from`, and where that refuses and
    the origin holds own-DM reach, `authorize(READ_CHANNEL)` with the evidence the Discord
    read tools build. A limit the room facts made is lifted for the person in their own DM;
    a limit set by hand is not."""
    if readable_from(pol, origin, c, p):
        return True
    if not reach or origin or asker is None:
        return False
    return bool(
        authorize(
            pol,
            subject=Subject(platform_user_id=asker, verified_membership=True),
            action=Action.READ_CHANNEL,
            place=AuthzPlace(channel_id=c, parent_channel_id=p, public_thread=public),
            origin_channel_ids=frozenset(),
            own_dm_read=OwnDmRead("discord", frozenset({c})),
        )
    )


def _ruled(
    pol: _Policy,
    f: _Facts,
    rooms: Iterable[str],
    origin: set[str],
    reads: ReadCheck | None,
    *,
    asker: str | None = None,
    reach: bool = False,
) -> tuple[tuple[str, ...], tuple[str, ...], tuple[str, ...]]:
    """The policy's room rule on top of Discord's: the rooms left, the threads under them
    left out here, and the only threads let through (the rule is always an allow-list).

    A room whose readers are limited is read only from inside it, and so are its threads; a
    thread whose own readers are limited is read only from inside that thread. A public
    thread is judged as its parent. `reads` is the entry point's own answer: a channel is
    read only where both allow it. Excluded rooms are never read."""
    prefix = f"discord:{f.guild_id}:"
    rooms = tuple(rooms)
    mine = {_room_of(r) for r in rooms}

    def ok(c: str, p: str | None) -> bool:
        public = p is not None and c in f.meta and f.meta[c][0] in PUBLIC_THREAD_TYPES
        judged = (
            with_public_thread_room(pol.rules, channel_id=p, thread_id=c)
            if public and p is not None
            else pol.rules
        )
        checked = c in mine if p is None else public and p in mine
        return _policy_reads(
            judged, origin, c, p, public=public, asker=asker, reach=reach and checked
        ) and (reads is None or reads(c, p, caller_checked=checked, public_thread=public))

    kept = tuple(r for r in rooms if _room_of(r) not in pol.excluded and ok(_room_of(r), None))
    known = {c for c, m in f.meta.items() if m[0] in _THREADS}
    judged = {
        t
        for t in set(limited_ids(pol.rules)) | known | origin
        if t not in f.meta or f.meta[t][0] in _THREADS
    }
    closed = tuple(
        sorted(prefix + t for t in judged if not ok(t, f.meta[t][1] if t in f.meta else None))
    )
    # A thread the facts lack is let through only where it is judged (the call's own thread):
    # its kind is unknown, so it is shut everywhere else until its row arrives.
    return kept, closed, tuple(sorted(prefix + t for t in judged if prefix + t not in closed))


# ---- The decision ---------------------------------------------------------------------------


def _shares(sp: SpaceSpec, *, repos: bool) -> tuple[Share, ...]:
    """What a Space opens. Repositories open in rooms only: in a private place a person's
    own GitHub access decides."""
    out = [
        *(Share("meetings", c, sp.name) for c in sp.meetings),
        *(Share("folder", d, sp.name) for d in sp.folders),
    ]
    if repos:
        out += [Share("repository", r, sp.name) for r in sp.repos_read]
        out += [Share("repository:write", r, sp.name) for r in sp.repos_write]
    return tuple(out)


def _holds(f: _Facts, person: str | None, roles: frozenset[str]) -> bool:
    me = f.people.get(person or "")
    return me is not None and bool(me.role_ids & roles)


def _all_viewers_in(f: _Facts, viewers: Iterable[str], roles: frozenset[str]) -> bool:
    return all(f.people[u].role_ids & roles for u in viewers)


def _may_use(pol: _Policy, f: _Facts, asker: str | None, sp: SpaceSpec) -> bool:
    """Whether the person asking may use the Space in its room: a member, or a guest whose
    guest role is some Space's member role."""
    allowed = sp.members | (sp.viewers & pol.member_roles) if sp.pinned else sp.members
    return _holds(f, asker, allowed)


def _matched_unpinned(pol: _Policy, f: _Facts, viewers: Iterable[str]) -> list[SpaceSpec]:
    viewers = tuple(viewers)
    return [
        sp
        for sp in pol.spaces.values()
        if not sp.pinned and _all_viewers_in(f, viewers, sp.viewers)
    ]


def _nothing(place: PlaceKind, reason: str) -> Audience:
    return Audience(place, (), (), (), reason)


def decide(facts: Mapping[str, Any], call: Call) -> Audience:
    """The one decision: what may be used and read for `call`. Fails closed."""
    pol = _policy(facts)
    if pol is None:
        return _nothing("unknown", UNREADABLE)
    found = _decide(facts, pol, call)
    if pol.spaces:
        return found
    return replace(found, spaces=(WORKSPACE,), shares=())


def _decide(
    facts: Mapping[str, Any], pol: _Policy, call: Call, *, asker_counts: bool = True
) -> Audience:
    """`decide` on a readable policy. With `asker_counts` False a room's Space is the room's
    whoever asks: the person's own roles do not take it away (`save_standing`)."""
    row = PATHS.get(call.path)
    if row is None:
        return _nothing("unknown", NO_PATH)
    if call.held is not None and call.held not in (call.channel, call.parent):
        # Held to a room: decided as from inside it, and shown only in the own place of a
        # person who can view that room.
        held = _decide(
            facts,
            pol,
            replace(
                call, path=HELD_PATH, channel=call.held, parent=None, public_thread=False, held=None
            ),
            asker_counts=asker_counts,
        )
        if row.kind != "private" or (call.asker_discord or "") not in held.readers:
            return _nothing("unknown", HELD_ELSEWHERE)
        return held
    if row.kind == "private":
        return _private(facts, pol, call)
    if row.kind != _FACTS:
        return _nothing("unknown" if row.kind == "unknown" else "outside", row.why)
    return _room(facts, pol, call, asker_counts=asker_counts)


def _private(facts: Mapping[str, Any], pol: _Policy, call: Call) -> Audience:
    account = _json(facts.get("asker")).get("account")
    if call.asker_discord is None:
        if account is None:
            return _nothing("unknown", NO_PERSON)
        return _nothing("private", NO_DISCORD)
    f = _fresh(facts)
    if f is None:
        return _nothing("private", STALE)
    reads_chat = call.path[1] in ("discord", "web", "mcp")
    pinned = pol.pinned_rooms
    rooms = (
        [r for r in _chat_rooms(f, call.asker_discord, None) if _room_of(r) not in pinned]
        if reads_chat
        else []
    )
    chat, closed, through = _ruled(
        pol, f, rooms, set(), call.reads, asker=call.asker_discord, reach=call.reach
    )
    mine = [sp for sp in pol.spaces.values() if _holds(f, call.asker_discord, sp.members)]
    return Audience(
        "private",
        tuple(sp.name for sp in mine),
        chat,
        (),
        MEMBER if mine else NOT_MEMBER,
        tuple(dict.fromkeys(s for sp in mine for s in _shares(sp, repos=False))),
        closed,
        through,
        personal_drive=any(sp.personal_access for sp in mine),
    )


def _room(
    facts: Mapping[str, Any], pol: _Policy, call: Call, *, asker_counts: bool = True
) -> Audience:
    f = _fresh(facts)
    if f is None:
        return _nothing("unknown", STALE)
    channel = call.channel
    if channel not in f.rooms and call.public_thread and call.parent in f.rooms:
        channel = call.parent  # a public thread the facts lack is read by whoever reads its parent
    if channel is None or channel not in f.rooms:
        return _nothing("unknown", UNKNOWN_ROOM)
    here = f.here(channel)
    readers = f.viewers(here)
    origin = {i for i in (call.channel, channel, here) if i}
    asker = call.asker_discord
    pinned = pol.pinned_rooms
    everyone_reads = [r for r in _chat_rooms(f, asker, channel) if _room_of(r) not in pinned]

    def no_space(reason: str) -> Audience:
        own = [r for r in _chat_rooms(f, asker, channel) if _room_of(r) == here]
        chat, closed, through = _ruled(pol, f, own, origin, call.reads)
        return Audience("outside", (), chat, readers, reason, (), closed, through)

    def in_space(sp: SpaceSpec | None, rooms: Iterable[str]) -> Audience:
        chat, closed, through = _ruled(pol, f, rooms, origin, call.reads)
        if sp is None:
            return Audience("space", (), chat, readers, OPEN_WORKSPACE, (), closed, through)
        return Audience(
            "space", (sp.name,), chat, readers, IN_SPACE, _shares(sp, repos=True), closed, through
        )

    sp = pol.pinned_at(here)
    if sp is not None:
        if not _all_viewers_in(f, readers, sp.viewers):
            return no_space(OUTSIDE_SPACE)
        if asker_counts and not _may_use(pol, f, asker, sp):
            return no_space(GUEST_ONLY)
        rooms = set(sp.rooms)
        return in_space(sp, [r for r in _chat_rooms(f, asker, channel) if _room_of(r) in rooms])
    if home_of(pol.rules, channel, here if here != channel else None) is not None:
        return no_space(KEPT_APART)
    if not pol.spaces:
        return in_space(None, everyone_reads)
    matched = _matched_unpinned(pol, f, readers)
    if not matched:
        return no_space(OUTSIDE)
    if len(matched) > 1:
        return no_space(AMBIGUOUS)
    if asker_counts and not _may_use(pol, f, asker, matched[0]):
        return no_space(GUEST_ONLY)
    return in_space(matched[0], everyone_reads)


def matched_spaces(facts: Mapping[str, Any], call: Call) -> tuple[str, ...]:
    """The Spaces open for `call`, by name: `decide`'s answer. Empty on any stale, unknown,
    outside, ambiguous or guest-only call; `(WORKSPACE,)` in a workspace that names no
    Space."""
    return decide(facts, call).spaces


SignedRoomClaim = Literal["dm", "team", "narrow", "contained"]


def signed_room_of(facts: Mapping[str, Any], call: Call) -> SignedRoomClaim:
    """The `room` claim of a signed MCP call, from the place `decide` judged it in: a held
    call's claim is its held room's.

    - `dm`: a private place where `decide` opened a Space.
    - `contained`: no Space is open here: a refused held call, stale or missing facts, a
      person the facts do not list, an unknown channel, a thread named under a parent the
      facts do not record, a room the person cannot view, a private thread the facts do not
      show the person in, an outside, ambiguous or guest-only room, or a private place with
      no Space.
    - `narrow`: a private thread of a person who manages its room's threads, or a room
      some of the Space's members cannot view while every viewer is a member.
    - `team`: any other room a Space is open in, a room with guests included.

    A remote server trusts the claim, so it asks more than `decide`: fresh facts that list
    the person, in a private place too (where `decide` keeps a workspace that names no
    Space open on stale facts), a thread under the parent they record, and a room the
    person still views. Viewing a private thread's parent is not viewing the thread, and the
    facts do not record who was added to one, so a private thread claims more than
    `contained` only for a person who views every thread there (`sees_private_threads`).
    These checks are here, not in `decide`, so no other reader of the decision changes.
    """
    found = decide(facts, call)
    if not found.spaces or found.place not in ("private", "space"):
        return "contained"
    f = _fresh(facts)
    asker = call.asker_discord
    if f is None or asker is None or asker not in f.people or not _parent_agrees(f, call):
        return "contained"
    if found.place == "private":
        return "dm"
    held = call.held is not None and call.held not in (call.channel, call.parent)
    channel = call.held if held else call.channel
    if channel is None or channel not in f.rooms or asker not in f.viewers(f.here(channel)):
        return "contained"
    if f.meta[channel][0] == _PRIVATE_THREAD:
        return "narrow" if f.sees_private_threads(f.people[asker], channel) else "contained"
    pol = _policy(facts)
    sp = None if pol is None else pol.spaces.get(found.spaces[0])
    if sp is None:
        return "team"
    viewers = set(f.viewers(f.here(channel)))
    if any(not (f.people[u].role_ids & sp.members) for u in viewers):
        return "team"
    holders = {u for u, p in f.people.items() if p.role_ids & sp.members}
    return "narrow" if holders and not holders <= viewers else "team"


def _parent_agrees(f: _Facts, call: Call) -> bool:
    """The call's thread sits under the parent the facts record, and a room is named with no
    parent. A channel the facts lack is left to the caller, which signs it `contained`."""
    if call.channel is None or call.channel not in f.meta:
        return True
    kind, recorded = f.meta[call.channel]
    return call.parent == recorded if kind in _THREADS else call.parent is None


@dataclass(frozen=True)
class AskerStanding:
    """Who a person is to the workspace's Spaces, with no room in view."""

    spaces: tuple[str, ...]
    """Spaces whose member roles they hold (`(WORKSPACE,)` where the workspace names none)."""
    pinned_rooms: frozenset[str]
    """Rooms of those Spaces' pinned rooms that they can view."""
    why: str


def asker_standing(facts: Mapping[str, Any], asker_discord: str | None) -> AskerStanding:
    """The person's standing, for a place with no room. A guest role never counts."""
    pol = _policy(facts)
    if pol is None:
        return AskerStanding((), frozenset(), UNREADABLE)
    if not pol.spaces:
        return AskerStanding((WORKSPACE,), frozenset(), OPEN_WORKSPACE)
    f = _fresh(facts)
    if f is None:
        return AskerStanding((), frozenset(), STALE)
    me = f.people.get(asker_discord or "")
    if me is None:
        return AskerStanding((), frozenset(), NOT_MEMBER)
    mine = [sp for sp in pol.spaces.values() if me.role_ids & sp.members]
    rooms = frozenset(r for sp in mine for r in sp.rooms if r in f.rooms and f.bits(me, r) & _VIEW)
    return AskerStanding(tuple(sp.name for sp in mine), rooms, MEMBER if mine else NOT_MEMBER)


@dataclass(frozen=True)
class SaveStanding:
    """Where a key saved at a place may go, and which of those Spaces the person is a member
    of: a room's one Space, whoever asks; in a private place, the Spaces the person holds
    member roles of. A guest role never makes a member (`daimon.core.key_saves`)."""

    spaces: tuple[str, ...]
    """By name, `(WORKSPACE,)` where the workspace names none; empty is nowhere."""
    member: tuple[str, ...]
    """Those of `spaces` whose member roles the person holds."""
    why: str


def save_standing(facts: Mapping[str, Any], call: Call) -> SaveStanding:
    """Where a key saved for `call` may go (`SaveStanding`). Fails closed as `decide` does,
    except that a room's Space stands for a person who is not its member: an admin may save
    there, and anyone else is told whose room it is."""
    pol = _policy(facts)
    if pol is None:
        return SaveStanding((), (), UNREADABLE)
    if not pol.spaces:
        return SaveStanding((WORKSPACE,), (WORKSPACE,), OPEN_WORKSPACE)
    found = _decide(facts, pol, call, asker_counts=False)
    mine = asker_standing(facts, call.asker_discord).spaces
    return SaveStanding(found.spaces, tuple(s for s in found.spaces if s in mine), found.reason)


# ---- What a Drive share opens ---------------------------------------------------------------

#: A Drive entry that opens a file to everyone in the Space that holds it.
EVERYONE: Final = "everyone"


def drive_share(p: Mapping[str, Any], *, group: str, domains: Collection[str]) -> str | None:
    """What one Drive permission entry opens beyond the people it names: `EVERYONE` for the
    workspace's all-members `group` in any role, the workspace's own domain with
    `allowFileDiscovery` true, and anyone with discovery on.

    None for a deleted or expiring entry, a link-only share, another domain and any other
    group. Never public: a file made public on the web by mistake must not reach an outside
    reader through Daimon. A person's own entry (`type: user`) is the caller's to match."""
    if p.get("deleted") or p.get("expirationTime"):
        return None
    kind = p.get("type")
    if kind == "group":
        email = str(p.get("emailAddress") or "").lower()
        return EVERYONE if group and email == group.lower() else None
    if kind == "domain":
        listed = str(p.get("domain") or "").lower() in {d.lower() for d in domains}
        return EVERYONE if listed and p.get("allowFileDiscovery") is True else None
    if kind == "anyone":
        return EVERYONE if p.get("allowFileDiscovery") is True else None
    return None
