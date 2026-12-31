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
- what it holds: `mcp_servers`, `repos_read` and `repos_write` (GitHub repository ids,
  opened to rooms only) and `agent`.
- `meetings`, `drive` and `integrations`, which a Space held in an earlier release: carried
  under their own names and written back as stored, opening nothing
  (`SpaceSpec.carried_settings`). A Spaces file may keep or remove one, never add or change
  one (`carried_added_or_changed`), so the earlier release still reads every stored policy.

`excluded_rooms` names rooms whose chat is never read. A workspace that names no Space has
one open Space, `WORKSPACE`, that holds its keys and repositories and attaches nothing else.

`decide` is the one rule. It takes a facts snapshot (below) and one `Call` and returns the
`Audience`: the place, the Spaces open there, the Discord rooms whose chat may be read, and
what the Spaces open. Four outcomes:

1. A private place (a Discord DM, the web app, a personal MCP connection, an owner-DM routine):
   every Space whose member roles the person holds, without its repositories (a person's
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
rooms, and no other room or Space reads them. A thread is read only as a public thread under a
room that is read; a private thread never is.

The facts snapshot is a JSON object, read in one database snapshot:

- `now`: ISO time; `state`: `{"complete": bool, "fresh_until": ISO time | null}`.
- `guild`: `{"id", "owner"}`; `roles`: role id -> permission bits.
- `rooms`: `[{"id", "type", "parent", "overwrites": [[type, id, allow, deny], ...]}]`.
- `members`: `[{"id", "roles", "bot", "timed_out_until"}]`.
- `asker` (optional): `{"account": id | null}`.
- `audience_hold`: the `audience_hold` feature's value; with `on`, `room_facts` (room id ->
  narrow) and `public_threads` (thread id -> parent id) carry the automatic room rule.
- `policy`: the stored access policy, `spaces` and `excluded_room_ids` included.

Pure: no I/O. Callers read the facts and pass them in.
"""

from __future__ import annotations

import hashlib
import json
from collections.abc import Callable, Collection, Iterable, Mapping
from dataclasses import dataclass, field, replace
from datetime import datetime
from functools import cached_property, partial
from typing import Any, Final, Literal, NamedTuple, Protocol, cast

from daimon.core.access_policy import (
    SPACE_POLICY_KEY,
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
    DISCORD_READ_HISTORY,
    DISCORD_VIEW_CHANNEL,
    DiscordMember,
    DiscordOverwrite,
    discord_base_permissions,
    discord_channel_permissions,
)
from daimon.core.permissions import home_of, limited_ids, readable_from
from daimon_door import JsonValue
from daimon_door._json import json_value
from pydantic import ValidationError

#: The one open Space of a workspace that names none.
WORKSPACE: Final = "*"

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
    ("run", "discord", "channel"): PathRow("room facts", _FACTS, "the room a step works in"),
    ("run", "discord", "thread"): PathRow("room facts", _FACTS, "the thread a step works in"),
    ("run", "discord", "dm"): PathRow("no place", "private", "a step that works nowhere"),
    ("handle", "mcp", "personal"): PathRow(
        "one person's credential", "private", "a personal connection from an AI app"
    ),
    ("handle", "discord", "bound"): PathRow("room facts", _FACTS, "a key bound to a room"),
    ("handle", "slack", "bound"): PathRow("none", "outside", NO_FACTS),
    ("handle", "teams", "bound"): PathRow("none", "outside", NO_FACTS),
    ("unknown", None, None): PathRow("none", "unknown", "a gone origin, a key"),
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
    mcp_servers: tuple[str, ...] = ()
    repos_read: tuple[str, ...] = ()
    repos_write: tuple[str, ...] = ()
    agent: str | None = None
    carried_settings: Mapping[str, object] = field(default_factory=dict[str, object], hash=False)
    """The `CARRIED_KEYS` the Space holds, as stored, empty or not: Daimon reads none of them
    and they open nothing. Kept so that saving the Spaces again writes them back unchanged."""
    server_settings: Mapping[str, Mapping[str, JsonValue]] = field(
        default_factory=dict[str, Mapping[str, JsonValue]],
        hash=False,
        repr=False,
    )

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
        blocks = {
            name: _server_block(
                self.server_settings.get(name, {}),
                where=f"space {self.name!r} mcp_servers[{name!r}]",
            )
            for name in self.mcp_servers
        }
        return {
            "rooms": list(self.rooms),
            "member_roles": list(self.member_roles),
            "guest_roles": list(self.guest_roles),
            "mcp_servers": blocks if any(blocks.values()) else list(self.mcp_servers),
            "repos_read": list(self.repos_read),
            "repos_write": list(self.repos_write),
            "agent": self.agent,
            **self.carried_settings,
        }


_SPACE_KEYS: Final = frozenset(
    {
        "rooms",
        "member_roles",
        "guest_roles",
        "mcp_servers",
        "repos_read",
        "repos_write",
        "agent",
    }
)
#: Keys a Space held in an earlier release, which Daimon carries and never reads.
CARRIED_KEYS: Final = ("meetings", "drive", "integrations")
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
    if isinstance(value, Mapping | list | tuple | set | frozenset):
        raise ValueError(f"{where} holds an entry that is not an id or a name")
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


def _server_block(raw: object, *, where: str) -> dict[str, JsonValue]:
    invalid = f"{where} must be a JSON object of finite values"
    try:
        block = json_value(raw)
    except ValueError:
        # The copier can hit the interpreter's integer limit before making a copy.
        block = None
    else:
        if not isinstance(block, dict):
            raise ValueError(invalid) from None
    if not isinstance(raw, Mapping):
        raise ValueError(invalid) from None

    pending: list[object] = [raw if block is None else block]
    seen: set[int] = set()
    while pending:
        item = pending.pop()
        if isinstance(item, Mapping | list):
            # The original input can contain cycles when the copier refused it.
            container = cast("Mapping[object, object] | list[object]", item)
            identity = id(container)
            if identity in seen:
                continue
            seen.add(identity)
            if isinstance(container, Mapping):
                pending.extend(container)
                pending.extend(container.values())
            else:
                pending.extend(container)
        elif isinstance(item, bool):
            continue
        elif isinstance(item, int):
            try:
                too_large = len(str(abs(item))) > 131072
            except ValueError:
                too_large = True
            if too_large:
                raise ValueError(f"{where} contains an integer too large to store") from None
        elif block is not None:
            if isinstance(item, float):
                raise ValueError(f"{where} must use integers for numbers") from None
            if isinstance(item, str) and "\x00" in item:
                raise ValueError(f"{where} must not contain U+0000") from None

    if block is None:
        raise ValueError(invalid) from None
    return block


def _server_settings(value: object, *, where: str) -> dict[str, dict[str, JsonValue]]:
    if value is None:
        return {}
    if isinstance(value, list | tuple):
        entries = _entries(cast("list[object] | tuple[object, ...]", value), where=where)
        names = dict.fromkeys(_text(entry, where=where) for entry in entries)
        return {name: {} for name in names}
    if not isinstance(value, Mapping):
        raise ValueError(f"{where} must be a list or a mapping")

    blocks: dict[str, dict[str, JsonValue]] = {}
    for key, raw_block in cast("Mapping[object, object]", value).items():
        if not isinstance(key, str):
            raise ValueError(f"{where} must use text server names")
        name = _text(key, where=where)
        if name in blocks:
            raise ValueError(f"{where} names {name!r} twice")
        blocks[name] = _server_block(raw_block, where=f"{where}[{name!r}]")
    return blocks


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


#: What the earlier release read for a `drive` entry it was not given.
_DRIVE_UNSET: Final[Mapping[str, object]] = {"folders": [], "personal_access": False}


def _same(a: object, b: object) -> bool:
    """Equal in type as well as value, all the way down (`true` is not `1`, `"1"` is not
    `1`); a mapping's key order does not count, a list's order does."""
    if type(a) is not type(b):
        return False
    if isinstance(a, dict):
        x, y = cast("dict[str, object]", a), cast("dict[str, object]", b)
        return x.keys() == y.keys() and all(_same(x[k], y[k]) for k in x)
    if isinstance(a, list):
        x, y = cast("list[object]", a), cast("list[object]", b)
        return len(x) == len(y) and all(map(_same, x, y))
    return a == b


def _as_read(key: str, value: object) -> object:
    """A carried setting as the earlier release read it: a `drive` without `folders` held
    none, and one without `personal_access` held false. Nothing else is filled in."""
    if key == "drive" and isinstance(value, dict):
        drive = cast("dict[str, object]", value)
        return drive | {k: unset for k, unset in _DRIVE_UNSET.items() if k not in drive}
    return value


def carried_added_or_changed(
    stored: Mapping[str, object], filed: Mapping[str, object]
) -> tuple[str, ...]:
    """The carried settings of a Space in a Spaces file (`filed`) that the stored Space of
    the same name (`stored`) does not hold. A file may keep or remove a carried setting,
    never add or change one: each was accepted by the release that stored it, which must
    still read the Spaces after a rollback."""
    return tuple(
        key
        for key, value in filed.items()
        if key not in stored or not _same(_as_read(key, value), _as_read(key, stored[key]))
    )


def with_stored_carried(
    filed: Mapping[str, SpaceSpec], stored: Mapping[str, SpaceSpec]
) -> dict[str, SpaceSpec]:
    """The Spaces of a file with each carried setting it keeps written as `stored` holds it,
    so what is saved is what the earlier release saved, whatever spelling the file used."""
    out: dict[str, SpaceSpec] = {}
    for name, sp in filed.items():
        held = stored.get(name)
        if held is None:
            out[name] = sp
            continue
        unkept = carried_added_or_changed(held.carried_settings, sp.carried_settings)
        kept = {
            key: value if key in unkept else held.carried_settings[key]
            for key, value in sp.carried_settings.items()
        }
        out[name] = replace(sp, carried_settings=kept)
    return out


def _space(
    name: str,
    raw: Mapping[str, object],
    *,
    strict_ids: bool,
    repo_ids: Mapping[str, str],
    strict_repo_ids: bool,
) -> SpaceSpec:
    unknown = set(raw) - _SPACE_KEYS - set(CARRIED_KEYS)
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
    agent = raw.get("agent")
    blocks = _server_settings(raw.get("mcp_servers"), where=f"{at} mcp_servers")
    return SpaceSpec(
        name=name,
        rooms=_discord_ids(raw.get("rooms"), where=f"{at} rooms", strict=strict_ids),
        member_roles=members,
        guest_roles=guests,
        mcp_servers=tuple(blocks),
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
        carried_settings={key: raw[key] for key in CARRIED_KEYS if key in raw},
        server_settings=blocks,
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

    Raises `ValueError` on an unknown key, a room pinned twice or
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
    whole: bool = False
    """Whether it may read all its person can (`authz.OwnDmRead.whole`): only then is a limit
    set by hand lifted and a pinned room read."""


class Share(NamedTuple):
    """One thing a Space opens here."""

    kind: Literal["repository", "repository:write"]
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
    """Threads (keys) the room rule judged and leaves out here."""
    open_threads: tuple[str, ...] = ()
    """The only threads (keys) read here: public threads under a room in `chat_rooms`."""
    narrow: bool = False
    """A room a Space is open in that is narrow: a private thread, or a room some of the
    Space's members cannot view while every viewer is a member. Judged on the room the call
    was placed in (`signed_room_of`)."""

    standing: Literal["member", "guest"] | None = field(default=None, compare=False)
    all_readers_internal: bool = field(default=False, compare=False)
    fits: bool = field(default=False, compare=False)
    """Without the stored room assignments, this is a preview of the proposed fit."""
    thread_confirmed: bool = field(default=False, compare=False)

    @property
    def own(self) -> bool:
        """A person's own narrower things (one shared with them) may show."""
        return self.place == "private"


# ---- Discord's facts and its read rule ------------------------------------------------------

_Group = tuple[frozenset[str], bool, bool]


@dataclass(frozen=True)
class _RoomReaders:
    viewers: tuple[str, ...]
    viewer_ids: frozenset[str]
    roles: frozenset[frozenset[str]]
    readers: frozenset[str]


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
    _bits: dict[tuple[_Group | str, str], int] = field(
        default_factory=dict[tuple[_Group | str, str], int]
    )
    _base: dict[_Group, int] = field(default_factory=dict[_Group, int])
    _room_readers: dict[str, _RoomReaders] = field(default_factory=dict[str, _RoomReaders])
    _readable_rooms: dict[str, tuple[str, ...]] = field(default_factory=dict[str, tuple[str, ...]])

    def __post_init__(self) -> None:
        for p in self.people.values():
            self.groups.setdefault(_key(p), []).append(p.user_id)
        self.named = {
            c: frozenset(o.id for o in ows if o.type == 1) for c, ows in self.rooms.items()
        }

    def bits(self, person: DiscordMember, channel: str) -> int:
        """View and read history. People with the same roles, ownership and timeout
        share one answer unless an overwrite names them."""
        group = _key(person)
        key = (person.user_id if person.user_id in self.named[channel] else group, channel)
        found = self._bits.get(key)
        if found is not None:
            return found
        base = self._base.get(group)
        if base is None:
            base = self._base[group] = discord_base_permissions(
                person, guild_id=self.guild_id, role_permissions=self.roles
            )
        held = discord_channel_permissions(
            person, guild_id=self.guild_id, base_permissions=base, overwrites=self.rooms[channel]
        )
        self._bits[key] = found = _READ if held & DISCORD_ADMINISTRATOR else held & _READ
        return found

    def audience(self, channel: str) -> _RoomReaders:
        found = self._room_readers.get(channel)
        if found is not None:
            return found

        viewers: set[str] = set()
        readers: set[str] = set()

        def add(members: Collection[str], bits: int) -> None:
            if bits & _VIEW:
                viewers.update(members)
            if bits == _READ:
                readers.update(members)

        named = self.named[channel]
        for group in self.groups.values():
            members = [u for u in group if u not in named] if named else group
            if members:
                add(members, self.bits(self.people[members[0]], channel))
        for u in named & self.people.keys():
            add((u,), self.bits(self.people[u], channel))
        found = self._room_readers[channel] = _RoomReaders(
            tuple(sorted(viewers)),
            frozenset(viewers),
            frozenset(self.people[u].role_ids for u in viewers),
            frozenset(readers),
        )
        return found

    def viewers(self, channel: str) -> tuple[str, ...]:
        return self.audience(channel).viewers

    def readable_rooms(self, person: DiscordMember) -> tuple[str, ...]:
        found = self._readable_rooms.get(person.user_id)
        if found is None:
            found = self._readable_rooms[person.user_id] = tuple(
                c
                for c in self.rooms
                if self.meta[c][0] not in _THREADS and self.bits(person, c) == _READ
            )
        return found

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


def _chat_rooms(f: _Facts, asker: str | None, channel: str | None) -> tuple[str, ...]:
    """Discord's read rule. In a room: the rooms the asker reads whole that every viewer of
    the room reads whole. In a person's own place: the rooms the asker reads whole."""
    me = f.people.get(asker or "")
    if me is None:
        return ()
    prefix = f"discord:{f.guild_id}:"
    mine = f.readable_rooms(me)
    if channel is None:
        return tuple(prefix + c for c in mine)
    viewers = f.audience(f.here(channel)).viewer_ids
    return tuple(prefix + c for c in mine if viewers <= f.audience(c).readers)


def _room_of(key: str) -> str:
    return key.rpartition(":")[2]


# ---- The room rule the policy adds ----------------------------------------------------------


@dataclass(frozen=True)
class _Policy:
    rules: TenantAccessPolicy
    """The stored policy with the automatic room rule attached when the hold is on."""
    spaces: dict[str, SpaceSpec]
    excluded: frozenset[str]
    _thread_rules: dict[tuple[str, str], TenantAccessPolicy] = field(
        default_factory=dict[tuple[str, str], TenantAccessPolicy], compare=False, repr=False
    )

    def rules_at(self, channel: str, parent: str | None) -> TenantAccessPolicy:
        if parent is None:
            return self.rules
        key = (channel, parent)
        found = self._thread_rules.get(key)
        if found is None:
            found = self._thread_rules[key] = with_public_thread_room(
                self.rules, channel_id=parent, thread_id=channel
            )
        return found

    @cached_property
    def pinned_rooms(self) -> frozenset[str]:
        return frozenset(r for sp in self.spaces.values() for r in sp.rooms)

    def pinned_at(self, room: str) -> SpaceSpec | None:
        return next((sp for sp in self.spaces.values() if room in sp.rooms), None)

    @cached_property
    def member_roles(self) -> frozenset[str]:
        return frozenset(r for sp in self.spaces.values() for r in sp.member_roles)


_SPACE_POLICY_KEYS: Final = (SPACE_POLICY_KEY, "excluded_room_ids")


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
    whole: bool,
) -> bool:
    """The policy's room rule for one channel: `readable_from`, and where that refuses and
    the origin holds own-DM reach, `authorize(READ_CHANNEL)` with the evidence the Discord
    read tools build. A limit is lifted for the person in their own DM; a job's lift is only
    for a limit the room facts made."""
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
            own_dm_read=OwnDmRead("discord", frozenset({c}), whole),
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
    whole: bool = False,
) -> tuple[tuple[str, ...], tuple[str, ...], tuple[str, ...]]:
    """The policy's room rule on top of Discord's: the rooms left, the threads left out
    here, and the only threads let through (the rule is always an allow-list).

    A room whose readers are limited is read only from inside it, and so are its threads; a
    thread whose own readers are limited is read only from inside that thread. `reads` is
    the entry point's own answer: a channel is read only where both allow it. Excluded rooms
    and threads are never read.

    A thread is let through only as a public thread whose parent the facts record and is a
    room left here, judged as that parent. The facts cannot show who reads a private thread
    (they give it its parent's permissions, leave bots out and do not record who was added),
    so a private thread stays shut everywhere, a person's own place included, and so does a
    thread whose kind or parent the facts lack."""
    prefix = f"discord:{f.guild_id}:"

    def ok(c: str, p: str | None) -> bool:
        """A room (`p` None), or a public thread under the room `p` that is read here."""
        judged = pol.rules_at(c, p)
        public = p is not None
        return _policy_reads(
            judged, origin, c, p, public=public, asker=asker, reach=reach, whole=whole
        ) and (reads is None or reads(c, p, caller_checked=True, public_thread=public))

    kept = tuple(r for r in rooms if _room_of(r) not in pol.excluded and ok(_room_of(r), None))
    left = {_room_of(r) for r in kept}

    def opens(t: str) -> bool:
        kind, parent = f.meta.get(t, (None, None))
        return (
            kind in PUBLIC_THREAD_TYPES
            and parent in left
            and t not in pol.excluded
            and ok(t, parent)
        )

    judged = {
        t
        for t in set(limited_ids(pol.rules)) | set(f.meta) | origin
        if t not in f.meta or f.meta[t][0] in _THREADS
    }
    through = {t for t in judged if opens(t)}
    return (
        kept,
        tuple(sorted(prefix + t for t in judged - through)),
        tuple(sorted(prefix + t for t in through)),
    )


# ---- The decision ---------------------------------------------------------------------------


def _shares(sp: SpaceSpec) -> tuple[Share, ...]:
    """What a Space opens in its room: its repositories. It opens nothing in a private
    place, where a person's own GitHub access decides."""
    return (
        *(Share("repository", r, sp.name) for r in sp.repos_read),
        *(Share("repository:write", r, sp.name) for r in sp.repos_write),
    )


def _holds(f: _Facts, person: str | None, roles: frozenset[str]) -> bool:
    me = f.people.get(person or "")
    return me is not None and bool(me.role_ids & roles)


def _all_viewers_in(viewer_roles: Iterable[frozenset[str]], roles: frozenset[str]) -> bool:
    return all(held & roles for held in viewer_roles)


def space_fits(
    sp: SpaceSpec,
    room: str,
    viewer_roles: Collection[frozenset[str]],
    internal_roles: frozenset[str],
    pinned_rooms: Collection[str],
    *,
    stored_named_pins: Mapping[str, str] | None = None,
) -> bool:
    """Whether a named Space can serve this room's viewers. Previews use the proposed pins."""
    if not viewer_roles:
        return False
    if sp.pinned:
        return (
            room in sp.rooms
            and (stored_named_pins is None or stored_named_pins.get(room) == sp.name)
            and all(roles & sp.viewers for roles in viewer_roles)
        )
    return (
        room not in pinned_rooms
        and (stored_named_pins is None or room not in stored_named_pins)
        and all(roles & sp.members and roles & internal_roles for roles in viewer_roles)
    )


def room_space_name(
    facts: Mapping[str, Any],
    call: Call,
    *,
    stored_named_pins: Mapping[str, str] | None = None,
) -> str | None:
    """The room's named Space, independent of the person who asked.

    None means the room facts or policy are not usable yet. An empty name means the
    known room fits no single named Space.
    """
    pol = _policy(facts)
    f = SpacesSnapshot(facts).parsed
    if pol is None or f is None:
        return None
    channel = call.channel
    if channel not in f.rooms and call.public_thread and call.parent in f.rooms:
        channel = call.parent
    if channel is None or channel not in f.rooms:
        return None
    here = f.here(channel)
    viewer_roles = f.audience(here).roles
    internal_roles = frozenset(pol.rules.internal_role_ids)
    pinned = pol.pinned_rooms
    sp = pol.pinned_at(here)
    if sp is not None:
        return (
            sp.name
            if space_fits(
                sp,
                here,
                viewer_roles,
                internal_roles,
                pinned,
                stored_named_pins=stored_named_pins,
            )
            else ""
        )
    if home_of(pol.rules, channel, here if here != channel else None) is not None:
        return ""
    matched = _matched_unpinned(pol, viewer_roles)
    if len(matched) != 1:  # as `decide`: a second Space whose guests fit is ambiguous too
        return ""
    fits = space_fits(
        matched[0],
        here,
        viewer_roles,
        internal_roles,
        pinned,
        stored_named_pins=stored_named_pins,
    )
    return matched[0].name if fits else ""


def _may_use(pol: _Policy, f: _Facts, asker: str | None, sp: SpaceSpec) -> bool:
    """Whether the person asking may use the Space in its room: a member, or a guest whose
    guest role is some Space's member role."""
    allowed = sp.members | (sp.viewers & pol.member_roles) if sp.pinned else sp.members
    return _holds(f, asker, allowed)


def _matched_unpinned(pol: _Policy, viewer_roles: Collection[frozenset[str]]) -> list[SpaceSpec]:
    return [
        sp
        for sp in pol.spaces.values()
        if not sp.pinned and _all_viewers_in(viewer_roles, sp.viewers)
    ]


def _nothing(place: PlaceKind, reason: str) -> Audience:
    return Audience(place, (), (), (), reason)


class SpacesSnapshot:
    """One snapshot of server facts. Policy previews share its Discord permission answers.

    Omit the per-caller `asker` entry when sharing the snapshot across people.
    """

    def __init__(self, facts: Mapping[str, Any]) -> None:
        self._raw = facts

    @cached_property
    def parsed(self) -> _Facts | None:
        return _fresh(self._raw)

    @cached_property
    def account(self) -> object:
        return _json(self._raw.get("asker")).get("account")

    def with_policy(self, policy: Mapping[str, Any]) -> Callable[[Call], Audience]:
        """Prepare one policy for repeated decisions against these same facts."""
        pol = _policy({**self._raw, "policy": policy})
        return partial(_answer, self, pol)


def _answer(
    snapshot: SpacesSnapshot,
    pol: _Policy | None,
    call: Call,
    *,
    stored_named_pins: Mapping[str, str] | None = None,
) -> Audience:
    if pol is None:
        return _nothing("unknown", UNREADABLE)
    found = _decide(snapshot, pol, call, stored_named_pins)
    if not pol.spaces:
        found = replace(found, spaces=(WORKSPACE,), shares=())
    return found


def decide(facts: Mapping[str, Any], call: Call) -> Audience:
    """The one decision: what may be used and read for `call`. Fails closed."""
    return decide_with_rules(facts, call)[0]


def decide_with_rules(
    facts: Mapping[str, Any],
    call: Call,
    *,
    stored_named_pins: Mapping[str, str] | None = None,
) -> tuple[Audience, TenantAccessPolicy | None]:
    pol = _policy(facts)
    found = _answer(SpacesSnapshot(facts), pol, call, stored_named_pins=stored_named_pins)
    return found, pol.rules if pol is not None else None


def _decide(
    facts: SpacesSnapshot, pol: _Policy, call: Call, stored_named_pins: Mapping[str, str] | None
) -> Audience:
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
            stored_named_pins,
        )
        if row.kind != "private":
            return _nothing("unknown", HELD_ELSEWHERE)
        if held.place == "unknown":
            return held  # the held room's facts are missing or stale: not known, not refused
        if (call.asker_discord or "") not in held.readers:
            return _nothing("unknown", HELD_ELSEWHERE)
        return held
    if row.kind == "private":
        return _private(facts, pol, call)
    if row.kind != _FACTS:
        return _nothing("unknown" if row.kind == "unknown" else "outside", row.why)
    return _room(facts, pol, call, stored_named_pins)


def _private(facts: SpacesSnapshot, pol: _Policy, call: Call) -> Audience:
    if call.asker_discord is None:
        if facts.account is None:
            return _nothing("unknown", NO_PERSON)
        return _nothing("private", NO_DISCORD)
    f = facts.parsed
    if f is None:
        return _nothing("private", STALE)
    reads_chat = call.path[1] in ("discord", "web", "mcp")
    # A pinned room is read from its Space; its reader's own chat or private job reads it too.
    pinned: frozenset[str] = frozenset() if call.reach and call.whole else pol.pinned_rooms
    rooms = (
        [r for r in _chat_rooms(f, call.asker_discord, None) if _room_of(r) not in pinned]
        if reads_chat
        else []
    )
    chat, closed, through = _ruled(
        pol,
        f,
        rooms,
        set(),
        call.reads,
        asker=call.asker_discord,
        reach=call.reach,
        whole=call.whole,
    )
    mine = [sp for sp in pol.spaces.values() if _holds(f, call.asker_discord, sp.members)]
    return Audience(
        "private",
        tuple(sp.name for sp in mine),
        chat,
        (),
        MEMBER if mine else NOT_MEMBER,
        (),
        closed,
        through,
    )


def _room(
    facts: SpacesSnapshot, pol: _Policy, call: Call, stored_named_pins: Mapping[str, str] | None
) -> Audience:
    f = facts.parsed
    if f is None:
        return _nothing("unknown", STALE)
    channel = call.channel
    if channel not in f.rooms and call.public_thread and call.parent in f.rooms:
        channel = call.parent  # a public thread the facts lack is read by whoever reads its parent
    if channel is None or channel not in f.rooms:
        return _nothing("unknown", UNKNOWN_ROOM)
    here = f.here(channel)
    readers = f.viewers(here)
    viewer_roles = f.audience(here).roles
    origin = {i for i in (call.channel, channel, here) if i}
    asker = call.asker_discord
    pinned = pol.pinned_rooms
    chat_rooms = _chat_rooms(f, asker, channel)

    def no_space(reason: str) -> Audience:
        own = [r for r in chat_rooms if _room_of(r) == here]
        chat, closed, through = _ruled(pol, f, own, origin, call.reads)
        return Audience("outside", (), chat, readers, reason, (), closed, through)

    def in_space(sp: SpaceSpec | None, rooms: Iterable[str]) -> Audience:
        chat, closed, through = _ruled(pol, f, rooms, origin, call.reads)
        narrow = f.meta[channel][0] == _PRIVATE_THREAD or _narrow(f, readers, sp)
        if sp is None:
            return Audience("space", (), chat, readers, OPEN_WORKSPACE, (), closed, through, narrow)
        internal_roles = frozenset(pol.rules.internal_role_ids)
        thread_confirmed = (
            call.public_thread
            and channel == call.channel
            and f.meta[channel][0] in PUBLIC_THREAD_TYPES
            and f.meta[channel][1] == call.parent == here
        )
        return Audience(
            "space",
            (sp.name,),
            chat,
            readers,
            IN_SPACE,
            _shares(sp),
            closed,
            through,
            narrow,
            standing="member" if _holds(f, asker, sp.members) else "guest",
            all_readers_internal=thread_confirmed
            and bool(readers)
            and _all_viewers_in(viewer_roles, internal_roles),
            fits=asker in readers
            and _holds(f, asker, sp.members)
            and _holds(f, asker, internal_roles)
            and space_fits(
                sp,
                here,
                viewer_roles,
                internal_roles,
                pinned,
                stored_named_pins=stored_named_pins,
            ),
            thread_confirmed=thread_confirmed,
        )

    sp = pol.pinned_at(here)
    if sp is not None:
        if not _all_viewers_in(viewer_roles, sp.viewers):
            return no_space(OUTSIDE_SPACE)
        if not _may_use(pol, f, asker, sp):
            return no_space(GUEST_ONLY)
        rooms = set(sp.rooms)
        return in_space(sp, [r for r in chat_rooms if _room_of(r) in rooms])
    if home_of(pol.rules, channel, here if here != channel else None) is not None:
        return no_space(KEPT_APART)
    everyone_reads = [r for r in chat_rooms if _room_of(r) not in pinned]
    if not pol.spaces:
        return in_space(None, everyone_reads)
    matched = _matched_unpinned(pol, viewer_roles)
    if not matched:
        return no_space(OUTSIDE)
    if len(matched) > 1:
        return no_space(AMBIGUOUS)
    if not _may_use(pol, f, asker, matched[0]):
        return no_space(GUEST_ONLY)
    return in_space(matched[0], everyone_reads)


def _narrow(f: _Facts, readers: Iterable[str], sp: SpaceSpec | None) -> bool:
    """Every viewer is a member of the Space, and some member cannot view the room."""
    viewers = set(readers)
    if sp is None or any(not (f.people[u].role_ids & sp.members) for u in viewers):
        return False
    holders = {u for u, p in f.people.items() if p.role_ids & sp.members}
    return bool(holders) and not holders <= viewers


def matched_spaces(facts: Mapping[str, Any], call: Call) -> tuple[str, ...]:
    """The Spaces open for `call`, by name: `decide`'s answer. Empty on any stale, unknown,
    outside, ambiguous or guest-only call; `(WORKSPACE,)` in a workspace that names no
    Space."""
    return decide(facts, call).spaces


SignedRoomClaim = Literal["dm", "team", "narrow", "contained"]


def signed_room_of(found: Audience) -> SignedRoomClaim:
    """The `room` claim of a signed MCP call, from the place `decide` judged it in (a held
    call's is its held room's): it is read off that placement, never judged again.

    - `dm`: a private place where `decide` opened a Space.
    - `contained`: no Space is open here: a refused held call, stale facts, an unknown
      channel, an outside, ambiguous or guest-only room, or a private place with no Space.
    - `narrow`: a room `decide` found narrow (`Audience.narrow`).
    - `team`: any other room a Space is open in, a room with guests included.
    """
    if not found.spaces or found.place not in ("private", "space"):
        return "contained"
    if found.place == "private":
        return "dm"
    return "narrow" if found.narrow else "team"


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
