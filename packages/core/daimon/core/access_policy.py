"""Tenant access policy: who may start turns, and the channel and agent rules.

Pure -- no I/O. The store (`daimon.core.stores.access_policy`) loads it, and
`daimon.core.permissions` says what the rules mean. Every field defaults to
open, so a tenant without a policy row behaves as before the policy existed.

Ids are platform-native strings (Discord snowflakes, Slack ids, Teams Entra
object and conversation ids) for the tenant's own platform. Channels are named by id, never by name.
"""

from __future__ import annotations

import json
from collections.abc import Collection, Iterable, Mapping
from functools import cached_property
from typing import Any, Final, Literal, Self, cast

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

ChannelReaders = Literal["any", "inside", "own"]
"""Whose turns may read a channel: any turn, a turn inside it, or its own
agents' turns inside it (agents whose `AgentRule.runs_in` names it alone)."""

ChannelWriters = Literal["any", "own", "none"]
"""Who may start turns and post in a channel: anyone, its own agents only, or
nobody, admins and daimon's notices included."""

Approvals = Literal["inherit", "off", "on"]
SPACE_POLICY_KEY: Final = "spaces"


class ChannelRule(BaseModel):
    """Who may read and write one channel, Discord thread, Slack thread
    (``channel:ts``) or Discord category."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    readers: ChannelReaders = "any"
    writers: ChannelWriters = "any"
    approvals: Approvals = Field(default="inherit", exclude_if=lambda value: value == "inherit")
    approvals_set_by: str | None = Field(default=None, exclude_if=lambda value: value is None)

    @model_validator(mode="after")
    def _own_on_both(self) -> ChannelRule:
        # Only a channel kept to its own agents has own agents to write, and
        # one kept to them is written by them or by nobody.
        if (self.writers == "own") != (self.readers == "own") and self.writers != "none":
            raise ValueError("`own` goes on both readers and writers, or readers with writers none")
        return self


OPEN_RULE = ChannelRule()


class AgentApprovals(BaseModel):
    """One agent's own Approvals choice; an agent without one inherits."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    approvals: Literal["off", "on"]
    approvals_set_by: str


class AgentRule(BaseModel):
    """Where one agent may run and which humans may invoke it."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    invoker_role_ids: tuple[str, ...] = Field(default=(), exclude_if=lambda value: not value)

    @field_validator("invoker_role_ids")
    @classmethod
    def _role_snowflakes(cls, ids: tuple[str, ...]) -> tuple[str, ...]:
        if not all(is_discord_snowflake(value) for value in ids):
            raise ValueError("role ids must contain numeric role IDs")
        return tuple(dict.fromkeys(ids))

    runs_in: tuple[str, ...] | None = None
    """The only channels (and threads under them) it runs in. None runs it
    wherever the cascade sends it; an empty tuple runs it nowhere."""


# The shape before rules: five id lists. Still read, so a row an older build
# wrote keeps working; every write stores rules.
_LEGACY_KEYS = frozenset(
    {
        "protected_channel_ids",
        "protected_category_ids",
        "sealed_channel_ids",
        "isolated_channel_ids",
        "agent_channel_pins",
    }
)

# `dm_memory_read_only` is a feature value now; an older stored policy may still carry it.
_RETIRED_KEYS = frozenset({"dm_memory_read_only"})


def _ids(data: dict[str, Any], key: str) -> list[str]:
    value: object = data.pop(key, [])
    ids = list(cast("list[object]", value)) if isinstance(value, list | tuple) else None
    if ids is None or not all(isinstance(i, str) for i in ids):
        raise ValueError(f"{key} must be a list of ids")
    return cast("list[str]", ids)


def _from_lists(data: dict[str, Any]) -> dict[str, Any]:
    if {"channel_rules", "category_rules", "agent_rules"} & data.keys():
        raise ValueError("a policy holds rules or the id lists before them, not both")
    data = dict(data)
    protected = _ids(data, "protected_channel_ids")
    sealed = _ids(data, "sealed_channel_ids")
    isolated = _ids(data, "isolated_channel_ids")
    if set(isolated) - set(sealed):
        raise ValueError("isolated channels must also be sealed")
    rules: dict[str, dict[str, str]] = {}
    for channel_id in dict.fromkeys((*protected, *sealed, *isolated)):
        own = channel_id in isolated
        readers = "own" if own else "inside" if channel_id in sealed else "any"
        writers = "none" if channel_id in protected else "own" if own else "any"
        rules[channel_id] = {"readers": readers, "writers": writers}
    data["channel_rules"] = rules
    data["category_rules"] = {
        category_id: {"writers": "none"} for category_id in _ids(data, "protected_category_ids")
    }
    pins: object = data.pop("agent_channel_pins", {})
    if not isinstance(pins, dict):
        raise ValueError("agent_channel_pins must map agent names to channel ids")
    data["agent_rules"] = {
        name: {"runs_in": pin} for name, pin in cast("dict[object, object]", pins).items()
    }
    return data


Standing = Literal["internal", "not_internal", "unknown"]
"""Whether a person holds an internal role now. `unknown`: no source could say."""


def standing_of(roles: Collection[str] | None, internal_role_ids: Collection[str]) -> Standing:
    """The one decision on whether a Discord person is on the team, for chat, panels, the web
    and pages alike. `roles` is what was observed, by whoever read it; None when nothing could
    say, which is never the same as holding none. Where no internal role is set nobody is
    internal, whatever their roles."""
    if not internal_role_ids:
        return "not_internal"
    if roles is None:
        return "unknown"
    return "not_internal" if set(roles).isdisjoint(internal_role_ids) else "internal"


def tells_people_apart(policy: TenantAccessPolicy, *, spaces_on: bool) -> bool:
    """Whether the policy can tell the team from everyone else: by its internal roles, or,
    while the `spaces` switch is On, by the member roles of its Spaces."""
    return bool(policy.internal_role_ids or (spaces_on and policy.spaces))


def is_discord_snowflake(value: str) -> bool:
    """A canonical decimal Discord id between 1 and 2**64 - 1."""
    return (
        value.isascii()
        and value.isdecimal()
        and 0 < int(value) < 2**64
        and str(int(value)) == value
    )


class LimitedRooms:
    """The ids whose readers are limited. Not a set: with unknown room facts a Discord id
    with no fact is a member too, and a set operation or a loop would drop it.

    Test membership with `in` and emptiness with `bool`. `listed` holds the known ids only.

    A Discord public thread with no rule set by hand on it lies in its parent's room
    (`room`): it is limited exactly when its parent is, and a turn inside that room is
    inside it.
    """

    def __init__(
        self,
        listed: Iterable[str],
        *,
        unknown_narrow: bool = False,
        known: frozenset[str] = frozenset(),
        rooms: Mapping[str, str] | None = None,
    ) -> None:
        self.listed: frozenset[str] = frozenset(listed)
        self._unknown_narrow = unknown_narrow
        self._known = known
        self._rooms: Mapping[str, str] = rooms or {}

    def room(self, item: str) -> str:
        """The id whose inside a turn must be in to read `item`: a public thread's parent,
        else `item` itself."""
        return self._rooms.get(item, item)

    def __contains__(self, item: object) -> bool:
        if item in self.listed:
            return True
        if isinstance(item, str) and item in self._rooms:
            return self._rooms[item] in self
        return (
            self._unknown_narrow
            and isinstance(item, str)
            and item not in self._known
            and is_discord_snowflake(item)
        )

    def __bool__(self) -> bool:
        return self._unknown_narrow or bool(self.listed)


class TenantAccessPolicy(BaseModel):
    """One tenant's access policy. Renaming a field means reading the old name too."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    # Platform user and Discord role ids form a union; both empty means open.
    invoker_user_ids: tuple[str, ...] = ()
    invoker_role_ids: tuple[str, ...] = ()
    # Discord organisation membership for visibility warnings, independent of invoker access.
    internal_role_ids: tuple[str, ...] = ()
    # The part of `internal_role_ids` that counts as the team: a room that shuts out
    # several of them is narrow. Always a subset of the internal roles.
    team_role_ids: tuple[str, ...] = ()
    # Discord rooms a server admin marked as team rooms: everyone Discord lets view one
    # counts as team there, so a person with no internal role does not make it contained.
    # Left out of the stored policy while empty, so a build before the mark still reads it.
    team_room_ids: tuple[str, ...] = Field(default=(), exclude_if=lambda value: not value)
    # The team's Spaces, by name, as `daimon.core.spaces.from_yaml_spaces` compiles them. Kept
    # as plain JSON: this module stays below `spaces`, which reads it (`spaces_of`), and the
    # store checks it with `spaces_of` on every read and write.
    spaces: dict[str, Any] = Field(default_factory=dict, exclude_if=lambda value: not value)
    # The order of `spaces`, kept apart because the stored JSON (JSONB) does not keep key
    # order, and where two Spaces hold a key for one tool server the first one's is used.
    # Reading a policy puts `spaces` in this order (`_spaces_in_order`). Empty, and not
    # stored, while no Space is named; a row stored without it keeps the order it is read in.
    space_order: tuple[str, ...] = Field(default=(), exclude_if=lambda value: not value)
    # Discord rooms no Space may read from or answer about.
    excluded_room_ids: tuple[str, ...] = Field(default=(), exclude_if=lambda value: not value)
    invoker_admin_bypass: bool = True
    approvals: Approvals = Field(default="inherit", exclude_if=lambda value: value == "inherit")
    approvals_set_by: str | None = Field(default=None, exclude_if=lambda value: value is None)
    # Channel, Discord thread or Slack ``channel:ts`` id -> its rule; a thread
    # also follows its channel's. Open rules are not kept.
    channel_rules: dict[str, ChannelRule] = Field(default_factory=dict)
    # Discord category id -> its rule; only `writers: none` applies.
    category_rules: dict[str, ChannelRule] = Field(default_factory=dict)
    # Agent name -> its rule. An agent not named here runs wherever the cascade sends it.
    agent_rules: dict[str, AgentRule] = Field(default_factory=dict)
    # Agent id -> its own Approvals; it sits between the workspace and the channel rules.
    agent_approvals: dict[str, AgentApprovals] = Field(default_factory=dict)
    # Computed from the stored Discord room facts when a policy is loaded, never stored
    # and never dumped (`attach_automatic_rules`). A narrow room reads `inside`; a room
    # known open is `OPEN_RULE`. Read only through `daimon.core.permissions`.
    automatic_channel_rules: dict[str, ChannelRule] = Field(
        default_factory=dict, exclude=True, repr=False
    )
    # Discord public thread id -> its parent channel id, from the same room facts. A public
    # thread has its parent's audience, so it has no rule above: its parent's rule decides.
    automatic_public_threads: dict[str, str] = Field(default_factory=dict, exclude=True, repr=False)
    # Whether a Discord room with no entry above is narrow: its facts are unknown.
    automatic_unknown_narrow: bool = Field(default=False, exclude=True, repr=False)
    # Whether the room facts are missing, incomplete or expired: no room is known.
    automatic_facts_missing: bool = Field(default=False, exclude=True, repr=False)

    @cached_property
    def limited_rooms(self) -> LimitedRooms:
        """Every id enforced as inside or own: stored rules and automatic ones."""
        stored = {i for i, rule in self.channel_rules.items() if rule.readers != "any"}
        automatic = {
            i
            for i, rule in self.automatic_channel_rules.items()
            if rule.readers != "any" and self.channel_rules.get(i, OPEN_RULE).readers == "any"
        }
        # A stored rule that leaves readers open (writers set) takes the automatic `inside`.
        known = frozenset(self.automatic_channel_rules) | frozenset(self.automatic_public_threads)
        # A public thread lies in its parent's room unless a rule set by hand keeps it to itself.
        rooms = {
            thread: parent
            for thread, parent in self.automatic_public_threads.items()
            if self.channel_rules.get(thread, OPEN_RULE).readers == "any"
        }
        listed = stored | automatic
        return LimitedRooms(
            listed | {thread for thread, parent in rooms.items() if parent in listed},
            unknown_narrow=self.automatic_unknown_narrow,
            known=known,
            rooms=rooms,
        )

    def model_copy(self, *, update: Mapping[str, Any] | None = None, deep: bool = False) -> Self:
        copied = super().model_copy(update=update, deep=deep)
        # Pydantic also copies cached properties. A new snapshot needs its own room index.
        vars(copied).pop("limited_rooms", None)
        return copied

    def __eq__(self, other: object) -> bool:
        """Equal when the stored fields are: a policy rebuilt from a dump carries no
        automatic rules, so a no-op edit must not read as a change."""
        if not isinstance(other, TenantAccessPolicy):
            return NotImplemented
        return self.model_dump() == other.model_dump()

    def __hash__(self) -> int:
        return hash(json.dumps(self.model_dump(mode="json"), sort_keys=True))

    @model_validator(mode="before")
    @classmethod
    def _automatic_rules_are_never_stored(cls, data: object) -> object:
        if not isinstance(data, dict):
            return data
        fields = cast("dict[str, Any]", data)
        if _AUTOMATIC_KEYS & fields.keys():
            raise ValueError("automatic channel rules are computed, never stored")
        return fields

    @model_validator(mode="before")
    @classmethod
    def _without_retired_fields(cls, data: object) -> object:
        """An older saved policy may still carry a field that is a feature value now."""
        if not isinstance(data, dict):
            return data
        return {k: v for k, v in cast("dict[str, Any]", data).items() if k not in _RETIRED_KEYS}

    @model_validator(mode="before")
    @classmethod
    def _spaces_in_order(cls, data: object) -> object:
        """`spaces` in `space_order`, which names each Space once: the named ones first, in
        its order, then any it lacks, in the order they came. No Space, no order."""
        if not isinstance(data, dict):
            return data
        fields = cast("dict[str, Any]", data)
        spaces = fields.get(SPACE_POLICY_KEY)
        if not isinstance(spaces, dict) or not spaces:
            return {k: v for k, v in fields.items() if k != "space_order"}
        named = cast("dict[str, Any]", spaces)
        given: object = fields.get("space_order") or ()
        if not isinstance(given, list | tuple):
            raise ValueError("space_order must be a list of Space names")
        names = cast("list[object] | tuple[object, ...]", given)
        listed = [n for n in dict.fromkeys(names) if isinstance(n, str) and n in named]
        order = [*listed, *(n for n in named if n not in listed)]
        return {**fields, SPACE_POLICY_KEY: {n: named[n] for n in order}, "space_order": order}

    @field_validator("invoker_role_ids", "internal_role_ids", "team_role_ids")
    @classmethod
    def _role_snowflakes(cls, ids: tuple[str, ...]) -> tuple[str, ...]:
        if not all(is_discord_snowflake(value) for value in ids):
            raise ValueError("role ids must contain numeric role IDs")
        return tuple(dict.fromkeys(ids))

    @field_validator("team_room_ids", "excluded_room_ids")
    @classmethod
    def _room_snowflakes(cls, ids: tuple[str, ...]) -> tuple[str, ...]:
        if not all(is_discord_snowflake(value) for value in ids):
            raise ValueError("rooms must be numeric channel IDs")
        return tuple(dict.fromkeys(ids))

    @model_validator(mode="after")
    def _team_roles_are_internal(self) -> TenantAccessPolicy:
        if not set(self.team_role_ids) <= set(self.internal_role_ids):
            raise ValueError("team roles must also be internal roles")
        return self

    @model_validator(mode="before")
    @classmethod
    def _read_lists(cls, data: object) -> object:
        if not isinstance(data, dict):
            return data
        # Earlier builds kept a Teams guest list; guests are members now.
        fields = {k: v for k, v in cast("dict[str, Any]", data).items() if k != "member_guest_ids"}
        return _from_lists(fields) if _LEGACY_KEYS & fields.keys() else fields

    @field_validator("channel_rules", "category_rules")
    @classmethod
    def _drop_open(cls, rules: dict[str, ChannelRule]) -> dict[str, ChannelRule]:
        return {key: rule for key, rule in rules.items() if rule != OPEN_RULE}

    @field_validator("agent_rules")
    @classmethod
    def _drop_unset(cls, rules: dict[str, AgentRule]) -> dict[str, AgentRule]:
        return {
            name: rule
            for name, rule in rules.items()
            if rule.runs_in is not None or rule.invoker_role_ids
        }


_AUTOMATIC_KEYS: Final = frozenset(
    {
        "automatic_channel_rules",
        "automatic_public_threads",
        "automatic_unknown_narrow",
        "automatic_facts_missing",
    }
)


_INSIDE_RULE: Final = ChannelRule(readers="inside")

AutomaticRules = tuple[dict[str, ChannelRule], bool, bool, dict[str, str]]
"""The rules, whether a room with no fact is narrow, whether the facts are missing, and each
public thread's parent: the arguments `attach_automatic_rules` takes."""


def room_fact_rules(
    narrow: Mapping[str, bool],
    *,
    usable: bool,
    public_threads: Mapping[str, str] | None = None,
) -> AutomaticRules:
    """The automatic narrow-room rule from a Discord server's stored room facts while its
    audience hold is on: a narrow room reads `inside`, a room known open `OPEN_RULE`, and a
    room with no fact is narrow. Facts that are not usable know no room.

    `public_threads` maps each public thread to its parent: it has its parent's audience,
    so it takes no rule of its own. The policy store and `daimon.core.spaces` both call it.
    """
    if not usable:
        return {}, True, True, {}
    threads = dict(public_threads or {})
    rules = {
        room: _INSIDE_RULE if is_narrow else OPEN_RULE
        for room, is_narrow in narrow.items()
        if room not in threads
    }
    return rules, True, False, threads


def attach_automatic_rules(
    policy: TenantAccessPolicy,
    rules: dict[str, ChannelRule],
    *,
    unknown_narrow: bool,
    facts_missing: bool = False,
    public_threads: Mapping[str, str] | None = None,
) -> TenantAccessPolicy:
    """The policy with computed rules. The one way to set them: they never pass validation,
    so a stored payload cannot carry them, and a rebuilt policy starts without them.

    `public_threads` maps each public thread to its parent channel: such a thread takes no
    rule of its own, since its parent's rule decides who reads it."""
    return policy.model_copy(
        update={
            "automatic_channel_rules": dict(rules),
            "automatic_public_threads": dict(public_threads or {}),
            "automatic_unknown_narrow": unknown_narrow,
            "automatic_facts_missing": facts_missing,
        }
    )


def with_public_thread_room(
    policy: TenantAccessPolicy, *, channel_id: str, thread_id: str | None
) -> TenantAccessPolicy:
    """The policy with a public thread that has no room fact of its own judged by its parent.

    Only for a thread the platform says is public, such as a new one or an archived one the
    room facts do not list. A parent with no fact leaves the thread unknown, so nothing
    changes then.
    """
    rules = policy.automatic_channel_rules
    threads = policy.automatic_public_threads
    if thread_id is None or thread_id in rules or thread_id in threads or channel_id not in rules:
        return policy
    return policy.model_copy(
        update={"automatic_public_threads": {**threads, thread_id: channel_id}}
    )


def agent_invoker_roles(
    policy: TenantAccessPolicy, names: tuple[str | None, ...]
) -> tuple[tuple[str, ...], ...]:
    """Every role restriction on a target's aliases; each must be satisfied."""
    return tuple(
        rule.invoker_role_ids
        for name in names
        if name is not None
        and (rule := policy.agent_rules.get(name)) is not None
        and rule.invoker_role_ids
    )


OPEN_ACCESS_POLICY = TenantAccessPolicy()


def is_invoker_allowed(
    policy: TenantAccessPolicy,
    *,
    external_user_id: str,
    is_admin: bool,
    role_ids: tuple[str, ...] = (),
    verified_membership: bool | None = None,
) -> bool:
    """Apply the user/role union and the current server-admin exemption.

    Unknown membership cannot match a role policy. An explicit nonmember
    cannot invoke, even through a user exception or admin flag. `is_admin` must
    be live native server permission: persisted roles and token claims are not
    admin evidence.
    """
    if policy.invoker_role_ids and verified_membership is not True:
        return False
    if verified_membership is False:
        return False
    if is_admin and policy.invoker_admin_bypass:
        return True
    if not (policy.invoker_user_ids or policy.invoker_role_ids):
        return True
    return external_user_id in policy.invoker_user_ids or bool(
        set(role_ids) & set(policy.invoker_role_ids)
    )


DM_SCOPE_PREFIX = "dm:"
# An unattended channel turn's queue scope; the real channel is the origin's parent.
CHANNEL_SCOPE_PREFIX = "ch:"
# The conversation of a cloud computer an agent-chat session uses, after its credential's
# grant. Only compute reads it (`compute_sessions.ComputePlace`): it is no channel, thread
# or DM, and no origin, seal or audience check ever sees it.
AGENT_CHAT_SCOPE_PREFIX = "agentchat:"


def place_thread_id(thread_id: str | None) -> str | None:
    """The thread a turn origin stands in: none for a channel timer's queue scope."""
    if thread_id is not None and thread_id.startswith(CHANNEL_SCOPE_PREFIX):
        return None
    return thread_id


def real_thread_id(thread_id: str | None) -> str | None:
    """The thread a stored scope names on its platform (a Slack `ts`, a Discord thread): none for
    a private conversation or a channel timer, whose posts go to the top of their channel."""
    if thread_id is None or thread_id.startswith((DM_SCOPE_PREFIX, CHANNEL_SCOPE_PREFIX)):
        return None
    return thread_id


def real_channel_id(thread_id: str, parent_channel_id: str) -> str:
    """The Discord channel a stored scope posts in: its thread, else the parent."""
    return real_thread_id(thread_id) or parent_channel_id
