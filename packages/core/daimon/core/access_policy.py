"""Tenant access policy: who may start turns, and the channel and agent rules.

Pure -- no I/O. `policy_from_rows` builds it from its rows; the store
(`daimon.core.stores.access_policy`) reads them, and `daimon.core.permissions` says what
the rules mean. Every field defaults to
open, so a tenant without a policy row behaves as before the policy existed.

Ids are platform-native strings (Discord snowflakes, Slack ids, Teams Entra
object and conversation ids) for the tenant's own platform. Channels are named by id, never by name.
"""

from __future__ import annotations

import json
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass
from datetime import datetime
from typing import Any, Final, Literal, TypeGuard, cast, get_args

from daimon.core.errors import UserFacingError
from daimon.core.ids import TenantId
from mux.contracts.ids import Provider
from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    ValidationError,
    field_validator,
    model_validator,
)

ChannelReaders = Literal["any", "inside", "own"]
"""Whose turns may read a channel: any turn, a turn inside it, or its own
agents' turns inside it (agents whose `AgentRule.runs_in` names it alone)."""

ChannelWriters = Literal["any", "own", "none"]
"""Who may start turns and post in a channel: anyone, its own agents only, or
nobody, admins and daimon's notices included."""

Approvals = Literal["inherit", "off", "on"]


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


def is_discord_snowflake(value: str) -> bool:
    """A canonical decimal Discord id between 1 and 2**64 - 1."""
    return (
        value.isascii()
        and value.isdecimal()
        and 0 < int(value) < 2**64
        and str(int(value)) == value
    )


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
    enabled_backends: tuple[Provider, ...] = ("anthropic",)
    # Whether an admin chose `enabled_backends`. False: the tenant follows the
    # deployment default (`daimon.core.provider_keys`), resolved when it is loaded.
    backends_explicit: bool = False
    # Computed from the stored Discord room facts when a policy is loaded, never stored
    # and never dumped (`attach_automatic_rules`). A narrow room reads `inside`; a room
    # known open is `OPEN_RULE`. Read only through `daimon.core.permissions`.
    automatic_channel_rules: dict[str, ChannelRule] = Field(
        default_factory=dict, exclude=True, repr=False
    )
    # Whether a Discord room with no entry above is narrow: its facts are unknown.
    automatic_unknown_narrow: bool = Field(default=False, exclude=True, repr=False)
    # Whether the room facts are missing, incomplete or expired: no room is known.
    automatic_facts_missing: bool = Field(default=False, exclude=True, repr=False)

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
    def _given_backends_are_explicit(cls, data: object) -> object:
        if not isinstance(data, dict):
            return data
        # `dm_memory_read_only` is a feature value now; an older stored policy may still carry it.
        fields = {
            k: v for k, v in cast("dict[str, Any]", data).items() if k != "dm_memory_read_only"
        }
        if "enabled_backends" in fields and "backends_explicit" not in fields:
            return {**fields, "backends_explicit": True}
        return fields

    @field_validator("invoker_role_ids", "internal_role_ids", "team_role_ids")
    @classmethod
    def _role_snowflakes(cls, ids: tuple[str, ...]) -> tuple[str, ...]:
        if not all(is_discord_snowflake(value) for value in ids):
            raise ValueError("role ids must contain numeric role IDs")
        return tuple(dict.fromkeys(ids))

    @field_validator("team_room_ids")
    @classmethod
    def _room_snowflakes(cls, ids: tuple[str, ...]) -> tuple[str, ...]:
        if not all(is_discord_snowflake(value) for value in ids):
            raise ValueError("team rooms must be numeric channel IDs")
        return tuple(dict.fromkeys(ids))

    @model_validator(mode="after")
    def _team_roles_are_internal(self) -> TenantAccessPolicy:
        if not set(self.team_role_ids) <= set(self.internal_role_ids):
            raise ValueError("team roles must also be internal roles")
        return self

    @field_validator("enabled_backends")
    @classmethod
    def _backend_allowlist(cls, backends: tuple[Provider, ...]) -> tuple[Provider, ...]:
        if "anthropic" not in backends or len(set(backends)) != len(backends):
            raise ValueError("backend allowlist requires Anthropic and unique selections")
        return backends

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
    {"automatic_channel_rules", "automatic_unknown_narrow", "automatic_facts_missing"}
)


def attach_automatic_rules(
    policy: TenantAccessPolicy,
    rules: dict[str, ChannelRule],
    *,
    unknown_narrow: bool,
    facts_missing: bool = False,
) -> TenantAccessPolicy:
    """The policy with computed rules. The one way to set them: they never pass validation,
    so a stored payload cannot carry them, and a rebuilt policy starts without them."""
    return policy.model_copy(
        update={
            "automatic_channel_rules": dict(rules),
            "automatic_unknown_narrow": unknown_narrow,
            "automatic_facts_missing": facts_missing,
        }
    )


def with_public_thread_room(
    policy: TenantAccessPolicy, *, channel_id: str, thread_id: str | None
) -> TenantAccessPolicy:
    """The policy with a public thread that has no room fact of its own judged by its parent.

    Only for a thread the platform says is public: the next reconcile writes its parent's
    rule for it. A parent with no fact leaves the thread unknown, so nothing changes then.
    """
    rules = policy.automatic_channel_rules
    if thread_id is None or thread_id in rules or channel_id not in rules:
        return policy
    return policy.model_copy(
        update={"automatic_channel_rules": {**rules, thread_id: rules[channel_id]}}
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


class AccessPolicyUnreadable(UserFacingError):
    """The stored policy does not parse; callers must refuse, never assume open."""

    def __init__(self, *, tenant_id: TenantId, detail: str | None = None) -> None:
        # Adapters render this text as-is, so it names no tenant id.
        super().__init__(
            detail
            or (
                "the access settings here can't be read, so Daimon can't reply; "
                "ask an admin to fix them"
            )
        )
        self.tenant_id = tenant_id


# --- The policy from its rows -------------------------------------------------------------
# One decision, whoever reads the rows: the store (`daimon.core.stores.access_policy`) reads
# them in its session, and a reader on another connection reads the same rows its own way.

AudienceMode = Literal["off", "shadow", "on"]
"""A server's `audience_hold` mode (`daimon.core.channel_audience`)."""
PolicyNeed = Literal["workspace", "mode", "audience_workspace", "facts"]
"""A row the decision reads only when it needs it, in this order: the workspace's own row for
the stored policy's roles (read again on each load), the server's `audience_hold` mode, the
workspace's row for the computed room rules (they are a Discord server's), and its room
facts. Main's store reads the last three once a transaction (`load_access_policy`)."""
ROLES_UNSUPPORTED = "this space has unsupported role access settings; ask an admin to fix them"
_INSIDE_RULE = ChannelRule(readers="inside")


@dataclass(frozen=True)
class StoredPolicyRow:
    """A `tenant_access_policies` row as stored: its payload and its backend list, each the
    JSON its column holds as decoded, unchecked (the decision checks the payload, and the
    backend list only when an admin chose it), and whether an admin chose the list."""

    policy: object
    enabled_backends: object
    enabled_backends_explicit: bool


@dataclass(frozen=True)
class WorkspaceRow:
    """A `tenants` row: its platform, and its id there (a Discord server's guild id)."""

    platform: str
    external_id: str


@dataclass(frozen=True)
class AudienceFacts:
    """A server's room facts as read at `now`: whether its state row says they are complete
    and until when they are fresh (no row: not complete), and each room of the state's
    generation, by channel id, with whether it is narrow. Rooms are read only when usable."""

    complete: bool
    fresh_until: datetime | None
    rooms: Mapping[str, bool]
    now: datetime


@dataclass(frozen=True)
class PolicyRows:
    """The rows the decision was given: the stored row (None: none is stored), the
    deployment's default backends, and each need in `read`, with its row (`workspace` for
    `"workspace"`, `audience_workspace` for `"audience_workspace"`)."""

    stored: StoredPolicyRow | None
    default_backends: tuple[Provider, ...]
    read: frozenset[PolicyNeed] = frozenset()
    workspace: WorkspaceRow | None = None
    mode: AudienceMode = "off"
    audience_workspace: WorkspaceRow | None = None
    facts: AudienceFacts | None = None


@dataclass(frozen=True)
class Unreadable:
    """The stored policy cannot be used, so its caller refuses: `detail` is what a person
    reads (None: the usual words), `cause` the error the payload failed with."""

    detail: str | None = None
    cause: ValidationError | None = None


Decided = TenantAccessPolicy | Unreadable | PolicyNeed
"""A policy, a stored row that cannot be used, or the next row the decision needs."""


def policy_write_fence(tenant_id: TenantId) -> str:
    """The name of main's fence on a workspace's policy writes. A policy write holds it alone; a
    transaction that must not see a policy write commit before it does holds it shared.
    Taken per schema and workspace (``schema_scoped_key``)."""
    return f"policy_writes:{tenant_id}"


def facts_usable(complete: bool, fresh_until: datetime | None, now: datetime) -> bool:
    """Whether a server's room facts can be trusted at `now`: complete and not yet stale."""
    return complete and fresh_until is not None and fresh_until > now


def role_ids(policy: TenantAccessPolicy) -> tuple[str, ...]:
    """Every role the policy names."""
    return (
        *policy.invoker_role_ids,
        *policy.internal_role_ids,
        *policy.team_role_ids,
        *(role for rule in policy.agent_rules.values() for role in rule.invoker_role_ids),
    )


def roles_apply(policy: TenantAccessPolicy, workspace: WorkspaceRow | None) -> bool:
    """Role access needs a Discord workspace and never names @everyone (its guild id)."""
    roles = role_ids(policy)
    if not roles:
        return True
    return (
        workspace is not None
        and workspace.platform == "discord"
        and workspace.external_id not in roles
    )


def _with_default_backends(
    policy: TenantAccessPolicy, default: tuple[Provider, ...]
) -> TenantAccessPolicy:
    if policy.enabled_backends == default:
        return policy
    return policy.model_copy(update={"enabled_backends": default})


def _json_object(value: object) -> TypeGuard[Mapping[str, object]]:
    """A decoded JSON object: a dict, whose keys JSON makes strings. Nothing inside it is
    checked."""
    return isinstance(value, dict)


def stored_policy(rows: PolicyRows) -> Decided:
    """The stored policy alone: the first part of `policy_from_rows`. A missing row is the
    open default; a row that does not validate, or names roles where roles cannot apply (not
    a Discord server, or its @everyone), cannot be used. The backend list is checked only as
    part of the payload, and only when an admin chose it: otherwise the deployment's default
    replaces it, whatever the column holds."""
    record = rows.stored
    if record is None:
        return _with_default_backends(OPEN_ACCESS_POLICY, rows.default_backends)
    stored = record.policy
    payload: object = stored
    if _json_object(stored):
        if "enabled_backends" in stored or "backends_explicit" in stored:
            return Unreadable()
        explicit = record.enabled_backends_explicit
        chosen = record.enabled_backends if explicit else list(rows.default_backends)
        payload = {**stored, "enabled_backends": chosen, "backends_explicit": explicit}
    try:
        # JSON null, an array or a string fail validation like a bad field does.
        policy = TenantAccessPolicy.model_validate(payload)
    except ValidationError as exc:
        return Unreadable(cause=exc)
    if not role_ids(policy):
        return policy
    if "workspace" not in rows.read:
        return "workspace"
    return policy if roles_apply(policy, rows.workspace) else Unreadable(ROLES_UNSUPPORTED)


def policy_from_rows(rows: PolicyRows) -> Decided:
    """The workspace's policy from its rows: the stored policy, with the computed narrow-room
    rules when its Discord server's audience mode is `on`. Their caller reads each need it
    returns and asks again; it attaches no rules when the facts are not usable, but marks
    them missing, and a room with no fact is narrow."""
    stored = stored_policy(rows)
    if not isinstance(stored, TenantAccessPolicy):
        return stored
    if "mode" not in rows.read:
        return "mode"
    if rows.mode == "off":
        return stored
    if "audience_workspace" not in rows.read:
        return "audience_workspace"
    server = rows.audience_workspace
    if server is None or server.platform != "discord" or rows.mode == "shadow":
        return stored
    facts = rows.facts
    if "facts" not in rows.read or facts is None:
        return "facts"
    usable = facts_usable(facts.complete, facts.fresh_until, facts.now)
    rooms: Mapping[str, bool] = facts.rooms if usable else {}
    rules = {room: _INSIDE_RULE if narrow else OPEN_RULE for room, narrow in rooms.items()}
    return attach_automatic_rules(stored, rules, unknown_narrow=True, facts_missing=not usable)


PolicyFetch = Callable[[PolicyRows, PolicyNeed], Awaitable[PolicyRows]]
"""Reads one row the decision needs and returns the rows with it (`PolicyRows.read`)."""


async def decide_policy(
    tenant_id: TenantId,
    rows: PolicyRows,
    fetch: PolicyFetch,
    decide: Callable[[PolicyRows], Decided] = policy_from_rows,
) -> tuple[TenantAccessPolicy, PolicyRows]:
    """The policy `decide` builds from `rows` (by default the whole policy; `stored_policy`
    for the stored policy alone), reading each row it needs through `fetch`, and the rows it
    was built from. Every reader of the policy decides it here, so a
    row read another way still gives the same policy. A stored row that cannot be used raises
    `AccessPolicyUnreadable`: callers refuse, never assume open."""
    for _ in range(len(get_args(PolicyNeed)) + 1):
        decided = decide(rows)
        if isinstance(decided, TenantAccessPolicy):
            return decided, rows
        if isinstance(decided, Unreadable):
            raise AccessPolicyUnreadable(tenant_id=tenant_id, detail=decided.detail) from (
                decided.cause
            )
        if decided in rows.read:
            raise RuntimeError(f"the access policy asked again for its {decided} row")
        rows = await fetch(rows, decided)
    raise RuntimeError("the access policy asked for more rows than it reads")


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
