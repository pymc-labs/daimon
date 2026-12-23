"""Setting a channel's rule or an agent's, shared by the tool, the panels and the CLI.

A channel's rule says whose turns read it and who posts there; an agent's says
where it runs (`daimon.core.access_policy`). Readers ``own`` keeps a channel
to its own agents: agents whose rule names it alone. Setting it makes the
channel's default agent its own, when that agent is not built in, has no rule
naming another channel and answers nowhere else (`daimon.core.agent_reach`,
every name it carries). Otherwise the request is refused with a reason, unless
a copy is asked for: then `copy_from` (default: whoever answers there now) is
copied (`daimon.core.agent_fork`) under a name taken from the channel and set
as its default. Moving readers off ``own`` keeps its agents' rules unless
`release_agents` drops them. Server admins and operators only
(`authorize(SET_CHANNEL_RULE)`, `SET_AGENT_RULE`), each in one write under
the policy lock.
"""

from __future__ import annotations

import asyncio
import re
import uuid
from collections.abc import Awaitable, Callable, Collection, Mapping, Sequence
from dataclasses import dataclass, replace
from typing import Literal, Protocol

import structlog
from anthropic import AsyncAnthropic
from daimon.core.access_policy import ChannelReaders, ChannelWriters, TenantAccessPolicy
from daimon.core.agent_fork import fork_agent, fork_host_agent
from daimon.core.agent_ownership import agent_name_lock, agent_records_in_transaction
from daimon.core.agent_pins import agent_aliases, agent_pin_names
from daimon.core.agent_reach import load_agent_reach
from daimon.core.authz import Action, AgentRef, Decision, Place, Subject, authorize
from daimon.core.channel_environments import (
    LIMITED_OPEN_NETWORK_WARNING,
    limited_readers_network_warning,
)
from daimon.core.defaults.ma_index import find_agent_by_daimon_tag, list_agents_by_tenant
from daimon.core.defaults.metadata import (
    MA_METADATA_KEY_CHANNEL_COPY,
    MA_METADATA_KEY_MANAGED,
    MA_METADATA_KEY_NAME,
    reader_name_source,
)
from daimon.core.errors import DaimonError, StaleChannelValue
from daimon.core.mux_backend import resource_scope
from daimon.core.mux_compat import archive_agent
from daimon.core.neutral_resources import NeutralResourceHost
from daimon.core.permissions import (
    SEALED_REFUSAL,
    WEB_PLACE_ID,
    AgentRule,
    ChannelRule,
    RuleRefused,
    agent_permissions,
    channel_rule,
    check_channel_rule,
    runs_only_in,
    sealed_outside,
    with_agent_rule,
    with_category_rule,
    with_channel_rule,
)
from daimon.core.scope import ChannelConfigRow, ChannelScopeRef, DeploymentDefault, pick_agent
from daimon.core.stores.access_policy import (
    load_access_policy,
    lock_access_policy,
    lock_policy_writes_exclusive,
    lock_policy_writes_exclusive_retrying,
    policy_write_transaction,
    set_access_policy,
)
from daimon.core.stores.channel_changes import WriteHook, record_change, write_channel_default
from daimon.core.stores.domain import ChangeSurface
from daimon.core.stores.scoped_config_read import get_scope, list_propagations_for_tenant
from mux.errors import ScopeViolation
from pydantic import JsonValue, ValidationError
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker


class _PolicyAgent(Protocol):
    @property
    def id(self) -> str: ...
    @property
    def name(self) -> str: ...
    @property
    def metadata(self) -> Mapping[str, str]: ...


_log = structlog.get_logger(__name__)

RuleRefusal = Literal[
    "admin_required",
    "sealed_channel",
    "invalid",
    "own_on_both",
    "keeps_own_agents",
    "no_channel_agent",
    "managed_channel_agent",
    "shared_channel_agent",
    "shared_ruled_agent",
    "agent_runs_elsewhere",
    "agent_not_found",
    "agent_has_home",
    "own_channel_alone",
]

READERS_LABELS: Mapping[ChannelReaders, str] = {
    "any": "Anyone",
    "inside": "Only this channel",
    "own": "Only its own agents",
}
"""How the panels name each readers value."""
WRITERS_LABELS: Mapping[ChannelWriters, str] = {
    "any": "Anyone",
    "own": "Only its own agents",
    "none": "Nobody",
}
"""How the panels name each writers value."""


def as_readers(value: object) -> ChannelReaders | None:
    """`value` as a readers choice; None when it isn't one. Pure."""
    for readers in READERS_LABELS:
        if value == readers:
            return readers
    return None


def as_writers(value: object) -> ChannelWriters | None:
    """`value` as a writers choice; None when it isn't one. Pure."""
    for writers in WRITERS_LABELS:
        if value == writers:
            return writers
    return None


def describe_rule(rule: ChannelRule) -> str:
    """Plain name and explanation of a channel rule."""
    if rule.writers == "none":
        return "No replies: agents can't post here."
    if rule.readers == "own":
        return "Own agents only: only this channel's agents read and post here."
    if rule.readers == "inside":
        return "Private: agents read it only while answering here."
    return "Open: this channel adds no limits."


def _join_agents(agents: tuple[str, ...]) -> str:
    if len(agents) == 1:
        return agents[0]
    return f"{', '.join(agents[:-1])} and {agents[-1]}"


def render_rule_refusal(
    reason: RuleRefusal, *, agent_name: str | None, channel_id: str | None = None
) -> str:
    name = agent_name or "the agent answering here"
    match reason:
        case "admin_required":
            return "Only an admin can change channel and agent rules."
        case "sealed_channel":
            return SEALED_REFUSAL
        case "invalid":
            return "That rule can't be set there."
        case "own_on_both":
            return (
                "Own agents only needs this channel's agents to read and post here. "
                "No replies lets no agent post here."
            )
        case "keeps_own_agents":
            return (
                "Own agents only keeps this channel's agents here. Change to Private or Open first."
            )
        case "no_channel_agent":
            return (
                "Own agents only needs a default agent for this channel. "
                "Ask for a copy of the agent answering here."
            )
        case "managed_channel_agent":
            return (
                f"{name} is built in, so it can't be used for Own agents only. "
                f"Ask for a copy of {name}."
            )
        case "shared_channel_agent":
            return (
                f"{name} also answers outside this channel, so it can't be used for "
                f"Own agents only. Ask for a copy of {name}."
            )
        case "shared_ruled_agent":
            # An agent with a rule can't be copied (`authorize(FORK)`), so no copy is offered.
            return (
                f"{name} also answers outside this channel, so it can't be used for "
                "Own agents only. An agent with a rule can't be copied. "
                "Stop it answering elsewhere first."
            )
        case "agent_runs_elsewhere":
            return (
                f"{name}'s rule names other channels, so it can't be used for Own agents only. "
                "An agent with a rule can't be copied. Change its rule first."
            )
        case "agent_not_found":
            return f"There is no agent named {name}."
        case "agent_has_home":
            return (
                f"{name} is an agent of {channel_id}, which is set to Own agents only. "
                "Change that channel's readers first, releasing its agents."
            )
        case "own_channel_alone":
            return f"{channel_id} is set to Own agents only, so an agent rule names it alone."


class ChannelRuleRefused(DaimonError):
    """A rule change was refused; the message is person-facing."""

    def __init__(
        self,
        reason: RuleRefusal,
        *,
        agent_name: str | None = None,
        channel_id: str | None = None,
        message: str | None = None,
    ) -> None:
        super().__init__(
            message or render_rule_refusal(reason, agent_name=agent_name, channel_id=channel_id)
        )
        self.reason: RuleRefusal = reason


def _settings_refusal(decision: Decision) -> ChannelRuleRefused:
    """Why `authorize` refused a rule change: an admin is needed, or it must come from inside."""
    return ChannelRuleRefused(
        "sealed_channel" if decision.reason == "sealed_channel" else "admin_required"
    )


@dataclass(frozen=True)
class RuleChange:
    """What `set_channel_rule` did."""

    channel_id: str
    before: ChannelRule
    rule: ChannelRule
    changed: bool
    agent_name: str | None = None
    """The agent made the channel's own by this change."""
    copied_from: str | None = None
    released: tuple[str, ...] = ()
    """Agents whose rule named this channel alone, dropped by this change."""
    kept: tuple[str, ...] = ()
    """Agents whose rule still names this channel alone, now it isn't kept to them."""
    dropped_skills: tuple[str, ...] = ()
    """Skills left off the copy: another agent's, or the source's own that failed to copy."""
    network_warning: str | None = None
    """Readers were limited while the channel's own environment has an unconfirmed open network."""

    @property
    def notes(self) -> tuple[str, ...]:
        """What the change means, sentence by sentence, for the person who made it."""
        notes = [describe_rule(self.rule)]
        if self.copied_from is not None:
            notes.append(f"Made {self.agent_name}, a copy of {self.copied_from}, for this channel.")
        elif self.agent_name is not None:
            notes.append(f"{self.agent_name} now works only in {self.channel_id}.")
        if self.dropped_skills:
            notes.append(f"Skills not copied: {', '.join(self.dropped_skills)}.")
        if self.kept:
            agents = _join_agents(self.kept)
            show = "show" if len(self.kept) > 1 else "shows"
            work = "work" if len(self.kept) > 1 else "works"
            notes.append(
                f"{agents} {show} in other channels again, but still {work} only here. "
                "Release them to work elsewhere; their memory goes with them."
            )
        if self.released:
            agents = _join_agents(self.released)
            notes.append(f"{agents} can now work in other channels, with their memory.")
        if self.network_warning is not None:
            notes.append(self.network_warning)
        return tuple(notes)


@dataclass(frozen=True)
class ChannelRuleStatus:
    """A channel's rule and the agents kept to it, as the panels show them."""

    rule: ChannelRule
    agents: tuple[str, ...]
    """Agents whose rule names this channel alone."""

    @property
    def line(self) -> str:
        agents = ", ".join(self.agents) or "none"
        return (
            f"Who can read it: {READERS_LABELS[self.rule.readers]}\n\n"
            f"Who can post: {WRITERS_LABELS[self.rule.writers]}\n\n"
            f"Agents kept here: {agents}"
        )


def channel_rule_status(policy: TenantAccessPolicy, channel_id: str) -> ChannelRuleStatus:
    """`channel_id`'s rule now. Pure."""
    return ChannelRuleStatus(channel_rule(policy, channel_id), runs_only_in(policy, channel_id))


def resolve_rule(
    current: ChannelRule, *, readers: ChannelReaders | None, writers: ChannelWriters | None
) -> ChannelRule:
    """The rule asked for; a None keeps that side, or follows the other to and from own.

    Raise `ChannelRuleRefused("own_on_both")` for a pair no rule takes. Pure.
    """
    if readers is None:
        readers = "own" if writers == "own" else current.readers
    if writers is None:
        writers = "none" if current.writers == "none" else "own" if readers == "own" else "any"
    try:
        return ChannelRule(
            readers=readers,
            writers=writers,
            approvals=current.approvals,
            approvals_set_by=current.approvals_set_by,
        )
    except ValidationError:
        raise ChannelRuleRefused("own_on_both") from None


def copy_name(
    channel_label: str | None,
    channel_id: str,
    *,
    taken: Collection[str],
    ruled: Collection[str] = (),
) -> str:
    """A new agent name from the channel's name, unique among `taken` and `ruled`. Pure.

    `taken` are live agents' names; `ruled` are names with an agent rule, which
    may outlive their agent (one archived before its rule was dropped with it)
    and would otherwise be inherited by the copy. A live agent's reader variant
    name (`reader_name_source`) is skipped like a taken one.
    """
    slug = re.sub(r"[^a-z0-9]+", "-", (channel_label or "").lower()).strip("-")[:40].strip("-")
    # A Teams id (`19:<id>@thread.tacv2`) ends in its domain and holds ":", so
    # the tail comes from its id part, letters and digits only.
    tail = re.sub(r"[^a-z0-9]", "", channel_id.partition("@")[0].lower())[-6:]
    base = slug or f"channel-{tail}"
    name, suffix = base, 2
    while name in taken or name in ruled or reader_name_source(name, taken) is not None:
        name, suffix = f"{base}-{suffix}", suffix + 1
    return name


def keep_to_own(
    policy: TenantAccessPolicy, *, channel_id: str, rule: ChannelRule, agent_name: str
) -> TenantAccessPolicy:
    """`policy` with `rule` (readers own) on the channel and `agent_name` its own agent. Pure."""
    policy = with_channel_rule(policy, channel_id, rule)
    return with_agent_rule(
        policy,
        agent_name,
        policy.agent_rules.get(agent_name, AgentRule()).model_copy(
            update={"runs_in": (channel_id,)}
        ),
    )


def release_agents_of(
    policy: TenantAccessPolicy, channel_id: str
) -> tuple[TenantAccessPolicy, tuple[str, ...]]:
    """`policy` without the rule of every agent it runs in `channel_id` alone, and their names."""
    names = runs_only_in(policy, channel_id)
    for name in names:
        policy = with_agent_rule(
            policy, name, policy.agent_rules[name].model_copy(update={"runs_in": None})
        )
    return policy, names


async def _own_agent_refusal(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    platform: str,
    channel_id: str,
    policy: TenantAccessPolicy,
    default: DeploymentDefault,
    name: str,
    agent: _PolicyAgent,
    replacing_rule: bool = False,
) -> RuleRefusal | None:
    """Why `agent` can't be `channel_id`'s own agent; None when it can.

    `replacing_rule`: its own rule is being replaced, so only where it answers counts.
    """
    if agent.metadata.get(MA_METADATA_KEY_MANAGED) == "true":
        return "managed_channel_agent"
    names = tuple(n for n in (name, *agent_pin_names(agent.name, agent.metadata)) if n)
    rules = () if replacing_rule else agent_permissions(policy, names).runs_in
    if any(rule - {channel_id, WEB_PLACE_ID} for rule in rules):
        return "agent_runs_elsewhere"
    reach = await load_agent_reach(
        session,
        tenant_id=tenant_id,
        platform=platform,
        agent_names=names,
        ma_agent_id=agent.id,
        default=default,
    )
    if not reach.stays_inside({channel_id}):
        return "shared_ruled_agent" if rules else "shared_channel_agent"
    return None


@dataclass(frozen=True)
class _ChannelAgent:
    name: str | None
    """The agent set as the channel's default, if any."""
    answering: str | None
    """The agent answering in the channel now, by the cascade."""
    refusal: RuleRefusal | None


async def _channel_agent(
    anthropic: AsyncAnthropic,
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    platform: str,
    channel_id: str,
    policy: TenantAccessPolicy,
    default: DeploymentDefault,
    known: Mapping[str, _PolicyAgent | None],
    resource_host: NeutralResourceHost | None = None,
    records: async_sessionmaker[AsyncSession] | None = None,
) -> _ChannelAgent:
    """The channel's default agent and why it can't be the channel's own, if it can't.

    `known` holds agents already looked up by name (`_lookup_channel_agent`),
    so a caller holding the policy lock needn't wait on the network for them.
    """
    tenant, channels = await list_propagations_for_tenant(session, tenant_id=tenant_id)
    row = next((row for row in channels if row.channel_id == channel_id), None)
    name = row.agent_name if row is not None and row.mode == "agent" else None
    answering = pick_agent(row, tenant, default)[0]
    if name is None:
        return _ChannelAgent(None, answering, "no_channel_agent")
    agent = (
        known[name]
        if name in known
        else await resource_host.find(name)
        if resource_host is not None
        else await find_agent_by_daimon_tag(
            anthropic, tenant_id=tenant_id, name=name, records=records
        )
    )
    if agent is None:
        return _ChannelAgent(name, answering, "no_channel_agent")
    refusal = await _own_agent_refusal(
        session,
        tenant_id=tenant_id,
        platform=platform,
        channel_id=channel_id,
        policy=policy,
        default=default,
        name=name,
        agent=agent,
    )
    return _ChannelAgent(name, answering, refusal)


async def _lookup_channel_agent(
    anthropic: AsyncAnthropic,
    sessionmaker: async_sessionmaker[AsyncSession],
    *,
    tenant_id: uuid.UUID,
    channel_id: str,
    resource_host: NeutralResourceHost | None = None,
) -> dict[str, _PolicyAgent | None]:
    """The channel's default agent looked up by name before the policy lock is taken.

    The lookup leaves the process; doing it first keeps a pooled connection
    from holding the lock while it waits. The locked read uses it only if the
    channel's agent is still the one looked up here.
    """
    async with sessionmaker() as session:
        _, channels = await list_propagations_for_tenant(session, tenant_id=tenant_id)
    row = next((row for row in channels if row.channel_id == channel_id), None)
    if row is None or row.mode != "agent" or row.agent_name is None:
        return {}
    return {
        row.agent_name: await resource_host.find(row.agent_name)
        if resource_host is not None
        else await find_agent_by_daimon_tag(
            anthropic, tenant_id=tenant_id, name=row.agent_name, records=sessionmaker
        )
    }


@dataclass(frozen=True)
class _Ask:
    channel_id: str
    readers: ChannelReaders | None
    writers: ChannelWriters | None
    release_agents: bool
    subject: Subject
    actor_account_id: uuid.UUID | None = None
    surface: ChangeSurface = "chat"
    expected: ChannelRule | None = None
    on_write: WriteHook | None = None


async def _write_rule(
    anthropic: AsyncAnthropic,
    session: AsyncSession,
    ask: _Ask,
    *,
    tenant_id: uuid.UUID,
    platform: str,
    default: DeploymentDefault,
    known: Mapping[str, _PolicyAgent | None],
    resource_host: NeutralResourceHost | None = None,
    records: async_sessionmaker[AsyncSession] | None = None,
) -> tuple[RuleChange, _ChannelAgent | None]:
    """Under the policy lock: write the rule, or say why the channel's agent can't be its own."""
    await lock_policy_writes_exclusive(session, tenant_id=tenant_id)
    await lock_access_policy(session, tenant_id=tenant_id)
    policy = await load_access_policy(session, tenant_id=tenant_id)
    decision = authorize(
        policy,
        subject=ask.subject,
        action=Action.SET_CHANNEL_RULE,
        place=Place(channel_id=ask.channel_id),
    )
    if not decision:
        raise _settings_refusal(decision)
    before = channel_rule(policy, ask.channel_id)
    if ask.expected is not None and ask.expected != before:
        raise StaleChannelValue("access", rule_json(before))
    rule = resolve_rule(before, readers=ask.readers, writers=ask.writers)
    try:
        check_channel_rule(ask.channel_id, rule)
    except RuleRefused as exc:
        raise ChannelRuleRefused("invalid", message=f"{exc}.") from None
    if ask.release_agents and rule.readers == "own":
        raise ChannelRuleRefused("keeps_own_agents")
    found = None
    released: tuple[str, ...] = ()
    if rule.readers == "own" and before.readers != "own":
        found = await _channel_agent(
            anthropic,
            session,
            tenant_id=tenant_id,
            platform=platform,
            channel_id=ask.channel_id,
            policy=policy,
            default=default,
            known=known,
            resource_host=resource_host,
            records=records,
        )
        if found.refusal is not None or found.name is None:
            return RuleChange(ask.channel_id, before, before, False), found
        updated = keep_to_own(policy, channel_id=ask.channel_id, rule=rule, agent_name=found.name)
    else:
        updated = with_channel_rule(policy, ask.channel_id, rule)
        if ask.release_agents:
            updated, released = release_agents_of(updated, ask.channel_id)
    if updated != policy:
        await set_access_policy(session, tenant_id=tenant_id, policy=updated)
        await _record_rule_change(
            session,
            ask,
            tenant_id=tenant_id,
            platform=platform,
            before=policy,
            after=updated,
        )
        if ask.on_write is not None:
            await ask.on_write(session)
    change = RuleChange(
        ask.channel_id,
        before,
        rule,
        updated != policy,
        agent_name=found.name if found is not None else None,
        released=released,
        kept=runs_only_in(updated, ask.channel_id)
        if before.readers == "own" and rule.readers != "own"
        else (),
    )
    return change, found


def rule_json(rule: ChannelRule) -> dict[str, JsonValue]:
    """A rule as a change record and the web carry it. Pure."""
    return {"readers": rule.readers, "writers": rule.writers}


def _kept_by_channel(
    before: TenantAccessPolicy, after: TenantAccessPolicy, channel_ids: Collection[str]
) -> dict[str, tuple[tuple[str, ...], tuple[str, ...]]]:
    """Each of `channel_ids` whose kept agents differ, with the lists before and after."""
    changed: dict[str, tuple[tuple[str, ...], tuple[str, ...]]] = {}
    for channel_id in sorted(set(channel_ids) - {WEB_PLACE_ID}):
        was, now = sorted(runs_only_in(before, channel_id)), sorted(runs_only_in(after, channel_id))
        if was != now:
            changed[channel_id] = (tuple(was), tuple(now))
    return changed


async def record_kept_changes(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    platform: str,
    before: TenantAccessPolicy,
    after: TenantAccessPolicy,
    channel_ids: Collection[str],
    actor_account_id: uuid.UUID | None,
    surface: ChangeSurface,
) -> None:
    """Record a kept-agents change on each of `channel_ids` whose list differs."""
    for channel_id, (was, now) in _kept_by_channel(before, after, channel_ids).items():
        await record_change(
            session,
            tenant_id=tenant_id,
            platform=platform,
            channel_id=channel_id,
            setting="kept_agents",
            before=list(was),
            after=list(now),
            actor_account_id=actor_account_id,
            surface=surface,
        )


async def _record_rule_change(
    session: AsyncSession,
    ask: _Ask,
    *,
    tenant_id: uuid.UUID,
    platform: str,
    before: TenantAccessPolicy,
    after: TenantAccessPolicy,
) -> None:
    await record_change(
        session,
        tenant_id=tenant_id,
        platform=platform,
        channel_id=ask.channel_id,
        setting="access",
        before=rule_json(channel_rule(before, ask.channel_id)),
        after=rule_json(channel_rule(after, ask.channel_id)),
        actor_account_id=ask.actor_account_id,
        surface=ask.surface,
    )
    await record_kept_changes(
        session,
        tenant_id=tenant_id,
        platform=platform,
        before=before,
        after=after,
        channel_ids=(ask.channel_id,),
        actor_account_id=ask.actor_account_id,
        surface=ask.surface,
    )


async def _archive_unused_copy(
    anthropic: AsyncAnthropic,
    sessionmaker: async_sessionmaker[AsyncSession],
    *,
    tenant_id: uuid.UUID,
    channel_id: str,
    name: str,
    agent_id: str,
    resource_host: NeutralResourceHost | None = None,
    named_impossible: bool = False,
) -> bool:
    """Archive a copy whose write failed, unless the channel may point at it; True when
    it was archived.

    A commit can fail after the database applied it, so the channel is read
    again first; a copy it names, or one when that read fails, is kept and
    logged. With `named_impossible` (the copy failed before the channel could name it)
    the read is skipped and it is always archived. A failed archive is logged at
    error: the caller re-raises the write's own error, or says the copy may remain.
    """
    log_fields = {"tenant_id": str(tenant_id), "channel_id": channel_id, "agent_id": agent_id}
    if not named_impossible:
        try:
            async with sessionmaker() as session:
                scope = await get_scope(
                    session, scope=ChannelScopeRef(tenant_id=tenant_id, channel_id=channel_id)
                )
        except (SQLAlchemyError, OSError):
            _log.warning(
                "channel_rules.copy_kept", reason="unreadable", exc_info=True, **log_fields
            )
            return False
        if isinstance(scope, ChannelConfigRow) and scope.agent_name == name:
            _log.warning("channel_rules.copy_kept", reason="channel_points_at_it", **log_fields)
            return False
    try:
        if resource_host is None:
            await archive_agent(
                anthropic,
                agent_id,
                scope=resource_scope(tenant_id=str(tenant_id)),
                records=sessionmaker,
            )
        else:
            made = await resource_host.find(name)
            if made is None or made.id != agent_id:
                return False
            await resource_host.retire(made.revision.catalog_id)
    except Exception:
        # Any failure (not only the provider's): the caller says the copy may remain,
        # never lets a raw error reach the person.
        _log.error("channel_rules.copy_archive_failed", exc_info=True, **log_fields)
        return False
    return True


async def _despite_cancellation[T](work: Awaitable[T]) -> T:
    """Run `work` to the end even if this task is cancelled meanwhile, then let that
    cancellation go on. An anyio scope (the MCP server's) re-cancels every await, so
    the wait is shielded from it; a native one-shot `task.cancel()` is absorbed by
    `asyncio.shield` and re-raised once `work` is done. One wait, no loop per tick."""
    import anyio

    task = asyncio.ensure_future(work)
    cancelled: asyncio.CancelledError | None = None
    with anyio.CancelScope(shield=True):
        try:
            await asyncio.shield(task)
        except asyncio.CancelledError as exc:
            if task.cancelled():
                raise
            cancelled = exc
            await asyncio.wait({task})
    if cancelled is not None:
        raise cancelled
    return task.result()


async def _with_network_warning(
    anthropic: AsyncAnthropic,
    sessionmaker: async_sessionmaker[AsyncSession],
    change: RuleChange,
    *,
    tenant_id: uuid.UUID,
    default: DeploymentDefault,
    resource_host: NeutralResourceHost | None = None,
) -> RuleChange:
    if change.before.readers != "any" or change.rule.readers == "any":
        return change
    if resource_host is not None:
        # No native network-policy certification is claimed by this resource
        # edge. Preserve the conservative warning without an Anthropic lookup.
        return replace(change, network_warning=LIMITED_OPEN_NETWORK_WARNING)
    async with sessionmaker() as session:
        warning = await limited_readers_network_warning(
            session,
            anthropic,
            tenant_id=tenant_id,
            channel_id=change.channel_id,
            default=default,
            records=sessionmaker,
        )
    return replace(change, network_warning=warning)


async def set_channel_rule(
    anthropic: AsyncAnthropic,
    sessionmaker: async_sessionmaker[AsyncSession],
    *,
    tenant_id: uuid.UUID,
    platform: str,
    channel_id: str,
    readers: ChannelReaders | None = None,
    writers: ChannelWriters | None = None,
    subject: Subject,
    default: DeploymentDefault,
    actor_account_id: uuid.UUID | None = None,
    copy: bool = False,
    copy_from: str | None = None,
    channel_label: str | None = None,
    public_url: str | None = None,
    release_agents: bool = False,
    resource_host: NeutralResourceHost | None = None,
    start_copy: Callable[[str, str, str, str], Awaitable[None]] | None = None,
    surface: ChangeSurface = "chat",
    expected_rule: ChannelRule | None = None,
    on_write: WriteHook | None = None,
) -> RuleChange:
    """Set `channel_id`'s rule; raise `ChannelRuleRefused` if refused. None keeps a side.

    `expected_rule`, when given, is the rule the caller read: if the channel's rule
    differs under the lock, `StaleChannelValue` is raised and nothing is written. The
    change, and any agents it keeps or releases, is recorded as made on `surface`;
    `on_write` then runs in the same transaction.

    `start_copy(source_name, source_ma_agent_id, copy_name, copy_ma_agent_id)` starts
    a copy of an agent on another provider there too (the MCP layer's switch path,
    which owns the source capture). Without it, such an agent isn't copied at all: a
    copy would answer on Claude.

    A copy is made only when `copy` is set, readers become own and the
    channel has no agent that may be its own, so repeating a request never
    copies twice; `subject` is who asks for it (`authorize(FORK)`). A copy
    the locked re-check refuses, or one whose write fails, is archived unless
    the channel names it (`_archive_unused_copy`).
    """
    if resource_host is not None and (
        # A native host acts for exactly one account; the caller must name it,
        # so a host for another account in this tenant can never be accepted.
        actor_account_id is None
        or resource_host.scope.tenant_id != str(tenant_id)
        or resource_host.scope.account_id != str(actor_account_id)
    ):
        raise ScopeViolation(channel_id, "channel has a foreign resource host or actor")
    ask = _Ask(
        channel_id,
        readers,
        writers,
        release_agents,
        subject,
        actor_account_id=actor_account_id,
        surface=surface,
        expected=expected_rule,
        on_write=on_write,
    )
    wants_own = readers == "own" or (readers is None and writers == "own")
    known = (
        await _lookup_channel_agent(
            anthropic,
            sessionmaker,
            tenant_id=tenant_id,
            channel_id=channel_id,
            resource_host=resource_host,
        )
        if wants_own
        else {}
    )
    async with policy_write_transaction(sessionmaker, tenant_id=tenant_id) as session:
        change, found = await _write_rule(
            anthropic,
            session,
            ask,
            tenant_id=tenant_id,
            platform=platform,
            default=default,
            known=known,
            resource_host=resource_host,
            records=sessionmaker,
        )
    if found is None or found.refusal is None:
        return await _with_network_warning(
            anthropic,
            sessionmaker,
            change,
            tenant_id=tenant_id,
            default=default,
            resource_host=resource_host,
        )
    source = copy_from or found.answering
    if not copy or source is None:
        raise ChannelRuleRefused(found.refusal, agent_name=found.name or source)
    async with sessionmaker() as session:
        ruled = (await load_access_policy(session, tenant_id=tenant_id)).agent_rules.keys()
    if resource_host is None:
        taken = {
            agent.metadata.get(MA_METADATA_KEY_NAME) or agent.name
            for agent in await list_agents_by_tenant(
                anthropic, tenant_id=tenant_id, records=sessionmaker
            )
        }
    else:
        taken = {
            (row.agent.spec.metadata or {}).get(MA_METADATA_KEY_NAME) or row.agent.spec.name
            for row in await resource_host.agents()
        }
    new_name = copy_name(channel_label, channel_id, taken=taken, ruled=ruled)
    source_agent: _PolicyAgent | None = None
    async with agent_name_lock(sessionmaker, tenant_id=tenant_id, name=new_name):
        if resource_host is None:
            # The agent looked up before the lock (`known`) when it's there.
            source_agent = known.get(source) or await find_agent_by_daimon_tag(
                anthropic, tenant_id=tenant_id, name=source, records=sessionmaker
            )
            if start_copy is None:
                if source_agent is None:
                    # Gone or renamed since it was named here: refuse rather than copy an
                    # agent whose provider was never read.
                    raise DaimonError(
                        f"I couldn't find {source} just now, so nothing was copied. Try again "
                        "in a moment. Nothing was changed."
                    )
                await _refuse_a_copy_off_claude(
                    sessionmaker, tenant_id=tenant_id, source_name=source, source_agent=source_agent
                )
            made = await fork_agent(
                anthropic,
                sessionmaker,
                tenant_id=tenant_id,
                source_name=source,
                new_name=new_name,
                public_url=public_url,
                subject=subject,
                default_agent_name=default.agent_name,
                extra_metadata={MA_METADATA_KEY_CHANNEL_COPY: channel_id},
                # The channel's copy stands in for the same agent: same owner.
                owner="source",
            )
        else:
            made = await fork_host_agent(
                resource_host,
                sessionmaker,
                source_name=source,
                new_name=new_name,
                public_url=public_url,
                subject=subject,
                default_agent_name=default.agent_name,
                extra_metadata={MA_METADATA_KEY_CHANNEL_COPY: channel_id},
            )

        start_failed = False
        try:
            if start_copy is not None and resource_host is None:
                # Before the channel names it: a copy that can't start on its source's
                # provider is archived below with any other refused copy.
                start_failed = True
                if source_agent is None:
                    raise DaimonError(
                        f"I couldn't read {source}'s model provider, so its copy wasn't kept. "
                        "Try again in a moment."
                    )
                await start_copy(source, source_agent.id, new_name, made.agent.id)
                start_failed = False
            async with policy_write_transaction(sessionmaker, tenant_id=tenant_id) as session:
                await lock_policy_writes_exclusive(session, tenant_id=tenant_id)
                await lock_access_policy(session, tenant_id=tenant_id)
                await write_channel_default(
                    session,
                    tenant_id=tenant_id,
                    platform=platform,
                    channel_id=channel_id,
                    agent_name=new_name,
                    actor_account_id=actor_account_id,
                    surface=surface,
                    set_by_admin=subject.is_admin and not subject.via_agent_key,
                )
                # The copy is the channel's default now; the rule is checked against the
                # rule the caller read, which this transaction has not changed.
                change, found = await _write_rule(
                    anthropic,
                    session,
                    ask,
                    tenant_id=tenant_id,
                    platform=platform,
                    default=default,
                    known={new_name: made.agent},
                    resource_host=resource_host,
                    records=sessionmaker,
                )
                if found is not None and found.refusal is not None:
                    raise ChannelRuleRefused(found.refusal, agent_name=new_name)
        except BaseException as exc:
            # Re-raised: a copy no channel got, refused or not, must not linger; nor may a
            # cancellation stop its removal (`_despite_cancellation`).
            removed = await _despite_cancellation(
                _archive_unused_copy(
                    anthropic,
                    sessionmaker,
                    tenant_id=tenant_id,
                    channel_id=channel_id,
                    name=new_name,
                    agent_id=made.agent.id,
                    resource_host=resource_host,
                    # The channel is named only after the start, so it can't name this one.
                    named_impossible=start_failed,
                )
            )
            if start_failed and not removed and isinstance(exc, Exception):
                raise DaimonError(
                    f"{new_name} couldn't start on its source's model provider, and removing "
                    "it failed too, so it may still exist on Claude. Ask an admin to archive "
                    f"{new_name}."
                ) from exc
            raise
    change = replace(change, copied_from=source, dropped_skills=made.dropped_skills)
    return await _with_network_warning(
        anthropic,
        sessionmaker,
        change,
        tenant_id=tenant_id,
        default=default,
        resource_host=resource_host,
    )


async def _refuse_a_copy_off_claude(
    sessionmaker: async_sessionmaker[AsyncSession],
    *,
    tenant_id: uuid.UUID,
    source_name: str,
    source_agent: _PolicyAgent,
) -> None:
    """A setup panel or the CLI can't start a copy on another provider (that needs the
    chat path's source capture), so it refuses before copying an agent on GPT or
    Gemini rather than make one that answers on Claude."""
    from daimon.core.errors import UserFacingError
    from daimon.core.ma_identity import derive_agent_uuid
    from daimon.core.stores import agent_backends
    from daimon.core.turn.notices import provider_name
    from mux.contracts.config import DEFAULT_BACKEND

    source = source_agent
    async with sessionmaker() as session:
        revision = await agent_backends.current(
            session, tenant_id, derive_agent_uuid(tenant_id=tenant_id, ma_agent_id=source.id)
        )
    backend = revision.backend if revision is not None else None
    if backend is not None and backend != DEFAULT_BACKEND:
        raise UserFacingError(
            f"{source_name} runs on {provider_name(backend)}, so this channel's own copy of it "
            "has to be made by asking Daimon in chat, where the copy starts on "
            f"{provider_name(backend)} too. Nothing was changed."
        )


async def set_category_rule(
    sessionmaker: async_sessionmaker[AsyncSession],
    *,
    tenant_id: uuid.UUID,
    category_id: str,
    writers: ChannelWriters,
    subject: Subject,
) -> bool:
    """Set a Discord category's writers (``none`` or ``any``); True when it changed."""
    async with policy_write_transaction(sessionmaker, tenant_id=tenant_id) as session:
        await lock_access_policy(session, tenant_id=tenant_id)
        policy = await load_access_policy(session, tenant_id=tenant_id)
        if not authorize(policy, subject=subject, action=Action.SET_CHANNEL_RULE):
            raise ChannelRuleRefused("admin_required")
        try:
            if writers == "own":  # readers own only: a category takes writers none alone
                raise RuleRefused("a category only takes writers none")
            updated = with_category_rule(policy, category_id, ChannelRule(writers=writers))
        except RuleRefused as exc:
            raise ChannelRuleRefused("invalid", message=f"{exc}.") from None
        if updated != policy:
            await set_access_policy(session, tenant_id=tenant_id, policy=updated)
    return updated != policy


@dataclass(frozen=True)
class AgentRuleChange:
    """What `set_agent_rule` did."""

    agent_name: str
    runs_in: tuple[str, ...] | None
    changed: bool
    answers_outside: bool = False
    """It is still set to answer outside its new rule, where every turn is refused."""
    agent_id: str | None = None
    """The live agent the rule is for, when there is one."""

    @property
    def notes(self) -> tuple[str, ...]:
        if self.runs_in is None:
            notes = [f"{self.agent_name}'s rule is cleared: it runs wherever it is set to answer."]
        elif not self.runs_in:
            notes = [f"{self.agent_name} runs nowhere."]
        else:
            notes = [f"{self.agent_name} runs only in {', '.join(self.runs_in)}."]
        if self.answers_outside:
            notes.append(
                "It is still the default outside them, where it now won't answer; "
                "change those defaults too."
            )
        return tuple(notes)


async def set_agent_rule(
    anthropic: AsyncAnthropic,
    sessionmaker: async_sessionmaker[AsyncSession],
    *,
    tenant_id: uuid.UUID,
    platform: str,
    agent_name: str,
    runs_in: Sequence[str] | None,
    subject: Subject,
    default: DeploymentDefault,
    actor_account_id: uuid.UUID | None = None,
    surface: ChangeSurface = "chat",
    expected_kept: tuple[str, Sequence[str]] | None = None,
    on_write: WriteHook | None = None,
) -> AgentRuleChange:
    """Set where `agent_name` runs (None: wherever it is set to answer).

    `expected_kept` is `(channel_id, agents kept there)` as the caller read them: if
    they differ under the lock, `StaleChannelValue` is raised and nothing is written.
    Each channel whose kept agents change is recorded as changed on `surface`, and
    `on_write` runs in the same transaction.

    The rule replaces any on the agent's other names. A channel's own agent
    keeps its rule until that channel's readers change; a rule naming a
    channel only its own agents read names it alone, and makes the agent one
    of its own only if it could be (`_own_agent_refusal`). None also clears
    the rule an archived agent left behind, but only when no live agent
    answers to `agent_name` under any name a rule applies to (`agent_aliases`:
    its MA name, its config name, a report reader's source names), so a live
    agent's rule is never dropped by another name. Raise `ChannelRuleRefused`
    if refused.
    """
    # Checked first too, so whether an agent exists is no one else's to learn.
    async with sessionmaker() as session:
        policy = await load_access_policy(session, tenant_id=tenant_id)
    decision = authorize(
        policy, subject=subject, action=Action.SET_AGENT_RULE, agent=AgentRef.of(agent_name)
    )
    if not decision:
        raise _settings_refusal(decision)
    agent = await find_agent_by_daimon_tag(
        anthropic, tenant_id=tenant_id, name=agent_name, records=sessionmaker
    )
    if agent is None and runs_in is not None:
        raise ChannelRuleRefused("agent_not_found", agent_name=agent_name)
    original_id = agent.id if agent is not None else None
    target = tuple(dict.fromkeys(runs_in)) if runs_in is not None else None
    async with agent_name_lock(sessionmaker, tenant_id=tenant_id, name=agent_name) as session:
        records = await agent_records_in_transaction(session)
        agent = await find_agent_by_daimon_tag(
            anthropic, tenant_id=tenant_id, name=agent_name, records=records
        )
        if (agent.id if agent is not None else None) != original_id:
            raise ChannelRuleRefused("agent_not_found", agent_name=agent_name)
        if agent is None and agent_name in agent_aliases(
            await list_agents_by_tenant(anthropic, tenant_id=tenant_id, records=records)
        ):
            raise ChannelRuleRefused("agent_not_found", agent_name=agent_name)
        pins = agent_pin_names(agent.name, agent.metadata) if agent is not None else ()
        names = tuple(n for n in (agent_name, *pins) if n)
        # All provider lookups finish before taking the policy lock.
        await lock_policy_writes_exclusive_retrying(session, tenant_id=tenant_id)
        await lock_access_policy(session, tenant_id=tenant_id)
        policy = await load_access_policy(session, tenant_id=tenant_id)
        decision = authorize(
            policy, subject=subject, action=Action.SET_AGENT_RULE, agent=AgentRef.of(*names)
        )
        if not decision:
            raise _settings_refusal(decision)
        # Keeping an agent to a private channel, or releasing it, changes that channel too.
        if sealed_outside(
            policy,
            subject.inside,
            channel_ids=target or (),
            operator=subject.operator,
        ):
            raise ChannelRuleRefused("sealed_channel")
        if agent is None and agent_name not in policy.agent_rules:
            raise ChannelRuleRefused("agent_not_found", agent_name=agent_name)
        if expected_kept is not None:
            kept_at, kept = expected_kept
            current = sorted(runs_only_in(policy, kept_at))
            if current != sorted(kept):
                raise StaleChannelValue("kept_agents", current)
        # A missing agent has no channel of its own left to keep.
        home = agent_permissions(policy, names).home if agent is not None else None
        channels = tuple(c for c in target or () if c != WEB_PLACE_ID)
        if home is not None and channels != (home,):
            raise ChannelRuleRefused("agent_has_home", agent_name=agent_name, channel_id=home)
        own = [c for c in channels if channel_rule(policy, c).readers == "own"]
        if own and len(channels) > 1:
            raise ChannelRuleRefused("own_channel_alone", channel_id=own[0])
        if own and home is None and agent is not None:
            refusal = await _own_agent_refusal(
                session,
                tenant_id=tenant_id,
                platform=platform,
                channel_id=own[0],
                policy=policy,
                default=default,
                name=agent_name,
                agent=agent,
                replacing_rule=True,
            )
            if refusal is not None:
                raise ChannelRuleRefused(refusal, agent_name=agent_name)
        updated = policy
        for name in names:
            updated = with_agent_rule(
                updated,
                name,
                policy.agent_rules.get(name, AgentRule()).model_copy(update={"runs_in": None}),
            )
        updated = with_agent_rule(
            updated,
            agent_name,
            updated.agent_rules.get(agent_name, AgentRule()).model_copy(update={"runs_in": target}),
        )
        if updated != policy:
            await set_access_policy(session, tenant_id=tenant_id, policy=updated)
            touched = {
                c
                for p in (policy, updated)
                for rule in agent_permissions(p, names).runs_in
                for c in rule
            }
            await record_kept_changes(
                session,
                tenant_id=tenant_id,
                platform=platform,
                before=policy,
                after=updated,
                channel_ids=touched,
                actor_account_id=actor_account_id,
                surface=surface,
            )
            if on_write is not None:
                await on_write(session)
        answers_outside = False
        if target is not None and agent is not None:
            reach = await load_agent_reach(
                session,
                tenant_id=tenant_id,
                platform=platform,
                agent_names=names,
                ma_agent_id=agent.id,
                default=default,
            )
            answers_outside = not reach.stays_inside(target)
    return AgentRuleChange(
        agent_name,
        target,
        updated != policy,
        answers_outside,
        agent_id=None if agent is None else agent.id,
    )


async def set_agent_invoker_roles(
    anthropic: AsyncAnthropic,
    sessionmaker: async_sessionmaker[AsyncSession],
    *,
    tenant_id: uuid.UUID,
    platform: str,
    agent_name: str,
    role_ids: Sequence[str],
    subject: Subject,
) -> TenantAccessPolicy:
    """Set the human invoker roles, preserving spatial rules on every alias."""
    if platform != "discord":
        raise RuleRefused("agent invoker roles are not supported on this platform")
    async with sessionmaker() as session:
        current = await load_access_policy(session, tenant_id=tenant_id)
    decision = authorize(
        current, subject=subject, action=Action.SET_AGENT_RULE, agent=AgentRef.of(agent_name)
    )
    if not decision:
        raise _settings_refusal(decision)
    roles = AgentRule(invoker_role_ids=tuple(role_ids)).invoker_role_ids
    agent = await find_agent_by_daimon_tag(
        anthropic, tenant_id=tenant_id, name=agent_name, records=sessionmaker
    )
    if agent is None:
        raise ChannelRuleRefused("agent_not_found", agent_name=agent_name)
    names = tuple(dict.fromkeys((agent_name, *agent_pin_names(agent.name, agent.metadata))))
    decision = authorize(
        current, subject=subject, action=Action.SET_AGENT_RULE, agent=AgentRef.of(*names)
    )
    if not decision:
        raise _settings_refusal(decision)
    async with policy_write_transaction(sessionmaker, tenant_id=tenant_id) as session:
        await lock_policy_writes_exclusive(session, tenant_id=tenant_id)
        await lock_access_policy(session, tenant_id=tenant_id)
        policy = await load_access_policy(session, tenant_id=tenant_id)
        for name in names:
            if name:
                policy = with_agent_rule(
                    policy,
                    name,
                    policy.agent_rules.get(name, AgentRule()).model_copy(
                        update={"invoker_role_ids": roles if name == agent_name else ()}
                    ),
                )
        await set_access_policy(session, tenant_id=tenant_id, policy=policy)
    return policy


__all__ = [
    "as_readers",
    "as_writers",
    "READERS_LABELS",
    "WRITERS_LABELS",
    "AgentRuleChange",
    "ChannelRuleRefused",
    "ChannelRuleStatus",
    "RuleChange",
    "RuleRefusal",
    "channel_rule_status",
    "copy_name",
    "describe_rule",
    "record_kept_changes",
    "rule_json",
    "keep_to_own",
    "release_agents_of",
    "render_rule_refusal",
    "resolve_rule",
    "set_agent_rule",
    "set_agent_invoker_roles",
    "set_category_rule",
    "set_channel_rule",
]
