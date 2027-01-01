"""Direct message access: the I/O around `dm_routing.resolve`.

Loads grants, rules, the workspace default and a person's pick, reads which
agents take DMs and whether the person may run them, and returns one decision.
Group membership comes from the caller's `Subject` (Discord roles; `verified_membership`
None means the platform could not say), or from a `DmGroups` lookup the adapter injects:
every path asks it through `resolve_groups`, so a grant or rule naming a group decides
the same way on every path. Unknown groups fail closed.
"""

from __future__ import annotations

import uuid
from collections.abc import Awaitable, Callable, Collection, Iterable, Sequence
from dataclasses import dataclass, replace
from datetime import datetime
from typing import Literal

import structlog
from anthropic import AsyncAnthropic
from anthropic.types.beta import BetaManagedAgentsAgent
from daimon.core.access_policy import TenantAccessPolicy
from daimon.core.anthropic_guard import anthropic_configured, anthropic_disabled
from daimon.core.authz import Action, AgentRef, Place, Subject, Surface, authorize, build_agent_ref
from daimon.core.channel_audience import ChannelAudience, channel_has_outsiders, requester_standing
from daimon.core.config import Settings, env_admits
from daimon.core.defaults.ma_index import list_agents_by_tenant, list_agents_by_tenants
from daimon.core.defaults.metadata import MA_METADATA_KEY_NAME, MA_METADATA_KEY_READER_OF
from daimon.core.dm_routing import (
    Candidate,
    DmDecision,
    DmGrant,
    DmRefused,
    DmRuleFact,
    Person,
    grant_admits,
    resolve,
    routed,
)
from daimon.core.features.snapshot import feature_by_agent
from daimon.core.membership import MembershipResolver
from daimon.core.native_admins import GroupLookupFailed, GroupMembers
from daimon.core.notice_facts import fact_lines
from daimon.core.permissions import dm_source_limited
from daimon.core.stores import dm_access as store
from daimon.core.stores.access_policy import load_access_policy
from daimon.core.stores.direct_messages import (
    DM_SCOPE_PREFIX,
    DirectMessageRow,
    dm_enabled,
    dm_turned_off,
    get_conversation,
    get_conversation_by_scope,
    get_dm_agent_name,
)
from daimon.core.stores.domain import TenantRow
from daimon.core.stores.identity import find_platform_principal
from daimon.core.stores.selfhosted_resources import list_live_agent_facts
from daimon.core.stores.tenants import get_tenant
from daimon.core.stores.thread_agent_bindings import get_binding
from daimon.core.teams_threads import conversation_of, is_personal_chat
from daimon.core.turn_hold import RequesterOrg
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

log = structlog.get_logger()

DMS_OFF = "Daimon DMs are off here.\n\nAsk an admin to turn on Direct messages in settings."
_TEAMS_CHATS_OFF = (
    "Private chats with Daimon are off here.\n\n"
    "Ask an admin to turn on Direct messages in settings."
)
SEALED_SINCE_MESSAGE = (
    "This DM was closed because its channel no longer lets its conversation move to a DM."
    "\n\nKeep working in that channel."
)
CHAT_OVER = "This private conversation is over, so nothing was done.\n\nAsk Daimon again."


@dataclass(frozen=True)
class DmAgent:
    """An agent a DM may reach: its config name (grants and rules use it) and MA identity."""

    name: str
    ma_agent_id: str
    ref: AgentRef


@dataclass(frozen=True)
class DmRouting:
    """A workspace's stored access: grants by agent name, ordered rules, the default agent."""

    grants: dict[str, DmGrant]
    rules: list[DmRuleFact]
    default: str | None


def dm_agent_of(agent: BetaManagedAgentsAgent, config_name: str | None = None) -> DmAgent:
    """The DM view of an MA agent record; `config_name` is the name an admission resolved by."""
    name = config_name or agent.metadata.get(MA_METADATA_KEY_NAME) or agent.name
    return DmAgent(
        name=name,
        ma_agent_id=agent.id,
        ref=build_agent_ref(agent.name, agent.metadata, config_name),
    )


class DmAgentListing:
    """The DM agents of several workspaces, from one listing made when first asked for.

    Anthropic lists the whole organisation's agents every time, so a path that asks about
    each of a person's workspaces passes one of these instead of listing once for each."""

    def __init__(self, tenant_ids: Collection[uuid.UUID], anthropic: AsyncAnthropic | None) -> None:
        self._tenant_ids = tenant_ids
        self._anthropic = anthropic
        self._hosted: dict[uuid.UUID, list[BetaManagedAgentsAgent]] | None = None

    async def agents_of(self, session: AsyncSession, tenant_id: uuid.UUID) -> list[DmAgent]:
        if self._hosted is None:
            self._hosted = (
                await list_agents_by_tenants(self._anthropic, tenant_ids=self._tenant_ids)
                if anthropic_configured(self._anthropic)
                else {}
            )
        return dm_agents_of(
            [
                *self._hosted.get(tenant_id, []),
                *await list_live_agent_facts(session, tenant_id=tenant_id),
            ]
        )


async def list_dm_agents(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    anthropic: AsyncAnthropic | None,
    records: async_sessionmaker[AsyncSession],
    listing: DmAgentListing | None = None,
) -> list[DmAgent]:
    """The workspace's own agents by name; published report readers are never DM agents.
    `listing` when the caller asks about several workspaces."""
    if listing is not None:
        return await listing.agents_of(session, tenant_id)
    agents = (
        await list_live_agent_facts(session, tenant_id=tenant_id)
        if anthropic_disabled() and not anthropic_configured(anthropic)
        else await list_agents_by_tenant(anthropic, tenant_id=tenant_id, records=records)
    )
    return dm_agents_of(agents)


async def list_routable_dm_agents(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    anthropic: AsyncAnthropic | None,
    records: async_sessionmaker[AsyncSession],
    listing: DmAgentListing | None = None,
) -> list[DmAgent]:
    """`list_dm_agents`, but not asked for a workspace that is unrouted with no default.

    Such a workspace is `DmRefused("unrouted")` whatever its agents are, so a failing
    listing must not leave a chat unanswered where it was answered before routing.
    """
    routing = await load_routing(session, tenant_id=tenant_id)
    if not routed(routing.grants, routing.rules) and routing.default is None:
        return []
    return await list_dm_agents(
        session, tenant_id=tenant_id, anthropic=anthropic, records=records, listing=listing
    )


def dm_agents_of(agents: Iterable[BetaManagedAgentsAgent]) -> list[DmAgent]:
    """The DM view of a workspace's agents; published report readers are never DM agents."""
    return [dm_agent_of(a) for a in agents if MA_METADATA_KEY_READER_OF not in a.metadata]


def person_of(subject: Subject, groups: frozenset[str] | None = None) -> Person:
    """The sender as routing sees them: looked-up `groups`, else verified roles."""
    user_id = subject.platform_user_id or ""
    if groups is None and subject.verified_membership is True:
        groups = frozenset(subject.role_ids)
    return Person(user_id, groups)


def group_ids_of(routing: DmRouting) -> frozenset[str]:
    """Every group a grant or rule names: all a decision for this workspace may need."""
    granted = {g for grant in routing.grants.values() for g in grant.group_ids}
    ruled = {r.subject_id for r in routing.rules if r.subject == "group" and r.subject_id}
    return frozenset(granted | ruled)


DmGroups = Callable[[str, frozenset[str]], Awaitable[frozenset[str]]]
"""Which of the named group ids a person is in now; raises `GroupLookupFailed`.

Each platform's own groups: Discord roles (`member_roles`, `roles_by_membership`),
Slack user groups and Teams teams (`groups_by_members`).
"""


def groups_by_members(members: GroupMembers | None) -> DmGroups:
    """Groups from a per-group member lookup (Slack user groups, Teams teams).

    None (no lookup wired, such as Teams without Graph) leaves every group unknown.
    """

    async def groups(user_id: str, wanted: frozenset[str]) -> frozenset[str]:
        if members is None:
            raise GroupLookupFailed("no group lookup")
        return frozenset([g for g in sorted(wanted) if user_id in await members(g)])

    return groups


def member_roles(role_ids: Iterable[str]) -> DmGroups:
    """The roles of a Discord member the caller has just fetched."""
    held = frozenset(role_ids)

    async def groups(user_id: str, wanted: frozenset[str]) -> frozenset[str]:
        return wanted & held

    return groups


def roles_by_membership(
    resolver: MembershipResolver | None,
    *,
    tenant_id: uuid.UUID,
    guild_id: str,
    fresh: bool = False,
) -> DmGroups:
    """A Discord member's current roles; no resolver or unknown membership raises."""

    async def groups(user_id: str, wanted: frozenset[str]) -> frozenset[str]:
        if resolver is None:
            raise GroupLookupFailed("no membership lookup")
        found = await resolver.resolve(tenant_id, guild_id, user_id, require_fresh=fresh)
        if found.is_member is None:
            raise GroupLookupFailed("membership unknown")
        return wanted & frozenset(found.role_ids)

    return groups


async def resolve_groups(
    lookup: DmGroups, user_id: str, wanted: frozenset[str], *, tenant_id: uuid.UUID
) -> frozenset[str] | None:
    """The groups of `wanted` that `user_id` is in; None when the platform could not say.

    The one place a DM decision learns a person's groups. Only named groups are asked.
    """
    if not wanted:
        return frozenset()
    try:
        return await lookup(user_id, wanted)
    except GroupLookupFailed as exc:
        log.info("dm_access.groups_unknown", tenant_id=str(tenant_id), reason=str(exc))
        return None


async def lookup_dm_groups(
    sessionmaker: async_sessionmaker[AsyncSession],
    *,
    tenant_id: uuid.UUID,
    user_id: str,
    groups: DmGroups,
) -> frozenset[str] | None:
    """The groups the workspace's grants and rules name that `user_id` is in; None if unknown.

    Read before any session that decides, so a slow platform holds no connection or lock.
    """
    async with sessionmaker() as session:
        wanted = group_ids_of(await load_routing(session, tenant_id=tenant_id))
    return await resolve_groups(groups, user_id, wanted, tenant_id=tenant_id)


async def load_routing(session: AsyncSession, *, tenant_id: uuid.UUID) -> DmRouting:
    """Read the grants, rules and default of one workspace."""
    grants = {
        name: DmGrant(row.who, frozenset(row.user_ids), frozenset(row.group_ids))
        for name, row in (await store.list_grants(session, tenant_id=tenant_id)).items()
    }
    rules = [
        DmRuleFact(r.subject, r.subject_id, r.agent_name, r.locked)
        for r in await store.list_rules(session, tenant_id=tenant_id)
    ]
    return DmRouting(grants, rules, await get_dm_agent_name(session, tenant_id=tenant_id))


def _candidate(
    policy: TenantAccessPolicy,
    agent: DmAgent,
    subject: Subject,
    *,
    dm_on: bool,
    admin_exempt: bool,
) -> Candidate:
    if not dm_on:
        return Candidate(agent.name, False, False)
    # An agent's pins and isolation apply to a DM without an admin exemption, except on a
    # turn already running, where main kept it.
    runner = subject if admin_exempt else replace(subject, is_admin=False)
    may_run = all(
        bool(
            authorize(
                policy,
                subject=runner,
                action=action,
                surface=Surface.DM,
                agent=agent.ref,
                place=Place(),
                recipient_id=subject.platform_user_id,
            )
        )
        for action in (Action.DIRECT_MESSAGE, Action.RUN_AGENT)
    )
    return Candidate(agent.name, True, may_run)


async def decide_dm(
    session: AsyncSession,
    settings: Settings | None,
    policy: TenantAccessPolicy,
    *,
    tenant_id: uuid.UUID,
    platform: str,
    agents: Sequence[DmAgent],
    subject: Subject,
    account_id: uuid.UUID | None,
    groups: frozenset[str] | None = None,
    admin_exempt: bool = False,
) -> DmDecision:
    """Which of `agents` a person's DM reaches, from grants, rules, their pick and the default.

    A workspace with DMs off admits nobody, nor does a Discord one whose deprecated env
    policy (`env_admits`, which delivery applies on every platform) leaves the person out.
    Pass every agent to choose among them, or one to ask whether the person may use it
    (`DmDecision.may_use`).
    `groups` are the ones `lookup_dm_groups` found; None takes them from `subject`.
    `admin_exempt` lets an admin's standing count for an agent's pins, as on a running turn.
    """
    if not await dm_enabled(session, tenant_id=tenant_id):
        return DmDecision(DmRefused("no_agent"))
    # Main applied the env policy to Discord DMs only, so Slack and Teams do not take it inbound.
    if (
        platform == "discord"
        and settings is not None
        and not env_admits(
            settings.direct_message_policies, tenant_id, subject.platform_user_id or ""
        )
    ):
        return DmDecision(DmRefused("no_agent"))
    routing = await load_routing(session, tenant_id=tenant_id)
    picked = (
        None
        if account_id is None
        else await store.get_pick(session, tenant_id=tenant_id, account_id=account_id)
    )
    taking = await feature_by_agent(
        session,
        settings,
        tenant_id=tenant_id,
        platform=platform,
        key="direct_messages",
        agent_ids={agent.ma_agent_id for agent in agents},
    )
    candidates = [
        _candidate(
            policy,
            agent,
            subject,
            dm_on=taking[agent.ma_agent_id].on,
            admin_exempt=admin_exempt,
        )
        for agent in agents
    ]
    return resolve(
        person_of(subject, groups),
        candidates,
        routing.grants,
        routing.rules,
        default=routing.default,
        pick=None if picked is None else picked.agent_name,
    )


def sealed_since(conversation: DirectMessageRow, server: str | None = None) -> str:
    """The notice that this DM closed, with the channel to go back to and, where a person may
    be in several, its server."""
    channel = conversation.source_channel_id
    where = fact_lines(("Channel", f"<#{channel}>" if channel else None), ("Server", server))
    return f"{SEALED_SINCE_MESSAGE}\n\n{where}" if where else SEALED_SINCE_MESSAGE


def source_is_sealed(policy: TenantAccessPolicy, conversation: DirectMessageRow) -> bool:
    """Whether any recorded source of this conversation is sealed now (fails closed)."""
    return not conversation.is_cold and dm_source_limited(
        policy,
        source_channel_id=conversation.source_channel_id,
        source_thread_id=conversation.source_thread_id,
        source_thread_keys=tuple(conversation.source_thread_keys or ()),
    )


async def private_chat_over(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    account_id: uuid.UUID,
    platform: str | None,
    scope_id: str,
) -> str | None:
    """Why nothing may happen any more in the private conversation `scope_id` of this person, as
    they read it: it was deleted or replaced, DMs are off, or its source is sealed. None while
    it is open, and for a thread that is no private conversation. On Teams it is the 1:1 chat
    itself, which Daimon keeps no conversation for, so only DMs being off ends it, and not a
    setup conversation in it, which DMs being off leaves open."""
    personal = platform == "teams" and scope_id != "" and is_personal_chat(scope_id)
    if personal and conversation_of(scope_id) == scope_id:
        return None if await dm_enabled(session, tenant_id=tenant_id) else _TEAMS_CHATS_OFF
    if not scope_id.startswith(DM_SCOPE_PREFIX):
        return None
    if not await dm_enabled(session, tenant_id=tenant_id):
        return DMS_OFF
    conversation = await get_conversation_by_scope(
        session, tenant_id=tenant_id, account_id=account_id, scope_id=scope_id
    )
    if conversation is None:
        return CHAT_OVER
    policy = await load_access_policy(session, tenant_id=tenant_id)
    return sealed_since(conversation) if source_is_sealed(policy, conversation) else None


def tenant_ready(tenant: TenantRow | None, *, platform: str | None = None) -> bool:
    """A provisioned, unarchived tenant, on `platform` when one is named."""
    return (
        tenant is not None
        and (platform is None or tenant.platform == platform)
        and tenant.archived_at is None
        and tenant.provision_status == "ready"
    )


def dm_agent_subject(subject: Subject, *, cold_dm: bool, unattended: bool) -> Subject:
    """Cold chats and unattended turns check agent access with member privileges."""
    return replace(subject, is_admin=False) if cold_dm or unattended else subject


async def _claim_refusal(
    session: AsyncSession, conversation: DirectMessageRow, *, stopped: bool
) -> str | None:
    """Why a reply of this conversation may no longer go out, by who holds the DM now.

    A finished reply outlives its conversation: it still goes to the account it was written
    for after the person started another one. A reply under way, or one they stopped, ends
    when it is replaced. With no conversation left, the old one was sealed or deleted.
    """
    current = await get_conversation(
        session,
        platform=conversation.platform,
        route_key=conversation.route_key,
        external_user_id=conversation.external_user_id,
    )
    if current is None:
        return "delivery_access_revoked"
    if conversation.claimed_at is None and not stopped:
        principal = await find_platform_principal(
            session,
            tenant_id=conversation.tenant_id,
            platform=conversation.platform,
            external_id=conversation.external_user_id,
        )
        same = principal is not None and principal.account_id == conversation.account_id
        return None if same else "delivery_access_revoked"
    if current.scope_id != conversation.scope_id or current.account_id != conversation.account_id:
        return "delivery_access_revoked"
    if conversation.claimed_at is not None and current.claimed_at != conversation.claimed_at:
        return "claim_superseded"
    return None


async def private_chat_refusal(
    session: AsyncSession,
    settings: Settings | None,
    policy: TenantAccessPolicy,
    *,
    conversation: DirectMessageRow,
    subject: Subject,
    resolved_roles: tuple[str, ...],
    agent: AgentRef,
    cold_dm: bool,
    unattended: bool,
    ma_agent_id: str | None = None,
    check_claim: bool = False,
    stopped: bool = False,
) -> str | None:
    """Read whether this conversation can still reach its answering agent.

    Delivery checks its claim (`_claim_refusal`) before the policy and resolves the
    conversation's binding. Approval already has a proved conversation and an exact agent id.
    Resolved roles describe what the membership lookup found, even when delivery has to use
    admitted roles for policy.
    """
    tenant_id = conversation.tenant_id
    tenant = await get_tenant(session, tenant_id)
    enabled = await dm_enabled(session, tenant_id=tenant_id)
    if not enabled or not tenant_ready(tenant) or subject.verified_membership is False:
        return "delivery_access_revoked"
    if check_claim and (held := await _claim_refusal(session, conversation, stopped=stopped)):
        return held
    if not authorize(policy, subject=subject, action=Action.START_TURN):
        return "delivery_access_revoked"
    if (
        conversation.platform == "discord"
        and await requester_standing(
            session,
            tenant_id=tenant_id,
            user_id=conversation.external_user_id,
            is_dm=True,
            event_role_ids=resolved_roles,
        )
        is RequesterOrg.OUTSIDER
    ):
        return "delivery_outsider"
    if source_is_sealed(policy, conversation):
        return "source_sealed"

    runner = dm_agent_subject(
        subject, cold_dm=conversation.is_cold or cold_dm, unattended=unattended
    )
    for action in (Action.DIRECT_MESSAGE, Action.RUN_AGENT):
        decision = authorize(
            policy,
            subject=runner,
            action=action,
            surface=Surface.DM,
            agent=agent,
            place=Place(),
            recipient_id=conversation.external_user_id,
        )
        if not decision:
            return f"delivery_{decision.reason}"

    if ma_agent_id is None:
        binding = await get_binding(
            session,
            tenant_id=tenant_id,
            platform=conversation.platform,
            parent_channel_id=conversation.channel_id,
            thread_id=conversation.scope_id,
        )
        if binding is None:
            return "delivery_agent_unbound"
        ma_agent_id = binding.responder_ma_agent_id
    if not agent.names or agent.names[0] is None:
        return "delivery_agent_unbound"
    permitted = await permits_dm(
        session,
        settings,
        policy,
        tenant_id=tenant_id,
        platform=conversation.platform,
        agent=DmAgent(agent.names[0], ma_agent_id, agent),
        subject=runner,
        groups=frozenset(runner.role_ids),
        admin_exempt=True,
    )
    return None if permitted else "delivery_dm_grant"


async def private_turn_hold(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    platform: str,
    user_id: str,
    source_channel_id: str | None,
    report_shadow: bool = True,
    now: datetime | None = None,
) -> Literal["client_requester"] | ChannelAudience | None:
    """What refuses a private turn: its requester is foreign, or its source is shared, by room
    facts judged fresh at `now` (None: the current time). Those facts are returned: one whose
    facts are not `known` is refused without anyone having found it shared."""
    principal = await find_platform_principal(
        session, tenant_id=tenant_id, platform=platform, external_id=user_id
    )
    if principal is not None and principal.foreign_home_id is not None:
        return "client_requester"
    if source_channel_id is None:
        return None
    facts = await channel_has_outsiders(
        session,
        tenant_id=tenant_id,
        platform=platform,
        channel_id=source_channel_id,
        now=now,
        report_shadow=report_shadow,
    )
    return facts if facts.contained else None


async def private_turn_hold_refusal(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    platform: str,
    user_id: str,
    source_channel_id: str | None,
    report_shadow: bool = True,
    now: datetime | None = None,
) -> Literal["client_requester", "dm_source_shared"] | None:
    """`private_turn_hold` as the reason a caller tells."""
    hold = await private_turn_hold(
        session,
        tenant_id=tenant_id,
        platform=platform,
        user_id=user_id,
        source_channel_id=source_channel_id,
        report_shadow=report_shadow,
        now=now,
    )
    return "dm_source_shared" if isinstance(hold, ChannelAudience) else hold


async def permits_dm(
    session: AsyncSession,
    settings: Settings | None,
    policy: TenantAccessPolicy,
    *,
    tenant_id: uuid.UUID,
    platform: str,
    agent: DmAgent,
    subject: Subject,
    groups: frozenset[str] | None = None,
    admin_exempt: bool = False,
) -> bool:
    """Whether this person may DM this agent: on, runnable, granted, and no lock names another.

    Routing does not apply: an agent that is neither default nor picked may still be used."""
    decision = await decide_dm(
        session,
        settings,
        policy,
        tenant_id=tenant_id,
        platform=platform,
        agents=[agent],
        subject=subject,
        account_id=None,
        groups=groups,
        admin_exempt=admin_exempt,
    )
    return decision.may_use(agent.name)


async def _sending_grant(
    session: AsyncSession, *, tenant_id: uuid.UUID, agent_name: str | None
) -> DmGrant | None:
    """The grant an agent-sent DM is held to; None when there is no agent to hold it to."""
    name = agent_name or await get_dm_agent_name(session, tenant_id=tenant_id)
    if name is None:
        return None
    return (await load_routing(session, tenant_id=tenant_id)).grants.get(name, DmGrant())


async def sender_admission(
    sessionmaker: async_sessionmaker[AsyncSession],
    *,
    tenant_id: uuid.UUID,
    agent_name: str | None,
    user_id: str,
    groups: DmGroups,
) -> bool | None:
    """Whether the sending agent's grant admits `user_id` to an agent-sent DM.

    Every agent-sent path (the DM tools, routines, watches, notices, support) asks
    this with its platform's lookup. Locks only decide who answers, so they do not
    apply. A message with no sending agent (a notice) uses the workspace default
    agent's grant, and none when no default is set. A workspace that turned DMs off
    is refused. None when a group lookup failed: the person may well be admitted, so
    a caller that can wait retries, and `sender_admits` treats it as refused.
    """
    async with sessionmaker() as session:
        # Main never needed the feature on for an agent to message someone; off by choice stops it.
        if await dm_turned_off(session, tenant_id=tenant_id):
            return False
        grant = await _sending_grant(session, tenant_id=tenant_id, agent_name=agent_name)
    if grant is None:
        return True
    wanted: frozenset[str] = frozenset() if user_id in grant.user_ids else grant.group_ids
    found = await resolve_groups(groups, user_id, wanted, tenant_id=tenant_id)
    return grant_admits(grant, Person(user_id, found))


async def sender_admits(
    sessionmaker: async_sessionmaker[AsyncSession],
    *,
    tenant_id: uuid.UUID,
    agent_name: str | None,
    user_id: str,
    groups: DmGroups,
) -> bool:
    """`sender_admission` failing closed: groups unknown is not admitted."""
    return (
        await sender_admission(
            sessionmaker,
            tenant_id=tenant_id,
            agent_name=agent_name,
            user_id=user_id,
            groups=groups,
        )
        is True
    )
