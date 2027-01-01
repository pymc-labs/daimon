"""The tenant access policy as the channel tools see it.

One write guard for Discord, Slack and Teams: each platform resolves its target to a
channel id (plus parent channel and category where it has them) and calls
`require_channel_writable` after its own caller-permission check, so the
policy never reveals a channel the caller could not see anyway. Channel and
agent rules apply to admins too.

Reads go through `ChannelReadPolicy`, which the channel dispatcher
(`tools/channels.py`) loads once per call and hands to the platform impl. A
channel whose readers are limited -- or a thread under one -- is readable only
when the call names the origin of a turn inside that same channel; with no
origin, or a foreign one, it is refused and its search hits are withheld. A
call held to a channel kept to its own agents (its own agent, or an origin
inside it) reads and lists nothing outside it. A chat turn's token names no
turn, so while one of its turns runs inside such a channel (`_held_origin`)
every call is held there, whatever origin it names.
"""

from __future__ import annotations

import uuid
from collections.abc import Awaitable, Callable
from contextlib import nullcontext
from dataclasses import dataclass, field
from datetime import UTC, datetime

import structlog
from anthropic.types.beta import BetaManagedAgentsAgent
from daimon.adapters.mcp.auth.resolver import AuthIdentity, token_channel_id
from daimon.adapters.mcp.runtime import McpRuntime
from daimon.adapters.mcp.tools._authz_facts import mcp_place, mcp_subject
from daimon.adapters.mcp.tools._for_now import ToolFailedForNow
from daimon.adapters.mcp.tools._session_gate import CardGap, session_card_gap
from daimon.core.access_policy import (
    OPEN_ACCESS_POLICY,
    TenantAccessPolicy,
)
from daimon.core.audience_gate import GATED_PLATFORMS, audience_fact
from daimon.core.authz import (
    Action,
    AgentRef,
    Decision,
    OwnDmRead,
    Place,
    Subject,
    authorize,
    build_agent_ref,
    home_hold,
    unresolved_reader,
)
from daimon.core.channel_audience import ChannelAudience
from daimon.core.config import env_admits
from daimon.core.defaults.metadata import MA_METADATA_KEY_NAME
from daimon.core.dm_access import DmGroups, sender_admits
from daimon.core.executing_agent import executing_agent_ref
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.ma_resolver import find_agent_by_derived_uuid_cached
from daimon.core.mcp_auth import TEMPLATE_TURN_PROVIDERS
from daimon.core.permissions import (
    agent_permissions,
    any_agent_rules,
    any_own_readers,
    any_readers_limited,
    home_of,
    needs_executing_agent,
)
from daimon.core.platform_words import inside_meaning
from daimon.core.private_job_words import SHARED_JOB_HINT
from daimon.core.provider_switch_rules import shared_job_hint
from daimon.core.security_audit import record_authz_denial
from daimon.core.stores.access_policy import AccessPolicyUnreadable, load_access_policy
from daimon.core.stores.domain import TurnOriginRow
from daimon.core.stores.turn_origins import (
    get_active_origin,
    get_live_origin,
    get_session_origin,
    list_active_origins,
    mark_reach_read,
)
from daimon.core.turn_hold import TurnHold
from fastmcp.exceptions import ToolError
from sqlalchemy.ext.asyncio import AsyncSession

_log = structlog.get_logger(__name__)

_WRITERS_NONE_MSG = (
    "this channel's rule sets writers to none: daimon does not post there. "
    "Tell the caller and offer to post somewhere else. Do not retry."
)
_OWN_WRITE_MSG = (
    "this channel is kept to its own agents: only they post in it. Tell the caller. Do not retry."
)
_HELD_SEND_MSG = (
    "this conversation is in a channel kept to its own agents, so nothing said here is "
    "posted or sent outside it. Tell the caller. Do not retry."
)
_RUNS_IN_SEND_MSG = (
    "this agent's rule runs it only in certain channels, so it can only post in them (and "
    "threads under them). Tell the caller and offer to post in one of them. Do not retry."
)
_UNREADABLE_MSG = (
    "the access settings here could not be read, so daimon won't read or post channels"
)


def _inside_msg(platform: str) -> str:
    return (
        "this channel's readers are limited to conversations inside it. "
        f"{inside_meaning(platform)}. If you are answering in that channel, pass your "
        "origin_context_id; otherwise tell the caller. Do not retry."
    )


_HELD_READ_MSG = (
    "this conversation is in a channel kept to its own agents, so nothing outside it is "
    "read here. Tell the caller. Do not retry."
)
_OWN_AGENTS_MSG = (
    "this channel is kept to its own agents: only they read it, so nothing was read. "
    "Tell the caller. Do not retry."
)
_UNRESOLVED_READ_MSG = (
    "this conversation's agent could not be found, so daimon can't tell which channels it "
    "may read, and nothing was read. Tell the caller. Do not retry."
)
_HELD_OUTSIDE_MSG = (
    "this conversation is held to the channel it runs in, so nothing is read, posted or sent "
    "outside it. Tell the caller. Do not retry."
)
#: Why `authorize` refuses a held credential: the target lies outside the hold, or the
#: requester is a client for whom the action is never available.
_HELD_REASONS = frozenset({"outside_hold", "client_requester", "origin_required"})
_AUDIENCE_MSG = (
    "people outside the team can read this channel, and this conversation is not kept to it, "
    "so daimon does not post there. Tell the caller. Do not retry."
)
_AUDIENCE_UNREADABLE_MSG = (
    "who can read this channel could not be checked, so daimon did not post there. "
    "Tell the caller to try again later."
)
_REACH_LATCH_MSG = (
    "this conversation read a room that only some people can read, so it posts and sends "
    "only into the caller's own direct messages with Daimon for the rest of this reply. "
    "Tell the caller. Do not retry."
)
_REACH_SCHEDULE_MSG = (
    "this conversation read a room that only some people can read, so it sets up no routine "
    "or timer for the rest of this reply: a later run would carry what it read. "
    "Tell the caller to ask again in a new message. Do not retry."
)
_REACH_RECORD_MSG = (
    "this read could not be recorded, so nothing was returned. Tell the caller to try again."
)
_AMBIGUOUS_HOLD_MSG = (
    "this agent is answering in more than one channel kept to its own agents at once, so "
    "daimon can't tell which one this call belongs to and did nothing. Tell the caller to "
    "try again once one of those answers is done."
)


async def load_channel_policy(
    runtime: McpRuntime, auth: AuthIdentity, session: AsyncSession | None = None
) -> TenantAccessPolicy:
    """Load the caller's tenant policy; an unreadable one refuses the call.

    With `session` the read runs in the caller's open transaction.
    """
    try:
        if session is not None:
            return await load_access_policy(session, tenant_id=auth.tenant_id)
        async with runtime.session_factory() as own:
            return await load_access_policy(own, tenant_id=auth.tenant_id)
    except AccessPolicyUnreadable as exc:
        raise ToolFailedForNow(_UNREADABLE_MSG) from exc


def hold_place(hold: TurnHold) -> Place:
    """Where a held credential runs: its channel, whatever a call says about its origin."""
    return Place.from_origin(parent_channel_id=hold.channel_id, thread_id=None)


def _restricted(auth: AuthIdentity) -> bool:
    """The caller is held to a channel or is a client: no no-rules shortcut applies."""
    return auth.hold is not None or auth.client


def _raise_if_held_refused(action: Action, decision: Decision) -> None:
    """Refuse plainly a call a held credential's hold or client status forbids."""
    if decision.reason in _HELD_REASONS:
        record_authz_denial(action, decision.reason)
        raise ToolError(_HELD_OUTSIDE_MSG)


async def require_channel_writable(
    runtime: McpRuntime,
    auth: AuthIdentity,
    *,
    channel_id: str,
    parent_channel_id: str | None = None,
    category_id: str | None = None,
    origin: Place | None = None,
    policy: TenantAccessPolicy | None = None,
    agent: AgentRef | None = None,
    own_dm: bool = False,
) -> None:
    """Raise ToolError when the tenant policy forbids this post (`authorize(POST)`).

    Tidy supplies a policy loaded under the shared policy-write lock and agent facts
    resolved before locking; supplying both avoids platform lookups in the guard (a
    running turn's hold is still read from the database).

    Every channel send path (messages, replies, thread and post creation, file
    and card posts) calls this. Besides a channel's writers it holds an agent to
    its rule: wherever the turn was admitted -- including an admin's DM or hub
    turn, which a rule exempts -- the agent may post only into the channels its
    rule names and threads under them, so its context never reaches another
    channel. The requester's own 1:1 DM with daimon is allowed: only they see it.
    A Discord DM's id does not say what it is, so its caller passes ``own_dm`` once it
    has proven that the one person in it is the requester.

    A channel kept to its own agents takes posts only from them, and they post
    nowhere else, not even into the requester's DM. ``origin`` is the calling
    turn's verified place (`turn_origin_place`): a call from inside such a
    channel posts only there, and one from its setup thread may post into it.
    """
    place = Place(
        channel_id=channel_id,
        parent_channel_id=parent_channel_id,
        category_id=category_id,
        own_dm=own_dm or _is_requesters_own_dm(channel_id),
    )
    subject = mcp_subject(auth)
    if await caller_reach_latched(runtime, auth):
        # The latch rule does not depend on the tenant policy: `authorize` decides it alone.
        refusal = authorize(
            OPEN_ACCESS_POLICY, subject=subject, action=Action.POST, place=place, reach_latched=True
        )
        if refusal.reason == "reach_latched":
            record_authz_denial(Action.POST, refusal.reason)
            raise ToolFailedForNow(_REACH_LATCH_MSG)
    # Who can read the destination is read first and is final: a room that outsiders can
    # read takes a post only from a turn held to it, whatever the rules below say. The
    # policy, the mode and the fact share one session; a server with no `audience_hold`
    # (a platform that cannot set it, a requester's own DM) adds no read.
    audience: ChannelAudience | None = None
    if policy is None or _reads_audience(auth, place):
        async with runtime.session_factory() as session:
            if policy is None:
                policy = await load_channel_policy(runtime, auth, session)
            if _reads_audience(auth, place):
                audience = await _audience_for_post(
                    runtime,
                    auth,
                    session,
                    channel_id=channel_id,
                    parent_channel_id=parent_channel_id,
                    agent=agent,
                )
    # The credential's hold is decided first: it is the authority for a held turn, so
    # neither the quick paths below nor a model-supplied origin can widen it.
    first = authorize(
        policy, subject=subject, action=Action.POST, place=place, hold=auth.hold, audience=audience
    )
    if not first:
        _raise_if_held_refused(Action.POST, first)
    if first.reason == "audience_contained":
        record_authz_denial(Action.POST, first.reason)
        raise ToolError(_AUDIENCE_MSG)
    # Writers none, the own-DM allowance and a tenant without agent rules need no agent
    # lookup; settle those first.
    if first.reason == "writers_none":
        record_authz_denial(Action.POST, first.reason)
        raise ToolError(_WRITERS_NONE_MSG)
    if not any_own_readers(policy) and (place.own_dm or not any_agent_rules(policy)):
        return
    agent = agent if agent is not None else await _executing_agent(runtime, auth, policy)
    # A running turn's hold only narrows: it never grants what `origin` would not.
    running = await _running_hold(runtime, auth, policy, agent)
    hold = home_hold(policy, agent, running) if running else None
    if hold is not None and home_of(policy, channel_id, parent_channel_id) != hold:
        record_authz_denial(Action.POST, "own_agents_only")
        raise ToolError(_HELD_SEND_MSG)
    decision = authorize(
        policy,
        subject=subject,
        action=Action.POST,
        agent=agent,
        place=place,
        origin=running if auth.hold is not None else origin,
        hold=auth.hold,
    )
    if not decision:
        record_authz_denial(Action.POST, decision.reason)
    if decision.reason == "own_agents_only":
        if home_of(policy, channel_id, parent_channel_id):
            raise ToolError(_OWN_WRITE_MSG)
        if _origin_at_home(policy, origin):
            raise ToolError(_HELD_SEND_MSG)
    if not decision:
        raise ToolError(_RUNS_IN_SEND_MSG)


def _reads_audience(auth: AuthIdentity, place: Place) -> bool:
    """The post is into a room on a platform that has `audience_hold`; a requester's own
    direct message is no room."""
    return not place.own_dm and auth.platform in GATED_PLATFORMS and auth.audience_mode != "off"


async def _audience_for_post(
    runtime: McpRuntime,
    auth: AuthIdentity,
    session: AsyncSession,
    *,
    channel_id: str,
    parent_channel_id: str | None,
    agent: AgentRef | None,
) -> ChannelAudience | None:
    """The destination's audience when `audience_hold` is `on` for it, else None.

    Read in the caller's `session`. A failed read refuses the post.
    """
    assert auth.platform is not None
    try:
        return await audience_fact(
            runtime.session_factory,
            session=session,
            mode=auth.audience_mode,
            tenant_id=auth.tenant_id,
            platform=auth.platform,
            channel_id=channel_id,
            parent_id=parent_channel_id,
            hold=auth.hold,
            agent=agent.names[0] if agent is not None and agent.names else None,
        )
    except Exception as exc:
        _log.warning("audience.unreadable", tenant_id=str(auth.tenant_id), error=type(exc).__name__)
        raise ToolFailedForNow(_AUDIENCE_UNREADABLE_MSG) from exc


def _origin_at_home(policy: TenantAccessPolicy, origin: Place | None) -> bool:
    return origin is not None and (
        home_of(policy, origin.channel_id, origin.parent_channel_id) is not None
    )


def turn_origin_place(origin: TurnOriginRow) -> Place:
    """Where a verified turn origin runs, marking a setup conversation's thread."""
    return Place.from_origin(
        parent_channel_id=origin.parent_channel_id,
        thread_id=origin.thread_id,
        setup_thread=origin.is_setup,
    )


def _is_requesters_own_dm(channel_id: str) -> bool:
    """A 1:1 conversation with the bot: a Slack ``D…`` IM or a Teams ``a:…`` chat.

    Every send path checks the requester is in the target before the write
    guard runs, so such a conversation is the requester's own DM with daimon
    -- the place an admin's exempt turn answers.
    """
    return channel_id.startswith("D") or channel_id.startswith("a:")


async def _executing_agent(
    runtime: McpRuntime, auth: AuthIdentity, policy: TenantAccessPolicy
) -> AgentRef:
    """The agent this call executes as, for its agent rule (`executing_agent_ref`).

    The executing agent is the turn's (``chat_agent_id``) or the agent key's
    (``agent_id``); an identity with neither is the operator, which no rule binds.
    """
    return await executing_agent_ref(
        runtime.client,
        runtime.resolver_cache,
        runtime.session_factory,
        policy,
        tenant_id=auth.tenant_id,
        agent_id=auth.chat_agent_id or auth.agent_id,
    )


async def require_dm_grant(
    runtime: McpRuntime, auth: AuthIdentity, *, recipient_id: str, groups: DmGroups
) -> None:
    """The sending agent's DM grant must admit the recipient; locks do not apply here.

    An identity with no agent (the operator, a user key) is held to the workspace
    default agent's grant. An agent that cannot be resolved admits nobody. `groups`
    is the platform's lookup for the groups the grant names; a failed lookup refuses.
    The deprecated env policy (`env_admits`) applies first.
    """
    if not env_admits(runtime.settings.direct_message_policies, auth.tenant_id, recipient_id):
        raise ToolError("direct messages to this recipient are not allowed here")
    executing = auth.chat_agent_id or auth.agent_id
    name: str | None = None
    if executing is not None:
        agent = await find_agent_by_derived_uuid_cached(
            runtime.client,
            runtime.resolver_cache,
            tenant_id=auth.tenant_id,
            agent_id=executing,
            records=runtime.session_factory,
        )
        name = None if agent is None else agent.metadata.get(MA_METADATA_KEY_NAME) or agent.name
        if name is None:
            raise ToolError(_RUNS_IN_SEND_MSG)
    admitted = await sender_admits(
        runtime.session_factory,
        tenant_id=auth.tenant_id,
        agent_name=name,
        user_id=recipient_id,
        groups=groups,
    )
    if not admitted:
        raise ToolError("this agent may not send direct messages to this person")


async def require_dm_recipient_allowed(
    runtime: McpRuntime, auth: AuthIdentity, *, recipient_id: str
) -> None:
    """An agent with a rule may DM only the person it is answering (`authorize(DIRECT_MESSAGE)`).

    Keeps such an agent admitted in an admin's DM or hub turn from carrying
    its context to any other workspace member through a direct message.
    """
    if await caller_reach_latched(runtime, auth):
        refusal = authorize(
            OPEN_ACCESS_POLICY,
            subject=mcp_subject(auth),
            action=Action.DIRECT_MESSAGE,
            recipient_id=recipient_id,
            reach_latched=True,
        )
        if refusal.reason == "reach_latched":
            record_authz_denial(Action.DIRECT_MESSAGE, refusal.reason)
            raise ToolError(_REACH_LATCH_MSG)
    if not _restricted(auth) and auth.chat_agent_id is None and auth.agent_id is None:
        return
    policy = await load_channel_policy(runtime, auth)
    agent = await _executing_agent(runtime, auth, policy)
    decision = authorize(
        policy,
        subject=mcp_subject(auth),
        action=Action.DIRECT_MESSAGE,
        agent=agent,
        recipient_id=recipient_id,
        origin=await _running_hold(runtime, auth, policy, agent),
        hold=auth.hold,
    )
    _raise_if_held_refused(Action.DIRECT_MESSAGE, decision)
    if not decision:
        record_authz_denial(Action.DIRECT_MESSAGE, decision.reason)
    if decision.reason == "agent_unresolved":
        raise ToolError(_RUNS_IN_SEND_MSG)
    if decision.reason == "own_agents_only":
        raise ToolError(
            "this agent is held to a channel kept to its own agents, so it sends no direct "
            "messages: what it knows stays in that channel. Tell the caller. Do not retry."
        )
    if not decision:
        raise ToolError(
            "this agent's rule runs it only in certain channels, so it can only send a direct "
            "message to the person it is answering. Tell the caller. Do not retry."
        )


async def require_agent_creatable(
    runtime: McpRuntime, auth: AuthIdentity, *, origin: Place | None = None
) -> None:
    """A channel's own agent, a key bound inside a channel kept to its own agents, or a call whose
    verified turn origin (`turn_origin_place`) lies in one, such as its setup
    thread, creates no agent (`authorize(CREATE_AGENT)`): a new agent answers
    outside it, so a prompt written there would carry the channel's content out.
    A chat turn that names no verified origin is refused too: it may be running
    in that setup thread, and judged from outside it would slip the rule."""
    refusal = await _held_refusal(runtime, auth, Action.CREATE_AGENT, origin)
    if refusal in _HELD_REASONS:
        raise ToolError(_HELD_OUTSIDE_MSG)
    if refusal == "origin_missing":
        raise ToolError(
            "create_agent needs a verified origin_context_id from a chat while a "
            "channel here is kept to its own agents, and this call has none. "
            "Nothing was created. Tell the caller to create the agent from a chat conversation. "
            "Do not retry."
        )
    if refusal is not None:
        raise ToolError(
            "this conversation is held to a channel kept to its own agents, so it creates no "
            "agents: a new agent would answer outside it. Tell the caller to create it from a "
            "conversation outside that channel. Nothing was created. Do not retry."
        )


async def require_publishable(
    runtime: McpRuntime, auth: AuthIdentity, *, tool_name: str, origin_context_id: str | None
) -> None:
    """Publishing a report, notebook or attachment puts content behind a link
    whoever holds it opens. An agent with a rule, or one in a channel kept to its
    own agents, publishes only once the requester approved this very call on a
    card (`authorize(PUBLISH)`, `session_card_gap`): never from an agent key or
    a run nobody watches. While a channel is kept to its own agents, a chat turn
    naming no verified origin is refused, as for create_agent."""
    origin = (
        None
        if auth.agent_id is not None
        else await get_verified_origin(runtime, auth, origin_context_id)
    )

    gap: CardGap | None = None

    async def approved() -> bool:
        nonlocal gap
        gap = await session_card_gap(runtime, auth, origin, tool_name=tool_name)
        return gap is None

    refusal = await _held_refusal(
        runtime,
        auth,
        Action.PUBLISH,
        turn_origin_place(origin) if origin is not None else None,
        approved=approved,
    )
    nothing = "Nothing was published."
    if refusal == "needs_approval":
        # MA runs a call held on a card only once it was approved, so a refusal
        # here may follow an Approve: say which proof of the card was missing.
        _log.warning(
            "publish_gate.needs_approval",
            tool=tool_name,
            card_gap=gap,
            origin_named=origin_context_id is not None,
            agent_key=auth.agent_id is not None,
        )
        raise ToolError(
            "this agent publishes only once the requester presses Approve on a card, and "
            "this call had none: it runs without a person, it named no origin_context_id, "
            f"or its conversation has not picked the card up yet (the next message does). "
            f"{nothing} Tell the caller."
        )
    _raise_refusal(refusal, what="publishing", nothing=nothing)


async def require_reader_source_publishable(
    runtime: McpRuntime, auth: AuthIdentity, source: BetaManagedAgentsAgent
) -> None:
    """A published reader answers as its source agent for whoever holds the link,
    so a channel's own agent's reader is refused, admins included. A source with
    a rule is the agent rule write check's (`require_pin_write_access`)."""
    policy = await load_channel_policy(runtime, auth)
    names = build_agent_ref(source.name, source.metadata).names
    if not any_own_readers(policy) or agent_permissions(policy, names).home is None:
        return
    record_authz_denial(Action.PUBLISH, "own_agents_only")
    raise ToolError(
        f"'{source.name}' is a channel's own agent, so its reader can't be published: a "
        "link reaches whoever holds it. Tell the caller. Nothing was published. Do not retry."
    )


async def require_identity_changeable(
    runtime: McpRuntime, auth: AuthIdentity, *, origin_context_id: str | None
) -> None:
    """Daimon's server nickname and avatar show in every channel, so an agent
    that may not publish freely (`authorize(PUBLISH)`) changes them nowhere."""
    origin = (
        None
        if auth.agent_id is not None
        else await get_verified_origin(runtime, auth, origin_context_id)
    )
    refusal = await _held_refusal(
        runtime, auth, Action.PUBLISH, turn_origin_place(origin) if origin is not None else None
    )
    _raise_refusal(
        refusal,
        what="changing daimon's server-wide name or avatar",
        nothing="Nothing was changed.",
    )


def _raise_refusal(refusal: str | None, *, what: str, nothing: str) -> None:
    if refusal is None:
        return
    if refusal in _HELD_REASONS:
        raise ToolError(f"{what} is refused: {_HELD_OUTSIDE_MSG} {nothing}")
    if refusal == "origin_missing":
        raise ToolError(
            f"{what} needs your origin_context_id while a channel here "
            f"is kept to its own agents, and this call has none. {nothing} Pass it and "
            "retry once."
        )
    if refusal == "agent_unresolved":
        raise ToolError(
            f"this conversation's agent could not be found, so daimon can't tell where it "
            f"may run and {what} is refused. Tell the caller. {nothing}"
        )
    raise ToolError(
        f"this agent has a rule, or runs in a channel kept to its own agents, so {what} is "
        f"refused: it shows outside. Tell the caller. {nothing} Do not retry."
    )


async def _held_refusal(
    runtime: McpRuntime,
    auth: AuthIdentity,
    action: Action,
    origin: Place | None,
    *,
    approved: Callable[[], Awaitable[bool]] | None = None,
) -> str | None:
    """Why `action` is refused for a call held to a channel, audited; None when allowed.

    An identity with no executing agent (the operator, a person's own hub
    token) is held nowhere. `approved` says whether the requester approved this
    call on a card; it is asked only when that would decide it."""
    credential_held = _restricted(auth)
    if not credential_held and auth.chat_agent_id is None and auth.agent_id is None:
        return None
    policy = await load_channel_policy(runtime, auth)
    if not credential_held and not (any_own_readers(policy) or any_agent_rules(policy)):
        return None
    agent = await _executing_agent(runtime, auth, policy)
    held = (
        await _running_hold(runtime, auth, policy, agent)
        or origin
        or (mcp_place(auth) if token_channel_id(auth) is not None else None)
    )
    decision = authorize(
        policy, subject=mcp_subject(auth), action=action, agent=agent, origin=held, hold=auth.hold
    )
    if decision.reason == "needs_approval" and approved is not None and await approved():
        decision = authorize(
            policy,
            subject=mcp_subject(auth),
            action=action,
            agent=agent,
            origin=held,
            approved=True,
            hold=auth.hold,
        )
    if not decision:
        record_authz_denial(action, decision.reason)
        return decision.reason
    if any_own_readers(policy) and auth.agent_id is None and origin is None and not credential_held:
        record_authz_denial(action, "origin_missing")
        return "origin_missing"
    return None


class ChannelReadRefused(ToolError):
    """A read a channel's rule refuses. Not an access problem the
    caller can fix by connecting an account, so no connect hint follows it."""


@dataclass(frozen=True)
class ChannelReadPolicy:
    """The tenant policy plus the channels the calling turn runs in.

    `agent` is the executing agent while a channel is kept to its own agents:
    only they read it, and they read nothing else. `origin` is the verified
    turn origin the ids came from, if any; `origin_place` where it (or a
    channel-bound key) runs, which holds a call from inside such a channel to it.
    """

    policy: TenantAccessPolicy
    origin_channel_ids: frozenset[str] = frozenset()
    agent: AgentRef = field(default_factory=AgentRef.none)
    origin: TurnOriginRow | None = None
    origin_place: Place | None = None
    #: Who is reading, so a client is refused whatever a rule says.
    subject: Subject = field(default_factory=Subject)
    #: The channel a held credential stays in; None for an unheld call.
    hold: TurnHold | None = None
    #: The caller's chat platform, for the words of a refusal; empty when unknown.
    platform: str = ""
    #: Whether the turn is a private job's run with its proof (`routine_approval.private_run`).
    private_run: bool = False
    #: Whether the calling run started as a private job, even without read proof.
    private_job: bool = False
    #: What a shared job is told that asks for a closed room, if anything.
    shared_job_hint: str | None = SHARED_JOB_HINT
    #: Targets this call read through own-DM reach; `record_reach` latches the turn.
    reached: set[str] = field(default_factory=set[str], compare=False)

    def _decide(
        self,
        channel_id: str,
        parent_channel_id: str | None,
        *,
        caller_checked: bool = False,
        public_thread: bool = False,
    ) -> Decision:
        inside = self.origin_channel_ids
        if self.hold is not None and self.hold.contains(channel_id, parent_channel_id):
            # The credential places the call in the channel, so what limits its
            # readers to "inside" is satisfied for the target it holds there.
            inside = inside | {channel_id, self.hold.channel_id}
            if parent_channel_id is not None:
                inside = inside | {parent_channel_id}

        def decide(own_dm_read: OwnDmRead | None) -> Decision:
            return authorize(
                self.policy,
                subject=self.subject,
                action=Action.READ_CHANNEL,
                agent=self.agent,
                place=Place(
                    channel_id=channel_id,
                    parent_channel_id=parent_channel_id,
                    public_thread=public_thread,
                ),
                origin_channel_ids=inside,
                origin=self.origin_place,
                hold=self.hold,
                own_dm_read=own_dm_read,
            )

        decision = decide(None)
        # Own-DM reach: only a turn whose origin holds the server-set capability, and only
        # for a target the adapter checked for the caller itself in this call.
        if (
            decision.reason != "not_a_reader"
            or not caller_checked
            or self.origin is None
            or not self.origin.own_dm_reach
        ):
            return decision
        whole = self.origin.attended or self.private_run
        reached = decide(OwnDmRead(self.origin.platform, frozenset({channel_id}), whole))
        if reached:
            self.reached.add(channel_id)
        return reached

    async def record_reach(self, runtime: McpRuntime) -> None:
        """Latch the calling turn if this call read a limited room through reach.

        Call before returning content. A failed write refuses the call: nothing is returned.
        """
        if not self.reached or self.origin is None:
            return
        try:
            async with runtime.session_factory.begin() as session:
                recorded = await mark_reach_read(session, origin_id=self.origin.id)
        except Exception as exc:
            _log.warning("reach.latch_failed", error=type(exc).__name__)
            raise ChannelReadRefused(_REACH_RECORD_MSG) from exc
        if not recorded:
            raise ChannelReadRefused(_REACH_RECORD_MSG)

    @property
    def withholds_hits(self) -> bool:
        """Whether search hits may be withheld, so a total or page size taken from
        the platform could count hits the caller may not see: some channel's
        readers are limited, the call is held to one channel, or its agent can't be found."""
        return (
            self.hold is not None
            or any_readers_limited(self.policy)
            or unresolved_reader(self.policy, self.agent)
        )

    def allows(
        self,
        channel_id: str,
        parent_channel_id: str | None = None,
        *,
        caller_checked: bool = False,
        public_thread: bool = False,
    ) -> bool:
        """`caller_checked` is the adapter's evidence that it checked the caller's own live
        View, History and thread membership for exactly this `channel_id` in this call.
        `public_thread` is the platform's live word that `channel_id` is a public thread
        under `parent_channel_id`."""
        return bool(
            self._decide(
                channel_id,
                parent_channel_id,
                caller_checked=caller_checked,
                public_thread=public_thread,
            )
        )

    def lists(self, channel_id: str, parent_channel_id: str | None = None) -> bool:
        """Whether a channel list may name this channel: a call held to a channel
        kept to its own agents names only it. Limited readers hide messages, not
        the name. A held credential names only the channel it is held to, and an agent
        that can't be found names none (`unresolved_reader`)."""
        if unresolved_reader(self.policy, self.agent):
            return False
        if self.hold is not None and not self.hold.contains(channel_id, parent_channel_id):
            return False
        held = home_hold(self.policy, self.agent, self.origin_place)
        return held is None or held == home_of(self.policy, channel_id, parent_channel_id)

    def require(
        self,
        channel_id: str,
        parent_channel_id: str | None = None,
        *,
        caller_checked: bool = False,
        public_thread: bool = False,
    ) -> None:
        """Raise ToolError for a target whose readers exclude the calling turn, or
        any target outside the channel the call is held to.

        Call after the platform's caller-permission check. `caller_checked` and
        `public_thread` are as in `allows`."""
        decision = self._decide(
            channel_id,
            parent_channel_id,
            caller_checked=caller_checked,
            public_thread=public_thread,
        )
        if decision:
            return
        if decision.reason in _HELD_REASONS:
            record_authz_denial(Action.READ_CHANNEL, decision.reason)
            raise ChannelReadRefused(_HELD_OUTSIDE_MSG)
        if decision.reason == "agent_unresolved":
            record_authz_denial(Action.READ_CHANNEL, decision.reason)
            raise ChannelReadRefused(_UNRESOLVED_READ_MSG)
        if not self.lists(channel_id, parent_channel_id):
            raise ChannelReadRefused(_HELD_READ_MSG)
        if decision.reason == "own_agents_only":
            raise ChannelReadRefused(_OWN_AGENTS_MSG)
        if (
            decision.reason == "not_a_reader"
            and caller_checked
            and self.origin is not None
            and self.origin.own_dm_reach
            and not self.origin.attended
            and not self.private_run
            and not self.private_job
            and not any(
                i in self.policy.excluded_room_ids
                for i in (channel_id, parent_channel_id)
                if i is not None
            )
            and self.shared_job_hint is not None
        ):
            raise ChannelReadRefused(self.shared_job_hint)
        raise ChannelReadRefused(_inside_msg(self.platform))


# What an impl reads with when no dispatcher loaded a policy (direct test calls).
OPEN_READ_POLICY = ChannelReadPolicy(policy=OPEN_ACCESS_POLICY)


async def load_read_policy(
    runtime: McpRuntime,
    auth: AuthIdentity,
    *,
    origin_context_id: str | None,
    resolve_without_seals: bool = False,
) -> ChannelReadPolicy:
    """Load the tenant policy and, if one was named, the caller's active turn origin.

    With no readers limited the origin is skipped, since no channel read needs
    it; ``resolve_without_seals`` resolves it anyway, for a check against a
    limit a session recorded rather than the current policy.

    The origin must belong to the caller's account and to the agent the token
    executes as: ``agent_id`` for agent-session tokens, ``chat_agent_id`` for
    ordinary chat. A token bound to neither can't claim an origin at all, so a
    limited read with it is judged from outside. An origin that is malformed,
    expired, another account's or another responder's counts as none too.
    A provider turn's signed seals (`AuthIdentity.seal_ids`) stand in for an origin
    it did not name. An agent key minted in a channel needs no origin: its calls run inside
    that channel (`token_channel_id`), and only that channel. While a channel
    is kept to its own agents the executing agent is resolved too.
    """
    policy = await load_channel_policy(runtime, auth)
    agent = (
        await _executing_agent(runtime, auth, policy)
        if needs_executing_agent(policy)
        else AgentRef.none()
    )
    if auth.hold is not None:
        # The credential is the authority: a named origin can neither widen nor
        # be needed, so it is not read.
        return ChannelReadPolicy(
            policy,
            frozenset({auth.hold.channel_id}),
            agent,
            origin_place=hold_place(auth.hold),
            subject=mcp_subject(auth),
            platform=auth.platform or "",
            hold=auth.hold,
        )
    bound = token_channel_id(auth)
    if bound is not None:
        return ChannelReadPolicy(
            policy,
            frozenset({bound}),
            agent,
            origin_place=Place(channel_id=bound),
            subject=mcp_subject(auth),
            platform=auth.platform or "",
        )
    # Readers own are limited too, so an origin that holds a call is resolved.
    if not (any_readers_limited(policy) or resolve_without_seals):
        return ChannelReadPolicy(
            policy, agent=agent, subject=mcp_subject(auth), platform=auth.platform or ""
        )
    origin = await get_verified_origin(runtime, auth, origin_context_id)
    origin = await _held_origin(runtime, auth, policy, agent, origin)
    if origin is None:
        # A provider turn named no origin: its signed seals are the inside, so it
        # reads its own sealed conversations and none sealed elsewhere.
        return ChannelReadPolicy(
            policy,
            auth.seal_ids,
            agent=agent,
            subject=mcp_subject(auth),
            platform=auth.platform or "",
        )
    inside = {origin.parent_channel_id, origin.thread_id}
    if auth.platform == "slack":
        # A Slack thread's rule is keyed by its channel_id:thread_ts form.
        inside.add(f"{origin.parent_channel_id}:{origin.thread_id}")
    private_run, private_job = await _routine_privacy(runtime, auth)
    return ChannelReadPolicy(
        policy,
        frozenset(inside),
        agent,
        origin,
        origin_place=turn_origin_place(origin),
        subject=mcp_subject(auth),
        platform=auth.platform or "",
        private_run=private_run,
        private_job=private_job,
        shared_job_hint=shared_job_hint(
            TEMPLATE_TURN_PROVIDERS.get(auth.token_label or ""), runtime.settings, rooms=True
        ),
    )


async def _routine_privacy(runtime: McpRuntime, auth: AuthIdentity) -> tuple[bool, bool]:
    """Whether the placed run is private, with and without its read proof."""
    if auth.routine_id is None or auth.execution_id is None:
        return False, False
    from daimon.adapters.mcp.tools._call_place import call_place

    place = await call_place(runtime, auth)
    return place.known and place.private_run, place.known and place.private_job


async def require_within_hold(
    runtime: McpRuntime,
    auth: AuthIdentity,
    channel_id: str,
    parent_channel_id: str | None = None,
    *,
    origin_context_id: str | None = None,
) -> None:
    """Refuse a target outside the channel the call is held to, as a read is."""
    read = await load_read_policy(runtime, auth, origin_context_id=origin_context_id)
    if unresolved_reader(read.policy, read.agent):
        raise ToolError(_UNRESOLVED_READ_MSG)
    if not read.lists(channel_id, parent_channel_id):
        raise ToolError(_HELD_READ_MSG)


async def _running_hold(
    runtime: McpRuntime, auth: AuthIdentity, policy: TenantAccessPolicy, agent: AgentRef
) -> Place | None:
    """Where a chat turn of this account and agent running in a channel kept to its own agents
    is, whatever origin the call names; it only narrows (`_held_origin`). A held
    credential runs in its own channel, whatever any turn is doing."""
    if auth.hold is not None:
        return hold_place(auth.hold)
    running = await _held_origin(runtime, auth, policy, agent, None)
    return turn_origin_place(running) if running is not None else None


async def _held_origin(
    runtime: McpRuntime,
    auth: AuthIdentity,
    policy: TenantAccessPolicy,
    agent: AgentRef,
    passed: TurnOriginRow | None,
) -> TurnOriginRow | None:
    """The origin that holds a chat-turn call, else `passed`.

    The signed session grant determines which live execution may hold this
    call, even if the model omits or names another origin. Another session's
    origin never supplies a hold or read authority.
    """
    if (
        not any_own_readers(policy)
        or auth.chat_agent_id is None
        or auth.agent_id is not None
        or auth.platform is None
        or auth.chat_session_id is None
        # An agent of its own channel is held there already.
        or home_hold(policy, agent, None) is not None
        or (passed is not None and home_hold(policy, agent, turn_origin_place(passed)))
    ):
        return passed
    async with runtime.session_factory() as session:
        running = await list_active_origins(
            session,
            tenant_id=auth.tenant_id,
            account_id=auth.account_id,
            platform=auth.platform,
            now=datetime.now(UTC),
        )
    held: dict[str, TurnOriginRow] = {}
    for origin in running:
        responder = derive_agent_uuid(
            tenant_id=auth.tenant_id, ma_agent_id=origin.responder_ma_agent_id
        )
        hold = home_hold(policy, agent, turn_origin_place(origin))
        if (
            responder == auth.chat_agent_id
            and origin.chat_session_id == auth.chat_session_id
            and hold is not None
        ):
            held.setdefault(hold, origin)
    if len(held) > 1:
        raise ToolError(_AMBIGUOUS_HOLD_MSG)
    return next(iter(held.values()), passed)


async def caller_reach_latched(runtime: McpRuntime, auth: AuthIdentity) -> bool:
    """Whether a running turn of this caller's session read a limited room through reach.

    Read from the signed session grant's own origins, so a call that names no origin, or
    another, escapes nothing. A helper's turn takes its asking turn's latch.
    """
    running = await list_running_origins(runtime, auth)
    if any(origin.reach_read for origin in running):
        return True
    asking = [origin.helper_of for origin in running if origin.helper_of is not None]
    if not asking:
        return False
    async with runtime.session_factory() as session:
        for origin_id in asking:
            parent = await get_live_origin(
                session,
                origin_id=origin_id,
                tenant_id=auth.tenant_id,
                platform=auth.platform or "",
                now=datetime.now(UTC),
            )
            if parent is not None and parent.reach_read:
                return True
    return False


async def require_schedulable(runtime: McpRuntime, auth: AuthIdentity) -> None:
    """A turn that read a limited room through reach saves no routine and no timer.

    Their words run later in a turn that the latch does not hold, so they would carry
    what this turn read to wherever that turn posts. A watch needs no check here: its
    owner approves its exact words on a card first.
    """
    if await caller_reach_latched(runtime, auth):
        record_authz_denial(Action.SAVE_ROUTINE, "reach_latched")
        raise ToolError(_REACH_SCHEDULE_MSG)


async def list_running_origins(runtime: McpRuntime, auth: AuthIdentity) -> list[TurnOriginRow]:
    """The active turn origins of the caller's account and executing agent, wherever they run."""
    executing_agent = auth.agent_id or auth.chat_agent_id
    if auth.platform is None or executing_agent is None or auth.chat_session_id is None:
        return []
    async with runtime.session_factory() as session:
        running = await list_active_origins(
            session,
            tenant_id=auth.tenant_id,
            account_id=auth.account_id,
            platform=auth.platform,
            now=datetime.now(UTC),
        )
    return [
        origin
        for origin in running
        if origin.chat_session_id == auth.chat_session_id
        and executing_agent
        == derive_agent_uuid(tenant_id=auth.tenant_id, ma_agent_id=origin.responder_ma_agent_id)
    ]


async def caller_foreign_status(runtime: McpRuntime, auth: AuthIdentity) -> bool | None:
    """Whether the caller is a person from another organisation (Teams), who has no
    1:1 chat with Daimon. It is a fact about the person, so any of their running turns
    says it; None when they have none, so nothing is known."""
    if auth.platform is None:
        return None
    async with runtime.session_factory() as session:
        running = await list_active_origins(
            session,
            tenant_id=auth.tenant_id,
            account_id=auth.account_id,
            platform=auth.platform,
            now=datetime.now(UTC),
        )
    if not running:
        return None
    return any(origin.sender_foreign for origin in running)


async def caller_is_foreign(runtime: McpRuntime, auth: AuthIdentity) -> bool:
    """`caller_foreign_status`, with "nothing known" read as a person who is not."""
    return await caller_foreign_status(runtime, auth) is True


async def get_verified_origin(
    runtime: McpRuntime, auth: AuthIdentity, origin_context_id: str | None
) -> TurnOriginRow | None:
    """The caller's active turn origin, verified as `load_read_policy` describes; None
    when none was named or it is malformed, expired, another account's,
    another responder's, or not granted to the calling provider session."""
    executing_agent = auth.agent_id or auth.chat_agent_id
    if (
        not origin_context_id
        or auth.platform is None
        or executing_agent is None
        or auth.chat_session_id is None
    ):
        return None
    try:
        origin_id = uuid.UUID(origin_context_id)
    except ValueError:
        return None
    async with runtime.session_factory() as session:
        origin = await get_active_origin(
            session,
            origin_id=origin_id,
            tenant_id=auth.tenant_id,
            account_id=auth.account_id,
            platform=auth.platform,
            now=datetime.now(UTC),
        )
    if (
        origin is None
        or origin.chat_session_id != auth.chat_session_id
        or executing_agent
        != derive_agent_uuid(tenant_id=auth.tenant_id, ma_agent_id=origin.responder_ma_agent_id)
    ):
        return None
    if auth.hold is not None and not auth.hold.contains(
        origin.thread_id or origin.parent_channel_id, origin.parent_channel_id
    ):
        # A held credential's named origin can only narrow: one outside its channel is none.
        return None
    return origin


async def get_session_turn_origin(
    runtime: McpRuntime, auth: AuthIdentity, *, session: AsyncSession | None = None
) -> TurnOriginRow | None:
    """The chat turn the calling provider session runs, without the model naming it; None
    outside a chat turn or when the origin belongs to another responder, as the call gate."""
    if auth.platform is None or auth.chat_agent_id is None or auth.chat_session_id is None:
        return None
    async with nullcontext(session) if session is not None else runtime.session_factory() as db:
        origin = await get_session_origin(
            db,
            tenant_id=auth.tenant_id,
            account_id=auth.requester_account_id or auth.account_id,
            platform=auth.platform,
            chat_session_id=auth.chat_session_id,
            now=datetime.now(UTC),
        )
    if origin is None or auth.chat_agent_id != derive_agent_uuid(
        tenant_id=origin.tenant_id, ma_agent_id=origin.responder_ma_agent_id
    ):
        return None
    if auth.hold is not None and not auth.hold.contains(
        origin.thread_id or origin.parent_channel_id, origin.parent_channel_id
    ):
        return None
    return origin
