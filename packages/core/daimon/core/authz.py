"""Authorization decisions for tenant, agent, channel, and tool operations."""

from __future__ import annotations

from collections.abc import Collection, Mapping
from dataclasses import dataclass, field, replace
from enum import StrEnum
from typing import TYPE_CHECKING, Literal

from daimon.core.access_policy import (
    DM_SCOPE_PREFIX,
    TenantAccessPolicy,
    agent_invoker_roles,
    is_invoker_allowed,
    place_thread_id,
    with_public_thread_room,
)
from daimon.core.audience_refusal import AUDIENCE_CONTAINED, audience_refusal
from daimon.core.defaults.metadata import (
    LEGACY_BUILTIN_AGENT_NAME,
    MA_METADATA_KEY_NAME,
    MA_METADATA_KEY_READER_OF,
    MA_METADATA_KEY_READER_SOURCE,
    is_renamed_seeded_record,
)
from daimon.core.permissions import (
    AgentPermissions,
    ChannelPermissions,
    agent_permissions,
    any_agent_rules,
    any_own_readers,
    channel_permissions,
    channel_rule,
    crosses_home,
    held_to,
    limited_under,
    needs_executing_agent,
    outside_runs_in,
    post_refusal,
    readable_from,
    ruled_agents,
    run_refusal,
    sealed_outside,
    session_homes,
    session_readable_from,
)
from daimon.core.turn_hold import TurnHold

if TYPE_CHECKING:
    from daimon.core.channel_audience import ChannelAudience


class Action(StrEnum):
    """What the subject wants to do."""

    # A platform turn's caller gates: the reply target's writers, then the
    # invoker allowlist. Runs before the agent is known.
    START_TURN = "start_turn"
    # Run a resolved agent here (a turn, a routine fire, a handoff binding).
    RUN_AGENT = "run_agent"
    # Save (create or update) a routine for an agent: RUN_AGENT at the
    # routine's destination, but only once a non-empty name of the agent has
    # a rule (an empty name never gives a routine one). `Place.channel_id`
    # is the destination channel (None for a Discord thread or no
    # destination) and `parent_channel_id` the channel it posts into.
    SAVE_ROUTINE = "save_routine"
    # Edit a workflow's draft, run it, or publish it (becoming its run-as person): decided
    # as SAVE_ROUTINE for each agent it uses, at its home channel. The workflow's own roles
    # (`workflow_access`) are checked by the caller first.
    EDIT_WORKFLOW = "edit_workflow"
    RUN_WORKFLOW = "run_workflow"
    PUBLISH_WORKFLOW = "publish_workflow"
    # Answer a workflow's wait (approve, reject, reply): the wait checks its addressees.
    DECIDE_WAIT = "decide_wait"
    # Approve a workflow's grants: current human admins only.
    GRANT_WORKFLOW = "grant_workflow"
    # Change what an agent reaches: keys, connectors, MCP servers, prompt,
    # tools, skills, repo binding.
    CONFIGURE = "configure"
    # Post into a channel, thread or conversation as the executing agent. With
    # no agent (`AgentRef.none()`) only the writers rule is decided: an adapter's own
    # notice around a turn, or a routine's delivery post.
    POST = "post"
    # Run or deliver a routine on its creator's behalf: only while the creator
    # may still start a turn (the invoker allowlist and optional admin bypass). A
    # routine with no recorded creator speaks for no one.
    ACT_FOR_CREATOR = "act_for_creator"
    # Send a direct message to a workspace member as the executing agent.
    DIRECT_MESSAGE = "direct_message"
    # Create an agent from the calling turn; `agent` is the one it executes as.
    CREATE_AGENT = "create_agent"
    # Publish a report, notebook or blog, or change daimon's server-wide
    # identity, from the calling turn: seen outside every channel, so judged as
    # a post outside them, unless the requester approved it (`Request.approved`).
    PUBLISH = "publish"
    # Change what a possibly shared agent runs or reaches: a spec edit, an
    # attachment replace/remove, or a posted-token contribution
    # (`daimon.core.operation_policy`). Decided per `Request.operation_family`
    # on `Request.reach`, each family in its own fixed order.
    CHANGE_SHARED_AGENT = "change_shared_agent"
    # Copy an agent.
    FORK = "fork"
    # Make an agent the default of one channel (`Place.channel_id`).
    BIND_CHANNEL_DEFAULT = "bind_channel_default"
    # Mint a coding-tool token for an agent, bound to `Place.channel_id` (no
    # channel: unbound).
    MINT_CODING_TOKEN = "mint_coding_token"
    # Set or clear the environment of one channel (`Place.channel_id`; None is
    # the workspace default). `open_network` says the environment it leaves
    # the channel in has unrestricted networking.
    SET_CHANNEL_ENVIRONMENT = "set_channel_environment"
    # Set one channel's rule (`Place.channel_id`).
    SET_CHANNEL_RULE = "set_channel_rule"
    SET_APPROVAL_GATE = "set_approval_gate"
    # Set one agent's rule.
    SET_AGENT_RULE = "set_agent_rule"
    # Change a workspace-wide access setting: who may start turns, DMs, DM memory,
    # typed @mentions (`daimon.core.workspace_settings`).
    SET_WORKSPACE_SETTINGS = "set_workspace_settings"
    # Read how the workspace's integrations stand (GitHub, MCP sign-ins) or manage its
    # operator tokens: server admins only, never an agent key or a client.
    MANAGE_INTEGRATIONS = "manage_integrations"
    # Archive the copy a channel kept to its own agents was given, as it opens.
    ARCHIVE_CHANNEL_COPY = "archive_channel_copy"
    # Administer agents beyond their own setup: who owns one, archiving one, the
    # skill library, the environments. Server admins only.
    MANAGE_AGENTS = "manage_agents"
    # Set, clear or raise the budget of one channel (`Place.channel_id`).
    SET_CHANNEL_BUDGET = "set_channel_budget"
    # Set support limits, menus and the request channel, or settle a request by hand.
    SET_SUPPORT = "set_support"
    # Add or remove the extra skills one channel's turns run with (`Place.channel_id`).
    SET_CHANNEL_SKILLS = "set_channel_skills"
    # Set or clear an agent's third-party MCP tool rule: current human admins only.
    SET_AGENT_TOOL_RULE = "set_agent_tool_rule"
    # Set or clear one agent's tool rule for a parent channel.
    SET_CHANNEL_AGENT_TOOL_RULE = "set_channel_agent_tool_rule"
    # Turn built-in sandbox tools on or off for one routine's own runs:
    # current human admins only, never the routine's owner as such.
    SET_ROUTINE_SANDBOX_TOOLS = "set_routine_sandbox_tools"
    SET_CONTEXT_PROVIDER = "set_context_provider"
    # Hand a thread's conversation to another agent (`Place` is the thread).
    # Writers and the invoker allowlist as START_TURN, then RUN_AGENT on the
    # handoff surface, then who may bring that agent here: anyone when it is
    # scoped to this channel (`Request.answers_here`, a rule naming it, or one
    # of the channel's own agents); otherwise a server admin unless the
    # place's readers are limited.
    HAND_OFF = "hand_off"
    # Ask another agent from a turn (`daimon.core.helpers`): RUN_AGENT, then who may
    # bring that agent here, as HAND_OFF decides it (`Request.answers_here`, `reach`).
    ASK_AGENT = "ask_agent"
    # Read a channel's content.
    READ_CHANNEL = "read_channel"
    # Read or continue a recorded session's transcript.
    READ_SESSION = "read_session"
    # Add to a recorded session's transcript (continue_turn, ask(handle)).
    CONTINUE_SESSION = "continue_session"


class Surface(StrEnum):
    """Where the result of the action lands, which decides the admin exemption."""

    CHANNEL = "channel"  # a channel or thread other members see
    DM = "dm"  # a platform DM with the bot: only the person sees it
    HUB = "hub"  # a person's own hub session: only they see it
    AGENT_CHAT = "agent_chat"  # an agent-key or bearer call
    ROUTINE = "routine"  # a scheduled run posting into a channel
    WORKFLOW = "workflow"  # a workflow run, by hand, scheduled or from a webhook
    HANDOFF = "handoff"  # a task handed to another agent in a thread
    CONFIG = "config"  # a configuration write (request tool, form, OAuth, direct tool)
    WEB = "web"  # the web app's chat: only the person sees it, but in no workspace channel


#: Surfaces whose output reaches only the acting admin.
#: Every action that changes a channel or an agent. Allowed only from inside a private
#: channel, or its own agent's channel (`sealed_outside`), for admins too. A caller passes the
#: real policy, the `place` of the channel and the `agent` it changes, or this cannot see them.
SEALED_SETTINGS_ACTIONS = frozenset(
    {
        Action.CONFIGURE,
        Action.CHANGE_SHARED_AGENT,
        Action.MINT_CODING_TOKEN,
        Action.SET_CHANNEL_ENVIRONMENT,
        Action.SET_CHANNEL_RULE,
        Action.SET_APPROVAL_GATE,
        Action.SET_AGENT_RULE,
        Action.ARCHIVE_CHANNEL_COPY,
        Action.MANAGE_AGENTS,
        Action.SET_CHANNEL_BUDGET,
        Action.SET_CHANNEL_SKILLS,
        Action.SET_AGENT_TOOL_RULE,
        Action.SET_CHANNEL_AGENT_TOOL_RULE,
    }
)

_ADMIN_ONLY_SURFACES = frozenset({Surface.DM, Surface.HUB})


@dataclass(frozen=True)
class Subject:
    """Who is acting.

    ``is_admin`` is the caller's trusted admin signal for this surface (see the
    module docstring); a caller that never trusts an admin -- an agent key, a
    bearer token -- passes False. ``platform_user_id`` is None for a token with
    no person behind it.
    """

    is_admin: bool = False
    platform_user_id: str | None = None
    # The caller holds an agent-scoped key: never exempt as an admin, whoever
    # minted it, because the key is long-lived and its role may be stale.
    via_agent_key: bool = False
    role_ids: tuple[str, ...] = ()
    verified_membership: bool | None = None
    # Membership was re-read from the platform for this decision, not served
    # from cache. Only `resolve_subject(require_fresh=True)` sets it.
    membership_fresh: bool = False
    # The requester belongs to another organisation (or the platform could not
    # say): never an admin, and refused everything outside the held channel.
    client: bool = False
    # Where the request verifiably started, for a change to a private channel or
    # its own agent (`sealed_outside`): the channel and thread of the panel, or of
    # the chat turn. Empty for the web app, the hub and a DM. Never read for an
    # agent key, which keeps an old origin.
    origin_channel_ids: frozenset[str] = frozenset()
    # The deployment operator's own CLI: no person's request, the recovery path.
    operator: bool = False
    # A configured Discord resolver was asked and could not confirm membership.
    # Used for refusal copy after a check, never as evidence of access.
    membership_lookup_failed: bool = False

    @property
    def inside(self) -> frozenset[str]:
        """The channels this request is inside; none for an agent key."""
        return frozenset() if self.via_agent_key else self.origin_channel_ids


def holds_agent_roles(
    policy: TenantAccessPolicy, agent_names: tuple[str | None, ...], subject: Subject
) -> bool:
    """True when `subject` is a freshly verified member holding every role the agent needs.

    This is what lets a role-gated agent run unattended for its owner. No admin
    bypass: an admin without the role does not qualify, and cached membership
    never does.
    """
    roles = agent_invoker_roles(policy, agent_names)
    return (
        subject.membership_fresh
        and subject.verified_membership is True
        and subject.platform_user_id is not None
        and not subject.client
        and all(set(subject.role_ids).intersection(required) for required in roles)
        and is_invoker_allowed(
            policy,
            external_user_id=subject.platform_user_id,
            is_admin=False,
            role_ids=subject.role_ids,
            verified_membership=subject.verified_membership,
        )
    )


@dataclass(frozen=True)
class AgentRef:
    """The agent the action is about.

    ``names`` holds every name a pin may be keyed by. ``resolved`` is False
    when the target should exist but couldn't be found (a vanished or legacy
    target), which fails closed under any pin. ``present`` is False when there
    is no agent at all -- the deployment operator's own call.
    """

    names: tuple[str | None, ...] = ()
    resolved: bool = True
    present: bool = True
    # What the agent rules say of it. Filled in by `authorize` from the
    # policy; never pass it.
    permissions: AgentPermissions = field(default_factory=AgentPermissions)

    @classmethod
    def of(cls, *names: str | None) -> AgentRef:
        return cls(names=tuple(names))

    @classmethod
    def unresolved(cls) -> AgentRef:
        return cls(resolved=False)

    @classmethod
    def none(cls) -> AgentRef:
        return cls(present=False)


@dataclass(frozen=True)
class Place:
    """Where the action happens or lands.

    ``channel_id`` is the conversation (a thread's own id for a thread);
    ``parent_channel_id`` is the channel a thread sits under. Both None is no
    channel: a DM or a headless call. ``own_dm`` marks the requester's own 1:1
    conversation with the bot (the caller has verified membership).
    """

    channel_id: str | None = None
    parent_channel_id: str | None = None
    category_id: str | None = None
    category_unresolved: bool = False
    own_dm: bool = False
    # A setup conversation's thread: the built-in agent answers it to set the
    # channel up, so it runs there even in a channel kept to its own agents.
    setup_thread: bool = False
    # A thread whose parent channel isn't known (a routine saved before its
    # parent was recorded): while some channel's readers are own it may lie in one.
    parent_unresolved: bool = False
    # The platform's live word that `channel_id` is a public thread under
    # `parent_channel_id`: it lies in its parent's room even before the room facts list it
    # (a new or archived thread; `with_public_thread_room`).
    public_thread: bool = False
    # What the channel rules say here. Filled in by `authorize` from the
    # policy; never pass it.
    permissions: ChannelPermissions = field(default_factory=ChannelPermissions)

    @classmethod
    def from_origin(
        cls, *, parent_channel_id: str | None, thread_id: str | None, setup_thread: bool = False
    ) -> Place:
        """The place a recorded turn origin stands for.

        A private DM conversation's scope id (``dm:…``) stands in for its
        thread id; a DM runs in no workspace channel, so it is outside every
        agent rule, as ``admit(is_dm=True)`` treats it. A channel timer's scope
        (``ch:…``) is no thread: the turn runs in its parent channel.
        """
        thread_id = place_thread_id(thread_id)
        if thread_id is not None and thread_id.startswith(DM_SCOPE_PREFIX):
            return cls()
        return cls(
            channel_id=thread_id or parent_channel_id,
            parent_channel_id=parent_channel_id,
            setup_thread=setup_thread,
        )


@dataclass(frozen=True)
class SessionFacts:
    """What a recorded session says about where it ran (READ_SESSION only).

    ``owned`` is whether the session belongs to the caller's own account;
    ``private`` marks a DM conversation (the private-DM stamp, a ``dm:``
    scope, a Slack IM or a Teams personal chat), which no one else ever reads.
    ``channel`` / ``thread`` are the stamps it was created with,
    ``seal_ids`` every id that limited its readers, and ``legacy_thread_id`` the thread
    an unstamped (pre-stamp) session ran on, if any.
    """

    channel: str | None = None
    thread: str | None = None
    seal_ids: frozenset[str] = frozenset()
    legacy_thread_id: str | None = None
    owned: bool = True
    private: bool = False


OperationFamily = Literal["spec", "attachment", "posted_token"]


@dataclass(frozen=True)
class AgentReach:
    """Facts about the agent used by mutation policy."""

    managed: bool = False
    reachable: bool = False
    # The caller is the agent's recorded owner (`daimon.core.stores.agent_owners`).
    owned: bool = False


DenyReason = Literal[
    "writers_none",
    "invoker_not_allowed",
    "runs_elsewhere",
    "agent_unresolved",
    "dm_recipient_not_requester",
    "admin_required",
    "agent_has_rule",
    "not_a_reader",
    "not_owner",
    "managed_agent",
    "own_agents_only",
    "needs_approval",
    # The requester is from another organisation: the action is not theirs to take.
    "client_requester",
    # The target lies outside the channel the turn is held to.
    "outside_hold",
    # A client's call named no origin channel to be held to.
    "origin_required",
    # A change to a private channel or its own agent must come from inside the channel.
    "sealed_channel",
    # POST: the destination may be read by outsiders and the execution is not held to it.
    "audience_contained",
    # POST, DIRECT_MESSAGE: this turn read a limited room through own-DM reach, so it
    # posts and sends to its own person's DM only.
    "reach_latched",
]


@dataclass(frozen=True)
class Decision:
    """ALLOW, or DENY with the reason the caller renders into its own copy."""

    allowed: bool
    reason: DenyReason | None = None

    def __bool__(self) -> bool:
        return self.allowed


ALLOW = Decision(True)


def _deny(reason: DenyReason) -> Decision:
    return Decision(False, reason)


@dataclass(frozen=True)
class OwnDmRead:
    """What lets a DM turn read a limited room its person can read themselves.

    Built by a caller that holds both facts: the turn's server-set capability (the turn
    origin's `own_dm_reach`, recorded at admission) and `checked`, the exact channel or thread
    ids whose live View, History and thread membership it checked for the caller in this
    very call. `platform` is the turn origin's. `whole` is whether it may
    read all its person can: they started the turn, or it is their private job's run with its
    proof (`routine_approval.private_run`). Never built from a model-supplied value.
    """

    platform: str
    checked: frozenset[str]
    whole: bool = False


@dataclass(frozen=True)
class Request:
    """One authorization question. Built by `authorize`'s keyword form."""

    subject: Subject
    action: Action
    surface: Surface = Surface.CHANNEL
    agent: AgentRef = field(default_factory=AgentRef.none)
    place: Place = field(default_factory=Place)
    recipient_id: str | None = None
    origin_channel_ids: frozenset[str] = frozenset()
    # Where the calling turn runs, from a verified turn origin (POST,
    # DIRECT_MESSAGE, SAVE_ROUTINE); None when the call named none.
    origin: Place | None = None
    session: SessionFacts | None = None
    operation_family: OperationFamily | None = None
    reach: AgentReach | None = None
    open_network: bool = False
    # HAND_OFF: the channel/workspace cascade already sends this place's
    # parent channel to the agent.
    answers_here: bool = False
    # HAND_OFF: every id that limited the readers of a live session in the
    # thread, as the sessions recorded it. A limit lifted since still counts.
    recorded_seal_ids: frozenset[str] = frozenset()
    # PUBLISH: the requester approved this very call on a card, as the caller
    # verified (`daimon.core.publish_gate`).
    approved: bool = False
    # The channel the calling turn is held to; None for an unheld call.
    hold: TurnHold | None = None
    # The agent is the one answering the caller's own chat turn (host-verified from the
    # turn's credential, never a model-supplied id).
    answering: bool = False
    # MINT_CODING_TOKEN: the subject owns the target agent, read live by the caller
    # (`daimon.core.agent_ownership.owns_agent`), never from a panel snapshot.
    owned_by_caller: bool = False
    # POST: the destination's audience, read by a caller that enforces `audience_hold`
    # (`daimon.core.audience_gate.audience_fact`). None: the audience is not checked.
    audience: ChannelAudience | None = None
    # READ_CHANNEL: the own-DM reach evidence; None for every caller that has none.
    own_dm_read: OwnDmRead | None = None
    # POST, DIRECT_MESSAGE: the calling turn read a limited room through own-DM reach.
    reach_latched: bool = False
    # RUN_AGENT on the hub: an admin approved sharing the agent with this person, read fresh
    # by the caller (`daimon.core.connections.access.agents_shared`). No other surface reads it.
    shared: bool = False


#: What a client requester may never do, whatever its place or surface.
_CLIENT_REFUSED_ACTIONS = frozenset(
    {
        Action.DIRECT_MESSAGE,
        Action.SAVE_ROUTINE,
        Action.EDIT_WORKFLOW,
        Action.RUN_WORKFLOW,
        Action.PUBLISH_WORKFLOW,
        Action.DECIDE_WAIT,
        Action.GRANT_WORKFLOW,
        Action.ACT_FOR_CREATOR,
        Action.CREATE_AGENT,
        Action.CONFIGURE,
        Action.CHANGE_SHARED_AGENT,
        Action.FORK,
        Action.BIND_CHANNEL_DEFAULT,
        Action.MINT_CODING_TOKEN,
        Action.SET_CHANNEL_ENVIRONMENT,
        Action.SET_CHANNEL_RULE,
        Action.SET_AGENT_RULE,
        Action.SET_WORKSPACE_SETTINGS,
        Action.MANAGE_INTEGRATIONS,
        Action.MANAGE_AGENTS,
        Action.SET_CHANNEL_BUDGET,
        Action.SET_SUPPORT,
        Action.SET_CHANNEL_SKILLS,
        Action.SET_AGENT_TOOL_RULE,
        Action.SET_CHANNEL_AGENT_TOOL_RULE,
        Action.ARCHIVE_CHANNEL_COPY,
    }
)

#: Surfaces a client may never start a turn or run an agent on: everything but a channel.
_CLIENT_REFUSED_SURFACES = frozenset(
    {Surface.DM, Surface.HUB, Surface.AGENT_CHAT, Surface.ROUTINE, Surface.WORKFLOW}
)

#: What a held turn may not do at all, client or not.
_HOLD_REFUSED_ACTIONS = frozenset(
    {
        Action.DIRECT_MESSAGE,
        Action.SAVE_ROUTINE,
        Action.CREATE_AGENT,
        Action.EDIT_WORKFLOW,
        Action.PUBLISH_WORKFLOW,
        Action.GRANT_WORKFLOW,
    }
)


#: Saved or run for an agent at a destination, as a routine is.
_SAVES_FOR_AGENT = frozenset(
    {
        Action.SAVE_ROUTINE,
        Action.EDIT_WORKFLOW,
        Action.RUN_WORKFLOW,
        Action.PUBLISH_WORKFLOW,
    }
)

#: What a client may do only from a named origin channel, so it needs a hold.
_ORIGIN_BOUND_ACTIONS = frozenset(
    {Action.READ_CHANNEL, Action.POST, Action.READ_SESSION, Action.CONTINUE_SESSION}
)


def _inside_hold(hold: TurnHold, at: Place) -> bool:
    return not at.own_dm and hold.contains(at.channel_id, at.parent_channel_id)


def _session_inside_hold(hold: TurnHold, facts: SessionFacts) -> bool:
    if hold.relay:
        return False
    if facts.private:
        return False
    if facts.thread is not None:
        return hold.contains(facts.thread, facts.channel)
    return hold.contains(facts.channel if facts.channel is not None else facts.legacy_thread_id)


def _client_refusal(req: Request) -> Decision | None:
    if req.action in _CLIENT_REFUSED_ACTIONS:
        return _deny("client_requester")
    if req.action in (Action.START_TURN, Action.RUN_AGENT) and (
        req.surface in _CLIENT_REFUSED_SURFACES
    ):
        return _deny("client_requester")
    if req.action is Action.PUBLISH and not req.approved:
        return _deny("needs_approval")
    if req.hold is None and req.action in _ORIGIN_BOUND_ACTIONS:
        return _deny("origin_required")
    return None


def _hold_refusal(req: Request, hold: TurnHold) -> Decision | None:
    if req.action in _HOLD_REFUSED_ACTIONS:
        return _deny("outside_hold")
    if req.action in (Action.READ_CHANNEL, Action.POST):
        return None if _inside_hold(hold, req.place) else _deny("outside_hold")
    if req.action is Action.PUBLISH and not req.approved:
        return _deny("needs_approval")
    if req.action in (Action.READ_SESSION, Action.CONTINUE_SESSION):
        facts = req.session or SessionFacts()
        return None if _session_inside_hold(hold, facts) else _deny("outside_hold")
    return None


def _held_refusal(req: Request) -> Decision | None:
    """A client's or a held turn's refusal, decided before any admin exemption
    and before every no-rules ALLOW, so no policy can relax it."""
    if req.subject.client:
        refused = _client_refusal(req)
        if refused is not None:
            return refused
    if req.hold is not None:
        return _hold_refusal(req, req.hold)
    return None


def _outside_rule(agent: AgentRef, place: Place) -> bool:
    return outside_runs_in(agent.permissions, place.channel_id, place.parent_channel_id)


def _origin_permissions(req: Request) -> ChannelPermissions | None:
    return req.origin.permissions if req.origin is not None else None


def _held_to(agent: AgentRef, origin: Place | None) -> str | None:
    return held_to(agent.permissions, origin.permissions if origin is not None else None)


def unresolved_reader(policy: TenantAccessPolicy, agent: AgentRef) -> bool:
    """Whether a call executes as an agent that can't be found while the policy judges calls
    by their agent: it may be a channel's own, held there, so it reads nothing. Pure.

    `READ_CHANNEL` and `READ_SESSION` refuse it; a channel list names nothing for it.
    """
    return agent.present and not agent.resolved and needs_executing_agent(policy)


def holds_limited_readers(policy: TenantAccessPolicy, channel: str, *places: Place | None) -> bool:
    """Whether `channel`, or a thread under it, has limited readers: a Slack
    ``channel:ts`` by its id, a Discord thread only when one of `places` names it."""
    threads = [
        at.channel_id
        for at in places
        if at is not None and at.parent_channel_id == channel and at.channel_id is not None
    ]
    return limited_under(policy, channel, threads)


def _scoped_here(req: Request) -> bool:
    """The agent belongs in this place without anyone's say-so.

    The channel answers with it, its rule names this channel, or it is one of
    the channel's own agents.
    """
    agent, place = req.agent, req.place
    if req.answers_here:
        return True
    if (
        place.channel_id is not None
        and agent.permissions.runs_in
        and not _outside_rule(agent, place)
    ):
        return True
    here = place.permissions.home
    return here is not None and agent.permissions.home == here


def _decide_hand_off(policy: TenantAccessPolicy, req: Request) -> Decision:
    started = _decide(policy, replace(req, action=Action.START_TURN))
    if not started:
        return started
    if not req.agent.present:
        return _deny("agent_unresolved")
    # The handoff surface is shared, so no admin exemption from the agent rule.
    ran = _decide(policy, replace(req, action=Action.RUN_AGENT, surface=Surface.HANDOFF))
    if not ran:
        return ran
    return _brought_here(req)


def _brought_here(req: Request) -> Decision:
    """Who may bring the agent to this place: anyone when it is scoped here, else an
    admin or, for a person's own turn, the agent's owner."""
    subject = req.subject
    if _scoped_here(req):
        return ALLOW
    if subject.is_admin and not subject.via_agent_key:
        return ALLOW
    # A person may hand this thread to an agent they own (a copy they made), routed
    # anywhere or nowhere: the binding is this thread only. `reach.owned` is read from
    # the owner rows by the caller, never claimed.
    reach = req.reach
    if (
        reach is not None
        and reach.owned
        and subject.platform_user_id is not None
        and not subject.via_agent_key
        and not subject.client
        and req.hold is None
    ):
        return ALLOW
    return _deny("admin_required")


def _writers_none(place: Place) -> bool:
    return place.permissions.writers == "none"


def _decide_shared_agent_change(req: Request) -> Decision:
    """The shared-agent mutation table (`daimon.core.operation_policy`).

    A posted-token write always passes. A spec edit refuses a managed agent even
    for an admin, then passes an admin or the agent's owner; an attachment write
    passes an admin before the managed check, then the owner. Every other target
    needs an admin.
    """
    reach = req.reach or AgentReach()
    owner = reach.owned and not req.subject.via_agent_key and not req.subject.client
    if req.operation_family == "posted_token":
        return ALLOW
    if req.operation_family == "spec":
        if reach.managed:
            return _deny("managed_agent")
        if req.subject.is_admin or owner:
            return ALLOW
    else:
        if req.subject.is_admin:
            return ALLOW
        if reach.managed:
            return _deny("managed_agent")
        if owner:
            return ALLOW
    return _deny("admin_required")


def own_read(policy: TenantAccessPolicy, req: Request) -> bool:
    """Own-DM reach: the only way past `not_a_reader` for a turn outside the room.

    Needs the adapter's evidence for this exact target on Discord, and a person (never an
    agent key or a client) whose turn the caller verified. The caller built the evidence
    only for a turn whose origin holds the capability. A room kept to its own agents stays
    shut. A limit the room facts made is lifted for a chat and a job alike, excluded or not,
    as before. A limit an admin set by hand is lifted only for a person's own attended chat
    or private job (`whole`), and not for an excluded room or one under an excluded room.
    """
    evidence = req.own_dm_read
    place = _placed(policy, req.place)
    ids = tuple(i for i in (place.channel_id, place.parent_channel_id) if i is not None)
    return (
        evidence is not None
        and evidence.platform == "discord"
        and place.channel_id is not None
        and place.channel_id in evidence.checked
        and not place.permissions.keeps_content
        and (
            all(channel_rule(policy, i).readers == "any" for i in ids)
            or (evidence.whole and not any(i in policy.excluded_room_ids for i in ids))
        )
        and req.subject.platform_user_id is not None
        and not req.subject.via_agent_key
        and not req.subject.client
        and req.hold is None
    )


def _channel_bound(agent: AgentRef) -> bool:
    """An agent ruled to channels without the web chat. Naming the web chat in every
    rule lets it answer there, unless it is a channel's own agent (`_decide`)."""
    return agent.permissions.keeps_off_web


def _decide(policy: TenantAccessPolicy, req: Request) -> Decision:
    if req.subject.client or req.hold is not None:
        # No administrator authority applies to a client or a held request.
        req = replace(req, subject=replace(req.subject, is_admin=False), shared=False)
        refused = _held_refusal(req)
        if refused is not None:
            return refused
    subject, agent, place = req.subject, req.agent, req.place
    admin_only_surface = req.surface in _ADMIN_ONLY_SURFACES

    if req.action is Action.START_TURN:
        if _writers_none(place):
            return _deny("writers_none")
        if subject.platform_user_id is not None and not is_invoker_allowed(
            policy,
            external_user_id=subject.platform_user_id,
            is_admin=subject.is_admin,
            role_ids=subject.role_ids,
            verified_membership=subject.verified_membership,
        ):
            return _deny("invoker_not_allowed")
        return ALLOW

    if req.action is Action.ACT_FOR_CREATOR:
        if subject.platform_user_id is None or not is_invoker_allowed(
            policy,
            external_user_id=subject.platform_user_id,
            is_admin=subject.is_admin,
            role_ids=subject.role_ids,
            verified_membership=subject.verified_membership,
        ):
            return _deny("invoker_not_allowed")
        return ALLOW

    if req.action is Action.RUN_AGENT:
        roles = agent_invoker_roles(policy, agent.names)
        if roles and (
            (req.surface is Surface.ROUTINE and not holds_agent_roles(policy, agent.names, subject))
            or subject.platform_user_id is None
            or subject.verified_membership is not True
            or not all(set(subject.role_ids).intersection(required) for required in roles)
            or not is_invoker_allowed(
                policy,
                external_user_id=subject.platform_user_id,
                is_admin=subject.is_admin,
                role_ids=subject.role_ids,
                verified_membership=subject.verified_membership,
            )
        ):
            return _deny("invoker_not_allowed")
        # A web chat is in no channel, so an agent kept to channels never answers there,
        # whoever asks, unless every rule on it names the web chat.
        if req.surface is Surface.WEB and agent.resolved:
            # A channel's own agent answers only in its home, even with "web" in its rule.
            if _channel_bound(agent) or agent.permissions.home is not None:
                return _deny("runs_elsewhere")
            if agent.permissions.runs_in:
                return ALLOW
        if (
            (
                (subject.is_admin and admin_only_surface)
                or (req.shared and req.surface is Surface.HUB)
            )
            and subject.platform_user_id is not None
            and not subject.via_agent_key
            # a channel's own agent answers only in its home, admins included.
            and not (agent.present and agent.permissions.home is not None)
        ):
            return ALLOW
        if not agent.present:
            return ALLOW
        if not agent.resolved:
            if place.permissions.home is not None and not place.setup_thread:
                return _deny("own_agents_only")
            return _deny("agent_unresolved") if any_agent_rules(policy) else ALLOW
        refusal = run_refusal(agent.permissions, place.permissions, setup_thread=place.setup_thread)
        return ALLOW if refusal is None else _deny(refusal)

    if req.action is Action.GRANT_WORKFLOW:
        human = subject.platform_user_id is not None and not subject.via_agent_key
        return ALLOW if subject.is_admin and human else _deny("admin_required")

    if req.action is Action.DECIDE_WAIT:
        return ALLOW

    if req.action in _SAVES_FOR_AGENT:
        if agent_invoker_roles(policy, agent.names) and not holds_agent_roles(
            policy, agent.names, subject
        ):
            return _deny("invoker_not_allowed")
        here = place.permissions.home
        if here is not None and agent.permissions.home != here:
            return _deny("own_agents_only")
        # Saved from inside C: the result stays in C.
        if req.origin is not None and req.origin.permissions.home not in (
            None,
            here,
        ):
            return _deny("own_agents_only")
        ruled = ruled_agents(policy)
        if not any(name in ruled for name in agent.names if name):
            return ALLOW
        # Straight into a channel its rule names: a thread under one is
        # refused, as a fire can't always tell its parent.
        if _outside_rule(agent, Place(channel_id=place.channel_id)):
            return _deny("runs_elsewhere")
        return ALLOW

    if req.action is Action.CONFIGURE:
        if (subject.is_admin and not subject.via_agent_key) or not any_agent_rules(policy):
            return ALLOW
        if not agent.resolved:
            return _deny("agent_unresolved")
        if _outside_rule(agent, place):
            return _deny("runs_elsewhere")
        return ALLOW

    if req.action is Action.BIND_CHANNEL_DEFAULT:
        if _outside_rule(agent, place):
            return _deny("runs_elsewhere")
        if agent.present and crosses_home(agent.permissions, place.permissions):
            return _deny("own_agents_only")
        return ALLOW

    if req.action is Action.SET_CHANNEL_ENVIRONMENT:
        return ALLOW if subject.is_admin and not subject.via_agent_key else _deny("admin_required")

    if req.action in (
        Action.ARCHIVE_CHANNEL_COPY,
        Action.SET_CHANNEL_RULE,
        Action.SET_APPROVAL_GATE,
        Action.SET_AGENT_RULE,
        Action.SET_WORKSPACE_SETTINGS,
        Action.MANAGE_INTEGRATIONS,
        Action.MANAGE_AGENTS,
    ):
        # none, even on their own channel.
        if subject.is_admin and not subject.via_agent_key:
            return ALLOW
        return _deny("admin_required")

    if req.action is Action.SET_AGENT_TOOL_RULE:
        return ALLOW if subject.is_admin and not subject.via_agent_key else _deny("admin_required")

    if req.action is Action.SET_CHANNEL_AGENT_TOOL_RULE:
        return ALLOW if subject.is_admin and not subject.via_agent_key else _deny("admin_required")

    if req.action in (
        Action.SET_ROUTINE_SANDBOX_TOOLS,
        Action.SET_CONTEXT_PROVIDER,
    ):
        return ALLOW if subject.is_admin and not subject.via_agent_key else _deny("admin_required")

    if req.action in (
        Action.SET_CHANNEL_BUDGET,
        Action.SET_SUPPORT,
        Action.SET_CHANNEL_SKILLS,
    ):
        # Money, and what a shared agent may do, stay with server admins; an
        # admin's own agent key keeps the rights it always had.
        return ALLOW if subject.is_admin else _deny("admin_required")

    if req.action is Action.MINT_CODING_TOKEN:
        # A server admin, or the owner of this agent (the key then acts as the owner,
        # never as an admin). Never an agent key, never a client (refused earlier).
        may_mint = subject.is_admin or req.owned_by_caller
        return ALLOW if may_mint and not subject.via_agent_key else _deny("admin_required")

    if req.action is Action.POST:
        # A turn that read a limited room through reach posts only into its own DM.
        if req.reach_latched and not place.own_dm:
            return _deny("reach_latched")
        if req.audience is not None and (
            audience_refusal(req.audience, req.hold, place.channel_id, place.parent_channel_id)
            == AUDIENCE_CONTAINED
        ):
            return _deny("audience_contained")
        # A caller with no agent (the CLI, an operator token) is input: only
        # the writers rule stops it.
        if not agent.present:
            return _deny("writers_none") if _writers_none(place) else ALLOW
        origin = req.origin
        refusal = post_refusal(
            agent.permissions,
            place.permissions,
            origin.permissions if origin is not None else None,
            setup_origin=origin is not None and origin.setup_thread,
        )
        if refusal == "writers_none":
            return _deny("writers_none")
        if refusal == "own_agents_only":
            return _deny("own_agents_only" if agent.resolved else "agent_unresolved")
        if place.own_dm or not any_agent_rules(policy):
            return ALLOW
        if not agent.resolved:
            return _deny("agent_unresolved")
        return ALLOW if refusal is None else _deny(refusal)

    if req.action is Action.DIRECT_MESSAGE:
        if req.reach_latched and (
            subject.platform_user_id is None or req.recipient_id != subject.platform_user_id
        ):
            return _deny("reach_latched")
        if not agent.present:
            return ALLOW
        recipients = agent.permissions.direct_messages(_origin_permissions(req))
        if recipients == "none":
            return _deny("own_agents_only")
        if not any_agent_rules(policy):
            return ALLOW
        if not agent.resolved:
            return _deny("agent_unresolved")
        if recipients == "requester" and req.recipient_id != subject.platform_user_id:
            return _deny("dm_recipient_not_requester")
        return ALLOW

    if req.action is Action.CREATE_AGENT:
        # A new agent is nobody's own: what a call held to C wrote into it would
        # answer outside C. An unresolved agent may be C's own, so it fails closed.
        if not agent.resolved and any_own_readers(policy):
            return _deny("agent_unresolved")
        if not agent.permissions.creates_agents(_origin_permissions(req)):
            return _deny("own_agents_only")
        return ALLOW

    if req.action is Action.PUBLISH:
        # Wherever a post outside the channel is refused, admins included, the
        # requester's own approval is needed: a link is read by whoever holds
        # it, never only the acting admin.
        if not agent.resolved and needs_executing_agent(policy):
            return _deny("agent_unresolved")
        if agent.permissions.publishes(_origin_permissions(req)) or req.approved:
            return ALLOW
        return _deny("needs_approval")

    if req.action is Action.CHANGE_SHARED_AGENT:
        return _decide_shared_agent_change(req)

    if req.action is Action.HAND_OFF:
        return _decide_hand_off(policy, req)

    if req.action is Action.ASK_AGENT:
        if not agent.present:
            return _deny("agent_unresolved")
        ran = _decide(policy, replace(req, action=Action.RUN_AGENT))
        return _brought_here(req) if ran else ran

    if req.action is Action.FORK:
        # A person may copy the agent answering their own turn (anyone on the team may,
        # within its default caps); any other agent is an admin's to copy. Never an
        # agent key, and never from a held turn.
        own = req.answering and subject.platform_user_id is not None and req.hold is None
        if subject.via_agent_key or not (subject.is_admin or own):
            return _deny("admin_required")
        if not agent.permissions.may_be_copied:
            return _deny("agent_has_rule")
        return ALLOW

    if req.action is Action.READ_CHANNEL:
        # An agent that can't be found may be C's own, whose hold is lost with its rule.
        if unresolved_reader(policy, agent):
            return _deny("agent_unresolved")
        # Held to C, a read stays in C as a post does: nothing read elsewhere,
        # a prompt injected in C included, can be carried back into C.
        held = _held_to(agent, req.origin) if agent.present else None
        if held is not None and place.permissions.home != held:
            return _deny("own_agents_only")
        if place.channel_id is None:
            return ALLOW
        if not readable_from(
            policy, req.origin_channel_ids, place.channel_id, place.parent_channel_id
        ) and not own_read(policy, req):
            return _deny("not_a_reader")
        if (
            place.permissions.home is not None
            and agent.present
            and agent.permissions.home != place.permissions.home
        ):
            return _deny("own_agents_only")
        return ALLOW

    # Action.READ_SESSION / Action.CONTINUE_SESSION
    facts = req.session or SessionFacts()
    # Admins are trusted to READ another person's open channel conversation of
    # the agent from their own hub session -- never one from a sealed or limited
    # channel, never another person's private DM, and never to continue it (a
    # follow-up would join the channel's session). Their own sessions, DMs included, are read
    # without the readers filter: ownership was already proven by the caller.
    hub_read = req.action is Action.READ_SESSION and req.surface is Surface.HUB
    admin_hub_read = (
        subject.is_admin
        and subject.platform_user_id is not None
        and not subject.via_agent_key
        and (
            facts.owned
            or (
                not facts.private
                and (facts.channel is not None or facts.legacy_thread_id is not None)
                # never another person's conversation from a channel read only
                # from inside -- sealed when it ran (seals only grow) or limited now.
                and session_readable_from(
                    policy,
                    (),
                    channel=facts.channel,
                    thread=facts.thread,
                    seal_ids=facts.seal_ids,
                    legacy_thread_id=facts.legacy_thread_id,
                )
            )
        )
    )
    if unresolved_reader(policy, agent):
        return _deny("agent_unresolved")
    if hub_read and admin_hub_read:
        return ALLOW
    if not facts.owned:
        return _deny("not_owner")
    if not session_readable_from(
        policy,
        req.origin_channel_ids,
        channel=facts.channel,
        thread=facts.thread,
        seal_ids=facts.seal_ids,
        legacy_thread_id=facts.legacy_thread_id,
    ):
        return _deny("not_a_reader")
    lies_in = session_homes(
        policy, channel=facts.channel, thread=facts.thread, seal_ids=facts.seal_ids
    )
    # Held to C, only a session that ran in C is read, as for READ_CHANNEL.
    held = _held_to(agent, req.origin) if agent.present else None
    if held is not None and held not in lies_in:
        return _deny("own_agents_only")
    # Only C's own agents read what was said in C, even from a turn inside it
    # (the built-in answering C's setup thread is not one of them).
    if any(channel != agent.permissions.home for channel in lies_in):
        return _deny("own_agents_only")
    return ALLOW


_READER_SUFFIX = "-reader"


def agent_names(name: str | None, metadata: Mapping[str, str]) -> tuple[str | None, ...]:
    """Every name an agent rule may be keyed by: its MA name and its config name.

    A published report's reader variant answers as its source agent, so it
    also carries the source's names (stamped as `daimon_reader_source`; a
    reader written before that stamp falls back to its name without the
    ``-reader`` suffix): a rule on the source holds for its reader.

    The seeded agent renamed to `default` also carries `daimon`, for rules its
    rename has not moved yet or a rollback wrote; every matching rule must hold.
    Nothing else gets a built-in alias: a rule on the other name may be a
    workspace's own agent's, and the rename moves rules only once the provider
    name follows, so the seeded `daimon` never needs `default`'s.
    """
    config_name = metadata.get(MA_METADATA_KEY_NAME)
    names: list[str | None] = [name, config_name]
    if MA_METADATA_KEY_READER_OF in metadata:
        stamped = metadata.get(MA_METADATA_KEY_READER_SOURCE)
        if stamped:
            names.extend(stamped.split("\n"))
        else:
            names.extend(
                candidate[: -len(_READER_SUFFIX)]
                for candidate in (name, config_name)
                if candidate and candidate.endswith(_READER_SUFFIX)
            )
    if any(n and is_renamed_seeded_record(n, metadata) for n in (name, config_name)):
        names.append(LEGACY_BUILTIN_AGENT_NAME)
    return tuple(names)


def build_subject(
    *,
    is_admin: bool,
    platform_user_id: str | None,
    via_agent_key: bool = False,
    role_ids: tuple[str, ...] = (),
    verified_membership: bool | None = None,
    membership_fresh: bool = False,
    client: bool = False,
    origin_channel_ids: Collection[str] = (),
    operator: bool = False,
    membership_lookup_failed: bool = False,
) -> Subject:
    """Who is acting. The one place a caller's identity becomes a `Subject`.

    A client is never an admin, whatever the caller passed. `origin_channel_ids`
    is where the request verifiably started (see `Subject`).
    """
    return Subject(
        is_admin=is_admin and not client,
        platform_user_id=platform_user_id,
        via_agent_key=via_agent_key,
        client=client,
        role_ids=role_ids,
        verified_membership=verified_membership,
        membership_fresh=membership_fresh and verified_membership is True and not client,
        origin_channel_ids=frozenset(origin_channel_ids),
        operator=operator,
        membership_lookup_failed=membership_lookup_failed,
    )


def origin_ids(channel_id: str | None, thread_id: str | None = None) -> frozenset[str]:
    """The ids a request from `thread_id` under `channel_id` is inside."""
    ids = {i for i in (channel_id, thread_id) if i}
    if channel_id and thread_id:
        ids.add(f"{channel_id}:{thread_id}")
    return frozenset(ids)


def build_turn_place(
    *,
    channel_id: str,
    thread_id: str | None,
    category_id: str | None = None,
    category_unresolved: bool = False,
) -> Place:
    """Where a platform turn's reply lands: its thread, under its channel."""
    return Place(
        channel_id=thread_id or channel_id,
        parent_channel_id=channel_id,
        category_id=category_id,
        category_unresolved=category_unresolved,
    )


def build_agent_ref(
    name: str | None, metadata: Mapping[str, str], *extra_names: str | None
) -> AgentRef:
    """The agent an action is about, from its MA record (plus any cascade name)."""
    return AgentRef.of(*extra_names, *agent_names(name, metadata))


def _placed(policy: TenantAccessPolicy, at: Place) -> Place:
    return replace(
        at,
        permissions=channel_permissions(
            policy,
            channel_id=at.channel_id,
            parent_channel_id=at.parent_channel_id,
            category_id=at.category_id,
            category_unresolved=at.category_unresolved,
            parent_unresolved=at.parent_unresolved,
        ),
    )


def home_hold(policy: TenantAccessPolicy, agent: AgentRef, origin: Place | None) -> str | None:
    """The channel kept to its own agents that a call's reads and posts are held
    to (`daimon.core.permissions.held_to`); None when it is held nowhere. Pure.

    The rule `READ_CHANNEL` applies; a channel list asks it directly, since the
    name of a channel with limited readers may be listed where its messages
    may not be read.
    """
    if not agent.present:
        return None
    at = _placed(policy, origin).permissions if origin is not None else None
    return held_to(agent_permissions(policy, agent.names), at)


def authorize(
    policy: TenantAccessPolicy,
    *,
    subject: Subject,
    action: Action,
    surface: Surface = Surface.CHANNEL,
    agent: AgentRef | None = None,
    place: Place | None = None,
    recipient_id: str | None = None,
    origin_channel_ids: frozenset[str] = frozenset(),
    origin: Place | None = None,
    session: SessionFacts | None = None,
    operation_family: OperationFamily | None = None,
    reach: AgentReach | None = None,
    open_network: bool = False,
    answers_here: bool = False,
    recorded_seal_ids: frozenset[str] = frozenset(),
    approved: bool = False,
    hold: TurnHold | None = None,
    answering: bool = False,
    owned_by_caller: bool = False,
    audience: ChannelAudience | None = None,
    own_dm_read: OwnDmRead | None = None,
    reach_latched: bool = False,
    shared: bool = False,
) -> Decision:
    """Decide one action against the tenant access policy. Pure; see the module docstring."""
    agent = agent if agent is not None else AgentRef.none()
    place = place if place is not None else Place()
    if place.public_thread and place.parent_channel_id is not None:
        policy = with_public_thread_room(
            policy, channel_id=place.parent_channel_id, thread_id=place.channel_id
        )

    decision = _decide(
        policy,
        Request(
            subject=subject,
            action=action,
            surface=surface,
            agent=replace(agent, permissions=agent_permissions(policy, agent.names)),
            place=_placed(policy, place),
            recipient_id=recipient_id,
            origin_channel_ids=origin_channel_ids,
            origin=_placed(policy, origin) if origin is not None else None,
            session=session,
            operation_family=operation_family,
            reach=reach,
            open_network=open_network,
            answers_here=answers_here,
            recorded_seal_ids=recorded_seal_ids,
            approved=approved,
            hold=hold,
            answering=answering,
            owned_by_caller=owned_by_caller,
            audience=audience,
            own_dm_read=own_dm_read,
            reach_latched=reach_latched,
            shared=shared,
        ),
    )
    # The channel, not a thread under it: its own rule is the thread's to keep.
    if (
        decision.allowed
        and subject.is_admin  # a member's own settings stay as they were
        and action in SEALED_SETTINGS_ACTIONS
        and sealed_outside(
            policy,
            subject.inside,
            channel_ids=(place.parent_channel_id or place.channel_id,),
            agent_names=agent.names,
            operator=subject.operator,
        )
    ):
        return _deny("sealed_channel")
    return decision


__all__ = [
    "ALLOW",
    "SEALED_SETTINGS_ACTIONS",
    "Action",
    "AgentReach",
    "AgentRef",
    "Decision",
    "DenyReason",
    "OperationFamily",
    "OwnDmRead",
    "Place",
    "Request",
    "SessionFacts",
    "Subject",
    "Surface",
    "agent_names",
    "authorize",
    "build_agent_ref",
    "build_subject",
    "build_turn_place",
    "holds_limited_readers",
    "origin_ids",
    "home_hold",
]
