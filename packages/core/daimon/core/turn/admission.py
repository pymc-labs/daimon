"""Stage one of the two-stage turn chokepoint: `admit()`.

A single core call performs identity resolution, the channel -> tenant ->
deployment config cascade, MA resolve + SDK retrieve, the per-tenant balance
gate, the per-user monthly cap gate and the channel budget gate -- returning a
frozen `Admission` or raising a typed error. No boolean gate result crosses this boundary.

Gate ORDER is load-bearing and must not be reordered: identity -> channel
protection -> invoker policy -> cascade -> missing-config -> resolve/retrieve ->
agent pin -> channel isolation -> balance -> cap -> channel budget. A tenant that
is both over-balance and mis-configured must see the config error (matches both
adapters' inline sequences today). The access policy gates run before the
cascade so a refused turn learns nothing about the tenant's configuration and
never reaches an MA call.

Ported verbatim from `bot.py`'s inline pre-turn sequence (the reference
implementation). Both the Discord and Slack adapters now call `admit()` as
their pre-turn gate.
"""

from __future__ import annotations

import asyncio
import uuid
from collections.abc import Awaitable, Callable, Mapping, Sequence
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime, timedelta
from functools import cache, partial
from time import perf_counter
from typing import TYPE_CHECKING, Any, Final, Literal, Protocol, cast

import structlog
from anthropic import APIError, APIStatusError, AsyncAnthropic
from anthropic.types.beta import BetaEnvironment, BetaManagedAgentsAgent
from daimon.core import channel_backend
from daimon.core.access_policy import (
    CHANNEL_SCOPE_PREFIX,
    TenantAccessPolicy,
    agent_invoker_roles,
    with_public_thread_room,
)
from daimon.core.agent_identity import shown_name
from daimon.core.agent_record_ports import DAIMON_ID_PREFIXES
from daimon.core.anthropic_guard import (
    anthropic_configured,
    independent_wake_provider_context,
    settle_selfhosted_guard,
)
from daimon.core.approval_gate import ApprovalGate, resolve_approval_gate
from daimon.core.authz import (
    Action,
    AgentReach,
    AgentRef,
    Place,
    Subject,
    Surface,
    authorize,
    build_agent_ref,
    build_subject,
    build_turn_place,
    holds_agent_roles,
)
from daimon.core.channel_audience import (
    AudienceMode,
    ChannelAudience,
    Standing,
    audience_mode,
    channel_has_outsiders,
    log_shadow,
    mode_of,
    person_standing,
    requester_standing,
)
from daimon.core.channel_backend import (
    BackendUnsupported,
    ThreadFollow,
    channel_ref,
    check_backend,
    current_backend_and_sharing,
    effective_model,
)
from daimon.core.channel_backend import log_backend_unsupported as _log_backend_unsupported
from daimon.core.channel_budget_notice import spawn_budget_notice
from daimon.core.channel_skills import (
    SkillLeaves,
    feature_skill_refs,
    fit_skills,
    remember_seeded_skills,
    turn_channel_skills,
    turn_platform_skills,
)
from daimon.core.config import env_admits
from daimon.core.contained_run import ContainedRun, RunIdentity
from daimon.core.db import read_only_snapshot, take_snapshot
from daimon.core.defaults.metadata import MA_METADATA_KEY_NAME
from daimon.core.defaults.provisioning import reconcile_tenant_defaults
from daimon.core.dm_access import dm_agent_subject, private_turn_hold
from daimon.core.errors import TurnError
from daimon.core.features.model_input import (
    CHAT_KEYS,
    HIDING_KEYS,
    HISTORY_KEYS,
    LIMIT_KEYS,
    PER_TURN_KEYS,
    SESSION_KEYS,
    TOOL_KEYS,
    TURN_KEYS,
    DmHistoryCap,
    HistoryDepth,
    SessionToolset,
    agent_toolset,
    answer_message_cap,
    builtins_of,
    turn_limit_minutes,
)
from daimon.core.features.registry import (
    DYNAMIC,
    FEATURES,
    GUIDE_SKILLS,
    SKILL_FEATURES,
    WORKSPACE_SKILLS,
)
from daimon.core.features.resolver import ResolvedFeature
from daimon.core.features.session_identity import IDENTITY_KEYS, SessionIdentity
from daimon.core.features.snapshot import (
    FeaturePlace,
    FeatureSnapshot,
    feature_in,
    place_feature,
    resolve_features,
)
from daimon.core.features.staged import GITHUB_PERSON_ACCESS_KEY
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.ma_resolver import (
    MAResolverMissError,
    resolve_agent,
    resolve_environment,
    retrieve_agent_cached,
    retrieve_environment_cached,
)
from daimon.core.mcp_identity import DmRoutineRelay
from daimon.core.membership import MembershipResolver
from daimon.core.membership_subject import (
    membership_refusal,
    resolve_subject,
    resolve_subject_authority,
)
from daimon.core.model_hosts import agent_host_rule
from daimon.core.outside_access import (
    KEEP_GITHUB,
    GithubAccess,
    RoomReaders,
    log_github_answer,
    outside_access,
    room_cue,
)
from daimon.core.permissions import (
    agent_permissions,
    at_home,
    channel_permissions,
    dm_source_limited,
    home_of,
    limiting_ids_at,
)
from daimon.core.relay_scope import (
    agent_has_identity_relay,
    identity_relay_server_names,
    relay_seal_ids,
    without_identity_relays,
    without_long_term_memory,
)
from daimon.core.scope import HelperTarget, ResolvedConfig, ScopeContext
from daimon.core.session_fence_retry import retry_fences
from daimon.core.session_snapshot import MaSkill
from daimon.core.setup_conversations import get_setup_agent, get_setup_responder
from daimon.core.skill_loading import (
    SkillTurn,
    admission_reaches_loader,
    session_identity,
)
from daimon.core.spend_gate import (
    AFTER_QUEUE_CHECKS,
    SpendPerson,
    SpendRequest,
    resolve_spend_person,
    spend_gate,
    spend_gate_in_new_session,
)
from daimon.core.stores import agent_owners, mux_state
from daimon.core.stores.access_policy import (
    PolicyBusyError,
    configured_providers,
    load_access_policy,
    lock_policy_writes_shared,
)
from daimon.core.stores.accounts import set_role
from daimon.core.stores.audience_facts import FACTS_WAIT_S, wait_for_usable_facts
from daimon.core.stores.channel_skills import list_channel_skills
from daimon.core.stores.domain import AgentBackendRevision, BackendAgent, Role
from daimon.core.stores.identity import (
    find_platform_principal,
    get_or_create_platform_principal,
    mark_principal_foreign,
)
from daimon.core.stores.neutral_catalog import AgentRevision
from daimon.core.stores.scoped_config_read import resolve as resolve_config
from daimon.core.stores.scoped_config_write import clear_agent_references
from daimon.core.stores.selfhosted_resources import OWNED_PROVIDERS
from daimon.core.stores.shared_channels import mark_channel_shared
from daimon.core.stores.thread_sessions import get_thread_session_at
from daimon.core.thread_models import (
    apply_thread_model,
    conversation_key,
    step_revision,
    thread_backend,
)
from daimon.core.thread_release import (
    apply_thread_release,
    release_due,
    release_now,
    release_pending,
)
from daimon.core.turn.approvals import daimon_rule_tools_for
from daimon.core.turn.ceiling import limit_ceiling_s
from daimon.core.turn.deps import TurnDeps
from daimon.core.turn.errors import (
    AdmissionDenialReason,
    AdmissionDenied,
    BackendRefusalCause,
    DmSourceSealedError,
    MissingTurnConfigError,
    SessionBusyError,
)
from daimon.core.turn.invocation import unattended_invocation
from daimon.core.turn.outcomes import TurnObservation, backend_label, current_outcome
from daimon.core.turn.posture import ExemptReason
from daimon.core.turn.slots import register_spend_recheck
from daimon.core.turn.stage_timing import elapsed_ms, stage_timer
from daimon.core.turn_hold import RequesterOrg, TurnHold
from daimon.core.web_identity import person_of
from daimon.core.web_links import TenantLinks
from daimon.core.web_roles_rules import is_admin as is_web_admin
from daimon.core.web_roles_rules import person_still_here, role_of_account
from mux.contracts.admission import Admission as BackendAdmission
from mux.contracts.config import BackendConfig, ConfigRevision, ResolvedBackend, resolve_default
from mux.contracts.ids import ChannelRef, Provider, Scope, ThreadRef
from mux.contracts.resources import ProviderBinding
from mux.errors import ScopeViolation
from mux.profiles import INLINE_REUSE, MANAGED_AGENTS, PERSISTENT_WORKSPACE, open_models
from mux.profiles.selfhosted import LOOP
from mux.state.lease import Slot
from mux.state.store import StateStore
from sqlalchemy.ext.asyncio import AsyncSession

__all__ = [
    "Admission",
    "AdmissionDenied",
    "AdmissionDecision",
    "AdmissionGrant",
    "AdmissionObserver",
    "DmSource",
    "MissingTurnConfigError",
    "admit",
    "carries_platform_skills",
    "StandingRequest",
    "reauthorize",
    "reauthorize_in_room",
]


if TYPE_CHECKING:
    from daimon.core.call_place import CallPlace
    from daimon.core.channel_skills import PlatformSkillMemory
    from daimon.core.config import McpSettings, Settings
    from daimon.core.ma_resolver import ResolverCache
    from daimon.core.specs import SkillRef
    from daimon.core.stores.domain import ChannelSkillRow
    from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker


_log = structlog.get_logger(__name__)
type Gathered = tuple[
    tuple[MaSkill, ...], tuple[MaSkill, ...], tuple[MaSkill, ...], tuple[MaSkill, ...]
]
"""The platform's skills, the channel's, then those of each left out past the attached cap."""

#: Seconds a switch preview may spend reading its source. A cold agent with 23 custom
#: skills at `latest` needs about 69 Skills API requests (a version lookup, a version
#: list and a download per skill); the process paces them at 0.75 s, about 52 s.
PREVIEW_CAPTURE_BUDGET_S = 90


@dataclass(frozen=True)
class DmSource:
    """Where a DM conversation was started from, re-checked by `reauthorize`."""

    channel_id: str | None
    thread_id: str | None
    thread_keys: tuple[str, ...] = ()


@dataclass(frozen=True)
class StandingRequest:
    """Ask `admit` to work out a Discord requester's standing inside its own transaction.

    `event_role_ids` are the roles the event carried (None when it carried none); the
    member mirror and one fresh fetch (`deps.membership_resolver`) follow, in that order.
    The result replaces the `requester_org` passed in.
    """

    event_role_ids: tuple[str, ...] | None = None


@dataclass(frozen=True)
class AdmissionGrant:
    """The facts an admission was decided on, kept so it can be decided again.

    `admit()` decides at admission time; the session is built, reused,
    replaced or recovered later -- after a compatibility check, a workspace
    transfer, or a dead-session recovery minutes on. `reauthorize` re-reads
    the policy and asks `authorize` the same questions at that moment, so a
    pin, seal, protection or invoker change made in between applies to the
    turn that is about to run (the model's decide-then-do race).
    """

    tenant_id: uuid.UUID
    subject: Subject
    surface: Surface
    turn_place: Place
    agent: AgentRef
    run_place: Place
    channel_id: str
    thread_id: str | None
    is_dm: bool
    cold_dm: bool = False
    act_for_creator: bool = False
    human_invocation: bool = False
    # Set by the DM path: the conversation's source, whose seal is re-checked.
    dm_source: DmSource | None = None
    # The channel the turn is held to; every question asked again carries it, so
    # a hold never relaxes between admission and the moment the session is built.
    hold: TurnHold | None = None
    # The platform admitted on; `reauthorize` rereads the requester's foreign
    # marker and the channel's shared record with it. None only in hand-built grants.
    platform: str | None = None
    # A DM that has no source by design (a private answer): the agent's budget channel
    # is its spend channel only, never a source whose seal could refuse it. False: the
    # source was not recorded, and the budget channel stands in for it.
    dm_no_source: bool = False
    # The room is narrow by its stored facts (mode `on`): its memory is read-only, the
    # agent pinned to it included.
    narrow_room: bool = False
    # The platform said `thread_id` is a public thread, so a thread with no room fact yet
    # is judged by its parent (`with_public_thread_room`).
    public_thread: bool = False
    # A helper's turn: the agent that asked it (`HelperCall.asked_by`), whose Approvals
    # also decides this turn's writes.
    asked_by: str | None = None
    # A helper's turn: its agent is the asker's copy or answers this channel, and
    # whether the person owns it; `Action.ASK_AGENT` reads both.
    helper_here: bool = False
    helper_owned: bool = False


@dataclass(frozen=True)
class HelperCall:
    """A helper's turn: the agent it runs as, and its own conversation's thread key.

    The turn is admitted in the asking turn's channel and thread, so every place
    rule, seal and hold applies as there; `thread_key` keys only its own session
    and model-provider slot (`daimon.core.helpers.helper_thread_key`).
    """

    target: HelperTarget
    thread_key: str
    # The asking turn is a relay agent's: its helper inherits the held, sealed,
    # memory-free turn whatever servers the helper itself has (`daimon.core.relay_scope`).
    relay_scoped: bool = False
    # The standing of the person the asking turn is for, as it read it: the room rule
    # judges the helper's session on the same person (`daimon.core.outside_access`).
    person: Standing | None = None
    # The asking agent's MA id: its Approvals also decides the helper's writes.
    asked_by: str | None = None


@dataclass(frozen=True)
class AdmitRequest:
    """What a turn was admitted on, so a helper's turn is admitted on the same."""

    tenant_id: uuid.UUID
    platform: str
    external_user_id: str
    channel_id: str
    thread_id: str | None
    role: Role | None
    role_ids: tuple[str, ...]
    event_role_ids: tuple[str, ...] | None
    verified_membership: bool | None
    is_dm: bool
    dm_source_channel_id: str | None
    category_id: str | None
    category_unresolved: bool
    requester_org: RequesterOrg
    requester_home_id: str | None
    channel_shared: bool | None
    origin: str
    attended: bool | None
    spend_person: SpendPerson | None
    surface: Surface | None
    principal_platform: str | None
    public_thread: bool = False
    # The turn was admitted as a relay agent's (`daimon.core.relay_scope`); its helpers inherit it.
    relay_scoped: bool = False
    # The standing the turn read for its person (`Admission.person`); its helpers take it.
    person: Standing | None = None
    # The turn is not charged (`Admission.billing_exempt`); nor are its helpers.
    billing_exempt: ExemptReason | None = None
    # The account a caller with no person runs under (`admit(personless_account_id=...)`).
    personless_account_id: uuid.UUID | None = None
    #: An agent chat conversation started with a report bundle (`isolated_chat`).
    isolated_chat: bool = False
    #: An agent chat message a signed-in person sent, not an agent's key (`helpers.person_asked`).
    signed_in_person: bool = False


@dataclass
class FactsWaitBudget:
    """Seconds one turn has waited for room facts, all waits together."""

    waited_s: float = 0.0


@dataclass(frozen=True)
class Admission:
    """Everything `run_prepared_turn` needs to start a turn, resolved once."""

    account_id: uuid.UUID
    agent: BetaManagedAgentsAgent
    environment: BetaEnvironment
    config: ResolvedConfig
    # Turn from a sealed channel (or a thread under one), or from a DM when the
    # tenant asks for it: memory mounts must be read-only.
    memory_read_only: bool = False
    # The turn's agent may not publish freely (`AgentPermissions.publishes`): its
    # session's publish tools wait for the requester's Approve on a card.
    asks_before_publishing: bool = False
    # The decider changes; the provider session keeps the same approval pauses.
    approval_gate: ApprovalGate | None = field(default=None, compare=False)
    # Daimon tools this agent has an ask or deny rule on, read when the turn is
    # admitted (empty while rules are off): their session tools wait for the
    # driver's decision, so the set is part of the tools the session is bound to.
    daimon_rule_tools: frozenset[str] = frozenset()
    # The channel or thread itself is sealed (DM memory policy aside). Callers
    # that copy content out of the channel, such as /dm-me, must refuse.
    source_sealed: bool = False
    # A DM admitted from a channel shared with another organisation
    # (`dm_source_channel_id`): its history must not be copied into the DM either.
    source_shared: bool = False
    # Only private Slack orchestration assigns this signed, execution-specific grant.
    slack_turn_context_id: uuid.UUID | None = None
    # The channel the turn is held to (`daimon.core.turn_hold`): the requester is
    # from another organisation, or the channel is shared with one. Its session
    # gets a credential bound to that channel. None for an ordinary turn.
    hold: TurnHold | None = None
    # The origin channel is shared with another organisation (stamped on the turn origin).
    shared_channel: bool = False
    private_dm_id: str | None = None
    # A routine posting to its owner's DM, with that DM opened: bound into the turn's
    # relay credential (`daimon.core.mcp_identity.DmRoutineRelay`). None otherwise.
    dm_routine_relay: DmRoutineRelay | None = None
    # A relay agent's turn (`daimon.core.relay_scope`): held, sealed, no memory, a fresh session.
    relay_scoped: bool = False
    # The channel and thread the turn runs in, and every sealed id that seals
    # them (the channel and a thread sealed on its own): stamped on the session
    # so the transcript tools can apply the seal to it
    # (`daimon.core.session_seal.origin_stamp`).
    origin_channel_id: str | None = None
    origin_thread_id: str | None = None
    origin_seal_ids: frozenset[str] = frozenset()
    # The turn's one wait budget for room facts, shared by reference with every copy
    # (`replace`): admission and every `reauthorize` spend it in place.
    facts_wait: FactsWaitBudget = field(default_factory=FactsWaitBudget, compare=False, repr=False)
    # Parent channel the turn's spend is attributed to; in a DM, the channel it
    # was moved from, or None. Apart from `origin_channel_id`, which drives the
    # seal: a DM is budgeted to its source channel but never runs there.
    budget_channel_id: str | None = None
    # The skills the session adds to the agent's, decided once so creating the
    # session and checking it for drift add the same ones: the platform's
    # (`turn_platform_skills`, on the Anthropic backend only), then the
    # channel's (`daimon.core.channel_skills`).
    channel_skills: tuple[MaSkill, ...] = ()
    # Which of `channel_skills` and `skills_left_out` are the platform's or a capability's, so
    # a create the provider refuses for one can run without it (`create_ma_session`), and a
    # conversation without them is not told it left one out (`fit_attached`).
    platform_skill_ids: frozenset[str] = frozenset()
    # The capability skills among them whose capability is Dynamic here.
    dynamic_skill_ids: frozenset[str] = frozenset()
    # The platform's, channel's and capabilities' skills past the attached limit
    # (`fit_skills`), named to a new conversation's agent at its start.
    skills_left_out: tuple[MaSkill, ...] = field(default=(), compare=False, repr=False)
    # What admission was decided on; `reauthorize` decides it again at the
    # moment the session is built. None only for hand-built test admissions.
    grant: AdmissionGrant | None = field(default=None, compare=False, repr=False)
    is_platform_admin: bool = False
    effective_is_admin: bool | None = None
    observation: TurnObservation | None = field(default=None, compare=False, repr=False)
    # The channel's backend configuration and its admission, when the channel
    # has one and `DAIMON_TURN__CHANNEL_BACKENDS` is on; None otherwise.
    backend_revision: ConfigRevision | None = field(default=None, compare=False, repr=False)
    backend: BackendAdmission | None = field(default=None, compare=False, repr=False)
    # Set only when an unattended run has been admitted with a contained policy.
    contained: ContainedRun | None = None
    # The live run the contained policy belongs to; set together with `contained`.
    contained_identity: RunIdentity | None = None
    # Set by `bind_session` for a shared thread (`daimon.core.shared_threads`):
    # the synthetic owner of its session row. The session is then created and
    # refreshed with no caller credentials. None for every per-caller turn.
    shared_owner: uuid.UUID | None = field(default=None, compare=False, repr=False)
    # Whether any revision of the channel ever shared threads, read with the
    # revision itself; a channel never shared reads no thread binding.
    backend_ever_shared: bool = field(default=False, compare=False, repr=False)
    # Required whenever a revision exists; unconfigured legacy turns have neither.
    backend_revision_origin: Literal["channel", "agent"] | None = field(
        default=None, compare=False, repr=False
    )
    backend_footer_profile: str | None = field(default=None, compare=False, repr=False)
    # The team's self-hosted harness agent, read with a channel's self-hosted pin: every
    # other agent behind the pin runs its own source there (`serves_source`).
    selfhosted_harness_id: str | None = field(default=None, compare=False, repr=False)
    # M03: this conversation moved to the agent's switched model provider on this
    # message ("moved"), or is shared and stays on its own ("stays", with the
    # agent's selection for new conversations).
    backend_follow: ThreadFollow | None = field(default=None, compare=False, repr=False)
    # The confirmed switch (its request's generation) this turn applies without releasing
    # the conversation; its preparation consumes it (`thread_release.settle_release`).
    settles_release: int | None = field(default=None, compare=False, repr=False)
    backend_counterpart: AgentRevision | None = field(default=None, compare=False, repr=False)
    backend_agent_revision: AgentBackendRevision | None = field(
        default=None, compare=False, repr=False
    )
    # The conversation whose own model choice selected `backend_revision`; its
    # consent is `backend_agent_revision`. None when the agent's own choice did.
    backend_thread_id: str | None = field(default=None, compare=False, repr=False)
    # The model this conversation's people chose (`daimon.core.thread_models`),
    # already in `agent`; the session is created with it. None runs the agent's own.
    model_override: str | None = None
    # The effort that session runs at when the people chose one; None keeps the agent's.
    model_effort: str | None = None
    # A choice was kept but can't run here, so this turn runs the agent's own
    # model and says so.
    model_fell_back: bool = False
    # What `admit` was called with; a helper's turn is admitted on the same.
    request: AdmitRequest | None = field(default=None, compare=False, repr=False)
    # This workspace's links into the web app for the admitted role; None with no web app.
    web: TenantLinks | None = field(default=None, compare=False, repr=False)
    # The turn-bound, session-tool and session-identity features at this place; None only
    # for hand-built admissions, which render every turn control and keep every tool.
    features: FeatureSnapshot | None = field(default=None, compare=False, repr=False)
    # What the conversation its host continues recorded, set by its preparation and pin
    # (`prepare.with_recorded`); None for a new one.
    recorded_identity: SessionIdentity | None = field(default=None, compare=False, repr=False)
    # A routine fire whose admin opt-in matched this run keeps its built-in tools.
    routine_sandbox_tools: bool = field(default=False, compare=False, repr=False)
    # No person pays for this turn (`admit(billing_exempt=...)`): no spend gate ran,
    # and its usage is not charged (`daimon.core.turn.run.prepared_billing`).
    billing_exempt: ExemptReason | None = None
    # The GitHub answer of the room rule (`daimon.core.outside_access`), decided again by
    # `reauthorize` when the session is built. Only mode `on` applies it.
    github: GithubAccess = KEEP_GITHUB
    # What the rule read it from: the person the turn is for, and the room as admitted
    # (None for a DM or a turn with no room). `reauthorize` reads the room again.
    person: Standing | None = field(default=None, compare=False, repr=False)
    room: ChannelAudience | None = field(default=None, compare=False, repr=False)
    # Who besides the team can read the room, for the turn controls (`room_cue`).
    room_readers: RoomReaders | None = None

    @property
    def toolset(self) -> SessionToolset:
        """What this place's features change in the agent's session tools."""
        return agent_toolset(self.features, self.agent)

    @property
    def identity(self) -> SessionIdentity:
        """What a session created now at this place is built with."""
        return replace(SessionIdentity.of(self.features), dynamic_skills=self.dynamic_skill_ids)

    @property
    def history_depth(self) -> HistoryDepth:
        """How much earlier chat a context builder reads at this place."""
        return HistoryDepth.of(self.features)

    @property
    def dm_history(self) -> DmHistoryCap:
        """How much of a DM conversation a reply at this place carries."""
        return DmHistoryCap.of(self.features)

    @property
    def answer_message_cap(self) -> int:
        """The most messages one answer may post here before it is attached as a file."""
        return answer_message_cap(self.features)

    @property
    def turn_ceiling_s(self) -> float:
        """How long a turn here may run before it is stopped, never past
        `LONGEST_TURN_CEILING_S`: a person's message reads the turn time limit set at this
        place, a turn nobody waits on (`unattended_invocation`) the unattended run limit, and a
        hand-built admission or a missing setting the built-in 45 minutes. A turn allowed
        past 45 minutes stores its deadline for the stale-turn and lock-wait checks."""
        unattended = self.request is not None and unattended_invocation(
            self.request.origin, self.request.attended
        )
        return limit_ceiling_s(turn_limit_minutes(self.features, unattended=unattended))

    def feature_on(self, key: str) -> bool:
        """`key` at this place; a hand-built admission, or a key not resolved, keeps it on."""
        found = self.features.features.get(key) if self.features is not None else None
        return found is None or found.on

    @property
    def audience_mode(self) -> AudienceMode | None:
        """The `audience_hold` mode this turn was admitted under; None for a hand-built
        admission, whose caller must read it."""
        found = self.resolved("audience_hold")
        return None if found is None else mode_of(found.value)

    def resolved(self, key: str) -> ResolvedFeature | None:
        """`key` as resolved at this place; None for a hand-built admission or an unresolved key."""
        return self.features.features.get(key) if self.features is not None else None

    def shown(self, key: str, platform: str = "") -> bool:
        """A display feature at this place; a hand-built admission, or a key not resolved,
        keeps the registry default on `platform` (several are off by default, unlike
        `feature_on`)."""
        found = self.features.features.get(key) if self.features is not None else None
        if found is not None:
            return found.on
        return FEATURES[key].default_for(platform) not in ("off", "hidden")

    def display_name(self, fallback: str) -> str:
        """The agent's name as people see it: its `display_name` setting, else `fallback`."""
        return shown_name(self.resolved("display_name"), fallback)

    @property
    def is_admin(self) -> bool:
        """The effective authority admitted for this turn; absent evidence denies."""
        if self.effective_is_admin is not None:
            return self.effective_is_admin
        return self.grant is not None and self.grant.subject.is_admin

    def __post_init__(self) -> None:
        if self.backend_revision is not None and self.backend_revision_origin not in (
            "channel",
            "agent",
        ):
            _log_backend_unsupported("admission_origin")
            raise AdmissionDenied(reason="backend_unsupported")


def is_direct_mention_admission(admission: Admission, *, thread_id: str) -> bool:
    grant = admission.grant
    return (
        grant is not None
        and grant.platform == "discord"
        and grant.thread_id == thread_id
        and grant.human_invocation
        and grant.public_thread
        and not grant.is_dm
        and grant.asked_by is None
        and not grant.subject.client
        and admission.shared_owner is None
        and not admission.shared_channel
        and not (admission.hold and admission.hold.client)
        and admission.config.thread_binding_kind in (None, "handoff")
        and (
            admission.backend_revision is None
            or admission.backend_revision.profile == MANAGED_AGENTS.profile_id
            or admission.backend_revision.backend in OWNED_PROVIDERS
        )
    )


def complete_opened_thread_admission(admission: Admission, *, thread_id: str) -> Admission | None:
    """Give an admitted channel mention the public thread opened for its answer."""
    grant, request = admission.grant, admission.request
    if (
        grant is None
        or request is None
        or admission.origin_thread_id is not None
        or not thread_id
        or thread_id == grant.channel_id
    ):
        return None
    place = build_turn_place(
        channel_id=grant.channel_id,
        thread_id=thread_id,
        category_id=request.category_id,
        category_unresolved=request.category_unresolved,
    )
    completed = replace(
        admission,
        origin_thread_id=thread_id,
        request=replace(request, thread_id=thread_id, public_thread=True),
        grant=replace(
            grant,
            thread_id=thread_id,
            public_thread=True,
            turn_place=place,
            run_place=replace(place, setup_thread=admission.config.thread_binding_kind == "setup"),
        ),
    )
    return completed if is_direct_mention_admission(completed, thread_id=thread_id) else None


async def counterpart_pin(
    deps: TurnDeps,
    admission: Admission,
    *,
    tenant_id: uuid.UUID,
    platform: str,
    external_user_id: str,
    thread_id: str,
    now: datetime,
    source: BackendAgent | None = None,
    reuse_existing: bool = True,
) -> AgentRevision | None:
    """The native counterpart `admission`'s prepared target verifies to now: the pin its
    turn's preparation must read back (`read_counterpart`). A caller that changes the
    target after admission (a workflow step's tools, model, skills, hold or built-ins)
    pins again with this, so the turn runs what was verified; any earlier pin is read anew.
    `thread_id` and `reuse_existing` are the turn's own, so both read what it continues."""
    from daimon.core.session_compat import DEFAULT_MA_CAPABILITIES
    from daimon.core.turn.ceiling import turn_deadline
    from daimon.core.turn.contained_entrance import admitted_pair
    from daimon.core.turn.prepare import ProviderPreparationRequest, admitted_session_scope
    from daimon.core.turn.runtime_manifest import read_preparation_counterpart
    from daimon.core.turn.runtimes import scope_channel_runtimes

    # Reading it can make the provider's environment: a contained run is refused before.
    admitted_pair(admission, tenant_id)
    admission = replace(admission, backend_counterpart=None)
    request = ProviderPreparationRequest(
        deps=deps,
        admission=admission,
        scope=admitted_session_scope(admission, tenant_id=tenant_id, session_id="preparation"),
        tenant_id=tenant_id,
        platform=platform,
        external_user_id=external_user_id,
        thread_id=thread_id,
        session_account_id=admission.account_id,
        reuse_existing=reuse_existing,
        capabilities=DEFAULT_MA_CAPABILITIES,
        transfer=None,
        deadline=turn_deadline(now=now),
        now=lambda: now,
        source=source,
    )
    request, _ = scope_channel_runtimes(request)
    return (await read_preparation_counterpart(request)).counterpart


def _backend_refusal(
    revision: ConfigRevision | None,
    origin: Literal["channel", "agent", "default"] | None,
    providers: tuple[Provider, ...] | None,
    error: Exception | None = None,
) -> AdmissionDenied:
    """A `backend_unsupported` refusal naming what to fix, for the refusal copy."""
    if (
        isinstance(error, channel_backend.AgentBackendRefused)
        and error.reason == "provider_not_configured"
    ):
        # The agent's own provider, refused before any revision exists.
        return AdmissionDenied(
            reason="backend_unsupported", cause="provider_not_configured", provider=error.provider
        )
    provider = revision.backend if revision is not None else None
    cause: BackendRefusalCause | None = None
    if provider is not None and providers is not None and provider not in providers:
        cause = "provider_not_configured"
    elif origin == "channel":
        cause = "channel_pin"
    elif origin == "agent":
        cause = "agent_backend"
    return AdmissionDenied(reason="backend_unsupported", cause=cause, provider=provider)


def _require_backend_origin(
    selection: ResolvedBackend,
    origin: Literal["channel", "agent"],
    revision: ConfigRevision | None = None,
    *,
    agent_backends: bool = False,
    agent_revision: AgentBackendRevision | None = None,
) -> None:
    from daimon.core.turn.runtime_manifest import fixed_plan_origin_allowed

    if selection.profile != MANAGED_AGENTS.profile_id and not (
        fixed_plan_origin_allowed(origin) or (origin == "agent" and agent_backends)
    ):
        _log_backend_unsupported("backend_origin")
        raise AdmissionDenied(reason="backend_unsupported")


@dataclass(frozen=True)
class AdmissionDecision:
    """Observed host gate result; never a provider session or completed turn.

    Notices and refusal logs remain adapter-owned. ``account_id`` is present
    only when the existing observation has resolved it before the decision.
    """

    tenant_id: uuid.UUID
    platform: str
    external_user_id: str
    channel_id: str
    thread_id: str | None
    account_id: uuid.UUID | None
    reason: AdmissionDenialReason | None

    @property
    def admitted(self) -> bool:
        return self.reason is None


type AdmissionObserver = Callable[[AdmissionDecision], None]


def _observe_admission(observer: AdmissionObserver, decision: AdmissionDecision) -> None:
    # An explicitly installed observer is passive: its failure must not turn a
    # refusal into a different exception or revoke a successfully resolved grant.
    try:
        observer(decision)
    except Exception:
        _log.warning("turn.admission_observer_failed")


def _name_backend(revision: ConfigRevision | None) -> None:
    if (observation := current_outcome.get()) is not None:
        observation.backend = backend_label(revision)


async def admission_channel_pin(
    session: AsyncSession, channel: ChannelRef | None, *, selection_enabled: bool
) -> tuple[ConfigRevision | None, bool]:
    """Read the place's pin and sharing history as admission sees them."""
    backend_revision, backend_ever_shared = (
        await current_backend_and_sharing(session, channel)
        if channel is not None
        else (None, False)
    )
    if (
        selection_enabled
        and channel is not None
        and backend_revision is not None
        and await mux_state.config_origin(session, channel, backend_revision.local)
        == "channel_clear"
    ):
        backend_revision = None
    return backend_revision, backend_ever_shared


def _refuse_managed_fallback(
    *, daimon_record: bool, revision: AgentBackendRevision | ConfigRevision | None
) -> None:
    """A Daimon record never runs on Managed Agents: refuse rather than fall back."""
    if not daimon_record or (revision is not None and revision.backend != MANAGED_AGENTS.provider):
        return
    raise AdmissionDenied(
        reason="backend_unsupported",
        cause="record_on_claude",
        provider=MANAGED_AGENTS.provider if revision is None else revision.backend,
    )


async def admit(
    deps: TurnDeps,
    *,
    tenant_id: uuid.UUID,
    platform: str,
    external_user_id: str,
    channel_id: str,
    now: datetime,
    thread_id: str | None = None,
    role: Role | None = None,
    role_ids: tuple[str, ...] = (),
    verified_membership: bool | None = None,
    is_dm: bool = False,
    dm_source_channel_id: str | None = None,
    dm_agent_name: str | None = None,
    own_agent_name: str | None = None,
    own_agent_id: str | None = None,
    billing_exempt: ExemptReason | None = None,
    personless_account_id: uuid.UUID | None = None,
    routine_thread_id: str | None = None,
    step_model: str | None = None,
    dm_no_source: bool = False,
    cold_dm: bool = False,
    category_id: str | None = None,
    category_unresolved: bool = False,
    observer: AdmissionObserver | None = None,
    requester_org: RequesterOrg,
    event_role_ids: tuple[str, ...] | None,
    standing: StandingRequest | None = None,
    requester_home_id: str | None = None,
    channel_shared: bool | None = None,
    origin: str,
    attended: bool | None = None,
    spend_person: SpendPerson | None = None,
    surface: Surface | None = None,
    principal_platform: str | None = None,
    helper: HelperCall | None = None,
    public_thread: bool = False,
    on_facts_wait: Callable[[], Awaitable[None]] | None = None,
    reuse_existing: bool = True,
) -> Admission:
    """Admit a turn, or raise the typed reason it is refused.

    `on_facts_wait` is awaited once, only when admission starts to wait for room facts.
    `reuse_existing` is the turn's preparation's (`bind_session`), which its pin reads alike.

    `requester_org` is the platform's word on which organisation the requester
    belongs to; every caller states it. `requester_home_id` names the home
    organisation of an `OTHER` requester. `channel_shared` is the platform's live
    signal that the channel is shared with another organisation (None: no signal).
    A client (another organisation, unknown, or one already recorded as foreign) is
    held to the channel it asked in, as is anyone in a shared channel.
    `surface` overrides the DM-or-channel surface (the web chat), and
    `principal_platform` names the platform `external_user_id` belongs to when it
    is not the one the turn runs on (a web person linked to a platform account).
    `helper` admits a helper's turn as its agent (`admit_helper`), and
    `own_agent_name` a turn as a named agent rather than the channel's (a routine's
    fire, an agent chat), by its record `own_agent_id` when the caller knows it,
    `billing_exempt` a turn no person pays for (no spend gate),
    `personless_account_id` the account a caller with no person behind it runs under, as
    the principal `external_user_id` names without reading or recording one,
    `routine_thread_id` the thread it posts to, whose kept provider it runs on, and
    `step_model` a workflow step's own model, which replaces its place's (`step_revision`).
    """
    observation = current_outcome.get() or TurnObservation(
        deps.sessionmaker, tenant_id, platform, channel_id, thread_id
    )
    observation.channel_id = channel_id
    observation.thread_id = thread_id
    try:
        with observation.activate():
            result = await admit_impl(
                deps,
                tenant_id=tenant_id,
                platform=platform,
                external_user_id=external_user_id,
                channel_id=channel_id,
                now=now,
                thread_id=thread_id,
                role=role,
                role_ids=role_ids,
                verified_membership=verified_membership,
                is_dm=is_dm,
                dm_source_channel_id=dm_source_channel_id,
                dm_agent_name=dm_agent_name,
                own_agent_name=own_agent_name,
                own_agent_id=own_agent_id,
                billing_exempt=billing_exempt,
                personless_account_id=personless_account_id,
                routine_thread_id=routine_thread_id,
                step_model=step_model,
                dm_no_source=dm_no_source,
                cold_dm=cold_dm,
                category_id=category_id,
                category_unresolved=category_unresolved,
                requester_org=requester_org,
                event_role_ids=event_role_ids,
                standing=standing,
                requester_home_id=requester_home_id,
                channel_shared=channel_shared,
                origin=origin,
                attended=attended,
                spend_person=spend_person,
                surface=surface,
                principal_platform=principal_platform,
                helper=helper,
                public_thread=public_thread,
                on_facts_wait=on_facts_wait,
                reuse_existing=reuse_existing,
            )
    except BaseException as exc:
        observation.finish(error=exc)
        if observer is not None and isinstance(exc, AdmissionDenied):
            _observe_admission(
                observer,
                AdmissionDecision(
                    tenant_id,
                    platform,
                    external_user_id,
                    channel_id,
                    thread_id,
                    observation.account_id,
                    exc.reason,
                ),
            )
        raise
    revision = result.backend_revision
    settle_selfhosted_guard(channel_id, revision.backend if revision is not None else None)
    observation.account_id = result.account_id
    observation.agent_id = result.agent.id
    if observer is not None:
        _observe_admission(
            observer,
            AdmissionDecision(
                tenant_id,
                platform,
                external_user_id,
                channel_id,
                thread_id,
                result.account_id,
                None,
            ),
        )
    request = AdmitRequest(
        tenant_id=tenant_id,
        platform=platform,
        external_user_id=external_user_id,
        channel_id=channel_id,
        thread_id=thread_id,
        role=role,
        role_ids=role_ids,
        event_role_ids=event_role_ids,
        verified_membership=verified_membership,
        is_dm=is_dm,
        dm_source_channel_id=dm_source_channel_id,
        category_id=category_id,
        category_unresolved=category_unresolved,
        requester_org=requester_org,
        requester_home_id=requester_home_id,
        channel_shared=channel_shared,
        origin=origin,
        attended=attended,
        spend_person=spend_person,
        surface=surface,
        principal_platform=principal_platform,
        public_thread=public_thread,
        relay_scoped=result.relay_scoped,
        person=result.person,
        billing_exempt=billing_exempt,
        personless_account_id=personless_account_id,
    )
    return replace(result, observation=observation, request=request)


async def admit_helper(
    deps: TurnDeps,
    request: AdmitRequest,
    helper: HelperCall,
    *,
    now: datetime,
    reuse_existing: bool = True,
) -> Admission:
    """Admit a helper's turn for the person whose turn asked it, as if they asked it.

    Every gate runs again for the helper's agent: whether they may run it here,
    their balance and caps, the channel's budget and its provider rules. It carries
    the asking turn's origin, so it is a person's invocation exactly when that is.
    """
    return await admit(
        deps,
        tenant_id=request.tenant_id,
        platform=request.platform,
        external_user_id=request.external_user_id,
        channel_id=request.channel_id,
        now=now,
        thread_id=request.thread_id,
        role=request.role,
        role_ids=request.role_ids,
        event_role_ids=request.event_role_ids,
        verified_membership=request.verified_membership,
        is_dm=request.is_dm,
        dm_source_channel_id=request.dm_source_channel_id,
        category_id=request.category_id,
        category_unresolved=request.category_unresolved,
        requester_org=request.requester_org,
        requester_home_id=request.requester_home_id,
        channel_shared=request.channel_shared,
        origin=request.origin,
        attended=request.attended,
        spend_person=request.spend_person,
        surface=request.surface,
        principal_platform=request.principal_platform,
        public_thread=request.public_thread,
        billing_exempt=request.billing_exempt,
        personless_account_id=request.personless_account_id,
        helper=replace(helper, relay_scoped=request.relay_scoped, person=request.person),
        reuse_existing=reuse_existing,
    )


def carries_platform_skills(profile: str | None) -> bool:
    """Whether a turn on backend `profile` (None: the default) takes the platform's and the
    capabilities' skills. Pure. Claude attaches them by id; Gemini and OpenAI carry them on
    an agent's own template copy (`session_channel_skills` leaves them off elsewhere)."""
    if profile in (None, MANAGED_AGENTS.profile_id):
        return True
    from daimon.core.turn.runtimes import hosted_backend

    backend = hosted_backend(profile)
    return backend is not None and backend.reaches_loader


async def admit_impl(
    deps: TurnDeps,
    *,
    tenant_id: uuid.UUID,
    platform: str,
    external_user_id: str,
    channel_id: str,
    now: datetime,
    thread_id: str | None = None,
    role: Role | None = None,
    role_ids: tuple[str, ...] = (),
    verified_membership: bool | None = None,
    is_dm: bool = False,
    dm_source_channel_id: str | None = None,
    dm_agent_name: str | None = None,
    own_agent_name: str | None = None,
    own_agent_id: str | None = None,
    billing_exempt: ExemptReason | None = None,
    personless_account_id: uuid.UUID | None = None,
    routine_thread_id: str | None = None,
    step_model: str | None = None,
    dm_no_source: bool = False,
    cold_dm: bool = False,
    category_id: str | None = None,
    category_unresolved: bool = False,
    requester_org: RequesterOrg,
    event_role_ids: tuple[str, ...] | None,
    standing: StandingRequest | None = None,
    requester_home_id: str | None = None,
    channel_shared: bool | None = None,
    origin: str,
    attended: bool | None = None,
    spend_person: SpendPerson | None = None,
    surface: Surface | None = None,
    principal_platform: str | None = None,
    helper: HelperCall | None = None,
    public_thread: bool = False,
    on_facts_wait: Callable[[], Awaitable[None]] | None = None,
    reuse_existing: bool = True,
) -> Admission:
    """Run the full pre-turn gate sequence; raise instead of returning bool.

    M03: a message may move its conversation to the agent's switched provider
    (`channel_backend.thread_follow`). When that move is refused there (e.g. the provider can't
    serve this agent yet), the message is admitted where the conversation already
    works instead: the move is written only after a successful admission, so there
    is nothing to withdraw and an unavailable preference never strands it.
    """
    gates = partial(
        _admit_gates,
        deps,
        tenant_id=tenant_id,
        platform=platform,
        external_user_id=external_user_id,
        channel_id=channel_id,
        now=now,
        thread_id=thread_id,
        role=role,
        role_ids=role_ids,
        verified_membership=verified_membership,
        is_dm=is_dm,
        dm_source_channel_id=dm_source_channel_id,
        dm_agent_name=dm_agent_name,
        own_agent_name=own_agent_name,
        own_agent_id=own_agent_id,
        billing_exempt=billing_exempt,
        personless_account_id=personless_account_id,
        routine_thread_id=routine_thread_id,
        step_model=step_model,
        dm_no_source=dm_no_source,
        cold_dm=cold_dm,
        category_id=category_id,
        category_unresolved=category_unresolved,
        requester_org=requester_org,
        event_role_ids=event_role_ids,
        standing=standing,
        requester_home_id=requester_home_id,
        channel_shared=channel_shared,
        origin=origin,
        attended=attended,
        spend_person=spend_person,
        surface=surface,
        principal_platform=principal_platform,
        helper=helper,
        public_thread=public_thread,
        on_facts_wait=on_facts_wait,
        reuse_existing=reuse_existing,
    )
    followed: list[Slot] = []
    try:
        return await gates(followed=followed)
    except AdmissionDenied as denied:
        if denied.reason != "backend_unsupported" or not followed:
            raise
    # Nothing was written for the move: admit where the conversation already works.
    return await gates(followed=[], follow_switch=False)


async def _admit_gates(
    deps: TurnDeps,
    *,
    tenant_id: uuid.UUID,
    platform: str,
    external_user_id: str,
    channel_id: str,
    now: datetime,
    thread_id: str | None = None,
    role: Role | None = None,
    role_ids: tuple[str, ...] = (),
    verified_membership: bool | None = None,
    is_dm: bool = False,
    dm_source_channel_id: str | None = None,
    dm_agent_name: str | None = None,
    own_agent_name: str | None = None,
    own_agent_id: str | None = None,
    billing_exempt: ExemptReason | None = None,
    personless_account_id: uuid.UUID | None = None,
    routine_thread_id: str | None = None,
    step_model: str | None = None,
    dm_no_source: bool = False,
    cold_dm: bool = False,
    category_id: str | None = None,
    category_unresolved: bool = False,
    requester_org: RequesterOrg,
    event_role_ids: tuple[str, ...] | None,
    standing: StandingRequest | None = None,
    requester_home_id: str | None = None,
    channel_shared: bool | None = None,
    origin: str,
    attended: bool | None = None,
    spend_person: SpendPerson | None = None,
    surface: Surface | None = None,
    principal_platform: str | None = None,
    helper: HelperCall | None = None,
    public_thread: bool = False,
    on_facts_wait: Callable[[], Awaitable[None]] | None = None,
    reuse_existing: bool = True,
    followed: list[Slot] | None = None,
    follow_switch: bool = True,
) -> Admission:
    """The pre-turn gates (`admit_impl`).

    `follow_switch` lets this message move its conversation to the agent's switched
    provider (M03); each slot moved is added to `followed`, so a refused move can be
    withdrawn.
    """
    started = perf_counter()
    stage_ms: dict[str, float] = {}
    mark = stage_timer(stage_ms)
    # A helper's own conversation keys its session and provider slot; the place it
    # runs in (rules, seals, holds) stays the asking turn's thread.
    slot_thread_id = helper.thread_key if helper is not None else thread_id

    # --- Identity resolution ---
    async with deps.sessionmaker() as session:
        # A caller with no person behind it has no principal of record and makes none.
        principal = (
            await get_or_create_platform_principal(
                session,
                tenant_id=tenant_id,
                platform=principal_platform or platform,
                external_id=external_user_id,
            )
            if personless_account_id is None
            else None
        )
        account_id = principal.account_id if principal is not None else personless_account_id
        assert account_id is not None, "a turn runs under an account"
        foreign = principal is not None and principal.foreign_home_id is not None
        # Only a Discord server has a mode; every other platform is `off`. One read
        # serves this admission's standing, hold and facts.
        mode: AudienceMode = (
            await audience_mode(session, FeaturePlace(tenant_id, platform, channel_id))
            if platform == "discord"
            else "off"
        )
        github_mode, person, standing_roles = await _turn_person(
            session,
            deps,
            tenant_id=tenant_id,
            platform=platform,
            principal_platform=principal_platform,
            external_user_id=external_user_id,
            requester_org=requester_org,
            foreign=foreign,
            mode=mode,
            event_role_ids=None if standing is None else standing.event_role_ids,
            helper_person=None if helper is None else helper.person,
        )
        if standing is not None and platform == "discord":
            requester_roles: list[tuple[str, ...]] = []
            requester_org = await requester_standing(
                session,
                tenant_id=tenant_id,
                user_id=external_user_id,
                channel_id=channel_id,
                is_dm=is_dm,
                event_role_ids=standing.event_role_ids,
                resolver=deps.membership_resolver,
                mode=mode,
                # The same sources, already read; a helper's standing is its asker's.
                known=person if helper is None and not foreign else None,
                roles_read=requester_roles,
            )
            if standing_roles is None and requester_roles:
                standing_roles = requester_roles[0]
        client = requester_org is not RequesterOrg.HOST or foreign
        # Web combines the account role with workspace grants and chat membership.
        # Writing that result back would make a grant survive revocation.
        # A foreign principal still needs the forced demotion to USER.
        role_to_store = None if platform == "web" and not foreign else role
        if principal is not None:
            await _record_requester(
                session,
                principal_id=principal.id,
                account_id=account_id,
                requester_org=requester_org,
                requester_home_id=requester_home_id,
                role=role_to_store,
                already_foreign=foreign,
            )
        shared = False
        source_shared = False
        audience: ChannelAudience | None = None
        # A DM has no channel of its own to share; /dm-me asks about the channel
        # it copies history from.
        shared_place = dm_source_channel_id if is_dm else channel_id
        facts_waited = 0.0
        facts_budget = FactsWaitBudget()
        if mode == "on" and platform == "discord" and shared_place is not None:
            # Facts retired moments ago come back soon: wait (no transaction held) before judging.
            mark("identity")
            facts_waited = (
                await wait_for_usable_facts(session, tenant_id=tenant_id, on_wait=on_facts_wait)
                or 0.0
            )
            facts_budget.waited_s = facts_waited
            if facts_waited:
                mark("facts_wait")
        if shared_place is not None:
            audience = await _record_shared_channel(
                session,
                tenant_id=tenant_id,
                platform=platform,
                channel_id=shared_place,
                thread_id=None if is_dm else thread_id,
                requester_org=requester_org,
                channel_shared=channel_shared,
                mode=mode,
                public_thread=public_thread,
            )
            shared = audience.contained
            source_shared = is_dm and shared
            shared = shared and not is_dm
        await session.commit()
        mark("identity")
        # A confirmed provider switch from this thread moves the caller's own slot:
        # select as if released now, apply once the turn is admitted (below).
        released = False
        state_store = deps.state_store or mux_state.PostgresStateStore(deps.sessionmaker)
        own_slot = Slot(
            thread=ThreadRef(
                channel=channel_ref(tenant_id, platform, channel_id),
                thread_id=slot_thread_id or "",
            ),
            account_id=str(account_id),
        )
        if deps.backend_selection_enabled and slot_thread_id is not None and not is_dm:
            released = await release_due(deps.sessionmaker, state_store, own_slot)
        hold = turn_start_hold(
            platform=platform,
            channel_id=channel_id,
            client=client,
            shared=shared,
            is_dm=is_dm,
        )
        # Read after the role commit, so a refused turn still records the role.
        policy = await load_access_policy(session, tenant_id=tenant_id)
        providers = await configured_providers(session, tenant_id=tenant_id)
        if public_thread:
            policy = with_public_thread_room(policy, channel_id=channel_id, thread_id=thread_id)
        mark("policy_and_admins")
        from daimon.core.native_admins import is_daimon_admin

        platform_admin = role is Role.ADMIN and not client
        admin = await is_daimon_admin(
            session,
            tenant_id=tenant_id,
            platform=platform,
            platform_user_id=external_user_id,
            is_platform_admin=platform_admin,
            role_ids=role_ids,
        )
        subject = build_subject(
            is_admin=admin and hold is None,
            client=client,
            platform_user_id=external_user_id,
            role_ids=role_ids,
            verified_membership=verified_membership,
        )
        if (
            platform == "discord"
            and (is_dm or verified_membership is None)
            and (is_dm or policy.invoker_role_ids or deps.membership_resolver is not None)
        ):
            subject, platform_admin = await resolve_subject_authority(
                deps.sessionmaker,
                deps.membership_resolver,
                tenant_id=tenant_id,
                user_id=external_user_id,
                require_fresh=is_dm,
                session=session,
            )
        platform_admin = platform_admin and not client
        effective_admin = subject.is_admin and hold is None and not client
        # Turn admission is not a delegated configuration action. Preserve the
        # effective verdict for the UI without granting runtime exemptions.
        subject = replace(subject, is_admin=platform_admin and hold is None, client=client)
        # Stored authority belongs only to live platform admins. A grant affects
        # this subject, never the hub's account/transcript admin exception.
        if (
            role_to_store is not None
            and requester_org is RequesterOrg.HOST
            and principal is not None
        ):
            await set_role(session, account_id, Role.ADMIN if platform_admin else Role.USER)
        await session.commit()
        if (
            platform == "discord"
            and (
                (
                    verified_membership is None
                    and (policy.invoker_role_ids or deps.membership_resolver is not None)
                )
                or is_dm
            )
            and subject.verified_membership is not True
        ):
            raise AdmissionDenied(reason=membership_refusal(subject))
        if hold is not None:
            subject = replace(subject, is_admin=False, client=client)
        turn_place = build_turn_place(
            channel_id=channel_id,
            thread_id=thread_id,
            category_id=category_id,
            category_unresolved=category_unresolved,
        )
        require_turn_start(policy, subject, turn_place, hold)
        mark("start_policy")

        if (observation := current_outcome.get()) is not None:
            observation.account_id = account_id

        from daimon.core.stores.answering import requester_fields, resolve_asking_person

        asking_evidence = await resolve_asking_person(
            session,
            tenant_id=tenant_id,
            platform=platform,
            channel_id=channel_id,
            user_id=external_user_id,
            event_role_ids=event_role_ids if event_role_ids is not None else standing_roles,
            mode=mode,
            internal_role_ids=policy.internal_role_ids,
        )
        asking = asking_evidence.person
        scope = ScopeContext(
            account_id=account_id,
            tenant_id=tenant_id,
            channel_id=channel_id,
            platform=platform,
            thread_id=thread_id,
            helper=helper.target if helper is not None else None,
            **requester_fields(asking),
        )
        config = await resolve_config(session, context=scope, default=deps.deployment_default)
        if dm_agent_name is not None:
            if not is_dm or thread_id is not None:
                raise ValueError("A cold DM agent override requires a fresh private scope")
            config = config.model_copy(
                update={
                    "agent_name": dm_agent_name,
                    "responder_ma_agent_id": None,
                    "answer_reason": None,
                    "answer_source": "explicit",
                }
            )
        if own_agent_name is not None:
            # A routine or an agent chat runs its own agent, not the channel's, in a fresh scope.
            if thread_id is not None:
                raise ValueError("An own-agent override requires a fresh scope")
            config = config.model_copy(
                update={
                    "agent_name": own_agent_name,
                    "responder_ma_agent_id": own_agent_id,
                    "answer_reason": None,
                    "answer_source": "explicit",
                }
            )
        # Feature-disabled turns retain the existing channel read and skip all
        # agent preference, materialization and thread-pinning work.
        channel = channel_ref(tenant_id, platform, channel_id) if deps.channel_backends else None
        selection_enabled = deps.backend_selection_enabled
        backend_revision, backend_ever_shared = await admission_channel_pin(
            session, channel, selection_enabled=selection_enabled
        )
        configured_channel = backend_revision is not None
        backend_revision_origin: Literal["channel", "agent"] | None = (
            "channel" if configured_channel else None
        )
        # Name the backend as soon as it is known, so a failure while admitting still
        # says which provider it was on (the default Claude is named once preference is read).
        if backend_revision is not None:
            _name_backend(backend_revision)
        backend_footer_profile: str | None = None
        retained_revision: int | None = None
        backend_follow: ThreadFollow | None = None
        follow_eligible = (
            follow_switch
            and selection_enabled
            and channel is not None
            and slot_thread_id is not None
            and not is_dm
            and config.thread_binding_kind != "setup"
            and not configured_channel
            and not released
        )
        retained_binding: ProviderBinding | None = None
        retained_shared = False
        follow_generation: int | None = None

        async def read_retained(db: AsyncSession, *, shared_ok: bool = True) -> None:
            """Read the thread's retained binding: the shared slot first, then this caller's.

            Without `shared_ok` the shared slot is skipped (it was made for another agent).
            """
            nonlocal retained_revision, retained_binding, retained_shared
            nonlocal backend_revision, backend_revision_origin, backend_footer_profile
            assert channel is not None and provider_thread_id is not None
            thread = ThreadRef(channel=channel, thread_id=provider_thread_id)
            slots = [Slot(thread=thread, account_id=str(account_id))]
            if backend_ever_shared:
                slots.insert(0, Slot(thread=thread))
            for slot in slots:
                if slot.account_id is None and not shared_ok:
                    continue
                if own_released and slot.account_id is not None:
                    continue  # A due release: this caller's slot selects afresh.
                binding = (
                    await deps.state_store.get_binding(slot)
                    if deps.state_store is not None
                    else await mux_state.get_binding(db, slot)
                )
                if binding is None:
                    continue
                if binding.thread != slot.thread or binding.legacy_account_id != slot.account_id:
                    raise ScopeViolation(
                        binding.id, "selected binding differs from authorized thread"
                    )
                retained_revision = binding.config_revision
                retained_binding, retained_shared = binding, slot.account_id is None
                try:
                    retained, _, source = await channel_backend.resolve_turn_backend(
                        db, channel, None, enabled=True, retained_revision=retained_revision
                    )
                except (channel_backend.AgentBackendRefused, BackendUnsupported) as error:
                    _log_backend_unsupported("retained_revision_lookup", error)
                    raise AdmissionDenied(reason="backend_unsupported") from error
                if retained_revision == 0:
                    default = resolve_default(BackendConfig())
                    if (binding.provider, binding.profile) != (default.backend, default.profile):
                        _log_backend_unsupported("retained_default_mismatch")
                        raise AdmissionDenied(reason="backend_unsupported")
                    backend_revision = None
                    backend_revision_origin = None
                    break
                if retained is None or (
                    retained.channel != thread.channel
                    or retained.local != retained_revision
                    or retained.backend != binding.provider
                    or retained.profile != binding.profile
                ):
                    _log_backend_unsupported("retained_binding_mismatch")
                    raise AdmissionDenied(reason="backend_unsupported")
                backend_revision = retained
                backend_revision_origin = source if source != "default" else None
                backend_footer_profile = retained.profile
                break
            if retained_revision is None and not own_released:
                # A caller's older session remains on its original default
                # backend even if neutral thread bindings did not yet exist.
                previous = await get_thread_session_at(
                    db,
                    tenant_id=tenant_id,
                    platform=platform,
                    thread_id=provider_thread_id,
                    account_id=account_id,
                    at=now,
                )
                if previous is not None:
                    if previous.ran_in not in (None, channel_id):
                        raise ScopeViolation(
                            previous.ma_session_id,
                            "session history differs from authorized channel",
                        )
                    retained_revision = 0
                    backend_revision = None
                    backend_revision_origin = None

        # A routine binds its own fresh scope but runs on the provider its thread kept,
        # read as `place_provider` routes it (`effective_thread_backend`).
        provider_thread_id = slot_thread_id if routine_thread_id is None else routine_thread_id
        own_released = released
        if routine_thread_id is not None and channel is not None:
            own_released = await release_pending(
                session,
                Slot(
                    thread=ThreadRef(channel=channel, thread_id=routine_thread_id),
                    account_id=str(account_id),
                ),
            )
        if (
            selection_enabled
            and channel is not None
            and provider_thread_id is not None
            and not is_dm
            and config.thread_binding_kind != "setup"
        ):
            await read_retained(session)

        if selection_enabled and backend_revision is not None:
            backend_footer_profile = backend_revision.profile
        # `read_retained` assigns it; pyright does not see a closure's write.
        if selection_enabled and channel is not None and cast(int | None, retained_revision) == 0:
            # Check the retained default profile too; its removal must refuse
            # the thread instead of silently selecting a new provider.
            default = resolve_default(BackendConfig())
            if configured_channel:
                backend_footer_profile = default.profile
            retained_default = ConfigRevision.create(channel, 0, default)
            try:
                check_backend(retained_default, providers=providers)
            except BackendUnsupported as error:
                _log_backend_unsupported("retained_default_policy", error)
                raise _backend_refusal(retained_default, None, providers) from error
    mark("config")

    # --- Missing config check (before any MA call) ---
    require_known_answer(config.answer_reason)
    if config.agent_name is None or config.environment_name is None:
        missing: tuple[Literal["agent", "environment"], ...]
        if config.agent_name is None and config.environment_name is None:
            missing = ("agent", "environment")
        elif config.agent_name is None:
            missing = ("agent",)
        else:
            missing = ("environment",)
        raise MissingTurnConfigError(
            missing=missing,
            agent_name_tier=config.agent_name_tier,
            environment_name_tier=config.environment_name_tier,
        )

    # --- Channel backend: its profile must meet the channel's configuration
    # and be runnable here. Before any MA call; a channel never configured has
    # no revision and skips it. ---
    try:
        backend = (
            check_backend(
                backend_revision,
                providers=providers if selection_enabled else None,
            )
            if backend_revision is not None
            else None
        )
    except BackendUnsupported as err:
        _log_backend_unsupported("channel_policy", err)
        raise _backend_refusal(
            backend_revision,
            backend_revision_origin,
            providers if selection_enabled else None,
        ) from err

    # A channel's self-hosted pin runs a Daimon record, or a Claude agent's source as an
    # agent's own choice does.
    selfhosted = (
        backend_revision is not None
        and backend_revision.backend == LOOP.provider
        and backend_revision_origin == "channel"
    )
    keyed = anthropic_configured(deps.anthropic)
    responder = config.responder_ma_agent_id
    # A Daimon record: a `dm_` responder, a name a record holds, or any agent on a keyless
    # install. Everything else is a Managed Agents agent, which needs the key.
    record_scope = Scope(
        tenant_id=str(tenant_id),
        account_id=str(account_id),
        principal_id=external_user_id,
        authorization_id="turn-admission",
    )
    daimon_record = (responder is not None and responder.startswith(DAIMON_ID_PREFIXES)) or (
        not keyed and (responder is None or selfhosted)
    )
    if not daimon_record and responder is None:
        from daimon.core.turn.selfhosted_records import names_a_record

        # A name a convert moved to a Daimon record means the record, not the archived copy.
        daimon_record = await names_a_record(deps.sessionmaker, record_scope, config.agent_name)
    if not daimon_record and not keyed:
        raise AdmissionDenied(
            reason="backend_unsupported",
            cause="anthropic_unconfigured",
            provider=MANAGED_AGENTS.provider,
        )
    selfhosted_harness_id: str | None = None
    if daimon_record:
        from daimon.core.turn.selfhosted_records import (
            add_environment_record,
            resolve_records,
        )

        resolve = partial(
            resolve_records,
            deps.sessionmaker,
            record_scope,
            agent_name=config.agent_name,
            environment_name=config.environment_name,
            responder_id=responder,
        )
        try:
            agent, environment = await resolve()
        except MAResolverMissError as first_miss:
            # What the turn needs is made on first use: the defaults as Daimon records on a
            # keyless install, the environment's record on a keyed one.
            if dm_agent_name is not None:
                raise
            if not keyed:
                await reconcile_tenant_defaults(
                    deps.anthropic,
                    deps.sessionmaker,
                    deps.defaults_root,
                    tenant_id=tenant_id,
                    public_url=deps.public_url,
                    settings=deps.settings,
                )
            elif first_miss.kind != "environment" or not await add_environment_record(
                deps.anthropic,
                deps.sessionmaker,
                tenant_id=tenant_id,
                name=config.environment_name,
            ):
                raise
            try:
                agent, environment = await resolve()
            except MAResolverMissError as miss:
                if miss.kind != "agent" or selfhosted:
                    raise
                # Not a Daimon record, so a Managed Agents one the key would reach.
                raise AdmissionDenied(
                    reason="backend_unsupported",
                    cause="anthropic_unconfigured",
                    provider=MANAGED_AGENTS.provider,
                ) from miss
        agent_id, env_id = agent.id, environment.id
        if selfhosted:
            from daimon.core.stores import selfhosted_catalog

            async with deps.sessionmaker() as setup_session:
                setup = await selfhosted_catalog.get_setup(setup_session, tenant_id=tenant_id)
            selfhosted_harness_id = None if setup is None else setup.agent_id
        if (observation := current_outcome.get()) is not None:
            observation.agent_id = agent.id
    else:

        async def _apply() -> object:
            if dm_agent_name is not None:
                return None
            return await reconcile_tenant_defaults(
                deps.anthropic,
                deps.sessionmaker,
                deps.defaults_root,
                tenant_id=tenant_id,
                public_url=deps.public_url,
                settings=deps.settings,
            )

        # A Managed Agents agent lives on Anthropic: its record is read there even when
        # its reply runs self-hosted, whose guard forbids every other Anthropic call.
        async with independent_wake_provider_context():
            # --- Resolve agent/environment via ma_resolver (self-heals on
            # archive/recreate); MAResolverMissError propagates unwrapped. This path
            # always passes cached_id=None, so the resolver's own liveness step never
            # runs here, and its short TTL cache can hand back an id for an agent
            # archived since it was cached -- the retrieve below is what settles it. ---
            agent_id = config.responder_ma_agent_id
            if agent_id is None:
                agent_id = await resolve_agent(
                    deps.anthropic,
                    tenant_id=tenant_id,
                    daimon_tag=config.agent_name,
                    cached_id=None,
                    apply_callable=_apply,
                    cache=deps.resolver_cache,
                    records=deps.sessionmaker,
                )
            env_id = await resolve_environment(
                deps.anthropic,
                tenant_id=tenant_id,
                daimon_tag=config.environment_name,
                cached_id=None,
                apply_callable=_apply,
                cache=deps.resolver_cache,
                records=deps.sessionmaker,
                agent_id=agent_id,
            )

            # A bound thread resolves its responder by concrete id, never by name: a
            # recreated namesake must not inherit the conversation. Which concrete
            # lookup depends on why the thread is bound -- a setup conversation must
            # answer as the built-in Daimon (`get_setup_responder` asserts that), while
            # a thread whose task was handed to another agent answers as that agent,
            # which is an ordinary tenant-and-archive-checked retrieve.
            if config.thread_binding_kind in ("handoff", "owner", "web", "helper"):
                agent = await get_setup_agent(
                    deps.anthropic,
                    tenant_id=tenant_id,
                    ma_agent_id=agent_id,
                    records=deps.sessionmaker,
                )
            elif config.thread_binding_id is not None:
                agent = await get_setup_responder(
                    deps.anthropic,
                    tenant_id=tenant_id,
                    ma_agent_id=agent_id,
                    records=deps.sessionmaker,
                )
            else:
                try:
                    agent = await retrieve_agent_cached(
                        deps.anthropic,
                        deps.resolver_cache,
                        tenant_id,
                        agent_id,
                        records=deps.sessionmaker,
                    )
                except APIStatusError as err:
                    if err.status_code not in (400, 404):
                        raise
                    deps.resolver_cache.pop((tenant_id, "agent", config.agent_name), None)
                    raise MAResolverMissError(
                        kind="agent", tenant_id=tenant_id, daimon_tag=config.agent_name
                    ) from err
            if (observation := current_outcome.get()) is not None:
                observation.agent_id = agent.id
            try:
                environment = await retrieve_environment_cached(
                    deps.anthropic,
                    deps.resolver_cache,
                    tenant_id,
                    env_id,
                    records=deps.sessionmaker,
                )
            except APIStatusError as err:
                if err.status_code not in (400, 404):
                    raise
                deps.resolver_cache.pop((tenant_id, "environment", config.environment_name), None)
                raise MAResolverMissError(
                    kind="environment", tenant_id=tenant_id, daimon_tag=config.environment_name
                ) from err
    mark("agent_environment")

    # --- Liveness check on the already-retrieved agent: it was archived out of
    # band since the resolver cached/looked up its id. Self-heal the scope
    # rows naming it (tenant-wide) before raising, so the next mention resolves
    # the next cascade tier instead of re-hitting this same dead binding, and
    # raise the existing resolver-miss error so the friendly copy at the four
    # adapter catch sites renders unchanged -- no new error taxonomy. ---
    if agent.archived_at is not None:
        if not daimon_record:
            from daimon.core.turn.selfhosted_records import names_a_record

            deps.resolver_cache.pop((tenant_id, "agent", config.agent_name), None)
            deps.resolver_cache.agents.pop((tenant_id, agent_id), None)
            # A convert archives the Managed Agents copy: the name's references are the record's.
            if not await names_a_record(deps.sessionmaker, record_scope, config.agent_name):
                async with deps.sessionmaker() as session, session.begin():
                    await clear_agent_references(
                        session, tenant_id=tenant_id, agent_name=config.agent_name
                    )
        raise MAResolverMissError(kind="agent", tenant_id=tenant_id, daimon_tag=config.agent_name)
    if environment.archived_at is not None:
        deps.resolver_cache.pop((tenant_id, "environment", config.environment_name), None)
        deps.resolver_cache.environments.pop((tenant_id, env_id), None)
        raise MAResolverMissError(
            kind="environment", tenant_id=tenant_id, daimon_tag=config.environment_name
        )
    from daimon.core.connections.move import before_turn

    agent = await before_turn(
        agent,
        tenant_id=tenant_id,
        settings=deps.settings,
        sessions=deps.sessionmaker,
        client=deps.anthropic,
        fernet=deps.fernet,
        cache=deps.resolver_cache,
    )

    # --- Agent pin: an operator can tie an agent to named channels because of
    # what its credentials reach. It runs after the cascade because it depends
    # on which agent answers, and it checks both the cascade's name and the
    # agent's own, so a handed-off thread (resolved by id) is covered too. A DM
    # has no channel, so it is outside every pin. Admins are trusted and exempt
    # only in a DM, where the reply reaches no one else; in a channel or
    # thread other members would see it, so the pin holds for them too. The
    # role is the adapter's live one, never a stored role. ---
    from daimon.core.turn.invocation import human_invocation

    # An agent with a signed-identity MCP server answers with what its channel's
    # readers can read, so its turn stays in that channel (`daimon.core.relay_scope`).
    # A room whose stored facts say outsiders can read it (mode `on`) answers with no
    # signed-identity server at all, so such an agent is no relay agent there: its turn is
    # a plain hold with the room's own memory (`daimon.core.relay_scope`).
    if not is_dm:
        agent = _without_identity_servers(
            deps,
            agent,
            mode=mode,
            audience=audience,
            tenant_id=tenant_id,
            channel_id=channel_id,
            agent_name=config.agent_name,
        )
    relay_agent = (helper is not None and helper.relay_scoped) or agent_has_identity_relay(
        (server.url for server in agent.mcp_servers),
        public_url=deps.public_url,
        unscoped=deps.relay_unscoped,
    )
    if relay_agent and not is_dm:
        hold = (
            replace(hold, relay=True)
            if hold is not None
            else TurnHold(platform, channel_id, client=False, relay=True)
        )
        subject = replace(subject, is_admin=False)
        effective_admin = False
    if mode == "shadow" and not is_dm and audience is not None:
        _log_shadow_hold(
            audience.shadow,
            hold=hold,
            tenant_id=tenant_id,
            channel_id=channel_id,
            agent_name=config.agent_name,
        )
    grant = AdmissionGrant(
        tenant_id=tenant_id,
        subject=subject,
        human_invocation=human_invocation(origin, attended),
        surface=surface or (Surface.DM if is_dm else Surface.CHANNEL),
        turn_place=turn_place,
        agent=build_agent_ref(agent.name, agent.metadata, config.agent_name),
        run_place=Place()
        if is_dm
        else replace(
            turn_place,
            setup_thread=config.thread_binding_kind == "setup",
        ),
        channel_id=channel_id,
        thread_id=thread_id,
        is_dm=is_dm,
        platform=platform,
        cold_dm=cold_dm or dm_agent_name is not None,
        hold=hold,
        dm_no_source=dm_no_source,
        narrow_room=_narrow_by_facts(audience, mode) and not is_dm,
        public_thread=public_thread and not is_dm,
        asked_by=helper.asked_by if helper is not None else None,
    )
    if helper is not None:
        here, owned = await _helper_reach(
            deps, tenant_id, platform, channel_id, helper, account_id=account_id
        )
        grant = replace(grant, helper_here=here, helper_owned=owned)
    if agent_invoker_roles(policy, grant.agent.names):
        # Role gates always use fresh registered Discord membership, including
        # bound threads and routing/default changes discovered after selection.
        subject = await resolve_subject(
            deps.sessionmaker,
            deps.membership_resolver,
            tenant_id=tenant_id,
            user_id=external_user_id,
            require_fresh=True,
        )
        refusal = membership_refusal(
            subject, principal_platform=principal_platform if platform == "web" else platform
        )
        if refusal == "membership_unavailable":
            raise AdmissionDenied(reason=refusal)
        if hold is not None:
            subject = replace(subject, is_admin=False, client=hold.client)
        grant = replace(grant, subject=subject)
    require_run_agent(policy, grant)
    mark("agent_policy")

    # Every id that seals the turn: its channel, and the thread sealed on its
    # own (a Discord thread by id, a Slack one as channel_id:thread_ts). All of
    # them are recorded, so unsealing one later leaves the others holding.
    seal_ids = limiting_ids_at(policy, channel_id=channel_id, thread_id=thread_id)
    if relay_agent and not is_dm:
        # What the relay answers is for this channel's readers: the session stays
        # sealed to the channel (and thread) it ran in, as for any limited channel.
        seal_ids |= relay_seal_ids(channel_id=channel_id, thread_id=thread_id)
    source_sealed = bool(seal_ids)
    memory_read_only = _memory_read_only(
        policy, grant, source_sealed, await _dm_memory_read_only(deps, grant)
    )

    # The agent's rules on daimon's own tools, read once per turn (no query
    # unless tool safety and agent rules are both on).
    daimon_rule_tools = await daimon_rule_tools_for(
        deps.sessionmaker, deps.tool_safety, tenant_id=tenant_id, agent_id=agent.id
    )
    mark("daimon_rule_tools")

    backend_counterpart: AgentRevision | None = None
    backend_agent_revision: AgentBackendRevision | None = None
    source_agent: BackendAgent | None = None

    # This conversation's own model choice, as the thread tier (`resolve_preference`).
    thread_choice: channel_backend.ThreadBackend | None = None

    def _thread_of(agent_revision: AgentBackendRevision | None) -> str | None:
        """The conversation whose revision `agent_revision` is, if the thread tier's."""
        chosen = thread_choice
        if chosen is None or chosen.consent is None or agent_revision is not chosen.consent:
            return None
        return chosen.thread_id

    resolved: dict[tuple[str, str], FeatureSnapshot] = {}

    async def features_at(admission: Admission) -> FeatureSnapshot:
        """The features this admission's turn runs with, read once: the counterpart check
        and the turn hide the same tools, or their copies differ."""
        key = (admission.agent.id, running_on(admission)["provider"])
        if key in resolved:
            return resolved[key]
        place = FeaturePlace.of(
            tenant_id, platform, channel_id, thread_id, agent_id=key[0], backend=key[1]
        )
        features = await place_features(deps, place, admission.agent)
        resolved[key] = without_long_term_memory(features) if relay_agent else features
        return resolved[key]

    async def verify_origin(
        selection: ResolvedBackend,
        origin: Literal["channel", "agent"],
        revision: ConfigRevision | None,
        *,
        agent_revision: AgentBackendRevision | None = None,
    ) -> None:
        nonlocal backend_counterpart, backend_agent_revision
        _require_backend_origin(selection, origin, agent_backends=deps.agent_backends)
        if revision is None or selection.profile == MANAGED_AGENTS.profile_id:
            return
        provisional = Admission(
            is_platform_admin=platform_admin,
            effective_is_admin=effective_admin,
            account_id=account_id,
            agent=agent,
            environment=environment,
            config=config.model_copy(update={"responder_ma_agent_id": agent.id}),
            grant=grant,
            memory_read_only=memory_read_only,
            asks_before_publishing=_asks_before_publishing(policy, grant),
            approval_gate=_approval_gate_for(deps, policy, grant, agent.id),
            daimon_rule_tools=daimon_rule_tools,
            source_sealed=source_sealed,
            hold=hold,
            shared_channel=shared,
            facts_wait=facts_budget,
            origin_channel_id=channel_id,
            origin_thread_id=thread_id,
            origin_seal_ids=seal_ids,
            private_dm_id=(thread_id or channel_id) if is_dm else None,
            backend_revision=revision,
            backend_revision_origin=origin,
            backend_agent_revision=agent_revision,
            backend_thread_id=_thread_of(agent_revision),
        )
        # The pin reads the turn's own skill lists, as its preparation will.
        provisional = await with_skills(
            replace(provisional, features=await features_at(provisional))
        )
        try:
            pinned = await counterpart_pin(
                deps,
                provisional,
                tenant_id=tenant_id,
                platform=platform,
                external_user_id=external_user_id,
                thread_id=slot_thread_id or channel_id,
                now=now,
                source=source_agent,
                reuse_existing=reuse_existing,
            )
        except AdmissionDenied as error:
            if error.reason == "backend_unsupported":
                _log_backend_unsupported("preparation_counterpart", error)
                if error.cause is None:
                    # The agent's own backend: its runtime can't serve this agent here.
                    raise _backend_refusal(revision, "agent", None) from error
                if error.cause == "channel_row_missing":
                    raise error
                if (
                    error.cause in ("preparation_busy", "preparation_failed")
                    and error.provider is None
                ):
                    # The copy names the provider the switch went to (J6g); a busy
                    # or failed preparation is never "not set up".
                    raise AdmissionDenied(
                        reason="backend_unsupported",
                        cause=error.cause,
                        provider=revision.backend,
                    ) from error
            raise
        backend_counterpart = pinned
        backend_agent_revision = agent_revision

    async def resolve_preference() -> None:
        nonlocal backend_revision, backend_ever_shared, backend, backend_revision_origin
        nonlocal backend_footer_profile, source_agent
        nonlocal retained_revision, backend_follow, follow_generation, thread_choice
        nonlocal retained_binding, retained_shared
        if selfhosted:
            return
        turn_agent = derive_agent_uuid(tenant_id=tenant_id, ma_agent_id=agent.id)
        if selection_enabled and channel is not None and not configured_channel:
            async with deps.sessionmaker() as thread_session:
                thread_choice = await thread_backend(
                    thread_session,
                    tenant_id=tenant_id,
                    platform=platform,
                    conversation_id=conversation_key(
                        channel_id=channel_id, thread_id=thread_id, is_dm=is_dm
                    ),
                    agent_id=turn_agent,
                    daimon_record=daimon_record,
                )
        if (
            selection_enabled
            and channel is not None
            and retained_revision
            and not configured_channel
        ):
            # A held revision runs only for the agent it was made for: after the
            # thread's responder changed, this slot selects afresh for the new one.
            async with deps.sessionmaker() as owner_session:
                owner = await mux_state.config_agent_id(owner_session, channel, retained_revision)
                if retained_shared and owner is not None and owner != turn_agent:
                    # The shared slot keeps the first agent's revision and cannot be
                    # released for one caller: skip it and read this caller's own slot.
                    retained_revision = None
                    retained_binding = None
                    retained_shared = False
                    backend_revision = None
                    backend_revision_origin = None
                    backend_footer_profile = None
                    await read_retained(owner_session, shared_ok=False)
                    owner = (
                        await mux_state.config_agent_id(owner_session, channel, retained_revision)
                        if retained_revision
                        else None
                    )
            if owner is not None and owner != turn_agent:
                follow_generation = retained_binding.generation if retained_binding else 0
                retained_revision = None
                backend_revision = None
                backend_revision_origin = None
                backend_footer_profile = None
        if follow_eligible and channel is not None and retained_revision is not None:
            # M03: the conversation follows its (Anthropic source) agent's switch.
            async with deps.sessionmaker() as follow_session:
                backend_follow = await channel_backend.thread_follow(
                    follow_session,
                    tenant_id=tenant_id,
                    channel=channel,
                    agent_id=turn_agent,
                    bound_provider=(
                        backend_revision.backend
                        if backend_revision is not None
                        else MANAGED_AGENTS.provider
                    ),
                    bound_model=backend_revision.model if backend_revision is not None else None,
                    shared=retained_shared,
                    providers=providers,
                    thread=thread_choice,
                    retained_local=retained_revision,
                )
            if backend_follow is not None and backend_follow.kind == "moved":
                # Select as released now; the release is written only once this
                # message is admitted (below), so a refusal leaves nothing behind.
                follow_generation = retained_binding.generation if retained_binding else 0
                retained_revision = None
                backend_revision = None
                backend_revision_origin = None
                backend_footer_profile = None
                if followed is not None:
                    followed.append(own_slot)
        if selection_enabled and channel is not None:
            if retained_revision is None and not configured_channel:
                # Reuse the authorized source read; a friendly name cannot carry
                # another resource's backend preference.
                try:
                    source_agent = await channel_backend.load_backend_agent(
                        deps.anthropic,
                        deps.sessionmaker,
                        tenant_id=tenant_id,
                        agent_name=(agent.metadata or {}).get(
                            MA_METADATA_KEY_NAME, config.agent_name
                        )
                        or "",
                        actual_agent=agent,
                    )
                except channel_backend.AgentBackendRefused as error:
                    _log_backend_unsupported("source_agent_lookup", error)
                    raise AdmissionDenied(
                        reason="backend_unsupported", cause="agent_backend"
                    ) from error

                async def select(
                    channel: ChannelRef = channel,
                ) -> tuple[ConfigRevision | None, bool, Literal["channel", "agent", "default"]]:
                    # Its own session per attempt: a missed policy fence rolls it back
                    # (retry_fences), so nothing is held while waiting for a writer.
                    async with deps.sessionmaker() as selection_session:
                        selected = await channel_backend.resolve_turn_backend(
                            selection_session,
                            channel,
                            source_agent,
                            enabled=True,
                            validate_origin=(
                                verify_origin if deps.agent_backends else _require_backend_origin
                            ),
                            thread=thread_choice,
                        )
                        # Preparation uses another transaction. Publish the immutable
                        # effective revision and its origin before that transaction.
                        await selection_session.commit()
                        return selected

                source: Literal["channel", "agent", "default"] = "agent"
                try:
                    # The shared policy fence is a try-lock: a turn admitted while an
                    # admin's policy write holds it waits (bounded) instead of failing
                    # with an error nobody can act on (smoke 0eee1b8e J7, Ref 8V6AW4).
                    backend_revision, backend_ever_shared, source = await retry_fences(
                        select, busy_error=PolicyBusyError
                    )
                    backend = (
                        check_backend(backend_revision, providers=providers)
                        if backend_revision is not None
                        else None
                    )
                except (channel_backend.AgentBackendRefused, BackendUnsupported) as error:
                    _log_backend_unsupported("agent_preference", error)
                    raise _backend_refusal(backend_revision, source, providers, error) from error
                backend_revision_origin = source if source != "default" else None
                if backend_revision is not None:
                    backend_footer_profile = backend_revision.profile
            elif retained_revision == 0 and not configured_channel:
                async with deps.sessionmaker() as selection_session:
                    preference = await channel_backend.current_agent_backend(
                        selection_session,
                        tenant_id,
                        derive_agent_uuid(tenant_id=tenant_id, ma_agent_id=agent.id),
                    )
                if preference is not None and preference.backend is not None:
                    backend_footer_profile = resolve_default(BackendConfig()).profile

    async def take_step_model() -> None:
        """A workflow step's own model replaces its place's, whichever tier chose that
        (a pin, a conversation's pick or the agent), so pricing and the session run it."""
        nonlocal backend_revision, backend
        lane, model = backend_revision, step_model
        if model is None or lane is None:
            return

        async def stepped() -> ConfigRevision:
            # Allocated under the policy fence, as `resolve_turn_backend` allocates its own.
            async with deps.sessionmaker() as step_session:
                await lock_policy_writes_shared(step_session, tenant_id=tenant_id)
                revision = await step_revision(step_session, lane, model, settings=deps.settings)
                await step_session.commit()
                return revision

        backend_revision = await retry_fences(stepped, busy_error=PolicyBusyError)
        try:
            backend = check_backend(
                backend_revision,
                providers=providers if selection_enabled else None,
            )
        except BackendUnsupported as err:
            _log_backend_unsupported("step_model", err)
            raise AdmissionDenied(
                reason="backend_unsupported",
                cause="model_unavailable",
                provider=backend_revision.backend,
            ) from err

    if not deps.agent_backends:
        await resolve_preference()
        await take_step_model()
        _name_backend(backend_revision)

    # An agent chat's own scope is no channel: as on Claude, a conversation outside one
    # counts toward no channel budget and is no channel in a spend report.
    own_scope = origin == "agent_chat" and channel_id.startswith(CHANNEL_SCOPE_PREFIX)
    budget_channel_id = agent_permissions(policy, grant.agent.names).budget_channel or (
        dm_source_channel_id if is_dm else None if own_scope else channel_id
    )
    spend_request = SpendRequest(
        tenant_id=tenant_id,
        platform_user_id=external_user_id,
        platform=platform,
        channel_id=budget_channel_id,
        agent_id=agent.id,
        person=spend_person,
    )
    # One gate decides balance, channel budget and allowance, in that order, on
    # one checked-out connection under READ COMMITTED. A turn no person pays for skips it.
    async with deps.sessionmaker() as billing_session:
        block = (
            None
            if billing_exempt is not None
            else await spend_gate(
                billing_session,
                request=spend_request,
                markup=deps.markup,
                now=now,
            )
        )
        mark("spend_gate")
        if block == "balance_depleted":
            from daimon.core.stores import tenant_ledger

            credited = await tenant_ledger.ever_credited(billing_session, tenant_id=tenant_id)
            raise AdmissionDenied(
                reason="balance_depleted", cause=None if credited else "no_credit_yet"
            )
        if block == "cap_exceeded":
            raise AdmissionDenied(reason="cap_exceeded")
        if block == "allowance_exhausted":
            raise AdmissionDenied(reason="allowance_exhausted")
        budget_exceeded = block == "budget_exceeded"
        channel_skill_rows = (
            []
            if is_dm or budget_exceeded
            else await list_channel_skills(
                billing_session, tenant_id=tenant_id, platform=platform, channel_id=channel_id
            )
        )
    if budget_exceeded:
        notices = await place_feature(
            deps.sessionmaker,
            deps.settings,
            FeaturePlace.of(tenant_id, platform, budget_channel_id),
            "budget_notices",
        )
        if notices.on:
            spawn_budget_notice(
                sessionmaker=deps.sessionmaker,
                notifier=deps.budget_notifier,
                tenant_id=tenant_id,
                platform=platform,
                channel_id=budget_channel_id,
                now=now,
                server_admins=deps.server_admins,
            )
        raise AdmissionDenied(reason="channel_budget_exceeded")
    if billing_exempt is None:
        register_spend_recheck(
            partial(
                spend_gate_in_new_session,
                deps.sessionmaker,
                request=spend_request,
                markup=deps.markup,
                checks=AFTER_QUEUE_CHECKS,
            )
        )

    skill_place = SkillPlace(
        tenant_id, platform, None if is_dm else channel_id, grant.agent.names, channel_skill_rows
    )

    # Daimon record skills are record references, resolved by the harness's mount
    # pipeline. Anthropic's platform/channel catalog is never queried.
    gathered: Gathered = (
        ((), (), (), ())
        if daimon_record
        else await gather_skills(deps, agent, skill_place, now=now)
    )

    async def with_skills(admitted: Admission) -> Admission:
        if daimon_record:
            return _with_gathered(admitted, gathered)
        return await select_skills(deps, admitted, skill_place, now=now, gathered=gathered)

    mark("channel_skills")

    if deps.agent_backends:
        await resolve_preference()
        await take_step_model()
        _name_backend(backend_revision)
        # A new conversation prepares its agent for the provider here.
        mark("backend")
    _refuse_managed_fallback(daimon_record=daimon_record, revision=backend_revision)

    # The model this conversation's people chose, read fresh for every turn.
    backend_thread_id = _thread_of(backend_agent_revision) if backend_revision else None
    chosen = thread_choice.consent if thread_choice is not None else None
    thread_applied = (
        chosen is not None
        and backend_revision is not None
        and backend_revision.backend == chosen.backend
        and effective_model(backend_revision.backend, backend_revision.model)
        == effective_model(backend_revision.backend, chosen.model)
    )
    async with deps.sessionmaker() as session:
        # A self-hosted turn is held to the agent's hosts as it is prepared (`load_turn_setup`);
        # one on any other provider can't be.
        if (backend_revision is None or not open_models(backend_revision.backend)) and (
            await agent_host_rule(session, tenant_id, agent.id) is not None
        ):
            raise AdmissionDenied(reason="backend_unsupported", cause="host_rule")
        thread_model = await apply_thread_model(
            session,
            agent=agent,
            tenant_id=tenant_id,
            platform=platform,
            conversation_id=conversation_key(
                channel_id=channel_id, thread_id=thread_id, is_dm=is_dm
            ),
            anthropic_backend=backend_revision is None or backend_revision.model is None,
            thread_applied=thread_applied,
        )
    agent = thread_model.agent
    mark("thread_model")

    result = Admission(
        is_platform_admin=platform_admin,
        effective_is_admin=effective_admin,
        backend_revision=backend_revision,
        backend_revision_origin=backend_revision_origin,
        backend_counterpart=backend_counterpart,
        backend_agent_revision=backend_agent_revision,
        backend_thread_id=backend_thread_id,
        backend_footer_profile=backend_footer_profile,
        selfhosted_harness_id=selfhosted_harness_id,
        backend_follow=backend_follow,
        backend_ever_shared=backend_ever_shared,
        backend=backend,
        memory_read_only=memory_read_only,
        asks_before_publishing=_asks_before_publishing(policy, grant),
        approval_gate=_approval_gate_for(deps, policy, grant, agent.id),
        daimon_rule_tools=daimon_rule_tools,
        source_sealed=source_sealed,
        source_shared=source_shared,
        hold=hold,
        shared_channel=shared,
        facts_wait=facts_budget,
        relay_scoped=relay_agent,
        origin_channel_id=channel_id,
        origin_thread_id=thread_id,
        origin_seal_ids=seal_ids,
        # Every DM-admitted session is private: the transcript tools never open
        # it to anyone but its own execution grant, admins included. /dm-me
        # replaces this with its execution-specific grant.
        private_dm_id=(thread_id or channel_id) if is_dm else None,
        account_id=account_id,
        agent=agent,
        environment=environment,
        config=config.model_copy(update={"responder_ma_agent_id": agent.id}),
        budget_channel_id=budget_channel_id,
        billing_exempt=billing_exempt,
        grant=grant,
        model_override=thread_model.model_override,
        model_effort=thread_model.model_effort,
        model_fell_back=thread_model.fell_back,
        web=await _web_links(deps, tenant_id, account_id, chat_admin=effective_admin),
        **_room_rule(github_mode, None if is_dm or platform != "discord" else audience, person),
    )
    result = await with_skills(replace(result, features=await features_at(result)))
    await require_tool_limits_hold(deps, result)
    if (follow_generation is not None or released) and (
        in_place := await _selfhosted_in_place(deps, state_store, own_slot, result)
    ) is not None:
        # The preparation moves the binding to the new model, and only then consumes a
        # confirmed switch's request, so a refused preparation leaves it for the next turn.
        result = replace(result, settles_release=in_place if released else None)
        follow_generation, released = None, False
    if follow_generation is not None:
        # Admitted: this conversation follows its agent (M03), only if its slot is
        # still the binding this message read (a concurrent move or card wins).
        await release_now(
            deps.sessionmaker,
            state_store,
            own_slot,
            generation=follow_generation,
            tenant_id=tenant_id,
            account_id=account_id,
            now=now,
            openai_project=deps.openai_project,
        )
    if released:
        # Admitted: now the release may consume its request (`daimon.core.thread_release`).
        await apply_thread_release(
            deps.sessionmaker,
            state_store,
            own_slot,
            tenant_id=tenant_id,
            account_id=account_id,
            now=now,
            openai_project=deps.openai_project,
        )
    mark("result")
    _log.info(
        "turn.admission_timing",
        tenant_id=str(tenant_id),
        platform=platform,
        channel_id=channel_id,
        thread_id=thread_id,
        total_ms=elapsed_ms(started),
        stage_ms=stage_ms,
    )
    return result


async def _selfhosted_in_place(
    deps: TurnDeps, store: StateStore, slot: Slot, admission: Admission
) -> int | None:
    """The generation of `slot`'s self-hosted binding when this turn goes on in it: the
    agent that answers there still does, on a self-hosted model. Changing the model there
    keeps the session and its workspace, so nothing is released. None otherwise."""
    from daimon.core.stores.selfhosted_answering import answers

    revision = admission.backend_revision
    if revision is None or revision.backend != LOOP.provider or revision.thread_mode == "shared":
        return None
    binding = await store.get_binding(slot)
    if binding is None or binding.provider != LOOP.provider:
        return None
    async with deps.sessionmaker() as session:
        same_agent = await answers(session, binding, admission.agent.id)
    return binding.generation if same_agent else None


async def _record_requester(
    session: AsyncSession,
    *,
    principal_id: uuid.UUID,
    account_id: uuid.UUID,
    requester_org: RequesterOrg,
    requester_home_id: str | None,
    role: Role | None,
    already_foreign: bool,
) -> None:
    """Write what the platform verified about the requester, and nothing it did not.

    HOST: the adapter's live role, if any. OTHER: the foreign marker, and role USER
    whatever the caller passed, so a stored admin is demoted. UNKNOWN: nothing at
    all, so a lookup that failed once never demotes or promotes a stored role. OUTSIDER:
    nothing, as for UNKNOWN. A principal already marked foreign is written USER on any
    verdict but UNKNOWN and OUTSIDER,
    so a HOST claim never restores an admin role it lost.
    """
    if requester_org is RequesterOrg.OTHER:
        if not requester_home_id:
            raise ValueError("requester_home_id is required when requester_org is OTHER")
        await mark_principal_foreign(session, principal_id=principal_id, home_id=requester_home_id)
        await set_role(session, account_id, Role.USER)
    elif requester_org is RequesterOrg.HOST and role is not None:
        await set_role(session, account_id, Role.USER if already_foreign else role)


async def _record_shared_channel(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    platform: str,
    channel_id: str,
    thread_id: str | None = None,
    requester_org: RequesterOrg,
    channel_shared: bool | None,
    mode: AudienceMode | None = None,
    public_thread: bool = False,
) -> ChannelAudience:
    """The channel's audience, recording it as shared when learned.

    The platform's live signal wins as the recorded source; a verified `OTHER`
    requester also reveals it. An `UNKNOWN` requester never marks a channel. A Discord
    turn never writes the permanent mark: its audience is live, so a room opens again
    when its outsider leaves.
    """
    source: Literal["platform", "client"] | None = None
    if platform == "discord":
        pass
    elif channel_shared is True:
        source = "platform"
    elif requester_org is RequesterOrg.OTHER:
        source = "client"
    if source is not None:
        await mark_channel_shared(
            session,
            tenant_id=tenant_id,
            platform=platform,
            channel_id=channel_id,
            source=source,
        )
        return ChannelAudience(contained=True, known=True, narrow=False, source="registry")
    return await channel_has_outsiders(
        session,
        tenant_id=tenant_id,
        platform=platform,
        channel_id=channel_id,
        thread_id=thread_id,
        mode=mode,
        public_thread=public_thread,
    )


async def _turn_person(
    session: AsyncSession,
    deps: TurnDeps,
    *,
    tenant_id: uuid.UUID,
    platform: str,
    principal_platform: str | None,
    external_user_id: str,
    requester_org: RequesterOrg,
    foreign: bool,
    mode: AudienceMode,
    event_role_ids: tuple[str, ...] | None,
    helper_person: Standing | None = None,
) -> tuple[AudienceMode, Standing | None, tuple[str, ...] | None]:
    """The mode the room rule reads a turn under, and the standing of the person it is for.

    A Discord turn reads its server's mode; a web chat of a Discord server reads that
    server's mode, with the linked Discord member as its person (an unlinked person or a
    visitor is no member of it). Every other platform has no room rule. The standing is read in
    Report only too, so its log sees what `on` would do (`daimon.core.outside_access`). A
    helper's turn takes the standing its asking turn read (`helper_person`).
    """
    if platform == "web":
        from daimon.core.stores.tenants import get_tenant

        tenant = await get_tenant(session, tenant_id)
        if tenant is None or tenant.platform != "discord":
            return "off", None, None
        mode = await audience_mode(session, FeaturePlace(tenant_id, "discord"))
    elif platform != "discord":
        return "off", None, None
    if mode == "off":
        return "off", None, None
    if foreign:
        return mode, "not_internal", None
    if platform == "web" and (
        requester_org is RequesterOrg.OTHER or (principal_platform or platform) != "discord"
    ):
        return mode, "not_internal", None
    if helper_person is not None:
        return mode, helper_person, None
    roles_read: list[tuple[str, ...]] = []
    person = await person_standing(
        session,
        tenant_id=tenant_id,
        user_id=external_user_id,
        event_role_ids=event_role_ids,
        resolver=deps.membership_resolver,
        roles_read=roles_read,
    )
    return mode, person, roles_read[0] if roles_read else None


def _room_rule(
    mode: AudienceMode, audience: ChannelAudience | None, person: Standing | None
) -> dict[str, Any]:
    """The room rule's fields of an `Admission`: its GitHub answer, inputs and room cue."""
    return {
        "github": outside_access(mode=mode, audience=audience, standing=person).github,
        "person": person,
        "room": audience,
        "room_readers": room_cue(mode, audience),
    }


def _narrow_by_facts(audience: ChannelAudience | None, mode: AudienceMode) -> bool:
    """Whether the stored facts call the room narrow, in mode `on`."""
    return mode == "on" and audience is not None and audience.source == "facts" and audience.narrow


def _without_identity_servers(
    deps: TurnDeps,
    agent: BetaManagedAgentsAgent,
    *,
    mode: AudienceMode,
    audience: ChannelAudience | None,
    tenant_id: uuid.UUID,
    channel_id: str,
    agent_name: str | None,
) -> BetaManagedAgentsAgent:
    """The agent as its room runs it: with no signed-identity server in a contained room.

    Only the stored facts of a Discord room in mode `on` take the servers away. Mode
    `shadow` leaves them and logs the agents that would lose them.
    """
    if audience is None or not identity_relay_server_names(agent, public_url=deps.public_url):
        return agent
    if outside_access(mode=mode, audience=audience, standing=None).identity_servers_out:
        return without_identity_relays(agent, public_url=deps.public_url)[0]
    if mode == "shadow" and audience.shadow is not None and audience.shadow.contained:
        log_shadow(
            "tool_removed",
            tenant_id=tenant_id,
            channel_id=channel_id,
            agent=agent_name,
            reason="identity_server",
        )
    return agent


def _log_shadow_hold(
    shadow: ChannelAudience | None,
    *,
    hold: TurnHold | None,
    tenant_id: uuid.UUID,
    channel_id: str,
    agent_name: str | None,
) -> None:
    """Log a turn that mode `on` would hold and that nothing holds today."""
    if shadow is None or not shadow.contained or hold is not None:
        return
    log_shadow(
        "turn_held",
        tenant_id=tenant_id,
        channel_id=channel_id,
        agent=agent_name,
        reason="room_contained" if shadow.known else "room_unknown",
    )


def requester_is_client(requester_org: RequesterOrg, *, foreign: bool = False) -> bool:
    """The requester needs a channel hold when outside this workspace."""
    return requester_org is not RequesterOrg.HOST or foreign


def require_known_answer(reason: str | None) -> None:
    """Turn every non-configuration no-answer into its own refusal."""
    refusals: dict[str, AdmissionDenialReason | None] = {
        "not_known": "membership_unavailable",
        "several_agents": "several_agents",
        "not_their_space": "not_their_space",
        "no_private_agent": "no_private_agent",
        "outside_private_place": "outside_private_place",
        "no_agent": None,
    }
    if reason is not None and (refusal := refusals[reason]) is not None:
        raise AdmissionDenied(reason=refusal)


def turn_start_hold(
    *, platform: str, channel_id: str, client: bool, shared: bool, is_dm: bool
) -> TurnHold | None:
    """The turn's hold, or the private-chat refusal before any agent is picked."""
    if is_dm and client:
        raise AdmissionDenied(reason="client_requester")
    return TurnHold(platform, channel_id, client) if (client or shared) and not is_dm else None


def require_turn_start(
    policy: TenantAccessPolicy,
    subject: Subject,
    place: Place,
    hold: TurnHold | None,
) -> None:
    """Membership, protection, then invoker allowlist; any denial refuses the turn."""
    decision = authorize(policy, subject=subject, action=Action.START_TURN, place=place, hold=hold)
    if not decision:
        raise AdmissionDenied(
            reason="invoker_not_allowed"
            if decision.reason == "invoker_not_allowed"
            else "writers_none"
        )


async def _helper_reach(
    deps: TurnDeps,
    tenant_id: uuid.UUID,
    platform: str,
    channel_id: str,
    helper: HelperCall,
    *,
    account_id: uuid.UUID,
) -> tuple[bool, bool]:
    """Whether a helper's agent is the asker's copy or the channel's own responder (no
    thread binding), and whether the person owns it."""
    target = helper.target
    async with deps.sessionmaker() as session:
        channel = await resolve_config(
            session,
            context=ScopeContext(tenant_id=tenant_id, channel_id=channel_id, platform=platform),
            default=deps.deployment_default,
        )
        owned = await agent_owners.is_owner(
            session,
            tenant_id,
            derive_agent_uuid(tenant_id=tenant_id, ma_agent_id=target.ma_agent_id),
            account_id,
        )
    here = target.ma_agent_id == helper.asked_by or channel.agent_name == target.name
    return here, owned


def require_run_agent(policy: TenantAccessPolicy, grant: AdmissionGrant) -> None:
    """The agent pin, then channel isolation; any denial refuses the turn."""
    unattended = grant.act_for_creator or not grant.human_invocation
    if (
        unattended
        and agent_invoker_roles(policy, grant.agent.names)
        and not holds_agent_roles(policy, grant.agent.names, grant.subject)
    ):
        # Unattended: only a freshly verified owner holding every required role.
        raise AdmissionDenied(reason="invoker_not_allowed")
    subject = grant.subject
    if grant.is_dm:
        subject = dm_agent_subject(subject, cold_dm=grant.cold_dm, unattended=unattended)
    if grant.cold_dm and not authorize(
        policy,
        subject=subject,
        action=Action.DIRECT_MESSAGE,
        agent=grant.agent,
        recipient_id=subject.platform_user_id,
    ):
        raise AdmissionDenied(reason="own_agents_only")
    # A helper's turn: its agent must also belong here, as a hand-off's must.
    _require_agent_action(
        policy,
        subject=subject,
        action=Action.RUN_AGENT if grant.asked_by is None else Action.ASK_AGENT,
        surface=grant.surface,
        agent=grant.agent,
        place=grant.run_place,
        hold=grant.hold,
        answers_here=grant.helper_here,
        reach=AgentReach(owned=grant.helper_owned),
    )


def _require_agent_action(
    policy: TenantAccessPolicy,
    *,
    subject: Subject,
    action: Action,
    surface: Surface,
    agent: AgentRef,
    place: Place,
    hold: TurnHold | None,
    answers_here: bool,
    reach: AgentReach,
) -> None:
    decision = authorize(
        policy,
        subject=subject,
        action=action,
        surface=surface,
        agent=agent,
        place=place,
        hold=hold,
        answers_here=answers_here,
        reach=reach,
    )
    if not decision:
        if decision.reason in ("own_agents_only", "invoker_not_allowed"):
            raise AdmissionDenied(reason=decision.reason)
        # `admin_required`: a helper the person may not bring here.
        raise AdmissionDenied(
            reason="invoker_not_allowed"
            if decision.reason == "admin_required"
            else "runs_elsewhere"
        )


def require_public_discord_permission(
    policy: TenantAccessPolicy,
    *,
    subject: Subject,
    agent: AgentRef,
    place: Place,
) -> None:
    require_turn_start(policy, subject, place, None)
    _require_agent_action(
        policy,
        subject=subject,
        action=Action.RUN_AGENT,
        surface=Surface.CHANNEL,
        agent=agent,
        place=place,
        hold=None,
        answers_here=False,
        reach=AgentReach(owned=False),
    )


def _approval_gate_for(
    deps: TurnDeps,
    policy: TenantAccessPolicy,
    grant: AdmissionGrant,
    agent_id: str,
    *,
    dm_follows: bool = False,
) -> ApprovalGate | None:
    """None for a DM unless `dm_approvals` is on; a DM then reads the agent's or the
    workspace value, as it has no channel or thread rule of its own. A helper's turn
    reads the stricter of its own agent's and the asking agent's value here."""
    if (grant.is_dm and not dm_follows) or grant.platform is None or not deps.tool_safety.enabled:
        return None
    platform = grant.platform
    gates = [
        resolve_approval_gate(
            policy,
            platform=platform,
            channel_id=None if grant.is_dm else grant.channel_id,
            thread_id=None if grant.is_dm else grant.thread_id,
            agent_id=agent,
        )
        for agent in dict.fromkeys((agent_id, grant.asked_by or agent_id))
    ]
    return replace(stricter_gate(*gates), tenant_id=grant.tenant_id)


def stricter_gate(gate: ApprovalGate, *others: ApprovalGate) -> ApprovalGate:
    """The gate that asks: one allowing writes (Off, set by someone) only when all do. Pure."""
    return next((g for g in (gate, *others) if not (g.value == "off" and g.set_by)), gate)


async def refresh_approval_gate(deps: TurnDeps, admission: Admission) -> ApprovalGate | None:
    """Read the effective gate for this admitted tenant and actual origin, uncached."""
    grant = admission.grant
    dm_follows = admission.shown("dm_approvals")
    if (
        grant is None
        or grant.platform is None
        or (grant.is_dm and not dm_follows)
        or not deps.tool_safety.enabled
    ):
        return None
    async with deps.sessionmaker() as session:
        policy = await load_access_policy(session, tenant_id=grant.tenant_id)
    return _approval_gate_for(deps, policy, grant, admission.agent.id, dm_follows=dm_follows)


def _asks_before_publishing(policy: TenantAccessPolicy, grant: AdmissionGrant) -> bool:
    return not authorize(
        policy,
        subject=grant.subject,
        action=Action.PUBLISH,
        agent=grant.agent,
        origin=grant.run_place,
        hold=grant.hold,
    )


def own_agent_here(policy: TenantAccessPolicy, agent: AgentRef, place: Place) -> bool:
    """An isolated channel's own agent at work there, whose memory stays writable."""
    here = channel_permissions(
        policy,
        channel_id=place.channel_id,
        parent_channel_id=place.parent_channel_id,
    )
    return at_home(agent_permissions(policy, agent.names), here)


# Keep the grant-shaped entry point alongside the pure calculation.
def _is_own_agent(  # pyright: ignore[reportUnusedFunction]
    policy: TenantAccessPolicy, grant: AdmissionGrant
) -> bool:
    return own_agent_here(policy, grant.agent, grant.run_place)


async def _tightened_hold(
    session: AsyncSession,
    admission: Admission,
    grant: AdmissionGrant,
    resolver: MembershipResolver | None = None,
    *,
    now: datetime | None = None,
) -> tuple[AdmissionGrant, bool, ChannelAudience | None]:
    """The grant, shared flag and the room's audience, with what was learned since admission;
    never relaxed.

    A requester marked foreign, or a channel recorded as shared, since the turn
    was admitted holds it to its channel now, drops its admin standing and makes
    the subject a client. So does a requester who lost their last internal role in a
    team room, which is open for its internal people only. Whatever the admission
    already held stays held. The audience is None for a DM and for a grant with no
    platform or requester.
    """
    shared = admission.shared_channel
    external_id = grant.subject.platform_user_id
    if grant.platform is None or external_id is None:
        return grant, shared, None
    if grant.is_dm:
        # A DM moved from a channel is budgeted to it. A private answer has
        # no source by design, even when it bills a room.
        source = (
            grant.dm_source.channel_id
            if grant.dm_source is not None
            else None
            if grant.dm_no_source
            else admission.budget_channel_id
        )
        refusal = await private_turn_hold(
            session,
            tenant_id=grant.tenant_id,
            platform=grant.platform,
            user_id=external_id,
            source_channel_id=source,
            now=now,
        )
        if isinstance(refusal, str):
            raise AdmissionDenied(reason=refusal)
        if refusal is not None:
            raise DmSourceSealedError("dm_source_shared", confirmed=refusal.known)
        return grant, shared, None
    principal = await find_platform_principal(
        session, tenant_id=grant.tenant_id, platform=grant.platform, external_id=external_id
    )
    client = grant.subject.client or (
        principal is not None and principal.foreign_home_id is not None
    )
    audience = await channel_has_outsiders(
        session,
        tenant_id=grant.tenant_id,
        platform=grant.platform,
        channel_id=grant.channel_id,
        thread_id=grant.thread_id,
        now=now,
        public_thread=grant.public_thread,
    )
    shared = shared or audience.contained
    platform = grant.platform
    if (
        not client
        and audience.team_by_mark
        and await requester_standing(
            session,
            tenant_id=grant.tenant_id,
            user_id=external_id,
            channel_id=grant.channel_id,
            resolver=resolver,
            mode="on",
        )
        is not RequesterOrg.HOST
    ):
        client = True
    if _narrow_by_facts(audience, "on") and not grant.narrow_room:
        grant = replace(grant, narrow_room=True)
    if not (client or shared):
        return grant, shared, audience
    hold = TurnHold(platform, grant.channel_id, client)
    if grant.hold is not None:
        hold = TurnHold(
            hold.platform,
            grant.hold.channel_id,
            client or grant.hold.client,
            relay=grant.hold.relay,
        )
    subject = replace(grant.subject, is_admin=False, client=hold.client)
    return replace(grant, subject=subject, hold=hold), shared, audience


async def reauthorize(deps: TurnDeps, admission: Admission) -> Admission:
    """Decide an admission again, on the policy as it is now.

    Called at the moment a session is built, reused, replaced or recovered:
    protection, the invoker allowlist and the agent pin are re-asked of
    `authorize` with a fresh policy read, and a turn that would now be
    refused raises `AdmissionDenied` before any session runs it. A seal added
    since admission joins the turn's seal ids (they only grow), so the
    session is stamped with it and memory turns read-only. An unreadable
    policy raises `AccessPolicyUnreadable` -- refused, never open.

    A hand-built admission with no recorded grant (tests only) is returned
    unchanged.
    """
    return (await _decide_again(deps, admission))[0]


def require_same_hold(made_with: Admission, current: Admission) -> Admission:
    """`current`, refused when its hold is not the one the turn is being made with.

    What a turn may carry, the hold its conversation records and the credential it is given
    all come from `made_with`. A hold that changed since is never taken over part-way: the
    turn waits (`SessionBusyError`, "credential_hold") and the next one is prepared under it.
    Nothing has been sent where this is asked.
    """
    if current.hold != made_with.hold:
        raise SessionBusyError(
            pending_reasons=("credential_hold",),
            retry_after=datetime.now(UTC) + timedelta(seconds=1),
        )
    return current


async def reauthorize_in_room(
    deps: TurnDeps,
    admission: Admission,
    *,
    tenant_id: uuid.UUID,
    platform: str,
    now: Callable[[], datetime],
) -> tuple[Admission, str | None]:
    """`reauthorize`, and the Space of the turn's room (`room_space_for_turn`; None when it is
    unknown or Spaces is not On). The turn's hold and seals, the Spaces switch and the room's
    Space are decided from one snapshot at one evaluation time, `now` called once after the
    snapshot is taken.

    A membership lookup can still run inside or after the snapshot, on its resolver's own
    time. A change committed after the snapshot is not seen here."""
    from daimon.core.place_decision import room_space_in

    asked = room_call(admission, tenant_id=tenant_id, platform=platform)
    if asked is None or not asked.known:
        return await _decide_again(deps, admission, now=now)

    async def space(
        session: AsyncSession, current: Admission, policy: TenantAccessPolicy, at: datetime
    ) -> str | None:
        caller = room_call(current, tenant_id=tenant_id, platform=platform)
        if caller is None:
            return None
        return await room_space_in(session, caller, clock=lambda: at, policy=policy)

    return await _decide_again(deps, admission, space=space, now=now)


def room_call(admission: Admission, *, tenant_id: uuid.UUID, platform: str) -> CallPlace | None:
    """The place whose Space the turn's data access belongs to; None when Spaces do not
    decide it."""
    from daimon.core.access_policy import place_thread_id
    from daimon.core.call_place import CallPlace

    grant = admission.grant
    if (
        platform != "discord"
        or grant is None
        or grant.platform != platform
        or grant.tenant_id != tenant_id
        or grant.surface != Surface.CHANNEL
        or grant.is_dm
        or not grant.channel_id
    ):
        return None
    return CallPlace(
        tenant_id,
        "turn",
        "discord",
        "channel",
        admission.account_id,
        grant.subject.platform_user_id,
        grant.channel_id,
        place_thread_id(grant.thread_id),
        public_thread=grant.public_thread,
        held=admission.hold.channel_id if admission.hold else None,
        attended=True,
    )


async def _wait_for_room_facts(deps: TurnDeps, admission: Admission, grant: AdmissionGrant) -> None:
    """Wait for a fresh publish of the room's facts, in sessions that end before the snapshot
    is taken: inside it a publish would never be seen."""
    if (
        grant.platform != "discord"
        # Held and narrow already: both only tighten, so no fact can change this turn.
        or (grant.hold is not None and grant.narrow_room)
        or (grant.is_dm and grant.dm_source is None)
    ):
        return
    async with deps.sessionmaker() as session:
        place = FeaturePlace(grant.tenant_id, "discord", grant.channel_id)
        if await audience_mode(session, place) != "on":
            return
        budget = admission.facts_wait
        budget.waited_s += (
            await wait_for_usable_facts(
                session, tenant_id=grant.tenant_id, budget_s=FACTS_WAIT_S - budget.waited_s
            )
            or 0.0
        )


@dataclass(frozen=True)
class WhoMay:
    """What `decide_who_may` found, for `decide_next_input`."""

    admission: Admission
    #: None for a hand-built admission with no recorded grant (tests only): nothing is decided.
    policy: TenantAccessPolicy | None = None
    grant: AdmissionGrant | None = None
    shared_channel: bool = False
    audience: ChannelAudience | None = None
    #: What the caller's `space` answered.
    room_space: str | None = None


async def _decide_again(
    deps: TurnDeps,
    admission: Admission,
    *,
    space: Callable[[AsyncSession, Admission, TenantAccessPolicy, datetime], Awaitable[str | None]]
    | None = None,
    now: Callable[[], datetime] = lambda: datetime.now(UTC),
) -> tuple[Admission, str | None]:
    """The one body of `reauthorize` and `reauthorize_in_room`: its two questions, in order."""
    who = await decide_who_may(deps, admission, space=space, now=now)
    return await decide_next_input(deps, who), who.room_space


async def decide_who_may(
    deps: TurnDeps,
    admission: Admission,
    *,
    space: Callable[[AsyncSession, Admission, TenantAccessPolicy, datetime], Awaitable[str | None]]
    | None = None,
    now: Callable[[], datetime] = lambda: datetime.now(UTC),
    fresh: bool = False,
) -> WhoMay:
    """The first question of `reauthorize`: whether this person may still have this agent's
    answer here. It decides the person, the agent, the room and a DM's source room, and asks
    nothing of the provider or the session's settings (`decide_next_input`): a finished answer
    is withheld for what this raises, and for nothing that raises.

    The policy, the hold and what `space` answers are decided from one snapshot, taken after the
    wait for room facts, at one evaluation time, `now` called once after the snapshot is taken.
    `space` is given the snapshot's session, the held turn, the policy and that time. A
    membership lookup keeps its resolver's own time; with `fresh` the platform is asked, and no
    remembered answer will do."""
    grant = admission.grant
    if grant is None:
        return WhoMay(admission)
    # Lazy: place_decision is loaded only where a place is decided.
    from daimon.core.place_decision import own_factory

    room_space: str | None = None
    await _wait_for_room_facts(deps, admission, grant)
    async with read_only_snapshot(own_factory(deps.sessionmaker)) as session:
        await take_snapshot(session)
        at = now()
        # The transaction's first policy load: a later one in it reuses these room rules.
        policy = stored = await load_access_policy(session, tenant_id=grant.tenant_id, now=at)
        if grant.public_thread:
            policy = with_public_thread_room(
                policy, channel_id=grant.channel_id, thread_id=grant.thread_id
            )
        # The opt-in conversation policy is separate from native personal-chat
        # surfaces (for example Teams), which also admit with is_dm=True.
        if grant.is_dm and (grant.cold_dm or grant.dm_source is not None):
            from daimon.core.stores.direct_messages import dm_enabled
            from daimon.core.stores.tenants import get_tenant

            tenant = await get_tenant(session, grant.tenant_id)
            if (
                tenant is None
                or tenant.archived_at is not None
                or tenant.provision_status != "ready"
                or not await dm_enabled(session, tenant_id=grant.tenant_id)
            ):
                raise AdmissionDenied(reason="invoker_not_allowed")
        if grant.surface is Surface.WEB:
            owner = person_of(grant.channel_id)
            if owner is None or not await person_still_here(
                session, tenant_id=grant.tenant_id, person_id=owner
            ):
                raise AdmissionDenied(reason="invoker_not_allowed")
        grant, shared_channel, audience = await _tightened_hold(
            session, admission, grant, deps.membership_resolver, now=at
        )
        if space is not None:
            current = replace(admission, grant=grant, hold=grant.hold)
            room_space = await space(session, current, stored, at)
    if grant.subject.platform_user_id is not None and (
        policy.invoker_role_ids
        or agent_invoker_roles(policy, grant.agent.names)
        # A web chat's membership is the member mirror's: only a role rule asks again.
        or (
            deps.membership_resolver is not None
            and grant.subject.verified_membership is not None
            and grant.surface is not Surface.WEB
        )
    ):
        subject = await resolve_subject(
            deps.sessionmaker,
            deps.membership_resolver,
            tenant_id=grant.tenant_id,
            user_id=grant.subject.platform_user_id,
            # The web app gets no gateway events to expire its cache: it always asks.
            require_fresh=fresh
            or grant.act_for_creator
            or grant.surface is Surface.WEB
            or bool(agent_invoker_roles(policy, grant.agent.names)),
        )
        if subject.verified_membership is not True:
            principal_platform = (
                admission.request.principal_platform
                if grant.platform == "web" and admission.request is not None
                else grant.platform
            )
            raise AdmissionDenied(
                reason=membership_refusal(subject, principal_platform=principal_platform)
            )
        if grant.hold is not None:
            subject = replace(subject, is_admin=False, client=grant.hold.client)
        grant = replace(grant, subject=subject)
    if grant.act_for_creator and (
        not authorize(
            policy, subject=grant.subject, action=Action.ACT_FOR_CREATOR, surface=Surface.ROUTINE
        )
        or not env_admits(
            deps.direct_message_policies, grant.tenant_id, grant.subject.platform_user_id or ""
        )
    ):
        raise AdmissionDenied(reason="invoker_not_allowed")
    require_turn_start(policy, grant.subject, grant.turn_place, grant.hold)
    require_run_agent(policy, grant)
    if grant.dm_source is not None and dm_source_limited(
        policy,
        source_channel_id=grant.dm_source.channel_id,
        source_thread_id=grant.dm_source.thread_id,
        source_thread_keys=grant.dm_source.thread_keys,
    ):
        raise DmSourceSealedError("dm_source_limited")
    return WhoMay(admission, policy, grant, shared_channel, audience, room_space)


async def decide_next_input(deps: TurnDeps, who: WhoMay) -> Admission:
    """The second question of `reauthorize`: what the session's next input runs under, now that
    `who` may have it. Its provider must still be available, and the session's settings follow
    the policy as it is now."""
    admission, policy, grant = who.admission, who.policy, who.grant
    if policy is None or grant is None:
        return admission
    shared_channel, audience = who.shared_channel, who.audience
    if deps.backend_selection_enabled and admission.backend_revision is not None:
        async with deps.sessionmaker() as session:
            providers = await configured_providers(session, tenant_id=grant.tenant_id)
        try:
            check_backend(admission.backend_revision, providers=providers)
        except BackendUnsupported as error:
            _log_backend_unsupported("reauthorize_policy", error)
            raise _backend_refusal(
                admission.backend_revision,
                admission.backend_revision_origin,
                providers,
            ) from error
    # The room rule again, on the room as it is now (`daimon.core.outside_access`), in the
    # mode admission read: no second read while preparation holds its lock. The person's
    # standing is admission's: a role lost since applies from their next turn.
    rule_mode = admission.github.mode
    room = None if grant.platform != "discord" or grant.is_dm else (audience or admission.room)
    github = outside_access(mode=rule_mode, audience=room, standing=admission.person).github
    log_github_answer(
        github, tenant_id=grant.tenant_id, channel_id=grant.channel_id, agent=admission.agent.name
    )
    seal_ids = admission.origin_seal_ids | limiting_ids_at(
        policy,
        channel_id=grant.channel_id,
        # A routine's grant names only its channel; the thread it posts to is the admission's.
        thread_id=grant.thread_id or admission.origin_thread_id,
    )
    # Memory posture is decided from the policy as it is now, not only from
    # new seals: a DM turn picks up `dm_memory_read_only` switched on since
    # admission. Read-only never relaxes back to writable here.
    memory_read_only = admission.memory_read_only or _memory_read_only(
        policy, grant, bool(seal_ids), await _dm_memory_read_only(deps, grant)
    )
    asks_before_publishing = _asks_before_publishing(policy, grant)
    approval_gate = _approval_gate_for(deps, policy, grant, admission.agent.id)
    rule_tools = await daimon_rule_tools_for(
        deps.sessionmaker, deps.tool_safety, tenant_id=grant.tenant_id, agent_id=admission.agent.id
    )
    # A room that became contained since admission answers with no signed-identity
    # server: the session is built from this agent.
    agent = admission.agent
    if audience is not None and audience.source == "facts" and audience.contained:
        agent = without_identity_relays(agent, public_url=deps.public_url)[0]
    room_readers = room_cue(rule_mode, room) if room is not None else admission.room_readers
    if (
        agent is admission.agent
        and github == admission.github
        and room_readers == admission.room_readers
        and grant == admission.grant
        and shared_channel == admission.shared_channel
        and seal_ids == admission.origin_seal_ids
        and memory_read_only == admission.memory_read_only
        and asks_before_publishing == admission.asks_before_publishing
        and approval_gate == admission.approval_gate
        and rule_tools == admission.daimon_rule_tools
    ):
        return admission
    return replace(
        admission,
        agent=agent,
        grant=grant,
        hold=grant.hold,
        shared_channel=shared_channel,
        origin_seal_ids=seal_ids,
        source_sealed=admission.source_sealed or bool(seal_ids),
        memory_read_only=memory_read_only,
        asks_before_publishing=asks_before_publishing,
        approval_gate=approval_gate,
        daimon_rule_tools=rule_tools,
        github=github,
        room=room,
        room_readers=room_readers,
    )


def inherited_memory_read_only(
    policy: TenantAccessPolicy,
    agent: AgentRef,
    place: Place,
    thread_id: str | None,
    seals: frozenset[str],
) -> bool:
    if not seals:
        return False
    own_channel = agent_permissions(policy, agent.names).home
    own = own_agent_here(policy, agent, place) and all(
        seal
        in {
            own_channel,
            thread_id,
            f"{own_channel}:{thread_id}" if thread_id is not None else None,
        }
        or home_of(policy, seal) == own_channel
        for seal in seals
    )
    return not own


async def restrict_inherited_memory(
    deps: TurnDeps, admission: Admission, seals: frozenset[str]
) -> Admission:
    """Historical work retains read-only memory after its channel is unsealed."""
    if not seals or admission.memory_read_only:
        return admission
    grant = admission.grant
    if grant is not None:
        async with deps.sessionmaker() as db:
            policy = await load_access_policy(db, tenant_id=grant.tenant_id)
        if not inherited_memory_read_only(
            policy, grant.agent, grant.run_place, grant.thread_id, seals
        ):
            return admission
    return replace(admission, memory_read_only=True)


async def require_current_spend(
    deps: TurnDeps,
    *,
    tenant_id: uuid.UUID,
    platform: str,
    external_user_id: str,
    budget_channel_id: str,
    agent_id: str,
    now: datetime,
    principal_platform: str | None = None,
) -> None:
    """The fresh spend gate for a watch send or report.

    `principal_platform` names the platform `external_user_id` is on when it is not
    `platform` (a web watch runs as the owner's linked chat id), so the allowance is that
    person's; the channel budget stays the thread's."""
    async with deps.sessionmaker() as session:
        person = (
            None
            if principal_platform is None or principal_platform == platform
            else await resolve_spend_person(
                session,
                tenant_id=tenant_id,
                platform_user_id=external_user_id,
                platform=principal_platform,
            )
        )
        block = await spend_gate(
            session,
            request=SpendRequest(
                tenant_id=tenant_id,
                platform_user_id=external_user_id,
                platform=platform,
                channel_id=budget_channel_id,
                agent_id=agent_id,
                person=person,
            ),
            markup=deps.markup,
            now=now,
        )
    if block == "budget_exceeded":
        raise AdmissionDenied(reason="channel_budget_exceeded")
    if block is not None:
        raise AdmissionDenied(reason=block)


def decide_before_send(
    deps: TurnDeps, admission: Admission, *, attended: bool = True
) -> Callable[[], Awaitable[None]]:
    """A last decision to run right before a message is sent into a session.

    Opening the stream and building the message await network calls after the
    session's last decision. A pin or protection added since refuses the send
    (`AdmissionDenied`); a seal or read-only change the session wasn't built
    with makes the turn wait (`SessionBusyError`) so the next one is prepared
    with it, rather than writing into a session mounted for the old decision.
    """

    async def decide() -> None:
        current = await reauthorize(deps, admission)
        require_prepared_settings(admission, current, attended=attended)

    return decide


def require_prepared_settings(
    admission: Admission, current: Admission, *, attended: bool = True
) -> None:
    """The second question of `decide_before_send`: whether the session `admission` prepared is
    still mounted for `current`, what `reauthorize` decides now. It guards what is written into
    the session, and says nothing about who may read what the session already answered."""
    if (
        current.origin_seal_ids != admission.origin_seal_ids
        or current.memory_read_only != admission.memory_read_only
        or current.hold != admission.hold
        or current.shared_channel != admission.shared_channel
        or (current.asks_before_publishing and not admission.asks_before_publishing)
        or (
            attended
            and admission.approval_gate is not None
            and admission.approval_gate.value == "off"
            and (current.approval_gate is None or current.approval_gate.value != "off")
        )
    ):
        raise SessionBusyError(
            pending_reasons=("seal",), retry_after=datetime.now(UTC) + timedelta(seconds=1)
        )


async def _dm_memory_read_only(deps: TurnDeps, grant: AdmissionGrant) -> bool:
    """The `dm_memory_read_only` feature for a DM turn; not read for any other turn. One
    workspace-wide setting, so the platform only has to be one that offers it."""
    if not grant.is_dm:
        return False
    # Lazy: host_memory reaches the rule views, which import the turn package.
    from daimon.core.host_memory import audience_memory_read_only

    place = FeaturePlace(grant.tenant_id, "discord")
    async with deps.sessionmaker() as session:
        setting = (await feature_in(session, None, place, "dm_memory_read_only")).on
        # The audience mode makes a DM's shared memory read-only too: the one rule.
        return setting or await audience_memory_read_only(
            session,
            place,
            agent=next((name for name in grant.agent.names if name), None),
            already_read_only=setting,
        )


def place_memory_read_only(
    policy: TenantAccessPolicy,
    agent: AgentRef,
    place: Place,
    sealed: bool,
    narrow_room: bool,
    dm_read_only: bool,
) -> bool:
    """A narrow room makes memory read-only even for its own agent."""
    return (sealed and not own_agent_here(policy, agent, place)) or dm_read_only or narrow_room


def _memory_read_only(
    policy: TenantAccessPolicy, grant: AdmissionGrant, sealed: bool, dm_read_only: bool
) -> bool:
    return place_memory_read_only(
        policy, grant.agent, grant.run_place, sealed, grant.narrow_room, dm_read_only
    )


async def _awaits_its_switch_here(
    deps: TurnDeps,
    source: BackendAgent,
    context: ScopeContext,
    *,
    responder_ma_agent_id: str | None,
) -> bool:
    """`source` is a copy awaiting its switch to answer this place (J1,
    `agent_fork.awaits_its_switch`, which the MCP tools ask too)."""
    from daimon.core.agent_fork import awaits_its_switch

    if source.source is None:
        return False
    async with deps.sessionmaker() as db:
        return await awaits_its_switch(
            db,
            tenant_id=context.tenant_id,
            copy_ma_agent_id=source.source.ref.id,
            metadata=source.source.spec.metadata,
            responder_ma_agent_id=responder_ma_agent_id,
            platform=context.platform,
            parent_channel_id=context.channel_id,
            thread_id=context.thread_id,
        )


async def capture_backend_source(
    deps: TurnDeps,
    source: BackendAgent,
    *,
    context: ScopeContext,
    subject: Subject,
    place: Place,
    is_dm: bool,
    slack_turn_context_id: uuid.UUID | None,
    private_dm_id: str | None,
    external_user_id: str | None = None,
    explicit_target_name: str | None = None,
    responder_ma_agent_id: str | None = None,
) -> BackendAgent:
    """Read the actual target's source in a verified host context, without admitting a turn.

    `responder_ma_agent_id` is the verified turn's responder, for a copy of it made here.
    Logs one `backend_source.capture_timing` line: its stages, and the outcome.
    """
    started, stage_ms = perf_counter(), dict[str, float]()
    outcome, detail = "failed", None
    try:
        captured = await _capture_backend_source(
            deps,
            source,
            context=context,
            subject=subject,
            place=place,
            is_dm=is_dm,
            slack_turn_context_id=slack_turn_context_id,
            private_dm_id=private_dm_id,
            external_user_id=external_user_id,
            explicit_target_name=explicit_target_name,
            responder_ma_agent_id=responder_ma_agent_id,
            stage_ms=stage_ms,
        )
        outcome = "captured"
        return captured
    except channel_backend.AgentBackendRefused as error:
        outcome = error.reason
        detail = error.detail if error.detail in channel_backend.REFUSAL_DETAILS else None
        raise
    finally:
        _log.info(
            "backend_source.capture_timing",
            tenant_id=str(context.tenant_id),
            agent_id=str(source.agent_id),
            platform=context.platform,
            channel_id=context.channel_id,
            thread_id=context.thread_id,
            outcome=outcome,
            detail=detail,
            total_ms=elapsed_ms(started),
            stage_ms=stage_ms,
        )


async def _capture_backend_source(
    deps: TurnDeps,
    source: BackendAgent,
    *,
    context: ScopeContext,
    subject: Subject,
    place: Place,
    is_dm: bool,
    slack_turn_context_id: uuid.UUID | None,
    private_dm_id: str | None,
    external_user_id: str | None,
    explicit_target_name: str | None,
    responder_ma_agent_id: str | None,
    stage_ms: dict[str, float],
) -> BackendAgent:
    from daimon.core.defaults.ma_index import find_environment_by_daimon_tag
    from daimon.core.mux_backend import resource_scope
    from daimon.core.mux_compat import retrieve_agent
    from daimon.core.session_compat import DEFAULT_MA_CAPABILITIES
    from daimon.core.stores.accounts import get_account_with_tenant
    from daimon.core.stores.identity import list_tenant_chat_platforms
    from daimon.core.turn.prepare import ProviderPreparationRequest
    from daimon.core.turn.runtime_manifest import capture_preparation_source

    mark = stage_timer(stage_ms)
    try:
        async with asyncio.timeout(PREVIEW_CAPTURE_BUDGET_S):
            if context.tenant_id != source.tenant_id or context.account_id is None:
                raise channel_backend.AgentBackendRefused("source_unavailable", detail="identity")
            if source.source is None:
                raise channel_backend.AgentBackendRefused("source_unavailable", detail="source")
            async with deps.sessionmaker() as db:
                account = await get_account_with_tenant(db, account_id=context.account_id)
                policy = await load_access_policy(db, tenant_id=context.tenant_id)
                config = await resolve_config(db, context=context, default=deps.deployment_default)
                answers_on = (
                    await list_tenant_chat_platforms(db, tenant_id=context.tenant_id)
                    if explicit_target_name is not None
                    else ()
                )
            mark("config")
            if account is None or account.tenant_id != context.tenant_id:
                raise channel_backend.AgentBackendRefused("source_unavailable", detail="identity")
            if (
                subject.platform_user_id is not None
                and subject.platform_user_id != account.platform_user_id
            ):
                raise channel_backend.AgentBackendRefused("source_unavailable", detail="identity")
            if explicit_target_name is not None:
                if (
                    context.platform != "cli"
                    or context.channel_id is not None
                    or context.thread_id is not None
                    or is_dm
                    or source.name != explicit_target_name
                ):
                    raise channel_backend.AgentBackendRefused(
                        "source_unavailable", detail="identity"
                    )
                config = config.model_copy(
                    update={
                        "configuration_target_name": explicit_target_name,
                        "configuration_target_ma_agent_id": source.source.ref.id,
                    }
                )
            if config.configuration_target_name is not None:
                target_matches = (
                    config.configuration_target_name == source.name
                    and config.configuration_target_ma_agent_id == source.source.ref.id
                )
            else:
                target_matches = (
                    config.agent_name == source.name
                    and config.responder_ma_agent_id
                    in (
                        None,
                        source.source.ref.id,
                    )
                )
            if (
                not target_matches
                and explicit_target_name is None
                and config.configuration_target_name is None
                and await _awaits_its_switch_here(
                    deps,
                    source,
                    context,
                    responder_ma_agent_id=config.responder_ma_agent_id or responder_ma_agent_id,
                )
            ):
                # J1/J2: a new copy of this place's responder, made here. Its confirmed
                # switch hands it this place too, so it reads as it will answer here:
                # this place's template and MCP, not a bare agent read.
                config = config.model_copy(
                    update={
                        "agent_name": source.name,
                        "responder_ma_agent_id": source.source.ref.id,
                    }
                )
                target_matches = True
            if not target_matches and explicit_target_name is None:
                # An agent-level setting (provider, model) names any agent the requester
                # may edit, e.g. a copy that isn't this place's responder: read that
                # agent's own source rather than refusing every place but its home.
                return await capture_agent_source(
                    deps, source, account_id=context.account_id, subject=subject
                )
            if not target_matches or config.environment_name is None:
                raise channel_backend.AgentBackendRefused(
                    "source_unavailable", detail="environment"
                )
            label = external_user_id or account.platform_user_id
            if not label:
                raise channel_backend.AgentBackendRefused("source_unavailable", detail="identity")
            scope = resource_scope(
                tenant_id=str(context.tenant_id),
                account_id=str(context.account_id),
                authorization_id="backend-preview",
            )
            # Independent reads: one round trip, not two.
            actual, environment = await asyncio.gather(
                retrieve_agent(
                    deps.anthropic, source.source.ref.id, scope=scope, records=deps.sessionmaker
                ),
                find_environment_by_daimon_tag(
                    deps.anthropic,
                    tenant_id=context.tenant_id,
                    name=config.environment_name,
                    agent_id=source.source.ref.id,
                    records=deps.sessionmaker,
                ),
            )
            mark("agent_environment_reads")
            if explicit_target_name is not None:
                await channel_backend.load_backend_agent(
                    deps.anthropic,
                    deps.sessionmaker,
                    tenant_id=context.tenant_id,
                    agent_name=explicit_target_name,
                    actual_agent=actual,
                )
                mark("load_backend_agent")
            if environment is None or environment.archived_at is not None:
                raise channel_backend.AgentBackendRefused(
                    "source_unavailable", detail="environment"
                )
            grant = AdmissionGrant(
                tenant_id=context.tenant_id,
                subject=subject,
                surface=Surface.DM if is_dm else Surface.CHANNEL,
                turn_place=place,
                run_place=Place() if is_dm else place,
                agent=build_agent_ref(actual.name, actual.metadata or {}, source.name),
                channel_id=context.channel_id or "",
                thread_id=context.thread_id,
                is_dm=is_dm,
                platform=context.platform or account.platform,
            )
            if (
                place.category_unresolved
                or place.parent_unresolved
                or (
                    context.channel_id is not None
                    and (place.channel_id, place.parent_channel_id)
                    != (context.thread_id or context.channel_id, context.channel_id)
                )
            ):
                raise channel_backend.AgentBackendRefused("source_unavailable", detail="place")
            seals = limiting_ids_at(policy, channel_id=grant.channel_id, thread_id=grant.thread_id)
            mark("place")
            skills = (
                (
                    await turn_channel_skills(
                        deps.sessionmaker,
                        deps.anthropic,
                        tenant_id=context.tenant_id,
                        platform=context.platform or account.platform,
                        channel_id=grant.channel_id,
                        agent=actual,
                        agent_names=grant.agent.names,
                    )
                ).kept
                if context.channel_id is not None
                else ()
            )
            rule_tools = await daimon_rule_tools_for(
                deps.sessionmaker,
                deps.tool_safety,
                tenant_id=context.tenant_id,
                agent_id=actual.id,
            )
            admission = Admission(
                context.account_id,
                actual,
                environment,
                config,
                grant=grant,
                memory_read_only=_memory_read_only(
                    policy, grant, bool(seals), await _dm_memory_read_only(deps, grant)
                ),
                asks_before_publishing=_asks_before_publishing(policy, grant),
                approval_gate=_approval_gate_for(deps, policy, grant, actual.id),
                daimon_rule_tools=rule_tools,
                source_sealed=bool(seals),
                origin_channel_id=context.channel_id,
                origin_thread_id=context.thread_id,
                origin_seal_ids=seals,
                channel_skills=skills,
                slack_turn_context_id=slack_turn_context_id,
                private_dm_id=(private_dm_id or context.thread_id or context.channel_id)
                if is_dm
                else private_dm_id,
                web=await _web_links(
                    deps, context.tenant_id, context.account_id, chat_admin=grant.subject.is_admin
                ),
            )
            # An agent's own read is of its chat turns: its features are the tenant's.
            read_on = (
                account.platform
                if explicit_target_name is not None
                else (context.platform or account.platform)
            )
            # The turn leaves out what is Off here, so the preview names none of it as lost.
            # Only those keys: the target, which narrows others by backend, is not known here.
            ids = (context.tenant_id, read_on, context.channel_id, context.thread_id)
            here = FeaturePlace.of(*ids, agent_id=actual.id)
            features = await place_features(
                deps, here, actual, (*HIDING_KEYS, GITHUB_PERSON_ACCESS_KEY)
            )
            relay = agent_has_identity_relay(
                (server.url for server in actual.mcp_servers),
                public_url=deps.public_url,
                unscoped=deps.relay_unscoped,
            )
            features = without_long_term_memory(features) if relay else features
            admission = replace(admission, features=features)
            mark("admission")
            request = ProviderPreparationRequest(
                deps,
                admission,
                scope,
                context.tenant_id,
                read_on,
                label,
                context.thread_id or "",
                context.account_id,
                False,
                DEFAULT_MA_CAPABILITIES,
                None,
                datetime.now(UTC) + timedelta(seconds=PREVIEW_CAPTURE_BUDGET_S),
                lambda: datetime.now(UTC),
                answers_on=answers_on,
            )
            captured = await capture_preparation_source(
                request, fresh=True, capability_preview=True, stage_ms=stage_ms
            )
            if (captured.tenant_id, captured.agent_id) != (source.tenant_id, source.agent_id):
                raise channel_backend.AgentBackendRefused("source_unavailable", detail="source")
            return captured
    except (APIError, TimeoutError) as error:
        _log.warning(
            "backend_source.unavailable", causes=channel_backend.backend_refusal_causes(error)
        )
        raise channel_backend.AgentBackendRefused("source_unavailable") from error
    except TurnError as error:
        # A capture blip asks for a retry; it never confirms a loss.
        if channel_backend.transient_failure(error):
            _log.warning(
                "backend_source.unavailable", causes=channel_backend.backend_refusal_causes(error)
            )
            raise channel_backend.AgentBackendRefused("source_unavailable") from error
        raise
    except ScopeViolation as error:
        raise channel_backend.AgentBackendRefused("source_unavailable", detail="place") from error


async def capture_agent_source(
    deps: TurnDeps,
    source: BackendAgent,
    *,
    account_id: uuid.UUID,
    subject: Subject,
    external_user_id: str | None = None,
) -> BackendAgent:
    """Capture the named agent's own source: the requester's tenant and account, no channel.

    The agent-scoped form of `capture_backend_source`, for settings that belong to the
    agent wherever it answers (provider and model). `external_user_id` names a requester
    whose account holds no principal on the tenant's own platform (a web person).
    """
    return await capture_backend_source(
        deps,
        source,
        context=ScopeContext(tenant_id=source.tenant_id, account_id=account_id, platform="cli"),
        subject=subject,
        place=Place(),
        is_dm=False,
        slack_turn_context_id=None,
        private_dm_id=None,
        external_user_id=external_user_id,
        explicit_target_name=source.name,
    )


_TURN_FEATURE_KEYS: Final = tuple(
    dict.fromkeys(
        (
            *TURN_KEYS,
            *SESSION_KEYS,
            *PER_TURN_KEYS,
            *IDENTITY_KEYS,
            *HISTORY_KEYS,
            *LIMIT_KEYS,
            *CHAT_KEYS,
            GITHUB_PERSON_ACCESS_KEY,
            # Read with the rest, so the output gate asks the database nothing more.
            "audience_hold",
        )
    )
)


class SkillReads(Protocol):
    """What the selection reads a seeded skill's id and a channel's skills from. `TurnDeps` is
    one; one with no `anthropic` asks no provider, and its memory holds every id it has."""

    @property
    def anthropic(self) -> AsyncAnthropic | None: ...
    @property
    def sessionmaker(self) -> async_sessionmaker[AsyncSession]: ...
    @property
    def settings(self) -> Settings | None: ...
    @property
    def mcp(self) -> McpSettings | None: ...
    @property
    def platform_skills(self) -> Mapping[str, Sequence[SkillRef]]: ...
    @property
    def platform_skill_memory(self) -> PlatformSkillMemory: ...
    @property
    def resolver_cache(self) -> ResolverCache | None: ...


@dataclass(frozen=True)
class SkillPlace:
    """Where a turn's skills are selected for; no `channel_id` in a DM."""

    tenant_id: uuid.UUID
    platform: str
    channel_id: str | None
    agent_names: tuple[str | None, ...]
    rows: Sequence[ChannelSkillRow] | None = None
    """The channel's skills when they are read already."""


async def gather_skills(
    deps: SkillReads,
    agent: BetaManagedAgentsAgent,
    place: SkillPlace,
    *,
    now: datetime,
    leaves: SkillLeaves | None = None,
) -> Gathered:
    """The platform's, then the channel's, skills under the caps (`fit_skills`), and
    those of each left out past the attached one."""
    platform_fit = await turn_platform_skills(
        deps.anthropic,
        tenant_id=place.tenant_id,
        platform=place.platform,
        agent=agent,
        platform_skills=deps.platform_skills,
        now=now,
        memory=deps.platform_skill_memory,
        cache=deps.resolver_cache,
        leaves=leaves,
    )
    found = platform_fit.kept
    if place.channel_id is None:
        return found, (), platform_fit.over, ()
    fit = await turn_channel_skills(
        deps.sessionmaker,
        deps.anthropic,
        tenant_id=place.tenant_id,
        platform=place.platform,
        channel_id=place.channel_id,
        agent=agent,
        agent_names=place.agent_names,
        rows=place.rows,
        cache=deps.resolver_cache,
        platform_skills=found,
        leaves=leaves,
    )
    return found, fit.kept, platform_fit.over, fit.over


async def select_skills[T: SkillTurn](
    deps: SkillReads, turn: T, place: SkillPlace, *, now: datetime, gathered: Gathered
) -> T:
    """`turn`, its features resolved, with the skills a session of it made now takes:
    `gathered` without its features, and again where a skill feature is Dynamic and the
    session loads, so a skill left to the loader takes no attached slot; then the guides' and
    capabilities' skills. `new_session_skills` splits them."""
    turn = await _with_guide_skills(deps, _with_gathered(turn, gathered), tenant_id=place.tenant_id)
    preview = session_identity(turn, deps.mcp)
    if preview.loads_skills and any(preview.values.get(key) == DYNAMIC for key in SKILL_FEATURES):
        again = await gather_skills(deps, turn.agent, place, now=now, leaves=preview.leaves)
        turn = _with_gathered(turn, again)
    return await _with_feature_skills(
        deps, turn, tenant_id=place.tenant_id, platform=place.platform, now=now
    )


async def _with_feature_skills[T: SkillTurn](
    deps: SkillReads, admission: T, *, tenant_id: uuid.UUID, platform: str, now: datetime
) -> T:
    """`admission` with the skill of each capability On or Dynamic where its turn runs, as
    a platform skill (`feature_skill_refs`): read from the turn's own features, under the
    caps (`fit_skills`), a skill the session leaves to the loader in no attached slot."""
    refs = feature_skill_refs(admission.features)
    if not refs or not _carries(admission):
        return admission
    names = _dynamic_here(admission, WORKSPACE_SKILLS)
    memory = deps.platform_skill_memory

    @cache
    def identity() -> SessionIdentity:
        """Read first when trimming, once `turn_platform_skills` has found the ids."""
        found = (memory.found.get((tenant_id, name)) for name in names)
        dynamic = frozenset(skill_id for skill_id in found if skill_id is not None)
        held = admission.dynamic_skill_ids
        return session_identity(replace(admission, dynamic_skill_ids=held | dynamic), deps.mcp)

    def leaves(skill: MaSkill, key: str) -> bool:
        return identity().leaves(skill, key)

    found = (
        await turn_platform_skills(
            deps.anthropic,
            tenant_id=tenant_id,
            platform=platform,
            agent=admission.agent,
            platform_skills={},
            now=now,
            memory=memory,
            cache=deps.resolver_cache,
            extra=refs,
            leaves=leaves,
        )
    ).kept
    held = {skill.skill_id for skill in admission.channel_skills}
    built = identity()
    platform_ids = admission.platform_skill_ids
    pairs = (
        *((s, "agent_skills") for s in admission.agent.skills),
        *(
            (s, "platform_skills" if s.skill_id in platform_ids else "channel_skills")
            for s in admission.channel_skills
        ),
    )
    wanted = tuple(skill for skill in found if skill.skill_id not in held)
    fit = fit_skills(pairs, wanted, "platform_skills", built.leaves)
    added = fit.kept
    return replace(
        admission,
        channel_skills=(*added, *admission.channel_skills),
        skills_left_out=(*admission.skills_left_out, *fit.over),
        platform_skill_ids=platform_ids | {skill.skill_id for skill in (*added, *fit.over)},
        dynamic_skill_ids=admission.dynamic_skill_ids
        | (frozenset(s.skill_id for s in added) & built.dynamic_skills),
    )


async def _with_guide_skills[T: SkillTurn](
    deps: SkillReads, admission: T, *, tenant_id: uuid.UUID
) -> T:
    """`admission` with the ids of the guide skills (`GUIDE_SKILLS`) whose capability is
    Dynamic here, which a session leaves to the loader from whichever list brings them. The
    skills list is read only when one is Dynamic and the session reaches the loader."""
    names = _dynamic_here(admission, GUIDE_SKILLS)
    if not names or not _carries(admission) or not admission_reaches_loader(admission, deps.mcp):
        return admission
    memory = deps.platform_skill_memory
    await remember_seeded_skills(
        deps.anthropic, tenant_id=tenant_id, names=names, memory=memory, cache=deps.resolver_cache
    )
    found = (memory.found.get((tenant_id, name)) for name in names)
    ids = frozenset(skill_id for skill_id in found if skill_id is not None)
    return replace(admission, dynamic_skill_ids=admission.dynamic_skill_ids | ids)


def _with_gathered[T: SkillTurn](admission: T, gathered: Gathered) -> T:
    """`admission` with the gathered platform's and channel's skills: the platform's only where
    its backend takes them, and their ids, left out or not (`fit_attached` reads them)."""
    found, kept, platform_over, channel_over = gathered
    if not _carries(admission):
        found, platform_over = (), ()
    return replace(
        admission,
        channel_skills=(*found, *kept),
        platform_skill_ids=frozenset(s.skill_id for s in (*found, *platform_over)),
        skills_left_out=(*platform_over, *channel_over),
    )


def _carries(admission: SkillTurn) -> bool:
    revision = admission.backend_revision
    return carries_platform_skills(None if revision is None else revision.profile)


def _dynamic_here(admission: SkillTurn, skills: Mapping[str, str]) -> list[str]:
    """The seeded skills in `skills` whose capability is Dynamic where `admission` runs."""
    features = admission.features
    if features is None:
        return []
    return [
        name
        for name, key in skills.items()
        if key in features.features and features.get(key).value == DYNAMIC
    ]


async def place_features(
    deps: SkillReads,
    place: FeaturePlace,
    agent: BetaManagedAgentsAgent,
    keys: tuple[str, ...] = _TURN_FEATURE_KEYS,
) -> FeatureSnapshot:
    """The features a turn of `agent` reads at `place`; its toolset hides tools by them."""
    return await resolve_features(
        deps.sessionmaker,
        deps.settings,
        place,
        keys=keys,
        agent_builtins=builtins_of(agent),
        server_setup=False,
    )


async def require_tool_limits_hold(deps: TurnDeps, admission: Admission) -> None:
    """Refuse a channel's own Gemini or OpenAI deployment where a channel or thread
    switched a built-in tool off.

    An agent's own copy leaves such a tool out of the reply (`runtime_manifest`), as
    Claude does. A channel's deployment is the operator's fixed agent: running it anyway
    would quietly give the agent a tool the people there turned off.
    """
    native = admission.features
    if (
        native is None
        or native.place.backend not in (INLINE_REUSE.provider, PERSISTENT_WORKSPACE.provider)
        or admission.backend_revision_origin == "agent"
    ):
        return
    above = await place_features(
        deps,
        replace(native.place, channel_id=None, thread_id=None),
        admission.agent,
        keys=TOOL_KEYS,
    )
    if any(above.on(key) and not native.on(key) for key in TOOL_KEYS):
        raise AdmissionDenied(
            reason="backend_unsupported", cause="tool_limits", provider=native.place.backend
        )


def running_on(admission: Admission) -> dict[str, str]:
    """The model provider and model this message actually runs on: what the card's
    footer and the metering say, never the agent's settings (M03)."""
    from daimon.core.turn.shown_model import shown_model

    shown = shown_model(admission)
    return {"provider": shown.provider, "model": shown.id}


async def _web_links(
    deps: TurnDeps, tenant_id: uuid.UUID, account_id: uuid.UUID, *, chat_admin: bool
) -> TenantLinks | None:
    """The tenant's web links for the web role the account holds; None with no web app or
    for a suspended person."""
    if deps.web_links is None:
        return None
    async with deps.sessionmaker() as session:
        role = await role_of_account(
            session, tenant_id=tenant_id, account_id=account_id, chat_admin=chat_admin
        )
    return None if role is None else deps.web_links.for_tenant(tenant_id, admin=is_web_admin(role))


def backend_facts(admission: Admission) -> dict[str, Any]:
    """`render_turn_origin`'s backend facts for this admitted message (M03), and its web links."""
    follow = admission.backend_follow
    return {
        "web": admission.web,
        "features": admission.features,
        "daimon_tools": admission.toolset.daimon_tools,
        "running_on": running_on(admission),
        "room_readers": admission.room_readers,
        # A later hand-off summary (#1434) slots in here beside the move.
        "moved": None
        if follow is None
        else {"kind": follow.kind, "provider": follow.provider, "model": follow.model},
    }
