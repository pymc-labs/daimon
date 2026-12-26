"""Stage two of the two-stage turn chokepoint: `bind_session()`.

A single core call performs thread-session find-or-create, the full
`create_session` kwarg assembly, the `thread_sessions` mapping write, and
usage-recorder binding — returning a frozen `PreparedTurn` whose recorder is
a non-public field. Adapters never see or construct billing wiring.

`fernet=deps.fernet` is unconditional here: this is the fix for SPEC Req
7(a), the historical Slack gap where `create_session` was called without a
`fernet` argument.

The decision of whether the existing session may be reused, refreshed in
place or must be replaced lives in `daimon.core.session_preparation`; this
module keeps the two primitives that decision drives — creating a session and
binding its recorder — and hands them over as `SessionOps`. The dependency
runs one way, and `create_session` stays a name in THIS module, which is what
every adapter test patches.
"""

from __future__ import annotations

import asyncio
import datetime as dt
import functools
import time
import uuid
from collections.abc import Awaitable, Callable, Sequence
from contextlib import nullcontext
from dataclasses import dataclass, field, replace
from typing import TYPE_CHECKING, Literal, TypedDict, cast

import anthropic as anthropic_pkg
import structlog
from anthropic.types.beta import BetaManagedAgentsSession
from anthropic.types.beta.beta_managed_agents_system_content_block_param import (
    BetaManagedAgentsSystemContentBlockParam,
)
from anthropic.types.beta.session_create_params import Resource
from anthropic.types.beta.sessions.beta_managed_agents_github_repository_resource import (
    BetaManagedAgentsGitHubRepositoryResource,
)
from daimon.core.agent_record_ports import DAIMON_ID_PREFIXES
from daimon.core.anthropic_guard import settle_selfhosted_guard
from daimon.core.authz import Surface
from daimon.core.channel_backend import BackendUnsupported, backend_refusal_causes
from daimon.core.channel_skills import PLATFORM_SKILL_RETRY_AFTER, fit_attached
from daimon.core.config import get_repo_memory_settings
from daimon.core.confirmation import confirmed_tools_for_tenant
from daimon.core.constants import AGENT_SKILL_CAP
from daimon.core.door_creation import (
    DoorFallback,
    SessionMount,
    door_cleanup_step,
    revoke_app_chat,
)
from daimon.core.door_registration import DoorRegistration, eligible_door_registrations
from daimon.core.features.eval_key import EvalKey
from daimon.core.github_app_session import AppSessionAccess, token_scopes_for_tokens
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.mcp_hold import hold_key
from daimon.core.media.files import WorkspaceFile
from daimon.core.memory_resource import memory_scope
from daimon.core.mux_backend import (
    TurnRuntime,
    managed_agents,
    owner_turn_scope,
    resource_ref,
    resource_scope,
)
from daimon.core.mux_compat import legacy_call
from daimon.core.permissions import any_readers_limited
from daimon.core.pricing import MODEL_PRICING
from daimon.core.receiver_offer_history import (
    ReceiverOfferKeys,
    ReceiverOfferMarker,
    record_receiver_offers,
)
from daimon.core.relay_scope import identity_relay_server_names
from daimon.core.session_compat import (
    DEFAULT_MA_CAPABILITIES,
    ChangeReason,
    MaCapabilities,
    space_binding_changed,
)
from daimon.core.session_exit import (
    ReleaseFailed,
    check_forward,
    check_release,
    creation_sessions,
    finish_door_recovery,
    ordinary_factory,
    release_failed,
)
from daimon.core.session_seal import inherited_seal_ids, origin_stamp, seal_ids
from daimon.core.session_snapshot import (
    MaSkill,
    SessionSnapshot,
    TokenScope,
    fingerprint_identity,
    fingerprint_mutable,
    hash_mcp_servers,
    private_chat_shared_memory_read_only,
    session_skills,
    skill_versions,
    snapshot_from_created_session,
)
from daimon.core.sessions import create_session
from daimon.core.shared_threads import (
    SharedThread,
    may_have_shared_binding,
    record_shared_binding,
    resolve_shared_thread,
)
from daimon.core.skill_loading import fetch_loadable_skills_within, session_identity
from daimon.core.skills.unresolved import SkillUnavailable
from daimon.core.stores import mux_state
from daimon.core.stores.access_policy import load_access_policy
from daimon.core.stores.agent_memory_stores import get_personal_memory_store_id
from daimon.core.stores.agent_notices import record_agent_notices
from daimon.core.stores.domain import BackendAgent, SessionPlace, TransferKind
from daimon.core.stores.github_router_sessions import close_for_ma_session
from daimon.core.stores.thread_sessions import (
    create_thread_session,
    get_live_thread_session,
    get_thread_session_by_id,
    read_session_seals,
    record_session_seals,
)
from daimon.core.turn.admission import (
    Admission,
    is_direct_mention_admission,
    reauthorize,
    restrict_inherited_memory,
)
from daimon.core.turn.agent_notices import loadable_skills_notice, missing_skills_notice
from daimon.core.turn.ceiling import ceiling_error, remaining_s, turn_deadline
from daimon.core.turn.deps import TurnDeps
from daimon.core.turn.errors import AdmissionDenied, SessionBusyError, SessionPreparationFailed
from daimon.core.turn.outcomes import TurnObservation, current_outcome
from daimon.core.turn.posture import UsageRecorder
from daimon.core.turn.runtimes import hosted_backend, scope_channel_runtimes
from daimon.core.turn_origin import SessionState
from daimon.core.usage_billing import ObservationRecorder
from daimon.core.usage_recording import record_turn_usage
from mux.contracts.ids import ResourceRef, Revision, Scope
from mux.contracts.ports import ManagedAgents
from mux.contracts.resources import AgentSpec, SessionSpec
from mux.drivers.anthropic import SessionReads
from mux.errors import ScopeViolation
from mux.profiles import MANAGED_AGENTS, get_profile
from pydantic import ValidationError
from sqlalchemy.ext.asyncio import AsyncSession

if TYPE_CHECKING:
    from daimon.core.door_selection import DoorRequest
    from daimon.core.selfhosted_models import SelfhostedTurnSetup
    from daimon.core.session_preparation_stages import WorkspaceTransfer
    from daimon.core.stores.neutral_catalog import AgentRevision
    from daimon.core.turn.provider_gate import GateHold

log = structlog.get_logger(__name__)


class _DoorCreateKwargs(TypedDict, total=False):
    door_request: DoorRequest
    before_door_create: Callable[[], Awaitable[None]]
    on_mount: Callable[[SessionMount], None]
    on_session_credential_mode: Callable[[bool], None]


def _delivered_app_snapshot_state(
    access: AppSessionAccess | None,
) -> tuple[bool, tuple[str, ...], tuple[TokenScope, ...], dict[int, int]]:
    """Use delivered token identity; later grant changes belong to compatibility."""
    if access is None or not access.tokens:
        return False, (), (), {}
    multi_installation = any(token.chunk is not None for token in access.tokens)
    if multi_installation != access.multi_installation:
        raise ValueError("delivered App token labels disagree with the vault mode")
    scopes = token_scopes_for_tokens(access.tokens, include=multi_installation)
    issued_at = {
        installation_id: min(
            token.issued_at
            for token in access.tokens
            if token.installation_id == installation_id and token.issued_at is not None
        )
        for installation_id in {scope[0] for scope in scopes}
    }
    return True, access.token_repo_urls, scopes, issued_at


@dataclass(frozen=True, slots=True)
class ContinuityOutcome:
    """What this bind did to the caller's session, for the adapter to say so.

    The default is the honest description of every turn before this existed and
    of every turn where nothing changed: the session continued.
    """

    state: Literal["continued", "updated", "replaced", "replaced_after_loss"] = "continued"
    applied: tuple[ChangeReason, ...] = ()
    pending: tuple[ChangeReason, ...] = ()
    transfer_kind: TransferKind | None = None
    user_prefix: str = ""
    system_blocks: tuple[BetaManagedAgentsSystemContentBlockParam, ...] = ()
    # The replaced session, whose framing may still wait for its first send.
    predecessor_session_id: str | None = None
    crossed_space: bool = False
    """The known room Space changed, independent of why this session was replaced."""
    # A moved conversation's files for a self-hosted workspace, sent with the first
    # message (`daimon.core.media.files`). Held in memory, never stored.
    files: tuple[WorkspaceFile, ...] = field(default=(), repr=False)
    # The prefix includes quoted conversation, which an adapter needn't seed again.
    has_previous_session: bool = False

    def session_state(self) -> SessionState:
        """This bind as `<turn_controls>` facts.

        `lost` follows the replacement's transfer degrade ladder, which already
        says what did not survive; that keeps the controls' "say what is
        missing" instruction accurate.
        """
        lost = (
            (
                "earlier conversation",
                "tool results",
                "files",
                "pending retry text",
                "hand-off summary",
                "carried context",
            )
            if self.crossed_space
            else _LOST_BY_TRANSFER.get(self.transfer_kind, ())
        )
        return SessionState(state=self.state, applied=self.applied, lost=lost)

    def announces_replacement(self) -> bool:
        """Whether the person should be told this bind replaced their session.

        Only what a person would notice is announced: a different agent or
        model now answering (`NOTICEABLE_REPLACEMENT_REASONS`), or something
        that did not come across (anything short of a full transfer). Every
        other reason -- instructions, skills, tools, MCP servers, `.env`, repo
        token age, GitHub mode or repositories (including ones the person just
        connected), memory, vault, environment -- carried everything over and
        changes nothing they can see, so a notice would only puzzle them.
        """
        if self.state != "replaced" or self.transfer_kind is None:
            return False
        if self.transfer_kind != "full":
            return True
        return any(reason in NOTICEABLE_REPLACEMENT_REASONS for reason in self.applied)


#: The replacement reasons a person notices on their own: a different agent
#: or a different model answers. Only these, or a transfer that lost
#: something, are announced (`ContinuityOutcome.announces_replacement`).
NOTICEABLE_REPLACEMENT_REASONS: frozenset[ChangeReason] = frozenset({"agent_identity", "model"})

_LOST_BY_TRANSFER: dict[TransferKind | None, tuple[str, ...]] = {
    "transcript": ("working files",),
    "history": ("working files", "earlier conversation"),
}
CONTINUED = ContinuityOutcome()


@dataclass(frozen=True)
class PreparedTurn:
    """Everything `run_prepared_turn` needs to drive a turn.

    `_record` is intentionally underscore-prefixed and excluded from the
    public contract adapters consume — the recorder is reachable only
    through `run_prepared_turn`.
    """

    admission: Admission
    ma_session_id: str
    mapping_id: uuid.UUID | None
    watermark: str | None
    reused: bool
    session_account_id: uuid.UUID
    _record: UsageRecorder | ObservationRecorder
    continuity: ContinuityOutcome = CONTINUED
    # Sees the observations of a turn no person pays for (`BillingExempt.observe`).
    observe_unbilled: ObservationRecorder | None = field(
        default=None, kw_only=True, compare=False, repr=False
    )
    # Capability decisions follow the session snapshot, including reused sessions.
    session_model_id: str | None = field(default=None, kw_only=True)
    # The configuration the session froze, where the backend records one.
    snapshot: SessionSnapshot | None = field(default=None, kw_only=True, compare=False, repr=False)
    _finalize: Callable[[], Awaitable[None]] | None = field(
        default=None, kw_only=True, compare=False, repr=False
    )
    _start_credential_renewal: Callable[[bool], None] | None = field(
        default=None, kw_only=True, compare=False, repr=False
    )
    # Populated only by a provider-native preparation hook. Anthropic's
    # existing field values and preparation remain unchanged.
    backend: ManagedAgents | None = None
    session_ref: ResourceRef | None = None
    runtime: TurnRuntime | None = None
    native_chat_session_id: str | None = field(default=None, kw_only=True)
    hosted_receiver_names: tuple[str, ...] = field(default=(), kw_only=True)
    # None outside a Space-decided room; an empty name records a room with no fitting Space.
    space_binding: str | None = field(default=None, kw_only=True)
    # The keys file a provider session holds (`provider_env`); Claude's is on its snapshot.
    env_sha256: str | None = field(default=None, kw_only=True)
    # The admitted model's input kinds, where the backend lists them (self-hosted).
    model_input: frozenset[str] | None = field(default=None, kw_only=True)
    _scope: Scope | None = field(default=None, kw_only=True, compare=False, repr=False)
    _native_spec: AgentSpec | None = field(default=None, kw_only=True, compare=False, repr=False)
    # The provider created this turn's session without the agent's built-in tools.
    _builtins_withheld: bool = field(default=False, kw_only=True, compare=False, repr=False)

    @property
    def hosted_receiver_mounted(self) -> bool:
        return bool(self.hosted_receiver_names)


@dataclass(frozen=True)
class ProviderPreparationRequest:
    deps: TurnDeps
    admission: Admission
    scope: Scope
    tenant_id: uuid.UUID
    platform: str
    external_user_id: str
    thread_id: str
    session_account_id: uuid.UUID
    reuse_existing: bool
    capabilities: MaCapabilities
    transfer: WorkspaceTransfer | None
    deadline: dt.datetime
    now: Callable[[], dt.datetime]
    counterpart: AgentRevision | None = field(default=None, kw_only=True)
    verified_counterpart: AgentRevision | None = field(
        default=None, kw_only=True, compare=False, repr=False
    )
    source: BackendAgent | None = field(default=None, kw_only=True, compare=False, repr=False)
    target_spec: AgentSpec | None = field(default=None, kw_only=True, compare=False, repr=False)
    # The tenant's hosted OpenAI environment, created or reused for this turn by
    # `openai_environment.tenant_environment`; the code-default GPT row uses it.
    openai_environment_id: str | None = field(default=None, kw_only=True, compare=False, repr=False)
    # The tenant's self-hosted setup and the turn's offered model (`prepare_selfhosted_turn`).
    selfhosted: SelfhostedTurnSetup | None = field(
        default=None, kw_only=True, compare=False, repr=False
    )
    # Daimon's own tool names by caller, read once for the captures of one preparation: the
    # credential the turn runs with is checked against them again.
    tools_read: dict[tuple[uuid.UUID, uuid.UUID], frozenset[str]] | None = field(
        default=None, kw_only=True, compare=False, repr=False
    )
    # Set by `provider_gate.gated_turn`: where preparation enters its provider key's gate.
    gate: GateHold | None = field(default=None, kw_only=True, compare=False, repr=False)
    # A channel-less preview: every platform the agent answers on. Per-platform
    # features resolve as the strictest across them; empty reads `platform` alone.
    answers_on: tuple[str, ...] = field(default=(), kw_only=True)
    space_binding: str | None = field(default=None, kw_only=True)


ProviderPreparation = Callable[[ProviderPreparationRequest], Awaitable[PreparedTurn]]


async def with_recorded(request: ProviderPreparationRequest) -> ProviderPreparationRequest:
    """`request` with what the conversation its host continues recorded
    (`Admission.recorded_identity`): its slot's binding, on the turn's own revision, provider
    and profile, in a thread or a DM alike. A new one (no reuse, a hand-over, another
    backend) records nothing and takes the place's values. An agent's turn and its pin read
    it in `prepare_source`, once its refusals have passed."""
    from daimon.core.skill_loading import recorded_identity
    from mux.contracts.ids import ThreadRef
    from mux.state.lease import Slot

    admission, revision = request.admission, request.admission.backend_revision
    recorded = None
    if revision is not None and request.reuse_existing and request.transfer is None:
        store = request.deps.state_store or mux_state.PostgresStateStore(request.deps.sessionmaker)
        account = None if admission.shared_owner is not None else request.scope.account_id
        thread = ThreadRef(channel=revision.channel, thread_id=request.thread_id)
        binding = await store.get_binding(Slot(thread=thread, account_id=account))
        if binding is not None and (
            binding.config_revision,
            binding.provider,
            binding.profile,
        ) == (revision.local, revision.backend, revision.profile):
            recorded = recorded_identity(binding.native_refs)
    return replace(request, admission=replace(admission, recorded_identity=recorded))


def _admitted_profile(admission: Admission) -> str:
    return (
        admission.backend_revision.profile
        if admission.backend_revision is not None
        else "anthropic.managed_agents"
    )


@dataclass(frozen=True)
class FreshSession:
    """A just-created MA session, its mapping row, and the config it froze.

    `snapshot` is what the session will run for the rest of its life: MA
    freezes the agent at creation time, so this — not `admission.agent` — is
    what a later turn must bill and compare against.
    """

    ma_session_id: str
    mapping_id: uuid.UUID
    snapshot: SessionSnapshot
    # The admission as decided again right before the session was created
    # (`reauthorize`), so the turn runs under what the session was built with.
    admission: Admission | None = None
    # Told with this session's first send (`CreatedSession.skill_notice`).
    skill_notice: str | None = None
    receiver_offers: tuple[ReceiverOfferMarker, ...] = ()


@dataclass(frozen=True)
class ReceiverOffers:
    pending: tuple[ReceiverOfferMarker, ...] = ()
    confirmed: tuple[ReceiverOfferMarker, ...] = ()


type ReceiverOffer = Callable[
    [Admission, SessionSnapshot | None, str | None], Awaitable[ReceiverOffers]
]


__all__ = [
    "ContinuityOutcome",
    "FreshSession",
    "PreparedTurn",
    "bind_recorder",
    "bind_session",
    "CreatedSession",
    "create_fresh_session",
    "create_ma_session",
    "insert_mapping",
    "get_live_thread_session",
]


async def _env_bytes_sha256(
    deps: TurnDeps, *, tenant_id: uuid.UUID, agent_uuid: uuid.UUID
) -> str | None:
    """Hash of the `.env` bytes `create_session` is about to mount, or None.

    Mirrors `credential_env.upload_env_and_mount` (`provider_env.agent_env_file`),
    and None for an agent with no secrets (that agent gets no `.env` resource at
    all). Read BEFORE the session is created, deliberately — a key written while
    `create_session` runs then records as stale rather than as current, and a
    stale hash costs one redundant refresh, where a falsely-current one would
    leave the session silently running the old secrets.
    """
    from daimon.core.turn.provider_env import agent_env_file

    found = await agent_env_file(deps.sessionmaker, tenant_id=tenant_id, agent_id=agent_uuid)
    return None if found is None else found.sha256


@dataclass(frozen=True)
class CreatedSession:
    """An MA session that exists upstream but has no mapping row yet."""

    ma_session_id: str
    snapshot: SessionSnapshot
    # The admission as decided again right before `sessions.create`.
    admission: Admission | None = None
    seal_ids: frozenset[str] = frozenset()
    # The id its mapping row is written under, chosen before the session exists
    # so the session's signed-identity relay credential can name it.
    mapping_id: uuid.UUID = field(default_factory=uuid.uuid4)
    app_chat_jti: uuid.UUID | None = None
    # The block naming the skills it loads instead (`loadable_skills_notice`), for its first send.
    skill_notice: str | None = None
    # The notice naming the skills it could not attach (`left_out_notice`), told to its
    # agent when its mapping row is written (`insert_mapping`).
    left_out: str | None = None


async def _skill_names(
    deps: TurnDeps, admission: Admission, tenant_id: uuid.UUID, skills: Sequence[MaSkill]
) -> tuple[str, ...]:
    """What to call `skills` in a notice: their names, or how many when they can't be read."""
    scope = resource_scope(tenant_id=str(tenant_id), account_id=str(admission.account_id))
    found = await fetch_loadable_skills_within(deps.anthropic, scope, skill_versions(skills))
    if found is None:
        return (f"{len(skills)} skills",)
    return tuple(skill.name for skill in found)


async def left_out_notice(
    deps: TurnDeps, admission: Admission, tenant_id: uuid.UUID, left_out: Sequence[MaSkill]
) -> str | None:
    """The block naming the skills a new conversation goes without past the attached limit
    (`fit_attached`); None when it has none."""
    if not left_out:
        return None
    names = await _skill_names(deps, admission, tenant_id, left_out)
    return missing_skills_notice(names, attached_limit=AGENT_SKILL_CAP)


async def loadable_notice(
    deps: TurnDeps, admission: Admission, tenant_id: uuid.UUID, loadable: Sequence[MaSkill]
) -> str | None:
    """The block naming the skills a new session loads on demand; None when it has none."""
    if not loadable:
        return None
    scope = resource_scope(tenant_id=str(tenant_id), account_id=str(admission.account_id))
    held = skill_versions(loadable)
    found = await fetch_loadable_skills_within(deps.anthropic, scope, held)
    if found is None:
        return loadable_skills_notice(len(held))
    return loadable_skills_notice([(skill.name, skill.description) for skill in found])


def private_routine_receiver(admission: Admission, thread_id: str) -> bool:
    grant, relay = admission.grant, admission.dm_routine_relay
    return (
        grant is not None
        and grant.act_for_creator
        and not grant.human_invocation
        and relay is not None
        and bool(relay.channel)
        and relay.routine_id is not None
        and relay.execution is not None
        and relay.owner == grant.subject.platform_user_id
        # A cold routine records the private scope as its channel before it binds a session.
        and thread_id == grant.channel_id == admission.origin_channel_id == admission.private_dm_id
        and grant.thread_id in (None, thread_id)
        and admission.origin_thread_id in (None, thread_id)
        and admission.config.responder_ma_agent_id == admission.agent.id
    )


def private_receiver_listing(
    admission: Admission, thread_id: str, *, provider: str = MANAGED_AGENTS.provider
) -> bool:
    from daimon.core.door_selection import receiver_record_allowed

    grant = admission.grant
    return (
        grant is not None
        and grant.platform == "discord"
        and grant.surface == Surface.DM
        and grant.is_dm
        and (
            private_routine_receiver(admission, thread_id)
            or (
                grant.human_invocation
                and not grant.act_for_creator
                and admission.dm_routine_relay is None
                and thread_id == grant.thread_id == admission.origin_thread_id
            )
        )
        and thread_id.startswith("dm:")
        and thread_id == admission.private_dm_id
        and grant.asked_by is None
        and not grant.subject.via_agent_key
        and not grant.subject.operator
        and not grant.helper_here
        and not grant.helper_owned
        and grant.hold is None
        and admission.hold is None
        and admission.shared_owner is None
        and not admission.shared_channel
        and not admission.source_shared
        and not admission.relay_scoped
        and not admission.routine_sandbox_tools
        and admission.slack_turn_context_id is None
        and admission.config.thread_binding_kind in (None, "handoff")
        and admission.config.responder_ma_agent_id == admission.agent.id
        and receiver_record_allowed(admission.agent, provider=provider)
    )


def _door_request(
    deps: TurnDeps,
    admission: Admission,
    *,
    tenant_id: uuid.UUID,
    platform: str,
    candidates: tuple[DoorRegistration, ...],
) -> DoorRequest | None:
    from daimon.core.call_place import CallPlace
    from daimon.core.door_selection import DoorRequest
    from daimon.core.mcp_auth import current_eval_item

    settings = deps.settings
    if (
        not candidates
        or settings is None
        or current_eval_item.get() is not None
        or deps.mcp.public_url is None
        or settings.mcp.public_url is None
        or deps.public_url != str(deps.mcp.public_url)
        or deps.public_url != str(settings.mcp.public_url)
        or deps.mcp.jwt_secret is None
        or settings.mcp.jwt_secret is None
        or not deps.mcp.jwt_secret.get_secret_value()
        or deps.mcp.jwt_secret.get_secret_value() != settings.mcp.jwt_secret.get_secret_value()
    ):
        return None

    grant = admission.grant
    relay = admission.dm_routine_relay
    private_thread = (
        admission.private_dm_id if relay is not None else (grant.thread_id if grant else None)
    )
    if (
        platform == "discord"
        and grant is not None
        and grant.tenant_id == tenant_id
        and private_thread
        and grant.subject.platform_user_id
        and private_receiver_listing(admission, private_thread)
    ):
        if relay is not None:
            from daimon.core.door_selection import routine_read_receivers

            candidates = tuple(
                item
                for item, _ in routine_read_receivers(settings, candidates, admission.agent.name)
            )
            if not candidates:
                return None
        return DoorRequest(
            settings,
            candidates,
            CallPlace(
                tenant_id,
                "turn",
                "discord",
                "dm",
                admission.account_id,
                grant.subject.platform_user_id,
                None,
                private_thread,
                attended=relay is None,
                routine_id=relay.routine_id if relay is not None else None,
            ),
        )
    if (
        platform != "discord"
        or grant is None
        or grant.platform != platform
        or grant.tenant_id != tenant_id
        or grant.surface != Surface.CHANNEL
        or not grant.thread_id
        or not is_direct_mention_admission(admission, thread_id=grant.thread_id)
        or grant.act_for_creator
        or grant.subject.via_agent_key
        or grant.subject.operator
        or grant.is_dm
        or grant.cold_dm
        or grant.dm_no_source
        or grant.dm_source is not None
        or grant.asked_by is not None
        or grant.helper_here
        or grant.helper_owned
        or admission.private_dm_id is not None
        or admission.slack_turn_context_id is not None
        or admission.dm_routine_relay is not None
        or admission.shared_owner is not None
        or admission.shared_channel
        or admission.source_shared
        or admission.relay_scoped
        or admission.routine_sandbox_tools
        or admission.config.thread_binding_kind not in (None, "handoff")
        or admission.config.responder_ma_agent_id != admission.agent.id
        or admission.agent.id.startswith(DAIMON_ID_PREFIXES)
        or not isinstance(cast(object, admission.account_id), uuid.UUID)
        or grant.channel_id != admission.origin_channel_id
        or grant.thread_id != admission.origin_thread_id
        or grant.channel_id == grant.thread_id
        or grant.hold != admission.hold
        or (
            grant.hold is not None
            and (
                grant.hold.platform != platform
                or grant.hold.channel_id != grant.channel_id
                or grant.hold.client
                or grant.hold.relay
            )
        )
    ):
        return None
    asker = grant.subject.platform_user_id
    if not all(
        type(value) is str and value and value.strip() == value
        for value in (asker, grant.channel_id, grant.thread_id, admission.agent.id)
    ):
        return None
    caller = CallPlace(
        tenant_id,
        "turn",
        "discord",
        "channel",
        admission.account_id,
        asker,
        grant.channel_id,
        grant.thread_id,
        public_thread=True,
        held=admission.hold.channel_id if admission.hold else None,
        attended=True,
    )
    return DoorRequest(settings, candidates, caller)


async def room_space_for_turn(
    deps: TurnDeps,
    admission: Admission,
    *,
    tenant_id: uuid.UUID,
    platform: str,
    now: Callable[[], dt.datetime],
) -> str | None:
    """The Space this room's data access belongs to; None when Spaces do not decide it."""
    from daimon.core.access_policy import place_thread_id
    from daimon.core.call_place import CallPlace
    from daimon.core.place_decision import room_space_binding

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
    caller = CallPlace(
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
    return await room_space_binding(deps.sessionmaker, caller, clock=now)


def _unchanged_mount_admission(
    deps: TurnDeps,
    built: Admission,
    current: Admission,
    *,
    tenant_id: uuid.UUID,
    platform: str,
    candidates: tuple[DoorRegistration, ...],
    request: DoorRequest,
) -> bool:
    from daimon.core.door_selection import checked_door_arrays

    current_request = _door_request(
        deps, current, tenant_id=tenant_id, platform=platform, candidates=candidates
    )
    if (
        current_request is None
        or current_request.caller != request.caller
        or not {"mcp_servers", "tools"} <= built.agent.model_fields_set
        or not {"mcp_servers", "tools"} <= current.agent.model_fields_set
    ):
        return False

    try:
        built_arrays = checked_door_arrays(servers=built.agent.mcp_servers, tools=built.agent.tools)
        current_arrays = checked_door_arrays(
            servers=current.agent.mcp_servers, tools=current.agent.tools
        )
    except ValueError:
        return False

    return (
        current.account_id == built.account_id
        and current.agent.id == built.agent.id
        and current.agent.name == built.agent.name
        and current.agent.version == built.agent.version
        and current.config.responder_ma_agent_id == built.config.responder_ma_agent_id
        and current.environment.id == built.environment.id
        and current_arrays == built_arrays
        and current.model_override == built.model_override
        and current.model_effort == built.model_effort
        and current.grant == built.grant
        and current.origin_channel_id == built.origin_channel_id
        and current.origin_thread_id == built.origin_thread_id
        and current.hold == built.hold
        and current.budget_channel_id == built.budget_channel_id
        and current.shared_owner == built.shared_owner
        and current.shared_channel == built.shared_channel
        and current.source_shared == built.source_shared
        and current.source_sealed == built.source_sealed
        and current.relay_scoped == built.relay_scoped
        and current.daimon_rule_tools == built.daimon_rule_tools
        and current.approval_gate == built.approval_gate
        and current.github == built.github
        and current.room_readers == built.room_readers
        and current.toolset == built.toolset
        and current.identity == built.identity
        and current.private_dm_id == built.private_dm_id
        and current.slack_turn_context_id == built.slack_turn_context_id
        and current.dm_routine_relay == built.dm_routine_relay
    )


async def _discard_door_session(
    deps: TurnDeps,
    admission: Admission,
    *,
    tenant_id: uuid.UUID,
    session_id: str,
    scoped_vault_id: str | None,
    app_chat_jti: uuid.UUID | None,
) -> None:
    from daimon.core.mux_compat import archive_vault
    from daimon.core.turn.run import (
        _archive_orphaned_session,  # pyright: ignore[reportPrivateUsage]
    )
    from mux.drivers.anthropic import single_attempt_mutation

    sessions = deps.sessionmaker
    check_release(sessions)

    async def close_router() -> None:
        async with sessions.begin() as db:
            await close_for_ma_session(db, ma_session_id=session_id)

    async def archive_session() -> None:
        scope = admitted_session_scope(
            admission,
            tenant_id=tenant_id,
            session_id=session_id,
        )
        with single_attempt_mutation():
            await _archive_orphaned_session(
                deps.anthropic,
                session_id=session_id,
                scope=scope,
            )

    async def archive_relay() -> None:
        vault_id = scoped_vault_id
        assert vault_id is not None
        scope = admitted_session_scope(
            admission,
            tenant_id=tenant_id,
            session_id=session_id,
        )
        await archive_vault(deps.anthropic, vault_id, scope=scope)

    await door_cleanup_step(sessions, "router", close_router)
    if app_chat_jti is not None:
        await door_cleanup_step(
            sessions,
            "revoke",
            functools.partial(revoke_app_chat, sessions, app_chat_jti),
        )
    await door_cleanup_step(sessions, "session", archive_session)
    if scoped_vault_id is not None:
        await door_cleanup_step(sessions, "relay_vault", archive_relay)


async def create_ma_session(
    deps: TurnDeps,
    admission: Admission,
    *,
    tenant_id: uuid.UUID,
    extra_resources: tuple[Resource, ...] = (),
    predecessor_session_id: str | None = None,
    platform: str,
    door_candidates: tuple[DoorRegistration, ...] = (),
    space_binding: str | None = None,
) -> CreatedSession:
    """Create a brand-new MA session and snapshot the configuration it froze.

    The single shared `create_session` call site for a fresh session -- a
    divergent second call site is exactly the bug shape this phase exists to
    kill. The snapshot is taken from the object `sessions.create` returned,
    the authority on what the session will execute.

    A session that replaces `predecessor_session_id` -- by transcript,
    checkpoint, bundle, handoff or dead-session recovery -- carries its
    predecessor's work, so it is stamped with its predecessor's seal as well
    as this turn's (`daimon.core.session_seal.inherited_seal_ids`).

    Every session is created here -- a thread's first, a replacement after a
    checkpoint or workspace transfer, a dead-session successor -- so the
    admission is decided again here, on the policy as it is at this moment
    (`reauthorize`): a pin added during a transfer or lock wait refuses the
    turn before any session exists, and a seal added since is stamped on the
    session and mounts memory read-only.

    `platform` picks the system prompt the session runs (`system_for_platform`),
    derived here from the executing agent's own system.
    """
    if _admitted_profile(admission) != "anthropic.managed_agents":
        raise AdmissionDenied(reason="backend_unsupported")
    from daimon.core.mcp_identity import session_kind_for_thread

    original_request = (
        _door_request(
            deps,
            admission,
            tenant_id=tenant_id,
            platform=platform,
            candidates=door_candidates,
        )
        if door_candidates
        else None
    )
    with (
        creation_sessions(deps.sessionmaker) if door_candidates else nullcontext(deps.sessionmaker)
    ) as guarded:
        if door_candidates:
            deps = replace(deps, sessionmaker=guarded)
        admission = await reauthorize(deps, admission)
        seal: set[str] = set(admission.origin_seal_ids)
        if predecessor_session_id is not None and admission.origin_channel_id is not None:
            async with deps.sessionmaker() as db:
                policy = await load_access_policy(db, tenant_id=tenant_id)
            seal |= await inherited_seal_ids(
                deps.anthropic,
                predecessor_session_id=predecessor_session_id,
                own_thread_id=admission.origin_thread_id or admission.origin_channel_id,
                tenant_seals_anything=any_readers_limited(policy),
            )
        if predecessor_session_id is not None:
            async with deps.sessionmaker() as db:
                seal.update(
                    await read_session_seals(
                        db, tenant_id=tenant_id, ma_session_id=predecessor_session_id
                    )
                )
        if predecessor_session_id is not None:
            # The predecessor lookup above awaits MA: decide again after it, so a
            # pin or seal saved during it applies to the successor being built.
            admission = await reauthorize(deps, admission)
            seal |= admission.origin_seal_ids
        admission = await restrict_inherited_memory(deps, admission, frozenset(seal))
        request = (
            _door_request(
                deps,
                admission,
                tenant_id=tenant_id,
                platform=platform,
                candidates=door_candidates,
            )
            if original_request is not None
            else None
        )
        if (
            request is not None
            and original_request is not None
            and request.caller != original_request.caller
        ):
            request = None

        def restore_ordinary() -> None:
            nonlocal deps
            check_forward(guarded)
            source = ordinary_factory(guarded)
            if deps.sessionmaker is not source:
                deps = replace(deps, sessionmaker=source)

        if request is None and door_candidates:
            restore_ordinary()

        built = admission

        async def check_fence(mounted: bool) -> None:
            # `create_session` awaits vault, credential, file and repository work
            # before `sessions.create`; decide once more immediately before it.
            # A pin raises `AdmissionDenied`; a seal the session was not built
            # with makes the turn wait and be prepared again read-only.
            current = await reauthorize(deps, built)
            final_seal = set(seal)
            if predecessor_session_id is not None:
                async with deps.sessionmaker() as db:
                    final_seal.update(
                        await read_session_seals(
                            db, tenant_id=tenant_id, ma_session_id=predecessor_session_id
                        )
                    )
            current = await restrict_inherited_memory(deps, current, frozenset(final_seal))
            if (
                final_seal != seal
                or current.origin_seal_ids != built.origin_seal_ids
                or current.memory_read_only != built.memory_read_only
                or current.asks_before_publishing != built.asks_before_publishing
                or (
                    mounted
                    and (
                        request is None
                        or not _unchanged_mount_admission(
                            deps,
                            built,
                            current,
                            tenant_id=tenant_id,
                            platform=platform,
                            candidates=door_candidates,
                            request=request,
                        )
                    )
                )
            ):
                raise SessionBusyError(
                    pending_reasons=("seal",),
                    retry_after=dt.datetime.now(dt.UTC) + dt.timedelta(seconds=1),
                )

        async def fence() -> None:
            if request is not None:
                restore_ordinary()
            await check_fence(False)

        async def mounted_fence() -> None:
            check_forward(guarded)
            await check_fence(True)
            check_forward(guarded)

        agent_uuid = derive_agent_uuid(tenant_id=tenant_id, ma_agent_id=str(admission.agent.id))
        github_mode = "app"
        env_sha256 = (
            await _env_bytes_sha256(deps, tenant_id=tenant_id, agent_uuid=agent_uuid)
            if admission.toolset.env_file
            else None
        )
        excluded_repo_urls: tuple[str, ...] = ()
        delivered_app_access: AppSessionAccess | None = None

        def capture_app_access(access: AppSessionAccess) -> None:
            nonlocal excluded_repo_urls, delivered_app_access
            excluded_repo_urls = access.excluded_repo_urls
            delivered_app_access = access

        mapping_id = uuid.uuid4()

        evidence: SessionMount | None = None
        uses_receiver_session_credentials = False

        def capture_mount(value: SessionMount) -> None:
            nonlocal evidence
            check_forward(guarded)
            evidence = value

        def capture_credential_mode(enabled: bool) -> None:
            nonlocal uses_receiver_session_credentials
            uses_receiver_session_credentials = enabled

        # A new session takes this place's current identity features and keeps them.
        identity = session_identity(admission, deps.mcp)
        fit = fit_attached(identity, admission)
        admission = replace(admission, channel_skills=fit.kept)

        async def create(skills: tuple[MaSkill, ...]) -> BetaManagedAgentsSession:
            nonlocal excluded_repo_urls, delivered_app_access, evidence
            check_forward(guarded)
            door_kwargs: _DoorCreateKwargs = {}
            if request is not None:
                excluded_repo_urls = ()
                delivered_app_access = None
                evidence = None
                door_kwargs = {
                    "door_request": request,
                    "before_door_create": mounted_fence,
                    "on_mount": capture_mount,
                    "on_session_credential_mode": capture_credential_mode,
                }
            return await create_session(
                deps.anthropic,
                agent=admission.agent,
                environment=admission.environment,
                mcp_settings=deps.mcp,
                # A shared thread's session carries no caller's credentials.
                account_id=None if admission.shared_owner is not None else admission.account_id,
                # Leaves off every server somebody connected through their own OAuth.
                hide_personal_for=admission.shared_owner,
                tenant_id=tenant_id,
                agent_uuid=agent_uuid,
                session_factory=deps.sessionmaker,
                fernet=deps.fernet,
                github_fallback_pat=deps.github_fallback_pat,
                github_app_id=deps.github_app_id,
                github_app_private_key=deps.github_app_private_key,
                agent_github_app=deps.agent_github_app,
                github_mcp_router=deps.github_mcp_router,
                extra_resources=extra_resources,
                memory_read_only=admission.memory_read_only,
                shared_memory_read_only=private_chat_shared_memory_read_only(
                    channel_id=admission.origin_channel_id, private_dm_id=admission.private_dm_id
                ),
                # A chat session is keyed on the caller's account, so it belongs to one
                # person and may carry that person's own memory, unless it is off here.
                personal_memory=True,
                tool_safety=deps.tool_safety,
                legacy_memory_servers=admission.toolset.legacy_memory_servers(
                    get_repo_memory_settings(deps).legacy_servers
                ),
                asks_before_publishing=admission.asks_before_publishing,
                confirmed_tools=await confirmed_tools_for_tenant(
                    deps, tenant_id, admission.agent.id
                ),
                daimon_rule_tools=admission.daimon_rule_tools,
                toolset=admission.toolset,
                slack_turn_context_id=admission.slack_turn_context_id,
                # A held turn mounts its own channel-bound Daimon credential; a shared
                # thread has no caller account and so no credential to hold.
                hold=None if admission.shared_owner is not None else admission.hold,
                # Held memory is the place's, shared thread or not.
                memory_hold=admission.hold,
                private_dm_id=admission.private_dm_id,
                budget_channel_id=admission.budget_channel_id,
                origin_channel_id=admission.origin_channel_id,
                origin_thread_id=(
                    request.caller.thread_id
                    if request is not None and request.caller.routine_id is not None
                    else admission.origin_thread_id
                ),
                origin_seal_ids=frozenset(seal),
                before_create=fence,
                on_app_access=capture_app_access,
                channel_skills=identity.extra_skills(skills, admission.platform_skill_ids),
                model_override=admission.model_override,
                model_effort=admission.model_effort,
                system_override=identity.system(admission.agent.system, platform),
                relay_session_key=mapping_id,
                # A DM routine's fire, opened DM included; a replacement session keeps it.
                relay_dm_routine=admission.dm_routine_relay,
                identity=identity,
                **door_kwargs,
                session_kind=(
                    session_kind_for_thread(request.caller.thread_id or "")
                    if request is not None
                    else None
                ),
            )

        while True:
            check_forward(guarded)
            built = admission
            try:
                ma_session = await create(admission.channel_skills)
                break
            except DoorFallback as error:
                if (
                    request is None
                    or release_failed(guarded)
                    or isinstance(error.__cause__, ReleaseFailed)
                ):
                    raise
                check_forward(guarded)
                await asyncio.sleep(0)
                check_forward(guarded)
                restore_ordinary()
                log.warning("session.door_fallback", stage=error.stage)
                request = None
                door_candidates = ()
                excluded_repo_urls = ()
                delivered_app_access = None
                evidence = None
                continue
            except SkillUnavailable as error:
                if release_failed(guarded) or isinstance(error.__cause__, ReleaseFailed):
                    raise
                check_forward(guarded)
                if request is not None:
                    await asyncio.sleep(0)
                    check_forward(guarded)
                refused = error.skill_id
                if refused is None or refused not in admission.platform_skill_ids:
                    raise
                # A skill `defaults/` adds on this platform, not one anybody here can
                # remove: run without it, and leave it out of new sessions for a while
                # so the drift check doesn't replace this one on the next turn.
                if deps.platform_skill_memory.refuse(
                    tenant_id, refused, now=dt.datetime.now(dt.UTC)
                ):
                    log.warning(
                        "session.platform_skill_refused",
                        tenant_id=str(tenant_id),
                        skill_id=refused,
                        retry_after_s=PLATFORM_SKILL_RETRY_AFTER.total_seconds(),
                        hint="the provider refused a skill defaults/ adds on this platform; "
                        "sessions run without it until it is retried",
                    )
                admission = replace(
                    admission,
                    channel_skills=tuple(
                        skill for skill in admission.channel_skills if skill.skill_id != refused
                    ),
                    platform_skill_ids=admission.platform_skill_ids - {refused},
                )
                if request is not None:
                    check_forward(guarded)
                    deps = replace(deps, sessionmaker=guarded)

        # `create_session` archives its own session on any failure up to its return.
        # From here until `CreatedSession` is returned no row names the session and
        # no caller holds its id, so a cancel (Stop, the ceiling) or a database error
        # in the personal-memory lookup below would leave it live upstream for good.
        loadable = identity.loadable_skills(
            admission.agent.skills, admission.channel_skills, admission.platform_skill_ids
        )
        try:
            if evidence is None and door_candidates:
                restore_ordinary()
            check_forward(guarded)
            skill_notice = await loadable_notice(deps, admission, tenant_id, loadable)
            left_out = await left_out_notice(deps, admission, tenant_id, fit.over)
            async with deps.sessionmaker() as session:
                personal_memory_store_id = await get_personal_memory_store_id(
                    session,
                    tenant_id=tenant_id,
                    agent_id=agent_uuid,
                    account_id=admission.account_id,
                )
            has_repo = any(
                isinstance(resource, BetaManagedAgentsGitHubRepositoryResource)
                for resource in ma_session.resources
            )
            # App tokens sit in the vault even when no working repo is mounted; record an
            # issue time only when this session was actually delivered some.
            (
                has_app_tokens,
                token_repo_urls,
                token_scopes,
                token_issued_at_by_installation,
            ) = _delivered_app_snapshot_state(delivered_app_access)
            snapshot = snapshot_from_created_session(
                ma_session,
                env_sha256=env_sha256,
                # Left to the builder: it reads the id off the session's own `.env`
                # file resource, which is the same object `upload_env_and_mount`
                # uploaded a moment ago.
                env_file_id=None,
                # `resolve_clone_token` minted the repo credential inside the
                # `create_session` call above, so "now" is when it was issued.
                repo_token_issued_at=int(time.time()) if has_repo or has_app_tokens else None,
                vault_id=(
                    evidence.ordinary_vault_id
                    if evidence is not None
                    else (
                        ma_session.vault_ids[-1]
                        if github_mode == "app" and ma_session.vault_ids
                        else next(iter(ma_session.vault_ids), None)
                    )
                ),
                sent_skills=session_skills(
                    admission.agent,
                    identity.extra_skills(admission.channel_skills, admission.platform_skill_ids),
                    identity=identity,
                ),
                loadable_skills=loadable,
                sent_system=identity.system(admission.agent.system, platform),
                github_mode=github_mode,
                personal_memory_store_ids=(
                    () if personal_memory_store_id is None else (personal_memory_store_id,)
                ),
                mcp_hold=None if admission.shared_owner is not None else hold_key(admission.hold),
                memory_scope=memory_scope(admission.hold),
                identity_features=identity.stored(),
                model_effort=admission.model_effort,
            ).model_copy(
                update={
                    "token_repo_urls": token_repo_urls,
                    "token_scopes": token_scopes,
                    "token_issued_at_by_installation": token_issued_at_by_installation,
                    "unavailable_repos": tuple(
                        (url, dt.datetime.now(dt.UTC)) for url in excluded_repo_urls
                    ),
                    "unavailable_notice_pending": excluded_repo_urls,
                    "uses_receiver_session_credentials": uses_receiver_session_credentials,
                }
            )
            if evidence is not None:
                try:
                    snapshot = SessionSnapshot.model_validate(
                        {
                            **snapshot.model_dump(mode="python"),
                            "has_declared_receiver": True,
                            "declared_receivers": evidence.declared_receivers,
                            "receiver_vault_id": evidence.receiver_vault_id,
                            "receiver_only": evidence.receiver_only,
                            "tools_sha256": evidence.tools_sha256,
                            "mcp_servers_sha256": evidence.mcp_servers_sha256,
                        }
                    )
                except ValidationError:
                    raise ValueError("receiver adoption mismatch") from None
            return CreatedSession(
                ma_session_id=ma_session.id,
                snapshot=snapshot.model_copy(update={"space_binding": space_binding}),
                admission=admission,
                seal_ids=frozenset(seal),
                mapping_id=mapping_id,
                app_chat_jti=evidence.app_chat_jti if evidence is not None else None,
                skill_notice=skill_notice,
                left_out=left_out,
            )
        except BaseException:
            if release_failed(guarded):
                raise
            if evidence is not None:
                discard = functools.partial(
                    _discard_door_session,
                    deps,
                    admission,
                    tenant_id=tenant_id,
                    session_id=ma_session.id,
                    scoped_vault_id=evidence.receiver_vault_id if evidence.receiver_only else None,
                    app_chat_jti=evidence.app_chat_jti,
                )
                await finish_door_recovery(guarded, discard)
                raise
            from daimon.core.turn.run import (
                _archive_orphaned_session,  # pyright: ignore[reportPrivateUsage]
            )
            from mux.drivers.anthropic import single_attempt_mutation

            try:
                with single_attempt_mutation():
                    await _archive_orphaned_session(
                        deps.anthropic,
                        session_id=ma_session.id,
                        scope=admitted_session_scope(
                            admission, tenant_id=tenant_id, session_id=ma_session.id
                        ),
                    )
            except Exception as cleanup_error:
                # Preserve the original preparation error if cleanup fails.
                log.warning(
                    "turn.recovery_orphan_archive_failed",
                    session_id=ma_session.id,
                    error=str(cleanup_error)[:200],
                )
            raise


async def insert_mapping(
    db: AsyncSession,
    created: CreatedSession,
    admission: Admission,
    *,
    tenant_id: uuid.UUID,
    platform: str,
    thread_id: str,
    session_account_id: uuid.UUID,
    predecessor_id: uuid.UUID | None = None,
    transfer_file_id: str | None = None,
    transfer_kind: TransferKind | None = None,
    receiver_offers: tuple[ReceiverOfferMarker, ...] = (),
    prior_receiver_offers: tuple[ReceiverOfferMarker, ...] = (),
) -> FreshSession:
    """Write the `thread_sessions` row for `created` in the caller's transaction.

    The caller commits. Dead-session recovery inserts inside its locked
    transaction so that marking the old row dead, inserting the replacement
    and linking the two commit or roll back together.

    For a replacement, the predecessor and transfer arguments record where
    the new session's work came from.
    """
    snapshot = record_receiver_offers(
        created.snapshot, agent=admission.agent, markers=(*prior_receiver_offers, *receiver_offers)
    )
    row = await create_thread_session(
        db,
        id=created.mapping_id,
        tenant_id=tenant_id,
        platform=platform,
        thread_id=thread_id,
        account_id=session_account_id,
        ma_session_id=created.ma_session_id,
        ma_agent_id=admission.agent.id,
        channel_id=admission.budget_channel_id,
        budget_channel_id=admission.budget_channel_id,
        effective_config=snapshot,
        seal_ids=created.seal_ids,
        identity_fingerprint=fingerprint_identity(snapshot),
        mutable_fingerprint=fingerprint_mutable(snapshot),
        eval_key=EvalKey.of(snapshot, admission.features, platform).to_json(),
        predecessor_id=predecessor_id,
        transfer_file_id=transfer_file_id,
        transfer_kind=transfer_kind,
        place=SessionPlace(
            platform,
            admission.origin_channel_id,
            admission.origin_thread_id,
            admission.grant is not None and admission.grant.public_thread,
        ),
    )
    if created.left_out is not None:
        await record_agent_notices(
            db,
            tenant_id=tenant_id,
            platform=platform,
            thread_id=thread_id,
            agent_id=admission.agent.id,
            texts=[created.left_out],
        )
    return FreshSession(
        ma_session_id=created.ma_session_id,
        mapping_id=row.id,
        snapshot=snapshot,
        admission=created.admission,
        skill_notice=created.skill_notice,
        receiver_offers=receiver_offers,
    )


async def create_fresh_session(
    deps: TurnDeps,
    admission: Admission,
    *,
    tenant_id: uuid.UUID,
    platform: str,
    thread_id: str,
    session_account_id: uuid.UUID,
    extra_resources: tuple[Resource, ...] = (),
    predecessor_id: uuid.UUID | None = None,
    transfer_file_id: str | None = None,
    transfer_kind: TransferKind | None = None,
    fresh_start: bool = False,
    space_binding: str | None = None,
    door_candidates: tuple[DoorRegistration, ...] = (),
    receiver_offer: ReceiverOffer | None = None,
) -> FreshSession:
    """Create a brand-new MA session and commit its `thread_sessions` row.

    `create_ma_session` followed by `insert_mapping` in a transaction of its
    own, for callers with no transaction to join (the bind path's no-live-row
    case and a replacement's successor).

    For a replacement, the resource, predecessor and transfer arguments
    carry over the old session's work and record where it came from.
    """
    predecessor = None
    if predecessor_id is not None:
        async with deps.sessionmaker() as session:
            predecessor = await get_thread_session_by_id(session, id=predecessor_id)
    recorded = (
        predecessor.effective_config
        if predecessor is not None
        and predecessor.ma_agent_id == admission.agent.id
        and not fresh_start
        else None
    )
    prior_offers: tuple[ReceiverOfferMarker, ...] = ()
    if recorded is not None:
        # A mounted receiver gets a fresh offer on an ordinary session replacement.
        installed = {(slot.name, slot.digest) for slot in recorded.receiver_bindings}
        prior_offers = tuple(
            marker for marker in recorded.receiver_offered if marker[:2] not in installed
        )
        recorded = recorded.model_copy(update={"receiver_offered": prior_offers})
        if door_candidates and prior_offers:
            keys = ReceiverOfferKeys(hash_mcp_servers(admission.agent.mcp_servers))
            history = set(prior_offers)
            door_candidates = tuple(
                item
                for item in door_candidates
                if keys.next_retry(item.name, item.digest, history) is not None
            )
    offered = (
        (await receiver_offer(admission, recorded, None)).pending
        if receiver_offer is not None
        else ()
    )
    grant = admission.grant
    forwarded = (
        door_candidates
        if door_candidates
        and grant is not None
        and session_account_id == admission.account_id
        and (
            thread_id == admission.origin_thread_id == grant.thread_id
            or private_routine_receiver(admission, thread_id)
        )
        else ()
    )
    original_deps = deps
    with (
        creation_sessions(deps.sessionmaker) if forwarded else nullcontext(deps.sessionmaker)
    ) as guarded:
        if forwarded:
            deps = replace(deps, sessionmaker=guarded)
        predecessor_session_id: str | None = None
        if predecessor_id is not None:
            # A lineage row that can't be found still means old work is carried:
            # inherited_seal_ids seals an unreadable predecessor to this thread.
            predecessor_session_id = (
                predecessor.ma_session_id if predecessor is not None else "unknown-predecessor"
            )
        create = (
            functools.partial(create_ma_session, door_candidates=forwarded)
            if forwarded
            else create_ma_session
        )
        created = await create(
            deps,
            admission,
            tenant_id=tenant_id,
            extra_resources=extra_resources,
            predecessor_session_id=predecessor_session_id,
            platform=platform,
        )
        created = replace(
            created,
            snapshot=created.snapshot.model_copy(update={"space_binding": space_binding}),
        )
        if not created.snapshot.receiver_bindings:
            check_forward(guarded)
            if forwarded:
                ordinary_factory(guarded)
                deps = original_deps
            async with deps.sessionmaker() as session:
                fresh = await insert_mapping(
                    session,
                    created,
                    created.admission or admission,
                    tenant_id=tenant_id,
                    platform=platform,
                    thread_id=thread_id,
                    session_account_id=session_account_id,
                    predecessor_id=predecessor_id,
                    transfer_file_id=transfer_file_id,
                    transfer_kind=transfer_kind,
                    receiver_offers=offered,
                    prior_receiver_offers=prior_offers,
                )
                await session.commit()
            return fresh

        check_forward(guarded)
        commit_started = False
        committed = False
        try:
            async with guarded() as session:
                fresh = await insert_mapping(
                    session,
                    created,
                    created.admission or admission,
                    tenant_id=tenant_id,
                    platform=platform,
                    thread_id=thread_id,
                    session_account_id=session_account_id,
                    predecessor_id=predecessor_id,
                    transfer_file_id=transfer_file_id,
                    transfer_kind=transfer_kind,
                    receiver_offers=offered,
                    prior_receiver_offers=prior_offers,
                )
                commit_started = True
                await session.commit()
                committed = True
        except BaseException:
            if release_failed(guarded) or committed or commit_started:
                raise
            check_release(guarded)
            discard = functools.partial(
                _discard_door_session,
                deps,
                created.admission or admission,
                tenant_id=tenant_id,
                session_id=created.ma_session_id,
                scoped_vault_id=(
                    created.snapshot.receiver_vault_id if created.snapshot.receiver_only else None
                ),
                app_chat_jti=created.app_chat_jti,
            )
            await finish_door_recovery(guarded, discard)
            raise

        check_forward(guarded)
        return fresh


def bind_recorder(
    deps: TurnDeps,
    *,
    tenant_id: uuid.UUID,
    external_user_id: str,
    ma_session_id: str,
    model_id: str,
    channel_id: str | None = None,
    agent_id: str | None = None,
) -> UsageRecorder:
    """Build the usage recorder bound to a specific session id and its model.

    `model_id` must be the model THIS SESSION executes — the one frozen in its
    creation-time agent snapshot (`session.agent.model.id`), which is what the
    snapshot on the mapping row records. It is deliberately not the responder
    agent's current model: an `agents.update` never reaches a session that
    already exists, so a session created before a model change keeps running
    the old model, and billing the agent's new one prices work that was never
    done. `headless_runner` already binds `session.agent.model.id` for the same
    reason.

    Factored as a module-level helper (not inlined in `bind_session`) so
    06-05's dead-session recovery cycle can re-invoke it against the NEW
    session id after a recreate, rather than reusing a stale binding.

    `channel_id` is `Admission.budget_channel_id`: the channel whose budget the
    turn's spend counts toward; `agent_id` is the agent that answers, stamped on
    each usage row so spend can be read by agent.
    """
    if (observation := current_outcome.get()) is not None:
        observation.model_by_session[ma_session_id] = model_id
    pricing = MODEL_PRICING.get(model_id)
    if pricing is None:
        # The turn still runs and still records usage; only the debit is zero.
        # Loud, because the operator is giving compute away until it is fixed.
        log.warning("billing.unpriced_model", model_id=model_id, ma_session_id=ma_session_id)
    return functools.partial(
        record_turn_usage,
        sessionmaker=deps.sessionmaker,
        platform_user_id=external_user_id,
        managed_session_id=ma_session_id,
        model_id=model_id,
        tenant_id=tenant_id,
        markup=deps.markup,
        pricing=pricing,
        channel_id=channel_id,
        agent_id=agent_id,
    )


async def bind_session(
    deps: TurnDeps,
    admission: Admission,
    *,
    tenant_id: uuid.UUID,
    platform: str,
    external_user_id: str,
    thread_id: str,
    session_account_id: uuid.UUID,
    reuse_existing: bool,
    capabilities: MaCapabilities = DEFAULT_MA_CAPABILITIES,
    transfer: WorkspaceTransfer | None = None,
    deadline: dt.datetime | None = None,
    now: Callable[[], dt.datetime] = lambda: dt.datetime.now(dt.UTC),
    turn_card_intent_id: uuid.UUID | None = None,
) -> PreparedTurn:
    if not isinstance(admission, Admission):  # pyright: ignore[reportUnnecessaryIsInstance]
        raise TypeError("bind_session requires an Admission instance")
    observation = (
        admission.observation
        or current_outcome.get()
        or TurnObservation(deps.sessionmaker, tenant_id, platform, thread_id=thread_id)
    )
    observation.thread_id = thread_id
    observation.account_id = admission.account_id
    observation.agent_id = admission.agent.id
    observation.is_dm = admission.private_dm_id is not None
    try:
        with observation.activate():
            # Any admitted profile may share a thread: a provider preparation
            # receives the shared owner as `session_account_id` and keys its
            # native session by it, with host credentials only.
            shared = await _shared_thread(
                deps, admission, tenant_id=tenant_id, platform=platform, thread_id=thread_id
            )
            if shared is not None:
                # The thread runs under the revision it was bound with (checked
                # runnable by `resolve_shared_thread`), so dispatch picks that
                # provider even after the channel moved to another.
                origin = admission.backend_revision_origin
                if shared.revision != admission.backend_revision:
                    async with deps.sessionmaker() as session:
                        persisted_origin = await mux_state.config_origin(
                            session, shared.revision.channel, shared.revision.local
                        )
                    if persisted_origin not in ("channel", "channel_clear", "agent", "thread"):
                        raise AdmissionDenied(reason="backend_unsupported")
                    origin = "agent" if persisted_origin in ("agent", "thread") else "channel"
                admission = replace(
                    admission,
                    shared_owner=shared.owner,
                    backend_revision=shared.revision,
                    backend_revision_origin=origin,
                )
                settle_selfhosted_guard(admission.origin_channel_id, shared.revision.backend)
                session_account_id = shared.owner
            publish: Callable[[PreparedTurn], Awaitable[None]] | None = None
            if (
                deps.backend_selection_enabled
                and admission.private_dm_id is None
                and not (admission.grant is not None and admission.grant.is_dm)
                and admission.config.thread_binding_kind != "setup"
            ):
                # Complete the first binding inside the preparation owner's
                # existing ceiling before exposing it to an awaiting caller.
                from daimon.core.turn.binding import prepared_persistence

                async def _publish(prepared: PreparedTurn) -> None:
                    if shared is not None:
                        async with deps.sessionmaker() as session:
                            await record_shared_binding(
                                session, shared, ma_session_id=prepared.ma_session_id
                            )
                            await session.commit()
                    await prepared_persistence(
                        deps,
                        prepared.admission,
                        tenant_id=tenant_id,
                        platform=platform,
                        thread_id=thread_id,
                        session_id=prepared.ma_session_id,
                        mapping_id=prepared.mapping_id,
                        session_ref=prepared.session_ref,
                        operation_key="preparation",
                    )

                publish = _publish

            bind = bind_session_impl
            if turn_card_intent_id is not None:
                bind = functools.partial(bind_session_impl, turn_card_intent_id=turn_card_intent_id)
            result = await bind(
                deps,
                admission,
                tenant_id=tenant_id,
                platform=platform,
                external_user_id=external_user_id,
                thread_id=thread_id,
                session_account_id=session_account_id,
                reuse_existing=reuse_existing,
                capabilities=capabilities,
                transfer=transfer,
                deadline=deadline,
                now=now,
                _on_prepared=publish,
            )
            if shared is not None and publish is None:
                async with deps.sessionmaker() as session:
                    await record_shared_binding(session, shared, ma_session_id=result.ma_session_id)
                    await session.commit()
    except BaseException as exc:
        observation.finish(error=exc)
        raise
    observation.session_id = result.ma_session_id
    return result


async def _shared_thread(
    deps: TurnDeps, admission: Admission, *, tenant_id: uuid.UUID, platform: str, thread_id: str
) -> SharedThread | None:
    """The thread's shared binding, or None to run per caller as before.

    Reads nothing unless admission carried a channel backend revision that
    can share (`may_have_shared_binding`); a setup conversation and a DM are
    always per caller. A shared thread needs an app-mode agent, whose
    credentials are its own, and a revision that can still run here;
    otherwise the turn is refused visibly.
    """
    revision = admission.backend_revision
    channel_id = admission.origin_channel_id
    if (
        not may_have_shared_binding(revision, ever_shared=admission.backend_ever_shared)
        or channel_id is None
        or admission.private_dm_id is not None
        or admission.config.thread_binding_kind == "setup"
    ):
        return None
    async with deps.sessionmaker() as session:
        try:
            shared = await resolve_shared_thread(
                session,
                revision,
                ever_shared=admission.backend_ever_shared,
                tenant_id=tenant_id,
                platform=platform,
                channel_id=channel_id,
                thread_id=thread_id,
                agent_id=derive_agent_uuid(tenant_id=tenant_id, ma_agent_id=admission.agent.id),
            )
        except BackendUnsupported as err:
            raise AdmissionDenied(reason="backend_unsupported") from err
        if shared is None:
            return None
    return shared


async def _decide_reuse_again(
    deps: TurnDeps, prepared: PreparedTurn, *, now: Callable[[], dt.datetime]
) -> PreparedTurn:
    """Decide the admission again once preparation is done, for a reused session.

    Preparation waits on a lock and may check compatibility before it settles
    on the existing session, so the policy is read once more here: a pin or
    protection added meanwhile refuses the turn (`AdmissionDenied`), and a
    seal added meanwhile is stamped onto the session (`_stamp_reused_seal`).
    A reused session mounted memory writable can't take a new seal in place,
    so that turn waits (`SessionBusyError`) and the next one is prepared
    read-only. A freshly created session was decided in `create_ma_session`.
    """
    if not prepared.reused:
        return prepared
    current = await reauthorize(deps, prepared.admission)
    if current is prepared.admission:
        return prepared
    if (current.memory_read_only and not prepared.admission.memory_read_only) or (
        current.asks_before_publishing and not prepared.admission.asks_before_publishing
    ):
        raise SessionBusyError(
            pending_reasons=("seal",), retry_after=now() + dt.timedelta(seconds=1)
        )
    # The reused session mounted the servers and the hold it was prepared with. A room that
    # turned contained since keeps neither: the next turn rebuilds it (`mcp_servers`,
    # `credential_hold`).
    if current.hold != prepared.admission.hold or identity_relay_server_names(
        current.agent, public_url=deps.public_url
    ) != identity_relay_server_names(prepared.admission.agent, public_url=deps.public_url):
        raise SessionBusyError(
            pending_reasons=("audience",), retry_after=now() + dt.timedelta(seconds=1)
        )
    return replace(prepared, admission=current)


def admitted_session_scope(
    admission: Admission, *, tenant_id: uuid.UUID, session_id: str, prepared: Scope | None = None
) -> Scope:
    """Use the admitted tenant and account without another ownership lookup."""
    if admission.grant is not None and admission.grant.tenant_id != tenant_id:
        raise ScopeViolation(session_id, "the prepared turn belongs to another tenant")
    scope = resource_scope(
        tenant_id=str(tenant_id),
        account_id=str(admission.account_id),
        authorization_id="admitted-turn",
    )
    if prepared is not None:
        if (
            prepared.is_platform
            or prepared.is_legacy_host_authorized
            or prepared.tenant_id != scope.tenant_id
            # A shared thread's provider state runs as the thread's own owner.
            or prepared.account_id
            not in (
                scope.account_id,
                *((str(admission.shared_owner),) if admission.shared_owner is not None else ()),
            )
        ):
            raise ScopeViolation(session_id, "prepared scope differs from admitted identity")
        return prepared
    return scope


async def _stamp_reused_seal(
    deps: TurnDeps,
    prepared: PreparedTurn,
    *,
    tenant_id: uuid.UUID,
    now: Callable[[], dt.datetime],
) -> None:
    """Add this sealed turn's seal to a session it reuses.

    A fresh session is stamped at creation; one opened before its channel was
    sealed lacks this seal and would be readable again after an unseal once
    this turn has written sealed content into it. The recorded seal only
    grows: a thread seal already on the session is kept beside a channel
    one. A session that has gone away is left to the dead-session recovery,
    whose replacement inherits its seal. One MA won't update mid-turn blocks
    this turn: running it unstamped is the leak this exists to close.
    """
    if prepared.reused:
        await stamp_session_seal(
            deps, prepared.ma_session_id, prepared.admission, tenant_id=tenant_id, now=now
        )


async def stamp_session_seal(
    deps: TurnDeps,
    ma_session_id: str,
    admission: Admission,
    *,
    tenant_id: uuid.UUID,
    now: Callable[[], dt.datetime],
) -> None:
    """Add `admission`'s seal to an existing session's recorded seal (`_stamp_reused_seal`)."""
    if not admission.origin_seal_ids or admission.origin_channel_id is None:
        return
    if _admitted_profile(admission) != "anthropic.managed_agents":
        raise AdmissionDenied(reason="backend_unsupported")
    scope = admitted_session_scope(admission, tenant_id=tenant_id, session_id=ma_session_id)
    # Publish first, in a short transaction; no MA request holds the policy lock.
    async with deps.sessionmaker.begin() as db:
        await record_session_seals(
            db,
            tenant_id=tenant_id,
            ma_session_id=ma_session_id,
            seals=admission.origin_seal_ids,
        )
    try:
        backend = managed_agents(
            deps.anthropic,
            scope=scope,
            resources=frozenset({("session", ma_session_id), ("agent", admission.agent.id)}),
        )
        ref = resource_ref(backend, "session", ma_session_id, scope=scope)
        reads = backend.extension(SessionReads, namespace="anthropic.session_reads", version=1)
        native = await legacy_call(reads.read_native(scope, ref))
        metadata = native.get("metadata")
        recorded = seal_ids(cast("dict[str, str | None] | None", metadata))
        if admission.origin_seal_ids <= recorded:
            return
        revision = Revision(local=0)
        desired = SessionSpec(
            agent=resource_ref(backend, "agent", admission.agent.id, scope=scope),
            agent_revision=revision,
            config_revision=0,
            metadata=dict(
                origin_stamp(
                    channel_id=admission.origin_channel_id,
                    thread_id=admission.origin_thread_id,
                    seal=recorded | admission.origin_seal_ids,
                )
            ),
        )
        plan = await backend.sessions.plan_update(scope, ref, desired)
        await legacy_call(
            backend.sessions.apply_update(scope, plan, expected=revision, key=str(uuid.uuid4()))
        )
    except anthropic_pkg.NotFoundError:
        log.info("turn.seal_stamp_session_gone", ma_session_id=ma_session_id)
    except anthropic_pkg.APIStatusError as error:
        # MA refuses updates mid-turn ("... while session is running"); any
        # other refusal fails the turn rather than running it unstamped.
        if error.status_code != 409 and "while session is running" not in str(error):
            raise
        log.info(
            "turn.seal_stamp_busy",
            ma_session_id=ma_session_id,
            causes=backend_refusal_causes(error),
        )
        raise SessionBusyError(
            pending_reasons=("seal",), retry_after=now() + dt.timedelta(seconds=5)
        ) from error


async def bind_session_impl(
    deps: TurnDeps,
    admission: Admission,
    *,
    tenant_id: uuid.UUID,
    platform: str,
    external_user_id: str,
    thread_id: str,
    session_account_id: uuid.UUID,
    reuse_existing: bool,
    capabilities: MaCapabilities = DEFAULT_MA_CAPABILITIES,
    transfer: WorkspaceTransfer | None = None,
    deadline: dt.datetime | None = None,
    now: Callable[[], dt.datetime] = lambda: dt.datetime.now(dt.UTC),
    _on_prepared: Callable[[PreparedTurn], Awaitable[None]] | None = None,
    _on_orphan: Callable[[PreparedTurn], Awaitable[None]] | None = None,
    turn_card_intent_id: uuid.UUID | None = None,
) -> PreparedTurn:
    """Find-or-create the MA session for this turn and bind its recorder.

    A thin wrapper over `prepare_session_for_turn` for callers that want a
    `PreparedTurn` or an exception. A deferred preparation returns the turn it
    prepared against the current session — the change lands at the caller's
    next message, and `prepared.continuity.pending` says which — while a failed
    one raises `SessionPreparationFailed`, because the turn must not run
    against a configuration nobody asked for. A busy one raises
    `SessionBusyError` for the same reason with a different cause: the session
    still in flight belongs to the responder being replaced, so there is no
    session this turn could honestly run on yet.

    When `reuse_existing` is True, a live `thread_sessions` row for
    (tenant_id, platform, thread_id, session_account_id) is reused, refreshed
    in place, or replaced according to how far its frozen configuration has
    drifted from the caller's. Otherwise (no live row, or
    `reuse_existing=False` for Discord's channel-mention path) a fresh
    session is created via the single shared `create_session` call site,
    always passing `fernet=deps.fernet`, and a new `thread_sessions` mapping
    row is written.

    Billing binds to the model the bound session actually runs: the fresh
    session's own snapshot, or the reused row's recorded one (backfilled from
    MA for a row written before snapshots existed). The responder agent's
    current model is only a fallback for a session we cannot read.

    `deadline`/`now` bound this whole body against the per-turn ceiling:
    the MA `sessions.create` call and the mapping write, and on the
    reuse path the compatibility check and whatever it applies. This does NOT
    cover `admit()`, which runs before `bind_session` and is deliberately
    unbounded. `deadline=None` is fail-safe, not off -- it computes
    `turn_deadline(now=now())` so every caller (including one that never
    passes a deadline) is still ceiling-covered.

    Raises `TypeError` if `admission` is not a real `Admission` -- pyright's
    strict mode already rejects a mistyped caller at type-check time; this
    guard makes the same contract hold at runtime (the type-level chokepoint
    claim tested by 06-05's `test_bind_session_requires_an_admission_value`).
    This check runs BEFORE the ceiling wrap, so a mistyped caller still fails
    immediately with the same error rather than waiting out a timeout.
    """
    if not isinstance(admission, Admission):  # pyright: ignore[reportUnnecessaryIsInstance]
        raise TypeError(
            f"bind_session requires an Admission instance, got {type(admission).__name__}"
        )

    effective_deadline = deadline if deadline is not None else turn_deadline(now=now())

    profile = _admitted_profile(admission)
    scope = admitted_session_scope(admission, tenant_id=tenant_id, session_id="preparation")
    request = ProviderPreparationRequest(
        deps,
        admission,
        scope,
        tenant_id,
        platform,
        external_user_id,
        thread_id,
        session_account_id,
        reuse_existing,
        capabilities,
        transfer,
        effective_deadline,
        now,
    )
    deps, effective_deadline = request.deps, request.deadline

    async def _complete(preparing: Awaitable[PreparedTurn]) -> PreparedTurn:
        result = await preparing
        try:
            if _on_prepared is not None:
                await _on_prepared(result)
            return result
        except BaseException:
            raise

    if profile != "anthropic.managed_agents":
        from daimon.core.turn.runtime_manifest import fixed_plan_origin_allowed

        if not fixed_plan_origin_allowed(admission.backend_revision_origin) and not (
            admission.backend_revision_origin == "agent"
            and deps.agent_backends
            and deps.channel_backends
        ):
            raise AdmissionDenied(reason="backend_unsupported")

        hosted = hosted_backend(profile)
        prepare = hosted.prepare if hosted is not None else None
        if prepare is None:
            raise AdmissionDenied(reason="backend_unsupported")
        if admission.shared_owner is not None and admission.backend_revision_origin == "agent":
            # A shared thread's agent copy, environment and session are its owner's;
            # each asker's own MCP credential is minted from the admission.
            from daimon.core.turn.runtimes import shares_agent_threads

            if not shares_agent_threads(profile):
                raise AdmissionDenied(reason="backend_unsupported")
            request = replace(request, scope=owner_turn_scope(scope, str(admission.shared_owner)))
        request, runtimes = scope_channel_runtimes(request)

        async def _prepare_provider() -> PreparedTurn:
            from daimon.core.turn.runtime_manifest import serves_source

            if serves_source(admission):
                from daimon.core.turn.runtime_manifest import read_preparation_counterpart

                selected = await read_preparation_counterpart(request)
            else:
                selected = await with_recorded(request)
            selected = replace(
                selected,
                space_binding=await room_space_for_turn(
                    deps, selected.admission, tenant_id=tenant_id, platform=platform, now=now
                ),
            )
            result = await prepare(selected)
            # Unattended execution must inspect actual provider tools, not the
            # source's Anthropic representation or a retained origin grant.
            native_spec = (
                selected.verified_counterpart.agent.spec
                if selected.verified_counterpart is not None
                else selected.target_spec
            )
            if result._builtins_withheld and native_spec is not None:  # pyright: ignore[reportPrivateUsage]
                from daimon.core.turn.unattended import without_builtins

                native_spec = without_builtins(native_spec)
            from daimon.core.turn.runtime_manifest import hosted_receiver_names

            result = replace(
                result,
                _native_spec=native_spec,
                hosted_receiver_names=(
                    hosted_receiver_names(deps.settings, selected)
                    if result.native_chat_session_id is None
                    else ()
                ),
            )
            ref = result.session_ref
            backend = result.backend
            # A shared thread's session may belong to the thread's owner or carry
            # the caller (a channel's own OpenAI deployment); never anyone else.
            ref_accounts = {scope.account_id}
            if admission.shared_owner is not None:
                ref_accounts.add(str(admission.shared_owner))
            if ref is None or (
                _admitted_profile(result.admission) != profile
                or result.admission.backend_revision != admission.backend_revision
                or result.admission.backend_revision_origin != admission.backend_revision_origin
                or (backend is not None and backend.capabilities().profile_id != profile)
                or ref.provider != get_profile(profile).provider
                or ref.id != result.ma_session_id
                or ref.kind != "session"
                or ref.tenant_id != scope.tenant_id
                or ref.account_id not in ref_accounts
                or result.admission.account_id != admission.account_id
                or result.session_account_id != session_account_id
            ):
                raise ScopeViolation("preparation", "provider returned a foreign prepared session")
            if runtimes is not None:
                result = replace(result, runtime=result.runtime or runtimes.resolved)
            return replace(
                result,
                space_binding=(
                    result.space_binding
                    if result.space_binding is not None
                    else selected.space_binding
                ),
            )

        try:
            timeout = remaining_s(effective_deadline, now=now(), refuse_expired=False)
            return await asyncio.wait_for(_complete(_prepare_provider()), timeout=timeout)
        except TimeoutError as error:
            raise ceiling_error() from error

    async def _bind() -> PreparedTurn:
        # Decide the admission again at the moment its session is found,
        # reused, replaced or created: a pin, seal, protection or invoker
        # change since `admit()` applies to this turn, and a seal added in
        # between is stamped on the session (`reauthorize`).
        current = await reauthorize(deps, admission)
        # Imported here, not at module scope: `session_preparation` imports
        # this module for the types above, and importing it back at module
        # scope would make either module unimportable first. The import is
        # cached after the first bind.
        from daimon.core.mcp_tool_annotations import relay_catalogues
        from daimon.core.session_preparation import (
            PreparationBusy,
            PreparationDeferred,
            PreparationFailure,
            SessionOps,
            prepare_session_for_turn,
        )
        from daimon.core.workspace_transfer import WorkspaceTransferRunner

        # Chat callers get the checkpoint-and-bundle transfer by default; a
        # caller that must never spend a checkpoint turn passes its own hook.
        effective_transfer = transfer or WorkspaceTransferRunner(
            anthropic=deps.anthropic,
            legacy_anthropic=deps.legacy_anthropic,
            sessionmaker=deps.sessionmaker,
            tenant_id=tenant_id,
            fernet=deps.fernet,
            account_id=current.account_id,
            external_user_id=external_user_id,
            markup=deps.markup,
            tool_safety=deps.tool_safety,
            public_url=deps.public_url,
            platform=platform,
            channel_id=admission.budget_channel_id,
            relays=relay_catalogues(
                deps.settings.mcp_identity,
                public_url=deps.public_url,
                workspace=None,
                agent_name=admission.agent.name,
                agent_id=derive_agent_uuid(
                    tenant_id=tenant_id, ma_agent_id=str(admission.agent.id)
                ),
                own_reads=False,
            )
            if deps.settings is not None
            else None,
        )

        async def find_carry_over(
            space_binding: str | None,
        ) -> tuple[Callable[[str], Awaitable[ContinuityOutcome]], str | None] | None:
            # A thread moved here from another provider starts with its conversation.
            from daimon.core.stores.mux_state import PostgresStateStore
            from daimon.core.turn.carry_over import (
                carry_into_managed_agents,
                carry_over_channel,
                thread_predecessor,
            )
            from mux.contracts.ids import ThreadRef
            from mux.state.lease import Slot

            channel = carry_over_channel(current, tenant_id=tenant_id, platform=platform)
            if channel is None or not deps.channel_backends or not reuse_existing:
                return None
            carrying = replace(request, admission=current, space_binding=space_binding)
            store = deps.state_store or PostgresStateStore(deps.sessionmaker)
            slot = Slot(
                thread=ThreadRef(channel=channel, thread_id=thread_id),
                account_id=str(session_account_id),
            )
            predecessor = await thread_predecessor(carrying, store, slot)
            if predecessor is None:
                return None

            if space_binding_changed(predecessor.native_refs.get("space_binding"), space_binding):

                async def clean(_session_id: str) -> ContinuityOutcome:
                    return ContinuityOutcome(
                        state="replaced",
                        predecessor_session_id=predecessor.native_refs.get("session"),
                        crossed_space=True,
                    )

                return clean, space_binding

            async def seed(session_id: str) -> ContinuityOutcome:
                carried = await carry_into_managed_agents(
                    carrying,
                    store=store,
                    slot=slot,
                    predecessor=predecessor,
                    session_id=session_id,
                    model_id=current.agent.model.id,
                    agent_name=current.agent.name,
                )
                return carried.continuity

            inherited_space = predecessor.native_refs.get("space_binding")
            return seed, inherited_space

        settings = deps.settings
        candidates = (
            eligible_door_registrations(settings)
            if settings is not None and platform == "discord"
            else ()
        )

        async def receiver_offer(
            admission: Admission, recorded: SessionSnapshot | None, session_id: str | None
        ) -> ReceiverOffers:
            """Record eligible tools and up to two retries of an unmounted receiver."""
            from daimon.core.door_comparison import (
                installed_door_registration,
                installed_session_door_choice,
                recorded_door_registration,
                session_tools_match_snapshot,
            )
            from daimon.core.door_selection import (
                PRIVATE_DRAFT,
                DoorChoice,
                declared_door_choice,
                door_declaration,
                placed_doors,
            )
            from daimon.core.session_ports_compat import retrieve_session_record, session_scope

            receiver_settings = settings
            if (
                receiver_settings is None
                or admission.account_id != session_account_id
                or admission.origin_thread_id != thread_id
            ):
                return ReceiverOffers()
            own_servers = {server.name for server in admission.agent.mcp_servers}
            keys = ReceiverOfferKeys(hash_mcp_servers(admission.agent.mcp_servers))
            # A matching registration could already have been offered with reads alone.
            draft_hash = keys.draft
            write_hash = keys.writes
            history: set[ReceiverOfferMarker] = (
                set(recorded.receiver_offered) if recorded is not None else set()
            )
            installed = {
                item.name: recorded_door_registration(receiver_settings, recorded, item)
                for item in candidates
                if recorded is not None
            }
            private = private_receiver_listing(admission, thread_id)

            def untried_tools(
                choice: DoorChoice, declared_reads: tuple[str, ...]
            ) -> dict[str, ReceiverOfferMarker]:
                item = choice.registration
                key = (item.name, item.digest)
                # Older sessions record whole read, room write, or private draft offers.
                reads_offered = any(
                    (*key, marker) in history for marker in (keys.servers_hash, draft_hash)
                )
                retryable = (*declared_reads, *choice.writes) if private else declared_reads
                if installed.get(item.name) is None and (
                    reads_offered or any((*key, keys.tool(tool)) in history for tool in retryable)
                ):
                    if admission.dm_routine_relay is not None or (
                        session_id is not None
                        and recorded is not None
                        and installed_door_registration(receiver_settings, recorded, item)
                        is not None
                    ):
                        return {}
                    eligible = choice.reads or (choice.writes if private else ())
                    retry = keys.next_retry(*key, history)
                    return {eligible[0]: retry} if retry is not None and eligible else {}
                reads = () if reads_offered else choice.reads
                writes = (
                    tool
                    for tool in choice.writes
                    if (private and tool != PRIVATE_DRAFT)
                    or (*key, draft_hash if tool == PRIVATE_DRAFT else write_hash) not in history
                )
                markers = {tool: (*key, keys.tool(tool)) for tool in (*reads, *writes)}
                return {tool: marker for tool, marker in markers.items() if marker not in history}

            def untried(item: DoorRegistration) -> bool:
                declaration = door_declaration(receiver_settings, item)
                if declaration is None:
                    return False
                attended_private = private and admission.dm_routine_relay is None
                declared = declared_door_choice(item, declaration, private=attended_private)
                if private:
                    writes = declared.writes if attended_private else ()
                else:
                    writes = (
                        tuple(tool for tool in declared.writes if tool != PRIVATE_DRAFT)
                        if admission.hold is None
                        else ()
                    )
                return bool(untried_tools(DoorChoice(item, declared.reads, writes), declared.reads))

            request = _door_request(
                deps,
                admission,
                tenant_id=tenant_id,
                platform=platform,
                candidates=tuple(
                    item for item in candidates if item.name not in own_servers and untried(item)
                ),
            )
            if request is None:
                return ReceiverOffers()
            choices = await placed_doors(
                deps.sessionmaker,
                request,
                agent=admission.agent,
                policy=receiver_settings.tool_safety,
                clock=now,
            )
            pending: list[ReceiverOfferMarker] = []
            confirmed: list[ReceiverOfferMarker] = []
            native = None
            for choice in choices:
                item = choice.registration
                declaration = door_declaration(receiver_settings, item)
                assert declaration is not None
                declared = declared_door_choice(
                    item, declaration, private=private and admission.dm_routine_relay is None
                )
                wanted = untried_tools(choice, declared.reads)
                if not wanted:
                    continue
                bound = installed.get(item.name)
                if bound is None or session_id is None:
                    pending.extend(wanted.values())
                else:
                    assert recorded is not None
                    if native is None:
                        try:
                            native = await retrieve_session_record(
                                deps.anthropic.with_options(max_retries=0),
                                session_id,
                                scope=session_scope(
                                    tenant_id=tenant_id,
                                    account_id=session_account_id,
                                    call_site="receiver_offer",
                                ),
                            )
                        except (anthropic_pkg.AnthropicError, TimeoutError):
                            # Missing inspection evidence cannot justify replacing a working chat.
                            return ReceiverOffers()
                        if not session_tools_match_snapshot(native, recorded):
                            # A queued refresh can leave the provider showing tools it will remove.
                            return ReceiverOffers()
                    held = installed_session_door_choice(native, declaration, bound)
                    for tool, marker in wanted.items():
                        (confirmed if held is not None and tool in held.names else pending).append(
                            marker
                        )
            return ReceiverOffers(tuple(pending), tuple(confirmed))

        # `SessionOps` is built here rather than at import time so that
        # `create_session` and the store helpers resolve from this module's
        # globals when the bind runs, which is what keeps them patchable.
        outcome = await prepare_session_for_turn(
            deps,
            current,
            ops=SessionOps(
                read_live_row=get_live_thread_session,
                create_fresh=(
                    functools.partial(
                        create_fresh_session,
                        door_candidates=candidates,
                        receiver_offer=receiver_offer,
                    )
                    if candidates
                    else create_fresh_session
                ),
                bind_record=bind_recorder,
            ),
            tenant_id=tenant_id,
            platform=platform,
            external_user_id=external_user_id,
            thread_id=thread_id,
            session_account_id=session_account_id,
            reuse_existing=reuse_existing,
            capabilities=capabilities,
            transfer=effective_transfer,
            deadline=effective_deadline,
            now=now,
            find_carry_over=find_carry_over,
            receiver_offer=receiver_offer if candidates else None,
        )
        if isinstance(outcome, PreparationDeferred):
            prepared_turn = await _decide_reuse_again(deps, outcome.prepared, now=now)
            await _stamp_reused_seal(deps, prepared_turn, tenant_id=tenant_id, now=now)
            return prepared_turn
        if isinstance(outcome, PreparationBusy):
            raise SessionBusyError(
                pending_reasons=outcome.pending_reasons, retry_after=outcome.retry_after
            )
        if isinstance(outcome, PreparationFailure):
            raise SessionPreparationFailed(
                reasons=outcome.reasons,
                stage=outcome.stage,
                retry_after=outcome.retry_after,
                preserved=outcome.preserved,
            )
        prepared_turn = await _decide_reuse_again(deps, outcome, now=now)
        await _stamp_reused_seal(deps, prepared_turn, tenant_id=tenant_id, now=now)
        return prepared_turn

    try:
        return await asyncio.wait_for(
            _complete(_bind()), timeout=remaining_s(effective_deadline, now=now())
        )
    except TimeoutError as err:
        log.error(
            "turn.ceiling_exceeded",
            phase="bind_session",
            tenant_id=str(tenant_id),
            platform=platform,
            thread_id=thread_id,
            deadline=effective_deadline.isoformat(),
        )
        raise ceiling_error() from err
