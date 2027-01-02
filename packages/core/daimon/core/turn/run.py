"""`run_prepared_turn` owns the driver call and the one-shot
dead-session recovery cycle.

`_is_dead_session` is ported verbatim from
`daimon.adapters.discord.bot._is_dead_session` -- applies uniformly to
fresh and reused sessions; a fresh-session 404 costs one harmless retry
rather than adding a reused-only guard (an unnamed behaviour change that was
considered and rejected).
"""

from __future__ import annotations

import asyncio
import contextlib
import time
import uuid
from collections.abc import AsyncIterator, Awaitable, Callable, Coroutine, Sequence
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime, timedelta
from typing import Protocol, TypedDict, cast

import anthropic as _anthropic
import structlog
from anthropic.types import RawMessageStreamEvent
from anthropic.types.beta import BetaManagedAgentsSession
from anthropic.types.beta.beta_managed_agents_system_content_block_param import (
    BetaManagedAgentsSystemContentBlockParam,
)
from anthropic.types.beta.sessions import BetaManagedAgentsImageBlockParam
from daimon.core.channel_backend import backend_refusal_causes
from daimon.core.config import Settings, get_repo_memory_settings
from daimon.core.confirmation import (
    ConfirmationHook,
    ToolRuleCardReference,
    confirmed_tools_for_tenant,
)
from daimon.core.context_prompt import TurnContext, context_prompt
from daimon.core.context_provider import ContextHook, ContextRequest, LoadedProvider
from daimon.core.continuity.continuation import (
    HANDOFF_WORK_LEFT_OUT,
    HANDOFF_WORK_LOSS,
    handoff_work_may_cross,
)
from daimon.core.errors import TurnError
from daimon.core.features.eval_key import EvalKey
from daimon.core.features.snapshot import deployment_on
from daimon.core.handoff_context import (
    render_lost_workspace_framing,
    render_previous_session,
    select_recent_turns,
    takes_system_message,
)
from daimon.core.legacy_workspace import with_legacy_fallback
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.mcp_hold import hold_key
from daimon.core.mcp_tool_annotations import (
    agent_mcp_token_for,
    mcp_annotation_lookup,
    session_relay_token,
    tenant_relay_catalogues,
)
from daimon.core.media.files import WorkspaceFile
from daimon.core.media.video import MediaBlockParam, VideoAttachment, turn_media
from daimon.core.memory_resource import memory_scope
from daimon.core.model_presets import model_choice_id
from daimon.core.monitoring import (
    KeptQuestion,
    capture_answer,
    capture_question,
    continued_question,
)
from daimon.core.mux_backend import TurnBackendRequest, TurnRuntime, turn_backend
from daimon.core.mux_compat import legacy_call
from daimon.core.output_runtime import (
    AnthropicOutputRuntime,
    ArtifactOutputRuntime,
    OutputRuntime,
)
from daimon.core.provider_switch_rules import wake_profile_supported
from daimon.core.repo_memory import (
    MemoryState,
    record_memory_prefix,
    turn_memory_state,
    with_memory_prefix,
)
from daimon.core.session_compat import (
    adoptable,
    resolve_space_label,
    space_binding_changed,
)
from daimon.core.session_fence_retry import retry_fences
from daimon.core.session_mutation import SessionRetired, session_mutation_fence
from daimon.core.session_preparation_gate import pool_headroom
from daimon.core.session_preparation_stages import lock_preparation
from daimon.core.session_snapshot import (
    DeclaredReceiver,
    SessionSnapshot,
    session_mcp_servers,
)
from daimon.core.stores import connection_moves
from daimon.core.stores.agent_notices import record_agent_notices, take_agent_notices
from daimon.core.stores.domain import TaskContinuationRow, TransferKind, TurnOriginRow
from daimon.core.stores.gemini_runtime_state import complete
from daimon.core.stores.pending_carry_overs import (
    delete_pending_carry_over,
    get_pending_carry_over,
    pending_carry_over_origin,
    record_pending_carry_over,
)
from daimon.core.stores.selfhosted_resources import OWNED_PROVIDERS
from daimon.core.stores.thread_session_lineage import link_replacement
from daimon.core.stores.thread_sessions import (
    claude_session_origin,
    get_live_thread_session,
    get_thread_session_by_id,
    is_github_key_restart,
    mark_dead,
    transfer_active_turn,
)
from daimon.core.stores.turn_origins import (
    bind_origin_session,
    get_live_origin,
    revoke_origin_read_stamp,
)
from daimon.core.thread_models import MODEL_FALLBACK_NOTICE
from daimon.core.tool_safety import ToolCall, daimon_endpoint, trusted_servers_for
from daimon.core.turn import steering
from daimon.core.turn.admission import (
    Admission,
    decide_before_send,
    decide_next_input,
    decide_who_may,
    is_direct_mention_admission,
    reauthorize,
    reauthorize_in_room,
    refresh_approval_gate,
    require_current_spend,
    require_prepared_settings,
)
from daimon.core.turn.agent_notices import (
    GITHUB_KEY_RESTART_NOTICE,
    LOST_WORKSPACE_NOTICE,
    mcp_failure_notices,
    render_agent_notices,
    without_skill_notice,
)
from daimon.core.turn.approvals import (
    DOOR_CHECK_UNAVAILABLE,
    DOOR_WRITE_DENIED,
    OwnCardFor,
    RoomWriteHost,
    admitted_page_publish,
    admitted_person_change,
    agent_rule_lookup,
    attached_pause,
    channel_for_tool_rules,
    chat_tool_confirmation,
    decide_room_write,
    declared_write,
    door_posture,
    read_pause_stamp,
    refuse_routine_file_edits,
    skill_update_lookup,
    unattended_decider,
)
from daimon.core.turn.binding import prepared_persistence
from daimon.core.turn.bookkeeping import TurnMarker
from daimon.core.turn.ceiling import (
    ceiling_error,
    current_turn_deadline,
    remaining_s,
    turn_deadline,
)
from daimon.core.turn.deps import TurnDeps
from daimon.core.turn.driver import (
    READ_BINDING_OWNER,
    SEND_ATTEMPTED,
    SEND_CLAIM,
    SEND_SUCCEEDED,
    SendClaim,
    cancel_and_drain,
    run_turn,
    unattended_sends,
)
from daimon.core.turn.errors import (
    AdmissionDenied,
    SessionBusyError,
    is_decided,
)
from daimon.core.turn.finalizers import (
    PENDING_FINALIZERS,
    finalize,
    finalizer_done,
)
from daimon.core.turn.invocation import unattended_invocation
from daimon.core.turn.io import TurnIO, turn_io
from daimon.core.turn.lifecycle import (
    CLEANUP_BUDGET_S,
    Acknowledgment,
    InterruptSource,
    ReconnectReason,
    TurnLifecycle,
    acknowledge,
)
from daimon.core.turn.mcp_context import AskNamed, mcp_context_prefix, tool_permission
from daimon.core.turn.mutation_gate import SharedGate, initial_send_prefix
from daimon.core.turn.origin_now import credential_hold, origin_now
from daimon.core.turn.outcomes import TurnObservation, backend_label, current_outcome
from daimon.core.turn.output import (
    LastCheck,
    OutputAuthorization,
    ask_until_decided,
    audience_output_check,
    output_authorization,
    withholds_answer,
)
from daimon.core.turn.persistence import BindingSuperseded, LeaseWait, TurnPersistence
from daimon.core.turn.posture import (
    Billed,
    BillingExempt,
    BillingPosture,
    PolicyApproval,
    ToolConfirmation,
    ToolConfirmationResult,
    UsageRecorder,
)
from daimon.core.turn.prepare import (
    ContinuityOutcome,
    CreatedSession,
    PreparedTurn,
    admitted_session_scope,
    bind_recorder,
    create_ma_session,
    hosted_dm_fire_receiver,
    insert_mapping,
    private_receiver_listing,
    private_routine_receiver,
    stamp_session_seal,
)
from daimon.core.turn.progress_plans import progress_plans_prefix
from daimon.core.turn.provider_actions import (
    ProviderActionApproval,
    ProviderActionHook,
    ProviderActionRequester,
)
from daimon.core.turn.state import ToolUseBlock, TurnState, extract_final_response
from daimon.core.turn.template_mcp import origin_read_only
from daimon.core.turn.termination import TerminationReason, termination_reason
from daimon.core.turn.unattended import (
    dm_private_run,
    dm_routine_sandbox,
    dm_session_authority,
    grant_owner_check,
    is_provider_turn,
    native_owner_gate,
    provider_origin,
    refuse_ungated_confirmation,
    require_unattended_work,
    session_gate,
)
from daimon.core.turn.unattended_capabilities import (
    ServerTool,
    UnattendedEntryPoint,
    capability_policy,
    capability_posture,
    constrain_capabilities,
    invalidate_cached_tools,
    protected_tools,
    restore_capabilities,
    send_capabilities,
    unattended_entry_point,
)
from daimon.core.turn.web_search_sources import (
    claude_searches,
    native_searches,
    search_off_block,
    selfhosted_searches,
    sources_block,
    sources_prefix,
)
from daimon.core.turn_origin import (
    ExecutionFlags,
    current_execution_flags,
    current_execution_origin_id,
    current_origin_id,
    execution_origin,
    render_turn_origin,
    with_session_loss,
)
from daimon.core.usage_billing import ObservationBilled, ObservationRecorder
from daimon.core.usage_sweep import SETTLE_BUDGET_S, settle_session
from daimon.core.who_answers import Origin, hold_record, may_carry
from daimon_door import may_run_under_sitting
from mux.contracts.config import DEFAULT_BACKEND
from mux.contracts.events import Event
from mux.contracts.ids import ResourceRef, Scope
from mux.contracts.ports import ManagedAgents
from mux.contracts.profile import SUPPORTED
from mux.drivers.anthropic import SESSION_READS_NAMESPACE, SessionReads
from mux.errors import ScopeViolation, UnsupportedCapability
from mux.profiles import MANAGED_AGENTS, get_profile
from mux.profiles.selfhosted import LOOP as SELFHOSTED_LOOP
from mux.state.lease import Lease, lease_instant
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession

_JOB_ALLOWLIST = frozenset({ServerTool("daimon-mcp", "get_long_job")})


class _TurnPortKwargs(TypedDict, total=False):
    backend: ManagedAgents
    scope: Scope
    session_ref: ResourceRef
    profile: str
    backend_request: TurnBackendRequest


class _ProviderActionKwargs(TypedDict, total=False):
    provider_actions: ProviderActionApproval


def prepared_billing(prepared: PreparedTurn, *, tenant_id: uuid.UUID) -> BillingPosture:
    """Choose the native recorder only for a proved foreign prepared session; a turn
    admitted as no person's (`Admission.billing_exempt`) is proved the same, then exempt."""
    posture = _proved_billing(prepared, tenant_id=tenant_id)
    exempt = prepared.admission.billing_exempt
    if exempt is None:
        return posture
    return BillingExempt(reason=exempt, observe=prepared.observe_unbilled)


def hosted_dm_fire_stamp(
    admission: Admission,
    *,
    prepared_admission: Admission,
    prepared_session_id: str,
    session_id: str,
    mapping_id: uuid.UUID | None,
    unattended: bool,
    platform: str,
    thread_id: str,
    external_user_id: str,
    lease: Lease | None,
    cancelled: bool,
    settings: Settings | None,
) -> bool:
    """Whether the prepared owner's DM fire may bind its origin under this lease."""
    revision = admission.backend_revision
    return (
        unattended
        and mapping_id is None
        and session_id == prepared_session_id
        and admission == prepared_admission
        and revision is not None
        and platform == "discord"
        and lease is not None
        and lease.slot.thread.channel.platform == platform
        and lease.slot.thread.thread_id == thread_id
        and lease.slot.account_id == str(admission.account_id)
        and not cancelled
        and hosted_dm_fire_receiver(
            admission, thread_id, provider=revision.backend, settings=settings
        )
        and admission.dm_routine_relay is not None
        and admission.dm_routine_relay.owner == external_user_id
    )


def _proved_billing(prepared: PreparedTurn, *, tenant_id: uuid.UUID) -> BillingPosture:
    revision = prepared.admission.backend_revision
    profile = revision.profile if revision is not None else "anthropic.managed_agents"
    ref = prepared.session_ref
    if profile == "anthropic.managed_agents":
        if ref is not None and ref.provider != "anthropic":
            raise ScopeViolation(
                prepared.ma_session_id, "recorder differs from the admitted profile"
            )
        return Billed(record=cast(UsageRecorder, prepared._record))  # pyright: ignore[reportPrivateUsage]
    scope = admitted_session_scope(
        prepared.admission,
        tenant_id=tenant_id,
        session_id=prepared.ma_session_id,
        prepared=prepared._scope,  # pyright: ignore[reportPrivateUsage]
    )
    if ref is None or (
        ref.kind != "session"
        or ref.provider != get_profile(profile).provider
        or ref.id != prepared.ma_session_id
        or ref.tenant_id != scope.tenant_id
        or ref.account_id != scope.account_id
        or revision is None
        or revision.channel.tenant_id != scope.tenant_id
    ):
        raise ScopeViolation(prepared.ma_session_id, "native recorder has no authorized session")
    return ObservationBilled(
        record=cast(ObservationRecorder, prepared._record),  # pyright: ignore[reportPrivateUsage]
    )


def _turn_port_kwargs(
    deps: TurnDeps,
    admission: Admission,
    session_id: str,
    *,
    tenant_id: uuid.UUID,
    provider_backend: ManagedAgents | None = None,
    provider_session: ResourceRef | None = None,
    provider_runtime: TurnRuntime | None = None,
    provider_scope: Scope | None = None,
) -> _TurnPortKwargs:
    """Derive a real tenant scope from the existing admitted operation."""
    scope = admitted_session_scope(
        admission, tenant_id=tenant_id, session_id=session_id, prepared=provider_scope
    )
    profile = (
        admission.backend_revision.profile
        if admission.backend_revision is not None
        else "anthropic.managed_agents"
    )
    result: _TurnPortKwargs = {"scope": scope}
    if profile != "anthropic.managed_agents":
        result["profile"] = profile
    if provider_backend is not None:
        result["backend"] = provider_backend
    elif deps.backend is not None:
        if deps.backend_session_ref is None:
            raise ScopeViolation(session_id, "an injected backend requires a session ref resolver")
        result["backend"] = deps.backend
        result["session_ref"] = deps.backend_session_ref(session_id, scope)
    if provider_session is not None:
        result["session_ref"] = provider_session
    injected = result.get("backend")
    if injected is not None and injected.capabilities().profile_id != profile:
        raise ScopeViolation(session_id, "injected backend differs from the admitted profile")
    if profile != "anthropic.managed_agents":
        native = result.get("session_ref")
        if native is None:
            raise ScopeViolation(session_id, "provider turn has no authorized native binding")
        result["backend_request"] = TurnBackendRequest(
            profile=profile,
            client=deps.anthropic,
            scope=scope,
            session_id=session_id,
            deps=deps,
            config=admission.backend_revision,
            session=native,
            runtime=provider_runtime or deps.turn_runtimes.get(profile),
        )
    return result


def turn_output_runtime(
    deps: TurnDeps,
    admission: Admission,
    session_id: str,
    prepared: PreparedTurn,
    *,
    tenant_id: uuid.UUID,
) -> OutputRuntime | None:
    """The finished turn's outputs on its own provider, or None when it has none."""
    try:
        kwargs = _turn_port_kwargs(
            deps,
            admission,
            session_id,
            tenant_id=tenant_id,
            provider_backend=prepared.backend,
            provider_session=prepared.session_ref,
            provider_runtime=prepared.runtime,
            provider_scope=prepared._scope,  # pyright: ignore[reportPrivateUsage]
        )
        scope = kwargs.get("scope")
        if scope is None:
            return None
        if "profile" not in kwargs:
            return AnthropicOutputRuntime(deps.anthropic, session_id, scope=scope)
        backend = kwargs.get("backend")
        session = kwargs.get("session_ref")
        request = kwargs.get("backend_request")
        if backend is None and request is not None:
            bound = turn_backend(request)
            backend, session = bound.backend, bound.session
        if backend is None or session is None:
            return None
        return ArtifactOutputRuntime(backend.artifacts, session, scope=scope)
    except (UnsupportedCapability, ScopeViolation):
        log.info("output_delivery.no_runtime", session_id=session_id)
        return None


log = structlog.get_logger(__name__)


async def _settle(deps: TurnDeps, *, session_id: str, scope: Scope, record: UsageRecorder) -> None:
    """Debit model calls on `session_id` that no live stream metered.

    Runs once the turn is over -- after its answer or failure was rendered --
    so it never delays the user's message or spends the turn's ceiling.
    `settle_session` is bounded by its own page count and budget.

    Named boundary: a failed settle must not fail the user's turn. Recording
    is idempotent, so the next settle on the session retries whatever this one
    could not write.
    """
    try:
        await settle_session(
            deps.anthropic,
            deps.sessionmaker,
            session_id,
            scope=scope,
            record=record,
            deadline=time.monotonic() + SETTLE_BUDGET_S,
            streamed=True,
        )
    except _anthropic.NotFoundError:
        # A deleted session: its events can no longer be listed.
        log.info("billing.settle_skipped", managed_session_id=session_id)
    except (_anthropic.APIError, SQLAlchemyError) as error:
        log.exception(
            "billing.settle_failed",
            managed_session_id=session_id,
            causes=backend_refusal_causes(error),
        )


__all__ = ["RunOutcome", "run_prepared_turn"]


@dataclass(frozen=True)
class RunOutcome:
    """The final `TurnState` plus the session/mapping ids the FINAL attempt
    ran against -- needed because the adapter still owns the watermark
    write, which must target the post-recovery mapping_id.

    `continuity` is what the adapter should say happened to the session. It is
    the bound `PreparedTurn`'s outcome unless recovery recreated the session
    mid-call, in which case it is that outcome restated as
    `replaced_after_loss`: the workspace was lost rather than deliberately
    replaced, and the copy must not claim the work came across. Its
    `transfer_kind` then says how much of the old session could be rescued --
    `transcript` when its event log was still readable, `history` when it was
    not -- and `user_prefix` / `system_blocks` are what the replacement was
    actually told, not what the overtaken bind had decided. `loss_told`: the
    replacement was sent that framing (or an earlier turn's, when adopted).

    `refusal` is what withheld the finished answer: the last check before it leaves did not
    pass. `state` then holds no content and `outputs` is None, so no reader can deliver any.
    `admission` is the one the final attempt ran under.
    """

    state: TurnState
    ma_session_id: str
    mapping_id: uuid.UUID | None
    recovered: bool
    continuity: ContinuityOutcome = ContinuityOutcome()
    loss_told: bool = False
    # Where this turn's output files live; None when its provider has none to
    # deliver or the turn never reached a provider.
    outputs: OutputRuntime | None = None
    refusal: Exception | None = None
    admission: Admission | None = None

    @property
    def termination(self) -> TerminationReason:
        """How the final attempt ended; the driver sets it on every exit."""
        return self.state.termination or termination_reason(self.state.error)


# MA's rejection when events.send targets a session it has terminated. The id
# is well-formed and the session exists — it is simply closed to new events, so
# this is a 400 rather than the 404 a deleted session gives.
_ARCHIVED_SESSION_MARKER = "cannot send events to archived session"


@dataclass
class _DeferredFailureLifecycle:
    """First-attempt wrapper that holds the terminal-failure hook until we know
    whether recovery will run.

    A dead-session 400 is recoverable and heals in about three seconds, but the
    Discord adapter renders its red error embed from ``on_terminal_failure``
    (despite the protocol calling that hook bookkeeping-only), so the user sees
    a scary ``upstream: Error code: 400`` that is retracted a moment later. The
    adopted message ref means the error does not *persist*; holding the call is
    what stops it being *shown*. Replayed verbatim when we do not recover, so a
    genuinely failed turn is unaffected.
    """

    inner: TurnLifecycle
    _held: tuple[TurnState, Exception] | None = None
    authorize_final: Callable[[], Awaitable[None]] | None = None
    last_check: LastCheck = field(default_factory=LastCheck)
    #: What withheld the turn's answer: the one decision `outcome` and the caller read.
    refusal: Exception | None = None
    #: A finished answer's last check ended without a yes, whatever it was asking: what
    #: delivers through the lifecycle posts nothing, its files included.
    unconfirmed: bool = False

    def outcome(self, state: TurnState) -> TurnState:
        """`state` as the turn's caller may have it: without the answer that was withheld."""
        if self.refusal is None:
            return state
        return replace(
            state,
            content=[],
            termination=state.termination
            if state.error is not None
            else termination_reason(self.refusal),
        )

    async def on_acknowledgment(self, phase: Acknowledgment) -> None:
        await acknowledge(self.inner, phase)

    async def on_render(self, state: TurnState) -> None:
        if self.authorize_final is not None:
            # Watches keep their initial card until the final post. Streaming
            # renders would either poll Discord on every tick or deliver stale
            # authorization after access was revoked.
            return
        await self.inner.on_render(state)

    async def _may_finish(self, *, failed: bool) -> bool:
        if self.authorize_final is None:
            return True
        try:
            await ask_until_decided(self.authorize_final)
        except Exception as err:
            self.unconfirmed = not failed
            if withholds_answer(asking=self.last_check.asking, failed=failed):
                self.refusal = err
            await self._output_refused(err)
            return False
        return True

    async def _output_refused(self, err: Exception) -> None:
        log.warning("turn.final_output_refused", error_type=type(err).__name__)
        cleanup = getattr(self.inner, "on_output_refused", None)
        if cleanup is not None:
            await cast(Callable[[], Awaitable[None]], cleanup)()

    async def on_terminal_success(self, state: TurnState) -> None:
        if await self._may_finish(failed=False):
            try:
                await self.inner.on_terminal_success(state)
            except Exception as err:
                if self.authorize_final is None or isinstance(err, AdmissionDenied):
                    raise
                await self._output_refused(err)

    async def on_terminal_failure(self, state: TurnState, err: Exception) -> None:
        self._held = (state, err)

    def discard_held_failure(self) -> None:
        self._held = None

    async def on_sse_event(self, event: RawMessageStreamEvent) -> None:
        await self.inner.on_sse_event(event)

    async def on_provider_event(self, event: Event) -> None:
        hook = getattr(self.inner, "on_provider_event", None)
        if hook is not None:
            await cast(Callable[[Event], Awaitable[None]], hook)(event)

    async def on_reconnect(self, reason: ReconnectReason) -> None:
        await self.inner.on_reconnect(reason)

    async def on_rate_limited(self, until: datetime | None) -> None:
        await self.inner.on_rate_limited(until)

    async def on_interrupt_sent(self, source: InterruptSource) -> None:
        await self.inner.on_interrupt_sent(source)

    async def flush_held_failure(self, termination: TerminationReason | None = None) -> None:
        """Replay the withheld failure. Call on every path that does not recover.

        `termination` restates how the turn ended when the caller learned more
        than the attempt did (the user stopped it before recovery ran).
        """
        if self._held is None:
            return
        state, err = self._held
        self._held = None
        if termination is not None:
            state = replace(state, termination=termination)
        if await self._may_finish(failed=True):
            try:
                await self.inner.on_terminal_failure(state, err)
            except Exception as delivery_error:
                if self.authorize_final is None or isinstance(delivery_error, AdmissionDenied):
                    raise
                await self._output_refused(delivery_error)


async def _mirror_cancel(cancel: asyncio.Event, fresh_cancel: asyncio.Event) -> None:
    """Forward a LATE cancel on the ORIGINAL event into `fresh_cancel` for the
    duration of the recovery turn.

    The adapters' recovery lifecycles rebind their cancel affordance to
    `fresh_cancel`: Discord's new `CancelView` lands with the recovery
    lifecycle's next flush, while the Slack adapter re-registers the adopted
    card's entry eagerly, at construction -- a click on the ORIGINAL
    affordance in the window between `fresh_cancel` being created and
    whichever rebind lands would otherwise set an event nothing is watching.
    This task closes that window (and also covers any future adapter that
    forgets to rebind).
    """
    await cancel.wait()
    fresh_cancel.set()


def _is_dead_session(state: TurnState) -> bool:
    """Return True if state.error signals a gone or closed MA session.

    Two distinct signatures, both meaning "this session can never accept
    another event, so recreate rather than surfacing a dead end":

    - **404** from events.send: the session existed but is gone (deleted /
      expired / GC'd).
    - **400 whose message is `Cannot send events to archived session`**: MA
      terminated the session (e.g. a turn hit a terminal model error) and
      closed it to further events.

    Every OTHER 400 still surfaces as a normal turn error. That distinction is
    the point: a bare 400 means a malformed session id, which is not reachable
    with well-formed stored ids and must not trigger a recreate. Matching on
    the message rather than the status alone keeps that case excluded.

    The 400 limb is why this function exists in its current shape. Without it a
    single terminal error bricked the thread PERMANENTLY: MA terminated the
    session, the mapping row still pointed at it, and every later message in
    that thread 400'd here forever with zero tokens billed and no path back.
    Observed on a staging thread (2026-08-07), where an oversized image ended
    the session and the next "hello" — and every message after it — failed.

    Note this deliberately does NOT fire on the terminating turn itself (whose
    error is `session terminated by MA`, carrying no APIStatusError cause).
    That turn really did fail, and re-running it against a fresh session would
    just replay whatever killed it. Recovery instead happens on the NEXT
    message, which is the first to see the archived-session 400 — so the thread
    heals on its own without retrying poison.

    A `kind == "ceiling"` error must NEVER recover here either -- it is
    excluded by construction (this function only ever returns True for
    `kind == "upstream"`), and that exclusion is what stops a 45-minute
    wall-clock timeout from being re-run as a second 45-minute turn.
    """
    err = state.error
    if err is None or err.kind != "upstream":
        return False
    cause = err.cause
    if not isinstance(cause, _anthropic.APIStatusError):
        return False
    if cause.status_code == 404:
        return True
    return cause.status_code == 400 and _ARCHIVED_SESSION_MARKER in str(cause).lower()


async def _replay_previous_session(
    io: TurnIO, *, session_id: str, from_agent_name: str, legacy_io: TurnIO | None = None
) -> str | None:
    """The lost session's conversation as a quoted block, or None.

    Reading it is the difference between a successor that knows what the task
    was and one that only sees whatever the platform thread happens to show.
    Which of the two a given loss gets is decided by MA: an ARCHIVED session's
    event log stays fully listable (capability matrix P9.d), a DELETED one's
    is gone with it (P9.e), and both reach this function as the same dead
    signature.

    A session created before the deployment moved Anthropic workspaces is a
    404 to the current key; `legacy_io` reads it from the previous workspace.

    A failure here is not a failed turn: this whole path exists to heal a
    thread that is already broken, so an unreadable log degrades to the
    history rung rather than surfacing.
    """
    try:
        events = await with_legacy_fallback(io, legacy_io, lambda port: port.replay())
    except (_anthropic.APIError, TurnError) as err:
        log.info(
            "turn.recovery_transcript_unavailable",
            session_id=session_id,
            error=str(err)[:200],
            causes=backend_refusal_causes(err),
        )
        return None
    turns = select_recent_turns(events)
    if not turns:
        return None
    return render_previous_session(turns, from_agent_name=from_agent_name)


def _unattended_entry(
    origin: TurnContext,
    *,
    watch_row: TaskContinuationRow | None,
    job_row: TaskContinuationRow | None,
) -> UnattendedEntryPoint:
    """The entry point an unattended provider turn runs under, whose policy sets its built-ins."""
    if job_row is not None:
        return "wake"
    return "watch" if watch_row is not None else unattended_entry_point(origin)


def _mounted_connectors(prepared: PreparedTurn) -> frozenset[str] | None:
    """The agent's connectors this reply mounts under Daimon's sign-in, by name; None on
    Claude, which mounts them all. Read off the mount itself (`relayed_connectors`, the
    harness's `TurnTools.relayed`), so the connector switch decides both alike."""
    from daimon.core.turn.selfhosted_host import SelfHostedHostRuntime

    if isinstance(prepared.runtime, SelfHostedHostRuntime):
        return prepared.runtime.relayed
    revision = prepared.admission.backend_revision
    if revision is None or revision.backend == DEFAULT_BACKEND:
        return None
    native = prepared._native_spec  # pyright: ignore[reportPrivateUsage]
    servers = native.mcp_servers if native is not None else None
    return frozenset(server.name for server in servers or ())


def _web_search_sources(prepared: PreparedTurn, *, unattended: bool, builtins: bool) -> str:
    """The sources rule when this turn's provider tools include web search.

    `builtins`: an unattended turn's entry point keeps built-ins on (`_unattended_entry`).
    """
    from daimon.core.turn.selfhosted_host import SelfHostedHostRuntime

    native = prepared._native_spec  # pyright: ignore[reportPrivateUsage]
    wanted = claude_searches(
        [tool.model_dump(mode="json") for tool in prepared.admission.agent.tools],
        prepared.admission.toolset,
    )
    if isinstance(prepared.runtime, SelfHostedHostRuntime):
        # What the reply's request carries, not what the agent's tools alone say; an agent
        # that wants search and gets none is told why.
        if not wanted:
            return ""
        if not prepared.runtime.web_search:
            return search_off_block("model")
        if not selfhosted_searches(asked=True, unattended=unattended, builtins=builtins):
            return search_off_block("unattended")
        return sources_block()
    return sources_prefix(on=native_searches(native) if native is not None else wanted)


async def _connections(
    deps: TurnDeps,
    admission: Admission,
    *,
    origin_id: uuid.UUID | None,
    tenant_id: uuid.UUID,
    platform: str,
    attended: bool,
    recheck: Callable[[], Awaitable[None]],
) -> tuple[str, AskNamed | None]:
    """What this message is told of the connections the agent can use (`connections_line`), and
    how to ask some of them about it. Nothing for a turn whose caller registered no record: a
    routine, a workflow step and an agent chat say it in the message they send. What cannot be
    read costs the turn this line, never the turn."""
    # Deferred: the connection rules import the turn's own machinery.
    from daimon.core.connections.agent_use import owner_turn, turn_on_record
    from daimon.core.connections.turn_line import connections_line
    from daimon.core.routine_place import live_routine_place

    settings, ask = deps.settings, deps.named_context
    if origin_id is None or settings is None:
        return "", None
    human = admission.grant is not None and admission.grant.human_invocation
    private = dm_private_run.get()
    try:
        async with deps.sessionmaker() as session:
            if private:
                relay = admission.dm_routine_relay
                if relay is None or relay.routine_id is None:
                    return "", None
                place = await live_routine_place(
                    session, settings, tenant_id=tenant_id, routine_id=relay.routine_id,
                    execution_id=relay.execution, platform=platform,
                    held=admission.hold and admission.hold.channel_id,
                    started_private=private,
                )  # fmt: skip
                if not place.known or not place.private_job:
                    return "", None
                turn = await owner_turn(session, place, admission.agent.id)
            else:
                found = await turn_on_record(
                    session,
                    origin_id=origin_id,
                    tenant_id=tenant_id,
                    platform=platform,
                    held=admission.hold and admission.hold.channel_id,
                    now=datetime.now(UTC),
                    shared=admission.shared_owner is not None,
                    starts=(human, attended),
                )
                if found is None:
                    return "", None
                turn = found[1]
    except Exception:  # named boundary: the message goes out without the line
        log.warning("connection.line_read_failed", exc_info=True)
        return "", None

    async def asked(*, thread_scope: str, prompt: str) -> str:
        assert ask is not None, "passed only with it"
        try:
            await recheck()
            # Only what was a server of this agent, which was asked before each message then.
            async with deps.sessionmaker() as session:
                moved = await connection_moves.list_moves(
                    session, tenant_id=tenant_id, agent_id=turn.agent_id
                )
            had = {row.connection_id for row in moved if row.entry and not row.undone_at}
            return await ask(
                turn,
                deps.tool_safety,
                connections=had - {None},
                thread_scope=thread_scope,
                prompt=prompt,
            )
        # Boundary, as in `mcp_context`: a read that fails costs the turn its context only.
        except Exception as err:
            log.warning("mcp_context.failed", server=None, error=type(err).__name__)
            return ""

    line = await connections_line(deps.sessionmaker, settings, turn, private=private)
    return line, None if ask is None or private else asked


def _install_audience_gate(
    deps: TurnDeps,
    *,
    tenant_id: uuid.UUID,
    platform: str,
    admission: Admission,
    lifecycle: TurnLifecycle,
    prior: OutputAuthorization | None,
    space_binding: str | None = None,
) -> OutputAuthorization | None:
    """The output guard of a turn: its earlier latch (a watch's, a DM's) and the audience check.

    Installs the audience latch on the lifecycle and returns the combined guard. With no
    audience check to make (a platform without `audience_hold`, or a turn with no room) it
    returns None and changes nothing.
    """

    async def current_space() -> str | None:
        from daimon.core.turn.prepare import room_space_for_turn

        return await room_space_for_turn(
            deps, admission, tenant_id=tenant_id, platform=platform, now=lambda: datetime.now(UTC)
        )

    check = audience_output_check(
        deps.sessionmaker,
        tenant_id=tenant_id,
        platform=platform,
        channel_id=None if admission.private_dm_id else admission.origin_channel_id,
        thread_id=admission.origin_thread_id,
        hold=admission.hold,
        agent=admission.agent.name,
        mode=admission.audience_mode,
        space_binding=space_binding,
        space_check=current_space if space_binding is not None else None,
    )
    if check is None:
        return None
    latch = OutputAuthorization(check)

    async def both() -> None:
        if prior is not None:
            await prior.check()
        await latch.check()

    # The latch goes on the lifecycle apart from a watch's or direct message's own: a detached
    # file sweep skips a turn that has the second, never one that has only this.
    install = getattr(lifecycle, "set_audience_latch", None)
    if install is not None:
        cast(Callable[[OutputAuthorization], None], install)(latch)
    # Each of the two keeps its own refusals; a watch's asks an undecided one again.
    return OutputAuthorization(
        both,
        asks_again_when_undecided=prior is not None and prior.asks_again_when_undecided,
    )


def _with_prefix(prefix: str, message: str) -> str:
    """The user message actually sent, with the successor's framing in front.

    One newline, and only when there is a prefix: an ordinary turn must send
    exactly the bytes it always did.
    """
    return f"{prefix}\n{message}" if prefix else message


def _frame_user_message(
    *,
    prefix: str,
    message: str,
    context: str,
    origin: TurnContext,
) -> str:
    """Assemble the user-turn text with origin framing in its designated position.

    Chat reply contracts sit at the attention tail (after the user query) so
    style and register guidance stays anchored immediately before generation.
    Non-chat origins (routine, handoff, relay, helper) keep leading framing.
    """
    if origin == "chat":
        framed = _with_prefix(prefix, message)
        tail = context.strip()
        if not tail:
            return framed
        return f"{framed}\n\n{tail}" if framed else tail
    return _with_prefix(context + prefix, message)


@dataclass(frozen=True, slots=True)
class _Replacement:
    """The session a recovering turn moves onto after its own died."""

    ma_session_id: str
    mapping_id: uuid.UUID
    model_id: str
    transfer_kind: TransferKind | None
    previous_session: str | None
    adopted: bool
    """True when another turn had already replaced the dead session."""
    clean_start: bool = False
    """True when the dead session's known Space no longer fits the room."""
    admission: Admission | None = None
    """The admission as decided again for the replacement (`reauthorize`)."""
    skill_notice: str | None = None
    """The block naming the skills it loads instead (`CreatedSession.skill_notice`)."""
    snapshot: SessionSnapshot | None = None
    """The adopted mapping's configuration or the newly created session's snapshot."""

    def can_carry_read_stamp(self, *, superseded: bool, sent: list[bool] | None) -> bool:
        """Only a reauthorized adoption before any possible delivery can carry the mention."""
        return (
            superseded
            and self.adopted
            and self.admission is not None
            and sent is not None
            and not sent
        )


_ORPHAN_ARCHIVE_TIMEOUT_S = 5.0
"""How long a rolled-back recovery waits to archive the session it created.
Short: the caller is usually unwinding a ceiling or a cancel."""


async def _archive_orphaned_session(
    anthropic: _anthropic.AsyncAnthropic,
    *,
    session_id: str,
    io: TurnIO | None = None,
    scope: Scope | None = None,
    archive: Callable[[], Coroutine[object, object, object]] | None = None,
) -> None:
    """Best-effort archive of an upstream session no mapping row names.

    Shielded from caller cancellation so it can wait for the request up to a
    fixed deadline. If that deadline expires, the request continues in the
    background and its result is logged when it finishes. A failure is
    swallowed: the error being unwound is the one the caller must see. A
    profile with no native archive (Gemini inline reuse) has nothing to clean
    up, so its refusal is a skip, never a failure.
    """
    archive_task = asyncio.create_task(
        archive()
        if archive is not None
        else (io or turn_io(anthropic, session_id, scope=scope)).archive(),
        name="turn.orphan_session_archive",
    )
    deadline = asyncio.get_running_loop().time() + _ORPHAN_ARCHIVE_TIMEOUT_S

    def log_late_result(task: asyncio.Task[object]) -> None:
        if task.cancelled():
            return
        err = task.exception()
        if _no_archive(err):
            log.info("turn.recovery_orphan_archive_skipped", session_id=session_id)
        elif err is not None:
            log.warning(
                "turn.recovery_orphan_archive_failed",
                session_id=session_id,
                error=str(err)[:200],
            )
        else:
            log.info("turn.recovery_orphan_archived", session_id=session_id)

    try:
        while True:
            remaining_s = deadline - asyncio.get_running_loop().time()
            try:
                done, _ = await asyncio.wait((archive_task,), timeout=max(remaining_s, 0))
            except asyncio.CancelledError:
                # Keep the original unwind error authoritative, and keep
                # waiting for the archive until the fixed deadline.
                continue
            if not done:
                archive_task.add_done_callback(log_late_result)
                log.warning(
                    "turn.recovery_orphan_archive_failed",
                    session_id=session_id,
                    error="archive wait timed out",
                )
                return
            if archive_task.cancelled():
                log.warning(
                    "turn.recovery_orphan_archive_failed",
                    session_id=session_id,
                    error="archive request cancelled",
                )
                return
            archive_task.result()
            log.info("turn.recovery_orphan_archived", session_id=session_id)
            return
    except Exception as err:
        if _no_archive(err):
            log.info("turn.recovery_orphan_archive_skipped", session_id=session_id)
            return
        log.warning(
            "turn.recovery_orphan_archive_failed",
            session_id=session_id,
            error=str(err)[:200],
        )


def _no_archive(err: BaseException | None) -> bool:
    return isinstance(err, UnsupportedCapability) and "session_archive" in err.missing


class _DecideInRoom(Protocol):
    """`reauthorize_in_room`, or a test's wrapper that waits around the whole of it."""

    async def __call__(
        self,
        deps: TurnDeps,
        admission: Admission,
        *,
        tenant_id: uuid.UUID,
        platform: str,
        now: Callable[[], datetime],
    ) -> tuple[Admission, str | None]: ...


async def _replace_dead_session(
    deps: TurnDeps,
    prepared: PreparedTurn,
    *,
    tenant_id: uuid.UUID,
    platform: str,
    thread_id: str,
    dead_session_id: str,
    dead_mapping_id: uuid.UUID,
    marker: TurnMarker | None = None,
    decide_in_room: _DecideInRoom = reauthorize_in_room,
) -> _Replacement:
    async def attempt():
        async with deps.preparation_gate.hold(), pool_headroom(deps.sessionmaker, preparation=True):
            return await _replace_dead_session_locked(
                deps,
                prepared,
                tenant_id=tenant_id,
                platform=platform,
                thread_id=thread_id,
                dead_session_id=dead_session_id,
                dead_mapping_id=dead_mapping_id,
                marker=marker,
                decide_in_room=decide_in_room,
            )

    return await retry_fences(attempt)


async def _move_turn_marker(
    db: AsyncSession, marker: TurnMarker | None, *, from_id: uuid.UUID, to_id: uuid.UUID
) -> None:
    """Move the turn's marker onto its replacement record, noted on the marker first.

    A turn can end between the commit and the recovery's return, and its caller releases
    what the marker notes. Releasing a move that rolled back changes nothing.
    """
    if marker is None:
        return
    marker.records.add(to_id)
    await transfer_active_turn(
        db, from_id=from_id, to_id=to_id, expected_message_id=marker.message_id
    )


def _origin_under(origin: TurnOriginRow, admission: Admission) -> TurnOriginRow:
    """The turn's origin as its controls name it under `admission`: who asks and the room, as
    decided again for a recovery. Only ever held more tightly than when the turn began."""
    return origin.model_copy(
        update={
            "sender_foreign": origin.sender_foreign
            or (admission.hold is not None and admission.hold.client),
            "shared_channel": origin.shared_channel or admission.shared_channel,
        }
    )


def _in_flight_origin(
    prepared: PreparedTurn, dead: SessionSnapshot | None, space: str | None
) -> Origin:
    """The origin of a dead session whose row names no responder: the turn it was running."""
    return Origin(
        agent=prepared.admission.agent.id,
        space=space,
        hold=hold_record(dead.mcp_hold) if dead is not None else None,
    )


async def _replace_dead_session_locked(
    deps: TurnDeps,
    prepared: PreparedTurn,
    *,
    tenant_id: uuid.UUID,
    platform: str,
    thread_id: str,
    dead_session_id: str,
    dead_mapping_id: uuid.UUID,
    marker: TurnMarker | None = None,
    decide_in_room: _DecideInRoom = reauthorize_in_room,
) -> _Replacement:
    """Mark the dead mapping dead and move onto one live replacement.

    `marker` is the turn's own in-flight marker, when its
    adapter wrote one: it moves onto the replacement in the same locked
    transaction (`_move_turn_marker`), before the replacement's turn is
    sent, so restart recovery watches the session that is actually running.

    Runs under the same per-(tenant, platform, thread, account) advisory lock
    as `prepare_session_for_turn`. Two turns can be running on one mapping
    (a Discord wizard submit does not queue behind a mention), and both see
    the session die. Without the lock each marked the row dead and created
    its own replacement, leaving two live rows for one thread; a bind landing
    between the mark and the create did the same. Under the lock the second
    recovery finds the first one's replacement live and adopts it, and a bind
    sees either the old row or the replacement, never neither.
    """
    # A recovery can run long after admission: decide the turn again on the
    # current policy before its successor is created or adopted, and stamp any
    # seal added since (`reauthorize`).
    admission = await reauthorize(deps, prepared.admission)
    session_account_id = prepared.session_account_id
    created: CreatedSession | None = None
    try:
        async with deps.sessionmaker() as db, db.begin():
            await lock_preparation(
                db,
                tenant_id=tenant_id,
                platform=platform,
                thread_id=thread_id,
                account_id=session_account_id,
            )
            dead_row = await get_thread_session_by_id(db, id=dead_mapping_id)
            dead_origin = await claude_session_origin(
                db, tenant_id=tenant_id, ma_session_id=dead_session_id
            )
            live = await get_live_thread_session(
                db,
                tenant_id=tenant_id,
                platform=platform,
                thread_id=thread_id,
                account_id=session_account_id,
            )
            if dead_row is not None and (
                dead_row.status == "retired"
                or (
                    dead_row.status == "superseded"
                    and (
                        live is None
                        or live.id == dead_mapping_id
                        or live.ma_agent_id != admission.agent.id
                    )
                )
            ):
                raise SessionRetired("This conversation moved. Continue in the new one.")

            if live is not None and live.id != dead_mapping_id:
                # Another turn's replacement: decide again before adopting it. The turn's hold
                # and seals, the Spaces switch and the room's Space are decided from one
                # snapshot at one evaluation time, taken after the preparation lock and the
                # wait for room facts. A membership lookup can still run inside or after it,
                # and a change committed after the snapshot is not seen here. A hold or a seal
                # is then caught before sending (`decide_before_send`). A changed Space stops
                # this turn's posts at the output check (`audience_output_check`), when the
                # replacement records its Space, and the next turn's preparation replaces the
                # conversation.
                # A pin raises `AdmissionDenied`; a seal added since refuses this turn,
                # and so does a replacement that preparation would not run it on: one in
                # another Space, one that holds a memory store or was made for another
                # memory scope, credential hold or billing channel, or any for a relay
                # agent's channel turn. Preparation alone decides these, so the next turn
                # goes through it.
                current, current_space = await decide_in_room(
                    deps,
                    admission,
                    tenant_id=tenant_id,
                    platform=platform,
                    now=lambda: datetime.now(UTC),
                )
                snapshot = live.effective_config
                dead_snapshot = dead_row.effective_config if dead_row is not None else None
                recorded_space = (
                    dead_snapshot.space_binding
                    if dead_snapshot is not None
                    else prepared.space_binding
                )
                live_space = snapshot.space_binding if snapshot is not None else None
                if space_binding_changed(live_space, current_space) or (
                    live_space is None and space_binding_changed(recorded_space, current_space)
                ):
                    raise SessionBusyError(
                        pending_reasons=("space_binding",),
                        retry_after=datetime.now(UTC) + timedelta(seconds=1),
                    )
                adopted_origin = (
                    dead_origin or _in_flight_origin(prepared, dead_snapshot, recorded_space)
                    if dead_row is not None and dead_row.ma_session_id == dead_session_id
                    else None
                )
                clean_start = not may_carry(
                    adopted_origin,
                    origin_now(current, live_space if live_space is not None else current_space),
                )
                scope = memory_scope(current.hold)
                # A shared thread's session mounts no caller credential, so no hold.
                hold = hold_key(credential_hold(current))
                pending: tuple[str, ...] | None = None
                if current.origin_seal_ids != admission.origin_seal_ids:
                    pending = ("seal",)
                elif not adoptable(snapshot, scope=scope, hold=hold):
                    only_hold = snapshot is not None and adoptable(
                        snapshot, scope=scope, hold=snapshot.mcp_hold
                    )
                    pending = ("credential_hold",) if only_hold else ("seal",)
                elif live.budget_channel_id not in ("", current.budget_channel_id):
                    pending = ("budget_channel",)
                elif current.relay_scoped and current.hold is not None:
                    # Preparation starts every such turn fresh (`relay_fresh`).
                    pending = ()
                if pending is not None:
                    raise SessionBusyError(
                        pending_reasons=pending,
                        retry_after=datetime.now(UTC) + timedelta(seconds=1),
                    )
                if live.ma_agent_id is not None and live.ma_agent_id != current.agent.id:
                    raise SessionRetired(
                        "This conversation moved to another agent. Continue there."
                    )
                admission = current
                # The seal is stamped first. The marker moves in this transaction, which
                # cannot commit before the stamp returns in either order.
                await stamp_session_seal(
                    deps,
                    live.ma_session_id,
                    admission,
                    tenant_id=tenant_id,
                    now=lambda: datetime.now(UTC),
                )
                await _move_turn_marker(db, marker, from_id=dead_mapping_id, to_id=live.id)
                return _Replacement(
                    ma_session_id=live.ma_session_id,
                    mapping_id=live.id,
                    model_id=(
                        snapshot.pricing_id
                        if snapshot is not None
                        else model_choice_id(admission.agent.model)
                    ),
                    transfer_kind=live.transfer_kind or "history",
                    previous_session=None,
                    adopted=True,
                    clean_start=clean_start,
                    snapshot=snapshot,
                    admission=admission,
                )

            # Whose conversation it was, for the quoted block's `from` attribute:
            # the snapshot the dead session actually froze, or the responder
            # resolved for this turn on a row written before snapshots existed.
            dead_snapshot = dead_row.effective_config if dead_row is not None else None
            recorded_space = (
                dead_snapshot.space_binding if dead_snapshot is not None else prepared.space_binding
            )
            # Decided again after the lock wait, as an adoption is: what may be replayed, and
            # the credential and record of the successor, all follow this one admission. A
            # hold that changed while waiting starts clean under the new hold; a seal added
            # meanwhile is stamped on the successor; a pin raises `AdmissionDenied`.
            admission, current_space = await decide_in_room(
                deps,
                admission,
                tenant_id=tenant_id,
                platform=platform,
                now=lambda: datetime.now(UTC),
            )
            label = resolve_space_label(
                dead_origin.space if dead_origin is not None else recorded_space, current_space
            )
            # This turn already sent to the dead session as prepared.admission.agent.
            # Older rows did not record that responder; the in-flight turn is evidence
            # for this recovery only. A recorded different responder still wins.
            recovery_origin = dead_origin or (
                _in_flight_origin(prepared, dead_snapshot, recorded_space)
                if dead_row is not None and dead_row.ma_session_id == dead_session_id
                else None
            )
            clean_start = not may_carry(recovery_origin, origin_now(admission, current_space))
            successor_space = label.value
            from_agent_name = (
                dead_snapshot.agent_name if dead_snapshot is not None else admission.agent.name
            )
            port_kwargs = _turn_port_kwargs(deps, admission, dead_session_id, tenant_id=tenant_id)
            # The previous workspace is read only for a session this client binds
            # itself: never through an injected backend or another provider's.
            legacy_io = (
                turn_io(deps.legacy_anthropic, dead_session_id, **port_kwargs)
                if deps.legacy_anthropic is not None
                and "backend" not in port_kwargs
                and "profile" not in port_kwargs
                else None
            )
            previous_session = (
                None
                if clean_start
                else await _replay_previous_session(
                    turn_io(deps.anthropic, dead_session_id, **port_kwargs),
                    session_id=dead_session_id,
                    from_agent_name=from_agent_name,
                    legacy_io=legacy_io,
                )
            )

            # What the successor actually inherited, recorded on its row as the
            # rung it came in on: `transcript` when the archived log read,
            # `history` when nothing of the old session was left to read.
            loss_transfer_kind: TransferKind | None = (
                None if clean_start else "transcript" if previous_session is not None else "history"
            )
            # The upstream session first, then its row IN this locked transaction:
            # a cancel or ceiling landing anywhere up to the commit rolls back the
            # dead-mark, the replacement row and the link together, instead of
            # leaving a live, unlinked replacement the next mention would continue
            # on without the lost-workspace framing.
            created = await create_ma_session(
                deps,
                admission,
                tenant_id=tenant_id,
                predecessor_session_id=None if clean_start else dead_session_id,
                platform=platform,
                space_binding=successor_space,
            )
            fresh = await insert_mapping(
                db,
                created,
                admission,
                tenant_id=tenant_id,
                platform=platform,
                thread_id=thread_id,
                session_account_id=session_account_id,
                predecessor_id=dead_mapping_id,
                transfer_kind=loss_transfer_kind,
            )

            # Close the chain from the other end. The dead row keeps
            # `status="dead"` -- it says how this session ended, which a supersede
            # would overwrite -- and gains only the pointer forward.
            await mark_dead(db, id=dead_mapping_id)
            await link_replacement(db, id=dead_mapping_id, replaced_by_id=fresh.mapping_id)
            await _move_turn_marker(db, marker, from_id=dead_mapping_id, to_id=fresh.mapping_id)
    except BaseException:
        # The locked transaction rolled back after the upstream session was
        # created (a ceiling, a cancel, a failed insert or commit). No row
        # names that session any more, so nothing else would ever archive it.
        if created is not None:
            try:
                await _archive_orphaned_session(
                    deps.anthropic,
                    session_id=created.ma_session_id,
                    io=turn_io(
                        deps.anthropic,
                        created.ma_session_id,
                        **_turn_port_kwargs(
                            deps, admission, created.ma_session_id, tenant_id=tenant_id
                        ),
                    ),
                )
            except Exception as cleanup_error:
                # Binding validation can fail before the archive task exists.
                # Preserve the recovery error while denying unauthorized I/O.
                log.warning(
                    "turn.recovery_orphan_archive_failed",
                    session_id=created.ma_session_id,
                    error=str(cleanup_error)[:200],
                )
        raise

    return _Replacement(
        ma_session_id=fresh.ma_session_id,
        mapping_id=fresh.mapping_id,
        model_id=fresh.snapshot.pricing_id,
        transfer_kind=loss_transfer_kind,
        previous_session=previous_session,
        adopted=False,
        clean_start=clean_start,
        snapshot=fresh.snapshot,
        admission=created.admission or admission,
        skill_notice=created.skill_notice,
    )


async def _with_handoff_summary(
    deps: TurnDeps,
    prepared: PreparedTurn,
    *,
    tenant_id: uuid.UUID,
    platform: str,
    thread_id: str,
    user_message: str,
    omitted: list[str] | None = None,
) -> tuple[str, tuple[str, str, str | None] | None]:
    """The person's message, after the summary a cross-provider hand-off left here.

    Taken once, for the agent the thread was handed to and the person who
    handed it: quoted and escaped in the user message (never system text),
    since another model wrote it. Also returns what was taken, so a turn that
    fails can put it back (`_restore_handoff_summary`).
    """
    from daimon.core.handoff_context import render_handoff_summary
    from daimon.core.stores.thread_agent_bindings import take_handoff_summary

    parent = getattr(prepared.admission, "origin_channel_id", None)
    if parent is None or prepared.admission.config.thread_binding_kind != "handoff":
        return user_message, None
    async with deps.sessionmaker.begin() as db:
        taken = await take_handoff_summary(
            db,
            tenant_id=tenant_id,
            platform=platform,
            parent_channel_id=parent,
            thread_id=thread_id,
            responder_ma_agent_id=prepared.admission.agent.id,
            account_id=prepared.admission.account_id,
            space_binding=getattr(prepared, "space_binding", None),
            omitted=omitted,
        )
    if taken is None:
        return user_message, None
    if getattr(prepared.admission, "relay_scoped", False):
        # A relay turn is handed no summary: it is taken (so it is not kept) and dropped.
        log.info("turn.handoff_summary_dropped_for_relay", thread_id=thread_id)
        return user_message, None
    from_name, summary, _recorded_space = taken
    log.info("turn.handoff_summary_seeded", thread_id=thread_id, chars=len(summary))
    seeded = f"{render_handoff_summary(summary, from_agent_name=from_name)}\n\n{user_message}"
    return seeded, taken


async def _with_pending_carry_over(
    deps: TurnDeps, prepared: PreparedTurn, *, tenant_id: uuid.UUID
) -> tuple[PreparedTurn, bool]:
    """The turn with every replacement framing not yet sent, and whether one waits.

    The framing exists only on the turn that prepared the replacement: a retry reuses
    the session and prepares none, so it is kept in the database until the first send
    claims it (`SEND_CLAIM`), on every path. A later replacement takes over its
    predecessor's unsent framing, and a kept framing goes ahead of a turn's own.
    """
    continuity = prepared.continuity
    replaced = continuity.state in ("replaced", "replaced_after_loss")
    # Only a replacement's, or a new, session not yet sent to can hold one.
    if not replaced and prepared.watermark is not None:
        return prepared, False
    # A new session with loadable skills keeps its notice the same way (`skill_notice`).
    framed = replaced or (
        not prepared.reused
        and prepared.snapshot is not None
        and bool(prepared.snapshot.loadable_skills)
    )
    if not framed and not prepared.reused:
        return prepared, False
    session_id = prepared.ma_session_id
    now_origin = origin_now(prepared.admission, prepared.space_binding)
    try:
        async with deps.sessionmaker.begin() as db:
            held = continuity.predecessor_session_id if replaced else session_id
            kept = (
                await get_pending_carry_over(db, tenant_id=tenant_id, session_id=held)
                if held is not None
                else None
            )
            if (
                kept is not None
                and replaced
                and not may_carry(pending_carry_over_origin(kept), now_origin)
            ):
                if held is not None:
                    await delete_pending_carry_over(db, tenant_id=tenant_id, session_id=held)
                kept = None
            merged = continuity
            if kept is not None:
                # A replaced session's skill notice gives way to its replacement's own.
                prior = without_skill_notice(kept.user_prefix) if replaced else kept.user_prefix
                merged = replace(
                    continuity,
                    user_prefix="\n\n".join(
                        text for text in (prior, continuity.user_prefix) if text
                    ),
                    system_blocks=(*kept.system_blocks, *continuity.system_blocks),
                )
            waits = kept is not None or (
                framed and bool(merged.user_prefix or merged.system_blocks)
            )
            if replaced and kept is not None and held is not None:
                await delete_pending_carry_over(db, tenant_id=tenant_id, session_id=held)
            if framed and waits:
                await record_pending_carry_over(
                    db,
                    tenant_id=tenant_id,
                    session_id=session_id,
                    account_id=prepared.admission.account_id,
                    agent_id=prepared.admission.agent.id,
                    space_binding=prepared.space_binding,
                    credential_hold=now_origin.hold,
                    user_prefix=merged.user_prefix,
                    system_blocks=merged.system_blocks,
                )
    except SQLAlchemyError as error:  # a lost framing must never block the turn itself
        log.warning("turn.carry_over_keep_failed", error=type(error).__name__)
        return prepared, False
    if kept is not None:
        log.info("turn.carry_over_restored", session_id=session_id, from_session_id=held)
    return replace(prepared, continuity=merged), waits


def _claim_carry_over(
    deps: TurnDeps, session_id: str, user_prefix: str, *, tenant_id: uuid.UUID
) -> SendClaim:
    """Drop the kept framing as the first send claims it, so it is never sent twice.

    The send that finds the row already gone (another turn on the session claimed it
    first) goes without the framing. Only the first send claims: a later one is a
    retry or a recovery, which carries its own framing.
    """
    claimed: list[bool] = []

    async def take() -> bool:
        if claimed:
            return True
        async with deps.sessionmaker.begin() as db:
            held = await delete_pending_carry_over(db, tenant_id=tenant_id, session_id=session_id)
        claimed.append(True)
        return held

    return SendClaim(take=take, user_prefix=user_prefix)


async def _keep_recovery_notice(
    deps: TurnDeps,
    *,
    tenant_id: uuid.UUID,
    session_id: str,
    account_id: uuid.UUID | None,
    origin: Origin,
    notice: str,
) -> SendClaim | None:
    """Keep a recovery replacement's skill notice until its send claims it, as for a new session.

    The loss framing is not kept: it is told only by the recovery send, which keeps it when
    another turn claimed the notice first. None when the notice could not be kept, so the
    send goes unclaimed and the turn is not blocked.
    """
    try:
        async with deps.sessionmaker.begin() as db:
            await record_pending_carry_over(
                db,
                tenant_id=tenant_id,
                session_id=session_id,
                account_id=account_id,
                agent_id=origin.agent,
                space_binding=origin.space,
                credential_hold=origin.hold,
                user_prefix=notice,
                system_blocks=(),
            )
    except SQLAlchemyError as error:
        log.warning("turn.carry_over_keep_failed", error=type(error).__name__)
        return None
    claim = _claim_carry_over(deps, session_id, notice, tenant_id=tenant_id)
    return replace(claim, system_blocks=False)


async def _restore_handoff_summary(
    deps: TurnDeps,
    prepared: PreparedTurn,
    taken: tuple[str, str, str | None],
    *,
    tenant_id: uuid.UUID,
    platform: str,
    thread_id: str,
) -> None:
    """Put a taken summary back after its turn failed, so the next one still has it."""
    from daimon.core.stores.thread_agent_bindings import set_handoff_summary

    parent = getattr(prepared.admission, "origin_channel_id", None)
    if parent is None:
        return
    from_name, summary, recorded_space = taken
    try:
        async with deps.sessionmaker.begin() as db:
            await set_handoff_summary(
                db,
                tenant_id=tenant_id,
                platform=platform,
                parent_channel_id=parent,
                thread_id=thread_id,
                responder_ma_agent_id=prepared.admission.agent.id,
                account_id=prepared.admission.account_id,
                from_name=from_name,
                summary=summary,
                space_binding=recorded_space,
            )
    except Exception as error:  # a lost summary must never mask the turn's own outcome
        log.warning("turn.handoff_summary_restore_failed", error=type(error).__name__)


#: Sent for approved calls that ran in the session replaced by a clean start.
CALL_RESULTS_LEFT_OUT = (
    "The approved calls ran before this conversation started fresh, so their results were "
    "left out. Do not run them again unless the person asks."
)


def _call_results_left_out(
    results: Callable[[], Awaitable[str]],
) -> Callable[[], Awaitable[str]]:
    """The send prefix after a clean start: approved calls ran, but results stay behind."""

    async def prefix() -> str:
        return CALL_RESULTS_LEFT_OUT if await results() else ""

    return prefix


#: A queued notice older than this is about a failure the thread has moved past.
_NOTICE_TTL = timedelta(days=1)
#: Read here as a loss of this session; a process that does not know it shows the sentence.
OMITTED_SUMMARY_NOTICE = (
    "The hand-off summary was left out because this room's data access changed. "
    "Ask the person for what you need to continue."
)
#: Read here as the losses of a clean start, for the same reason.
CLEAN_START_NOTICE = (
    "This conversation started fresh. The earlier conversation, "
    "tool results, files, hand-off summary and carried context were left behind."
)
_LOSS_NOTICES = frozenset({OMITTED_SUMMARY_NOTICE, CLEAN_START_NOTICE})


async def _with_agent_notices(
    deps: TurnDeps,
    prepared: PreparedTurn,
    *,
    tenant_id: uuid.UUID,
    platform: str,
    thread_id: str,
    user_message: str,
    reseed_user_message: Callable[[], Awaitable[str]],
    now: datetime,
) -> tuple[str, Callable[[], Awaitable[str]], list[str]]:
    """The message and its recovery reseed after what Daimon has to tell the agent.

    Queued notices are failures of this agent's earlier turns in the thread; a
    GitHub key restart is this turn's own. Also returns the queued and restart
    notices, so a turn that never sent its message can queue them again.
    """
    try:
        async with deps.sessionmaker.begin() as db:
            taken = await take_agent_notices(
                db,
                tenant_id=tenant_id,
                platform=platform,
                thread_id=thread_id,
                agent_id=prepared.admission.agent.id,
                since=now - _NOTICE_TTL,
            )
            restarted = (
                prepared.continuity.state == "replaced"
                and prepared.mapping_id is not None
                and await is_github_key_restart(db, mapping_id=prepared.mapping_id)
            )
    except SQLAlchemyError as error:  # notices are advisory; never block the turn
        log.warning("turn.agent_notices_take_failed", error=type(error).__name__)
        taken, restarted = [], False
    notices = [text for text in taken if text not in _LOSS_NOTICES]
    if restarted:
        notices.append(GITHUB_KEY_RESTART_NOTICE)
        taken = [*taken, GITHUB_KEY_RESTART_NOTICE]
    if not _LOSS_NOTICES.isdisjoint(taken):
        from daimon.core.turn_origin import with_session_loss

        continuity = prepared.continuity
        if CLEAN_START_NOTICE in taken:
            told_as = "replaced" if continuity.state == "continued" else continuity.state
            continuity = replace(continuity, state=told_as, clean_start=True)
        state = continuity.session_state()
        omitted = ["hand-off summary"] if OMITTED_SUMMARY_NOTICE in taken else []
        user_message = with_session_loss(user_message, state, omitted)
        original_reseed = reseed_user_message

        async def reseed_with_loss() -> str:
            return with_session_loss(await original_reseed(), state, omitted)

        reseed_user_message = reseed_with_loss
    if not notices:
        return user_message, reseed_user_message, taken
    log.info("turn.agent_notices_sent", count=len(notices))
    block = render_agent_notices(notices)

    async def reseed() -> str:  # a recovered session is told too
        return f"{block}\n\n{await reseed_user_message()}"

    return f"{block}\n\n{user_message}", reseed, taken


def _untold_notices(
    taken: Sequence[str],
    *,
    omitted_summary: bool,
    crossings: Sequence[int],
    sent: bool,
    succeeded: int,
) -> list[str]:
    """What the next turn must still hear, each once. A loss counts as told only when the
    message that said so was accepted: `crossings` holds, for each move to a clean session,
    how many of the turn's `succeeded` sends came before it."""
    untold = [] if sent else [text for text in taken if text not in _LOSS_NOTICES]
    if (omitted_summary or OMITTED_SUMMARY_NOTICE in taken) and not succeeded:
        untold.append(OMITTED_SUMMARY_NOTICE)
    if crossings and succeeded <= crossings[-1]:
        untold.append(CLEAN_START_NOTICE)
    return untold


async def _queue_agent_notices(
    deps: TurnDeps,
    texts: Sequence[str],
    *,
    tenant_id: uuid.UUID,
    platform: str,
    thread_id: str,
    agent_id: str,
) -> None:
    """Keep notices for this agent's next turn in the thread."""
    if not texts:
        return
    try:
        async with deps.sessionmaker.begin() as db:
            await record_agent_notices(
                db,
                tenant_id=tenant_id,
                platform=platform,
                thread_id=thread_id,
                agent_id=agent_id,
                texts=texts,
            )
    except SQLAlchemyError as error:  # a lost notice must never mask the turn's own outcome
        log.warning("turn.agent_notices_queue_failed", error=type(error).__name__)


async def run_prepared_turn(
    deps: TurnDeps,
    prepared: PreparedTurn,
    *,
    tenant_id: uuid.UUID,
    platform: str,
    thread_id: str,
    external_user_id: str,
    user_message: str,
    lifecycle: TurnLifecycle,
    cancel: asyncio.Event,
    reseed_user_message: Callable[[], Awaitable[str]],
    recovery_lifecycle: Callable[[asyncio.Event], TurnLifecycle],
    origin: TurnContext = "chat",
    context_mention_ids: tuple[str, ...] = (),
    context_message_text: str | None = None,
    image_blocks: Sequence[BetaManagedAgentsImageBlockParam] | None = None,
    video_attachments: Sequence[VideoAttachment] = (),
    workspace_files: Sequence[WorkspaceFile] = (),
    render_interval_s: float = 2.0,
    deadline: datetime | None = None,
    now: Callable[[], datetime] = lambda: datetime.now(UTC),
    confirm_write: ConfirmationHook | None = None,
    room_write: RoomWriteHost | None = None,
    provider_action: ProviderActionHook | None = None,
    attended: bool | None = None,
    operation_key: str | None = None,
    marker: TurnMarker | None = None,
    before_send: Callable[[], Awaitable[None]] | None = None,
    before_start: Callable[[], None] | None = None,
    turn_card_intent_id: uuid.UUID | None = None,
    watch_row: TaskContinuationRow | None = None,
    job_row: TaskContinuationRow | None = None,
    request_text: str | None = None,
    request_attachments_text: str = "",
    request_ref: str | None = None,
    continues: TaskContinuationRow | None = None,
    steerable: bool = False,
    direct_mention_message_id: str | None = None,
    mention_check: Callable[[], bool] | None = None,
) -> RunOutcome:
    """Drive an admitted turn, including unattended wakes.

    Unattended Managed Agents sends re-gate the current session before each
    message and confirmation batch. Runtimes without a session read refuse
    unattended confirmations with a plain reason, including with safety off.
    `request_ref` is the platform's id for the person's message, kept with it
    when the agent is monitored. `continues` is the queued work this turn carries
    on: its answer is kept with the question that was open when it was queued.
    `steerable` lets an unattended turn whose caller offers messages to it (an agent
    chat's) take them, as a person's chat reply does. `before_start` is asked last before the
    message goes to the provider, and again when a lost session is replaced; what it raises
    ends the turn with nothing sent, and is raised to the caller.
    """
    # Imported here: `daimon.core.helpers` runs helper turns through this module.
    from daimon.core.helpers import serve_helpers

    # Imported here: it reads this package's turn state.
    from daimon.core.provider_turn_cost import LATE_TURN_COSTS

    observation = (
        prepared.admission.observation
        or current_outcome.get()
        or TurnObservation(deps.sessionmaker, tenant_id, platform, thread_id=thread_id)
    )
    # This turn may edit the thread's earlier footers.
    LATE_TURN_COSTS.release(tenant_id, platform, thread_id)
    clean_user_message = request_text if request_text is not None else user_message
    if request_attachments_text:
        clean_user_message = request_attachments_text + "\n" + clean_user_message
    prepared, carry_over_pending = await _with_pending_carry_over(
        deps, prepared, tenant_id=tenant_id
    )
    seeded: tuple[str, str, str | None] | None = None
    # Marked by the driver once the message is handed to the provider: a summary
    # goes back only if this turn never sent it (`_restore_handoff_summary`).
    sent: list[bool] = []
    send_succeeded: list[bool] = []
    taken_notices: list[str] = []
    omitted_summary: list[str] = []
    if origin in _CHAT_RENDERED_ORIGINS:
        user_message, seeded = await _with_handoff_summary(
            deps,
            prepared,
            tenant_id=tenant_id,
            platform=platform,
            thread_id=thread_id,
            user_message=user_message,
            omitted=omitted_summary,
        )
        if omitted_summary:
            from daimon.core.turn_origin import with_session_loss

            state = prepared.continuity.session_state()
            user_message = with_session_loss(user_message, state, omitted_summary)
            original_reseed = reseed_user_message

            async def reseed_with_loss() -> str:
                return with_session_loss(await original_reseed(), state, omitted_summary)

            reseed_user_message = reseed_with_loss
        user_message, reseed_user_message, taken_notices = await _with_agent_notices(
            deps,
            prepared,
            tenant_id=tenant_id,
            platform=platform,
            thread_id=thread_id,
            user_message=user_message,
            reseed_user_message=reseed_user_message,
            now=now(),
        )
    chat = origin in _CHAT_RENDERED_ORIGINS
    crossings = (
        [0]
        if chat and (prepared.continuity.clean_start or CLEAN_START_NOTICE in taken_notices)
        else []
    )
    kept = await _keep_question(
        deps,
        prepared,
        tenant_id=tenant_id,
        platform=platform,
        thread_id=thread_id,
        origin=origin,
        request_text=request_text,
        request_ref=request_ref,
    )
    kept_question = kept.turn_ref if kept is not None else None
    continued_from = None
    if kept is None and continues is not None:
        continued_from = await continued_question(
            deps.sessionmaker,
            deps.settings,
            tenant_id=tenant_id,
            agent_id=derive_agent_uuid(
                tenant_id=tenant_id, ma_agent_id=prepared.admission.agent.id
            ),
            platform=platform,
            conversation=thread_id,
            account_id=continues.requester_account_id,
            queued_at=continues.created_at,
        )
        kept_question = str(continues.id) if continued_from is not None else None
    observation.thread_id = thread_id
    observation.account_id = prepared.admission.account_id
    observation.agent_id = prepared.admission.agent.id
    observation.session_id = prepared.ma_session_id
    observation.origin = origin
    observation.eval_key = EvalKey.of(
        prepared.snapshot, prepared.admission.features, platform
    ).to_json()
    observation.backend_profile = (
        prepared.admission.backend_footer_profile
        if prepared.admission.backend_footer_profile is not None and deps.backend_selection_enabled
        else None
    )
    marking = SEND_ATTEMPTED.set(sent)
    succeeding = SEND_SUCCEEDED.set(send_succeeded)
    claiming = SEND_CLAIM.set(
        _claim_carry_over(
            deps, prepared.ma_session_id, prepared.continuity.user_prefix, tenant_id=tenant_id
        )
        if carry_over_pending
        else None
    )
    revision = prepared.admission.backend_revision
    backend = revision.backend if revision is not None else MANAGED_AGENTS.provider
    profile = revision.profile if revision is not None else MANAGED_AGENTS.profile_id
    observation.backend = backend_label(revision)
    # Every log line of the turn names the backend it ran on, so failures, lost
    # connections and ceilings can be counted per backend. Bound until the end of
    # the `finally`, so the credential finalizer's lines carry it too.
    bound = structlog.contextvars.bind_contextvars(
        backend=backend,
        profile=profile,
        model=revision.model
        if revision is not None
        else observation.model_by_session.get(prepared.ma_session_id),
    )
    # A person waits on a chat reply: what they send meanwhile may be steered into it.
    reply = (
        steering.bind(
            external_user_id,
            prepared.ma_session_id,
            profile=profile,
            model_input=prepared.model_input,
        )
        if steerable
        or (
            origin in _CHAT_RENDERED_ORIGINS
            and attended is not False
            and watch_row is None
            and job_row is None
        )
        else None
    )
    # Only this turn may open its reply; a turn it starts sees none.
    steering_token = steering.current.set(reply)
    try:
        # A prepared session can outlive a cancelled caller. Renewal belongs to
        # this guarded run, whose finally owns credential revocation.
        start_renewal = getattr(prepared, "_start_credential_renewal", None)
        if start_renewal is not None:
            admitted = prepared.admission.request
            # An agent chat message is a person's, though nobody can answer a card during its
            # turn: like any other request, it renews only while they are a member.
            agent_chat = admitted is not None and admitted.origin == "agent_chat"
            start_renewal(
                not agent_chat
                and (
                    (
                        origin not in _CHAT_RENDERED_ORIGINS
                        and not (origin == "helper" and attended is True)
                    )
                    or attended is False
                    or watch_row is not None
                    or job_row is not None
                )
            )
        # Videos ride as native blocks only where the profile and the admitted model watch
        # them; elsewhere the link already in the message is all the agent gets
        # (`daimon.core.media.video`). Read inside the `try`, so a cancelled or stalled read
        # still runs the cleanup.
        # A self-hosted agent gets files as bytes for its workspace: those that came with the
        # message, and a moved conversation's own (`daimon.core.media.files`).
        user_message, media = await turn_media(
            profile,
            user_message,
            image_blocks,
            video_attachments,
            [*prepared.continuity.files, *workspace_files],
            prepared.model_input,
        )
        with observation.activate(), deps.running_turns.track():
            async with serve_helpers(
                deps,
                prepared.admission,
                origin=origin,
                deadline=deadline,
                confirm_write=confirm_write,
                provider_action=provider_action,
            ):
                result = await run_prepared_turn_impl(
                    deps,
                    prepared,
                    tenant_id=tenant_id,
                    platform=platform,
                    thread_id=thread_id,
                    external_user_id=external_user_id,
                    user_message=user_message,
                    clean_user_message=clean_user_message,
                    omitted_summary=tuple(omitted_summary)
                    if omitted_summary
                    else ("hand-off summary",)
                    if OMITTED_SUMMARY_NOTICE in taken_notices
                    else (),
                    lifecycle=lifecycle,
                    cancel=cancel,
                    reseed_user_message=reseed_user_message,
                    recovery_lifecycle=recovery_lifecycle,
                    origin=origin,
                    context_mention_ids=context_mention_ids if platform == "discord" else (),
                    context_message_text=context_message_text,
                    image_blocks=media or None,
                    render_interval_s=render_interval_s,
                    deadline=deadline,
                    now=now,
                    confirm_write=confirm_write,
                    room_write=room_write,
                    provider_action=provider_action,
                    attended=attended,
                    operation_key=operation_key,
                    marker=marker,
                    before_send=before_send,
                    before_start=before_start,
                    turn_card_intent_id=turn_card_intent_id,
                    watch_row=watch_row,
                    job_row=job_row,
                    request_text=request_text,
                    direct_mention_message_id=direct_mention_message_id,
                    mention_check=mention_check,
                    continues=continues,
                    crossings=crossings if chat else None,
                )
    except BaseException as exc:
        if sent and isinstance(exc, AdmissionDenied):
            exc.send_attempted = True
        observation.finish(error=exc)
        # A cancelled turn has no answer to keep; its question stays unanswered.
        if kept_question is not None and isinstance(exc, Exception):
            await capture_answer(
                deps.sessionmaker,
                deps.settings,
                tenant_id=tenant_id,
                conversation=thread_id,
                turn_ref=kept_question,
                content=None,
                outcome=str(termination_reason(exc)),
                question_ref=continued_from,
            )
        if seeded is not None and not sent:
            await _restore_handoff_summary(
                deps, prepared, seeded, tenant_id=tenant_id, platform=platform, thread_id=thread_id
            )
        await _queue_agent_notices(
            deps,
            _untold_notices(
                taken_notices,
                omitted_summary=bool(omitted_summary),
                crossings=crossings,
                sent=bool(sent),
                succeeded=len(send_succeeded),
            ),
            tenant_id=tenant_id,
            platform=platform,
            thread_id=thread_id,
            agent_id=prepared.admission.agent.id,
        )
        raise
    finally:
        try:
            SEND_ATTEMPTED.reset(marking)
            SEND_SUCCEEDED.reset(succeeding)
            SEND_CLAIM.reset(claiming)
            try:
                # Before cleanup, while the backend still answers for what it was offered.
                await steering.settle(reply)
            finally:
                await finalize(prepared._finalize)  # pyright: ignore[reportPrivateUsage]
        finally:
            # Even when a second cancel or the finalizer itself raises: a caller
            # that carries on in this task must not inherit this turn's fields.
            structlog.contextvars.reset_contextvars(**bound)
            steering.current.reset(steering_token)
    observation.session_id = result.ma_session_id
    observation.finish(state=result.state, recovered=result.recovered)
    if kept_question is not None:
        await capture_answer(
            deps.sessionmaker,
            deps.settings,
            tenant_id=tenant_id,
            conversation=thread_id,
            turn_ref=kept_question,
            content=extract_final_response(result.state.content),
            outcome=str(result.termination),
            question_ref=continued_from,
        )
    if seeded is not None and not sent and result.state.error is not None:
        await _restore_handoff_summary(
            deps, prepared, seeded, tenant_id=tenant_id, platform=platform, thread_id=thread_id
        )
    if origin in _CHAT_RENDERED_ORIGINS:
        # No backend takes input mid-turn, so the agent hears on the thread's
        # next turn of servers MA dropped from an answered reply, and of a lost
        # workspace whose successor was never sent its framing.
        failed = result.state.error is not None
        lost = failed and result.continuity.state == "replaced_after_loss" and not result.loss_told
        await _queue_agent_notices(
            deps,
            [
                *_untold_notices(
                    taken_notices,
                    omitted_summary=bool(omitted_summary),
                    crossings=crossings,
                    sent=bool(sent),
                    succeeded=len(send_succeeded),
                ),
                *(() if failed else mcp_failure_notices(result.state.mcp_failures)),
                *((LOST_WORKSPACE_NOTICE,) if lost else ()),
            ],
            tenant_id=tenant_id,
            platform=platform,
            thread_id=thread_id,
            agent_id=prepared.admission.agent.id,
        )
    return result


#: Origins whose lifecycle draws the turn in a chat for a person to read.
_CHAT_RENDERED_ORIGINS: frozenset[TurnContext] = frozenset({"chat", "handoff"})


async def _keep_question(
    deps: TurnDeps,
    prepared: PreparedTurn,
    *,
    tenant_id: uuid.UUID,
    platform: str,
    thread_id: str,
    origin: TurnContext,
    request_text: str | None,
    request_ref: str | None,
) -> KeptQuestion | None:
    """Keep a person's direct message or web chat question when the answering agent is
    monitored (`daimon.core.monitoring`), under the message's own id when the platform
    gave one, so a re-run of the same message keeps one question."""
    if origin != "chat" or request_text is None:
        return None
    if platform not in ("discord", "slack", "teams", "web"):
        return None
    if platform != "web":
        grant = prepared.admission.grant
        if grant is None or not grant.is_dm:
            return None
    if not prepared.admission.feature_on("monitor_direct_messages"):
        return None  # Off in the turn's own snapshot: no read on the way to the agent.
    return await capture_question(
        deps.sessionmaker,
        deps.settings,
        tenant_id=tenant_id,
        agent_id=derive_agent_uuid(tenant_id=tenant_id, ma_agent_id=prepared.admission.agent.id),
        platform=platform,
        account_id=prepared.admission.account_id,
        conversation=thread_id,
        turn_ref=request_ref or str(uuid.uuid4()),
        content=request_text,
    )


async def _repo_memory_state(
    deps: TurnDeps,
    prepared: PreparedTurn,
    *,
    tenant_id: uuid.UUID,
    origin: TurnContext,
    unattended: bool,
) -> MemoryState:
    # A turn with no settings cannot resolve the setup requirement, so it is checked here too.
    if not get_repo_memory_settings(deps).enabled or not prepared.admission.feature_on(
        "repo_memory"
    ):
        return MemoryState()
    return await turn_memory_state(
        deps.sessionmaker,
        tenant_id=tenant_id,
        agent_id=derive_agent_uuid(tenant_id=tenant_id, ma_agent_id=prepared.admission.agent.id),
        session_provider=prepared.session_ref.provider
        if prepared.session_ref
        else MANAGED_AGENTS.provider,
        session_id=prepared.ma_session_id,
        # Shared conversations never acquire one speaker's private directives.
        account_id=(
            None
            if unattended or prepared.admission.shared_owner is not None
            else prepared.admission.account_id
        ),
        allowed=(
            (current_origin_id.get() is not None or origin == "routine")
            and prepared.admission.hold is None
            and not prepared.admission.shared_channel
            and not prepared.admission.source_shared
        ),
    )


async def _record_memory_state(
    deps: TurnDeps,
    *,
    tenant_id: uuid.UUID,
    session_id: str,
    session_provider: str,
    prefix: str,
) -> None:
    """Record the state a completed turn sent; a miss only sends it again next turn."""
    try:
        await record_memory_prefix(
            deps.sessionmaker,
            tenant_id=tenant_id,
            session_id=session_id,
            session_provider=session_provider,
            prefix=prefix,
        )
    except Exception as error:  # the turn already delivered; never fail it here
        log.warning(
            "turn.memory_state_record_failed",
            session_id=session_id,
            error=type(error).__name__,
        )


async def run_prepared_turn_impl(
    deps: TurnDeps,
    prepared: PreparedTurn,
    *,
    tenant_id: uuid.UUID,
    platform: str,
    thread_id: str,
    external_user_id: str,
    user_message: str,
    clean_user_message: str | None = None,
    omitted_summary: tuple[str, ...] = (),
    lifecycle: TurnLifecycle,
    cancel: asyncio.Event,
    reseed_user_message: Callable[[], Awaitable[str]],
    recovery_lifecycle: Callable[[asyncio.Event], TurnLifecycle],
    origin: TurnContext = "chat",
    context_mention_ids: tuple[str, ...] = (),
    context_message_text: str | None = None,
    image_blocks: Sequence[MediaBlockParam] | None = None,
    render_interval_s: float = 2.0,
    deadline: datetime | None = None,
    now: Callable[[], datetime] = lambda: datetime.now(UTC),
    confirm_write: ConfirmationHook | None = None,
    room_write: RoomWriteHost | None = None,
    provider_action: ProviderActionHook | None = None,
    attended: bool | None = None,
    operation_key: str | None = None,
    marker: TurnMarker | None = None,
    before_send: Callable[[], Awaitable[None]] | None = None,
    before_start: Callable[[], None] | None = None,
    turn_card_intent_id: uuid.UUID | None = None,
    watch_row: TaskContinuationRow | None = None,
    job_row: TaskContinuationRow | None = None,
    request_text: str | None = None,
    direct_mention_message_id: str | None = None,
    mention_check: Callable[[], bool] | None = None,
    continues: TaskContinuationRow | None = None,
    crossings: list[int] | None = None,
) -> RunOutcome:
    """Run one turn against `prepared`'s session; on a dead-session (404)
    signature, recover exactly once: mark the stale mapping dead, create a
    fresh session + mapping row, rebind the recorder to the NEW session id,
    reseed the user message, and re-run once. A second consecutive dead
    signature is returned as-is -- no further retry.

    When the bind produced a replacement session, `prepared.continuity`
    carries what that session has to be told before it can answer: the framing
    prefix goes in front of the user message, and the daimon-authored system
    blocks ride the same first send. Adapters pass nothing for this -- they
    already hand over the `PreparedTurn` that carries it.

    The recovery cycle does the same job for the session it creates after a
    loss, from scratch: the dead session's event log is read back first (still
    listable while MA has only archived it), quoted into the reseeded user
    message, and described by daimon's own framing on the `system.message`
    channel where the replacement's model takes one. The bind's framing is
    dropped rather than forwarded -- it describes the workspace that just died.

    `external_user_id` is required here (not carried on `PreparedTurn`)
    because recovery must rebuild the usage recorder from scratch against
    the new session id via `prepare.py`'s binding helper, which needs the
    platform user id explicitly, exactly as `bind_session` did to build the
    original recorder.

    `confirm_write` is the adapter's confirmation-card hook and `attended`
    says whether a person is waiting (default: every origin but `routine`).
    Unattended turns follow `daimon.core.turn.unattended`, recovery included:
    a gate failure prevents the batch from being sent, and a Managed Agents
    backend without a session read is refused with `AdmissionDenied`.
    Attended writes use the adapter's card hook when the policy requires it;
    a missing hook refuses them with `no_confirmation_surface`.

    `marker` is the in-flight marker the adapter wrote on `prepared.mapping_id`
    for this turn, if any. A recovery notes the replacement mapping on it and
    moves it there before the re-run is sent, so a restart mid-recovery leaves
    the marker on the session that is actually running. The adapter releases it.

    `request_text` is the person's own words, without the origin block or thread
    history the adapter puts around them. Only a chat turn that passes it can get
    context from the agent's MCP servers (`daimon.core.turn.mcp_context`).

    `deadline`/`now` bound the WHOLE body -- first attempt, recovery setup,
    and the recovery re-run -- against the per-turn ceiling.
    `deadline=None` is fail-safe, not off: it computes
    `turn_deadline(now=now())` so a caller that never passes a deadline is
    still ceiling-covered. On breach: the mapping id the FINAL attempt was
    running against (tracked as it moves through recovery) is marked dead
    by the prepared-turn boundary so the next
    mention does not bind the same wedged session, the caller's own
    `lifecycle.on_terminal_failure` is invoked directly (the driver's
    finalizers never ran, so nothing else would render this), and a
    `RunOutcome` carrying `state.error.kind == "ceiling"` is returned rather
    than raised -- adapters take their existing `state.error is not None`
    branch with no new code. This can never be misread as a dead-session
    signal (`_is_dead_session` gates on `kind == "upstream"`), so a ceiling
    breach can never loop into a second wall-clock-priced attempt.
    """
    if job_row is not None and (job_row.reason != "job_finished" or attended is not False):
        raise ValueError("Job completion turns must be explicitly unattended")
    if job_row is not None and (
        job_row.tenant_id != tenant_id
        or job_row.platform != platform
        or job_row.thread_id != thread_id
        or job_row.requester_account_id != prepared.admission.account_id
        or job_row.target_ma_agent_id != prepared.admission.agent.id
    ):
        raise AdmissionDenied(reason="invoker_not_allowed")
    if watch_row is not None and (
        watch_row.reason not in ("watch_fired", "watch_report") or attended is not False
    ):
        raise ValueError("Watch turns must be explicitly unattended")
    from daimon.core.turn.selfhosted_host import SelfHostedHostRuntime

    if (
        (watch_row is not None or job_row is not None)
        and isinstance(prepared.runtime, SelfHostedHostRuntime)
        and not prepared.runtime.read_only
    ):
        # A report's or job wake's harness runs no built-in and pauses every server tool for
        # the posture below (`_prepare_selfhosted`); one prepared otherwise never runs.
        raise AdmissionDenied(reason="backend_unsupported")
    effective_deadline = deadline if deadline is not None else turn_deadline(now=now())
    turn_ends_at = asyncio.get_running_loop().time() + remaining_s(effective_deadline, now=now())
    unattended = unattended_invocation(origin, attended)
    # Tracks the session/mapping id (and whether recovery has taken over) the
    # FINAL attempt is running against, updated by `_run` the instant recovery
    # recreates -- so a ceiling breach mid-recovery marks the NEW mapping dead,
    # not the stale one already marked dead by the ordinary recovery cycle.
    active_session_id_cell: list[str] = [prepared.ma_session_id]
    active_mapping_id_cell: list[uuid.UUID | None] = [prepared.mapping_id]
    recovered_cell: list[bool] = [False]
    continuity_cell: list[ContinuityOutcome] = [prepared.continuity]
    # The recorder bound to the session in `active_session_id_cell`, for the
    # turn-end reconcile: after recovery it is the replacement's, priced at
    # the replacement's model.
    active_record_cell: list[UsageRecorder | ObservationRecorder] = [prepared._record]  # pyright: ignore[reportPrivateUsage]

    active_admission_cell: list[Admission] = [prepared.admission]
    # The mux persistence of the attempt now running; while it waits for a
    # thread lease held by another turn, this turn runs nothing on its mapping.
    active_persistence_cell: list[TurnPersistence | None] = [None]
    # The running attempt's own-card decider: each attempt makes one for its session.
    own_card_cell: list[OwnCardFor | None] = [None]
    has_doors = deps.settings is not None and bool(deps.settings.mcp_identity.doors)

    async def own_card(call: ToolCall) -> ToolConfirmationResult:
        decide = own_card_cell[0]
        return DOOR_WRITE_DENIED if decide is None else await decide(call)

    # A replacement session's first user message opens with daimon's framing
    # for the work it inherited (`daimon.core.handoff_context`). Empty for
    # every ordinary turn, which then sends byte-identical bytes to before.
    context = context_prompt(
        origin,
        fragments=prepared.admission.feature_on("origin_fragments"),
        system=prepared.admission.agent.system,
        private=dm_private_run.get(),
    )
    plans = progress_plans_prefix(
        prepared.admission.resolved("progress_plans"),
        platform=platform,
        chat_rendered=origin in _CHAT_RENDERED_ORIGINS,
    )
    if (observation := current_outcome.get()) is not None:
        observation.tool_server_names = prepared.admission.shown("tool_server_names", platform)
        if deps.settings is not None:
            observation.tool_titles = {
                **observation.tool_titles,
                **deps.settings.mcp_identity.tool_titles,
            }
    entry = _unattended_entry(origin, watch_row=watch_row, job_row=job_row)
    entry_policy = capability_policy(
        entry, routine_sandbox_tools=prepared.admission.routine_sandbox_tools
    )
    sources = _web_search_sources(
        prepared, unattended=unattended, builtins=entry_policy.allow_builtins
    )
    memory_state = await _repo_memory_state(
        deps,
        prepared,
        tenant_id=tenant_id,
        origin=origin,
        unattended=unattended,
    )
    repo_memory = memory_state.prefix
    prefix = plans + sources + prepared.continuity.user_prefix
    if prepared.admission.model_fell_back:
        prefix += MODEL_FALLBACK_NOTICE

    async def load_context_config(request: ContextRequest) -> LoadedProvider | None:
        from daimon.core.stores import context_providers
        from daimon.core.stores.tenants import get_tenant

        async with deps.sessionmaker.begin() as session:
            config = await context_providers.load(
                session,
                tenant_id=request.tenant_id,
                channel_id=request.parent_channel_id or request.channel_id,
                agent_id=request.agent_id,
            )
            if config is None or not config.enabled:
                return None
            tenant = await get_tenant(session, request.tenant_id)
            if tenant is None or tenant.archived_at is not None:
                return None
            return LoadedProvider(config, tenant.external_id)

    def context_hook_for(admission: Admission, model_id: str | None) -> ContextHook | None:
        if not admission.feature_on("context_provider"):
            return None
        revision = admission.backend_revision
        grant = admission.grant
        # No fabricated placement from message text or budget attribution.
        if grant is None or grant.tenant_id != tenant_id:
            return None
        place = grant.run_place
        if place.parent_unresolved or (place.channel_id is None and not grant.is_dm):
            return None
        is_thread = bool(place.parent_channel_id and place.parent_channel_id != place.channel_id)
        return ContextHook(
            deps.context_providers,
            ContextRequest(
                tenant_id=tenant_id,
                server_id="",
                platform=platform,
                channel_id=(admission.private_dm_id or grant.channel_id)
                if grant.is_dm
                else place.channel_id,
                parent_channel_id=place.parent_channel_id if is_thread else None,
                thread_id=admission.origin_thread_id,
                place_type="dm" if grant.is_dm else "thread" if is_thread else "channel",
                requester_platform_user_id=external_user_id,
                agent_id=admission.agent.id,
                mention_ids=context_mention_ids if platform == "discord" else (),
                message_text=(context_message_text or "") if platform == "discord" else "",
            ),
            load_context_config,
            system_message_supported=takes_system_message(
                revision.profile if revision is not None else MANAGED_AGENTS.profile_id,
                model_id or admission.agent.model.id,
            ),
        )

    async def authorize_watch(
        admission: Admission, session_id: str, *, last_check: LastCheck | None = None
    ) -> None:
        assert watch_row is not None
        from daimon.core.continuity.watch_turn import require_watch_send

        check = last_check or LastCheck()
        check.asking = "turn"
        await require_watch_send(
            deps.sessionmaker,
            watch_row,
            admission,
            session_id=session_id,
            tenant_id=tenant_id,
            platform=platform,
            thread_id=thread_id,
        )
        check.asking = "access"
        who = await decide_who_may(deps, admission, fresh=last_check is not None)
        check.asking = "session"
        current = await decide_next_input(deps, who)
        check.asking = "session"
        require_prepared_settings(admission, current, attended=not unattended)
        check.asking = "money"
        await require_current_spend(
            deps,
            tenant_id=watch_row.tenant_id,
            platform=watch_row.platform,
            external_user_id=watch_row.requester_external_user_id,
            budget_channel_id=admission.budget_channel_id or watch_row.parent_channel_id,
            agent_id=admission.agent.id,
            now=now(),
            principal_platform=None
            if admission.request is None
            else admission.request.principal_platform,
        )
        if before_send is not None:
            check.asking = "access"
            await before_send()

    rules_for = (
        agent_rule_lookup(
            deps.sessionmaker,
            tenant_id=tenant_id,
            agent_id=str(prepared.admission.agent.id),
            server_urls={s.name: s.url for s in prepared.admission.agent.mcp_servers},
            also_urls=daimon_endpoint(deps.public_url),
            channel_id=channel_for_tool_rules(
                platform=platform,
                channel_id=prepared.admission.origin_channel_id,
                private_dm_id=prepared.admission.private_dm_id,
            ),
        )
        if getattr(deps.tool_safety, "enabled", False)
        and getattr(deps.tool_safety, "agent_rules", False)
        else None
    )
    briefing_cell: list[tuple[Admission, str]] = []
    # Read before a provider turn with no record is given one (`provider_origin`).
    callers_origin = current_origin_id.get()

    async def briefing(admission: Admission, attempt_cancel: asyncio.Event) -> str:
        # Asked just before a send, past its lease wait and under the ceiling; a
        # recovery on the same admission re-sends the same answer.
        if briefing_cell and briefing_cell[0][0] is admission:
            return briefing_cell[0][1]
        line, named = await _connections(
            deps,
            admission,
            origin_id=callers_origin,
            tenant_id=tenant_id,
            platform=platform,
            attended=not unattended,
            recheck=lambda: decide_before_send(deps, admission, attended=not unattended)(),
        )
        text = await mcp_context_prefix(
            deps.turn_context,
            admission,
            origin=origin,
            tenant_id=tenant_id,
            platform=platform,
            thread_id=thread_id,
            request_text=request_text,
            permitted=tool_permission(
                admission.agent,
                policy=deps.tool_safety,
                trusted_servers=trusted_servers_for(deps.public_url),
                rules=rules_for,
                recheck=lambda: decide_before_send(deps, admission, attended=not unattended)(),
            ),
            cancel=attempt_cancel,
            mounted=_mounted_connectors(prepared),
            named=named,
        )
        # A watch's report and a finished job's turn may call no tool of a connection.
        if watch_row is None and job_row is None:
            text = line + text
        briefing_cell[:] = [(admission, text)]
        return text

    @contextlib.asynccontextmanager
    async def persisted(
        admission: Admission,
        session_id: str,
        mapping_id: uuid.UUID | None,
        session_ref: ResourceRef | None = None,
        *,
        snapshot: SessionSnapshot | None,
        attempt_cancel: asyncio.Event = cancel,
        allow_read_stamp: bool = True,
        confirmation: ToolConfirmation,
        backend: ManagedAgents | None = None,
        scope: Scope | None = None,
    ) -> AsyncIterator[ToolConfirmation]:
        from daimon.core.door_execution import ExecutionPin
        from daimon.core.stores.domain import ReadStamp

        origin_id = current_origin_id.get()
        is_public_managed_room = (
            platform == "discord"
            and origin == "chat"
            and (
                admission.backend_revision is None
                or admission.backend_revision.profile == MANAGED_AGENTS.profile_id
            )
            and not admission.shared_channel
            and admission.shared_owner is None
            and admission.private_dm_id is None
        )
        pause_pin: tuple[ExecutionPin, ReadStamp] | None = None
        private_pause_stamped = False
        write_owner: Lease | None = None
        write_stopped = asyncio.Event()
        pending_writes: dict[str, Callable[[], Awaitable[None]]] = {}
        received_results: set[str] = set()

        async def finish_writes(state: TurnState | None = None) -> None:
            # The relay can claim either proof for identical approved calls.
            # A result cannot identify which card is still needed by its sibling.
            if state is not None and any(
                isinstance(block, ToolUseBlock)
                and block.id in pending_writes
                and block.status == "pending"
                for block in state.content
            ):
                return
            ids = (
                tuple(pending_writes)
                if state is None
                else tuple(
                    block.id
                    for block in state.content
                    if isinstance(block, ToolUseBlock)
                    and block.status != "pending"
                    and block.id in pending_writes
                    and block.id not in received_results
                )
            )
            for use_id in ids:
                received_results.add(use_id)
                try:
                    # Keep the callback until turn end so a failed row read can
                    # be retried after the turn has lost permission to send.
                    await complete(pending_writes[use_id]())
                except Exception as error:
                    log.warning("turn.door_card_close_failed", error_type=type(error).__name__)

        async def effective_session() -> BetaManagedAgentsSession:
            from daimon.core.session_ports_compat import retrieve_session_record

            admitted = persistence.scope
            injected = backend or deps.backend
            if injected is None:
                return await retrieve_session_record(
                    deps.anthropic.with_options(max_retries=0),
                    session_id,
                    scope=admitted,
                )

            ref = session_ref
            if ref is None and deps.backend_session_ref is not None:
                ref = deps.backend_session_ref(session_id, admitted)
            if ref is None or (
                ref.id != session_id
                or ref.kind != "session"
                or ref.provider != MANAGED_AGENTS.provider
                or ref.tenant_id != admitted.tenant_id
                or ref.account_id != admitted.account_id
                or injected.capabilities().profile_id != MANAGED_AGENTS.profile_id
            ):
                raise ScopeViolation(session_id, "missing executing Managed Agents session")
            reads = injected.extension(SessionReads, namespace=SESSION_READS_NAMESPACE, version=1)
            return BetaManagedAgentsSession.model_validate(
                await legacy_call(reads.read_native(admitted, ref))
            )

        async def decide_generated(
            call: ToolCall, slot: DeclaredReceiver | None = None
        ) -> ToolConfirmationResult:
            """Decide a declared server's own tool, which came through the server's connection.
            `slot` is the server a session from before connections still has attached. Both show
            the same cards."""
            from daimon.core.door_selection import PRIVATE_DRAFT, private_write_permitted

            server = call.server_name
            if snapshot is None or server is None or (slot is not None and slot.name != server):
                return DOOR_WRITE_DENIED
            denied = ToolConfirmationResult(
                allow=False, deny_message="You can't use this tool here."
            )
            settings = deps.settings
            private = admission.private_dm_id is not None or (
                admission.grant is not None and admission.grant.is_dm
            )
            if (
                settings is not None
                and (call.tool_name != PRIVATE_DRAFT or not private)
                and (declared := declared_write(settings, server, call.tool_name)) is not None
            ):
                if (
                    room_write is None
                    or write_owner is None
                    or pause_pin is None
                    or unattended
                    or not (is_public_managed_room or private_pause_stamped)
                    or attempt_cancel.is_set()
                    or cancel.is_set()
                    or READ_BINDING_OWNER.get() is not current_execution_flags.get()
                    or current_execution_origin_id.get() != origin_id
                ):
                    return DOOR_WRITE_DENIED
                registration, declaration = declared
                result = await decide_room_write(
                    call,
                    host=room_write,
                    settings=settings,
                    registration=registration,
                    declaration=declaration,
                    sessions=deps.sessionmaker,
                    client=deps.anthropic,
                    scope=persistence.scope,
                    pin=pause_pin[0],
                    asker_user_id=pause_pin[1].author_id,
                    owner=write_owner,
                    snapshot=snapshot,
                    stopped=write_stopped,
                    turn_ends_at=turn_ends_at,
                    clock=now,
                    connection=effective_session if slot is None else None,
                )
                if result.retire_unsent is not None:
                    pending_writes[call.tool_use_id] = result.retire_unsent
                return result
            if private:
                from daimon.core.call_place import CallPlace
                from daimon.core.door_registration import eligible_door_registrations
                from daimon.core.door_selection import (
                    door_declaration,
                    private_write_place_permits,
                )
                from daimon.core.place_decision import Unreadable
                from daimon.core.stores.file_grants import Conversation
                from daimon.core.turn.file_edits import decide_file_edit

                settings = deps.settings
                if (
                    attempt_cancel.is_set()
                    or cancel.is_set()
                    or not private_receiver_listing(admission, thread_id)
                    or not (slot is None or slot in snapshot.receiver_bindings)
                    or settings is None
                ):
                    return denied
                registration = next(
                    (
                        entry
                        for entry in eligible_door_registrations(settings)
                        if entry.name == server
                    ),
                    None,
                )
                if registration is None:
                    return denied
                declaration = door_declaration(settings, registration)
                asks_first = declaration is not None and may_run_under_sitting(
                    dict(declaration.door.tools).get(call.tool_name)
                )
                if not asks_first and (slot is None or call.tool_name != PRIVATE_DRAFT):
                    return (
                        denied
                        if slot is None
                        else attached_pause(call, settings=settings, policy=deps.tool_safety)
                    )
                cards = room_write.file_edits if room_write is not None else None
                if asks_first and (
                    cards is None
                    or pause_pin is None
                    or unattended
                    or snapshot.mcp_hold is not None
                    or snapshot.memory_scope is not None
                ):
                    return DOOR_WRITE_DENIED
                owner = READ_BINDING_OWNER.get()
                if (
                    not private_pause_stamped
                    or owner is None
                    or owner is not current_execution_flags.get()
                    or current_execution_origin_id.get() != origin_id
                ):
                    return denied
                write_caller = CallPlace(
                    tenant_id,
                    "turn",
                    "discord",
                    "dm",
                    admission.account_id,
                    external_user_id,
                    None,
                    thread_id,
                    attended=True,
                )
                try:
                    placed = await private_write_place_permits(
                        deps.sessionmaker,
                        write_caller,
                        registration,
                        agent_id=admission.agent.id,
                        tool=call.tool_name,
                        clock=now,
                    )
                    if isinstance(placed, Unreadable) and (asks_first or placed.retryable):
                        return DOOR_CHECK_UNAVAILABLE
                    permitted = placed is True
                    live = await effective_session()
                except (ScopeViolation, UnsupportedCapability):
                    return denied
                except Exception as error:
                    log.warning("turn.door_pause_unavailable", error_type=type(error).__name__)
                    return DOOR_CHECK_UNAVAILABLE
                if attempt_cancel.is_set() or cancel.is_set() or live.id != session_id:
                    return denied
                if not asks_first:
                    return attached_pause(
                        call,
                        settings=settings,
                        policy=deps.tool_safety,
                        private_draft=permitted,
                    )
                if not permitted or not private_write_permitted(
                    deps.tool_safety, server=server, tool=call.tool_name
                ):
                    return denied
                if cards is None or pause_pin is None or declaration is None:
                    return denied
                pin, stamp = pause_pin
                (workspace,) = declaration.workspaces or ("",)
                loop_time = asyncio.get_running_loop().time()
                return await decide_file_edit(
                    call,
                    cards=cards,
                    where=Conversation(
                        pin.tenant_id,
                        pin.account_id,
                        stamp.author_id,
                        pin.thread_id,
                        pin.agent_id,
                        server,
                        "chat",
                    ),
                    workspace_id=workspace.partition(":")[2],
                    channel_id=pin.parent_id,
                    message_id=pin.message_id,
                    stopped=write_stopped,
                    wait_s=min(deps.tool_safety.confirmation_timeout_s, turn_ends_at - loop_time),
                )
            if slot is None or slot not in snapshot.receiver_bindings:
                return DOOR_WRITE_DENIED
            return attached_pause(call, settings=settings, policy=deps.tool_safety)

        # Host built-ins follow `ENTRY_POINT_POLICY` when nobody attends; set below.
        host_builtins = [not unattended]

        @contextlib.asynccontextmanager
        async def origin_grant(lease: Lease | None = None) -> AsyncIterator[None]:
            nonlocal pause_pin, private_pause_stamped, write_owner
            flags = ExecutionFlags(
                hold=admission.hold,
                slack_turn_context_id=admission.slack_turn_context_id,
                seal_ids=admission.origin_seal_ids,
                host_builtins=host_builtins[0],
            )
            with execution_origin(origin_id, flags):
                if origin_id is None:
                    yield
                    return
                stamped_binding: tuple[str, str, int] | None = None
                cleanup_started = False
                watcher: asyncio.Task[None] | None = None
                hosted_stamp = False

                async def clear_binding(db: AsyncSession) -> None:
                    assert origin_id is not None
                    await bind_origin_session(
                        db,
                        origin_id=origin_id,
                        chat_session_id=None,
                        expected_binding=stamped_binding,
                    )

                async def unbind() -> None:
                    async with deps.sessionmaker.begin() as db:
                        await clear_binding(db)

                async def revoke_reads() -> None:
                    assert origin_id is not None
                    assert stamped_binding is not None
                    async with deps.sessionmaker.begin() as db:
                        await revoke_origin_read_stamp(
                            db,
                            origin_id=origin_id,
                            expected_binding=stamped_binding,
                            hosted=hosted_stamp,
                        )

                async def finalize_stamped_binding(
                    operation: Coroutine[object, object, None],
                ) -> None:
                    pending = asyncio.create_task(operation, name="turn.read_binding_clear")
                    PENDING_FINALIZERS.add(pending)
                    pending.add_done_callback(finalizer_done)
                    done, _ = await asyncio.wait({pending}, timeout=CLEANUP_BUDGET_S / 3)
                    if not done:
                        pending.cancel()
                        log.error("turn.read_binding_cleanup_timed_out")

                def start_early_revoke() -> None:
                    # The watcher can retire while this supervisor waits on the database.
                    pending = asyncio.create_task(
                        finalize_stamped_binding(revoke_reads()),
                        name="turn.read_binding_stop",
                    )
                    PENDING_FINALIZERS.add(pending)
                    pending.add_done_callback(finalizer_done)

                async def watch_stop() -> None:
                    await attempt_cancel.wait()
                    write_stopped.set()
                    start_early_revoke()

                async def finish_stamped_binding() -> None:
                    if watcher is not None:
                        await asyncio.gather(watcher, return_exceptions=True)
                    # The early revoke keeps the execution grant. Always clear
                    # our binding in a separate transaction, even if it failed.
                    await finalize_stamped_binding(unbind())

                try:
                    async with contextlib.AsyncExitStack() as transaction:
                        db = await transaction.enter_async_context(deps.sessionmaker.begin())
                        mapping = (
                            await get_thread_session_by_id(db, id=mapping_id)
                            if mapping_id is not None
                            else None
                        )
                        grant = (
                            mapping.effective_config.chat_session_id
                            if mapping is not None
                            and mapping.ma_session_id == session_id
                            and mapping.tenant_id == tenant_id
                            and mapping.account_id == admission.account_id
                            and mapping.effective_config is not None
                            else None
                        )
                        if (
                            mapping_id is None
                            and session_id == prepared.ma_session_id
                            and admission == prepared.admission
                            and prepared.session_ref is not None
                            and prepared.session_ref.tenant_id == str(tenant_id)
                            and prepared.session_ref.account_id == str(admission.account_id)
                        ):
                            grant = prepared.native_chat_session_id
                        revision = admission.backend_revision
                        hosted_person_stamp = (
                            grant is None
                            and prepared.hosted_reads_company_data
                            and mapping_id is None
                            and session_id == prepared.ma_session_id
                            and not unattended
                            and revision is not None
                            and revision.backend in OWNED_PROVIDERS
                            and platform == "discord"
                            and admission.shared_owner is None
                            and admission.hold is None
                            and not admission.origin_seal_ids
                            and not admission.source_shared
                            and not admission.relay_scoped
                            and lease is not None
                            and lease.slot.thread.thread_id == thread_id
                            and lease.slot.account_id == str(admission.account_id)
                        )
                        hosted_dm_fire = hosted_dm_fire_stamp(
                            admission,
                            prepared_admission=prepared.admission,
                            prepared_session_id=prepared.ma_session_id,
                            session_id=session_id,
                            mapping_id=mapping_id,
                            unattended=unattended,
                            platform=platform,
                            thread_id=thread_id,
                            external_user_id=external_user_id,
                            lease=lease,
                            cancelled=attempt_cancel.is_set() or cancel.is_set(),
                            settings=deps.settings,
                        )
                        hosted_stamp = hosted_person_stamp or hosted_dm_fire
                        if hosted_stamp:
                            grant = str(origin_id)
                        human = admission.grant is not None and admission.grant.human_invocation
                        can_stamp_person = (
                            allow_read_stamp
                            and not unattended
                            and lease is not None
                            and (
                                hosted_stamp
                                or (
                                    mapping is not None
                                    and mapping.status == "live"
                                    and mapping.platform == "discord"
                                    and mapping.thread_id == thread_id
                                    and lease.slot.thread.channel.channel_id
                                    == (mapping.channel_id or "")
                                )
                            )
                            and not attempt_cancel.is_set()
                            and not cancel.is_set()
                            and admission.grant is not None
                            and bool(external_user_id.strip())
                            and admission.grant.subject.platform_user_id == external_user_id
                        )
                        expected_message_id = (
                            direct_mention_message_id
                            if can_stamp_person
                            and direct_mention_message_id is not None
                            and is_direct_mention_admission(admission, thread_id=thread_id)
                            else None
                        )
                        private_user_id = (
                            external_user_id
                            if can_stamp_person
                            and direct_mention_message_id is None
                            and private_receiver_listing(
                                admission,
                                thread_id,
                                provider=(
                                    revision.backend
                                    if hosted_stamp and revision is not None
                                    else MANAGED_AGENTS.provider
                                ),
                            )
                            else None
                        )
                        stamped_binding = await bind_origin_session(
                            db,
                            origin_id=origin_id,
                            chat_session_id=grant,
                            memory_read_only=(
                                admission.memory_read_only or admission.source_sealed
                            ),
                            attended=not unattended,
                            human_invocation=human,
                            lease=lease if grant is not None else None,
                            hosted_receivers=prepared.hosted_receiver_names
                            if hosted_stamp
                            else None,
                            direct_mention_message_id=expected_message_id,
                            direct_mention_user_id=(
                                external_user_id if expected_message_id is not None else None
                            ),
                            mention_check=mention_check,
                            private_user_id=private_user_id,
                            private_owner_id=(
                                external_user_id
                                if hosted_dm_fire
                                or (
                                    unattended
                                    and session_id == prepared.ma_session_id
                                    and mapping is not None
                                    and mapping.status == "live"
                                    and mapping.platform == "discord"
                                    and mapping.thread_id == thread_id
                                    and mapping.effective_config is not None
                                    and lease is not None
                                    and lease.slot.thread.channel.channel_id
                                    == (mapping.channel_id or "")
                                    and not attempt_cancel.is_set()
                                    and not cancel.is_set()
                                    and private_routine_receiver(admission, thread_id)
                                    and admission.dm_routine_relay is not None
                                    and admission.dm_routine_relay.owner == external_user_id
                                )
                                else None
                            ),
                        )
                        if stamped_binding is not None and (
                            attempt_cancel.is_set() or cancel.is_set()
                        ):
                            # The bounded task owns the transaction through commit or rollback.
                            stopping_transaction = transaction.pop_all()

                            async def clear_before_commit() -> None:
                                async with stopping_transaction:
                                    await clear_binding(db)

                            cleanup_started = True
                            await complete(finalize_stamped_binding(clear_before_commit()))
                    if stamped_binding is None or cleanup_started:
                        yield
                        return

                    private_pause_stamped = private_user_id is not None and human
                    token = READ_BINDING_OWNER.set(flags)
                    try:
                        if attempt_cancel.is_set() or cancel.is_set():
                            start_early_revoke()
                        else:
                            watcher = asyncio.create_task(
                                watch_stop(), name="turn.read_binding_stop_watch"
                            )
                        if (
                            watcher is not None
                            and (expected_message_id is not None or private_pause_stamped)
                            and lease is not None
                            and mapping_id is not None
                            and snapshot is not None
                            and (snapshot.receiver_bindings or has_doors)
                            and snapshot.chat_session_id == stamped_binding[0]
                            and admission.grant is not None
                            and admission.hold is None
                            and not admission.source_shared
                            and not admission.relay_scoped
                            and platform == "discord"
                            and origin == "chat"
                        ):
                            stamp = await read_pause_stamp(
                                deps.sessionmaker,
                                origin_id=origin_id,
                                binding=stamped_binding,
                                lease=lease,
                                # A private message mentions nobody: its origin alone names it.
                                message_id=expected_message_id,
                                author_id=external_user_id,
                            )
                            if stamp is not None:
                                write_owner = lease
                                pause_pin = (
                                    ExecutionPin(
                                        tenant_id=tenant_id,
                                        account_id=admission.account_id,
                                        agent_id=derive_agent_uuid(
                                            tenant_id=tenant_id,
                                            ma_agent_id=admission.agent.id,
                                        ),
                                        agent_name=admission.agent.name,
                                        mapping_id=mapping_id,
                                        ma_session_id=session_id,
                                        ma_agent_id=admission.agent.id,
                                        grant=stamp.grant,
                                        origin_id=origin_id,
                                        message_id=stamp.message_id,
                                        parent_id=admission.grant.channel_id,
                                        thread_id=thread_id,
                                        slot=lease.slot,
                                        binding_id=persistence.binding.id,
                                        generation=persistence.binding.generation,
                                        holder=lease.holder,
                                        fence=lease.fence,
                                        turn_id=lease.turn_id,
                                        acquired_at=lease_instant(lease.acquired_at),
                                    ),
                                    stamp,
                                )
                        yield
                    finally:
                        write_stopped.set()
                        try:
                            await complete(finish_writes())
                        finally:
                            READ_BINDING_OWNER.reset(token)
                        if watcher is not None:
                            watcher.cancel()
                finally:
                    pause_pin = None
                    write_owner = None
                    private_pause_stamped = False
                    if not cleanup_started:
                        await complete(
                            unbind() if stamped_binding is None else finish_stamped_binding()
                        )

        # Preparation/queueing cannot borrow an ambient parent execution.
        with execution_origin(None):
            posture = confirmation
            async with contextlib.AsyncExitStack() as stack:
                if (
                    origin_id is None
                    and (unattended or origin_read_only(admission))
                    and is_provider_turn(admission)
                ):
                    # MCP reads `origin.attended` for every gated call, and a sealed or
                    # read-only turn's credential binds to its origin: give such a provider
                    # turn its caller registered none for (a wizard's submit) one of its own:
                    # OpenAI and Gemini replies too, whose credential binds the same way.
                    origin_id = (
                        await stack.enter_async_context(
                            provider_origin(
                                deps.sessionmaker,
                                admission,
                                tenant_id=tenant_id,
                                platform=platform,
                                thread_id=thread_id,
                                attended=not unattended,
                            )
                        )
                    ).id
                if unattended:
                    revision = admission.backend_revision
                    managed = revision is None or revision.profile == MANAGED_AGENTS.profile_id
                    selfhosted = (
                        revision is not None and revision.profile == SELFHOSTED_LOOP.profile_id
                    )
                    gateable = managed
                    read_session: Callable[[], Awaitable[BetaManagedAgentsSession]] | None = None
                    injected = backend or deps.backend
                    gate_scope = admitted_session_scope(
                        admission, tenant_id=tenant_id, session_id=session_id, prepared=scope
                    )
                    if gateable and injected is not None:
                        # An injected mux runtime must offer the actual snapshot
                        # read; its profile alone does not prove it can re-gate.
                        ref = session_ref
                        if ref is None and deps.backend_session_ref is not None:
                            ref = deps.backend_session_ref(session_id, gate_scope)
                        try:
                            reads = injected.extension(
                                SessionReads, namespace=SESSION_READS_NAMESPACE, version=1
                            )
                        except UnsupportedCapability:
                            gateable = False
                        else:
                            if ref is None:
                                gateable = False
                            else:

                                async def read_injected_session() -> BetaManagedAgentsSession:
                                    return BetaManagedAgentsSession.model_validate(
                                        await legacy_call(reads.read_native(gate_scope, ref))
                                    )

                                read_session = read_injected_session

                    if (
                        managed
                        or (
                            job_row is not None
                            and not wake_profile_supported(
                                revision.profile
                                if revision is not None
                                else MANAGED_AGENTS.profile_id,
                                "job_finished",
                            )
                        )
                        or (
                            watch_row is not None
                            and not wake_profile_supported(
                                revision.profile
                                if revision is not None
                                else MANAGED_AGENTS.profile_id,
                                "watch_report",
                            )
                        )
                    ) and not gateable:
                        # An unreadable unattended session cannot be constrained.
                        raise AdmissionDenied(reason="backend_unsupported")
                    dm_turn = (
                        managed
                        and job_row is None
                        and watch_row is None
                        and admission.grant is not None
                        and admission.grant.is_dm
                    )
                    private = dm_private_run.get()
                    if private and not dm_turn:
                        # Only this path limits the session to a private job's tools.
                        raise AdmissionDenied(reason="backend_unsupported")
                    if dm_turn:
                        # An OpenAI or Gemini DM routine takes the native gate below.
                        if not gateable:
                            raise AdmissionDenied(reason="backend_unsupported")
                        posture, dm_gate, dm_builtins = await dm_session_authority(
                            deps,
                            admission,
                            session_id,
                            tenant_id=tenant_id,
                            read_session=read_session,
                            entry_point=unattended_entry_point(origin),
                            sandbox=dm_routine_sandbox.get(),
                            private=private,
                        )
                        host_builtins[0] = dm_builtins
                        stack.enter_context(unattended_sends(dm_gate))
                    elif gateable:
                        if watch_row is None and job_row is None:
                            gate = session_gate(
                                deps.anthropic,
                                session_id,
                                deps.tool_safety,
                                scope=gate_scope,
                                public_url=deps.public_url,
                                session_factory=deps.sessionmaker,
                                tenant_id=tenant_id,
                                read_session=read_session,
                                entry_point=unattended_entry_point(origin),
                                principal_check=grant_owner_check(deps, admission, tenant_id),
                            )
                        else:
                            from daimon.core.continuity.watch_turn import watch_capabilities
                            from daimon.core.session_ports_compat import retrieve_session_record

                            original_snapshot: BetaManagedAgentsSession | None = None

                            async def _fenced_wake_gate() -> None:
                                nonlocal original_snapshot
                                if job_row is None:
                                    await authorize_watch(admission, session_id)
                                snapshot = (
                                    await read_session()
                                    if read_session is not None
                                    else await retrieve_session_record(
                                        deps.anthropic.with_options(max_retries=0),
                                        session_id,
                                        scope=gate_scope,
                                    )
                                )
                                row = job_row if job_row is not None else watch_row
                                assert row is not None
                                if (
                                    snapshot.id != session_id
                                    or snapshot.agent.id != row.target_ma_agent_id
                                ):
                                    raise AdmissionDenied(reason="invoker_not_allowed")
                                if job_row is not None:
                                    constrained = await constrain_capabilities(
                                        snapshot,
                                        deps.tool_safety,
                                        public_url=deps.public_url,
                                        session_factory=deps.sessionmaker,
                                        tenant_id=tenant_id,
                                        allow_builtins=capability_policy("wake").allow_builtins,
                                        allow_skills=capability_policy("wake").allow_skills,
                                        tool_allowlist=_JOB_ALLOWLIST,
                                    )
                                else:
                                    constrained = await watch_capabilities(
                                        snapshot,
                                        deps.tool_safety,
                                        public_url=deps.public_url,
                                        sessions=deps.sessionmaker,
                                        tenant_id=tenant_id,
                                    )
                                if original_snapshot is None and constrained.changed:
                                    await invalidate_cached_tools(
                                        snapshot, constrained, session_factory=deps.sessionmaker
                                    )
                                    original_snapshot = snapshot
                                    stack.push_async_callback(
                                        restore_capabilities,
                                        deps.anthropic.with_options(max_retries=0, timeout=30),
                                        original_snapshot,
                                        constrained.original,
                                        scope=gate_scope,
                                    )
                                await send_capabilities(
                                    deps.anthropic.with_options(max_retries=0),
                                    snapshot,
                                    constrained,
                                    scope=gate_scope,
                                )

                            gate = _fenced_wake_gate
                        stack.enter_context(unattended_sends(gate))
                    else:
                        native_entry, native_policy = entry, entry_policy
                        host_builtins[0] = native_policy.allow_builtins
                        check = prepared.runtime.contained if prepared.runtime else None
                        owner_gate = (
                            check.owner_gate
                            if check is not None
                            else native_owner_gate(deps, admission, tenant_id)
                        )
                        # Selfhosted pauses every server tool at the host boundary when
                        # unattended (`ConfiguredTransport`) and denies built-ins
                        # `host_builtins` leaves off (`_builtins_allowed`). Keep the composed
                        # read/write and sandbox decider for those inspected actions.
                        if not selfhosted:
                            posture = PolicyApproval(decide=refuse_ungated_confirmation)
                            native_profile = revision.profile if revision is not None else "unknown"
                            native_gated = deps.settings is not None and deployment_on(
                                deps.settings, "host_call_gate", platform
                            )

                            def native_check() -> None:
                                require_unattended_work(
                                    prepared._native_spec,  # pyright: ignore[reportPrivateUsage]
                                    profile_id=native_profile,
                                    reason="routine",
                                    gated=native_gated,
                                    sandbox=native_policy.allow_builtins,
                                )

                            native_check()

                            async def native_gate(db: AsyncSession | None) -> None:
                                native_check()
                                if native_entry != "mcp_chat":
                                    await owner_gate.check(db)

                            stack.enter_context(unattended_sends(SharedGate(native_gate)))
                        elif watch_row is None:
                            stack.enter_context(unattended_sends(owner_gate))
                        else:
                            # A report rechecks its watch before every send, as on Managed Agents.
                            stack.enter_context(
                                unattended_sends(lambda: authorize_watch(admission, session_id))
                            )
                persistence = await prepared_persistence(
                    deps,
                    admission,
                    tenant_id=tenant_id,
                    platform=platform,
                    thread_id=thread_id,
                    session_id=session_id,
                    mapping_id=mapping_id,
                    operation_key=operation_key,
                    session_ref=session_ref,
                    scope=prepared._scope,  # pyright: ignore[reportPrivateUsage]
                    execution_context=origin_grant,
                    lease_wait=LeaseWait(
                        timeout_s=remaining_s(effective_deadline, now=now()),
                        cancel=attempt_cancel,
                    ),
                )
                active_persistence_cell[0] = persistence
                receivers = snapshot.receiver_bindings if snapshot is not None else ()
                unattended_file_edits = frozenset(
                    (server.name, tool)
                    for server in (
                        deps.settings.mcp_identity.doors
                        if unattended and origin == "routine" and deps.settings is not None
                        else ()
                    )
                    for tool, kind in server.door.tools
                    if may_run_under_sitting(kind)
                )
                if isinstance(posture, PolicyApproval):
                    if receivers:
                        posture = door_posture(
                            posture, receivers=receivers, decide=decide_generated
                        )
                    if room_write is not None and (receivers or has_doors):
                        posture = replace(posture, on_render=finish_writes)
                    if unattended_file_edits:
                        posture = refuse_routine_file_edits(posture, unattended_file_edits)
                own_card_cell[0] = decide_generated
                with persistence.activate():
                    yield posture

    held_back: list[Exception] = []  # What `before_start` raised.

    def starting(check: Callable[[], Awaitable[None]]) -> Callable[[], Awaitable[None]]:
        """`check`, then the caller's own last word."""

        async def run() -> None:
            await check()
            if before_start is not None:
                try:
                    before_start()
                except Exception as error:
                    held_back.append(error)
                    raise

        return run

    async def checked_send() -> None:
        await decide_before_send(deps, prepared.admission, attended=not unattended)()
        if before_send is not None:
            await before_send()

    async def _run() -> RunOutcome:
        confirmed_tools: frozenset[str] = await confirmed_tools_for_tenant(
            deps, tenant_id, prepared.admission.agent.id
        )
        if confirmed_tools:
            revision = prepared.admission.backend_revision
            if (
                revision is not None
                and get_profile(revision.profile).support_for("tool_confirmation") not in SUPPORTED
            ):
                confirmed_tools = frozenset()
        server_urls = {
            s.name: s.url
            for s in session_mcp_servers(
                prepared.admission.agent,
                frozenset(),
                tool_safety=deps.tool_safety,
                public_url=deps.public_url,
                confirmed_tools=confirmed_tools,
                toolset=prepared.admission.toolset,
            )
        }
        trusted_servers = trusted_servers_for(deps.public_url, server_urls)

        @contextlib.asynccontextmanager
        async def relay_token(relay_url: str) -> AsyncIterator[str | None]:
            # For the session this attempt runs on, read when a signed server is first listed.
            from daimon.core.session_ports_compat import retrieve_session_record

            if deps.mcp.jwt_secret is None:
                yield None
                return
            session_id = active_session_id_cell[0]
            scope = admitted_session_scope(
                prepared.admission,
                tenant_id=tenant_id,
                session_id=session_id,
                prepared=prepared._scope,  # pyright: ignore[reportPrivateUsage]
            )
            live = await retrieve_session_record(deps.anthropic, session_id, scope=scope)
            twin = session_relay_token(
                deps.anthropic,
                vault_ids=live.vault_ids,
                account_id=prepared.admission.account_id,
                agent_id=derive_agent_uuid(
                    tenant_id=tenant_id, ma_agent_id=str(prepared.admission.agent.id)
                ),
                jwt_secret=deps.mcp.jwt_secret,
                sessionmaker=deps.sessionmaker,
                scope=scope,
            )
            assert twin is not None  # the secret was checked above
            async with twin(relay_url) as token:
                yield token

        annotations_for = (
            mcp_annotation_lookup(
                server_urls={s.name: s.url for s in prepared.admission.agent.mcp_servers},
                trusted=deps.tool_safety.trusted_annotations,
                token_for=agent_mcp_token_for(
                    deps.sessionmaker,
                    fernet=deps.fernet,
                    tenant_id=tenant_id,
                    agent_id=derive_agent_uuid(
                        tenant_id=tenant_id, ma_agent_id=str(prepared.admission.agent.id)
                    ),
                ),
                relays=await tenant_relay_catalogues(
                    deps.settings.mcp_identity,
                    public_url=deps.public_url,
                    sessionmaker=deps.sessionmaker,
                    tenant_id=tenant_id,
                    agent_name=prepared.admission.agent.name,
                    agent_id=derive_agent_uuid(
                        tenant_id=tenant_id, ma_agent_id=str(prepared.admission.agent.id)
                    ),
                )
                if deps.settings is not None
                else None,
                relay_token=relay_token,
            )
            # Only servers the operator trusts for annotations are read; with
            # none trusted no catalogue is ever listed.
            if deps.tool_safety.enabled and deps.tool_safety.trusted_annotations
            else None
        )
        rules_channel = channel_for_tool_rules(
            platform=platform,
            channel_id=prepared.admission.origin_channel_id,
            private_dm_id=prepared.admission.private_dm_id,
        )
        rule_lookup = agent_rule_lookup(
            deps.sessionmaker,
            tenant_id=tenant_id,
            agent_id=str(prepared.admission.agent.id),
            server_urls={s.name: s.url for s in prepared.admission.agent.mcp_servers},
            also_urls=daimon_endpoint(deps.public_url),
            channel_id=rules_channel,
        )
        if unattended:
            # A wake nobody asked for just now: the one
            # unattended decider, policy on or off, with Daimon's card-only actions
            # refused, never the chat posture's safety-off shortcuts.
            tool_confirmation = PolicyApproval(
                decide=unattended_decider(
                    deps.tool_safety,
                    trusted_servers=trusted_servers,
                    confirmed_tools=confirmed_tools | protected_tools(deps.tool_safety),
                    daimon_rules=True,
                    annotations_for=annotations_for,
                    rules_for=rule_lookup,
                )
            )

            tool_confirmation = capability_posture(
                tool_confirmation, tool_allowlist=_JOB_ALLOWLIST if job_row is not None else None
            )
        else:
            # Deferred: the connection rules import the turn's own machinery.
            from daimon.core.connections.agent_safety import connection_card_lookup

            tool_confirmation = chat_tool_confirmation(
                deps.tool_safety,
                provider_permissions=(
                    prepared.admission.backend_revision is not None
                    and prepared.admission.backend_revision.profile == SELFHOSTED_LOOP.profile_id
                ),
                requester_platform_user_id=external_user_id,
                confirm=confirm_write,
                trusted_servers=trusted_servers,
                asks_before_publishing=prepared.admission.asks_before_publishing,
                page_publish_for=lambda call: admitted_page_publish(
                    deps.sessionmaker, prepared.admission, call
                ),
                person_call_for=lambda call: admitted_person_change(
                    call,
                    platform=platform,
                    human_invocation=bool(
                        prepared.admission.grant and prepared.admission.grant.human_invocation
                    ),
                    helper=bool(prepared.admission.grant and prepared.admission.grant.asked_by),
                ),
                approval_gate_for=lambda: refresh_approval_gate(deps, prepared.admission),
                server_urls=server_urls,
                skill_update_for=skill_update_lookup(deps.sessionmaker, tenant_id=tenant_id),
                connection_card_for=connection_card_lookup(
                    deps.sessionmaker,
                    deps.settings,
                    origin_id=current_origin_id.get(),
                    tenant_id=tenant_id,
                    platform=platform,
                    held=prepared.admission.hold and prepared.admission.hold.channel_id,
                    client=deps.anthropic,
                    admin=prepared.admission.is_admin,
                ),
                own_card_for=own_card,
                confirmed_tools=confirmed_tools,
                daimon_rules=bool(prepared.admission.daimon_rule_tools),
                rules_for=(
                    rule_lookup
                    if deps.tool_safety.enabled and deps.tool_safety.agent_rules
                    else None
                ),
                rule_card_for=(
                    lambda call: (
                        (
                            ToolRuleCardReference(
                                tenant_id=tenant_id,
                                agent_id=str(prepared.admission.agent.id),
                                agent_name=prepared.admission.agent.name,
                                tool_key=call.key,
                                server_url=url,
                                channel_id=rules_channel,
                            )
                            if (
                                url := next(
                                    (
                                        server.url
                                        for server in prepared.admission.agent.mcp_servers
                                        if server.name == call.server_name
                                    ),
                                    None,
                                )
                            )
                            is not None
                            else None
                        )
                        if deps.tool_safety.enabled and deps.tool_safety.agent_rules
                        else None
                    )
                ),
                annotations_for=annotations_for,
            )

        if watch_row is not None:
            from daimon.core.continuity.watch_turn import watch_posture

            tool_confirmation = watch_posture(
                deps.tool_safety,
                rules_for=agent_rule_lookup(
                    deps.sessionmaker,
                    tenant_id=tenant_id,
                    agent_id=str(prepared.admission.agent.id),
                    server_urls={s.name: s.url for s in prepared.admission.agent.mcp_servers},
                    channel_id=channel_for_tool_rules(
                        platform=platform,
                        channel_id=prepared.admission.origin_channel_id,
                        private_dm_id=prepared.admission.private_dm_id,
                    ),
                ),
            )

        ma_session_id = prepared.ma_session_id
        mapping_id = prepared.mapping_id

        action_kwargs: _ProviderActionKwargs = {}
        if (
            not unattended
            and provider_action is not None
            and prepared.admission.backend_revision is not None
            and prepared.admission.backend_revision.profile != "anthropic.managed_agents"
        ):
            action_kwargs["provider_actions"] = ProviderActionApproval(
                requester=ProviderActionRequester(platform, thread_id, external_user_id),
                deadline=effective_deadline,
                timeout=timedelta(seconds=deps.tool_safety.confirmation_timeout_s),
                cancel=cancel,
                hook=provider_action,
                now=now,
            )

        last_check = LastCheck()

        async def check_watch_delivery() -> None:
            assert watch_row is not None
            try:
                await authorize_watch(prepared.admission, ma_session_id, last_check=last_check)
            except asyncio.CancelledError:
                raise
            except AdmissionDenied as refusal:
                if is_decided(refusal):
                    cancel.set()
                raise

        delivery = (
            OutputAuthorization(check_watch_delivery, asks_again_when_undecided=True)
            if watch_row is not None
            else None
        )
        # Gate A: every turn in a room checks the room's audience before each post and edit.
        audience_guard = _install_audience_gate(
            deps,
            tenant_id=tenant_id,
            platform=platform,
            admission=prepared.admission,
            lifecycle=lifecycle,
            prior=delivery or getattr(lifecycle, "output_authorization", None),
            space_binding=prepared.space_binding,
        )
        guard = audience_guard or delivery
        if delivery is not None:
            install = getattr(lifecycle, "set_output_authorization", None)
            if install is not None:
                cast(Callable[[OutputAuthorization], None], install)(delivery)
        first_attempt = _DeferredFailureLifecycle(
            inner=lifecycle,
            authorize_final=delivery.check if delivery is not None else None,
            last_check=last_check,
        )
        superseded: BindingSuperseded | None = None
        try:
            async with persisted(
                prepared.admission,
                ma_session_id,
                mapping_id,
                prepared.session_ref,
                snapshot=prepared.snapshot,
                confirmation=tool_confirmation,
                backend=prepared.backend,
                scope=prepared._scope,  # pyright: ignore[reportPrivateUsage]
            ) as attempt_confirmation:
                with output_authorization(guard):
                    try:
                        state = await run_turn(
                            **_turn_port_kwargs(
                                deps,
                                prepared.admission,
                                ma_session_id,
                                tenant_id=tenant_id,
                                provider_backend=prepared.backend,
                                provider_session=prepared.session_ref,
                                provider_runtime=prepared.runtime,
                                provider_scope=prepared._scope,  # pyright: ignore[reportPrivateUsage]
                            ),
                            anthropic=deps.anthropic,
                            session_id=ma_session_id,
                            user_message=_frame_user_message(
                                prefix=prefix + await briefing(prepared.admission, cancel),
                                message=with_memory_prefix(user_message, repo_memory),
                                context=context,
                                origin=origin,
                            ),
                            lifecycle=first_attempt,
                            cancel=cancel,
                            render_interval_s=render_interval_s,
                            billing=prepared_billing(prepared, tenant_id=tenant_id),
                            tool_confirmation=attempt_confirmation,
                            **action_kwargs,
                            image_blocks=image_blocks,
                            system_blocks=prepared.continuity.system_blocks,
                            context_hook=context_hook_for(
                                prepared.admission, prepared.session_model_id
                            ),
                            before_send=starting(
                                checked_send
                                if before_send is not None
                                else decide_before_send(
                                    deps, prepared.admission, attended=not unattended
                                )
                            ),
                            send_guard=lambda: session_mutation_fence(
                                deps.sessionmaker, ma_session_id
                            ),
                        )
                        if state.error is None and state.termination == TerminationReason.COMPLETED:
                            await _record_memory_state(
                                deps,
                                tenant_id=tenant_id,
                                session_id=ma_session_id,
                                session_provider=prepared.session_ref.provider
                                if prepared.session_ref
                                else MANAGED_AGENTS.provider,
                                prefix=repo_memory,
                            )
                        if delivery is not None:
                            await first_attempt.flush_held_failure()
                    finally:
                        if delivery is not None:
                            delivery.close()
        except BindingSuperseded as error:
            # The holder replaced this turn's session while it queued: the recovery
            # below adopts that replacement instead of running on the stale one.
            superseded = error
            state = TurnState(error=TurnError(kind="upstream", message=str(error)))

        if not (
            (superseded is not None or _is_dead_session(state))
            and before_send is None
            and watch_row is None
            and mapping_id is not None
            and (
                prepared.admission.backend_revision is None
                or prepared.admission.backend_revision.profile == "anthropic.managed_agents"
            )
        ):
            if superseded is not None:
                raise superseded
            await first_attempt.flush_held_failure()
            if first_attempt.unconfirmed:
                cancel.set()
            return RunOutcome(
                state=first_attempt.outcome(state),
                ma_session_id=ma_session_id,
                mapping_id=mapping_id,
                recovered=False,
                continuity=prepared.continuity,
                refusal=first_attempt.refusal,
            )

        # A cancel already signalled by the time we'd start recovery
        # means the user asked to stop before we ever attempted a second full
        # agentic turn -- running one anyway would bill work nobody wanted.
        # Abort recovery and surface the withheld first-attempt failure as
        # the final outcome, same shape as the non-recoverable branch above.
        if cancel.is_set():
            await first_attempt.flush_held_failure(TerminationReason.RECOVERY_CANCELLED)
            return RunOutcome(
                state=replace(state, termination=TerminationReason.RECOVERY_CANCELLED),
                ma_session_id=ma_session_id,
                mapping_id=mapping_id,
                recovered=False,
                continuity=prepared.continuity,
            )

        # If recovery itself blows up, the withheld failure is the only thing
        # the user would ever see -- without this the embed sits on "thinking"
        # forever, which is the exact failure mode this module exists to
        # prevent. Re-raise: the caller still needs to know recovery broke.
        try:
            recovery = await _replace_dead_session(
                deps,
                prepared,
                tenant_id=tenant_id,
                platform=platform,
                thread_id=thread_id,
                dead_session_id=ma_session_id,
                dead_mapping_id=mapping_id,
                marker=marker,
            )
            new_session_id = recovery.ma_session_id
            new_mapping_id = recovery.mapping_id
            loss_transfer_kind = recovery.transfer_kind
            previous_session = recovery.previous_session

            active_session_id_cell[0] = new_session_id
            active_mapping_id_cell[0] = new_mapping_id
            active_persistence_cell[0] = None
            own_card_cell[0] = None
            recovered_cell[0] = True
            if recovery.clean_start and crossings is not None:
                crossings.append(len(SEND_SUCCEEDED.get() or ()))

            # The session this turn was bound to is gone, so whatever the bind
            # decided has been overtaken: this is a replacement after a loss.
            # No files cross -- a bundle the bind mounted was mounted on the
            # session that just died -- but the conversation still can, quoted,
            # when MA only archived the old session rather than deleting it.
            # `transcript` when that read worked, `history` when it did not --
            # the same two rungs `workspace_transfer` walks, so the copy means
            # the same thing on both paths.
            #
            # An adopted replacement was framed by the turn that created it;
            # telling it about the same loss a second time would only repeat
            # the quoted conversation, so this turn sends its message bare.
            if recovery.adopted or recovery.clean_start:
                loss_user_prefix = ""
                loss_system_blocks: tuple[BetaManagedAgentsSystemContentBlockParam, ...] = ()
            else:
                loss_framing = render_lost_workspace_framing(
                    model_id=recovery.model_id,
                    previous_session=previous_session,
                )
                loss_user_prefix = loss_framing.user_prefix
                if recovery.skill_notice is not None:
                    loss_user_prefix = "\n\n".join(
                        text for text in (loss_user_prefix, recovery.skill_notice) if text
                    )
                loss_system_blocks = (
                    loss_framing.system.blocks if loss_framing.system is not None else ()
                )
            continuity_cell[0] = replace(
                prepared.continuity,
                state="replaced" if recovery.clean_start else "replaced_after_loss",
                clean_start=recovery.clean_start,
                transfer_kind=loss_transfer_kind,
                user_prefix=loss_user_prefix,
                system_blocks=loss_system_blocks,
            )
            # Kept before anything else can fail, so a replacement this turn never
            # reaches still tells its next turn which skills it can load.
            notice_claim = (
                await _keep_recovery_notice(
                    deps,
                    tenant_id=tenant_id,
                    session_id=new_session_id,
                    account_id=(recovery.admission or prepared.admission).account_id,
                    origin=origin_now(
                        recovery.admission or prepared.admission,
                        (
                            recovery.snapshot.space_binding
                            if recovery.snapshot is not None
                            else prepared.space_binding
                        ),
                    ),
                    notice=recovery.skill_notice,
                )
                if not recovery.adopted and recovery.skill_notice is not None
                else None
            )

            # Bill the REPLACEMENT's own model: it froze the responder agent as
            # it stands now, which need not be what the dead session ran.
            new_record = bind_recorder(
                deps,
                tenant_id=tenant_id,
                external_user_id=external_user_id,
                ma_session_id=new_session_id,
                model_id=recovery.model_id,
                channel_id=(recovery.admission or prepared.admission).budget_channel_id,
                agent_id=(recovery.admission or prepared.admission).agent.id,
            )

            active_record_cell[0] = new_record
            active_admission_cell[0] = recovery.admission or prepared.admission
            # The replacement's lines name its own model; `run_prepared_turn`'s
            # reset still restores the caller's values afterwards.
            structlog.contextvars.bind_contextvars(model=recovery.model_id)

            log.info(
                "turn.session_recovered",
                old_session_id=ma_session_id,
                new_session_id=new_session_id,
                old_mapping_id=str(mapping_id),
                new_mapping_id=str(new_mapping_id),
                adopted=recovery.adopted,
                thread_id=thread_id,
            )

            # The bind's own framing is deliberately dropped here: it
            # describes a workspace that no longer exists, and on the full
            # rung it points at a bundle mounted on the session that just
            # died. What goes instead is this loss's own framing -- daimon's
            # words on the privileged channel where the replacement's model
            # takes one, the quoted conversation always in the user message.
            recovered_space = (
                recovery.snapshot.space_binding
                if recovery.snapshot is not None
                else prepared.space_binding
            )
            # The first send took a hand-off's queued words; the room may refuse them now.
            handoff_left_out = (
                continues is not None
                and handoff_work_may_cross(continues, destination=prepared.space_binding)
                and not handoff_work_may_cross(continues, destination=recovered_space)
            )
            fresh_controls = recovery.clean_start or handoff_left_out
            told_state = continuity_cell[0].session_state()
            if handoff_left_out:
                reseed = HANDOFF_WORK_LEFT_OUT
                told_state = told_state.model_copy(
                    update={"lost": (*told_state.lost, HANDOFF_WORK_LOSS)}
                )
            elif recovery.clean_start:
                reseed = clean_user_message if clean_user_message is not None else user_message
            else:
                reseed = await reseed_user_message()
            # A replacement needs the full state even if the old session already
            # had it. Reuse this turn's single read, only for the same principal
            # and repo-binding agent under an equally eligible admission.
            recovery_admission = recovery.admission or prepared.admission
            recovery_memory = (
                memory_state.rendered
                if (
                    recovery_admission.agent.id == prepared.admission.agent.id
                    and recovery_admission.account_id == prepared.admission.account_id
                    and recovery_admission.shared_owner == prepared.admission.shared_owner
                    and recovery_admission.hold is None
                    and not recovery_admission.shared_channel
                    and not recovery_admission.source_shared
                )
                else ""
            )
            fresh_cancel = asyncio.Event()
            new_lifecycle = recovery_lifecycle(fresh_cancel)
            # Mirror a LATE cancel on the ORIGINAL event into
            # `fresh_cancel` for the duration of the recovery turn -- see
            # `_mirror_cancel`'s docstring for the window this closes.
            mirror_task = asyncio.create_task(
                _mirror_cancel(cancel, fresh_cancel), name="turn.cancel_mirror"
            )
            notice_claiming = SEND_CLAIM.set(notice_claim) if notice_claim is not None else None
            call_results = initial_send_prefix.get()
            leaving_results = (
                initial_send_prefix.set(_call_results_left_out(call_results))
                # An attempted send already ran them; otherwise they run in the room as it is.
                if recovery.clean_start and call_results is not None and SEND_ATTEMPTED.get()
                else None
            )
            try:
                sent = SEND_ATTEMPTED.get()
                async with persisted(
                    recovery.admission or prepared.admission,
                    new_session_id,
                    new_mapping_id,
                    snapshot=recovery.snapshot,
                    attempt_cancel=fresh_cancel,
                    allow_read_stamp=recovery.can_carry_read_stamp(
                        superseded=superseded is not None, sent=sent
                    ),
                    confirmation=tool_confirmation,
                ) as recovery_confirmation:
                    controls = ""
                    if fresh_controls and (origin_id := current_origin_id.get()) is not None:
                        async with deps.sessionmaker() as db:
                            current_origin = await get_live_origin(
                                db,
                                origin_id=origin_id,
                                tenant_id=tenant_id,
                                platform=platform,
                                now=datetime.now(UTC),
                            )
                        if (
                            current_origin is not None
                            and current_origin.account_id == recovery_admission.account_id
                            and current_origin.thread_id == thread_id
                        ):
                            controls = (
                                render_turn_origin(
                                    _origin_under(current_origin, recovery_admission),
                                    # A held turn has no admin standing (`admit`).
                                    effective_is_admin=recovery_admission.is_admin
                                    and recovery_admission.hold is None,
                                    features=recovery_admission.features,
                                    session_state=told_state,
                                    private=dm_private_run.get(),
                                )
                                + "\n"
                            )
                    if fresh_controls:
                        # One control block: the message's own when it brought one.
                        own = request_text is None and reseed.startswith("<turn_controls>")
                        reseed = reseed if own else controls + reseed
                        if own or omitted_summary:
                            reseed = with_session_loss(reseed, told_state, list(omitted_summary))
                    reseeded_message = _frame_user_message(
                        prefix=(
                            await briefing(recovery_admission, fresh_cancel)
                            if recovery.clean_start
                            else plans
                            + sources
                            + loss_user_prefix
                            + await briefing(recovery_admission, fresh_cancel)
                        ),
                        message=(
                            reseed
                            if recovery.clean_start
                            else with_memory_prefix(reseed, recovery_memory)
                        ),
                        context="" if recovery.clean_start else context,
                        origin=origin,
                    )
                    mark = SEND_ATTEMPTED.get()
                    sends_before = len(mark) if mark is not None else 0
                    recovery_guard = _install_audience_gate(
                        deps,
                        tenant_id=tenant_id,
                        platform=platform,
                        admission=recovery.admission or prepared.admission,
                        lifecycle=new_lifecycle,
                        prior=getattr(new_lifecycle, "output_authorization", None),
                        space_binding=recovered_space,
                    )
                    with (
                        output_authorization(recovery_guard)
                        if recovery_guard is not None
                        else contextlib.nullcontext()
                    ):
                        recovered_state = await run_turn(
                            **_turn_port_kwargs(
                                deps,
                                recovery.admission or prepared.admission,
                                new_session_id,
                                tenant_id=tenant_id,
                            ),
                            anthropic=deps.anthropic,
                            session_id=new_session_id,
                            user_message=reseeded_message,
                            lifecycle=new_lifecycle,
                            cancel=fresh_cancel,
                            render_interval_s=render_interval_s,
                            billing=Billed(record=new_record),
                            tool_confirmation=recovery_confirmation,
                            image_blocks=image_blocks,
                            system_blocks=loss_system_blocks,
                            context_hook=context_hook_for(
                                recovery.admission or prepared.admission, recovery.model_id
                            ),
                            # Reseeding and opening the stream await platform and MA
                            # calls after recovery's last decision.
                            before_send=starting(
                                decide_before_send(
                                    deps,
                                    recovery.admission or prepared.admission,
                                    attended=not unattended,
                                )
                            ),
                            send_guard=lambda: session_mutation_fence(
                                deps.sessionmaker, recovery.ma_session_id
                            ),
                        )
                    if (
                        recovered_state.error is None
                        and recovered_state.termination == TerminationReason.COMPLETED
                    ):
                        await _record_memory_state(
                            deps,
                            tenant_id=tenant_id,
                            session_id=new_session_id,
                            session_provider=MANAGED_AGENTS.provider,
                            prefix=recovery_memory,
                        )
            finally:
                if notice_claiming is not None:
                    SEND_CLAIM.reset(notice_claiming)
                if leaving_results is not None:
                    initial_send_prefix.reset(leaving_results)
                await cancel_and_drain(mirror_task)
        except Exception as exc:
            if exc in held_back:  # The caller ends this turn; the recovery did not fail.
                first_attempt.discard_held_failure()
                raise
            if isinstance(exc, AdmissionDenied) and exc.reason == "membership_unavailable":
                first_attempt.discard_held_failure()
                if (observation := current_outcome.get()) is not None:
                    observation.finish(error=exc)
                raise
            if (observation := current_outcome.get()) is not None:
                observation.finish(error=exc, reason=TerminationReason.RECOVERY_FAILED)
            await first_attempt.flush_held_failure(TerminationReason.RECOVERY_FAILED)
            raise

        return RunOutcome(
            state=recovered_state,
            ma_session_id=new_session_id,
            mapping_id=new_mapping_id,
            recovered=True,
            continuity=continuity_cell[0],
            loss_told=recovery.adopted or (mark is not None and len(mark) > sends_before),
        )

    async def _run_within_ceiling() -> RunOutcome:
        from daimon.core.stores.thread_sessions import retire_ceiling_mapping
        from daimon.core.turn.persistence import before_lease_release

        ceiling = asyncio.timeout(remaining_s(effective_deadline, now=now()))

        async def retire_mapping(lease: Lease | None) -> None:
            mapping_id = active_mapping_id_cell[0]
            if mapping_id is None:
                return
            try:
                await retire_ceiling_mapping(
                    deps.sessionmaker,
                    id=mapping_id,
                    ma_session_id=active_session_id_cell[0],
                    lease=lease,
                )
            except Exception as exc:
                log.warning(
                    "turn.ceiling_retirement_failed",
                    mapping_id=str(mapping_id),
                    error_class=type(exc).__name__,
                )

        async def retire_before_release(
            persistence: TurnPersistence, lease: Lease, timed_out: bool
        ) -> None:
            if (
                (ceiling.expired() or timed_out)
                and persistence is active_persistence_cell[0]
                and persistence.lease_acquired
            ):
                await retire_mapping(lease)

        token = before_lease_release.set(retire_before_release)
        try:
            async with ceiling:
                return await _run()
        except TimeoutError:
            active_session_id = active_session_id_cell[0]
            active_mapping_id = active_mapping_id_cell[0]
            recovered = recovered_cell[0]
            err = ceiling_error()

            log.error(
                "turn.ceiling_exceeded",
                phase="run_prepared_turn",
                session_id=active_session_id,
                mapping_id=str(active_mapping_id) if active_mapping_id is not None else None,
                thread_id=thread_id,
                platform=platform,
                deadline=effective_deadline.isoformat(),
            )

            if active_persistence_cell[0] is None:
                await retire_mapping(None)

            ceiling_state = TurnState(error=err, termination=TerminationReason.CEILING)
            try:
                await lifecycle.on_terminal_failure(ceiling_state, err)
            except Exception as render_err:
                # Rendering is delivery, not correctness -- a broken adapter hook
                # must not mask the ceiling error itself.
                log.warning("turn.ceiling_render_failed", error=str(render_err))

            return RunOutcome(
                state=ceiling_state,
                ma_session_id=active_session_id,
                mapping_id=active_mapping_id,
                recovered=recovered,
                continuity=continuity_cell[0],
            )
        finally:
            before_lease_release.reset(token)

    # Set for the whole turn, so anything inside it (a card posted mid-turn, in this
    # task or one it starts) reads the deadline and never promises a time past it.
    deadline_token = current_turn_deadline.set(effective_deadline)
    try:
        outcome = await _run_within_ceiling()
    finally:
        current_turn_deadline.reset(deadline_token)
    # Turn end: anything this session billed nowhere -- calls MA made while no
    # worker was streaming it (an earlier turn whose worker died), while no
    # stream generation was attached, or before a ceiling cut the turn off.
    active_admission = active_admission_cell[0]
    revision = active_admission.backend_revision
    persistence = active_persistence_cell[0]
    # Leave usage to the holder's stream and end-of-turn settlement if we never took the lease.
    ended_before_lease = (
        outcome.termination is TerminationReason.CEILING
        if persistence is None
        else not persistence.lease_acquired
    )
    if not ended_before_lease and (
        revision is None or revision.profile == "anthropic.managed_agents"
    ):
        await _settle(
            deps,
            session_id=active_session_id_cell[0],
            scope=admitted_session_scope(
                active_admission, tenant_id=tenant_id, session_id=active_session_id_cell[0]
            ),
            record=cast(UsageRecorder, active_record_cell[0]),
        )
    return replace(
        outcome,
        admission=active_admission,
        outputs=None
        if outcome.refusal is not None
        else turn_output_runtime(
            deps, active_admission, active_session_id_cell[0], prepared, tenant_id=tenant_id
        ),
    )
