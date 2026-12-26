"""Non-interactive turn execution.

Open a fresh MA session, then delegate the drain to the core turn driver
(`daimon.core.turn.driver.run_turn`), returning the complete final message.
A routine turn inherits the driver's full liveness story — status-checked
eventless-cycle reconnect, the per-call read timeout, the cancel race,
the hardened render error policy — instead of a bespoke bare drain
loop, and answers tool confirmations via `unattended_posture`.

A routine/headless turn is bounded end to end by the core per-turn ceiling
(`daimon.core.turn.ceiling`: 45 minutes, or a shorter unattended run limit set at the run's
place): one shared deadline covers BOTH
session assembly (the `agent`/`environment` retrieve calls plus
`create_session`) and the delegated drain, mirroring how the chat path
splits its own ceiling coverage between `bind_session` and
`run_prepared_turn`. `deadline` is fail-safe like those two sites: a caller
that passes none (every caller today, including the scheduler's `_fire`)
still gets that deadline computed here (`unattended_ceiling_s`). A breach
during assembly is raised as `TurnError(kind="ceiling")`; a breach during
the drain comes back the same way via the driver's own `state.error` and
this function's existing `if state.error is not None: raise state.error`.
Either way it reaches the scheduler's `_fire_guarded` boundary as
`"TurnError: ceiling: ..."` via `_record_fire_error`, not the adapter's own
bespoke `"timeout: exceeded Ns"` string — the scheduler's `dispatch_timeout_s`
is strictly above `LONGEST_TURN_CEILING_S` and exists only as an outer process
guard that this ceiling always fires ahead of.

Used by `daimon.adapters.scheduler` for routine fires and by
`daimon.core.smoke` for the post-deploy smoke turn.

Session assembly is delegated to `create_session` in `daimon.core.sessions`
(the same collapse that unified the MCP `start_turn` path) — this is the
single source of truth for vault/PAT/env-mount/repo-resource assembly AND
the `daimon_tenant`/`daimon_account` metadata stamp that
`daimon.core.usage_sweep.session_billing` requires to bill a session.
`run_turn` keeps its string `agent_id`/`environment_id` signature (the
scheduler only has ids) and bridges to `create_session`'s SDK-object
signature via neutral agent/environment retrieval ports and the M0 SDK codecs
(mirrors `daimon.adapters.cli.sessions_bootstrap`). An optional
`model_override` applies only to the new session; it never updates the stored
agent.

Per `guideline:architecture` "Error propagation" the runner does not
swallow exceptions: `httpx.HTTPError`, `anthropic.APIError`, and a failed
turn's `TurnState.error` (raised as-is, a `TurnError`) all propagate to the
caller (the scheduler's `_fire_one`, which is the boundary).
"""

from __future__ import annotations

import asyncio
import functools
import time
import uuid
from collections.abc import Awaitable, Callable, Sequence
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Final

import anthropic
import structlog
from anthropic import APIError, AsyncAnthropic
from anthropic.types.beta import BetaManagedAgentsAgent, BetaManagedAgentsSession
from anthropic.types.beta.sessions.beta_managed_agents_span_model_request_end_event import (
    BetaManagedAgentsSpanModelRequestEndEvent,
)
from cryptography.fernet import MultiFernet
from daimon.core.agent_mcp_credentials import McpVaultIds, sync_session_vault
from daimon.core.call_place import CallPlace
from daimon.core.channel_backend import backend_refusal_causes
from daimon.core.channel_skills import skill_room
from daimon.core.config import (
    GithubAppSettings,
    McpSettings,
    RepoMemorySettings,
    Settings,
)
from daimon.core.context_prompt import TurnContext, context_prompt
from daimon.core.door_creation import DoorFallback, SessionMount
from daimon.core.features.model_input import DEFAULT_TOOLSET, turn_limit_minutes
from daimon.core.features.session_identity import DEFAULT_IDENTITY
from daimon.core.features.snapshot import FeaturePlace, resolve_features
from daimon.core.features.toolset import place_session
from daimon.core.github_app_session import close_headless_app_session
from daimon.core.lead_intake_execution import WorkflowExecution, current_intake_execution
from daimon.core.model_presets import model_choice_id
from daimon.core.mux_backend import managed_agents, resource_ref, resource_scope
from daimon.core.mux_compat import legacy_call, sdk_agent, sdk_environment
from daimon.core.output_runtime import OutputRuntime
from daimon.core.routine_files import LANE_UNLISTED, file_key, skipped_entry_key
from daimon.core.routine_sandbox import RoutineSandbox, run_matches_pin
from daimon.core.routine_sandbox import builtins_allowed as _routine_builtins_allowed
from daimon.core.rule_views import RoutineOrigin
from daimon.core.session_ports_compat import retrieve_session_record
from daimon.core.session_snapshot import DeclaredReceiver, MaSkill
from daimon.core.sessions import create_session
from daimon.core.stores import access_policy as policy_store
from daimon.core.tool_safety import ToolCall, ToolSafetyPolicy
from daimon.core.turn.approvals import daimon_rule_tools_for, door_posture
from daimon.core.turn.ceiling import (
    TURN_CEILING_S,
    ceiling_error,
    limit_ceiling_s,
    remaining_s,
    turn_deadline,
)
from daimon.core.turn.driver import run_turn as drive_turn
from daimon.core.turn.driver import unattended_sends
from daimon.core.turn.lifecycle import TurnLifecycle
from daimon.core.turn.outcomes import TurnObservation, current_outcome
from daimon.core.turn.persistence import MutationRetry, TurnPersistence, current_persistence
from daimon.core.turn.posture import (
    Billed,
    BillingExempt,
    BillingPosture,
    ExemptReason,
    PolicyApproval,
    ToolConfirmationResult,
)
from daimon.core.turn.session_skills import read_blip
from daimon.core.turn.state import TurnState, extract_final_response
from daimon.core.turn.termination import TerminationReason
from daimon.core.turn.unattended import (
    owner_principal_check,
    session_gate,
    unattended_posture,
)
from daimon.core.turn.unattended_capabilities import (
    StepTools,
    UnattendedEntryPoint,
    protected_tools,
    session_reads_windows,
)
from daimon.core.turn.web_search_sources import claude_searches, sources_prefix
from daimon.core.turn_hold import TurnHold
from daimon.core.usage_recording import WebSearchCall
from mux.contracts.ids import ChannelRef, ThreadRef
from mux.contracts.resources import ProviderBinding
from mux.errors import MuxError, ScopeViolation
from mux.profiles import MANAGED_AGENTS
from mux.state.lease import Slot
from mux.state.memory import MemoryStateStore
from mux.state.mutation_retry import MutationRetryPolicy
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

if TYPE_CHECKING:
    from daimon.core.membership import MembershipResolver

    pass

log = structlog.get_logger(__name__)


@dataclass
class LaneFiles:
    """The `file_key`s of what a step's lane held before its first turn: earlier visits',
    failed and parked steps' files alike. `take` saves them, once, as that turn lists them."""

    keys: frozenset[str] = frozenset()
    take: Callable[[frozenset[str]], Awaitable[None]] | None = None

    async def snapshot(self, outputs: OutputRuntime | None) -> None:
        """Before the step's first send: list the lane's session (None: a new one) and save
        it. A failed listing saves what the step already knew: it may take an earlier
        step's files, never drop its own on a retry."""
        if self.take is None:
            return
        try:
            listed = await outputs.list_outputs() if outputs is not None else ()
            skipped = outputs.skipped_output_entries if outputs is not None else ()
        except (MuxError, anthropic.APIError) as error:
            log.warning("workflow.lane_snapshot_failed", causes=backend_refusal_causes(error))
            listed = ()
            skipped = ()
            self.keys |= {LANE_UNLISTED}
        self.keys |= {file_key(meta.id) for meta in listed}
        self.keys |= {skipped_entry_key(path, kind) for path, kind in skipped}
        await self.take(self.keys)
        self.take = None


@dataclass(frozen=True)
class StepTurn:
    """A workflow step's turn (`daimon.core.workflows.agent_step`)."""

    tools: StepTools
    #: Wraps the unattended decider with the step's grant, tools and writes.
    decide: Callable[[PolicyApproval], PolicyApproval]
    workflow_run_id: uuid.UUID
    workflow_step_id: uuid.UUID
    #: Called with the session id before the first send, so a crash can reattach.
    on_session: Callable[[str], Awaitable[None]]
    #: Reattach to the session's turn in flight (a lost worker's) instead of sending.
    resume: bool = False
    #: The turn so far, every render and at the end: the step's live activity.
    on_render: Callable[[TurnState], Awaitable[None]] | None = None
    #: Library skills the step pins; a new session adds those its agent lacks.
    skills: Sequence[MaSkill] = ()
    #: What the step's lane held before its first turn, which the step never takes.
    before: LaneFiles = field(default_factory=lambda: LaneFiles())
    #: The writes its lane's steps name in `writes_to`: the only ones of a data server its
    #: session shows (`agent_step.lane_writes`).
    granted: frozenset[str] = frozenset()
    #: Whether a step of its lane names a data server's tool: no session is made without one.
    needs_data: bool = False


#: Why such a step doesn't start. It tries again.
NO_DATA_SERVER: Final = "This step couldn't reach the company data it uses."


def _step_skills(agent: BetaManagedAgentsAgent, pinned: Sequence[MaSkill]) -> list[MaSkill]:
    """A step's pinned skills its agent does not hold, as many as the session has room for."""
    held = {s.skill_id for s in agent.skills}
    return [s for s in pinned if s.skill_id not in held][: skill_room(agent)]


class _NoOpLifecycle(TurnLifecycle):
    """A headless turn has no surface to render to, so every delivery hook
    is a no-op. Inherits `TurnLifecycle`'s own default no-op bodies for the
    four optional hooks (`on_sse_event`/`on_reconnect`/`on_rate_limited`/
    `on_interrupt_sent`); only the three mandatory ones are overridden here.

    Failures are NOT raised from here. `run_turn` (below) inspects
    `TurnState.error` after the driver's `run_turn` returns and raises then —
    the driver's own finalizer/render machinery deliberately folds failures
    into `TurnState.error` rather than raising (RESEARCH.md Open Question 2),
    and a lifecycle hook that raised would fight that design from inside the
    driver's own pump.
    """

    def __init__(
        self,
        *,
        on_result: Callable[[TurnState], Awaitable[None]] | None = None,
        on_render: Callable[[TurnState], Awaitable[None]] | None = None,
    ) -> None:
        self._on_result = on_result
        self._on_render = on_render

    async def on_render(self, state: TurnState) -> None:
        if self._on_render is not None:
            await self._on_render(state)

    async def on_terminal_success(self, state: TurnState) -> None:
        await self.on_render(state)
        if self._on_result is not None and state.termination == TerminationReason.COMPLETED:
            await self._on_result(state)

    async def on_terminal_failure(self, state: TurnState, err: Exception) -> None:
        await self.on_render(state)


def _assert_satisfies_turn_lifecycle(lifecycle: TurnLifecycle) -> None:
    """Static-typing guard: `_NoOpLifecycle` satisfies `TurnLifecycle`.

    Runtime no-op; pyright's structural check on the parameter type is what
    matters here, mirroring `daimon.testing.turn_fakes.assert_lifecycle`.
    """
    del lifecycle


_assert_satisfies_turn_lifecycle(_NoOpLifecycle())


async def unattended_ceiling_s(
    session_factory: async_sessionmaker[AsyncSession] | None,
    feature_settings: Settings | None,
    *,
    tenant_id: uuid.UUID | None,
    agent_id: str,
    platform: str | None,
    channel_id: str | None,
    thread_id: str | None,
) -> float:
    """How long an unattended run may take: the unattended run limit at its place, else the
    built-in 45 minutes (a run without a workspace has no place to read one), never past
    `LONGEST_TURN_CEILING_S`."""
    if session_factory is None or tenant_id is None:
        return TURN_CEILING_S
    place = FeaturePlace.of(
        tenant_id,
        platform or "routine",
        channel_id,
        thread_id,
        agent_id=agent_id,
        backend=MANAGED_AGENTS.provider,
    )
    snapshot = await resolve_features(
        session_factory, feature_settings, place, keys=("unattended_time_limit",)
    )
    return limit_ceiling_s(turn_limit_minutes(snapshot, unattended=True))


async def run_turn(
    *,
    anthropic: AsyncAnthropic,
    agent_id: str,
    environment_id: str,
    trigger_message: str,
    origin: TurnContext = "routine",
    mcp_settings: McpSettings | None = None,
    repo_memory: RepoMemorySettings | None = None,
    account_id: uuid.UUID | None = None,
    usage_record_factory: Callable[[str, str], Callable[..., Awaitable[object]]] | None = None,
    tenant_id: uuid.UUID | None = None,
    agent_uuid: uuid.UUID | None = None,
    session_factory: async_sessionmaker[AsyncSession] | None = None,
    fernet: MultiFernet | None = None,
    github_fallback_pat: str | None = None,
    github_app_id: str | None = None,
    github_app_private_key: str | None = None,
    agent_github_app: GithubAppSettings | None = None,
    github_mcp_router: bool = False,
    deadline: datetime | None = None,
    tool_safety: ToolSafetyPolicy,
    on_state: Callable[[TurnState], None] | None = None,
    on_session: Callable[[str], None] | None = None,
    budget_channel_id: str | None = None,
    origin_place: RoutineOrigin | None = None,
    model_override: str | None = None,
    sandbox: RoutineSandbox | None = None,
    platform: str | None = None,
    hold: TurnHold | None = None,
    personal_memory: bool = False,
    feature_settings: Settings | None = None,
    runs_as_user: str | None = None,
    membership_resolver: MembershipResolver | None = None,
    routine_id: uuid.UUID | None = None,
    session_id: str | None = None,
    step: StepTurn | None = None,
    routine_destination: str | None = None,
    unattended_room: CallPlace | None = None,
    step_dm_channel: str | None = None,
    mcp_vault_ids: McpVaultIds | None = None,
) -> str:
    observation = current_outcome.get()
    owns_observation = observation is None
    if observation is None and session_factory is not None:
        observation = TurnObservation(session_factory, tenant_id, "headless", origin=origin)
    if observation is None:
        return await run_turn_impl(
            anthropic=anthropic,
            agent_id=agent_id,
            environment_id=environment_id,
            trigger_message=trigger_message,
            origin=origin,
            mcp_settings=mcp_settings,
            repo_memory=repo_memory,
            account_id=account_id,
            usage_record_factory=usage_record_factory,
            tenant_id=tenant_id,
            agent_uuid=agent_uuid,
            session_factory=session_factory,
            fernet=fernet,
            github_fallback_pat=github_fallback_pat,
            github_app_id=github_app_id,
            github_app_private_key=github_app_private_key,
            agent_github_app=agent_github_app,
            github_mcp_router=github_mcp_router,
            deadline=deadline,
            tool_safety=tool_safety,
            on_state=on_state,
            on_session=on_session,
            budget_channel_id=budget_channel_id,
            origin_place=origin_place,
            model_override=model_override,
            sandbox=sandbox,
            platform=platform,
            hold=hold,
            personal_memory=personal_memory,
            feature_settings=feature_settings,
            runs_as_user=runs_as_user,
            membership_resolver=membership_resolver,
            routine_id=routine_id,
            session_id=session_id,
            step=step,
            routine_destination=routine_destination,
            unattended_room=unattended_room,
            step_dm_channel=step_dm_channel,
            mcp_vault_ids=mcp_vault_ids,
        )
    observation.agent_id = agent_id
    observation.account_id = account_id
    observation.origin = origin
    try:
        with observation.activate():
            result = await run_turn_impl(
                anthropic=anthropic,
                agent_id=agent_id,
                environment_id=environment_id,
                trigger_message=trigger_message,
                origin=origin,
                mcp_settings=mcp_settings,
                repo_memory=repo_memory,
                account_id=account_id,
                usage_record_factory=usage_record_factory,
                tenant_id=tenant_id,
                agent_uuid=agent_uuid,
                session_factory=session_factory,
                fernet=fernet,
                github_fallback_pat=github_fallback_pat,
                github_app_id=github_app_id,
                github_app_private_key=github_app_private_key,
                agent_github_app=agent_github_app,
                github_mcp_router=github_mcp_router,
                deadline=deadline,
                tool_safety=tool_safety,
                on_state=on_state,
                on_session=on_session,
                budget_channel_id=budget_channel_id,
                origin_place=origin_place,
                model_override=model_override,
                sandbox=sandbox,
                platform=platform,
                hold=hold,
                personal_memory=personal_memory,
                feature_settings=feature_settings,
                runs_as_user=runs_as_user,
                membership_resolver=membership_resolver,
                routine_id=routine_id,
                session_id=session_id,
                step=step,
                routine_destination=routine_destination,
                unattended_room=unattended_room,
                step_dm_channel=step_dm_channel,
                mcp_vault_ids=mcp_vault_ids,
            )
    except BaseException as exc:
        # The enclosing scheduler owns its deadline and classifies wait_for cancellation.
        if owns_observation or not isinstance(exc, asyncio.CancelledError):
            observation.finish(error=exc)
        raise
    return result


def _outside_turn_persistence[**P, R](run: Callable[P, Awaitable[R]]) -> Callable[P, Awaitable[R]]:
    """Run a headless turn without the persistence of whichever turn started it.

    A headless run started from another turn inherits that turn's
    `current_persistence` through the
    context. On mux the driver binds it, and `check_session` then refuses the
    headless run's own session as one the outer turn does not own. A
    headless run owns nothing the outer turn does, so it starts clean and
    binds its own session after assembly. Its persistence
    is activated by `run_prepared_turn`.
    """

    @functools.wraps(run)
    async def isolated(*args: P.args, **kwargs: P.kwargs) -> R:
        token = current_persistence.set(None)
        try:
            return await run(*args, **kwargs)
        finally:
            current_persistence.reset(token)

    return isolated


@_outside_turn_persistence
async def run_turn_impl(
    *,
    anthropic: AsyncAnthropic,
    agent_id: str,
    environment_id: str,
    trigger_message: str,
    origin: TurnContext = "routine",
    mcp_settings: McpSettings | None = None,
    repo_memory: RepoMemorySettings | None = None,
    account_id: uuid.UUID | None = None,
    usage_record_factory: Callable[[str, str], Callable[..., Awaitable[object]]] | None = None,
    tenant_id: uuid.UUID | None = None,
    agent_uuid: uuid.UUID | None = None,
    session_factory: async_sessionmaker[AsyncSession] | None = None,
    fernet: MultiFernet | None = None,
    github_fallback_pat: str | None = None,
    github_app_id: str | None = None,
    github_app_private_key: str | None = None,
    agent_github_app: GithubAppSettings | None = None,
    github_mcp_router: bool = False,
    deadline: datetime | None = None,
    tool_safety: ToolSafetyPolicy,
    on_state: Callable[[TurnState], None] | None = None,
    on_session: Callable[[str], None] | None = None,
    budget_channel_id: str | None = None,
    origin_place: RoutineOrigin | None = None,
    model_override: str | None = None,
    sandbox: RoutineSandbox | None = None,
    platform: str | None = None,
    hold: TurnHold | None = None,
    personal_memory: bool = False,
    feature_settings: Settings | None = None,
    runs_as_user: str | None = None,
    membership_resolver: MembershipResolver | None = None,
    routine_id: uuid.UUID | None = None,
    session_id: str | None = None,
    step: StepTurn | None = None,
    routine_destination: str | None = None,
    unattended_room: CallPlace | None = None,
    step_dm_channel: str | None = None,
    mcp_vault_ids: McpVaultIds | None = None,
) -> str:
    """Run a single non-interactive turn end-to-end and return its complete final reply.

    Flow:

    1. Neutral agent/environment retrieval ports
       resolve the SDK objects ``create_session`` needs (it takes objects, not
       ids — the scheduler only has ids after `resolve_agent`/`resolve_environment`).
    2. ``create_session(...)`` (from ``daimon.core.sessions``) opens a fresh MA session.
       When ``mcp_settings`` carries both ``public_url`` and ``jwt_secret``,
       ``ensure_agent_mcp_vault`` runs first and the per-agent vault id is
       attached. Both ``account_id`` and ``agent_uuid`` are required in that
       case; missing either raises ``ValueError`` (no fallback to an
       account-scoped vault). ``create_session`` also stamps the
       session's ``metadata`` with ``daimon_tenant``/``daimon_account`` when
       given, which is what ``usage_sweep.session_billing`` bills the
       session by. The repo binding is
       fetched unconditionally inside ``create_session`` — the operator
       ``github_fallback_pat`` clones ``anon:`` (verified-public) bindings
       even without a per-agent PAT.
    3. The drain is delegated to ``daimon.core.turn.driver.run_turn`` with a
       no-op lifecycle (nothing to render to), ``tool_confirmation`` from
       ``unattended_posture(tool_safety, ...)`` (nobody is here to press
       Approve: with the policy on, reads run and writes are refused unless
       the operator allowed them; with it off, ordinary third-party calls
       run; ``daimon.core.turn.unattended`` has the rest), each send gated
       first and sent once
       (`unattended_sends`), ``deadline=effective_deadline``
       (the same instant that bounded step 1/2's assembly, so the driver's own
       ``remaining_s`` naturally subtracts the time assembly already spent —
       one window, two disjoint legs, no double enforcement), and a billing
       posture of ``Billed(record=usage_record)`` when a
       ``usage_record_factory`` was given, else
       ``BillingExempt(reason="headless-unrecorded")``. The exempt case is
       also stamped on the session at step 2 (``daimon_billing_exempt``), so
       the usage sweep skips it rather than debiting the tenant. A routine turn now
       inherits the driver's full liveness story — status-checked
       eventless-cycle reconnect, the per-call read timeout, the cancel race,
       the hardened render error policy — instead of a bespoke bare drain
       loop with no reconnect and stream-end-as-success.
    4. After the driver returns: ``extract_final_response(state.content)``.
       ``on_session`` receives the successful session id for output collection.
       ``on_state``, when given, is called with the final ``TurnState``
       of a successful turn, for a caller that needs the tool trail too (the
       scheduler checks whether the agent posted a routine's result itself).

    Errors:

    - A failed turn surfaces as the driver's own ``TurnState.error`` (a
      ``TurnError``), raised as-is here rather than wrapped — the scheduler's
      boundary (``_fire_one``) still catches it as a hard failure and records
      ``last_error``. The message shape changes from the old bespoke
      ``"session.error: ..."`` to the driver's own kind-prefixed wording
      (e.g. ``"upstream: ..."``, ``"ceiling: ..."``), which is strictly more
      informative.
    - ``httpx.HTTPError`` and ``anthropic.APIError`` propagate uncaught (the
      driver folds most of these into ``TurnState.error`` rather than
      raising directly; only failures the driver itself cannot recover from,
      like a billing recorder's own exception, escape as raw exceptions).

    ``usage_record_factory``, if provided, is invoked once after the MA
    session opens with ``(session.id, session.agent.model.id)`` and must
    return the bound ``usage_record`` callable. The returned callable is
    awaited for each ``span.model_request_end`` event with kwarg
    ``event=event`` (no ``session_id`` — the recorder binds session/tenant
    context itself via ``functools.partial``). The factory shape
    exists because ``model_id`` is only known after ``create_session``
    returns, but adapter callers want to preset their own routine context
    (platform, user, guild) via ``functools.partial`` before fire time.

    ``budget_channel_id`` is stamped on the session as ``daimon_budget_channel``
    so the usage sweep attributes any spend it replays to that channel's budget.
    ``origin_place`` stamps where the routine fires (`routine_origin`), so its
    transcript reads only where a turn there would, and only by its owner.

    ``personal_memory`` also mounts ``account_id``'s personal store, with the
    same (read-only, for a routine) access as the shared one. The scheduler
    sets it only for a routine whose result reaches nobody but its owner,
    decided again at every fire (`routines.mounts_personal_memory`).

    ``sandbox`` is the routine's admin opt-in to built-in sandbox tools. They
    are on only when this run's own session uses exactly the agent version
    and environment revision the opt-in recorded (`routine_sandbox`); on any
    mismatch the run goes ahead with them off and ``sandbox.on_drift`` is
    called once. Without it they are off, as for every other unattended run
    (`unattended_capabilities.capability_policy`).

    ``session_id`` continues that session instead of opening one: nothing is
    assembled, only the shared tokens in its vault are brought up to date, and
    the gate and decider read it as it is now. ``step`` runs the
    turn as a workflow step (`StepTurn`): the `workflow_step` entry point with the
    step's tools, its decider, its stamps on a new session, and its brief sent as
    is, without the routine framing.

    ``hold`` runs the turn held to a shared channel (`routine_hold.routine_hold`):
    the channel's own store replaces the agent-wide and personal ones, and the
    Daimon credential is the held one.
    """
    if tenant_id is None or account_id is None:
        raise ScopeViolation(agent_id, "headless turns require the authorized tenant/account")
    turn_scope = resource_scope(
        tenant_id=str(tenant_id),
        account_id=str(account_id),
        authorization_id="headless-turn",
    )

    effective_deadline = (
        deadline
        if deadline is not None
        else turn_deadline(
            now=datetime.now(UTC),
            ceiling_s=await unattended_ceiling_s(
                session_factory,
                feature_settings,
                tenant_id=tenant_id,
                agent_id=agent_id,
                platform=platform,
                channel_id=origin_place.channel_id
                if origin_place is not None
                else budget_channel_id,
                thread_id=origin_place.thread_id if origin_place is not None else None,
            ),
        )
    )
    public_url = (
        str(mcp_settings.public_url)
        if mcp_settings is not None and mcp_settings.public_url is not None
        else None
    )
    # Decided before the session exists so the session carries it: an
    # unrecorded run is stamped exempt, and the usage sweep then skips it
    # instead of debiting the tenant for a turn nobody meant to bill.
    billing_exempt: ExemptReason | None = (
        "headless-unrecorded" if usage_record_factory is None else None
    )

    # Read once for the session's tools and for the run's decider; the agent's
    # id is the one its rules are keyed by.
    daimon_rule_tools = (
        await daimon_rule_tools_for(
            session_factory, tool_safety, tenant_id=tenant_id, agent_id=agent_id
        )
        if session_factory is not None
        else frozenset[str]()
    )

    principal_check = owner_principal_check(
        session_factory,
        membership_resolver,
        tenant_id=tenant_id,
        owner_user_id=runs_as_user,
    )
    fragments = True  # `origin_fragments` where the session is placed
    memory_on = False  # `repo_memory` where the session is placed

    # The relay needs the fire's placement even when the upstream server uses bearer auth.
    relay_routine = (
        origin == "routine"
        and feature_settings is not None
        and bool(feature_settings.mcp_identity.ordinary_servers)
    )
    relay_destination = routine_destination if relay_routine and routine_id is not None else None
    # The fire this run belongs to, bound beside its destination: the relay signs the
    # routine's claims only while that fire runs (`routine_execution`).
    # A step's lane grant names which running step the lane's relay credential serves.
    fire = current_intake_execution.get()
    relay_execution = (
        fire[1]
        if fire is not None
        and (
            (relay_destination is not None and fire[0] == routine_id)
            or (
                step is not None
                and isinstance(fire, WorkflowExecution)
                and fire.run_id == step.workflow_run_id
            )
        )
        else None
    )

    room_mount: SessionMount | None = None

    def remember_room_mount(mount: SessionMount) -> None:
        nonlocal room_mount
        room_mount = mount

    in_room = (
        origin == "routine"
        and hold is None
        and platform == "discord"
        and unattended_room is not None
        and fire is not None
        and (
            isinstance(fire, WorkflowExecution)
            and unattended_room.run_id == fire.run_id == step.workflow_run_id
            if step is not None
            else not isinstance(fire, WorkflowExecution)
            and routine_id is not None
            and fire[0] == routine_id
        )
    )

    async def _assemble_session() -> BetaManagedAgentsSession:
        nonlocal fragments, memory_on
        scope = resource_scope(
            tenant_id=str(tenant_id),
            account_id=str(account_id),
            authorization_id="headless-session-assembly",
        )
        backend = managed_agents(
            anthropic,
            scope=scope,
            resources=frozenset({("agent", agent_id), ("environment", environment_id)}),
        )
        agent = sdk_agent(
            await legacy_call(
                backend.agents.retrieve(
                    scope, resource_ref(backend, "agent", agent_id, scope=scope)
                )
            )
        )
        if session_factory is not None:
            from daimon.core.access_policy import agent_invoker_roles
            from daimon.core.authz import build_agent_ref
            from daimon.core.turn.errors import AdmissionDenied

            async with session_factory() as db:
                access = await policy_store.load_access_policy(db, tenant_id=tenant_id)
            ref = build_agent_ref(agent.name, agent.metadata)
            if agent_invoker_roles(access, ref.names) and not await principal_check(access, ref):
                # Unattended: only a run-as owner freshly verified to hold the roles.
                raise AdmissionDenied(reason="invoker_not_allowed")
        if session_factory is not None and hold is not None:
            from daimon.core.audience_gate import read_audience_mode
            from daimon.core.relay_scope import without_identity_relays

            # A held fire answers a destination that outsiders may read, or that nobody can
            # vouch for. In `on` its session mounts no signed-identity server.
            if (
                await read_audience_mode(
                    session_factory,
                    tenant_id=tenant_id,
                    platform=hold.platform,
                    channel_id=hold.channel_id,
                )
                == "on"
            ):
                agent = without_identity_relays(agent, public_url=public_url)[0]
        environment = sdk_environment(
            await legacy_call(
                backend.environments.retrieve(
                    scope, resource_ref(backend, "environment", environment_id, scope=scope)
                )
            )
        )
        toolset, identity = DEFAULT_TOOLSET, DEFAULT_IDENTITY
        if session_factory is not None:
            place = FeaturePlace.of(
                tenant_id,
                platform or "routine",
                origin_place.channel_id if origin_place is not None else budget_channel_id,
                origin_place.thread_id if origin_place is not None else None,
                agent_id=agent.id,
                backend=MANAGED_AGENTS.provider,
            )
            toolset, identity = await place_session(session_factory, feature_settings, place, agent)
            memory_on = toolset.memory_on
            fragments = (
                await resolve_features(
                    session_factory, feature_settings, place, keys=("origin_fragments",)
                )
            ).on("origin_fragments")
        create = functools.partial(
            create_session,
            anthropic,
            agent=agent,
            environment=environment,
            toolset=toolset,
            mcp_settings=mcp_settings,
            daimon_rule_tools=daimon_rule_tools,
            # Daimon's card-only actions ask here and are refused unattended.
            confirmed_tools=protected_tools(tool_safety),
            account_id=account_id,
            tenant_id=tenant_id,
            agent_uuid=agent_uuid,
            session_factory=session_factory,
            fernet=fernet,
            github_fallback_pat=github_fallback_pat,
            github_app_id=github_app_id,
            github_app_private_key=github_app_private_key,
            agent_github_app=agent_github_app,
            github_mcp_router=github_mcp_router,
            legacy_memory_servers=toolset.legacy_memory_servers(
                repo_memory.legacy_servers if repo_memory is not None else ()
            ),
            requester_is_headless=True,
            billing_exempt=billing_exempt,
            memory_read_only=origin == "routine",
            personal_memory=personal_memory,
            # A held fire mounts only channel-local memory.
            hold=hold,
            memory_hold=hold,
            tool_safety=tool_safety,
            budget_channel_id=budget_channel_id,
            origin_channel_id=origin_place.channel_id if origin_place is not None else None,
            origin_thread_id=origin_place.thread_id if origin_place is not None else None,
            origin_seal_ids=origin_place.seal_ids if origin_place is not None else (),
            # A run into a room reads inside it, as a turn there does: its credential
            # signs the room's seals. A held fire has its hold instead.
            credential_seal_ids=(
                origin_place.seal_ids
                if origin_place is not None and origin_place.reads_inside and hold is None
                else ()
            ),
            private_dm_id=origin_place.private_dm_id if origin_place is not None else None,
            model_override=model_override,
            system_override=identity.system(agent.system, platform),
            relay_routine_id=routine_id if relay_routine else None,
            relay_owner=runs_as_user if relay_routine and (routine_id or step) else None,
            relay_dm_channel=step_dm_channel if relay_routine and step else None,
            relay_destination=relay_destination,
            relay_execution=relay_execution,
            identity=identity,
            workflow_run_id=step.workflow_run_id if step is not None else None,
            workflow_step_id=step.workflow_step_id if step is not None else None,
            channel_skills=_step_skills(agent, step.skills) if step is not None else (),
        )

        if in_room and fire is not None and unattended_room is not None and feature_settings:
            from daimon.core.door_selection import unattended_room_request

            request = unattended_room_request(
                feature_settings,
                unattended_room,
                agent=agent,
                account_id=account_id,
                granted=step.granted if step is not None else frozenset(),
            )
            if request is not None:

                async def before_create() -> None:
                    # Dispatch reads the fire and room facts. There is no turn to admit.
                    return None

                try:
                    return await create(
                        door_request=request,
                        session_kind="room",
                        relay_session_key=uuid.uuid4(),
                        before_create=before_create,
                        before_door_create=before_create,
                        on_mount=remember_room_mount,
                        relay_execution=fire[1],
                    )
                except DoorFallback as failure:
                    log.warning("session.door_fallback", stage=failure.stage)
        if step is not None and step.needs_data:
            from daimon.core.workflows.step_errors import Restart

            raise Restart(NO_DATA_SERVER)
        return await create()

    async def _continued_session(session_id: str) -> BetaManagedAgentsSession:
        """The session, its vault brought up to date as every reused conversation's is: a
        shared token replaced or removed since the last step reaches this one. Nothing is
        sent yet, so a blip retries; a refusal stops, as the vault may hold a removed token.
        A turn already under way (`StepTurn.resume`) keeps the vault it started with."""
        try:
            session = await retrieve_session_record(anthropic, session_id, scope=turn_scope)
            if session.vault_ids and not (step is not None and step.resume):
                await sync_session_vault(
                    anthropic,
                    mcp=mcp_settings,
                    sessionmaker=session_factory,
                    fernet=fernet,
                    tenant_id=tenant_id,
                    agent_id=agent_uuid,
                    account_id=account_id,
                    server_urls=[server.url for server in session.agent.mcp_servers],
                    vault_ids=mcp_vault_ids,
                    hold=hold,
                )
        except (MuxError, APIError) as err:
            if (busy := read_blip(err)) is not None:
                raise busy from err
            raise
        return session

    entry_point: UnattendedEntryPoint = "routine" if step is None else "workflow_step"
    try:
        session = await asyncio.wait_for(
            _assemble_session() if session_id is None else _continued_session(session_id),
            timeout=remaining_s(effective_deadline, now=datetime.now(UTC)),
        )
    except TimeoutError as err:
        log.error(
            "turn.ceiling_exceeded",
            phase="headless_session_assembly",
            agent_id=agent_id,
            environment_id=environment_id,
            deadline=effective_deadline.isoformat(),
        )
        raise ceiling_error() from err

    try:
        if step is not None:
            await step.on_session(session.id)
        routine_memory = ""
        if (
            session_id is None
            and repo_memory is not None
            and repo_memory.enabled  # a caller without feature settings cannot see the setup
            and memory_on
            and origin == "routine"
            and session_factory is not None
        ):
            from daimon.core.ma_identity import derive_agent_uuid
            from daimon.core.repo_memory import turn_memory_prefix

            # Headless executions create a fresh session, so each needs its first block.
            routine_memory = await turn_memory_prefix(
                session_factory,
                tenant_id=tenant_id,
                agent_id=derive_agent_uuid(tenant_id=tenant_id, ma_agent_id=session.agent.id),
                account_id=None,
                allowed=hold is None,
            )
        if (observation := current_outcome.get()) is not None:
            observation.session_id = session.id
            observation.model_by_session[session.id] = model_choice_id(session.agent.model)
            observation.backend = f"{MANAGED_AGENTS.provider}/{MANAGED_AGENTS.profile_id}"

        usage_record: Callable[..., Awaitable[object]] | None = None
        if usage_record_factory is not None:
            usage_record = usage_record_factory(session.id, model_choice_id(session.agent.model))

        sandbox_tools = False
        if sandbox is not None:
            sandbox_tools = await run_matches_pin(
                anthropic, sandbox.pin, session, tenant_id=tenant_id, records=session_factory
            )
            if not sandbox_tools:
                log.warning(
                    "headless.sandbox_pin_mismatch",
                    session_id=session.id,
                    agent_id=session.agent.id,
                    agent_version=session.agent.version,
                    environment_id=session.environment_id,
                )
                await sandbox.on_drift()
            if sandbox_tools and not await _routine_builtins_allowed(
                session_factory, feature_settings, tenant_id, platform, session.agent.id
            ):
                log.info("headless.sandbox_tools_off", session_id=session.id)
                sandbox_tools = False
        step_tools = step.tools if step is not None else None
        if step_tools is not None and step_tools.builtins:
            # A step's built-ins hold only while the run matches its grant's pin; those a
            # step gets with no grant (its memory's file tools) still need the guardrail.
            keep = (
                sandbox_tools
                if sandbox is not None
                else await _routine_builtins_allowed(
                    session_factory, feature_settings, tenant_id, platform, session.agent.id
                )
            )
            if not keep:
                step_tools = replace(step_tools, builtins=frozenset())

        billing: BillingPosture
        if usage_record is not None:
            _bound_usage_record = usage_record

            async def _record(
                *, event: BetaManagedAgentsSpanModelRequestEndEvent | WebSearchCall
            ) -> None:
                await _bound_usage_record(event=event)

            billing = Billed(record=_record)
        else:
            billing = BillingExempt(reason="headless-unrecorded")

        cancel = asyncio.Event()  # Headless has no external cancel source.
        # The newly assembled session owns a private synthetic slot. Its
        # claims live for this fire only; no new transcript copy is stored.
        store = MemoryStateStore()
        slot = Slot(
            thread=ThreadRef(
                channel=ChannelRef(
                    tenant_id=str(tenant_id), platform="headless", channel_id=session.id
                ),
                thread_id=session.id,
            ),
            account_id=str(account_id),
        )
        binding = ProviderBinding(
            id=str(uuid.uuid4()),
            thread=slot.thread,
            provider=MANAGED_AGENTS.provider,
            profile=MANAGED_AGENTS.profile_id,
            native_refs={"session": session.id, "agent": agent_id},
            generation=1,
            config_revision=0,
            legacy_account_id=str(account_id),
        )
        try:
            binding = await asyncio.wait_for(
                store.put_binding(binding, expected_generation=0),
                timeout=remaining_s(effective_deadline, now=datetime.now(UTC)),
            )
        except TimeoutError as err:
            raise ceiling_error() from err
        persistence = TurnPersistence(
            store,
            binding,
            turn_scope,
            operation_key=f"turn:{session.id}:{uuid.uuid4()}",
            source_agent_id=agent_id,
            retry=MutationRetry(
                policy=MutationRetryPolicy(max_attempts=anthropic.max_retries + 1),
                deadline=time.monotonic() + remaining_s(effective_deadline, now=datetime.now(UTC)),
                cancel=cancel,
            ),
        )

        # Driver's own run_turn builds and sends the `user.message` event itself
        # from `user_message=trigger_message` — the drain (steps 3-6 of the old
        # bespoke loop) is fully delegated below.
        # A routine turn runs on Managed Agents; its driver lines name it, as a
        # chat turn's do (`run_prepared_turn`).
        # Imported here: at module level this would load `mcp_tool_annotations` before
        # `daimon.core.turn`, which it needs loaded first.
        from daimon.core.mcp_tool_annotations import (
            relay_catalogues,
            session_relay_token,
            tenant_relay_catalogues,
        )
        from daimon.core.routine_approval import approval_for

        posture = unattended_posture(
            tool_safety,
            session=session,
            fernet=fernet,
            agent_id=agent_uuid,
            public_url=public_url,
            session_factory=session_factory,
            tenant_id=tenant_id,
            channel_id=origin_place.channel_id if origin_place is not None else None,
            entry_point=entry_point,
            routine_sandbox_tools=sandbox_tools,
            step_tools=step_tools,
            # A routine's approved writes run, for the revision this fire started under;
            # any other refuses as before.
            routine_approval=approval_for(
                session_factory,
                tenant_id=tenant_id,
                routine_id=routine_id,
                execution_id=fire[1],
            )
            if entry_point == "routine"
            and routine_id is not None
            and session_factory is not None
            and fire is not None
            and not isinstance(fire, WorkflowExecution)
            and fire[0] == routine_id
            else None,
            # A signed relay server is read as this run, with a twin of the relay
            # credential its session mounts.
            relays=None
            # No settings: the relay's entries are unknown, so no server's hints are read
            # and a listed server's tools are taken for writes.
            if feature_settings is None
            else await tenant_relay_catalogues(
                feature_settings.mcp_identity,
                public_url=public_url,
                sessionmaker=session_factory,
                tenant_id=tenant_id,
                agent_name=session.agent.name,
            )
            if session_factory is not None
            # No database to read the workspace from: only entries open to every one.
            else relay_catalogues(
                feature_settings.mcp_identity,
                public_url=public_url,
                workspace=None,
                agent_name=session.agent.name,
                own_reads=False,
            ),
            relay_token=session_relay_token(
                anthropic,
                vault_ids=session.vault_ids,
                account_id=account_id,
                agent_id=agent_uuid,
                jwt_secret=mcp_settings.jwt_secret,
                sessionmaker=session_factory,
                scope=turn_scope,
            )
            if mcp_settings is not None and session_factory is not None and agent_uuid is not None
            else None,
        )
        receivers = room_mount.declared_receivers if room_mount is not None else ()
        lane_goes_on = step is not None and in_room and session_id is not None
        if feature_settings is not None and public_url and (receivers or lane_goes_on):
            from daimon.core.door_registration import eligible_door_registrations
            from daimon.core.door_selection import door_declaration
            from daimon.core.turn.approvals import installed_read_pause

            registrations = {
                entry.name: entry.for_session(public_url)
                for entry in eligible_door_registrations(feature_settings)
            }
            if lane_goes_on:
                # A lane's later steps use what its session was created with, never more.
                installed = {server.url for server in session.agent.mcp_servers}
                receivers = tuple(
                    DeclaredReceiver(
                        name=entry.name,
                        digest=entry.digest,
                        local_url=entry.local_url,
                        channel_scoped=False,
                    )
                    for entry in registrations.values()
                    if entry.local_url in installed
                )

            async def confirm_room_call(
                call: ToolCall, slot: DeclaredReceiver
            ) -> ToolConfirmationResult:
                # This opens only what is installed. The relay decides whether it may dispatch.
                registration = registrations.get(slot.name)
                return installed_read_pause(
                    call,
                    slot,
                    registration,
                    door_declaration(feature_settings, registration)
                    if registration is not None
                    else None,
                    agent_name=session.agent.name,
                    servers=session.agent.mcp_servers,
                    tools=session.agent.tools,
                    policy=tool_safety,
                    granted=step.granted if step is not None else None,
                )

            posture = door_posture(posture, receivers=receivers, decide=confirm_room_call)
        with (
            structlog.contextvars.bound_contextvars(
                backend=MANAGED_AGENTS.provider,
                profile=MANAGED_AGENTS.profile_id,
                model=model_choice_id(session.agent.model),
            ),
            persistence.activate(),
            unattended_sends(
                session_gate(
                    anthropic,
                    session.id,
                    tool_safety,
                    scope=turn_scope,
                    public_url=public_url,
                    session_factory=session_factory,
                    tenant_id=tenant_id,
                    entry_point=entry_point,
                    routine_sandbox_tools=sandbox_tools,
                    principal_check=principal_check,
                    step_tools=step_tools,
                    reads_windows=session_reads_windows(entry_point, platform=platform, hold=hold),
                )
            ),
        ):
            state: TurnState = await drive_turn(
                anthropic=anthropic,
                scope=turn_scope,
                session_id=session.id,
                user_message=(
                    (
                        ""
                        if step is not None
                        else context_prompt(
                            origin, fragments=fragments, system=session.agent.system
                        )
                    )
                    # Built-ins, search included, run only with the routine's sandbox
                    # opt-in; the gate above disables them otherwise.
                    + sources_prefix(
                        on=sandbox_tools
                        and claude_searches(
                            [tool.model_dump(mode="json") for tool in session.agent.tools]
                        )
                    )
                    + routine_memory
                    + trigger_message
                ),
                lifecycle=_NoOpLifecycle(on_render=step.on_render if step is not None else None),
                cancel=cancel,
                render_interval_s=2.0,  # nothing renders; do not spin the diff timer
                billing=billing,
                # Nobody is here to press a card: the one unattended decider,
                # from the policy now in force, never `AutoApprove`.
                tool_confirmation=step.decide(posture) if step is not None else posture,
                deadline=effective_deadline,
                resume_existing=step is not None and step.resume,
            )

        if (observation := current_outcome.get()) is not None:
            observation.finish(state=state)
        if state.error is not None:
            raise state.error

        if on_session is not None:
            on_session(session.id)
        if on_state is not None:
            on_state(state)
        return extract_final_response(state.content)
    finally:
        # A lane's session lives on for the run's next steps.
        if session_factory is not None and step is None:
            try:
                await close_headless_app_session(
                    anthropic, session_factory, session_id=session.id, fernet=fernet
                )
            except Exception:
                log.exception("headless.github_app_session_close.failed", session_id=session.id)
