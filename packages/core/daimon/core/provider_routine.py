"""A routine fire on OpenAI, Gemini or a self-hosted harness, run as an unattended turn
of the chat path.

Managed Agents routines open a headless session (`headless_runner`); another provider
has no such session, so its fire is admitted and driven like a chat turn nobody
watches, in the routine's own channel scope. One rule then serves both: the turn's unattended
origin sends every gated Daimon call to the host call gate's unattended verdict, and
the turn is metered to the tenant after admission's balance and cap gates. Built-in
tools run only with the routine's sandbox opt-in, as on Managed Agents.
"""

from __future__ import annotations

import asyncio
import uuid
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, replace
from datetime import UTC, datetime
from typing import TYPE_CHECKING

from daimon.core.access_policy import CHANNEL_SCOPE_PREFIX
from daimon.core.authz import Subject, Surface
from daimon.core.output_runtime import OutputRuntime
from daimon.core.routine_provider import routine_thread_id
from daimon.core.routine_sandbox import (
    RoutineSandbox,
    builtins_allowed,
    provider_pin_allows_tools,
    provider_run_matches_pin,
)
from daimon.core.rule_views import RoutineOrigin, routine_destination_channel
from daimon.core.stores.domain import Role
from daimon.core.stores.turn_origins import delete_scope_origins
from daimon.core.turn.admission import Admission, admit, counterpart_pin
from daimon.core.turn.ceiling import turn_deadline
from daimon.core.turn.deps import TurnDeps
from daimon.core.turn.errors import AdmissionDenied
from daimon.core.turn.lifecycle import TurnLifecycle
from daimon.core.turn.notices import RefusalNouns, admission_refusal_text
from daimon.core.turn.prepare import bind_session
from daimon.core.turn.run import run_prepared_turn, turn_output_runtime
from daimon.core.turn.state import TurnState, extract_final_response
from daimon.core.turn.unattended import is_provider_turn, shell_always_on
from daimon.core.turn_hold import RequesterOrg, TurnHold
from mux.contracts.config import ResolvedBackend
from mux.contracts.ids import Provider
from mux.profiles import backend_profile

if TYPE_CHECKING:
    from daimon.core.fire.subject import RoutineFacts

SHELL_NEEDS_SANDBOX = (
    "This routine's agent is on OpenAI, which always runs it with a shell. "
    "Ask a server admin to turn on sandbox tools for this routine."
)
STEP_SHELL_NEEDS_GRANT = (
    "This step's agent is on OpenAI, which always runs it with a shell. "
    "Turn on built-in tools for the step."
)
#: A test run holds the live version's grant only (`builtins_grant`).
TEST_SHELL_NEEDS_GRANT = (
    "This step's agent always runs with a shell. A test run can use it only once the published "
    "step's built-in tools are approved, and only while the step, its agent and its home "
    "channel are as published."
)
TIMER_NEEDS_NO_SHELL = (
    "This timer's agent is on OpenAI, which always runs it with a shell, "
    "and a timer cannot run with one."
)
#: Refusal details written for the routine's owner; any other detail stays in the logs.
_PERSON_FACING: frozenset[str] = frozenset(
    {SHELL_NEEDS_SANDBOX, STEP_SHELL_NEEDS_GRANT, TEST_SHELL_NEEDS_GRANT, TIMER_NEEDS_NO_SHELL}
)


def refusal_text(error: AdmissionDenied) -> str | None:
    """What a refused routine shows its owner: a person-facing detail, else None (its reason)."""
    if error.reason == "membership_unavailable":
        return admission_refusal_text(error.reason, RefusalNouns.for_caller(None))
    if error.cause == "publishing_hold_unavailable":
        from daimon.core.turn.notices import PUBLISHING_HOLD_LINES

        return "\n\n".join(PUBLISHING_HOLD_LINES)
    return error.detail if error.detail in _PERSON_FACING else None


_ROUTINE_SCOPE = f"{CHANNEL_SCOPE_PREFIX}routine:"


class _Unrendered(TurnLifecycle):
    """Nothing renders a routine turn: the scheduler delivers its final text. A workflow
    step's turn shows each render as its activity (`on_render`)."""

    def __init__(self, on_render: Callable[[TurnState], Awaitable[None]] | None = None) -> None:
        self._on_render = on_render

    async def on_render(self, state: TurnState) -> None:
        if self._on_render is not None:
            await self._on_render(state)

    async def on_terminal_success(self, state: TurnState) -> None:
        return None

    async def on_terminal_failure(self, state: TurnState, err: Exception) -> None:
        return None


@dataclass(frozen=True)
class ProviderRoutineRun:
    """A finished provider fire: its final text, state (for the agent's own posts) and files."""

    text: str
    state: TurnState
    outputs: OutputRuntime | None = None


def routine_scope_channel(row: RoutineFacts) -> str:
    """Where the fire is admitted: its destination's channel, else where it was made."""
    return routine_destination_channel(row) or row.channel_id or f"{CHANNEL_SCOPE_PREFIX}{row.id}"


def routine_scope_thread(routine_id: uuid.UUID) -> str:
    """The one thread a routine's provider fires bind, a fresh session each time."""
    return f"{_ROUTINE_SCOPE}{routine_id}"


_WORKFLOW_SCOPE = f"{CHANNEL_SCOPE_PREFIX}workflow:"


def workflow_scope_thread(run_id: uuid.UUID, lane: str) -> str:
    """The thread a workflow lane's provider turns bind: one session per run and lane."""
    return f"{_WORKFLOW_SCOPE}{run_id}:{lane}"


def workflow_of_scope(thread_id: str) -> uuid.UUID | None:
    """The workflow run whose provider step runs in this scope (`workflow_scope_thread`)."""
    if not thread_id.startswith(_WORKFLOW_SCOPE):
        return None
    try:
        return uuid.UUID(thread_id.removeprefix(_WORKFLOW_SCOPE).split(":", 1)[0])
    except ValueError:
        return None


def routine_of_scope(thread_id: str) -> uuid.UUID | None:
    """The routine whose provider fire runs in this scope (`routine_scope_thread`), if any."""
    if not thread_id.startswith(_ROUTINE_SCOPE):
        return None
    try:
        return uuid.UUID(thread_id.removeprefix(_ROUTINE_SCOPE))
    except ValueError:
        return None


async def admit_provider_routine(
    deps: TurnDeps,
    row: RoutineFacts,
    *,
    platform: str,
    owner: str,
    subject: Subject,
    sandbox: RoutineSandbox | None,
    hold: TurnHold | None = None,
    origin_place: RoutineOrigin | None = None,
    refusal: str = SHELL_NEEDS_SANDBOX,
    step: Callable[[Admission], Admission] | None = None,
    scope_id: str | None = None,
    reuse_existing: bool = False,
    model: str | None = None,
) -> Admission:
    """Admit the fire as its owner, for the routine's agent, on the place's provider:
    a thread destination's kept one, else its channel's or agent's.

    Refused unless it runs on another provider: a place that now answers on Claude
    takes its routine through Managed Agents on the next fire, never through here.
    `sandbox` is read by `with_routine_sandbox`; `hold` and `origin_place` place it
    as `headless_runner` places a Claude fire (`at_fire_place`). `step` applies a workflow
    step's skills and `model` its own model (`step_revision`). Each of these changes the
    prepared target, so the native counterpart admission pinned is read again for the fire
    as it runs (`counterpart_pin`), in the fire's own scope (`scope_id`, `reuse_existing`, as
    `run_provider_routine` binds).
    """
    admission = await admit(
        deps,
        tenant_id=row.tenant_id,
        platform=platform,
        external_user_id=owner,
        channel_id=routine_scope_channel(row),
        now=datetime.now(UTC),
        role=Role.ADMIN if subject.is_admin else Role.USER,
        role_ids=subject.role_ids,
        verified_membership=subject.verified_membership,
        requester_org=RequesterOrg.HOST,
        origin="routine",
        attended=False,
        surface=Surface.ROUTINE,
        own_agent_name=row.agent_name,
        # A thread destination keeps its own provider, as `place_provider` routes it.
        routine_thread_id=routine_thread_id(row, platform=platform),
        step_model=model,
    )
    if not is_provider_turn(admission):
        raise AdmissionDenied(reason="backend_unsupported")
    admission = at_fire_place(admission, hold=hold, origin_place=origin_place)
    admission = await with_routine_sandbox(
        deps, admission, sandbox, tenant_id=row.tenant_id, platform=platform, refusal=refusal
    )
    if step is not None:
        admission = step(admission)
    if admission.backend_counterpart is None:
        return admission
    pinned = await counterpart_pin(
        deps,
        admission,
        tenant_id=row.tenant_id,
        platform=platform,
        external_user_id=owner,
        thread_id=scope_id or routine_scope_thread(row.id),
        now=datetime.now(UTC),
        reuse_existing=reuse_existing,
    )
    return replace(admission, backend_counterpart=pinned)


def at_fire_place(
    admission: Admission, *, hold: TurnHold | None, origin_place: RoutineOrigin | None
) -> Admission:
    """The fire held and sealed where it posts, with read-only memory, as a Claude fire.

    Admission placed it in its destination channel only: the thread it posts to and that
    thread's own seal come from `origin_place`, and the scheduler's hold (`routine_hold`)
    holds it even where admission read no shared channel.
    """
    if hold is not None and admission.hold is None and admission.grant is not None:
        grant = admission.grant
        subject = replace(grant.subject, is_admin=False, client=hold.client)
        admission = replace(admission, hold=hold, grant=replace(grant, hold=hold, subject=subject))
    if origin_place is not None:
        admission = replace(
            admission,
            origin_thread_id=origin_place.thread_id,
            origin_seal_ids=admission.origin_seal_ids | origin_place.seal_ids,
        )
    return replace(admission, memory_read_only=True)


async def with_routine_sandbox(
    deps: TurnDeps,
    admission: Admission,
    sandbox: RoutineSandbox | None,
    *,
    tenant_id: uuid.UUID,
    platform: str,
    refusal: str = SHELL_NEEDS_SANDBOX,
) -> Admission:
    """A provider routine's admission with built-ins on only while the opt-in covers
    this fire's provider, agent and environment and `unattended_capabilities` still
    allows them; a drifted pin is reported. OpenAI's shell cannot be left out, so
    there a fire without the opt-in is refused with `refusal` (a timer has no opt-in)."""
    revision = admission.backend_revision
    assert revision is not None, "a provider turn has a revision"
    opted_in = False
    if sandbox is not None:
        opted_in = await provider_run_matches_pin(
            deps.anthropic, sandbox.pin, admission, tenant_id=tenant_id, records=deps.sessionmaker
        )
        if not opted_in:
            await sandbox.on_drift()
        guardrail_on = (
            await builtins_allowed(
                deps.sessionmaker, deps.settings, tenant_id, platform, admission.agent.id
            )
            if opted_in
            else False
        )
        opted_in = opted_in and provider_pin_allows_tools(
            sandbox.pin, revision.backend, admission.agent.id, guardrail_on
        )
    profile = routine_sandbox_profile_for_provider(None, revision, None)
    require_routine_sandbox(profile, opted_in=opted_in, refusal=refusal)
    return replace(admission, routine_sandbox_tools=opted_in)


def require_routine_sandbox(
    profile_id: str, *, opted_in: bool, refusal: str = SHELL_NEEDS_SANDBOX
) -> None:
    """The provider routine's built-in tool admission, shared with switch preflight."""
    if not opted_in and routine_sandbox_needs_opt_in(profile_id):
        raise AdmissionDenied(reason="backend_unsupported", detail=refusal)


def routine_sandbox_needs_opt_in(profile_id: str) -> bool:
    """Whether unattended admission requires a pinned sandbox opt-in."""
    return shell_always_on(profile_id)


def routine_sandbox_profile_for_provider(
    provider: Provider | None,
    planned: ResolvedBackend | None,
    current: ResolvedBackend | None,
) -> str:
    """Read an admitted profile, or the saved profile for a provider after a switch."""
    if provider is None and planned is not None:
        return planned.profile
    assert provider is not None
    if planned is not None and planned.backend == provider:
        return planned.profile
    if current is not None and current.backend == provider:
        return current.profile
    return backend_profile(provider)


async def run_provider_routine(
    deps: TurnDeps,
    admission: Admission,
    *,
    routine_id: uuid.UUID,
    tenant_id: uuid.UUID,
    platform: str,
    owner: str,
    prompt: str,
    scope_id: str | None = None,
    reuse_existing: bool = False,
    on_session: Callable[[str], Awaitable[None]] | None = None,
    on_render: Callable[[TurnState], Awaitable[None]] | None = None,
    on_outputs: Callable[[OutputRuntime | None], Awaitable[None]] | None = None,
) -> ProviderRoutineRun:
    """Run the admitted fire once, unattended, in the routine's own scope.

    Each fire replaces that scope's session, so a run starts fresh, as a Managed
    Agents fire does, and a routine keeps one binding. A failed turn raises its error.
    A workflow step runs in its lane's scope (`scope_id`), continued with
    `reuse_existing`; `on_session` gets the provider session before the turn sends, then
    `on_outputs` its outputs as they stand.
    """
    scope_id = scope_id or routine_scope_thread(routine_id)
    # A lost worker's turn may still run here. Once this run starts, it must not pass for it.
    async with deps.sessionmaker.begin() as db:
        await delete_scope_origins(db, tenant_id=tenant_id, thread_id=scope_id)
    deadline = turn_deadline(now=datetime.now(UTC), ceiling_s=admission.turn_ceiling_s)
    prepared = await bind_session(
        deps,
        admission,
        tenant_id=tenant_id,
        platform=platform,
        external_user_id=owner,
        thread_id=scope_id,
        session_account_id=admission.account_id,
        reuse_existing=reuse_existing,
        deadline=deadline,
    )
    # The snapshot first: a successor that finds the session id resumes with it saved.
    if on_outputs is not None:
        sid = prepared.ma_session_id
        await on_outputs(turn_output_runtime(deps, admission, sid, prepared, tenant_id=tenant_id))
    if on_session is not None:
        ref = prepared.session_ref
        await on_session(ref.id if ref is not None else prepared.ma_session_id)

    async def reseed() -> str:
        return prompt

    outcome = await run_prepared_turn(
        deps,
        prepared,
        tenant_id=tenant_id,
        platform=platform,
        thread_id=scope_id,
        external_user_id=owner,
        user_message=prompt,
        lifecycle=_Unrendered(on_render),
        cancel=asyncio.Event(),
        reseed_user_message=reseed,
        recovery_lifecycle=lambda _: _Unrendered(on_render),
        origin="routine",
        attended=False,
        deadline=deadline,
    )
    if outcome.state.error is not None:
        raise outcome.state.error
    return ProviderRoutineRun(
        extract_final_response(outcome.state.content), outcome.state, outcome.outputs
    )
