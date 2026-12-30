"""Billing and tool-confirmation postures for a turn — tagged unions `run_turn`
requires.

Every call to `run_turn` must declare how the
turn is billed. `Billed` carries an event-only recorder (no `session_id`
passthrough — the recorder binds session/tenant context itself via
`functools.partial`). `BillingExempt` carries a
closed `ExemptReason` literal: widening the set of exempt reasons is a
deliberate, reviewable act (edit the `Literal`, not a free-form string),
not something a caller can invent inline.

Three members exist today. `"cli-operator-run"` is the CLI operator's own
bypass. `"headless-unrecorded"` (plan 19-09) is a headless turn
(`daimon.core.headless_runner`) invoked without a `usage_record_factory` —
genuinely nothing to meter, not the operator bypass. `"mcp-internal-caller"`
is an MCP `start_turn` by a caller with no platform user (an internal or CLI
token, admitted ungated by `_admit`); that path never drives a stream, so it
only ever appears as a session stamp, never as a `run_turn` posture.

`"headless-unrecorded"` is deliberately NOT modeled as
`Billed(record=<no-op recorder>)`: that would record a metered turn that
meters nothing, which is a worse lie than an honest
"exempt, and here is why" reason. `Billed` means "this turn's usage is being
recorded somewhere"; a no-op recorder would satisfy the type while breaking
that meaning for anyone reading a `turn.billing_exempt`-adjacent log line or
auditing billing coverage.

Exempt usage is absorbed by the operator, not debited to the tenant. The live
recorder never sees it, and a session created for an exempt caller is stamped
`daimon_billing_exempt=<reason>` (`daimon.core.sessions.create_session`) so the
usage sweep skips it too and only logs what it would have cost.

Every call to `run_turn` also declares a `ToolConfirmation` posture — how a
`requires_action` idle (the agent paused, waiting for a tool call to be
approved) is handled. `RequireApproval` is the interactive default: a
`requires_action` idle surfaces as an actionable `TurnError`, since no
approval/resume UX is wired for interactive surfaces yet. `AutoApprove`
answers every blocked `tool_use_id` with a `user.tool_confirmation` `allow`
and keeps consuming on the same stream — the unattended-routine posture.
Both are field-less and modeled as types rather than a bare
`auto_approve_tools: bool` so the call site is self-documenting. The third
member, `PolicyApproval`, is the per-tool variant: it carries a callback that
decides each blocked call (allow, deny, or ask a person first), built from
the operator's `ToolSafetyPolicy` by `daimon.core.turn.approvals`.
"""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from contextvars import ContextVar
from dataclasses import dataclass, field
from decimal import Decimal
from typing import TYPE_CHECKING, Literal, Protocol

from anthropic.types.beta.sessions.beta_managed_agents_span_model_request_end_event import (
    BetaManagedAgentsSpanModelRequestEndEvent,
)
from daimon.core.pricing import ModelRates
from daimon.core.tool_safety import ToolCall, ToolVerdict
from daimon.core.usage_billing import ObservationBilled, ObservationRecorder
from daimon.core.usage_recording import WebSearchCall

if TYPE_CHECKING:
    from daimon.core.turn.state import TurnState

ExemptReason = Literal["cli-operator-run", "headless-unrecorded", "mcp-internal-caller"]


class UsageRecorder(Protocol):
    """Meters one model call or web search; may return the USD it debited (None: none).

    `model_id` and `pricing` are given for a child thread's call only, which runs its own
    model; without them the call is the session's."""

    async def __call__(
        self,
        *,
        event: BetaManagedAgentsSpanModelRequestEndEvent | WebSearchCall,
        model_id: str = ...,
        pricing: ModelRates | None = ...,
    ) -> Decimal | None: ...


@dataclass(frozen=True)
class Billed:
    record: UsageRecorder


@dataclass(frozen=True)
class BillingExempt:
    reason: ExemptReason
    #: Sees each provider observation the turn never bills, to end what the turn holds
    #: (a Gemini reply's cap hold) as its billing would have.
    observe: ObservationRecorder | None = field(default=None, compare=False)


BillingPosture = Billed | ObservationBilled | BillingExempt


@dataclass(frozen=True)
class RequireApproval:
    """Interactive default: a `requires_action` idle ends the turn as an
    actionable `TurnError` — no approval/resume UX is wired yet."""


@dataclass(frozen=True)
class AutoApprove:
    """Unattended-routine posture: a `requires_action` idle is answered with
    a `user.tool_confirmation` `allow` per blocked id, once each, and the
    turn keeps consuming on the same stream."""


@dataclass(frozen=True)
class ToolConfirmationResult:
    """One blocked call's answer. `deny_message` reaches the model."""

    allow: bool
    deny_message: str | None = None
    retire_unsent: Callable[[], Awaitable[None]] | None = None
    #: The unattended decider's verdict, which a workflow step narrows (`step_decider`).
    verdict: ToolVerdict | None = None
    #: A person pressed Approve on Daimon's card for exactly this call.
    on_card: bool = False
    #: Recheck an approval held for other decisions. Return a refusal message if it ended.
    recheck_before_send: Callable[[], Awaitable[str | None]] | None = None


#: The blocked ids a person approved on a card (`on_card`), while their batch is sent.
#: Only a self-hosted conversation records it, as the proof Daimon's own tools read.
approved_on_card: ContextVar[frozenset[str]] = ContextVar("approved_on_card", default=frozenset())

#: Consulted by a card while its decider is running in a confirmation batch.
other_tool_decisions_pending: ContextVar[Callable[[], bool]] = ContextVar(
    "other_tool_decisions_pending", default=lambda: False
)


#: An approval may need to wait for another decision or an earlier approval's recheck.
tool_approval_may_wait: ContextVar[Callable[[], bool]] = ContextVar(
    "tool_approval_may_wait", default=lambda: False
)


ToolCallDecider = Callable[[ToolCall], Awaitable[ToolConfirmationResult]]


@dataclass(frozen=True)
class PolicyApproval:
    """Per-call posture: a `requires_action` idle is answered by awaiting
    `decide` once per blocked id (concurrently), then sending each result as
    a `user.tool_confirmation` on the same stream. `decide` may take as long
    as a person needs to press a button; the session sits idle meanwhile."""

    decide: ToolCallDecider
    #: Sees the turn so far before each batch is decided (e.g. ids earlier calls returned).
    observe: Callable[[TurnState], None] | None = None
    on_render: Callable[[TurnState], Awaitable[None]] | None = None


ToolConfirmation = RequireApproval | AutoApprove | PolicyApproval
