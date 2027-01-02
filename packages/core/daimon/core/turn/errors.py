"""Typed errors raised by the turn admission chokepoint (stage one).

Split out of `admission.py` to keep that module under the 200-line target.
Both subclass `DaimonError` so the adapters' existing
`except (DaimonError, anthropic.APIError, <platform error>)` edges catch them
unchanged; adapters add specific handlers on top in the cutover plans.
"""

from __future__ import annotations

import re
import sys
import uuid
from collections.abc import Mapping
from datetime import datetime
from typing import Final, Literal

from daimon.core.errors import DaimonError
from daimon.core.scope import ConfigTier

AdmissionDenialReason = Literal[
    "balance_depleted",
    "cap_exceeded",
    "channel_budget_exceeded",
    # The person's own spend allowance is used up (or a visitor has none).
    "allowance_exhausted",
    "invoker_not_allowed",
    "membership_unavailable",
    "several_agents",
    "not_their_space",
    "no_private_agent",
    "outside_private_place",
    "writers_none",
    "runs_elsewhere",
    "own_agents_only",
    # The requester is from another organisation: Daimon answers them only in the
    # channel they share, never in a private conversation.
    "client_requester",
    # The channel's backend configuration (`daimon.core.channel_backend`) names
    # a profile that cannot meet it, or one this release cannot run yet.
    "backend_unsupported",
    # The operator's prepaid hold for a provider's attempts (Gemini Flash) is used
    # up. Nothing to do with a channel budget; an admin releases or raises it.
    "provider_hold_cap_reached",
    # A tenant's daily spend cap on one OpenAI model is used up; it resets at
    # midnight UTC. `AdmissionDenied.provider` carries the model id for the copy.
    "provider_daily_cap_reached",
    # Every tenant together used up the deployment's daily spend ceiling on one
    # provider; it resets at midnight UTC. `provider` carries the provider id.
    "provider_daily_ceiling_reached",
    # No tariff is current for the model, so its spend can't be counted against the
    # daily cap: refused rather than run uncounted. `provider` carries the model id.
    "provider_price_unavailable",
    # A provider resource this turn needs is still being set up (the tenant's
    # first GPT environment): nothing is wrong; the same request works shortly.
    "provider_setup_pending",
    # Nothing shows that this fire's session took the private list, or the fire is over. Its
    # owner's access is not in question.
    "private_job_unconfirmed",
]
# Why a `backend_unsupported` turn refused, for copy that names the fix: the
# channel's own backend pin, a provider this deployment never set up, or the agent's
# backend that it can't run.
# Also carries the one balance cause: a server that never had credit ("no_credit_yet")
# rather than one whose credit ran out.
BackendRefusalCause = Literal[
    "channel_pin",
    "agent_backend",
    "provider_not_configured",
    "no_credit_yet",
    # Getting the agent ready failed for a reason a retry can clear (a timeout, a
    # busy database): "busy, try again", never "not set up".
    "preparation_busy",
    # Getting the agent ready failed for a reason nobody proved is missing setup:
    # "couldn't get it ready", with the reference, never "not set up".
    "preparation_failed",
    # Hosted tools could not preserve this turn's publishing approval rule.
    "publishing_hold_unavailable",
    # A Managed Agents agent on an install with no Anthropic key: make a copy on a
    # keyed provider, or add the key. Never a 401.
    "anthropic_unconfigured",
    # One of Daimon's own agents where the turn would answer on Claude, which runs only
    # Anthropic's agents: switch the agent to another provider, or clear the Claude pin.
    "record_on_claude",
    # The agent is held to chosen hosts and none of them runs the model this turn would use,
    # or it is another provider's: change the model or who may run it.
    "host_rule",
    # A channel pinned to a keyed provider whose code defaults hold no channel row
    # (OpenAI's needs a native agent): the operator adds a row, or the pin is cleared.
    "channel_row_missing",
    # A channel's or thread's tool switches can't be applied by the provider the agent
    # runs on (it compiles one revision per agent): refused, never run with the tool.
    "tool_limits",
    # A sealed channel or thread whose environment is limited and isn't the self-hosted
    # setup's, which every self-hosted reply runs in: that network was never confirmed.
    "network_limits",
    # The self-hosted harness gave no usable answer: "unavailable, try again".
    "harness_unreachable",
    # A server the turn needs, the harness or Daimon's own tools, shows a certificate that
    # does not verify: whoever runs Daimon fixes it, never a retry.
    "certificate_unverified",
    # The provider key is serving as many turns as Daimon allows: "busy, try again".
    "provider_busy",
    # The provider asked for a pause on this key and model: "try again shortly".
    "provider_cooling",
    # The provider no longer holds this thread's conversation or files (it sat idle
    # too long): "start a new thread", never a retry.
    "session_lost",
    # A self-hosted model the tenant's harness no longer offers, or the admin's
    # allowlist no longer matches: "pick another model".
    "model_unavailable",
]
#: The same reason on a reply already under way, as its `ProviderError.native_code`.
HARNESS_UNREACHABLE: Final = "harness_unreachable"
#: Likewise a harness with no room for the conversation, before it was sent the message.
HARNESS_BUSY: Final = "harness_busy"
MissingConfigPart = Literal["agent", "environment"]


#: Why a provider whose shell is always on can't run unattended without a built-ins grant.
SHELL_UNATTENDED: Final = "This provider's shell cannot be left out without someone watching."


class AdmissionDenied(DaimonError):
    """Raised by `admit()` when the invoker policy, channel protection, balance, cap
    or channel budget gate rejects the turn.

    Carries only closed literals — no rendered user-facing text. Denial copy
    stays adapter-side. A `backend_unsupported` refusal may name its `cause`
    and the `provider` involved, so the copy can name the fix.

    A `backend_unsupported` refusal also records its `site`, the code location
    that raised it ("turn.runtime_manifest.select_runtime_row:812"): about 150
    places raise it, and logs need to say which one. It is derived from our own
    module, function and line, so it never carries request data.
    """

    def __init__(
        self,
        *,
        reason: AdmissionDenialReason,
        detail: str | None = None,
        cause: BackendRefusalCause | None = None,
        provider: str | None = None,
    ) -> None:
        super().__init__(reason if detail is None else f"{reason}: {detail}")
        self.detail: str | None = detail
        self.reason: AdmissionDenialReason = reason
        self.cause: BackendRefusalCause | None = cause
        self.provider: str | None = provider
        # Set by the turn driver or its boundary once the prompt may have reached the agent.
        self.send_attempted: bool = False
        self.site: str | None = raise_site() if reason == "backend_unsupported" else None


#: What each reason is about. Nothing looks it up while a turn runs: a last check is sorted by
#: the question it was asking (`turn.output.WITHHOLDS_ANSWER`), and the tests hold each question
#: to its own kind, so `admission.decide_who_may` refuses for `who_may` reasons only.
REASON_KINDS: Final[Mapping[AdmissionDenialReason, Literal["who_may", "money", "setup"]]] = {
    "balance_depleted": "money",
    "cap_exceeded": "money",
    "channel_budget_exceeded": "money",
    "allowance_exhausted": "money",
    "provider_hold_cap_reached": "money",
    "provider_daily_cap_reached": "money",
    "provider_daily_ceiling_reached": "money",
    "provider_price_unavailable": "money",
    "backend_unsupported": "setup",
    "provider_setup_pending": "setup",
    "private_job_unconfirmed": "setup",
    "invoker_not_allowed": "who_may",
    # Could not tell who may (`is_decided`).
    "membership_unavailable": "who_may",
    "several_agents": "who_may",
    "not_their_space": "who_may",
    "no_private_agent": "who_may",
    "outside_private_place": "who_may",
    "writers_none": "who_may",
    "runs_elsewhere": "who_may",
    "own_agents_only": "who_may",
    "client_requester": "who_may",
}


def is_decided(refusal: Exception) -> bool:
    """Whether a check that raised this found the access gone, and did not just fail to tell:
    a membership lookup or a room's facts that could not be read, or any other fault."""
    if isinstance(refusal, AdmissionDenied):
        return refusal.reason != "membership_unavailable"
    return isinstance(refusal, DmSourceSealedError) and refusal.confirmed


class OutputRefused(DaimonError):
    """A turn ran, and its finished answer may not leave; `refusal` is what its last check
    raised. Nothing may run the turn again, whatever a retry of the check would say."""

    def __init__(self, refusal: Exception) -> None:
        super().__init__(f"finished answer withheld: {type(refusal).__name__}")
        self.refusal = refusal

    @property
    def decided(self) -> bool:
        return is_decided(self.refusal)


class AudienceUnconfirmed(DaimonError):
    """The output gate could not confirm who can read the room before a progress update.

    The room's facts stayed unknown past the short wait (`turn.output.replaceable_output`),
    so the update is refused and skipped; the output latch keeps no record of it, and the
    next write checks again. A write that carries the answer is refused with
    `AdmissionDenied` (`AUDIENCE_UNCONFIRMED`) instead, which ends the turn's output.
    """

    def __init__(self) -> None:
        super().__init__("audience_unconfirmed")


_SITE = re.compile(r"[a-z_][a-z0-9_.]*\.[A-Za-z_][A-Za-z0-9_<>]*:\d+")


def raise_site(depth: int = 2) -> str | None:
    """`module.function:line` of the daimon code that constructed the refusal."""
    frame = sys._getframe(depth)  # pyright: ignore[reportPrivateUsage]
    module = str(frame.f_globals.get("__name__", ""))
    if not module.startswith("daimon."):
        return None
    site = f"{module.removeprefix('daimon.core.')}.{frame.f_code.co_name}:{frame.f_lineno}"
    return site if _SITE.fullmatch(site) else None


class DmSourceSealedError(DaimonError):
    """Raised by `reauthorize` when a DM's source channel or thread was sealed since admission.

    The DM path catches it and quarantines the conversation (its copied
    context and sessions), exactly as when the seal is found before admission.
    `confirmed` is False when the room's facts could not be read, so it only counts as shared.
    """

    def __init__(self, message: str, *, confirmed: bool = True) -> None:
        super().__init__(message)
        self.confirmed = confirmed


class MissingTurnConfigError(DaimonError):
    """Raised by `admit()` when the config cascade resolves no agent and/or
    no environment for the channel/tenant/deployment scope.

    Carries structured data only (which parts are missing, and which tier —
    if any — each part's config resolved from) so an adapter can render its
    own hint text; never rendered text itself.
    """

    def __init__(
        self,
        *,
        missing: tuple[MissingConfigPart, ...],
        agent_name_tier: ConfigTier | None,
        environment_name_tier: ConfigTier | None,
    ) -> None:
        super().__init__(f"missing turn config: {missing!r}")
        self.missing: tuple[MissingConfigPart, ...] = missing
        self.agent_name_tier: ConfigTier | None = agent_name_tier
        self.environment_name_tier: ConfigTier | None = environment_name_tier


class SessionPreparationFailed(DaimonError):
    """A configuration change could not be applied, so the turn did not run.

    Deliberately not a `TurnError`: nothing was attempted upstream. The old
    session was never torn down either, which is what `preserved` asserts and
    what the adapter's copy rests on — the caller's work is where they left it,
    and the change will be retried at their next message once `retry_after`
    has passed.
    """

    def __init__(
        self,
        *,
        reasons: tuple[str, ...],
        stage: str,
        retry_after: datetime,
        preserved: bool = True,
    ) -> None:
        super().__init__(f"session preparation failed at {stage}: {reasons!r}")
        self.reasons: tuple[str, ...] = reasons
        self.stage: str = stage
        self.retry_after: datetime = retry_after
        self.preserved: bool = preserved


class TurnNotStarted(DaimonError):
    """A turn that never got a turn slot: Stop while it waited, the queue's max
    wait, or a full queue (`daimon.core.turn.slots`). Raised for a continuation,
    so its dispatcher never settles work that did not run as delivered: it is
    offered again after a capacity miss and settled not delivered after Stop. `owner_lost`:
    the process lost its owner key before the work went to the provider; another offers it."""

    def __init__(self, result: str) -> None:
        super().__init__(f"turn not started: {result}")
        self.result = result

    @property
    def capacity(self) -> bool:
        """Nothing here was against the work itself: worth offering again."""
        return self.result in ("queue_full", "timed_out", "owner_lost")


class SessionBusyError(DaimonError):
    """A responder change reached a thread whose previous turn is still running.

    Distinct from `SessionPreparationFailed`: nothing failed and nothing is
    wrong with the configuration. The change simply cannot be made yet, and it
    must not be made *around* — the session still in flight belongs to the
    outgoing responder, so running this turn on it would answer as one agent
    inside another agent's workspace. No turn runs; the caller's next message
    after `retry_after` makes the switch.
    """

    def __init__(
        self,
        *,
        pending_reasons: tuple[str, ...],
        retry_after: datetime,
    ) -> None:
        super().__init__(f"session busy, pending {pending_reasons!r}")
        self.pending_reasons: tuple[str, ...] = pending_reasons
        self.retry_after: datetime = retry_after


class SessionAgentMismatch(DaimonError):
    """An existing workspace belongs to a different responder; leave it intact."""

    def __init__(
        self,
        *,
        mapping_id: uuid.UUID,
        session_id: str,
        source_agent_id: str,
        destination_agent_id: str,
    ) -> None:
        super().__init__(
            "This conversation belongs to another agent. Your work is kept. "
            "To use a different agent, start a new conversation."
        )
        self.mapping_id = mapping_id
        self.session_id = session_id
        self.source_agent_id = source_agent_id
        self.destination_agent_id = destination_agent_id
