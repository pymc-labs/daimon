"""One reading of an exception a step executor caught: retry, block, gate or fail (D5).

Every executor catch-all (`runs.execute`, the agent step's turn, the provider lane's
admission) calls `classify_step_error`, so a refusal that clears by itself retries, a
provider's daily cap waits like a spend gate, a refusal names its fix, and only a bug
fails the step with a plain message and a traceback in the logs. Logs carry the reason,
type, site and cause chain (`backend_refusal_causes`), never the message text.
"""

from __future__ import annotations

from typing import Final

import structlog
from daimon.core.channel_backend import backend_refusal_causes, transient_failure
from daimon.core.continuity.wakes import is_transient_denial
from daimon.core.ma_resolver import MAResolverMissError
from daimon.core.provider_routine import refusal_text
from daimon.core.space_reads import KeysMoved
from daimon.core.turn.errors import AdmissionDenied
from daimon.core.turn.notices import RefusalNouns, admission_refusal_text
from daimon.core.workflows import engine

log = structlog.get_logger(__name__)

#: A provider's daily spend cap or ceiling: it resets at midnight UTC, so the step waits
#: `blocked` like on a spend gate (`preflight.GATE_REASONS`) instead of failing.
CAP_REASONS: Final = frozenset({"provider_daily_cap_reached", "provider_daily_ceiling_reached"})
#: The provider dropped the lane's conversation (it sat idle through a long ask).
SESSION_LOST: Final = "session_lost"
#: Refusal causes a retry clears: busy, cooling, or an edit still settling.
_TRANSIENT_CAUSES: Final = frozenset({"preparation_busy", "provider_busy", "provider_cooling"})
_NOUNS: Final = RefusalNouns.for_caller(None)
_BUSY: Final = "Daimon was busy and couldn't run this step. It tries again shortly."
_BROKEN: Final = "Something went wrong running this step. Ask an admin to check the logs."
_GONE: Final = {
    "agent": "This step's agent is gone. Pick another agent in the workflow, or ask an admin.",
    "environment": (
        "This step's cloud computer is gone. Pick another in the workflow, or ask an admin."
    ),
}


class Restart(RuntimeError):
    """The attempt can't go on where it was; the next attempt starts afresh (retryable)."""


def classify_step_error(err: BaseException, *, site: str) -> engine.Failed:
    """The step outcome `err` stands for, logged once with its cause (never its text)."""
    failed = _classify(err)
    fields: dict[str, object] = {
        "site": site,
        "reason": failed.reason,
        "error_class": failed.error_class,
        "error_type": type(err).__name__,
        "causes": backend_refusal_causes(err),
    }
    if isinstance(err, AdmissionDenied):
        fields |= {"cause": err.cause, "provider": err.provider, "raised_at": err.site}
    if failed.reason == "step_error":
        log.exception("workflow.step.errored", **fields)
    else:
        log.warning("workflow.step.errored", **fields)
    return failed


def _classify(err: BaseException) -> engine.Failed:
    if isinstance(err, AdmissionDenied):
        text = refusal_text(err) or admission_refusal_text(
            err.reason, _NOUNS, cause=err.cause, provider=err.provider
        )
        if err.cause == SESSION_LOST:
            return engine.Failed("retryable", text, SESSION_LOST)
        if (
            is_transient_denial(err)
            or err.cause in _TRANSIENT_CAUSES
            or err.reason == "provider_setup_pending"
        ):
            return engine.Failed("retryable", text, err.reason)
        return engine.Failed("gate", text, err.reason)
    if isinstance(err, KeysMoved):
        # The lane's session was made for other keys: its run stops, and a new run starts
        # with what the place reaches now (`agent_mcp_credentials.mirror_continued_session`).
        return engine.Failed("gate", str(err), "keys_moved")
    if isinstance(err, MAResolverMissError):
        return engine.Failed("fatal", _GONE[err.kind], f"{err.kind}_gone")
    if isinstance(err, Restart):
        return engine.Failed("retryable", str(err), "restarted")
    if transient_failure(err):
        return engine.Failed("retryable", _BUSY, "transient")
    return engine.Failed("fatal", _BROKEN, "step_error")
