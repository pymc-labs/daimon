"""Every admission refusal reads as one step outcome (D5): only what clears by itself retries."""

from __future__ import annotations

import re
import uuid
from typing import get_args

import pytest
from daimon.core.ma_resolver import MAResolverMissError
from daimon.core.turn.errors import AdmissionDenialReason, AdmissionDenied, BackendRefusalCause
from daimon.core.workflows.step_errors import Restart, classify_step_error
from daimon.testing.turn_fakes import data_retention_refusal

RETRY_REASONS = {"provider_setup_pending", "membership_unavailable"}
RETRY_CAUSES = {
    "harness_unreachable",
    "preparation_busy",
    "provider_busy",
    "provider_cooling",
    "session_lost",
}
JARGON = re.compile(r"\b(backend|tenant|session|admission|traceback)\b", re.IGNORECASE)


@pytest.mark.parametrize("reason", get_args(AdmissionDenialReason))
def test_every_refusal_reason_retries_only_if_it_clears_by_itself(reason: str) -> None:
    failed = classify_step_error(AdmissionDenied(reason=reason), site="test")  # pyright: ignore[reportArgumentType]
    want = "retryable" if reason in RETRY_REASONS else "gate"
    assert (failed.error_class, failed.reason) == (want, reason)
    assert failed.message and not JARGON.search(failed.message), failed.message


@pytest.mark.parametrize("cause", get_args(BackendRefusalCause))
def test_every_refusal_cause_retries_only_if_it_clears_by_itself(cause: str) -> None:
    # The one balance cause; every other names why a provider refused.
    reason = "balance_depleted" if cause == "no_credit_yet" else "backend_unsupported"
    err = AdmissionDenied(reason=reason, cause=cause)  # pyright: ignore[reportArgumentType]
    failed = classify_step_error(err, site="test")
    want = "retryable" if cause in RETRY_CAUSES else "gate"
    assert failed.error_class == want, failed
    assert failed.reason == ("session_lost" if cause == "session_lost" else reason)
    assert failed.message and not JARGON.search(failed.message), failed.message


def test_other_errors_are_named_without_their_text() -> None:
    miss = MAResolverMissError(kind="environment", tenant_id=uuid.uuid4(), daimon_tag="x")
    gone = classify_step_error(miss, site="test")
    assert (gone.error_class, gone.reason) == ("fatal", "environment_gone")
    assert classify_step_error(Restart("again"), site="test").error_class == "retryable"
    blocked = classify_step_error(data_retention_refusal(), site="test")
    assert (blocked.error_class, blocked.reason) == ("gate", "model_unavailable")
    assert blocked.message.endswith("Pick another model, like Opus 5.5."), "and what to do"
    bug = classify_step_error(KeyError("private detail"), site="test")
    assert (bug.error_class, bug.reason) == ("fatal", "step_error")
    assert "private detail" not in bug.message
