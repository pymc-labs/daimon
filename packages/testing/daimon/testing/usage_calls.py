"""One Claude model request as a turn's usage record, for tests of what a turn cost."""

from __future__ import annotations

import uuid
from datetime import UTC, datetime

from anthropic.types.beta.sessions import BetaManagedAgentsSpanModelRequestEndEvent
from daimon.core.usage_compat import event_observation
from mux.contracts.usage import UsageObservation
from mux.testing.drivers.anthropic.ma_models import ma_model_usage

#: What `model_call` costs at list price: 1,000 input and 500 output tokens of claude-sonnet-4-6.
MODEL_CALL_USD = "0.0105"


def model_call(
    tenant_id: uuid.UUID, event_id: str, *, session_id: str = "session", priced: bool = True
) -> UsageObservation:
    """A request that cost `MODEL_CALL_USD`; with `priced` False one whose price is unknown."""
    observation = event_observation(
        BetaManagedAgentsSpanModelRequestEndEvent(
            id=event_id,
            type="span.model_request_end",
            is_error=False,
            model_request_start_id="start",
            processed_at=datetime(2026, 9, 29, tzinfo=UTC),
            model_usage=ma_model_usage(input_tokens=1000, output_tokens=500),
        ),
        session_id=session_id,
        model_id="claude-sonnet-4-6",
        tenant_id=str(tenant_id),
    )
    return observation if priced else observation.model_copy(update={"output_tokens": None})
