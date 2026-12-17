"""Side calls on a harness: `POST /v0/complete`, one metered model request outside any session."""

from __future__ import annotations

import uuid
from decimal import Decimal

from pydantic import ValidationError

from mux.contracts.completions import CompletionEffort, CompletionResult, CompletionUsage
from mux.contracts.ids import Scope
from mux.drivers.selfhosted import wire
from mux.drivers.selfhosted.events import refusal
from mux.drivers.selfhosted.transport import DirectTransport
from mux.errors import ProviderError


class SelfHostedCompletions:
    """Refuses unless the live harness lists `complete`; its list is read once per instance.

    Each call sends a new request id, so a retry is a new, separately billed request."""

    def __init__(self, transport: DirectTransport) -> None:
        self._transport = transport
        self._capabilities: frozenset[str] | None = None

    async def complete(
        self,
        scope: Scope,
        model: str,
        system: str,
        prompt: str,
        max_tokens: int,
        effort: CompletionEffort | None = None,
    ) -> CompletionResult:
        if self._capabilities is None:
            health = await self._transport.request_sessionless("GET", "/v0/healthz")
            try:
                listed = wire.HealthResponse.model_validate(health).capabilities
                self._capabilities = frozenset(listed)
            except ValidationError:
                raise ProviderError(
                    "upstream", retryable=False, native_code="malformed_health"
                ) from None
        request = wire.CompleteRequest(
            request_id=uuid.uuid4().hex,
            model=model,
            system=system,
            prompt=prompt,
            max_tokens=max_tokens,
            effort=effort or "none",
        )
        if missing := wire.required_capabilities(request) - self._capabilities:
            raise refusal((), missing)
        raw = await self._transport.request_sessionless(
            "POST", "/v0/complete", body=request.model_dump(mode="json")
        )
        try:
            answer = wire.CompleteResponse.model_validate(raw)
        except ValidationError:
            raise ProviderError(
                "upstream", retryable=False, native_code="malformed_complete"
            ) from None
        usage = answer.usage
        if answer.request_id != request.request_id or answer.state != "completed" or usage is None:
            # A lost call has no usage to bill; the harness never retries it under this id.
            raise ProviderError("upstream", retryable=False, native_code=f"complete_{answer.state}")
        written = usage.cache_write_tokens or 0
        uncached = usage.input_tokens - usage.cached_input_tokens - written
        if uncached < 0 or usage.reasoning_tokens > usage.output_tokens:
            raise ProviderError("upstream", retryable=False, native_code="invalid_usage_subsets")
        return CompletionResult(
            text=answer.text,
            refused=answer.refused,
            usage=CompletionUsage(
                input_tokens=uncached,
                output_tokens=usage.output_tokens,
                cache_read_input_tokens=usage.cached_input_tokens,
                cache_write_input_tokens=written,
                cost_usd=None if usage.cost_usd is None else Decimal(usage.cost_usd),
                request_id=usage.request_id,
            ),
        )
