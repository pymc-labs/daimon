"""Side calls on a harness: `POST /v0/complete`, one metered model request outside any session."""

from __future__ import annotations

import asyncio
import logging
import uuid
from decimal import Decimal

from pydantic import ValidationError

from mux.contracts.completions import CompletionEffort, CompletionResult, CompletionUsage
from mux.contracts.ids import Scope
from mux.drivers.selfhosted import wire
from mux.drivers.selfhosted.events import refuse_missing_capabilities
from mux.drivers.selfhosted.transport import DirectTransport
from mux.errors import ProviderError

log = logging.getLogger(__name__)

# A call cut off on the way, or still running, is read back by its id for this long:
# longer than the harness gives one side call, so a call it ran is always seen ending.
FOLLOW_UP_SECONDS = 300.0
POLL_SECONDS = (0.5, 5.0)  # first and longest wait between reads


class SelfHostedCompletions:
    """Refuses unless the live harness lists `complete`; its list is read once per instance.
    An effort the harness does not take is dropped, as on a turn.

    Each call sends a new request id, so a retry is a new, separately billed request. A send
    cut off on the way is followed up by that id, so a call the harness ran is billed.
    `hosts` are the only ones that may run any of its calls."""

    def __init__(self, transport: DirectTransport, hosts: wire.HostRule | None = None) -> None:
        self._transport = transport
        self._hosts = hosts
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
        if effort is not None and "effort" not in self._capabilities:
            log.info("selfhosted.effort_dropped", extra={"model": model, "effort": effort})
            effort = None
        request = wire.CompleteRequest(
            request_id=uuid.uuid4().hex,
            model=model,
            system=system,
            prompt=prompt,
            max_tokens=max_tokens,
            effort=effort or "none",
            hosts=self._hosts,
        )
        if missing := wire.required_capabilities(request) - self._capabilities:
            raise refuse_missing_capabilities((), missing)
        answer = await self._answer(request)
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

    async def _answer(self, request: wire.CompleteRequest) -> wire.CompleteResponse:
        """The call's final answer. A send that failed on the way may still have run, and been
        paid for, so the harness is asked by the call's id; an id it never saw never ran."""
        cut: ProviderError | None = None
        try:
            answer = _read(
                await self._transport.request_sessionless(
                    "POST", "/v0/complete", body=request.model_dump(mode="json")
                )
            )
        except ProviderError as error:
            if not error.retryable:
                raise
            cut = error
        else:
            if answer.state != "running":
                return answer
        delay, longest = POLL_SECONDS
        deadline = asyncio.get_running_loop().time() + FOLLOW_UP_SECONDS
        while asyncio.get_running_loop().time() < deadline:
            await asyncio.sleep(delay)
            delay = min(delay * 2, longest)
            try:
                raw = await self._transport.request_sessionless(
                    "GET", f"/v0/complete/{request.request_id}"
                )
            except ProviderError as error:
                if cut is not None and error.category == "not_found":
                    raise cut from None
                if error.retryable:
                    continue
                raise
            if (answer := _read(raw)).state == "lost" and cut is not None:
                raise cut  # it ended unpaid: the send's own error stands
            if answer.state != "running":
                return answer
        raise ProviderError("upstream", retryable=False, native_code="complete_running")


def _read(raw: object) -> wire.CompleteResponse:
    try:
        return wire.CompleteResponse.model_validate(raw)
    except ValidationError:
        raise ProviderError("upstream", retryable=False, native_code="malformed_complete") from None
