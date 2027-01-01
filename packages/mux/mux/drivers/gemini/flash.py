"""Explicit host Flash policy; no client creation, retry or implicit selection."""

import asyncio
import logging
import sys
from collections.abc import AsyncIterator, Awaitable, Callable, Mapping
from collections.abc import Set as AbstractSet
from copy import deepcopy
from dataclasses import dataclass, replace
from typing import Literal, Protocol, cast

from pydantic import JsonValue

from mux.contracts.ids import ModelRef
from mux.contracts.resources import Agent
from mux.drivers.gemini.mcp_auth import model_request
from mux.drivers.gemini.transport import (
    DispatchCheck,
    DispatchCompletion,
    EnvironmentListing,
    EnvironmentTransport,
    EnvironmentUse,
    Object,
    Transport,
    object_value,
    settling_dispatch,
    string,
)
from mux.errors import ContainmentRefused, ProviderError, UnsupportedCapability
from mux.profiles.gemini import OPT_IN_MODELS

log = logging.getLogger(__name__)

FLASH_PRIMARY = "gemini-3.8-flash"
FLASH_MODELS = (FLASH_PRIMARY, "gemini-flash-latest", "gemini-3.5-flash-lite")
# Every model an attempt may name. An opt-in model is only ever its own single attempt.
ATTEMPT_MODELS = (*FLASH_MODELS, *OPT_IN_MODELS)


@dataclass(frozen=True)
class FlashAttempt:
    model: ModelRef
    attempt: int
    outcome: Literal["accepted", "refused", "unknown"]
    http_status: int | None = None
    interaction_id: str | None = None
    # False when dispatch was refused locally, the connection never opened, or the driver
    # found that the create began no run.
    sent: bool = True
    # The wait Google named for a rate limit, in seconds.
    retry_after_s: float | None = None


class FlashAccounting(Protocol):
    """Caller persists a hold before each dispatch, and preserves its outcome.

    A failed accounting operation stops the chain; a 503 `ProviderError` from
    `before_attempt` instead skips that model, unsent. Actuals arrive via scoped
    Usage. Free calls are reported `refused`: an HTTP 4xx that rejected the
    request itself, a 503 that refused the work (both with their status, no
    interaction returned), or a create that never reached Google (`sent=False`).
    Anything Google may have accepted stays `unknown`.
    An owner may also offer `release_unbilled(interaction_id=...)`, called when
    an interaction is read back cancelled, unbilled and with no step but its input.
    """

    async def before_attempt(self, *, model: ModelRef, attempt: int) -> None: ...
    async def after_attempt(self, *, receipt: FlashAttempt) -> None: ...


_DEFINITE = ("invalid_request", "auth", "permission", "not_found")


def definite_rejection(error: ProviderError) -> int | None:
    """The 4xx status of a create Google rejected outright, else None.

    Needs the provider's own HTTP status: a local refusal (no status), e.g. a
    response check after a 200, may follow an accepted request. Timeouts, a bare
    429, 5xx and network failures may have been accepted too; a 429 naming its
    QuotaFailure was not.
    """
    code = error.native_error_code or ""
    if code == "http_429" and error.native_code in ("quota_zero", "quota_daily", "quota_exhausted"):
        return 429  # Google's QuotaFailure: refused before any interaction existed
    if error.category not in _DEFINITE or not code.startswith("http_4"):
        return None
    status = code.removeprefix("http_")
    return int(status) if status.isdigit() else None


def only_input_steps(steps: object) -> bool:
    """No step but the caller's own input: Gemini produced nothing for it."""
    if steps is None:
        return True
    if not isinstance(steps, list):
        return False
    return all(
        isinstance(step, dict) and cast(dict[str, object], step).get("type") == "user_input"
        for step in cast(list[object], steps)
    )


class FlashTransport:
    def __init__(
        self,
        source: Transport,
        accounting: FlashAccounting,
        *,
        native_agent: Agent | None = None,
        primary: str = FLASH_PRIMARY,
    ) -> None:
        if primary not in (FLASH_PRIMARY, *OPT_IN_MODELS):
            raise ValueError("an explicit Flash or opt-in primary is required")
        self._primary = primary
        self._native_agent = native_agent
        self.source, self.accounting = source, accounting
        self._models: dict[str, ModelRef] = {}

    def model_for_interaction(self, interaction: str) -> ModelRef | None:
        return self._models.get(interaction)

    @property
    def dispatch_check(self) -> DispatchCheck | None:
        return getattr(self.source, "dispatch_check", None)

    async def create(self, request: Mapping[str, JsonValue]) -> Object:
        with settling_dispatch() as completion:
            return await self._create(request, completion)

    async def _create(
        self, request: Mapping[str, JsonValue], completion: DispatchCompletion
    ) -> Object:
        request = deepcopy(dict(request))
        capped = model_request(dict(request))
        original = {} if capped else object_value(request["agent_config"])
        required = (
            self._native_agent.spec.model.id if self._native_agent is not None else self._primary
        )
        if (
            required not in (FLASH_PRIMARY, *OPT_IN_MODELS)
            or (request.get("model") if capped else original.get("model")) != required
        ):
            raise ProviderError(
                "invalid_request", retryable=False, native_code="flash_primary_required"
            )
        models = FLASH_MODELS
        if required in OPT_IN_MODELS:
            # A 503 on an opt-in model is the turn's answer, never a silent switch to Flash.
            models = (required,)
        if self._native_agent is not None:
            if capped:
                raise ProviderError(
                    "invalid_request", retryable=False, native_code="named_agent_model_required"
                )
            if request.get(
                "agent"
            ) != self._native_agent.ref.id or self._native_agent.spec.model != ModelRef(
                provider="gemini", id=required
            ):
                raise ProviderError(
                    "invalid_request", retryable=False, native_code="named_agent_model_required"
                )
            # A retained native definition cannot be replaced by the inline fallback chain.
            models = (self._native_agent.spec.model.id,)
        overloaded: ProviderError | None = None
        for index, name in enumerate(models):
            model = ModelRef(provider="gemini", id=name)
            attempt = index + 1
            bounded = dict(request)
            if capped:
                bounded["model"] = name
            else:
                bounded["agent_config"] = {**original, "model": name}
            held = False
            try:
                await self.accounting.before_attempt(model=model, attempt=attempt)
                held = True
                return await self._dispatch(bounded, model, attempt, completion)
            except ContainmentRefused:
                if overloaded is None:
                    raise
                log.warning("gemini_fallback_dispatch_refused attempt=%s", attempt)
                raise overloaded from None
            except ProviderError as error:
                # Only a 503 moves down the chain; a rejected request is the answer.
                if error.category != "overloaded" or error.native_code != "503":
                    raise
                if index + 1 == len(models):
                    raise
                if held:
                    overloaded = error
        raise ProviderError("upstream", retryable=False, native_code="flash_chain_exhausted")

    async def _dispatch(
        self,
        request: Mapping[str, JsonValue],
        model: ModelRef,
        attempt: int,
        completion: DispatchCompletion,
    ) -> Object:
        """Publish one receipt for each reserved hold.

        However the create ends, the receipt is published: a timeout, a cancel or a
        malformed reply after the send stays `unknown` (Google may have accepted it),
        so the hold is never left without an outcome and the next attempt in this
        context is never refused for a missing receipt.
        """
        receipt = FlashAttempt(model=model, attempt=attempt, outcome="unknown")
        try:
            reply = await self.source.create(request)
            # No fallback on malformed/lost acceptance or persistence failure.
            interaction = string(reply["id"])
            if not completion.identity_only:
                string(reply["status"])
            self._models[interaction] = model
            receipt = FlashAttempt(
                model=model, attempt=attempt, outcome="accepted", interaction_id=interaction
            )
            return reply
        except ContainmentRefused:
            receipt = FlashAttempt(model=model, attempt=attempt, outcome="refused", sent=False)
            raise
        except ProviderError as error:
            refused = error.category == "overloaded" and error.native_code == "503"
            rejected = definite_rejection(error)
            unsent = error.category == "transient_network" and error.native_code == "connect_failed"
            receipt = FlashAttempt(
                model=model,
                attempt=attempt,
                outcome="refused" if refused or rejected is not None or unsent else "unknown",
                http_status=503 if refused else rejected,
                sent=not unsent,
                retry_after_s=error.retry_after_s if error.category == "rate_limited" else None,
            )
            if receipt.outcome == "unknown" and await completion.never_began(error):
                receipt = replace(receipt, outcome="refused", sent=False)
            raise
        finally:
            # Awaited in this task, never shielded: the owner's per-attempt marker is
            # context-local, and a shielded task would clear only its own copy. A
            # create cancelled once still completes this await.
            unwinding = sys.exc_info()[1]
            # Not `unwinding`, which also sees an exception the caller is handling.
            accepted = completion.accepted and receipt.outcome == "accepted"
            try:
                await self.accounting.after_attempt(receipt=receipt)
            except asyncio.CancelledError as error:
                if not accepted:
                    raise
                # As during the create: the driver saves the id, then the cancel goes on.
                completion.error = error
            except Exception as error:
                # A failed receipt never replaces a cancel or timeout in flight (the
                # hold stays for the TTL). Preserve a deferred acceptance error
                # so the driver still receives the id and can save it.
                if completion.error is None:
                    if accepted:
                        completion.error = error
                    elif unwinding is None or isinstance(unwinding, ProviderError):
                        raise
                log.warning(
                    "gemini_attempt_receipt_failed attempt=%s outcome=%s",
                    attempt,
                    receipt.outcome,
                )

    def mount_echo_digests(self, interaction_id: str) -> frozenset[str]:
        digests = getattr(self.source, "mount_echo_digests", None)
        return frozenset() if digests is None else digests(interaction_id)

    def bind_mount_echo(self, interaction_id: str, digests: AbstractSet[str]) -> None:
        bind = getattr(self.source, "bind_mount_echo", None)
        if bind is not None:
            bind(interaction_id, digests)

    async def get(self, interaction_id: str) -> Object:
        reply = await self.source.get(interaction_id)
        await self._release_unbilled(interaction_id, reply)
        return reply

    async def cancel(self, interaction_id: str) -> Object:
        reply = await self.source.cancel(interaction_id)
        await self._release_unbilled(interaction_id, reply)
        return reply

    async def _release_unbilled(self, interaction_id: str, reply: Mapping[str, object]) -> None:
        """A cancelled interaction that never ran frees its hold at once.

        Never ran: cancelled, no usage, and no step but the caller's own input
        (Gemini's stamps cannot show it: `updated` stays equal to `created` even
        while a run works). Settlement otherwise waits for a usage reading that
        never comes. Anything that may have run keeps its hold for settlement or
        the TTL. Keyed by the
        interaction alone, so a cancel seen by another transport (a deadline
        cleanup, a later poll) releases it too. A failed release is logged and
        left to the hold's TTL, never raised into the turn.
        """
        release = cast(
            Callable[..., Awaitable[object]] | None,
            getattr(self.accounting, "release_unbilled", None),
        )
        if (
            release is None
            or reply.get("status") != "cancelled"
            or reply.get("usage") is not None
            or not only_input_steps(reply.get("steps"))
        ):
            return
        try:
            await release(interaction_id=interaction_id)
        except Exception:
            log.warning("gemini_hold_release_failed interaction_id=%s", interaction_id)

    async def list_files(self, environment_id: str, path: str) -> EnvironmentListing:
        return await self.source.list_files(environment_id, path)

    async def open_file(self, environment_id: str, path: str) -> AsyncIterator[bytes]:
        return await self.source.open_file(environment_id, path)

    def _environments(self) -> EnvironmentTransport:
        if not isinstance(self.source, EnvironmentTransport):
            raise UnsupportedCapability(("environment_upload",), "gemini.inline_reuse")
        return self.source

    async def create_environment(self, config: Mapping[str, JsonValue]) -> str:
        return await self._environments().create_environment(config)

    async def upload_archive(
        self, environment_id: str, path: str, archive: bytes, *, overwrite: bool
    ) -> None:
        await self._environments().upload_archive(
            environment_id, path, archive, overwrite=overwrite
        )

    async def environment_last_used(self, environment_id: str) -> str | None:
        source = self.source
        if not isinstance(source, EnvironmentUse):
            return None
        return await source.environment_last_used(environment_id)

    async def delete_environment(self, environment_id: str) -> None:
        await self._environments().delete_environment(environment_id)

    async def open_stream(
        self, interaction_id: str, *, after: str | None = None
    ) -> AsyncIterator[Object]:
        return await self.source.open_stream(interaction_id, after=after)
