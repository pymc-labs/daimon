"""The locked worker: Gemini reads a pull request, for a review or an answer.

It holds the repository's files and the pull request's text and nothing else: no GitHub
token, agent keys, memory, connectors, web search or web page tool. Its network reaches
Python package sites only. A pusher's own fork may be checked out. A change from someone
who cannot push, or from another person's fork, is read as text by a plain model call
that has no tools and cannot run code.
"""

from __future__ import annotations

import asyncio
import time
import uuid
from collections.abc import Awaitable, Callable, Mapping
from contextlib import suppress
from dataclasses import dataclass, replace
from datetime import UTC, datetime
from decimal import Decimal
from typing import Final, Literal, Protocol, cast

import structlog
from daimon.core.channel_backend import backend_refusal_causes
from daimon.core.pricing import UsageTokens, provider_cost_of_bucket, provider_price_on
from daimon.core.stores.github_asks import RunCost, Step
from mux.contracts.completions import CompletionResult, Completions
from mux.contracts.ids import Scope
from mux.drivers.gemini import OUTCOMES, EnvironmentTransport, Transport
from mux.errors import ProviderError
from mux.profiles import INLINE_REUSE
from pydantic import JsonValue

log = structlog.get_logger(__name__)

MODEL: Final = "gemini-4-neon"
PACKAGE_SITES: Final = ("files.pythonhosted.org", "pypi.org")
_ANTIGRAVITY: Final = "antigravity-preview-05-2026"

_GOING: Final = ("in_progress", "queued")


def create_may_have_started(error: ProviderError) -> bool:
    """Whether create's outcome is unknown, rather than an explicit refusal."""
    if error.native_code == "connect_failed":
        return False
    code = error.native_error_code or ""
    if code.startswith("http_4"):
        return False
    if code == "http_503" and error.native_param == "error_body":
        return False
    return error.category not in {
        "invalid_request",
        "auth",
        "permission",
        "not_found",
        "rate_limited",
        "conflict",
    }


USAGE_EVENT_GAP_S: Final = 20.0
"""A saved healthy stream's longest usage gap was 4s; allow 16s more."""
USAGE_UNREADABLE_S: Final = 120.0
PROVIDER_CALL_TIMEOUT_S: Final = 60.0
"""Maximum time for any single provider call made by the review worker."""
RUN_ID_SAVE_GRACE_S: Final = 5.0
"""Maximum time to finish saving an accepted run id during shutdown."""

type Outcome = Literal["done", "stopped", "over_budget", "timed_out", "failed"]
type Confirmation = Literal["completed", "running", "cancelled", "failed", "unknown"]


async def _nothing(*_: object) -> None: ...


@dataclass(frozen=True)
class Order:
    """One model run. `files` is a .tar.gz of `repo/` and `pr/`; None: text only."""

    ask_id: uuid.UUID
    tenant_id: uuid.UUID
    step: Step
    prompt: str | None
    files: bytes | None
    max_usd: Decimal
    deadline: datetime
    stop: asyncio.Event
    #: Called with the sandbox's id, then again with the run's, before either is used: a
    #: process that dies leaves both for the next one to `clear`.
    holds: Callable[[str, str | None], Awaitable[None]] = _nothing
    #: Called once a run that had to wait for room, or might have, is under way.
    started: Callable[[], Awaitable[None]] = _nothing
    #: The create call may have reached the provider even if its answer is lost.
    creating: Callable[[], Awaitable[None]] = _nothing
    last_usage_at: datetime | None = None
    last_usage: dict[str, JsonValue] | None = None
    usage_seen: Callable[[str, datetime, Mapping[str, JsonValue]], Awaitable[None]] = _nothing


@dataclass(frozen=True)
class Answer:
    outcome: Outcome
    text: str
    cost: RunCost
    confirmed: Confirmation = "completed"


class Worker(Protocol):
    async def run(self, order: Order) -> Answer: ...

    async def resume(self, order: Order, environment: str, run_id: str) -> Answer:
        """Follow an existing provider run after a process restart."""
        ...

    async def clear(self, environment: str, run_id: str | None) -> bool:
        """End what a process that died left: its run, and the sandbox with the code."""
        ...

    async def completed_cost(self, run_id: str, step: Step) -> RunCost | None:
        """Read terminal measured usage before cleanup removes a saved run id."""
        ...


class NotStarted(Exception):
    """The worker could not start, so nothing was spent. `later`: the same try may work soon."""

    def __init__(self, why: str, *, later: bool = False) -> None:
        super().__init__(why)
        self.later = later


class CancellationUnconfirmed(Exception):
    """The provider did not confirm stopping; keep the sandbox for cleanup."""


class RunAbsent(Exception):
    """The provider confirmed that a saved run id has no run to settle."""


@dataclass
class _GuardedTransport:
    source: Transport
    before: Callable[[str], Awaitable[None]]

    async def create_environment(self, config: Mapping[str, JsonValue]) -> str:
        assert isinstance(self.source, EnvironmentTransport)
        await self.before("create_environment")
        return await self.source.create_environment(config)

    async def upload_archive(
        self, environment_id: str, path: str, archive: bytes, *, overwrite: bool
    ) -> None:
        assert isinstance(self.source, EnvironmentTransport)
        await self.before("upload_archive")
        await self.source.upload_archive(environment_id, path, archive, overwrite=overwrite)

    async def delete_environment(self, environment_id: str) -> None:
        assert isinstance(self.source, EnvironmentTransport)
        await self.before("delete_environment")
        await self.source.delete_environment(environment_id)

    async def create(self, request: Mapping[str, JsonValue]) -> dict[str, JsonValue]:
        await self.before("create")
        return await self.source.create(request)

    async def get(self, interaction_id: str) -> dict[str, JsonValue]:
        await self.before("get")
        return await self.source.get(interaction_id)

    async def cancel(self, interaction_id: str) -> dict[str, JsonValue]:
        await self.before("cancel")
        return await self.source.cancel(interaction_id)

    async def list_files(self, environment_id: str, path: str):
        await self.before("list_files")
        return await self.source.list_files(environment_id, path)

    async def open_file(self, environment_id: str, path: str):
        await self.before("open_file")
        return await self.source.open_file(environment_id, path)

    async def open_stream(self, interaction_id: str, *, after: str | None = None):
        await self.before("open_stream")
        return await self.source.open_stream(interaction_id, after=after)


@dataclass
class _GuardedCompletions:
    source: Completions
    before: Callable[[str], Awaitable[None]]

    async def complete(
        self,
        scope: Scope,
        model: str,
        system: str,
        prompt: str,
        max_tokens: int,
        effort: Literal["none", "low", "medium", "high"] | None = None,
    ) -> CompletionResult:
        await self.before("complete")
        return await self.source.complete(scope, model, system, prompt, max_tokens, effort)


async def _bounded[T](call: Awaitable[T]) -> T:
    return await asyncio.wait_for(call, timeout=PROVIDER_CALL_TIMEOUT_S)


@dataclass
class NeonWorker:
    """Gemini reports no cost to a plain read until a run ends, so its event stream is
    followed for the money stop. A stale stream triggers plain usage reads and then a
    bounded unknown-cost stop. The provider token ceiling is a backstop sized from the
    input price; which tokens it counts is unverified. Google refuses cancellation while
    a stream is attached, so the stream is closed first."""

    transport: Transport | None
    """None: the deployment has no Gemini key."""
    completions: Completions | None = None
    """A text-only call never creates an agent or sandbox."""
    poll_s: float = 5.0
    usage_gap_s: float = USAGE_EVENT_GAP_S
    unreadable_s: float = USAGE_UNREADABLE_S

    def guarded(self, before: Callable[[str], Awaitable[None]]) -> NeonWorker:
        """Bind every provider request of this ask to its current lease and block."""
        return replace(
            self,
            transport=_GuardedTransport(self.transport, before) if self.transport else None,
            completions=_GuardedCompletions(self.completions, before) if self.completions else None,
        )

    async def run(self, order: Order) -> Answer:
        started = time.monotonic()
        if order.prompt is None:
            raise ValueError("a new provider run needs a prompt")
        if order.files is None:
            return await self._plain(order, started)
        transport = self.transport
        if transport is None:
            raise NotStarted("the deployment has no Gemini key")
        assert isinstance(transport, EnvironmentTransport)
        network: JsonValue = {"allowlist": [{"domain": site} for site in PACKAGE_SITES]}
        keep_environment = False
        create_started = False
        try:
            environment = await _bounded(transport.create_environment({"network": network}))
        except ProviderError as error:
            raise _unpaid(error) from error
        try:
            await order.holds(environment, None)
            try:
                await _bounded(
                    transport.upload_archive(
                        environment, "/workspace", order.files, overwrite=False
                    )
                )
            except ProviderError as error:
                raise _unpaid(error) from error
            price = provider_price_on(MODEL, datetime.now(UTC).date())
            assert price is not None, "the model has a price"
            request: dict[str, JsonValue] = {
                "agent": _ANTIGRAVITY,
                "agent_config": {
                    "type": "antigravity",
                    "model": MODEL,
                    # A backstop for unreadable cost, sized for input-heavy reviews.
                    # Which token categories the provider counts here is unverified.
                    "max_total_tokens": int(order.max_usd * 1_000_000 / price.input),
                },
                # Only a checked-out change reaches this agent; it needs the code tool.
                "tools": [{"type": "code_execution"}],
                "environment": environment,
                "background": True,
                "store": True,
                "input": [
                    {
                        "type": "user_input",
                        "content": [{"type": "text", "text": order.prompt}],
                    }
                ],
            }
            try:
                if not isinstance(transport, _GuardedTransport):
                    await order.creating()
                create_started = True
                made = await _bounded(transport.create(request))
            except ProviderError as error:
                if create_may_have_started(error):
                    keep_environment = True
                    raise
                raise _unpaid(error) from error
            except TimeoutError:
                keep_environment = True
                raise
            keep_environment = True
            run_id = str(made["id"])
            try:
                answer = await self._follow(transport, order, environment, run_id, started)
            except CancellationUnconfirmed:
                raise
            except Exception:
                # The id is known: clear only when the provider confirms the run ended.
                with suppress(Exception):
                    await clear_provider_resources(
                        transport, environment, run_id, poll_s=self.poll_s
                    )
                raise
            keep_environment = answer.confirmed == "unknown"
            return answer
        except asyncio.CancelledError:
            keep_environment = create_started
            raise
        except CancellationUnconfirmed:
            keep_environment = True
            raise
        finally:
            if not keep_environment:
                await self._delete(transport, environment)

    async def _plain(self, order: Order, started: float) -> Answer:
        """One ordinary generate-content call, with no tool or environment request."""
        if order.stop.is_set() or datetime.now(UTC) >= order.deadline:
            outcome: Outcome = "stopped" if order.stop.is_set() else "timed_out"
            return Answer(
                outcome,
                "",
                RunCost(step=order.step, provider="", model="", native_id="", outcome=outcome),
            )
        completions = self.completions
        if completions is None:
            raise NotStarted("the deployment has no Gemini key")
        price = provider_price_on(MODEL, datetime.now(UTC).date())
        assert price is not None, "the model has a price"
        assert order.prompt is not None
        # A UTF-8 byte is a conservative input-token allowance before the call.
        input_cost = Decimal(len(order.prompt.encode("utf-8"))) * price.input / 1_000_000
        output_room = order.max_usd - input_cost
        if output_room < price.output / 1_000_000:
            return Answer(
                "over_budget",
                "",
                RunCost(
                    step=order.step, provider="", model="", native_id="", outcome="over_budget"
                ),
            )
        max_tokens = min(65_536, int(output_room * 1_000_000 / price.output))
        scope = Scope(
            tenant_id=str(order.tenant_id),
            account_id="github-reviews",
            principal_id="daimon",
            authorization_id=str(order.ask_id),
            platform_reason="github pull request review",
        )
        call_id = f"plain:{uuid.uuid4()}"
        if not isinstance(completions, _GuardedCompletions):
            await order.creating()
        call = asyncio.create_task(completions.complete(scope, MODEL, "", order.prompt, max_tokens))
        stopped = asyncio.create_task(order.stop.wait())
        result: CompletionResult | None = None
        try:
            remaining = max(0.0, (order.deadline - datetime.now(UTC)).total_seconds())
            done, _ = await asyncio.wait(
                {call, stopped}, timeout=remaining, return_when=asyncio.FIRST_COMPLETED
            )
            if call in done:
                try:
                    result = call.result()
                except ProviderError as error:
                    if create_may_have_started(error):
                        raise
                    raise _unpaid(error) from error
            else:
                call.cancel()
                await asyncio.gather(call, return_exceptions=True)
        finally:
            stopped.cancel()
            await asyncio.gather(stopped, return_exceptions=True)
            if not call.done():
                call.cancel()
                await asyncio.gather(call, return_exceptions=True)
        usage = result.usage if result is not None else None
        measurable = usage is not None and any(
            (usage.input_tokens, usage.output_tokens, usage.cache_read_input_tokens)
        )
        cost = (
            provider_cost_of_bucket(
                UsageTokens(
                    usage.input_tokens,
                    usage.output_tokens,
                    0,
                    usage.cache_read_input_tokens,
                ),
                price,
                long_prompt=False,
            )
            if measurable and usage is not None
            else None
        )
        amount = usage.cost_usd if usage is not None and usage.cost_usd is not None else cost
        outcome: Outcome = (
            "stopped"
            if order.stop.is_set()
            else "timed_out"
            if datetime.now(UTC) >= order.deadline
            else "failed"
            if result is None or result.refused
            else "over_budget"
            if amount is not None and amount >= order.max_usd
            else "done"
        )
        return Answer(
            outcome,
            result.text if result is not None and outcome == "done" else "",
            RunCost(
                step=order.step,
                provider=INLINE_REUSE.provider,
                model=MODEL,
                native_id=call_id,
                outcome=outcome,
                input_tokens=usage.input_tokens if usage is not None else 0,
                cached_tokens=usage.cache_read_input_tokens if usage is not None else 0,
                output_tokens=usage.output_tokens if usage is not None else 0,
                cost_usd=amount if amount is not None else order.max_usd,
                cost_estimated=amount is None,
                seconds=round(time.monotonic() - started, 1),
            ),
        )

    async def resume(self, order: Order, environment: str, run_id: str) -> Answer:
        transport = self.transport
        if transport is None:
            raise NotStarted("the deployment has no Gemini key")
        assert isinstance(transport, EnvironmentTransport)
        unconfirmed = False
        unknown = False
        missing = False
        initial: dict[str, JsonValue] | None
        try:
            try:
                initial = await _bounded(transport.get(run_id))
            except TimeoutError:
                initial = {"status": "in_progress"}
            except ProviderError as error:
                if error.category == "not_found":
                    initial = {"status": "failed"}
                    missing = True
                elif error.retryable:
                    initial = {"status": "in_progress"}
                else:
                    raise
            answer = await self._follow(
                transport,
                order,
                environment,
                run_id,
                time.monotonic(),
                initial=initial,
                missing=missing,
            )
            unknown = answer.confirmed == "unknown"
            return answer
        except CancellationUnconfirmed:
            unconfirmed = True
            raise
        finally:
            task = asyncio.current_task()
            if not unconfirmed and not unknown and (task is None or not task.cancelling()):
                await self._delete(transport, environment)

    async def clear(self, environment: str, run_id: str | None) -> bool:
        transport = self.transport
        if transport is None:
            return False
        return await clear_provider_resources(transport, environment, run_id, poll_s=self.poll_s)

    async def completed_cost(self, run_id: str, step: Step) -> RunCost | None:
        transport = self.transport
        if transport is None:
            return None
        try:
            run = await _bounded(transport.get(run_id))
        except ProviderError as error:
            if error.category == "not_found":
                raise RunAbsent from error
            return None
        except TimeoutError:
            return None
        usage = run.get("usage")
        if run.get("status") not in OUTCOMES or not isinstance(usage, dict):
            return None
        measured = _spent(usage)
        if not measured:
            return None
        fresh, cached, output = _tokens(usage)
        return RunCost(
            step=step,
            provider=INLINE_REUSE.provider,
            model=MODEL,
            native_id=run_id,
            outcome=str(run["status"]),
            input_tokens=fresh,
            cached_tokens=cached,
            output_tokens=output,
            cost_usd=measured,
        )

    async def _delete(self, transport: EnvironmentTransport, environment: str) -> bool:
        return await _delete_environment(transport, environment, poll_s=self.poll_s)

    async def _follow(
        self,
        transport: Transport,
        order: Order,
        environment: str,
        run_id: str,
        started: float,
        *,
        initial: dict[str, JsonValue] | None = None,
        missing: bool = False,
    ) -> Answer:
        live: dict[str, JsonValue] = dict(order.last_usage or {})
        last_usage_at = (
            time.monotonic() - max(0.0, (datetime.now(UTC) - order.last_usage_at).total_seconds())
            if order.last_usage_at is not None
            else time.monotonic()
        )
        plain_seen: dict[str, JsonValue] = dict(order.last_usage or {})
        last_observed_usage = dict(order.last_usage) if order.last_usage is not None else None
        saved: asyncio.Future[None] = asyncio.ensure_future(order.holds(environment, run_id))
        observed_at: datetime | None = None
        persisted_at: datetime | None = None
        unreadable_stop = False

        async def saw_usage(usage: dict[str, JsonValue]) -> None:
            nonlocal last_usage_at, observed_at, persisted_at, last_observed_usage
            live.update(usage)
            if not usage or usage == last_observed_usage:
                return
            last_observed_usage = dict(usage)
            last_usage_at = time.monotonic()
            observed_at = datetime.now(UTC)
            if saved.done():
                saved.result()
                await order.usage_seen(run_id, observed_at, last_observed_usage)
                persisted_at = observed_at

        if initial is not None and isinstance(initial.get("usage"), dict):
            await saw_usage(cast(dict[str, JsonValue], initial["usage"]))

        async def watch() -> None:
            nonlocal last_usage_at
            after: str | None = None
            while True:
                try:
                    async for event in await _bounded(transport.open_stream(run_id, after=after)):
                        inner = event.get("interaction")
                        usage = event.get("usage") or (
                            inner.get("usage") if isinstance(inner, dict) else None
                        )
                        if isinstance(usage, dict):
                            await saw_usage(usage)
                        if isinstance(event.get("event_id"), str):
                            after = cast(str, event["event_id"])
                except Exception as error:  # without it the money stop sees nothing
                    log.warning(
                        "github_reviews.stream_lost", run_id=run_id, error=type(error).__name__
                    )
                await asyncio.sleep(self.poll_s)

        watcher = asyncio.create_task(watch())
        why: Outcome | None = "stopped" if missing and order.stop.is_set() else None
        reading: asyncio.Task[dict[str, JsonValue]] | None = None
        status_update: asyncio.Future[None] | None = None
        save_timed_out = False
        try:
            cancelled = False
            save_deadline: float | None = None
            cancel_error: CancellationUnconfirmed | None = None
            run: dict[str, JsonValue] = (
                initial if initial is not None else {"status": "in_progress"}
            )
            while not saved.done():
                try:
                    if save_deadline is None:
                        await asyncio.wait_for(asyncio.shield(saved), self.poll_s)
                    else:
                        await asyncio.wait_for(
                            asyncio.shield(saved), timeout=max(0, save_deadline - time.monotonic())
                        )
                except asyncio.CancelledError:
                    cancelled = True
                    if save_deadline is None:
                        save_deadline = time.monotonic() + RUN_ID_SAVE_GRACE_S
                except TimeoutError:
                    if save_deadline is not None:
                        saved.cancel()
                        save_timed_out = True
                        raise asyncio.CancelledError from None
                if (
                    not cancelled
                    and why is None
                    and not saved.done()
                    and run.get("status") in _GOING
                ):
                    why = (
                        "stopped"
                        if order.stop.is_set()
                        else "timed_out"
                        if datetime.now(UTC) >= order.deadline
                        else "over_budget"
                        if _spent(live) >= order.max_usd
                        else None
                    )
                    if why is not None:
                        watcher.cancel()
                        await asyncio.gather(watcher, return_exceptions=True)
                        try:
                            run = await self._cancel(transport, run_id)
                        except CancellationUnconfirmed as error:
                            cancel_error = error
            saved.result()
            if observed_at is not None and observed_at != persisted_at:
                assert last_observed_usage is not None
                await order.usage_seen(run_id, observed_at, last_observed_usage)
            if cancelled:
                raise asyncio.CancelledError
            if cancel_error is not None:
                raise cancel_error
            if why is None and run.get("status") in _GOING:
                status_update = asyncio.ensure_future(order.started())
            while why is None and run.get("status") in _GOING:
                with suppress(TimeoutError):
                    await asyncio.wait_for(order.stop.wait(), self.poll_s)
                now = time.monotonic()
                unreadable = False
                if now - last_usage_at > self.usage_gap_s:
                    plain = run.get("usage")
                    if isinstance(plain, dict) and plain and plain != plain_seen:
                        plain_seen = dict(plain)
                        await saw_usage(plain)
                    else:
                        unreadable = now - last_usage_at >= self.usage_gap_s + self.unreadable_s
                spent = _spent(live)
                why = (
                    "stopped"
                    if order.stop.is_set()
                    else "timed_out"
                    if datetime.now(UTC) >= order.deadline
                    else "over_budget"
                    if spent >= order.max_usd or unreadable
                    else None
                )
                if why is not None:
                    unreadable_stop = why == "over_budget" and unreadable and spent < order.max_usd
                    if reading is not None:
                        reading.cancel()
                        await asyncio.gather(reading, return_exceptions=True)
                        reading = None
                    watcher.cancel()
                    await asyncio.gather(watcher, return_exceptions=True)
                    run = await self._cancel(transport, run_id)
                    break
                if reading is None:
                    reading = asyncio.create_task(_bounded(transport.get(run_id)))
                    continue
                if not reading.done():
                    continue
                try:
                    run = reading.result()
                except ProviderError as error:
                    if error.category == "not_found":
                        # The provider confirms the saved id is gone; settle its reserved cost.
                        run = {"status": "failed"}
                        break
                    if not error.retryable:
                        raise
                    log.warning(
                        "github_reviews.poll_failed",
                        run_id=run_id,
                        causes=backend_refusal_causes(error),
                    )
                except TimeoutError:
                    log.warning("github_reviews.poll_timed_out", run_id=run_id)
                finally:
                    reading = None
                if isinstance(run.get("usage"), dict) and run["usage"] != plain_seen:
                    plain_seen = dict(cast(dict[str, JsonValue], run["usage"]))
                    await saw_usage(plain_seen)
                if run.get("status") not in _GOING:
                    break
        except asyncio.CancelledError:
            if not saved.done() and not save_timed_out:
                try:
                    await asyncio.wait_for(asyncio.shield(saved), RUN_ID_SAVE_GRACE_S)
                except (TimeoutError, asyncio.CancelledError):
                    saved.cancel()
            raise
        except CancellationUnconfirmed:
            raise
        except BaseException:
            # Nobody will read this run, so it must not go on spending.
            watcher.cancel()
            await asyncio.gather(watcher, return_exceptions=True)
            with suppress(ProviderError):
                await self._cancel(transport, run_id)
            raise
        finally:
            if reading is not None:
                reading.cancel()
                await asyncio.gather(reading, return_exceptions=True)
            if status_update is not None:
                status_update.cancel()
                await asyncio.gather(status_update, return_exceptions=True)
            watcher.cancel()
            await asyncio.gather(watcher, return_exceptions=True)
        if not run.get("usage"):
            run = {**run, "usage": dict(live)}
        if run.get("status") == "unknown":
            return Answer(
                "failed",
                "",
                RunCost(step=order.step, provider="", model="", native_id="", outcome="failed"),
                "unknown",
            )
        usage = cast(Mapping[str, JsonValue], run["usage"])
        fresh, cached, output = _tokens(usage)
        status = run.get("status")
        ended: Outcome = (
            "done"
            if status == "completed"
            else "over_budget"
            if status in ("incomplete", "budget_exceeded")
            else "failed"
        )
        outcome = (
            "done"
            if status == "completed"
            and (why == "timed_out" or (unreadable_stop and 0 < _spent(usage) < order.max_usd))
            else why or ("over_budget" if _spent(usage) >= order.max_usd else ended)
        )
        cost = RunCost(
            step=order.step,
            provider=INLINE_REUSE.provider,
            model=MODEL,
            native_id=run_id,
            outcome=outcome,
            input_tokens=fresh,
            cached_tokens=cached,
            output_tokens=output,
            # With nothing reported the cost is unknown, so it counts as the most it can be.
            cost_usd=_spent(usage) or order.max_usd,
            cost_estimated=not _spent(usage),
            seconds=round(time.monotonic() - started, 1),
        )
        confirmed: Confirmation = (
            "completed"
            if status == "completed"
            else "cancelled"
            if status == "cancelled"
            else "failed"
            if status in OUTCOMES
            else "running"
            if status in _GOING
            else "unknown"
        )
        return Answer(outcome, _last_text(run), cost, confirmed)

    async def _cancel(self, transport: Transport, run_id: str) -> dict[str, JsonValue]:
        """Cancel, and try again while Google still counts the closed stream as attached."""
        try:
            run = await _cancel_run(transport, run_id, poll_s=self.poll_s)
        except (TimeoutError, ProviderError) as error:
            raise CancellationUnconfirmed from error
        if run.get("status") not in OUTCOMES:
            raise CancellationUnconfirmed("the provider has not confirmed the run ended")
        return run


async def clear_provider_resources(
    transport: Transport, environment: str, run_id: str | None, *, poll_s: float = 5.0
) -> bool:
    """Confirm both resources are gone; callers retry when either cannot be confirmed."""
    assert isinstance(transport, EnvironmentTransport)
    if run_id is not None:
        try:
            if (await _bounded(transport.get(run_id))).get("status") not in OUTCOMES:
                ended = await _cancel_run(transport, run_id, poll_s=poll_s)
                if ended.get("status") not in OUTCOMES:
                    return False
        except TimeoutError:
            log.warning("github_reviews.cleanup_read_timed_out", run_id=run_id)
            return False
        except ProviderError as error:
            if error.category != "not_found":
                log.warning(
                    "github_reviews.run_left",
                    run_id=run_id,
                    causes=backend_refusal_causes(error),
                )
                return False
    return await _delete_environment(transport, environment, poll_s=poll_s)


async def _delete_environment(
    transport: EnvironmentTransport, environment: str, *, poll_s: float
) -> bool:
    for again in (True, True, False):
        try:
            await _bounded(transport.delete_environment(environment))
            return True
        except TimeoutError:
            log.warning("github_reviews.sandbox_delete_timed_out", environment=environment)
            return False
        except ProviderError as error:
            if error.category == "not_found":
                return True
            if not again:
                log.warning(
                    "github_reviews.sandbox_left",
                    environment=environment,
                    causes=backend_refusal_causes(error),
                )
        await asyncio.sleep(poll_s)
    return False


async def _cancel_run(transport: Transport, run_id: str, *, poll_s: float) -> dict[str, JsonValue]:
    for wait_s in (1, 2, 4, 8, 16):
        try:
            await _bounded(transport.cancel(run_id))
            break
        except ProviderError as error:
            log.warning(
                "github_reviews.cancel_refused",
                run_id=run_id,
                causes=backend_refusal_causes(error),
            )
            try:
                observed = await _bounded(transport.get(run_id))
                if observed.get("status") not in _GOING:
                    return observed
            except ProviderError as missing:
                if missing.category == "not_found":
                    return {"status": "failed"}
            except TimeoutError:
                pass
            await asyncio.sleep(min(wait_s, poll_s))
    else:
        await _bounded(transport.cancel(run_id))
    for _ in range(3):
        try:
            return await _bounded(transport.get(run_id))
        except ProviderError as error:
            if error.category == "not_found":
                return {"status": "failed"}
            if not error.retryable:
                raise
            await asyncio.sleep(poll_s)
    try:
        return await _bounded(transport.get(run_id))
    except ProviderError as error:
        if error.category == "not_found":
            return {"status": "failed"}
        raise


def _unpaid(error: ProviderError) -> NotStarted:
    """Google refused before the model ran."""
    return NotStarted(f"Google refused: {error.category}", later=error.retryable)


def _tokens(usage: Mapping[str, JsonValue]) -> tuple[int, int, int]:
    """New input, cached input and output with thinking; one not reported yet is 0."""

    def count(name: str) -> int:
        value = usage.get(name)
        return value if isinstance(value, int) else 0

    cached = count("total_cached_tokens")
    fresh = max(count("total_input_tokens") - cached, 0)
    return fresh, cached, count("total_output_tokens") + count("total_thought_tokens")


def _spent(usage: Mapping[str, JsonValue]) -> Decimal:
    price = provider_price_on(MODEL, datetime.now(UTC).date())
    assert price is not None, "the model has a price"
    fresh, cached, output = _tokens(usage)
    # Google reports the run's total, not each request, so no request is known to be long.
    cost = provider_cost_of_bucket(UsageTokens(fresh, output, 0, cached), price, long_prompt=False)
    assert cost is not None, "only a long request can have no price"
    return cost


def _last_text(run: Mapping[str, JsonValue]) -> str:
    """The run's last message."""
    steps = run.get("steps")
    for step in reversed(steps if isinstance(steps, list) else []):
        if not isinstance(step, dict) or step.get("type") != "model_output":
            continue
        content = step.get("content")
        texts = [
            str(part.get("text") or "")
            for part in (content if isinstance(content, list) else [])
            if isinstance(part, dict) and part.get("type") == "text"
        ]
        if any(texts):
            return "".join(texts)
    return ""
