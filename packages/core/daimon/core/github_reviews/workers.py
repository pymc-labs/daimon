"""The locked workers: DeepSeek reviews (the self-hosted harness), Gemini answers (Interactions).

A worker holds the repository's files and the pull request's text and nothing else: no
GitHub token, agent keys, memory, connectors, web search or web page tool. Its network
reaches Python package sites only. An order without files gives DeepSeek no tools and Gemini an
empty sandbox with no network; that is how a pull request from someone who cannot push is
read, so its code never runs.
"""

from __future__ import annotations

import asyncio
import base64
import os
import time
import uuid
from collections.abc import Awaitable, Callable, Mapping
from contextlib import suppress
from dataclasses import dataclass, field
from datetime import UTC, datetime
from decimal import Decimal
from typing import Final, Literal, Protocol, cast

import httpx
import structlog
from daimon.core.channel_backend import backend_refusal_causes
from daimon.core.config import Settings
from daimon.core.github_reviews import prompts
from daimon.core.mux_compat import model_provider
from daimon.core.pricing import ProviderPrice, provider_price_on
from daimon.core.selfhosted_models import (
    CatalogRefreshFailed,
    SelfhostedSideCalls,
    SelfhostedTurnSetup,
    harness_transport,
    load_turn_setup,
)
from daimon.core.selfhosted_usage import SelfhostedTariff
from daimon.core.stores.github_asks import RunCost, Step
from daimon.core.turn.errors import AdmissionDenied
from daimon.core.usage_recording import record_auxiliary_usage
from mux.contracts.ids import Provider
from mux.drivers.gemini import EnvironmentTransport, Transport
from mux.drivers.selfhosted import UNREACHED, DirectTransport, SelfHostedCompletions
from mux.drivers.selfhosted.wire import (
    AgentMessageData,
    Event,
    EventsResponse,
    FilePart,
    Limits,
    Part,
    TextPart,
    TurnEndedData,
    TurnRequest,
    UsageData,
)
from mux.errors import ProviderError
from pydantic import JsonValue
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

log = structlog.get_logger(__name__)

REVIEW_MODEL: Final = "openrouter/deepseek/deepseek-v4.1-flash"
"""As the harness names it: its gateway, then the gateway's own id."""
ANSWER_MODEL: Final = "gemini-4-neon"
PACKAGE_SITES: Final = ("files.pythonhosted.org", "pypi.org")
_HARNESS: Final[Provider] = "selfhosted"
_ARCHIVE: Final = "work.tar.gz"
_PIECE_BYTES: Final = 30 * 1024 * 1024
_TOOLS: Final = ("bash", "read", "write", "edit", "glob", "grep")
_MAX_TOOL_CALLS: Final = 500
_COMMAND_S: Final = 900.0
_MISSED_READS: Final = 20
_ANTIGRAVITY: Final = "antigravity-preview-05-2026"

type Outcome = Literal["done", "stopped", "over_budget", "timed_out", "failed"]


async def _nothing() -> None: ...


@dataclass(frozen=True)
class Order:
    """One model run. `files` is a .tar.gz of `repo/` and `pr/`; None: text only."""

    ask_id: uuid.UUID
    tenant_id: uuid.UUID
    step: Step
    prompt: str
    files: bytes | None
    max_usd: Decimal
    deadline: datetime
    stop: asyncio.Event
    #: Asked with the first answer; a text it returns is sent as one more turn.
    follow_up: Callable[[str], str | None] = lambda _text: None
    #: Called once a run that had to wait for room, or might have, is under way.
    started: Callable[[], Awaitable[None]] = _nothing


@dataclass(frozen=True)
class Answer:
    outcome: Outcome
    text: str
    cost: RunCost


class Worker(Protocol):
    root: str
    """The folder that holds the files, as the prompt names it."""
    setup: str
    """How the worker reaches its files and Python, for the prompt."""

    async def run(self, order: Order) -> Answer: ...


class NotStarted(Exception):
    """The worker could not start, so nothing was spent. `later`: the same try may work soon."""

    def __init__(self, why: str, *, later: bool = False) -> None:
        super().__init__(why)
        self.later = later


@dataclass
class _Metered:
    """What a harness session's model requests cost, read from its events. A request ends in one
    usage; one cut off has only an estimate until the gateway says what it cost."""

    price: ProviderPrice
    usages: dict[str, UsageData] = field(default_factory=dict[str, UsageData])
    waiting: dict[str, tuple[int, int]] = field(default_factory=dict[str, tuple[int, int]])
    """Requests without a usage yet: the input and output tokens the harness estimates."""

    def read(self, event: Event) -> None:
        data = event.data
        request_id = str(data.get("request_id"))
        if event.type == "usage":
            self.usages[request_id] = UsageData.model_validate(data)
            self.waiting.pop(request_id, None)
        elif event.type == "model_request_started":
            sent = data.get("estimated_input_tokens")
            self.waiting[request_id] = (sent if isinstance(sent, int) else 0, 0)
        elif event.type == "error" and isinstance(found := data.get("estimate"), dict):
            counts = [found.get(name) for name in ("input_tokens", "output_tokens")]
            sent, made = (count if isinstance(count, int) else 0 for count in counts)
            self.waiting[request_id] = (sent, made)

    def cost(self, order: Order, outcome: Outcome, native_id: str, seconds: float) -> RunCost:
        usages, guesses = self.usages.values(), self.waiting.values()
        listed = [
            usage.input_tokens * self.price.input + usage.output_tokens * self.price.output
            for usage in usages
            if usage.cost_usd is None
        ]
        listed += [sent * self.price.input + made * self.price.output for sent, made in guesses]
        cached = sum(usage.cached_input_tokens for usage in usages)
        return RunCost(
            step=order.step,
            provider=_HARNESS,
            model=REVIEW_MODEL,
            native_id=native_id,
            outcome=outcome,
            input_tokens=sum(usage.input_tokens for usage in usages)
            - cached
            + sum(sent for sent, _ in guesses),
            cached_tokens=cached,
            output_tokens=sum(usage.output_tokens for usage in usages)
            + sum(made for _, made in guesses),
            cost_usd=sum((Decimal(usage.cost_usd or 0) for usage in usages), Decimal(0))
            + sum(listed, Decimal(0)) / 1_000_000,
            cost_estimated=bool(listed) or any(usage.estimated for usage in usages),
            seconds=round(seconds, 1),
        )


@dataclass
class DeepSeekWorker:
    """DeepSeek on the paying workspace's self-hosted harness, in a container of its own.

    The harness holds the gateway's key, stops the run at its limits, sends the code only to
    hosts that keep none of it, and deletes the container and its files afterwards. A harness too
    old for any of that refuses the run."""

    sm: async_sessionmaker[AsyncSession]
    settings: Settings
    http: httpx.AsyncClient
    environ: Mapping[str, str] = field(default_factory=lambda: os.environ, repr=False)
    poll_s: float = 3.0
    room_s: float = 300.0
    """How long a run waits for a free container before its ask goes back to the queue."""
    settle_s: float = 60.0
    """How long an ended run waits for the cost of a request that was cut off."""
    root: str = "~/review"
    setup: str = prompts.HARNESS_SETUP.format(archive=_ARCHIVE)

    async def run(self, order: Order) -> Answer:
        started = time.monotonic()
        now = datetime.now(UTC)
        try:
            async with self.sm() as db:
                ready = await load_turn_setup(
                    db, order.tenant_id, REVIEW_MODEL, settings=self.settings, now=now
                )
            transport = await harness_transport(self.sm, ready.setup, self.http, self.environ)
        except (AdmissionDenied, CatalogRefreshFailed) as error:
            raise NotStarted(f"the review model is not available: {error}") from error
        price = SelfhostedTariff.offered(ready.model, ready.setup).price(admitted_on=now.date())
        session = _HarnessSession(transport, f"github-{uuid.uuid4()}", self.poll_s)
        metered = _Metered(price)
        try:
            text, outcome = await self._turn(session, metered, order, order.prompt, order.files)
            more = order.follow_up(text) if outcome == "done" else None
            if more is not None and not order.stop.is_set():
                try:
                    again, ended = await self._turn(session, metered, order, more, None)
                except NotStarted:
                    again, ended = "", "failed"
                # A follow-up that ran out keeps the first answer; only a stop discards it.
                if ended == "done":
                    text = again or text
                elif ended == "stopped":
                    outcome = "stopped"
            wait_s = min(self.settle_s, 5) if order.stop.is_set() else self.settle_s
            await session.settle(metered, wait_s)
        except NotStarted:
            raise
        except BaseException:
            # The ask is charged its whole limit; the workspace pays what the run is known to cost.
            cost = metered.cost(order, "failed", session.id, time.monotonic() - started)
            if cost.cost_usd:
                await self._record(order, cost, ready, transport, price)
            raise
        finally:
            # This also ends a run that nobody will read.
            await session.delete()
        cost = metered.cost(order, outcome, session.id, time.monotonic() - started)
        await self._record(order, cost, ready, transport, price)
        return Answer(outcome, text, cost)

    async def _record(
        self,
        order: Order,
        cost: RunCost,
        ready: SelfhostedTurnSetup,
        transport: DirectTransport,
        price: ProviderPrice,
    ) -> None:
        await record_auxiliary_usage(
            purpose="github_answer" if order.step == "answer" else "github_review",
            provider=_HARNESS,
            sessionmaker=self.sm,
            tenant_id=order.tenant_id,
            platform_user_id=None,
            model_id=REVIEW_MODEL,
            input_tokens=cost.input_tokens,
            output_tokens=cost.output_tokens,
            cache_read_input_tokens=cost.cached_tokens,
            managed_session_id=cost.native_id,
            event_id=order.step,
            markup=self.settings.billing.markup,
            summed=True,
            selfhosted=SelfhostedSideCalls(
                completions=SelfHostedCompletions(transport),
                price=price,
                infrastructure_usd=ready.setup.infrastructure_usd,
            ),
            reported_cost_usd=cost.cost_usd,
        )

    async def _turn(
        self,
        session: _HarnessSession,
        metered: _Metered,
        order: Order,
        prompt: str,
        files: bytes | None,
    ) -> tuple[str, Outcome]:
        left_s = (order.deadline - datetime.now(UTC)).total_seconds()
        left_usd = order.max_usd - metered.cost(order, "done", "", 0).cost_usd
        if left_s <= 0 or left_usd <= 0:
            return "", "timed_out" if left_s <= 0 else "over_budget"
        parts: list[Part] = [TextPart(text=prompt)]
        if files is not None:
            # A part holds 32 MiB; `HARNESS_SETUP` puts the pieces together.
            for at in range(0, len(files), _PIECE_BYTES):
                piece = base64.b64encode(files[at : at + _PIECE_BYTES]).decode()
                name = f"{_ARCHIVE}.{at // _PIECE_BYTES}"
                parts.append(FilePart(media_type="application/gzip", filename=name, data_b64=piece))
        turn_id = str(uuid.uuid4())
        request = TurnRequest(
            session_id=session.id,
            turn_id=turn_id,
            idempotency_key=turn_id,
            model=REVIEW_MODEL,
            instructions=prompts.HARNESS_ROLE,
            input=parts,
            mcp_servers=[],
            skills=[],
            limits=Limits(
                max_tool_calls=_MAX_TOOL_CALLS if order.files is not None else 0,
                deadline_s=left_s,
                max_cost_usd=f"{left_usd:f}",
                command_s=min(_COMMAND_S, left_s),
            ),
            tool_policy={} if order.files is not None else dict.fromkeys(_TOOLS, "deny"),
            effort="high",
            allowed_hosts=list(PACKAGE_SITES) if order.files is not None else [],
            zero_retention=True,
        )
        await session.start(request, order.stop, self.room_s)
        if prompt is order.prompt:
            await order.started()
        return await session.follow(turn_id, metered, order)


@dataclass
class _HarnessSession:
    """One conversation on the harness, over `daimon-harness/0`."""

    transport: DirectTransport
    id: str
    poll_s: float
    seen: int = 0

    async def _call(
        self, method: str, path: str, body: Mapping[str, JsonValue] | None = None
    ) -> JsonValue:
        return await self.transport.request(
            method, path, session_id=self.id, after_seq=self.seen, body=body
        )

    async def start(self, request: TurnRequest, stop: asyncio.Event, room_s: float) -> None:
        """Submit a turn; one the harness has already is not run twice. Waits for room."""
        body = request.model_dump(mode="json")
        until, lost = time.monotonic() + room_s, False
        while True:
            try:
                await self._call("POST", "/v0/turns", body)
                return
            except ProviderError as error:
                late = time.monotonic() >= until or stop.is_set()
                lost = lost or (
                    error.category == "transient_network" and error.native_code != UNREACHED
                )
                if late and lost and error.category == "transient_network":
                    raise  # an answer that got lost may have started it
                if not error.retryable or late:
                    why = error.native_code or error.category
                    raise NotStarted(
                        f"the harness refused: {why}", later=error.retryable
                    ) from error
            with suppress(TimeoutError):
                await asyncio.wait_for(stop.wait(), self.poll_s * 3)

    async def events(self, metered: _Metered) -> list[Event]:
        path = f"/v0/sessions/{self.id}/events"
        found = EventsResponse.model_validate(await self._call("GET", path)).events
        for event in found:
            self.seen = max(self.seen, event.seq)
            metered.read(event)
        return found

    async def follow(self, turn_id: str, metered: _Metered, order: Order) -> tuple[str, Outcome]:
        """Read the turn to its end; a stop cancels it."""
        text, cancelled, missed = "", False, 0
        while True:
            if order.stop.is_set() and not cancelled:
                with suppress(ProviderError):
                    await self._call("POST", f"/v0/turns/{turn_id}/cancel", {})
                    cancelled = True
            try:
                found = await self.events(metered)
                missed = 0
            except ProviderError as error:
                missed += 1
                if not error.retryable or missed >= _MISSED_READS:
                    raise
                found = []
            for event in found:
                if event.turn_id != turn_id:
                    continue
                if event.type == "agent_message":
                    said = AgentMessageData.model_validate(event.data).parts
                    text = "".join(p.text for p in said if isinstance(p, TextPart)) or text
                elif event.type == "turn_ended":
                    ended = TurnEndedData.model_validate(event.data)
                    log.info(
                        "github_reviews.harness_turn_ended",
                        ask_id=str(order.ask_id),
                        outcome=ended.outcome,
                        reason=ended.reason,
                        error=ended.error.kind if ended.error is not None else None,
                    )
                    return text, _ended(ended)
            if not cancelled:
                with suppress(TimeoutError):
                    await asyncio.wait_for(order.stop.wait(), self.poll_s)
            else:
                await asyncio.sleep(self.poll_s)

    async def settle(self, metered: _Metered, wait_s: float) -> None:
        until = time.monotonic() + wait_s
        while metered.waiting and time.monotonic() < until:
            await asyncio.sleep(self.poll_s)
            with suppress(ProviderError):
                await self.events(metered)

    async def delete(self) -> None:
        for again in (True, True, False):
            try:
                await self._call("POST", f"/v0/sessions/{self.id}/delete", {})
                return
            except ProviderError as error:
                if not again:
                    # The harness deletes an unused conversation by itself after some days.
                    log.warning(
                        "github_reviews.harness_session_left",
                        session_id=self.id,
                        causes=backend_refusal_causes(error),
                    )
                    return
            await asyncio.sleep(self.poll_s)


def _ended(ended: TurnEndedData) -> Outcome:
    if ended.outcome == "completed":
        return "done"
    match ended.reason:
        case "budget":
            return "over_budget"
        case "deadline":
            return "timed_out"
        case "cancelled":
            return "stopped"
        case _:
            return "failed"


@dataclass
class NeonWorker:
    """Gemini reports no cost to a plain read until a run ends, so its event stream is
    followed for the money stop. Google also refuses to cancel while a stream is attached:
    the stream is closed first."""

    transport: Transport
    sm: async_sessionmaker[AsyncSession]
    settings: Settings
    poll_s: float = 5.0
    root: str = "/workspace"
    setup: str = prompts.NEON_SETUP

    async def run(self, order: Order) -> Answer:
        started = time.monotonic()
        transport = self.transport
        assert isinstance(transport, EnvironmentTransport)
        # Its one tool both reads and runs code, so an order without files gets no network.
        network: JsonValue = (
            "disabled"
            if order.files is None
            else {"allowlist": [{"domain": site} for site in PACKAGE_SITES]}
        )
        environment = await transport.create_environment({"network": network})
        try:
            if order.files is not None:
                await transport.upload_archive(
                    environment, "/workspace", order.files, overwrite=False
                )
            made = await transport.create(
                {
                    "agent": _ANTIGRAVITY,
                    "agent_config": {
                        "type": "antigravity",
                        "model": ANSWER_MODEL,
                        # Google's own stop, for when this process dies: it counts new input
                        # and output. 200,000 tokens cost about $1 at an answer's usual mix.
                        "max_total_tokens": int(order.max_usd * 200_000),
                    },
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
            )
            return await self._follow(order, str(made["id"]), started)
        finally:
            with suppress(ProviderError):
                await transport.delete_environment(environment)

    async def _follow(self, order: Order, run_id: str, started: float) -> Answer:
        live: dict[str, JsonValue] = {}

        async def watch() -> None:
            after: str | None = None
            while True:
                try:
                    async for event in await self.transport.open_stream(run_id, after=after):
                        inner = event.get("interaction")
                        usage = event.get("usage") or (
                            inner.get("usage") if isinstance(inner, dict) else None
                        )
                        if isinstance(usage, dict):
                            live.update(usage)
                        if isinstance(event.get("event_id"), str):
                            after = cast(str, event["event_id"])
                except Exception as error:  # without it the money stop sees nothing
                    log.warning(
                        "github_reviews.stream_lost", run_id=run_id, error=type(error).__name__
                    )
                await asyncio.sleep(self.poll_s)

        watcher = asyncio.create_task(watch())
        why: Outcome | None = None
        try:
            while True:
                with suppress(TimeoutError):
                    await asyncio.wait_for(order.stop.wait(), self.poll_s)
                try:
                    run = await self.transport.get(run_id)
                except ProviderError as error:
                    if not error.retryable or datetime.now(UTC) >= order.deadline:
                        raise
                    continue
                if run.get("status") not in ("in_progress", "queued"):
                    break
                spent = _spent(live)
                why = (
                    "stopped"
                    if order.stop.is_set()
                    else "timed_out"
                    if datetime.now(UTC) >= order.deadline
                    else "over_budget"
                    if spent >= order.max_usd
                    else None
                )
                if why is not None:
                    watcher.cancel()
                    await asyncio.gather(watcher, return_exceptions=True)
                    run = await self._cancel(run_id)
                    break
        except BaseException:
            # Nobody will read this run, so it must not go on spending.
            watcher.cancel()
            await asyncio.gather(watcher, return_exceptions=True)
            with suppress(ProviderError):
                await self._cancel(run_id)
            raise
        finally:
            watcher.cancel()
            await asyncio.gather(watcher, return_exceptions=True)
        if not run.get("usage"):
            run = {**run, "usage": dict(live)}
        usage = cast(Mapping[str, JsonValue], run["usage"])
        fresh, cached, output = _tokens(usage)
        # The workspace's usage and balance, as for any other call on a provider's key.
        await record_auxiliary_usage(
            purpose="github_answer",
            provider=model_provider(ANSWER_MODEL),
            sessionmaker=self.sm,
            tenant_id=order.tenant_id,
            platform_user_id=None,
            model_id=ANSWER_MODEL,
            input_tokens=fresh,
            output_tokens=output,
            cache_read_input_tokens=cached,
            managed_session_id=run_id,
            event_id=order.step,
            markup=self.settings.billing.markup,
            summed=True,
        )
        status = run.get("status")
        ended: Outcome = (
            "done"
            if status == "completed"
            else "over_budget"
            if status == "incomplete"
            else "failed"
        )
        outcome = why or ended
        cost = RunCost(
            step=order.step,
            provider=model_provider(ANSWER_MODEL),
            model=ANSWER_MODEL,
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
        return Answer(outcome, _last_text(run), cost)

    async def _cancel(self, run_id: str) -> dict[str, JsonValue]:
        """Cancel, and try again while Google still counts the closed stream as attached."""
        for wait_s in (1, 2, 4, 8, 16):
            try:
                await self.transport.cancel(run_id)
                break
            except ProviderError as error:
                log.warning(
                    "github_reviews.cancel_refused",
                    run_id=run_id,
                    causes=backend_refusal_causes(error),
                )
                await asyncio.sleep(min(wait_s, self.poll_s))
        else:
            await self.transport.cancel(run_id)
        return await self.transport.get(run_id)


def _tokens(usage: Mapping[str, JsonValue]) -> tuple[int, int, int]:
    """New input, cached input and output with thinking; one not reported yet is 0."""

    def count(name: str) -> int:
        value = usage.get(name)
        return value if isinstance(value, int) else 0

    cached = count("total_cached_tokens")
    fresh = max(count("total_input_tokens") - cached, 0)
    return fresh, cached, count("total_output_tokens") + count("total_thought_tokens")


def _spent(usage: Mapping[str, JsonValue]) -> Decimal:
    price = provider_price_on(ANSWER_MODEL, datetime.now(UTC).date())
    assert price is not None, "the answer model has a price"
    fresh, cached, output = _tokens(usage)
    return (fresh * price.input + cached * price.cache_read + output * price.output) / Decimal(
        1_000_000
    )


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
