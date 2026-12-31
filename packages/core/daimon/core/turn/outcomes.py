"""Best-effort terminal observations, with bounded background I/O off the turn path."""

from __future__ import annotations

import asyncio
import time
import uuid
from collections.abc import Callable, Iterable, Iterator, Mapping
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime
from decimal import Decimal

import structlog
from anthropic.types.beta.sessions import BetaManagedAgentsSpanModelRequestEndEvent
from daimon.core.channel_backend import backend_refusal_causes
from daimon.core.context_prompt import TurnContext
from daimon.core.ma import SessionEvent
from daimon.core.model_presets import OPUS, OPUS_FAST
from daimon.core.ops_events import OpsEvent, report_ops_event
from daimon.core.pricing import (
    MODEL_PRICING,
    ProviderPrice,
    cost_of,
    provider_cost_of,
    provider_uncached_input_tokens,
    uncached_input_tokens,
    unreported_cache_writes,
)
from daimon.core.release import current_release
from daimon.core.runtime_health import track_turn
from daimon.core.stores.domain import HelperAskStatus
from daimon.core.stores.turn_outcomes import OutcomeRecord, record
from daimon.core.turn.state import TurnState, tool_errors_by_server
from daimon.core.turn.termination import (
    USER_VISIBLE_FAILURES,
    TerminationReason,
    termination_reason,
)
from daimon.core.usage_aggregation import disjoint_observations, replace_observation
from daimon.core.usage_compat import event_observation
from mux.contracts.config import ConfigRevision
from mux.contracts.events import Event
from mux.contracts.usage import UsageObservation
from mux.profiles import MANAGED_AGENTS, accounting_mode_for
from pydantic import JsonValue
from sqlalchemy import text
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncSession, async_sessionmaker

log = structlog.get_logger(__name__)
_PENDING: set[asyncio.Task[None]] = set()
_MAX_PENDING = 256
# The writer is detached from the turn, so a short checkout burst can be
# tolerated without delaying the user. Keep a bound for a wedged database.
_WRITE_TIMEOUT_S = 10.0
_WRITE_LOCK_TIMEOUT_MS = 4000
current_outcome: ContextVar[TurnObservation | None] = ContextVar("turn_outcome", default=None)


async def _write(sm: async_sessionmaker[AsyncSession], row: OutcomeRecord) -> None:
    try:
        # Always own a connection, even for a caller bound to a checked-out one.
        bind = sm.kw.get("bind")
        if isinstance(bind, AsyncConnection):
            sm = async_sessionmaker(bind.engine, expire_on_commit=False)
        async with asyncio.timeout(_WRITE_TIMEOUT_S):
            for attempt in range(2):
                try:
                    async with sm.begin() as session:
                        await session.execute(
                            text("SELECT set_config('lock_timeout', :timeout, true)"),
                            {"timeout": f"{_WRITE_LOCK_TIMEOUT_MS}ms"},
                        )
                        await record(session, row)
                    return
                except DBAPIError as exc:
                    if attempt or getattr(exc.orig, "sqlstate", None) != "55P03":
                        raise
                    # PostgreSQL rejected the transaction on a lock timeout.
                    # Replay the same frozen row in a fresh transaction.
    except Exception as exc:
        # Never log DB exception strings: SQL parameters can contain identifiers.
        log.warning(
            "turn.outcome_write_failed", turn_id=str(row.id), error_class=type(exc).__name__
        )


async def drain_outcomes() -> None:
    """Runtime shutdown/test barrier, never awaited by a turn."""
    tasks = [task for task in _PENDING if task.get_loop() is asyncio.get_running_loop()]
    if tasks:
        await asyncio.gather(*tasks, return_exceptions=True)


@dataclass(frozen=True)
class UsageSample:
    usage: UsageObservation
    model_id: str | None
    cost: Decimal | None
    metered: bool
    provider_price: ProviderPrice | None = None


@dataclass(frozen=True, slots=True)
class HelperLine:
    """One helper of a running turn, as its card shows it (`daimon.core.helpers` keeps them)."""

    name: str
    title: str | None
    status: HelperAskStatus


@dataclass(frozen=True, slots=True)
class SideCost:
    """What one helper, or one of Claude's own copies, used for a turn beside its session."""

    usd: Decimal | None
    """At list price, before the markup; None while it isn't known."""
    refs: tuple[dict[str, str], ...] = ()
    """Its billed requests, as `TurnObservation.usage_refs` names them."""
    estimated: bool = False
    """Whether `usd` counts a request priced before its usage was read."""

    @property
    def unread(self) -> bool:
        """Whether nothing of it could be read, not even which requests it made."""
        return self.usd is None and not self.refs


_WORKER_STATUS: Mapping[str, HelperAskStatus] = {
    "completed": "done",
    "errored": "failed",
    "interrupted": "stopped",
}


def note_worker(event_type: str, data: Mapping[str, object]) -> None:
    """Record a self-hosted worker's start or end on the turn's observation. A replayed
    start never undoes an end, so the same events always leave the same line."""
    if (observation := current_outcome.get()) is None:
        return
    thread = str(data["thread_id"])
    line = observation.workers.get(thread)
    if event_type == "agent.thread.started":
        if line is None:
            observation.workers[thread] = HelperLine("Copy", str(data["title"]), "running")
    elif event_type == "agent.thread.ended":
        title = line.title if line else None
        status = _WORKER_STATUS.get(str(data["outcome"]), "failed")
        observation.workers[thread] = HelperLine("Copy", title, status)


def note_worker_call(tool_use_id: str, thread_id: str) -> None:
    """Record which worker made a tool call, whose approval card names it."""
    if (observation := current_outcome.get()) is not None:
        observation.worker_calls[tool_use_id] = thread_id


@dataclass
class ChildThread:
    """A copy or subagent Claude runs in the session's own thread, as this turn saw it."""

    agent_name: str | None
    status: HelperAskStatus
    since: datetime
    """Its first event of the turn: its earlier calls were an earlier turn's."""
    latest: datetime
    reported: bool = False
    """It has sent the lead its report since it was last put to work."""


@dataclass
class ChildThreads:
    lead_name: str | None = None
    turn_event_id: str | None = None
    """The turn's own `user.message`."""
    by_id: dict[str, ChildThread] = field(default_factory=dict[str, ChildThread])

    def note(self, event: SessionEvent) -> None:
        if event.type == "user.message":
            self.turn_event_id = event.id
        elif event.type == "session.thread_created":
            self._start(event.session_thread_id, event.agent_name, event.processed_at)
        elif event.type == "agent.thread_message_sent":
            # Work for a thread, one of an earlier turn included.
            self._start(event.to_session_thread_id, event.to_agent_name, event.processed_at)
        elif event.type == "agent.thread_message_received":
            if (child := self._at(event.from_session_thread_id, event.processed_at)) is not None:
                child.reported = True
        elif (
            event.type == "session.thread_status_running"
            or event.type == "session.thread_status_rescheduled"
        ):
            if (child := self._at(event.session_thread_id, event.processed_at)) is not None:
                child.agent_name = event.agent_name  # the hand-over may not name it
                child.status, child.reported = "running", False
            elif event.session_thread_id not in self.by_id:
                self.lead_name = event.agent_name
        elif event.type == "session.thread_status_idle":
            child = self._at(event.session_thread_id, event.processed_at)
            # One that `requires_action` still works: it waits for an answer.
            if child is not None and event.stop_reason.type != "requires_action":
                child.status = "done" if event.stop_reason.type == "end_turn" else "failed"
        elif event.type == "session.thread_status_terminated":
            child = self._at(event.session_thread_id, event.processed_at)
            if child is not None and child.status == "running":
                child.status = "failed"
        elif event.type == "user.interrupt":
            self.stop(event.session_thread_id)
        elif event.type == "session.status_idle":
            if event.stop_reason.type != "requires_action":
                self._end("done")  # the session is idle only once no thread runs
        elif event.type == "session.status_terminated":
            self._end("failed")

    def stop(self, thread_id: str | None = None) -> None:
        """An interrupt took effect. A thread it cut short goes idle like a finished one, just
        before the interrupt is listed, but without having sent its report."""
        for key, child in self.by_id.items():
            cut_short = child.status == "running" or (child.status == "done" and not child.reported)
            if thread_id in (None, key) and cut_short:
                child.status = "stopped"

    def _start(self, thread_id: str, agent_name: str | None, at: datetime) -> None:
        if (child := self.by_id.get(thread_id)) is None:
            self.by_id[thread_id] = ChildThread(agent_name, "running", since=at, latest=at)
        elif at >= child.latest:
            child.status, child.latest, child.reported = "running", at, False

    def _at(self, thread_id: str, at: datetime) -> ChildThread | None:
        """The child `at` is news for; a replayed older event never undoes a later one."""
        child = self.by_id.get(thread_id)
        if child is None or at < child.latest:
            return None
        child.latest = at
        return child

    def _end(self, status: HelperAskStatus) -> None:
        for child in self.by_id.values():
            if child.status == "running":
                child.status = status


def note_threads(events: Iterable[SessionEvent], *, stopped: bool = False) -> None:
    """Record what Claude's own copies and subagents do on the turn's observation, from the
    session's events: live, replayed or both leave the same lines. `stopped`: an interrupt
    took effect whose events were read elsewhere."""
    if (observation := current_outcome.get()) is None:
        return
    threads = observation.child_threads
    for event in events:
        threads.note(event)
        if (
            event.type == "agent.tool_use" or event.type == "agent.mcp_tool_use"
        ) and event.session_thread_id is not None:
            note_worker_call(event.id, event.session_thread_id)
    if stopped:
        threads.stop()
    for thread_id, child in threads.by_id.items():
        copy = child.agent_name in (None, threads.lead_name)
        # No title: a message's text never goes on a card.
        observation.workers[thread_id] = HelperLine(
            "Copy" if copy else str(child.agent_name), None, child.status
        )
        observation.side_costs.setdefault(thread_id, SideCost(None))


def wants_text() -> bool:
    """Whether someone hears the message a reply is writing, so that its pieces are asked for."""
    observation = current_outcome.get()
    return observation is not None and observation.on_text is not None


def note_text(event: Event) -> None:
    """Tell a piece of the agent's own message, or the saved message, to whoever hears it.
    A running item that OpenAI shows as a preview `agent.message` is neither."""
    observation = current_outcome.get()
    if observation is None or observation.on_text is None or event.thread_id is not None:
        return
    if event.type == ("agent.message.delta" if event.authority == "preview" else "agent.message"):
        observation.on_text(event)


def backend_label(revision: ConfigRevision | None) -> str:
    """The `provider/profile` a turn runs on; no revision is Claude's Managed Agents."""
    if revision is None:
        return f"{MANAGED_AGENTS.provider}/{MANAGED_AGENTS.profile_id}"
    return f"{revision.backend}/{revision.profile}"


@dataclass
class TurnObservation:
    sessionmaker: async_sessionmaker[AsyncSession]
    tenant_id: uuid.UUID | None
    platform: str
    channel_id: str | None = None
    thread_id: str | None = None
    origin: TurnContext = "chat"
    account_id: uuid.UUID | None = None
    agent_id: str | None = None
    session_id: str | None = None
    backend_profile: str | None = field(default=None, kw_only=True)
    """Admitted profile displayed only for explicitly configured neutral turns."""
    backend: str | None = field(default=None, kw_only=True)
    """The backend and profile the turn ran on (`gemini/gemini.inline_reuse`),
    for logs only; unlike `backend_profile` it is set for every turn that ran,
    and logged as `unknown` where none was selected."""
    progress_plans: bool = field(default=False, kw_only=True)
    """Progress plans resolved on for this turn: its card draws the agent's plan."""
    tool_server_names: bool = field(default=True, kw_only=True)
    """Whether tool lines for untitled tools include their MCP server name."""
    tool_titles: Mapping[str, Mapping[str, str]] = field(
        default_factory=dict[str, Mapping[str, str]], kw_only=True
    )
    """Reviewed tool titles by tool name, under the server's name, or the name a call may give
    the connection."""
    helpers: tuple[HelperLine, ...] = field(default=(), kw_only=True)
    """The helpers this turn's agent asked, first asked first, as they stand now."""
    workers: dict[str, HelperLine] = field(default_factory=dict[str, HelperLine], kw_only=True)
    """The copies and subagents the agent's own provider runs, by thread id, as `note_worker`
    (self-hosted) and `note_threads` (Claude) keep them."""
    worker_calls: dict[str, str] = field(default_factory=dict[str, str], kw_only=True)
    """The thread in `workers` that made a tool call, by the call's `tool_use_id`, so its
    approval card can name it. The agent's own calls are not here."""
    child_threads: ChildThreads = field(default_factory=ChildThreads, kw_only=True)
    """What Claude's session events said of its own copies and subagents this turn."""
    side_costs: dict[str, SideCost] = field(default_factory=dict[str, SideCost], kw_only=True)
    """What ran for this turn outside its own session, by that session's or thread's id. Its
    own rows record it: the outcome row leaves it out, the cost a person is shown counts it."""
    on_spend: Callable[[Decimal], None] | None = field(default=None, kw_only=True)
    """Hears what the reply's session cost so far, in US dollars at list price, each time the
    host reads its running usage (`SpendGuard`): set where someone counts it as it runs."""
    on_text: Callable[[Event], None] | None = field(default=None, kw_only=True)
    """Hears each piece of the message the reply is writing, and the saved message that ends
    it (`note_text`): set where someone keeps what a reply cut short had written."""
    sent: bool = field(default=False, kw_only=True)
    """Once the turn is over: whether its message may have reached the provider, so that it
    may have cost something."""
    alertable: bool = field(default=True, kw_only=True)
    """False for a turn nobody asked for (an unprompted reply): its failure is
    recorded in the outcome row but never logged as `turn.user_failure`."""
    is_dm: bool = field(default=False, kw_only=True)
    """Set at session binding; logged on `turn.finished` and `turn.user_failure`."""
    eval_key: dict[str, JsonValue] | None = field(default=None, kw_only=True)
    """`EvalKey.to_json()` of what the turn ran with; None where nothing set it."""
    id: uuid.UUID = field(default_factory=uuid.uuid4)
    started_at: datetime = field(default_factory=lambda: datetime.now(UTC))
    _started: float = field(default_factory=time.monotonic)
    _finished: bool = False
    _usage: dict[tuple[str, str], dict[str, str]] = field(
        default_factory=lambda: dict[tuple[str, str], dict[str, str]]()
    )

    @contextmanager
    def activate(self) -> Iterator[None]:
        nested = current_outcome.get() is self
        token = current_outcome.set(self)
        try:
            if nested:
                yield
            else:
                with track_turn(self.tenant_id):
                    yield
        finally:
            current_outcome.reset(token)

    usage_available: bool = True
    model_by_session: dict[str, str] = field(default_factory=lambda: dict[str, str]())
    _samples: dict[tuple[str, str], UsageSample] = field(
        default_factory=lambda: dict[tuple[str, str], UsageSample]()
    )

    def note_usage(
        self,
        event: BetaManagedAgentsSpanModelRequestEndEvent | UsageObservation,
        *,
        metered: bool = False,
        provider_price: ProviderPrice | None = None,
        infrastructure_usd: Decimal | None = None,
        reuse_provider_price: bool = True,
    ) -> None:
        if (
            isinstance(event, UsageObservation)
            and accounting_mode_for(event.session.provider).settles_natively
        ):
            if event.session.kind != "session" or event.session.tenant_id != (
                str(self.tenant_id) if self.tenant_id is not None else None
            ):
                raise ValueError("usage observation belongs to another tenant/session")
            if self.session_id is not None and event.session.id != self.session_id:
                raise ValueError("usage observation belongs to another session")
            values = tuple(sample.usage for sample in self._samples.values())
            updated = replace_observation(values, event)
            disjoint_observations(updated)
            if any(
                value.session == event.session
                and value.id == event.id
                and value.revision > event.revision
                for value in updated
            ):
                return
            key = (event.session.id, event.id)
            prior = self._samples.get(key)
            price = provider_price or (
                prior.provider_price if prior is not None and reuse_provider_price else None
            )
            cost = (
                provider_cost_of(event, price, infrastructure_usd=infrastructure_usd)
                if price is not None
                else None
            )
            if prior is not None and prior.usage.revision == event.revision and cost is None:
                cost = prior.cost
            self._usage[key] = {"session_id": key[0], "event_id": key[1]}
            self._samples[key] = UsageSample(
                event,
                event.model.id if event.model is not None else None,
                cost,
                metered or (prior.metered if prior is not None else False),
                price,
            )
            self.usage_available = True
            return
        if self.session_id is not None:
            if isinstance(event, UsageObservation):
                if event.session.id != self.session_id:
                    raise ValueError("usage observation belongs to another session")
                if event.grain != "model_request" or event.basis != "increment":
                    raise ValueError("turn telemetry requires incremental model-request usage")
            key = (self.session_id, event.id)
            if key in self._usage:
                return
            self._usage[key] = {"session_id": key[0], "event_id": key[1]}
            model_id = self.model_by_session.get(self.session_id)
            usage = (
                event
                if isinstance(event, UsageObservation)
                else event_observation(
                    event,
                    session_id=self.session_id,
                    model_id=model_id,
                    tenant_id=str(self.tenant_id) if self.tenant_id is not None else None,
                )
            )
            if usage.model is not None and not (model_id == OPUS_FAST and usage.model.id == OPUS):
                model_id = usage.model.id
            cost = cost_of(usage, MODEL_PRICING.get(model_id or ""))
            self._samples[key] = UsageSample(
                usage,
                model_id,
                Decimal(str(cost)) if cost is not None else None,
                metered,
            )

    def _counted_samples(self) -> list[UsageSample]:
        """The usage samples that count: of those a native session reports twice, the newest."""
        samples = list(self._samples.values())
        if any(
            accounting_mode_for(sample.usage.session.provider).settles_natively
            for sample in samples
        ):
            selected = disjoint_observations(sample.usage for sample in samples)
            identities = {(usage.session, usage.id) for usage in selected}
            samples = [
                sample
                for sample in samples
                if (sample.usage.session, sample.usage.id) in identities
            ]
        return samples

    def usage_refs(self) -> list[dict[str, str]]:
        """The requests `billed_cost` sums, as the outcome row stores them."""
        return [
            self._usage[(sample.usage.session.id, sample.usage.id)]
            for sample in self._counted_samples()
        ]

    def billed_cost(self, markup: Decimal) -> Decimal | None:
        """What the turn has cost so far, with the markup; None when nothing was metered or
        a call has no price. The sum of the samples the turn's outcome row will carry."""
        samples = self._counted_samples()
        if not samples or any(sample.cost is None for sample in samples):
            return None
        total = sum((sample.cost or Decimal(0) for sample in samples), Decimal(0))
        return (total * markup).quantize(Decimal("0.000001"))

    @property
    def estimated(self) -> bool:
        """Whether `billed_cost` counts a request priced before its usage was read."""
        return any(sample.usage.estimated for sample in self._counted_samples())

    @property
    def side_estimated(self) -> bool:
        """Whether `side_cost` counts one."""
        return any(cost.estimated for cost in self.side_costs.values())

    def side_cost(self, markup: Decimal) -> tuple[Decimal, bool]:
        """What `side_costs` add to the cost shown, with the markup, and whether all of it is
        known."""
        known = [cost.usd for cost in self.side_costs.values() if cost.usd is not None]
        total = (sum(known, Decimal(0)) * markup).quantize(Decimal("0.000001"))
        return total, len(known) == len(self.side_costs)

    def finish(
        self,
        *,
        state: TurnState | None = None,
        error: BaseException | None = None,
        reason: TerminationReason | None = None,
        recovered: bool = False,
        fallback: bool = False,
    ) -> None:
        """Schedule once, without DB I/O or awaiting network/pool availability.

        `fallback` marks the catch-all finish of a boundary whose body returned
        without ending the turn itself (an MCP dispatch, a skipped routine fire):
        the `unknown` outcome is recorded, but it is not a failed answer."""
        if self._finished:
            return
        self._finished = True
        resolved = (
            reason
            or (state.termination if state else None)
            or termination_reason(error or (state.error if state else None))
        )
        terminal_error = error or (state.error if state else None)
        alertable = self.alertable and not fallback and self.platform != "cli"
        if alertable:
            failed = resolved in USER_VISIBLE_FAILURES
            duration_ms = max(0, int((time.monotonic() - self._started) * 1000))
            tenant = str(self.tenant_id) if self.tenant_id is not None else None
            tool_errors = tool_errors_by_server(state.content) if state else {}
            # The denominator for failure-rate alerts: every answered turn, not only failures.
            log.info(
                "turn.finished",
                tenant_id=tenant,
                platform=self.platform,
                origin=self.origin,
                reason=resolved.value,
                failed=failed,
                is_dm=self.is_dm,
                agent_id=self.agent_id,
                duration_ms=duration_ms,
                recovered=recovered,
                tool_errors=sum(tool_errors.values()),
            )
            # One event per server per turn, however many of its calls failed.
            for server in tool_errors:
                report_ops_event(
                    self.sessionmaker,
                    OpsEvent(
                        "bridge.tool_errors",
                        self.tenant_id,
                        agent_id=self.agent_id,
                        account_id=self.account_id,
                        platform=self.platform,
                        channel_id=self.channel_id,
                        thread_id=self.thread_id,
                        session_id=self.session_id,
                        subject_key=server,
                    ),
                )
            if failed:
                log.warning(
                    "turn.user_failure",
                    platform=self.platform,
                    reason=resolved.value,
                    error_class=type(terminal_error).__name__ if terminal_error else None,
                    causes=backend_refusal_causes(terminal_error),
                    origin=self.origin,
                    backend=self.backend or "unknown",
                    provider=(self.backend or "unknown").partition("/")[0],
                    release=current_release(),
                    turn_id=str(self.id),
                    tenant_id=tenant,
                    is_dm=self.is_dm,
                    agent_id=self.agent_id,
                )
                # The line above is what the log-based metric counts: do not log the event twice.
                # A turn shed for concurrency is only `turn.shed`, not also a failed answer.
                shed = resolved is TerminationReason.ADMISSION_CONCURRENCY_SHED
                report_ops_event(
                    self.sessionmaker,
                    OpsEvent(
                        "turn.shed" if shed else "turn.failed",
                        self.tenant_id,
                        reason=resolved.value,
                        area="dm" if self.is_dm else None,
                        agent_id=self.agent_id,
                        account_id=self.account_id,
                        platform=self.platform,
                        channel_id=self.channel_id,
                        thread_id=self.thread_id,
                        session_id=self.session_id,
                    ),
                    logged=False,
                )
        samples = self._counted_samples()

        def total(getter: Callable[[UsageSample], int | None]) -> int | None:
            counts = [getter(sample) for sample in samples]
            if any(count is None for count in counts):
                return None
            return sum(count for count in counts if count is not None)

        unpriced_calls = sum(sample.cost is None for sample in samples)
        postures = {sample.metered for sample in samples}
        posture = (
            "none"
            if not postures
            else "mixed"
            if len(postures) > 1
            else "metered"
            if True in postures
            else "exempt"
        )
        row = OutcomeRecord(
            id=self.id,
            tenant_id=self.tenant_id,
            account_id=self.account_id,
            platform=self.platform,
            channel_id=self.channel_id,
            thread_id=self.thread_id,
            agent_id=self.agent_id,
            session_id=self.session_id,
            origin=self.origin,
            reason=resolved,
            started_at=self.started_at,
            ended_at=datetime.now(UTC),
            duration_ms=max(0, int((time.monotonic() - self._started) * 1000)),
            recovered=recovered,
            error_class=type(terminal_error).__name__ if terminal_error else None,
            release=current_release(),
            usage_refs=self.usage_refs(),
            input_tokens=total(
                lambda sample: (
                    provider_uncached_input_tokens(sample.usage, sample.provider_price)
                    if sample.provider_price is not None
                    else uncached_input_tokens(sample.usage)
                )
            ),
            output_tokens=total(lambda sample: sample.usage.output_tokens),
            cache_read_input_tokens=total(lambda sample: sample.usage.input_cached_tokens),
            cache_creation_input_tokens=total(
                lambda sample: (
                    0
                    if sample.provider_price is not None
                    and (
                        sample.provider_price.cache_write is None
                        or unreported_cache_writes(sample.usage, sample.provider_price)
                    )
                    else sample.usage.input_cache_write_tokens
                )
            ),
            model_calls=len(samples),
            model_ids=sorted(
                {sample.model_id for sample in samples if sample.model_id is not None}
            ),
            cost_usd=None
            if unpriced_calls
            else sum((sample.cost or Decimal(0) for sample in samples), Decimal(0)),
            unpriced_calls=unpriced_calls,
            billing_posture=posture,
            eval_key=self.eval_key,
            is_dm=self.is_dm,
            alertable=alertable,
        )
        if not self.usage_available:
            # SDK polling/dispatch paths have outcomes but do not consume model spans.
            row = replace(
                row,
                input_tokens=None,
                output_tokens=None,
                cache_read_input_tokens=None,
                cache_creation_input_tokens=None,
                model_calls=None,
                model_ids=None,
                cost_usd=None,
                unpriced_calls=None,
                billing_posture=None,
            )
        if len(_PENDING) >= _MAX_PENDING:
            log.warning("turn.outcome_queue_full", turn_id=str(self.id))
            return
        task = asyncio.create_task(_write(self.sessionmaker, row), name="turn.outcome_write")
        _PENDING.add(task)
        task.add_done_callback(_PENDING.discard)


@contextmanager
def observe_turn(
    sm: async_sessionmaker[AsyncSession],
    *,
    tenant_id: uuid.UUID | None,
    platform: str,
    channel_id: str | None = None,
    thread_id: str | None = None,
    origin: TurnContext = "chat",
    alertable: bool = True,
) -> Iterator[TurnObservation]:
    """Whole-turn boundary, including failures between core pipeline stages."""
    observation = TurnObservation(
        sm, tenant_id, platform, channel_id, thread_id, origin, alertable=alertable
    )
    with observation.activate():
        try:
            yield observation
        except BaseException as exc:
            observation.finish(error=exc)
            raise
        finally:
            # Normal driver paths already provided their exact terminal reason.
            observation.finish(reason=TerminationReason.UNKNOWN, fallback=True)


def tool_server_names_shown() -> bool:
    """Whether the running turn's tool lines can include MCP server names."""
    observation = current_outcome.get()
    return observation is None or observation.tool_server_names


def server_tool_title(server: str, tool: str) -> str | None:
    """The title the running turn knows for ``server``'s ``tool``."""
    observation = current_outcome.get()
    return None if observation is None else observation.tool_titles.get(server, {}).get(tool)


def finish_with_error(exc: BaseException) -> None:
    """End the active turn with `exc` when an adapter shows the failure itself and
    returns instead of raising, so the boundary's catch-all finish does not treat
    a failed answer as a quiet return. A turn that already ended is unchanged."""
    observation = current_outcome.get()
    if observation is not None:
        observation.finish(error=exc)


def record_refusal(
    sm: async_sessionmaker[AsyncSession],
    *,
    tenant_id: uuid.UUID,
    platform: str,
    channel_id: str,
    thread_id: str | None = None,
    reason: TerminationReason = TerminationReason.ADMISSION_CONCURRENCY_SHED,
    alertable: bool = True,
) -> None:
    observation = current_outcome.get() or TurnObservation(
        sm, tenant_id, platform, channel_id, thread_id, alertable=alertable
    )
    observation.finish(reason=reason)
