"""Explicit Gemini host codec over scoped ports; no credential/client discovery.

SDK-shaped records below are display compatibility values only. The original
neutral event and interaction usage are preserved alongside them. In particular
no Anthropic model-request span or meter is manufactured for Gemini.
"""

from __future__ import annotations

import asyncio
import json
import random
from collections import deque
from collections.abc import AsyncIterator, Mapping, Sequence
from contextlib import suppress
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from typing import Literal, cast
from uuid import UUID, uuid4

import httpx
import structlog
from anthropic.types.beta.sessions import (
    BetaManagedAgentsEventParams,
    BetaManagedAgentsSessionEvent,
)
from daimon.core.channel_backend import backend_refusal_causes
from daimon.core.errors import TurnError
from daimon.core.ma import REPLAY_TIMEOUT_S
from daimon.core.mux_backend import TurnBackend, TurnBackendRequest, TurnRuntime, resource_scope
from daimon.core.pricing import ProviderPrice
from daimon.core.turn.host_spend_cap import SpendGuard
from daimon.core.turn.io import (
    TurnCodecRequest,
    TurnConnectionLost,
    TurnEvent,
    TurnStream,
    neutral_inputs,
)
from daimon.core.turn.outcomes import note_text
from daimon.core.turn.persistence import TurnPersistence, UncertainSend
from daimon.core.turn.termination import ProviderTerminalFailure, normalized_termination_reason
from mux.contracts.actions import InputEvent, UserMessage, UserToolResult
from mux.contracts.config import ConfigRevision
from mux.contracts.events import (
    AgentMessagePayload,
    Event,
    HistoryGapPayload,
    ImagePart,
    NativePart,
    RequiresActionPayload,
    TextPart,
    ToolResultPayload,
    ToolUsePayload,
    TurnEndedPayload,
    UsageObservedPayload,
    UserMessagePayload,
    VideoPart,
)
from mux.contracts.ids import ModelRef, PageRequest, ResourceRef, Scope
from mux.contracts.ports import ManagedAgents
from mux.contracts.receipts import CancelReceipt, SendReceipt, StopObservation
from mux.contracts.resources import Agent, AgentSpec, Environment, EnvironmentSpec
from mux.contracts.usage import UsageObservation
from mux.drivers.gemini import (
    FLASH_PRIMARY,
    NO_TOOLS_FUNCTION,
    AgentCatalogTransport,
    FlashAccounting,
    FlashTransport,
    GCSSecretResolver,
    GeminiManagedAgents,
    GeminiUsage,
    MCPSecretResolver,
    SkillBundlePublisher,
    SkillFiles,
    Storage,
    Transport,
    compile_agent,
    compile_environment,
    observation_from_interaction,
)
from mux.errors import ContinuityLost, ProviderError, ScopeViolation, UnsupportedCapability
from mux.profiles.gemini import INLINE_REUSE, OPT_IN_MODELS
from mux.state.store import StateStore
from pydantic import JsonValue, TypeAdapter

PROFILE = "gemini.inline_reuse"
_DISPLAY = TypeAdapter[BetaManagedAgentsSessionEvent](BetaManagedAgentsSessionEvent)
_INPUTS = TypeAdapter(list[dict[str, JsonValue]])
log = structlog.get_logger(__name__)

#: How long after each refused stop Gemini is asked again: it refuses one while a stream
#: is attached to the run, and for some seconds after that stream closed.
STOP_RETRY_S = (1.0, 2.0, 4.0, 8.0, 16.0)
#: Most a host terminal failure waits to stop the native interaction: all of `STOP_RETRY_S`,
#: and the last answer.
ABANDON_TIMEOUT_S = 40.0
#: First backoff after a failed stream open/read; doubles per consecutive
#: failure (jittered, capped at 32x). Any delivered event resets it.
STREAM_RETRY_BASE_S = 1.0
STREAM_READ_TIMEOUT_S = 900.0
"""How long a Gemini stream may stay silent before the driver closes and reopens it.

Google: "Pauses between chunks are normal. The interaction isn't stuck, so keep the
connection open", and "Set HTTP read timeouts to 15 to 20 minutes per stream"
(https://aistudio.google.com/docs/long-decode). A model thinking hard sends nothing
for minutes; at 120 s every such reply was reconnected, and Gemini can refuse that.
"""
IDLE_CHECK_S = 60.0
"""While the stream is silent, read the interaction's status this often, keeping the
stream open. An ended interaction's stream may stay open without saying so, so this is
how a finished reply is noticed well before `STREAM_READ_TIMEOUT_S`."""


@dataclass(frozen=True)
class GeminiDeployment:
    config_digest: str
    config_revision: int
    account_scope_id: str
    agent: AgentSpec
    environment: EnvironmentSpec
    native_agent: Agent | None = None
    max_output_tokens: int | None = None
    #: A self-hosted environment made before the session: an eval item's, whose pod
    #: holds the key the provider shows once. Its sessions run there, never in a new one.
    self_hosted: Environment | None = None


@dataclass(frozen=True)
class GeminiJournal:
    storage: Storage
    state_store: StateStore
    deployment: GeminiDeployment | None = None


@dataclass(frozen=True)
class GeminiUsageRuntime:
    accounting: FlashAccounting
    prices: Mapping[str, ProviderPrice]
    infrastructure_usd: Decimal | None = None
    # The row's per-turn limit (`spend_limit_usd_cents`), enforced while the turn streams.
    spend_guard: SpendGuard | None = None


@dataclass(frozen=True)
class GeminiTransportRuntime:
    transport: Transport
    catalog_transport: AgentCatalogTransport | None = None
    mcp_secrets: MCPSecretResolver | None = None
    skill_bundle_publisher: SkillBundlePublisher | None = None
    gcs_secrets: GCSSecretResolver | None = None


def _runtime_model(runtime: TurnRuntime | None) -> str:
    journal = runtime.journal if runtime is not None else None
    deployment = journal.deployment if isinstance(journal, GeminiJournal) else None
    if deployment is None:
        return FLASH_PRIMARY
    model = deployment.agent.model.id
    return model if model in OPT_IN_MODELS else FLASH_PRIMARY


def compose_gemini_backend(request: TurnBackendRequest) -> TurnBackend:
    # Admission/model/durable dependencies are checked before the private
    # caller-owned transport factory, which might access a credential.
    if request.profile != PROFILE or request.model != _runtime_model(request.runtime):
        raise UnsupportedCapability(("gemini_host_flash_primary",), PROFILE)
    session, runtime, config = request.session, request.runtime, request.config
    if session is None or runtime is None or config is None:
        raise UnsupportedCapability(("gemini_durable_runtime",), PROFILE)
    if (
        session.provider != "gemini"
        or session.kind != "session"
        or session.id != request.session_id
        or session.tenant_id != request.scope.tenant_id
        or session.account_id != request.scope.account_id
        or config.profile != PROFILE
        or config.channel.tenant_id != request.scope.tenant_id
    ):
        raise ScopeViolation(session.id, "Gemini runtime differs from admitted binding")
    return TurnBackend(
        backend=gemini_backend(config, request.scope, runtime, session.account_scope_id),
        session=session,
    )


def gemini_turn_scope(scope: Scope, shared_owner: UUID | None) -> Scope:
    """The scope a Gemini turn runs under.

    The driver and its stored state belong to one account, so a shared thread runs as the
    thread's own derived owner: every caller continues one session, and none of its
    state is any caller's.
    """
    if shared_owner is None:
        return scope
    return resource_scope(
        tenant_id=scope.tenant_id,
        account_id=str(shared_owner),
        authorization_id=scope.authorization_id,
    )


def gemini_backend(
    config: ConfigRevision,
    scope: Scope,
    runtime: TurnRuntime,
    account_scope_id: str,
    skill_files: SkillFiles | None = None,
) -> GeminiManagedAgents:
    """Compose an explicit scoped runtime before a logical session exists.

    `skill_files` lets a new session upload skills past the inline limits.
    """
    required_model = _runtime_model(runtime)
    if config.profile != PROFILE or config.model != required_model:
        raise UnsupportedCapability(("gemini_host_flash_primary",), PROFILE)
    if config.channel.tenant_id != scope.tenant_id:
        raise ScopeViolation(config.channel.channel_id, "Gemini runtime has a foreign channel")
    if not isinstance(runtime.journal, GeminiJournal) or not isinstance(
        runtime.usage_store, GeminiUsageRuntime
    ):
        raise UnsupportedCapability(("gemini_durable_accounting",), PROFILE)
    deployment = runtime.journal.deployment
    if (
        deployment is None
        or deployment.config_digest != config.digest
        or deployment.config_revision != config.local
        or deployment.account_scope_id != account_scope_id
        or deployment.agent.model != ModelRef(provider="gemini", id=required_model)
    ):
        raise UnsupportedCapability(("gemini_pinned_deployment",), PROFILE)
    thinking_level = None if config.effort is None else INLINE_REUSE.effort_map[config.effort]
    if deployment.max_output_tokens is not None:
        if deployment.native_agent is not None:
            raise UnsupportedCapability(("model_interaction_resources",), PROFILE)
        compile_agent(
            deployment.agent,
            max_output_tokens=deployment.max_output_tokens,
            thinking_level=thinking_level,
        )
        compile_environment(deployment.environment, model_only=True)
    supplied = runtime.transport_factory(config, scope)
    if not isinstance(supplied, GeminiTransportRuntime):
        raise UnsupportedCapability(("gemini_private_transport",), PROFILE)
    transport = FlashTransport(
        supplied.transport,
        runtime.usage_store.accounting,
        native_agent=deployment.native_agent,
        primary=required_model,
    )
    return GeminiManagedAgents(
        transport,
        storage=runtime.journal.storage,
        state_store=runtime.journal.state_store,
        account_scope_id=account_scope_id,
        model_for_interaction=transport.model_for_interaction,
        resource_catalog_enabled=supplied.catalog_transport is not None,
        resource_catalog_transport=supplied.catalog_transport,
        native_agent=deployment.native_agent,
        max_output_tokens=deployment.max_output_tokens,
        thinking_level=thinking_level,
        mcp_secrets=supplied.mcp_secrets,
        gcs_secrets=supplied.gcs_secrets,
        skill_bundle_publisher=supplied.skill_bundle_publisher,
        skill_files=skill_files,
    )


def compose_gemini_codec(request: TurnCodecRequest) -> GeminiTurnIO:
    if request.config is None or request.model != _runtime_model(request.runtime):
        raise UnsupportedCapability(("gemini_host_flash_primary",), PROFILE)
    usage = request.runtime.usage_store if request.runtime is not None else None
    return GeminiTurnIO(
        request.backend,
        request.scope,
        request.session,
        persistence=request.persistence,
        spend_guard=usage.spend_guard if isinstance(usage, GeminiUsageRuntime) else None,
    )


def _display_part(part: object) -> dict[str, object]:
    """Host display text for a saved tool-result part; the journal keeps it native.

    Gemini returns MCP results as an object (`result` text, `call_tool_result_json`,
    `structured_content`), not text parts.
    """
    if isinstance(part, TextPart):
        return part.model_dump()
    if isinstance(part, NativePart):  # The driver's saved tool-result payload.
        result = part.payload.get("result")
        if isinstance(result, dict):
            obj = cast(dict[str, object], result)
            for key in ("result", "call_tool_result_json"):
                text = obj.get(key)
                if isinstance(text, str):
                    return {"type": "text", "text": text}
        return {"type": "text", "text": json.dumps(result, sort_keys=True, default=str)}
    raise UnsupportedCapability(("gemini_native_tool_result_display",), PROFILE)


class GeminiTurnIO:
    """One host turn, retaining the caller's durable driver/session binding."""

    #: A replay can answer the no-tools sentinel, which sends. A retried replay
    #: would skip the answer the failed one already claimed, so the driver
    #: retries only this backend's status read after a quiet stream.
    replay_may_send: bool = True
    #: The driver's default read timeout and status-check cadence for this backend.
    stream_read_timeout_s: float = STREAM_READ_TIMEOUT_S
    idle_check_s: float | None = IDLE_CHECK_S

    def __init__(
        self,
        backend: ManagedAgents,
        scope: Scope,
        session: ResourceRef,
        *,
        persistence: TurnPersistence | None = None,
        spend_guard: SpendGuard | None = None,
    ) -> None:
        if backend.capabilities().profile_id != PROFILE or session.provider != "gemini":
            raise UnsupportedCapability(("gemini_turn_codec",), PROFILE)
        if (
            session.kind != "session"
            or session.tenant_id != scope.tenant_id
            or session.account_id != scope.account_id
        ):
            raise ScopeViolation(session.id, "Gemini host session differs from authorized scope")
        self.backend, self.scope, self.session = backend, scope, session
        self.persistence, self._spend_guard = persistence, spend_guard
        if persistence is not None:
            persistence.check_session(scope, session)
        self.root: str | None = None
        self._ready = False
        self._delivery_unknown = False
        self._streams: list[_LazyStream] = []
        self._tool_ids: dict[tuple[str | None, str], str] = {}
        self._actions: dict[str, str] = {}
        # The inert no-tools sentinel (`NO_TOOLS_FUNCTION`): its calls (call id ->
        # display event id), the calls already answered, and how many answers this
        # turn sent. Kept here, not per stream, so a reconnect never answers twice.
        self._sentinel_calls: dict[str, str] = {}
        self._sentinel_answered: set[str] = set()
        self._no_tools_replies = 0
        # Consecutive stream failures without a delivered event (backoff step).
        self.stream_failures = 0
        # Roots a stream of this turn has opened, and the last status read since
        # the latest open: together they tell a refused re-open (see
        # `_refused_reopen`) from a refused first open.
        self._opened_roots: set[str] = set()
        self.status_since_open: str | None = None
        # What each running interaction used so far, by usage id (`hear_preview`).
        self._running: dict[str, UsageObservation] = {}
        # The host has ended the turn, or asked Gemini to: no later reading is waited for.
        self._given_up = False
        # Gemini refused the last stop we asked for, or never answered it.
        self._stop_unanswered = False

    async def send(self, events: Sequence[BetaManagedAgentsEventParams]) -> None:
        inputs: list[InputEvent] = []
        for raw in _INPUTS.validate_python(events):
            if raw["type"] == "user.custom_tool_result":
                display_id = raw.get("custom_tool_use_id")
                if not isinstance(display_id, str) or display_id not in self._actions:
                    raise UnsupportedCapability(("unknown_function_action",), PROFILE)
                content = raw.get("content")
                if not isinstance(content, list):
                    raise ValueError("function result needs text content")
                parts = tuple(TextPart.model_validate(part) for part in content)
                inputs.append(
                    UserToolResult(
                        action_id=self._actions[display_id],
                        content=parts,
                        is_error=raw.get("is_error") is True,
                    )
                )
            else:
                # Gemini driver refuses unsupported confirmations/system input
                # before mutation. Never turn them into a new user message.
                inputs.extend(neutral_inputs([cast(BetaManagedAgentsEventParams, raw)]))
        if any(not isinstance(i, UserMessage | UserToolResult) for i in inputs):
            raise UnsupportedCapability(("gemini_host_input",), PROFILE)
        kind = (
            "send"
            if any(isinstance(i, UserMessage) for i in inputs)
            else (
                "results:"
                + ":".join(sorted(i.action_id for i in inputs if isinstance(i, UserToolResult)))
            )
        )

        async def deliver(key: str) -> SendReceipt:
            # The provider driver keeps its separate acceptance journal. The
            # host's fenced operation owns delivery and replay across workers.
            return await self.backend.events.send(
                self.scope, self.session, tuple(inputs), key=f"driver:{key}"
            )

        try:
            receipt = (
                await deliver(str(uuid4()))
                if self.persistence is None
                else await self.persistence.mutate(
                    self.session,
                    kind,
                    [i.model_dump(mode="json") for i in inputs],
                    deliver,
                    SendReceipt,
                    lambda receipt: "accepted" if receipt.status == "queued" else receipt.status,
                )
            )
        except UncertainSend as error:
            self._delivery_unknown = True
            raise TurnConnectionLost("Gemini delivery was already claimed") from error
        if receipt.status == "outcome_unknown":
            self._delivery_unknown = True
            raise TurnConnectionLost("Gemini input acceptance is unknown")
        if receipt.status not in {"queued", "processed"} or receipt.turn_id is None:
            raise ProviderError("upstream", retryable=False, native_code="gemini_send_rejected")
        self.root, self._ready = receipt.turn_id, True
        for stream in self._streams:
            stream.ready()

    async def status(self) -> str:
        session = await self.backend.sessions.retrieve(self.scope, self.session)
        status = {"provisioning": "rescheduling", "requires_action": "idle"}.get(
            session.state, session.state
        )
        self.status_since_open = status
        return status

    def stream_opened(self, root: str | None) -> None:
        """A stream of `root` opened: later status reads count from here."""
        if root is not None:
            self._opened_roots.add(root)
        self.status_since_open = None

    def reopened_while_running(self) -> bool:
        """This root's stream opened before, and a status read since said running."""
        return self.root in self._opened_roots and self.status_since_open == "running"

    async def open_stream(self, *, read_timeout_s: float) -> TurnStream:
        if read_timeout_s <= 0:
            raise ValueError("positive stream timeout required")
        # A reconnect/restart can attach to an already accepted interaction.
        session = await self.backend.sessions.retrieve(self.scope, self.session)
        if session.binding.native_refs.get("interaction"):
            self._ready = True
            self.root = session.active_root_turn or self.root
        stream = _LazyStream(self, read_timeout_s)
        self._streams.append(stream)
        if self._ready:
            stream.ready()
        return stream

    async def usage_snapshots(self) -> dict[tuple[str, int], UsageObservation]:
        result: dict[tuple[str, int], UsageObservation] = {}
        cursor = None
        seen: set[str] = set()
        while True:
            page = await self.backend.usage.list(
                self.scope, self.session, page=PageRequest(cursor=cursor, limit=100)
            )
            for usage in page.data:
                if usage.session != self.session or usage.model is None:
                    raise ProviderError("upstream", retryable=False, native_code="foreign_usage")
                if usage.model.provider != "gemini":
                    raise ProviderError("upstream", retryable=False, native_code="foreign_meter")
                result[usage.id, usage.revision] = usage
            cursor = page.next_cursor
            if cursor is None:
                return result
            if cursor in seen:
                raise ProviderError("upstream", retryable=False, native_code="usage_cursor_cycle")
            seen.add(cursor)

    async def _history(self) -> list[Event]:
        records: list[Event] = []
        cursor = None
        seen: set[str] = set()
        while True:
            page = await self.backend.events.list(
                self.scope, self.session, page=PageRequest(cursor=cursor, limit=100)
            )
            for event in page.data:
                if event.session_id != self.session.id or event.native.provider != "gemini":
                    raise ProviderError("upstream", retryable=False, native_code="foreign_event")
                if event.authority != "preview":
                    records.append(event)
            cursor = page.next_cursor
            if cursor is None:
                return records
            if cursor in seen:
                raise ProviderError("upstream", retryable=False, native_code="event_cursor_cycle")
            seen.add(cursor)

    def frame(self, event: Event, usages: dict[tuple[str, int], UsageObservation]) -> TurnEvent:
        if event.session_id != self.session.id or event.native.provider != "gemini":
            raise ProviderError("upstream", retryable=False, native_code="foreign_event")
        if event.authority == "preview":
            raise ValueError("preview cannot enter Gemini authoritative codec")
        payload = event.typed_payload()
        display: dict[str, object] = {
            "id": event.id,
            "processed_at": event.occurred_at or event.observed_at,
        }
        usage: UsageObservation | None = None
        if isinstance(payload, AgentMessagePayload | UserMessagePayload):
            # A person's images and videos went to Gemini; the host shows them by name.
            shown = isinstance(payload, UserMessagePayload)
            content = [
                TextPart(text=f"[{part.type} {part.media_type}]")
                if shown and isinstance(part, ImagePart | VideoPart)
                else part
                for part in payload.content
            ]
            if any(not isinstance(part, TextPart) for part in content):
                raise UnsupportedCapability(("gemini_native_message_display",), PROFILE)
            display.update(type=event.type, content=[p.model_dump() for p in content])
        elif isinstance(payload, ToolUsePayload):
            self._tool_ids[event.turn_id, payload.call_id] = event.id
            if payload.executor == "host":
                self._actions[event.id] = payload.call_id
            display.update(
                type="agent.custom_tool_use" if payload.executor == "host" else "agent.tool_use",
                name=payload.tool_name,
                input=dict(payload.input),
            )
        elif isinstance(payload, ToolResultPayload):
            paired = self._tool_ids.get((event.turn_id, payload.call_id))
            if paired is None:
                raise ProviderError("upstream", retryable=False, native_code="orphan_tool_result")
            display.update(
                type="agent.tool_result",
                tool_use_id=paired,
                content=[_display_part(p) for p in payload.content],
                is_error=payload.is_error,
            )
        elif isinstance(payload, TurnEndedPayload):
            if payload.root_turn_id != event.turn_id:
                raise ProviderError("upstream", retryable=False, native_code="foreign_root_end")
            if payload.outcome in {"completed", "interrupted"}:
                display.update(type="session.status_idle", stop_reason={"type": "end_turn"})
            else:
                display.update(type="session.status_terminated")
        elif isinstance(payload, RequiresActionPayload):
            ids = [self._tool_ids.get((event.turn_id, a.call_id or a.id)) for a in payload.actions]
            if any(id_ is None for id_ in ids):
                raise UnsupportedCapability(("gemini_native_required_action",), PROFILE)
            display.update(
                type="session.status_idle",
                stop_reason={"type": "requires_action", "event_ids": ids},
            )
        elif isinstance(payload, HistoryGapPayload):
            if not payload.recoverable:
                raise ContinuityLost(
                    self.session.id, ("Gemini stream history has an unrecoverable gap.",)
                )
            return TurnEvent(native=None, normalized=event)
        else:
            if isinstance(payload, UsageObservedPayload):
                usage = usages.get((payload.observation_id, payload.revision))
                if usage is None or usage.turn_id != event.turn_id:
                    raise ProviderError("upstream", retryable=False, native_code="missing_usage")
            return TurnEvent(native=None, normalized=event, usage=usage)
        return TurnEvent(_DISPLAY.validate_python(display), event, usage)

    def check_terminal(self, event: Event, *, replay: bool = False) -> None:
        if (
            event.authority not in {"record", "reconciled"}
            or event.turn_id != self.root
            or event.thread_id is not None
            or event.session_id != self.session.id
            or event.native.provider != "gemini"
        ):
            return
        payload = event.typed_payload()
        if not isinstance(payload, TurnEndedPayload) or payload.root_turn_id != self.root:
            return
        if payload.outcome in {"errored", "terminated"}:
            reason = normalized_termination_reason(event)
            assert reason is not None  # A typed authoritative root ending has a closed outcome.
            raise ProviderTerminalFailure(reason)
        if replay and payload.outcome == "interrupted":
            from daimon.core.turn.driver import InterruptedDuringRecovery

            # Preserve saved cancellation across the SDK-only replay edge.
            raise InterruptedDuringRecovery(phase="replay")

    @property
    def no_tools_answers(self) -> int:
        """How many sentinel answers this turn sent (a stream reopens after one)."""
        return self._no_tools_replies

    def no_tools(self, event: Event) -> Literal["hide", "pending"] | None:
        """How the host shows an event of the no-tools sentinel: never.

        "hide" for the sentinel's own call and result, "pending" for a pause that
        names only sentinel calls (answered by `answer_no_tools`). A pause that
        mixes a sentinel call with a real one stays a real `requires_action`: the
        host can't answer the real call, and the turn ends as it always has.
        """
        payload = event.typed_payload()
        if isinstance(payload, ToolUsePayload) and payload.tool_name == NO_TOOLS_FUNCTION:
            self._sentinel_calls[payload.call_id] = event.id
            return "hide"
        if isinstance(payload, ToolResultPayload) and payload.call_id in self._sentinel_calls:
            return "hide"
        if (
            isinstance(payload, RequiresActionPayload)
            and payload.actions
            and all((a.call_id or a.id) in self._sentinel_calls for a in payload.actions)
        ):
            return "pending"
        return None

    async def answer_no_tools(self, event: Event) -> None:
        """Answer the sentinel calls a pause names: once per turn, never twice per call.

        The model was told the sentinel is not to be called; if it is, it gets "no
        tools are available here; answer directly" and the same turn continues. A
        second batch is still answered (so the interaction is never left waiting
        on an action the next message would trip over; the failed turn's abandon
        then cancels the continuation) and ends the turn in plain words.
        """
        payload = event.typed_payload()
        if not isinstance(payload, RequiresActionPayload):
            return
        calls = [a.call_id or a.id for a in payload.actions]
        fresh = [call for call in calls if call not in self._sentinel_answered]
        if not fresh:
            return
        looping = self._no_tools_replies > 0
        self._no_tools_replies += 1
        self._sentinel_answered.update(fresh)
        log.warning(
            "turn.gemini_no_tools_loop" if looping else "turn.gemini_no_tools_called",
            session_id=self.session.id,
            calls=len(fresh),
        )
        await self.send(
            [
                cast(
                    BetaManagedAgentsEventParams,
                    {
                        "type": "user.custom_tool_result",
                        "custom_tool_use_id": self._sentinel_calls[call],
                        "content": [{"type": "text", "text": NO_TOOLS_REPLY}],
                    },
                )
                for call in fresh
            ]
        )
        if looping:
            raise ProviderError("upstream", retryable=False, native_code="gemini_no_tools_loop")

    async def replay_turn_events(
        self, *, timeout_s: float = REPLAY_TIMEOUT_S, reconcile: bool = True
    ) -> list[TurnEvent]:
        if self._delivery_unknown:
            # The latest readable root can belong to the previous question.
            raise TurnError(kind="connection_lost", message="Gemini input acceptance is unknown")
        try:
            async with asyncio.timeout(timeout_s):
                if reconcile:
                    await self.backend.events.reconcile(self.scope, self.session)
                records = await self._history()
                usages = await self.usage_snapshots()
                if self.root is None:
                    self.root = next((e.turn_id for e in reversed(records) if e.turn_id), None)
                if self.persistence is not None and records:
                    final = records[-1]
                    await self.persistence.record_many(
                        self.session,
                        records,
                        cursor=final.native.cursor or final.native.event_id or final.id,
                    )
                for event in records:
                    self.check_terminal(event)
                frames: list[TurnEvent] = []
                for index, event in enumerate(records):
                    frame = self.frame(event, usages)  # registers display/action ids
                    kind = self.no_tools(event)
                    if kind == "pending" and index == len(records) - 1:
                        # Still waiting on the answer (nothing after it): give it.
                        await self.answer_no_tools(event)
                    if kind is None:
                        frames.append(frame)
                return frames
        except TimeoutError as error:
            raise TurnError(kind="upstream", message="Gemini replay deadline expired") from error

    async def replay(
        self, *, timeout_s: float = REPLAY_TIMEOUT_S
    ) -> list[BetaManagedAgentsSessionEvent]:
        # Host dispatch separately requires replay_usage before send and
        # consumes it after replay and every pump exit, including corrections.
        frames = await self.replay_turn_events(timeout_s=timeout_s)
        for frame in frames:
            if frame.normalized is not None:
                self.check_terminal(frame.normalized, replay=True)
        return [
            _DISPLAY.validate_python(frame.native.model_dump())
            for frame in frames
            if frame.native is not None
        ]

    async def hear_preview(self, event: Event) -> None:
        """A piece of the message being written, or what the run used so far. Gemini tells
        both only on its stream while the run goes on, and neither is saved."""
        if event.turn_id is None or event.turn_id != self.root:
            return
        note_text(event)
        record = event.native.record
        if event.type != "usage.observed" or not isinstance(record, dict):
            return
        try:
            usage = observation_from_interaction(
                record,
                self.session,
                revision=1,
                observed_at=event.observed_at,
                root_turn=event.turn_id,
                # The spending limit prices it at its own model, whatever is named here.
                model=ModelRef(provider=self.session.provider, id=FLASH_PRIMARY),
            )
        except ValueError:
            log.warning("turn.gemini_running_usage_unreadable", session_id=self.session.id)
            return
        self._running[usage.id] = usage
        await self.enforce_spend_limit(event)

    async def enforce_spend_limit(self, event: Event) -> None:
        """Cancel the root once its priced usage passes the row's limit (host-side cap)."""
        guard = self._spend_guard
        if guard is None or event.turn_id != self.root or event.type == "session.turn_ended":
            return
        try:
            over = await guard.exceeded(self._usage_so_far)
        except (ProviderError, TimeoutError) as error:
            over = guard.unread(error)
        if not over:
            return
        streams = tuple(self._streams)
        for stream in streams:
            await stream.detach()  # Gemini refuses a stop while a stream is attached.
        await guard.stop(self.interrupt)
        for stream in streams:
            await stream.catch_up()  # It had finished by itself: its saved answer goes on.

    async def replay_usage(self) -> Sequence[UsageObservation]:
        if self._delivery_unknown and self.root is None:
            return ()
        async with asyncio.timeout(REPLAY_TIMEOUT_S):
            await self.backend.usage.reconcile(self.scope, self.session)
            return await self._known_usage()

    async def replay_usage_after_rate_limit(self) -> Sequence[UsageObservation]:
        """Fetch-only exception policy for an already finalized host failure."""
        self._given_up = True
        async with asyncio.timeout(REPLAY_TIMEOUT_S):
            try:
                await self.backend.usage.reconcile(self.scope, self.session)
            except ProviderError as error:
                if error.category != "rate_limited" or not error.retryable:
                    raise
                log.warning(
                    "turn.usage_reconciliation_failed",
                    category=error.category,
                    error_class=type(error).__name__,
                    causes=backend_refusal_causes(error),
                )
                # Local reads and validation are deliberately outside the
                # native fetch handler. Their failures must still propagate.
            else:
                return await self._known_usage()
            return await self.retained_usage()

    async def retained_usage(self) -> Sequence[UsageObservation]:
        """Bounded local proof; unknown is retained, absent proof is refused."""
        self._given_up = True
        async with asyncio.timeout(REPLAY_TIMEOUT_S):
            root = self.root
            values = () if root is None else await self._known_usage()
            records = await self._history()
            if root is None or not any(
                e.turn_id == root and e.type == "user.message" for e in records
            ):
                raise ProviderError("upstream", retryable=False, native_code="missing_usage_root")
            if not values:
                raise ProviderError(
                    "upstream", retryable=False, native_code="missing_retained_usage"
                )
            for usage in values:
                if not any(
                    e.turn_id == root
                    and isinstance(payload := e.typed_payload(), UsageObservedPayload)
                    and payload.observation_id == usage.id
                    and payload.revision == usage.revision
                    and usage.id == f"gemini:{e.native.ordering_domain}:usage"
                    for e in records
                ):
                    raise ProviderError(
                        "upstream", retryable=False, native_code="uncorrelated_retained_usage"
                    )
            return values

    async def _local_usage(self) -> Sequence[UsageObservation]:
        if self.root is None:
            records = await self._history()
            self.root = next((e.turn_id for e in reversed(records) if e.turn_id), None)
        observations = await self.usage_snapshots()
        latest: dict[str, UsageObservation] = {}
        for observation in observations.values():
            if self.root is None or observation.turn_id != self.root:
                continue
            prior = latest.get(observation.id)
            if prior is None or observation.revision > prior.revision:
                latest[observation.id] = observation
        return tuple(latest.values())

    async def _known_usage(self) -> Sequence[UsageObservation]:
        """The saved usage. A run that is over, or given up, and that no reading told the
        usage of, keeps what its stream last said it had used."""
        usages = await self._local_usage()
        untold = [
            running
            for usage in usages
            if usage.completeness != "measured"
            and (usage.final or self._given_up)
            and (running := self._running.get(usage.id)) is not None
            and running.completeness == "measured"
        ]
        if not untold:
            return usages
        driver = self.backend.usage
        assert isinstance(driver, GeminiUsage), "the Gemini codec runs on the Gemini driver"
        for running in untold:
            await driver.keep_running(self.scope, self.session, running)
        return await self._local_usage()

    async def _usage_so_far(self) -> Sequence[UsageObservation]:
        """The saved usage, with a run's own count until Gemini tells its final one."""
        usages = {usage.id: usage for usage in await self._local_usage()}
        for id_, running in self._running.items():
            if (saved := usages.get(id_)) is None or not saved.final:
                usages[id_] = running
        return tuple(usages.values())

    def forget_stream(self, stream: _LazyStream) -> None:
        if stream in self._streams:
            self._streams.remove(stream)

    async def abandon_native(self, *, timeout_s: float | None = None) -> None:
        """Stop a still-running interaction after the host gave up on the turn.

        Best effort and bounded: a host failure must not leave Gemini working
        (and spending) on a reply nobody will deliver.
        """
        self._given_up = True
        root = self.root
        if root is None:
            return
        timeout_s = ABANDON_TIMEOUT_S if timeout_s is None else timeout_s
        try:
            async with asyncio.timeout(timeout_s):
                projection = await self.backend.events.reconcile(self.scope, self.session)
                # Only this turn's own interaction, and only while it still runs.
                if projection.state != "running" or projection.active_root_turn != root:
                    return
                stopped = await self._interrupt(timeout_s=timeout_s, root=root)
            log.info(
                "turn.gemini_native_abandoned",
                session_id=self.session.id,
                stopped=stopped.stopped,
                outcome=stopped.outcome,
            )
        except Exception as error:
            log.warning(
                "turn.gemini_native_abandon_failed",
                causes=backend_refusal_causes(error),
                session_id=self.session.id,
                error_class=type(error).__name__,
                category=getattr(error, "category", None),
                native_code=getattr(error, "native_code", None),
            )

    async def interrupt(self, *, timeout_s: float) -> StopObservation:
        try:
            return await self._interrupt(timeout_s=timeout_s)
        except TimeoutError as error:
            raise TurnError(
                kind="interrupt_timeout", message="Gemini cancellation deadline expired"
            ) from error

    async def _interrupt(self, *, timeout_s: float, root: str | None = None) -> StopObservation:
        deadline = datetime.now(UTC) + timedelta(seconds=timeout_s)
        async with asyncio.timeout(timeout_s):
            if root is None:
                projection = await self.backend.events.reconcile(self.scope, self.session)
                root = projection.active_root_turn or self.root
            if root is None:
                records = await self._history()
                root = next((event.turn_id for event in reversed(records) if event.turn_id), None)
            if root is None:
                raise UnsupportedCapability(("unknown_cancel_root",), PROFILE)

            async def deliver(key: str) -> CancelReceipt:
                receipt = await self._ask_to_stop(root, f"driver:{key}")
                return receipt.model_copy(update={"operation_id": key})

            self._given_up = True
            # A stop Gemini refused, or never answered, is asked again as a new operation.
            again = str(uuid4()) if self._stop_unanswered else None
            try:
                receipt = (
                    await deliver(str(uuid4()))
                    if self.persistence is None
                    else await self.persistence.mutate(
                        self.session,
                        "cancel",
                        {"turn_id": root},
                        deliver,
                        CancelReceipt,
                        lambda r: (
                            "outcome_unknown" if r.status == "outcome_unknown" else "accepted"
                        ),
                        operation_key=again,
                    )
                )
            except UncertainSend as error:
                raise TurnConnectionLost("Gemini cancel already claimed; observe stop") from error
            if receipt.session != self.session or receipt.turn_id != root:
                raise ProviderError(
                    "upstream", retryable=False, native_code="foreign_cancel_receipt"
                )
            while True:
                stopped = await self.backend.events.wait_stopped(
                    self.scope, receipt, deadline=deadline
                )
                if stopped.receipt_operation_id != receipt.operation_id:
                    raise ProviderError(
                        "upstream", retryable=False, native_code="foreign_stop_observation"
                    )
                if stopped.stopped:
                    if self.persistence is not None:
                        records = await self._history()
                        if records:
                            final = records[-1]
                            await self.persistence.record_many(
                                self.session,
                                records,
                                cursor=final.native.cursor or final.native.event_id or final.id,
                            )
                        await self.persistence.stopped(receipt.operation_id, self.session)
                    return stopped
                if datetime.now(UTC) >= deadline:
                    raise TurnError(
                        kind="interrupt_timeout", message="Gemini cancel was not observed"
                    )
                await asyncio.sleep(
                    min(0.05, max(0, (deadline - datetime.now(UTC)).total_seconds()))
                )

    async def _ask_to_stop(self, root: str, key: str) -> CancelReceipt:
        """Ask again while Gemini refuses (`STOP_RETRY_S`). All of it is one durable
        operation: a second one is never sent while the outcome of the first is unknown."""

        async def ask(attempt: str) -> CancelReceipt:
            self._stop_unanswered = True
            receipt = await self.backend.events.cancel(
                self.scope, self.session, turn_id=root, key=f"{key}:{attempt}"
            )
            self._stop_unanswered = receipt.status == "outcome_unknown"
            return receipt

        for attempt, wait_s in enumerate(STOP_RETRY_S):
            try:
                return await ask(str(attempt))
            except ProviderError as error:
                if not _refused_stop(error):
                    raise
                log.warning(
                    "turn.gemini_stop_refused",
                    session_id=self.session.id,
                    provider_message=error.native_message,
                    causes=backend_refusal_causes(error),
                    again_in_s=wait_s,
                )
            await asyncio.sleep(wait_s)
            seen = await self.backend.events.reconcile(self.scope, self.session)
            if seen.state != "running":
                break  # Over by itself, which the driver then says without asking Gemini.
        return await ask("last")

    async def archive(self) -> None:
        # Native unsupported archive remains typed; never send an Anthropic call.
        await self.backend.sessions.archive(self.scope, self.session, key=str(uuid4()))


class _StreamFailure(Exception):
    def __init__(self, phase: str, error: ProviderError) -> None:
        super().__init__(phase)
        self.phase, self.error = phase, error


def _refused_stop(error: ProviderError) -> bool:
    """A plain 400, not one of the driver's own checks (a native code)."""
    return error.native_error_code == "http_400" and error.native_code is None


def _refused_reopen(error: ProviderError) -> bool:
    """A plain 4xx: not a rate limit, an auth or permission refusal, or one of
    the driver's own checks (a native code).

    Gemini can refuse to re-open the event stream of an interaction that is
    still running. The stream only notifies, so such a refusal on a re-open
    says nothing about the interaction: the turn keeps polling its status
    instead (`_LazyStream`). The same refusal on a first open stays fatal.
    """
    status = error.native_error_code or ""
    return (
        not error.retryable
        and error.native_code is None
        and error.category not in ("auth", "permission", "rate_limited")
        and status.startswith("http_4")
        and status != "http_429"
    )


def _transient_stream_error(error: ProviderError) -> bool:
    """A failed SSE open/read that says nothing about the interaction itself.

    Only network failures, overload, 408 and 5xx qualify. Other statuses
    (an unmapped 4xx), status-less SDK errors, definite refusals, rate limits
    (finalized with their retry-after) and the driver's own check failures (a
    native code) end the turn.
    """
    if error.category in ("overloaded", "transient_network"):
        return True
    status = error.native_error_code or ""
    return (
        error.category == "upstream"
        and error.native_code is None
        and (status == "http_408" or status.startswith("http_5"))
    )


NO_TOOLS_REPLY = "No tools are available here; answer directly."


class _LazyStream(AsyncIterator[TurnEvent]):
    def __init__(self, io: GeminiTurnIO, timeout_s: float) -> None:
        self.io, self.timeout_s = io, timeout_s
        self._gate = asyncio.Event()
        self._closed = False
        self._source: AsyncIterator[Event] | None = None
        self._buffer: deque[TurnEvent] = deque()
        self._seen: set[str] = set()
        self._root: str | None = None
        self._ended = False
        self._reader: asyncio.Task[object] | None = None

    def ready(self) -> None:
        self._gate.set()

    def __aiter__(self) -> _LazyStream:
        return self

    async def __anext__(self) -> TurnEvent:
        if self._closed:
            raise StopAsyncIteration
        if self._reader is not None:
            raise RuntimeError("concurrent Gemini stream reads are unsupported")
        self._reader = asyncio.current_task()
        idle = asyncio.timeout(self.timeout_s)
        try:
            async with idle:
                await self._gate.wait()
                if self._closed:
                    raise StopAsyncIteration
                while True:
                    if self._buffer:
                        frame = self._buffer.popleft()
                    elif self._ended:
                        await self.close()
                        raise StopAsyncIteration
                    elif self._source is None:
                        await self._open()
                        continue
                    else:
                        try:
                            event = await self._source.__anext__()
                        except ProviderError as error:
                            raise _StreamFailure("read", error) from error
                        except StopAsyncIteration:
                            raise TurnConnectionLost(
                                "Gemini stream ended without an authoritative root outcome"
                            ) from None
                        if event.authority == "preview":
                            await self.io.hear_preview(event)
                            continue
                        usage = event.type == "usage.observed"  # only it reads the list
                        frame = self.io.frame(
                            event, await self.io.usage_snapshots() if usage else {}
                        )
                    normalized = frame.normalized
                    if normalized is None or normalized.id in self._seen:
                        continue
                    if normalized.turn_id != self._root:
                        raise ProviderError(
                            "upstream", retryable=False, native_code="foreign_stream_root"
                        )
                    if await self._no_tools(normalized):
                        continue
                    self._seen.add(normalized.id)
                    if self.io.persistence is not None:
                        await self.io.persistence.record(self.io.session, normalized)
                    self.io.check_terminal(normalized)
                    self._ended |= normalized.type == "session.turn_ended"
                    self.io.stream_failures = 0
                    note_text(normalized)  # first: the limit can end the reply here
                    await self.io.enforce_spend_limit(normalized)
                    return frame
        except _StreamFailure as failure:
            await self.close()
            error = failure.error
            transient = _transient_stream_error(error)
            # A refused re-open while the interaction runs: poll its status
            # through the same eventless cycle until it ends or the turn's own
            # limits stop it. A refused first open still ends the turn.
            poll = (
                not transient
                and failure.phase == "open"
                and self.io.reopened_while_running()
                and _refused_reopen(error)
            )
            log.warning(
                "turn.gemini_stream_error",
                session_id=self.io.session.id,
                phase=failure.phase,
                category=error.category,
                retryable=error.retryable,
                native_code=error.native_code,
                http_status=error.native_error_code,
                provider_message=error.native_message,
                action="eventless_cycle" if transient else "status_poll" if poll else "fail",
            )
            if not (transient or poll):
                raise error from None
            # The stream only notifies; the interaction's state is read by GET.
            # Back off (bounded by the turn deadline), then let the driver check
            # status and reconnect or finalize, as for an idle stream.
            step = min(self.io.stream_failures, 5)
            self.io.stream_failures += 1
            await asyncio.sleep(random.uniform(0.5, 1.0) * STREAM_RETRY_BASE_S * 2**step)
            raise httpx.ReadTimeout(
                f"Gemini stream failed ({error.category}); checking interaction status"
            ) from None
        except TimeoutError:
            await self.close()
            if not idle.expired():
                raise
            # Gemini can stay silent past one read while the interaction
            # still runs or has already completed. That is the driver's
            # eventless cycle (status check, then reconnect or replay), never
            # the turn ceiling, which the caller's own deadline enforces.
            raise httpx.ReadTimeout(f"Gemini stream sent no event for {self.timeout_s}s") from None
        except BaseException:
            await self.close()
            raise
        finally:
            self._reader = None

    async def _open(self) -> None:
        self._root = self.io.root
        try:
            self._source = await self.io.backend.events.open_stream(
                self.io.scope, self.io.session, previews=True
            )
        except ProviderError as error:
            raise _StreamFailure("open", error) from error
        self.io.stream_opened(self._root)
        if self._closed:
            await self.detach()
            raise StopAsyncIteration
        await self.catch_up()

    async def catch_up(self) -> None:
        """Buffer this root's stored events; `_seen` drops the ones already sent."""
        answered = self.io.no_tools_answers
        frames = await self.io.replay_turn_events(reconcile=False)
        if self.io.no_tools_answers != answered:
            # The replay answered a pending sentinel call: this stream belongs to
            # the interaction that asked. Follow the continuation instead of
            # waiting out the read timeout on a stream that will never speak.
            await self.detach()
            self.io.status_since_open = None  # read before the continuation existed
            try:
                self._source = await self.io.backend.events.open_stream(
                    self.io.scope, self.io.session, previews=True
                )
            except ProviderError as error:
                raise _StreamFailure("open", error) from error
            self.io.stream_opened(self._root)
            frames = await self.io.replay_turn_events(reconcile=False)
        if self._root is None and frames:
            self._root = self.io.root
        self._buffer.extend(
            f for f in frames if f.normalized and f.normalized.turn_id == self._root
        )

    async def _no_tools(self, event: Event) -> bool:
        """Consume a no-tools sentinel event (see `GeminiTurnIO.no_tools`)."""
        kind = self.io.no_tools(event)
        if kind is None:
            return False
        self._seen.add(event.id)
        if kind == "pending":
            await self.io.answer_no_tools(event)
            # The answer continues as a new interaction of the same root turn;
            # a status read before it says nothing about that interaction.
            self.io.status_since_open = None
            await self.detach()
            await self._open()
        return True

    async def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        self._gate.set()
        reader = self._reader
        if reader is not None and reader is not asyncio.current_task():
            reader.cancel()
            with suppress(asyncio.CancelledError, StopAsyncIteration):
                await reader
        await self.detach()
        self.io.forget_stream(self)

    async def detach(self) -> None:
        """Close the connection to Gemini, not the stream: what is buffered still goes on."""
        source, self._source = self._source, None
        close = getattr(source, "aclose", None)
        if close is not None:
            await close()
