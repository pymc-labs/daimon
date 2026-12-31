"""Turn I/O and the temporary native compatibility edge.

Neutral ports never return SDK objects. Existing reducers and lifecycle hooks
still receive their original native records here during M0; this edge owns
that decoding and must disappear when those consumers adopt neutral events.
"""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator, Awaitable, Callable, Sequence
from dataclasses import dataclass, replace
from datetime import UTC, datetime, timedelta
from typing import Protocol, cast, runtime_checkable
from uuid import uuid4

import anthropic
import httpx
from anthropic._models import construct_type
from anthropic.types.beta.sessions import (
    BetaManagedAgentsEventParams,
    BetaManagedAgentsSessionEvent,
    BetaManagedAgentsStreamSessionEvents,
)
from daimon.core.errors import TurnError
from daimon.core.ma import REPLAY_TIMEOUT_S
from daimon.core.mux_backend import TurnBackendRequest, TurnRuntime, turn_backend
from daimon.core.turn.outcomes import note_text, wants_text
from daimon.core.turn.persistence import TurnPersistence, UncertainSend
from daimon.core.turn.provider_actions import BoundProviderActions, ProviderActionApproval
from daimon.core.turn.runtimes import hosted_backend
from mux.contracts.actions import (
    InputEvent,
    NativeInput,
    UserMessage,
    UserToolConfirmation,
    UserToolResult,
)
from mux.contracts.config import ConfigRevision
from mux.contracts.events import ContentPart, Event, ImagePart, TextPart, VideoPart
from mux.contracts.extensions import ExtensionConfig
from mux.contracts.ids import ResourceRef, Scope
from mux.contracts.ports import ManagedAgents
from mux.contracts.receipts import CancelReceipt, Operation, SendReceipt, StopObservation
from mux.contracts.usage import UsageObservation
from mux.drivers.anthropic import (
    EventHistoryWalk,
    EventQuery,
    SessionTools,
    observation_from_event,
)
from mux.errors import ProviderError, ScopeViolation, UnsupportedCapability
from mux.state.operations import request_digest
from pydantic import JsonValue, TypeAdapter

_JSON_INPUTS = TypeAdapter(list[dict[str, JsonValue]])


@dataclass(frozen=True)
class TurnEvent:
    native: BetaManagedAgentsStreamSessionEvents | None = None
    normalized: Event | None = None
    usage: UsageObservation | None = None


class TurnStream(Protocol):
    def __aiter__(self) -> AsyncIterator[TurnEvent]: ...
    async def __anext__(self) -> TurnEvent: ...
    async def close(self) -> None: ...


class TurnIO(Protocol):
    async def send(self, events: Sequence[BetaManagedAgentsEventParams]) -> None: ...
    async def status(self) -> str: ...
    async def open_stream(self, *, read_timeout_s: float) -> TurnStream: ...
    async def replay(
        self, *, timeout_s: float = REPLAY_TIMEOUT_S
    ) -> list[BetaManagedAgentsSessionEvent]: ...
    async def interrupt(self, *, timeout_s: float) -> StopObservation | None: ...
    async def archive(self) -> None: ...


@runtime_checkable
class WaitsForRoom(Protocol):
    """An IO whose session may have given its place to others while the reply waited on an
    approval: awaited before a decision is sent, so a full pool delays it, never loses it."""

    async def wait_for_room(self) -> None: ...


class TurnConnectionLost(Exception):
    """A neutral connection failure; reconnect by replay, never resend input."""


@dataclass(frozen=True)
class TurnCodecRequest:
    backend: ManagedAgents
    scope: Scope
    session: ResourceRef
    read_timeout_s: float = 120.0
    config: ConfigRevision | None = None
    runtime: TurnRuntime | None = None
    persistence: TurnPersistence | None = None
    provider_actions: BoundProviderActions | None = None

    @property
    def model(self) -> str | None:
        return self.config.model if self.config is not None else None


TurnCodecFactory = Callable[[TurnCodecRequest], TurnIO]


async def _native_error_edge[T](call: Awaitable[T]) -> T:
    """Preserve current host error/retry behavior for the Anthropic M0 edge."""
    try:
        return await call
    except ProviderError as error:
        if isinstance(error.__cause__, anthropic.APIError | httpx.HTTPError):
            raise error.__cause__ from error
        if error.category == "transient_network":
            raise TurnConnectionLost(str(error)) from error
        raise


class _MuxStream(AsyncIterator[TurnEvent]):
    def __init__(
        self,
        source: AsyncIterator[Event],
        session: ResourceRef,
        on_record: Callable[[Event], Awaitable[None]],
        on_gap: Callable[[], Awaitable[None]],
    ) -> None:
        self._source = source
        self._session = session
        self._on_record = on_record
        self._on_gap = on_gap

    def __aiter__(self) -> _MuxStream:
        return self

    async def __anext__(self) -> TurnEvent:
        while True:
            try:
                event = await _native_error_edge(self._source.__anext__())
            except (
                StopAsyncIteration,
                TurnConnectionLost,
                httpx.HTTPError,
                anthropic.APIConnectionError,
            ):
                await self._on_gap()
                raise
            if event.authority == "preview":
                # The host consumes finalized messages only. Preview authority
                # cannot bill or end a turn, and is not journaled.
                note_text(event)
                continue
            await self._on_record(event)
            record = event.native.record
            if event.native.provider != "anthropic" or not isinstance(record, dict):
                raise UnsupportedCapability(("legacy_event_codec",), "daimon.turn")
            native = cast(
                BetaManagedAgentsStreamSessionEvents,
                construct_type(type_=BetaManagedAgentsStreamSessionEvents, value=record),
            )
            usage = (
                observation_from_event(
                    record,
                    self._session,
                    observed_at=event.occurred_at or event.observed_at,
                    turn_id=event.turn_id,
                    thread_id=event.thread_id,
                )
                if event.type == "usage.observed"
                else None
            )
            note_text(event)
            return TurnEvent(native, event, usage)

    async def close(self) -> None:
        close = getattr(self._source, "aclose", None)
        if callable(close):
            await cast(Callable[[], Awaitable[None]], close)()


def _content(raw: JsonValue) -> tuple[ContentPart, ...]:
    if not isinstance(raw, list):
        raise ValueError("message content must be a list")
    parts: list[ContentPart] = []
    for block in raw:
        if not isinstance(block, dict):
            raise ValueError("message content must contain objects")
        if block.get("type") == "text":
            parts.append(TextPart.model_validate(block))
        elif block.get("type") in ("image", "video"):
            source = block.get("source")
            if not isinstance(source, dict) or source.get("type") != "base64":
                raise UnsupportedCapability(("artifact_input",), "daimon.turn")
            fields = {"media_type": source.get("media_type"), "data_base64": source.get("data")}
            parts.append(
                ImagePart.model_validate(fields)
                if block.get("type") == "image"
                else VideoPart.model_validate({**fields, "filename": block.get("filename")})
            )
        else:
            raise UnsupportedCapability(("native_content_input",), "daimon.turn")
    return tuple(parts)


def neutral_inputs(events: Sequence[BetaManagedAgentsEventParams]) -> tuple[InputEvent, ...]:
    """Translate only the typed host inputs this turn driver produces."""
    inputs: list[InputEvent] = []
    for event in _JSON_INPUTS.validate_python(events):
        match event["type"]:
            case "user.message":
                inputs.append(UserMessage(content=_content(event["content"])))
            case "user.tool_confirmation":
                inputs.append(
                    UserToolConfirmation.model_validate(
                        {
                            "action_id": event["tool_use_id"],
                            "decision": event["result"],
                            "deny_message": event.get("deny_message"),
                        }
                    )
                )
            case "user.custom_tool_result":
                inputs.append(
                    UserToolResult(
                        action_id=str(event["custom_tool_use_id"]),
                        content=_content(event["content"]),
                        is_error=event.get("is_error") is True,
                    )
                )
            case "system.message":
                inputs.append(
                    NativeInput(
                        extension=ExtensionConfig(
                            namespace="anthropic.session_system_message",
                            version=1,
                            value={"content": event["content"]},
                        )
                    )
                )
            case _:
                raise UnsupportedCapability(("turn_input",), "daimon.turn")
    return tuple(inputs)


def _send_kind(inputs: Sequence[InputEvent]) -> str:
    if any(isinstance(event, UserMessage) for event in inputs):
        return "send"
    action_ids: JsonValue = [
        action_id
        for action_id in sorted(
            event.action_id
            for event in inputs
            if isinstance(event, UserToolConfirmation | UserToolResult)
        )
    ]
    return "actions:" + request_digest(action_ids)


class _SubscribedCancel(Protocol):
    async def wait_stopped_before_cancel(
        self,
        scope: Scope,
        session: ResourceRef,
        *,
        cancel: Callable[[], Awaitable[CancelReceipt]],
        deadline: datetime,
    ) -> tuple[CancelReceipt, StopObservation]: ...


class MuxTurnIO:
    def __init__(
        self,
        backend: ManagedAgents,
        scope: Scope,
        session: ResourceRef,
        *,
        persistence: TurnPersistence | None = None,
    ) -> None:
        if session.kind != "session" or (
            not (scope.is_platform or scope.is_legacy_host_authorized)
            and (session.tenant_id != scope.tenant_id or session.account_id != scope.account_id)
        ):
            raise ScopeViolation(session.id, "turn session differs from the authorized scope")
        self._backend = backend
        self._scope = scope
        self._session = session
        self._turn_id: str | None = None
        self._operation_id = str(uuid4())
        self._persistence = persistence
        if persistence is not None:
            persistence.check_session(scope, session)

    async def send(self, events: Sequence[BetaManagedAgentsEventParams]) -> None:
        inputs = neutral_inputs(events)
        kind = _send_kind(inputs)

        async def deliver(key: str) -> SendReceipt:
            return await self._backend.events.send(self._scope, self._session, inputs, key=key)

        try:
            receipt = await _native_error_edge(
                deliver(str(uuid4()))
                if self._persistence is None
                else self._persistence.mutate(
                    self._session,
                    kind,
                    [event.model_dump(mode="json") for event in inputs],
                    deliver,
                    SendReceipt,
                    lambda receipt: "accepted" if receipt.status == "queued" else receipt.status,
                )
            )
        except UncertainSend as error:
            raise TurnConnectionLost(str(error)) from error
        if receipt.status == "outcome_unknown":
            # Never acknowledge acceptance or repeat this batch. The existing
            # reconnect machinery will replay before attaching another stream.
            raise TurnConnectionLost("input acknowledgement was lost; its outcome is unknown")
        if receipt.status not in {"processed", "queued"}:
            raise ProviderError("upstream", retryable=False, native_code="send_rejected")

    async def status(self) -> str:
        session = await _native_error_edge(
            self._backend.sessions.retrieve(self._scope, self._session)
        )
        return {"provisioning": "rescheduling", "requires_action": "idle"}.get(
            session.state, session.state
        )

    async def archive(self) -> None:
        async def deliver(key: str) -> Operation:
            return await self._backend.sessions.archive(self._scope, self._session, key=key)

        try:
            await _native_error_edge(
                deliver(str(uuid4()))
                if self._persistence is None
                else self._persistence.mutate(
                    self._session,
                    "archive",
                    {},
                    deliver,
                    Operation,
                    lambda receipt: receipt.status,
                )
            )
        except UncertainSend as error:
            raise TurnConnectionLost(str(error)) from error

    async def open_stream(self, *, read_timeout_s: float) -> TurnStream:
        # The injected Events implementation owns its read timeout. The default
        # Anthropic composition receives this value when the host builds it.
        source = await _native_error_edge(
            self._backend.events.open_stream(self._scope, self._session, previews=wants_text())
        )
        return _MuxStream(source, self._session, self._record, self._gap)

    async def _gap(self) -> None:
        if self._persistence is not None:
            await self._persistence.gap(self._session)

    async def _record(self, event: Event) -> None:
        if self._persistence is not None:
            await self._persistence.record(self._session, event)
        self._remember_root(event)

    def _remember_root(self, event: Event) -> None:
        if event.turn_id is not None:
            self._turn_id = event.turn_id

    async def replay(
        self, *, timeout_s: float = REPLAY_TIMEOUT_S
    ) -> list[BetaManagedAgentsSessionEvent]:
        history = self._backend.extension(
            EventHistoryWalk, namespace="anthropic.event_history", version=1
        )

        async def walk() -> list[BetaManagedAgentsSessionEvent]:
            events: list[BetaManagedAgentsSessionEvent] = []
            source = history.walk(self._scope, self._session)
            try:
                while True:
                    try:
                        event = await _native_error_edge(source.__anext__())
                    except StopAsyncIteration:
                        break
                    await self._record(event)
                    if event.authority == "preview":
                        continue
                    record = event.native.record
                    if event.native.provider != "anthropic" or not isinstance(record, dict):
                        raise UnsupportedCapability(("legacy_event_codec",), "daimon.turn")
                    events.append(
                        cast(
                            BetaManagedAgentsSessionEvent,
                            construct_type(type_=BetaManagedAgentsSessionEvent, value=record),
                        )
                    )
            finally:
                close = getattr(source, "aclose", None)
                if callable(close):
                    await cast(Callable[[], Awaitable[None]], close)()
            return events

        try:
            return await asyncio.wait_for(walk(), timeout=timeout_s)
        except TimeoutError as error:
            raise TurnError(
                kind="upstream", message=f"MA event replay did not complete within {timeout_s}s"
            ) from error

    def _cancel(self) -> tuple[str, Callable[[str], Awaitable[CancelReceipt]]]:
        turn_id = self._turn_id or (
            self._persistence.operation_key if self._persistence is not None else self._operation_id
        )

        async def deliver(key: str) -> CancelReceipt:
            return await self._backend.events.cancel(
                self._scope, self._session, turn_id=turn_id, key=key
            )

        return turn_id, deliver

    async def request_interrupt(self) -> None:
        """Ask the session to stop without waiting for it.

        Confirmation recovery has no stream open, so it polls for the settle
        (`latest_idle_is_settled`) instead. A turn whose recovery interrupt
        was journaled by the earlier recovery holds a send receipt, which
        fails `CancelReceipt` validation, so that turn fails recovery once.
        """
        _, deliver = self._cancel()
        try:
            receipt = await _native_error_edge(
                deliver(str(uuid4()))
                if self._persistence is None
                else self._persistence.mutate(
                    self._session,
                    "recovery-interrupt",
                    [{"type": "user.interrupt"}],
                    deliver,
                    CancelReceipt,
                    lambda receipt: (
                        "outcome_unknown" if receipt.status == "outcome_unknown" else "accepted"
                    ),
                )
            )
        except UncertainSend as error:
            raise TurnConnectionLost(str(error)) from error
        if receipt.status == "outcome_unknown":
            raise TurnConnectionLost("the recovery interrupt was not acknowledged")

    async def latest_idle_is_settled(self) -> bool:
        """Whether the latest idle exists and is not a `requires_action` pause.

        A session stuck on confirmations already reads idle, so its status
        cannot prove the interrupt was taken; no idle at all proves nothing.
        """
        tools = self._backend.extension(
            SessionTools, namespace="anthropic.session_tools", version=1
        )
        page = await _native_error_edge(
            tools.list_events(
                self._scope,
                self._session,
                EventQuery(types=["session.status_idle"], order="desc", limit=1),
            )
        )
        if not page.data:
            return False
        stop_reason = page.data[0].native.get("stop_reason")
        return not (isinstance(stop_reason, dict) and stop_reason.get("type") == "requires_action")

    async def interrupt(self, *, timeout_s: float) -> StopObservation:
        turn_id, deliver = self._cancel()

        async def request_cancel() -> CancelReceipt:
            receipt = await _native_error_edge(
                deliver(str(uuid4()))
                if self._persistence is None
                else self._persistence.mutate(
                    self._session,
                    "cancel",
                    {"turn_id": turn_id},
                    deliver,
                    CancelReceipt,
                    lambda receipt: (
                        "outcome_unknown" if receipt.status == "outcome_unknown" else "accepted"
                    ),
                )
            )
            if receipt.session != self._session:
                raise ProviderError(
                    "upstream", retryable=False, native_code="foreign_cancel_receipt"
                )
            return receipt

        try:
            # Only the native Anthropic adapter needs main's pre-POST SSE
            # subscription. Class lookup avoids inventing a capability on mocks.
            subscribed = getattr(type(self._backend.events), "wait_stopped_before_cancel", None)
            if self._session.provider == "anthropic" and callable(subscribed):
                deadline = datetime.now(UTC) + timedelta(seconds=timeout_s)
                receipt, stopped = await _native_error_edge(
                    cast(_SubscribedCancel, self._backend.events).wait_stopped_before_cancel(
                        self._scope, self._session, cancel=request_cancel, deadline=deadline
                    )
                )
            else:
                receipt = await request_cancel()
                deadline = datetime.now(UTC) + timedelta(seconds=timeout_s)
                stopped = await _native_error_edge(
                    self._backend.events.wait_stopped(
                        self._scope,
                        receipt,
                        deadline=deadline,
                    )
                )
        except UncertainSend as error:
            raise TurnConnectionLost(str(error)) from error
        except TimeoutError as error:
            raise TurnError(
                kind="interrupt_timeout",
                message=f"MA did not acknowledge interrupt within {timeout_s}s",
            ) from error
        if stopped.receipt_operation_id != receipt.operation_id:
            raise ProviderError("upstream", retryable=False, native_code="foreign_stop_observation")
        if not stopped.stopped:
            raise TurnError(
                kind="interrupt_timeout",
                message=(
                    f"MA did not acknowledge interrupt within {timeout_s}s"
                    if datetime.now(UTC) >= deadline
                    else f"MA SSE stream closed without terminal idle (timeout {timeout_s}s)"
                ),
            )
        if self._persistence is not None:
            await self._persistence.stopped(receipt.operation_id, self._session)
        return stopped


def default_mux_turn_io(
    client: anthropic.AsyncAnthropic,
    scope: Scope,
    session_id: str,
    *,
    read_timeout_s: float,
    persistence: TurnPersistence | None = None,
) -> MuxTurnIO:
    """Compose ports around the existing client and its authorized session.

    Sessions are registered in the composable factory. No lifecycle
    implementation, credential lookup or provider I/O belongs here.
    """
    bound = turn_backend(
        TurnBackendRequest(
            "anthropic.managed_agents",
            client,
            scope,
            session_id,
            read_timeout_s,
            on_stop_event=persistence.record if persistence is not None else None,
        )
    )
    return MuxTurnIO(bound.backend, scope, bound.session, persistence=persistence)


def _anthropic_turn_codec(request: TurnCodecRequest) -> TurnIO:
    return MuxTurnIO(
        request.backend, request.scope, request.session, persistence=request.persistence
    )


def turn_io(
    client: anthropic.AsyncAnthropic,
    session_id: str,
    *,
    backend: ManagedAgents | None = None,
    scope: Scope | None = None,
    session_ref: ResourceRef | None = None,
    read_timeout_s: float = 120.0,
    profile: str | None = None,
    backend_request: TurnBackendRequest | None = None,
    persistence: TurnPersistence | None = None,
    provider_actions: ProviderActionApproval | None = None,
) -> TurnIO:
    """Bind every turn helper to the same authorized session as its driver."""
    if profile is None and backend_request is not None:
        profile = backend_request.profile
    if scope is None:
        raise ScopeViolation(session_id, "mux turns require the caller's authorized scope")
    selected_profile = profile or (
        backend.capabilities().profile_id if backend is not None else "anthropic.managed_agents"
    )
    if selected_profile == "anthropic.managed_agents" and (
        scope.is_platform
        or scope.is_legacy_host_authorized
        or not scope.tenant_id.strip()
        or not scope.account_id.strip()
    ):
        # Every caller passes an admitted tenant and account; a host-wide scope
        # would skip the session ownership check below.
        raise ScopeViolation(session_id, "a turn requires a real tenant and account scope")
    hosted = hosted_backend(selected_profile)
    codec = (
        _anthropic_turn_codec
        if selected_profile == "anthropic.managed_agents"
        else hosted.codec
        if hosted is not None
        else None
    )
    if codec is None:
        raise UnsupportedCapability(("host_turn_codec",), selected_profile)
    if backend_request is not None and (
        backend_request.profile != selected_profile
        or backend_request.scope != scope
        or backend_request.session_id != session_id
        or backend_request.client is not client
        or backend_request.read_timeout_s != read_timeout_s
        or (
            backend_request.config is not None
            and (
                backend_request.config.profile != selected_profile
                or backend_request.config.channel.tenant_id != scope.tenant_id
            )
        )
    ):
        raise ScopeViolation(session_id, "backend request differs from this turn")
    if backend is None:
        request = backend_request or TurnBackendRequest(
            selected_profile, client, scope, session_id, read_timeout_s, session=session_ref
        )
        if persistence is not None:
            request = replace(request, on_stop_event=persistence.record)
        bound = turn_backend(request)
        backend, session_ref = bound.backend, bound.session
    if session_ref is None or session_ref.id != session_id:
        raise ScopeViolation(session_id, "an injected backend requires the bound session ref")
    if backend_request is not None and (
        backend_request.session is not None and backend_request.session != session_ref
    ):
        raise ScopeViolation(session_id, "codec differs from the authorized native binding")
    capabilities = backend.capabilities()
    if capabilities.profile_id != selected_profile or (
        session_ref.kind != "session"
        or session_ref.provider != capabilities.provider
        or (
            not (scope.is_platform or scope.is_legacy_host_authorized)
            and (
                session_ref.tenant_id != scope.tenant_id
                or session_ref.account_id != scope.account_id
            )
        )
    ):
        raise ScopeViolation(session_id, "turn codec differs from the admitted profile or session")
    return codec(
        TurnCodecRequest(
            backend,
            scope,
            session_ref,
            read_timeout_s,
            backend_request.config if backend_request is not None else None,
            backend_request.runtime if backend_request is not None else None,
            persistence,
            provider_actions.bind(scope, session_ref) if provider_actions is not None else None,
        )
    )
