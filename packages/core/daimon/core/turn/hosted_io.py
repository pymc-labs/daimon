"""Scoped OpenAI and self-hosted turn transport, registered by native host preparation.

Only neutral ports cross this boundary. Display DTOs retain the real neutral
event, and token observations are fetched separately without SDK meter spans.
The injected persistence edge owns leases, claims and durable receipt replay.
`HostedTurnIO` holds the shared flow; each subclass supplies how it pages
history, takes its baseline, resolves approvals and observes a stop.
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import math
from collections import deque
from collections.abc import AsyncIterator, Awaitable, Callable, Generator, Sequence
from contextlib import contextmanager
from datetime import UTC, datetime, timedelta
from functools import partial
from typing import ClassVar, Protocol, cast, runtime_checkable

import structlog
from anthropic.types.beta.sessions import (
    BetaManagedAgentsAgentMCPToolUseEvent,
    BetaManagedAgentsAgentToolUseEvent,
    BetaManagedAgentsEventParams,
    BetaManagedAgentsSessionEvent,
)
from daimon.core.channel_backend import backend_refusal_causes
from daimon.core.errors import TurnError
from daimon.core.ma import REPLAY_TIMEOUT_S
from daimon.core.media.video import MediaBlockParam
from daimon.core.turn import openai_state, selfhosted_state, steering
from daimon.core.turn.ceiling import ceiling_error
from daimon.core.turn.errors import HARNESS_BUSY, HARNESS_UNREACHABLE
from daimon.core.turn.host_spend_cap import SpendGuard
from daimon.core.turn.hosted_codec import (
    OPENAI,
    SELFHOSTED,
    DisplayEvent,
    HostedCodec,
    display_batch,
)
from daimon.core.turn.io import TurnConnectionLost, TurnEvent, TurnStream
from daimon.core.turn.persistence import UncertainSend
from daimon.core.turn.posture import approved_on_card
from mux.contracts.actions import InputEvent, UserMessage, UserToolConfirmation, UserToolResult
from mux.contracts.events import (
    Event,
    ImagePart,
    NativePart,
    NativeProvenance,
    RequiredAction,
    RequiresActionPayload,
    StatusRunningPayload,
    TextPart,
    TurnEndedPayload,
    UserMessagePayload,
    VideoPart,
)
from mux.contracts.ids import PageRequest, ResourceRef, Scope
from mux.contracts.ports import ManagedAgents
from mux.contracts.receipts import CancelReceipt, OperationStatus, SendReceipt, StopObservation
from mux.contracts.resources import ProjectionSnapshot
from mux.contracts.usage import UsageObservation
from mux.drivers.openai import SCHEMA_DATE, OpenAIUsage
from mux.drivers.selfhosted import FILE_NAMESPACE, SelfHostedUsage, steer_input_id
from mux.drivers.selfhosted.wire import (
    CLEANUP_EXHAUSTED,
    DAIMON_UNREACHABLE,
    MODEL_FORBIDDEN,
    MODEL_INCOMPLETE,
    MODEL_KEY_REFUSED,
    MODEL_NO_CREDIT,
    MODEL_OVERLOADED,
    MODEL_RATE_LIMITED,
    POOL_FULL,
    SANDBOX_LOST,
    THREAD_TOO_LONG,
)
from mux.errors import ProviderError, ScopeViolation, UnsupportedCapability
from mux.state.lease import StaleFence
from pydantic import BaseModel, JsonValue, TypeAdapter

log = structlog.get_logger(__name__)


@runtime_checkable
class SteerKeyLookup(Protocol):
    def steer_key(self, session: ResourceRef, input_id: str) -> str | None: ...


_INPUTS = TypeAdapter(list[dict[str, JsonValue]])
# The OpenAI journal keeps 100,000 events (`openai_state`); a page is the largest allowed.
_HISTORY_PAGE = 1000
_PAGE_BOUND = 100
#: How long a decided approval waits for a place in a full pool: other replies end within it.
_ROOM_WAIT_S = 600.0
_ROOM_POLL_S = 3.0
#: How long after each lost answer the harness is sent the same input again.
_RESEND_AFTER_S = (0.5, 1.0, 2.0, 4.0)
_BUFFER_BOUND = 1000


class HostedPersistence(Protocol):
    """Structural bridge to the journal and claimed-mutation context."""

    async def record(
        self, session: ResourceRef, event: Event, *, source_key: str | None = None
    ) -> None: ...
    async def stopped(self, key: str, session: ResourceRef) -> None: ...
    async def cancel_asked(self, session: ResourceRef) -> bool: ...
    async def gap(self, session: ResourceRef) -> None: ...
    async def mutate[T: BaseModel](
        self,
        session: ResourceRef,
        kind: str,
        request: JsonValue,
        call: Callable[[str], Awaitable[T]],
        response: type[T],
        status: Callable[[T], OperationStatus],
        /,
    ) -> T: ...


#: A failed self-hosted root's reasons a person is told of (`notices.selfhosted_copy`).
_TOLD_REASONS = frozenset(
    {
        CLEANUP_EXHAUSTED,
        SANDBOX_LOST,
        MODEL_RATE_LIMITED,
        MODEL_NO_CREDIT,
        MODEL_KEY_REFUSED,
        MODEL_FORBIDDEN,
        MODEL_OVERLOADED,
        THREAD_TOO_LONG,
        MODEL_INCOMPLETE,
        DAIMON_UNREACHABLE,
    }
)


def root_failed(native_reason: str | None) -> ProviderError:
    """The error for an errored root; a reason the person is told of keeps its code."""
    return ProviderError(
        "rate_limited"
        if native_reason == MODEL_RATE_LIMITED
        else "overloaded"
        if native_reason == MODEL_OVERLOADED
        else "upstream",
        retryable=False,
        native_code=native_reason if native_reason in _TOLD_REASONS else "host_root_failed",
    )


def _timeout(value: float) -> float:
    if not math.isfinite(value) or value <= 0:
        raise ValueError("turn timeout must be positive and finite")
    return value


async def _edge[T](work: Awaitable[T], codec: HostedCodec) -> T:
    try:
        return await work
    except UncertainSend:
        raise TurnConnectionLost(
            f"{codec.label} delivery was claimed; replay before continuing"
        ) from None
    except ProviderError as error:
        if error.category == "transient_network":
            raise TurnConnectionLost(
                f"{codec.label} connection lost; replay before continuing"
            ) from None
        raise


def _inputs(
    events: Sequence[BetaManagedAgentsEventParams], codec: HostedCodec, *, host_calls: bool
) -> tuple[InputEvent, ...]:
    profile, prefix = codec.profile, codec.tool_display_id("")
    result: list[InputEvent] = []
    for event in _INPUTS.validate_python(events):
        if event.get("type") == "user.message":
            raw = event.get("content")
            if not isinstance(raw, list) or not raw:
                raise UnsupportedCapability(("host_input_content",), profile)
            parts: list[TextPart | ImagePart | VideoPart | NativePart] = []
            for part in raw:
                if not isinstance(part, dict):
                    raise UnsupportedCapability(("host_input_content",), profile)
                if part.get("type") == "text":
                    parts.append(TextPart.model_validate(part))
                elif part.get("type") in ("image", "video"):
                    source = part.get("source")
                    if not isinstance(source, dict) or source.get("type") != "base64":
                        raise UnsupportedCapability(("host_input_image",), profile)
                    fields = {
                        "media_type": source.get("media_type"),
                        "data_base64": source.get("data"),
                    }
                    parts.append(
                        ImagePart.model_validate(fields)
                        if part.get("type") == "image"
                        else VideoPart.model_validate({**fields, "filename": part.get("filename")})
                    )
                elif part.get("type") == "file":
                    source = part.get("source")
                    if not isinstance(source, dict) or source.get("type") != "base64":
                        raise UnsupportedCapability(("host_input_file",), profile)
                    parts.append(
                        NativePart(
                            namespace=FILE_NAMESPACE,
                            version=1,
                            payload={
                                "media_type": source.get("media_type"),
                                "filename": part.get("filename"),
                                "data_base64": source.get("data"),
                            },
                        )
                    )
                else:
                    raise UnsupportedCapability(("host_input_content",), profile)
            result.append(UserMessage(content=tuple(parts)))
        elif event.get("type") == "user.tool_confirmation":
            identity = event.get("tool_use_id")
            if not isinstance(identity, str) or not identity.startswith(prefix):
                raise UnsupportedCapability(("host_origin_confirmation_identity",), profile)
            result.append(
                UserToolConfirmation.model_validate(
                    {
                        "action_id": identity.removeprefix(prefix),
                        "decision": event.get("result"),
                        "deny_message": event.get("deny_message"),
                    }
                )
            )
        elif event.get("type") == "user.custom_tool_result" and host_calls:
            # A host tool's result (`host_tools`), for the call it names.
            identity, content = event.get("custom_tool_use_id"), event.get("content")
            if not isinstance(identity, str) or not identity.startswith(prefix):
                raise UnsupportedCapability(("host_origin_confirmation_identity",), profile)
            if not isinstance(content, list):
                raise UnsupportedCapability(("host_input_content",), profile)
            result.append(
                UserToolResult(
                    action_id=identity.removeprefix(prefix),
                    content=tuple(TextPart.model_validate(part) for part in content),
                    is_error=event.get("is_error") is True,
                )
            )
        else:
            # The input schema accepts user messages, not system/developer
            # messages. Privileged framing must be bound by preparation instead.
            raise UnsupportedCapability(("host_turn_input",), profile)
    if not result or sum(isinstance(item, UserMessage) for item in result) > 1:
        raise UnsupportedCapability(("host_turn_input_batch",), profile)
    return tuple(result)


def _send_status(receipt: SendReceipt) -> OperationStatus:
    return "accepted" if receipt.status == "queued" else receipt.status


def _cancel_status(receipt: CancelReceipt) -> OperationStatus:
    if receipt.status == "already_stopped":
        return "processed"
    return "outcome_unknown" if receipt.status == "outcome_unknown" else "accepted"


class _HostedStream(AsyncIterator[TurnEvent]):
    def __init__(
        self,
        source: AsyncIterator[Event],
        owner: HostedTurnIO,
        initial: Sequence[TurnEvent] = (),
    ) -> None:
        self._source, self._owner = source, owner
        self._pending: deque[TurnEvent] = deque(initial)
        self._closed = False

    def __aiter__(self) -> _HostedStream:
        return self

    async def __anext__(self) -> TurnEvent:
        while not self._closed:
            if self._pending:
                return self._pending.popleft()
            try:
                event = await _edge(self._source.__anext__(), self._owner.codec)
            except StopAsyncIteration:
                ended = await self._owner.end_stream()
                await self.close()
                if not ended:
                    raise TurnConnectionLost(
                        f"{self._owner.codec.label} stream ended without a root outcome"
                    ) from None
                raise
            except BaseException:
                await self.close()
                raise
            try:
                self._pending.extend(await self._owner.accept_record(event))
            except BaseException:
                await self.close()
                raise
        raise StopAsyncIteration

    async def close(self) -> None:
        if not self._closed:
            self._closed = True
            self._pending.clear()
            close = getattr(self._source, "aclose", None)
            if callable(close):
                await cast(Callable[[], Awaitable[None]], close)()


class HostedTurnIO:
    """The turn transport both hosted backends share; subclasses fill the hooks."""

    codec: ClassVar[HostedCodec]
    #: Whether the turn answers host tools' calls (`host_tools`) on this session.
    host_calls: bool = False
    #: The driver asks for the session status whenever the stream yields nothing for
    #: this long; None never asks.
    idle_check_s: float | None = None
    #: Usage pages read, newest first, before the root turn counts as missing.
    _usage_pages: ClassVar[int]
    _usage_page_size: ClassVar[int]

    def __init__(
        self,
        backend: ManagedAgents,
        scope: Scope,
        session: ResourceRef,
        *,
        persistence: HostedPersistence,
        root_turn_id: str | None = None,
        spend_guard: SpendGuard | None = None,
    ) -> None:
        codec = self.codec
        if (
            backend.capabilities().profile_id not in codec.profiles
            or session.provider != codec.provider
            or session.kind != "session"
            or session.tenant_id != scope.tenant_id
            or session.account_id != scope.account_id
        ):
            raise ScopeViolation(session.id, f"foreign {codec.label} host binding")
        if root_turn_id == "":
            raise ValueError("empty root turn identity")
        self._backend, self._scope, self._session = backend, scope, session
        self._persistence = persistence
        self._spend_guard = spend_guard
        self._resuming = False
        self._root = root_turn_id
        self._prior_roots: set[str] | None = None
        self._input_started = root_turn_id is not None
        self._buffered: list[Event] = []
        self._displayed: dict[str, str] = {}
        self._terminal: str | None = None
        self._terminated = False
        #: Daimon asked this root to stop; an interrupted end nobody asked for failed. A stop
        #: asked before a restart is read back from the durable cancel (`cancel_asked`).
        self._stop_asked = False

    # -- hooks -----------------------------------------------------------------

    async def _history(self) -> list[Event]:
        raise NotImplementedError

    async def _take_baseline(self) -> None:
        """Set `_prior_roots` (and any resume state) on first use."""
        raise NotImplementedError

    def _display(self, event: Event) -> tuple[DisplayEvent, ...]:
        return display_batch(
            event, session_id=self._session.id, codec=self.codec, host_calls=self.host_calls
        )

    def _journal_source(self, event: Event) -> str:
        raise NotImplementedError

    def _root_error(self, native_reason: str | None) -> ProviderError | TurnError:
        return ProviderError("upstream", retryable=False, native_code="host_root_failed")

    async def _after_record(self, event: Event) -> None:
        """Runs after an event's frames are built, before they are shown: cancels the
        root once its priced usage passes the reply's spend limit (host-side cap)."""
        guard = self._spend_guard
        if (
            guard is None
            or self._root is None
            or self._terminal is not None
            or event.turn_id != self._root
            or event.type == "session.turn_ended"
        ):
            return
        try:
            over = await guard.exceeded(self.replay_usage)
        except (ProviderError, TurnConnectionLost, TimeoutError) as error:
            over = guard.unread(error)
        if over:
            await guard.stop(self.interrupt)

    async def _stop_event(self, receipt: CancelReceipt, observed: StopObservation) -> Event:
        raise NotImplementedError

    # -- shared flow -----------------------------------------------------------

    def _edge[T](self, work: Awaitable[T]) -> Awaitable[T]:
        return _edge(work, self.codec)

    def _validate(self, event: Event) -> None:
        if event.session_id != self._session.id or event.native.provider != self.codec.provider:
            raise ScopeViolation(self._session.id, f"foreign {self.codec.label} host event")

    async def _paged_history(
        self, cursor: str | None, *, bound: int | None, limit: int
    ) -> list[Event]:
        values: list[Event] = []
        seen: set[str] = set() if cursor is None else {cursor}
        pages = 0
        while bound is None or pages < bound:
            pages += 1
            page = await self._edge(
                self._backend.events.list(
                    self._scope,
                    self._session,
                    page=PageRequest(cursor=cursor, order="asc", limit=limit),
                )
            )
            for event in page.data:
                self._validate(event)
            values.extend(page.data)
            if not page.has_more:
                return values
            cursor = page.next_cursor
            if not cursor or cursor in seen:
                raise ProviderError("upstream", retryable=False, native_code="host_history_cursor")
            seen.add(cursor)
        raise ProviderError("upstream", retryable=False, native_code="host_history_bound")

    async def _baseline(self) -> None:
        if self._prior_roots is None:
            await self._take_baseline()
            if self._root is not None and self._prior_roots is not None:
                self._prior_roots.discard(self._root)

    def _remember(self, event: Event) -> None:
        if (
            self._root is not None
            or event.thread_id is not None
            or not self._input_started
            or event.authority not in ("record", "reconciled")
        ):
            return
        payload = event.typed_payload()
        if isinstance(payload, StatusRunningPayload | TurnEndedPayload):
            if event.turn_id != payload.root_turn_id:
                raise ValueError("root payload disagrees with event identity")
            if event.turn_id not in (self._prior_roots or ()):
                self._root = event.turn_id

    def _shown(self, event: Event) -> Event | None:
        """``event`` as the reply shows it; None for another thread's work."""
        return event if event.thread_id is None else None

    def _frames(self, event: Event) -> list[TurnEvent]:
        shown = self._shown(event)
        if shown is None or (
            event.turn_id != self._root and event.type != "session.status_terminated"
        ):
            return []
        if event.type == "session.turn_ended":
            payload = TurnEndedPayload.model_validate(event.payload)
            self._check_terminal(event)
            self._terminal = payload.outcome
            if self._failed(payload.outcome):
                # accept_record durably journals this root before display.
                # An SDK retries_exhausted idle is not a foreign failure.
                raise self._root_error(payload.native_reason)
        frames: list[TurnEvent] = []
        if event.type == "session.status_terminated":
            self._terminated = True
        for display in self._display(shown):
            encoded = display.model_dump_json(exclude={"processed_at"})
            if self._displayed.get(display.id) != encoded:
                self._displayed[display.id] = encoded
                frames.append(TurnEvent(display, event))
        return frames

    def _failed(self, outcome: str) -> bool:
        """An errored root, or one interrupted that Daimon never asked to stop (its host
        restarted): the reply fails with the usual notice, never reads as finished or Stopped."""
        return outcome == "errored" or (outcome == "interrupted" and not self._stop_asked)

    async def end_stream(self) -> bool:
        if self._terminal is not None or self._terminated:
            return True
        await self._persistence.gap(self._session)
        return False

    def _check_terminal(self, event: Event) -> None:
        if (
            event.type == "session.turn_ended"
            and event.turn_id == self._root
            and event.authority in ("record", "reconciled")
            and event.thread_id is None
        ):
            payload = TurnEndedPayload.model_validate(event.payload)
            if self._terminal is not None and self._terminal != payload.outcome:
                raise ProviderError(
                    "upstream", retryable=False, native_code="conflicting_root_outcome"
                )

    async def accept_record(self, event: Event) -> list[TurnEvent]:
        self._validate(event)
        if event.authority == "preview":
            return []
        self._check_terminal(event)
        event = await self._record_event(event)
        self._remember(event)
        if self._root is None and event.type != "session.status_terminated":
            if len(self._buffered) >= _BUFFER_BOUND:
                raise ProviderError(
                    "upstream", retryable=False, native_code="host_root_buffer_bound"
                )
            self._buffered.append(event)
            return []
        pending, self._buffered = self._buffered, []
        frames = [frame for value in (*pending, event) for frame in self._frames(value)]
        await self._after_record(event)
        return frames

    async def _record_event(self, event: Event) -> Event:
        """Journal one native event, whether it came from the stream or replay."""
        await self._persistence.record(self._session, event, source_key=self._journal_source(event))
        return event

    async def _resolve_inputs(
        self, events: Sequence[BetaManagedAgentsEventParams], inputs: tuple[InputEvent, ...]
    ) -> tuple[InputEvent, ...] | None:
        """The inputs to deliver; None once they were delivered one by one."""
        return inputs

    def _expected_turn(self, new_turn: bool) -> str | None:
        return None

    def _sent_root(self, receipt: SendReceipt) -> None:
        """A provider may identify its root in the saved send receipt."""

    async def _deliver(
        self, inputs: tuple[InputEvent, ...], key: str, expected: str | None
    ) -> SendReceipt:
        if expected is None:
            return await self._backend.events.send(self._scope, self._session, inputs, key=key)
        return await self._backend.events.send(
            self._scope, self._session, inputs, key=key, expected_turn=expected
        )

    async def send(self, events: Sequence[BetaManagedAgentsEventParams]) -> None:
        inputs = _inputs(events, self.codec, host_calls=self.host_calls)
        resolved = await self._resolve_inputs(events, inputs)
        if resolved is None:
            return
        inputs = resolved
        new_turn = any(isinstance(item, UserMessage) for item in inputs)
        if new_turn and self._input_started and not self._resuming:
            raise UnsupportedCapability(("host_one_root_per_turn",), self.codec.profile)
        async with asyncio.timeout(REPLAY_TIMEOUT_S):
            # The configured driver rechecks the admitted model and pinned
            # revisions on the native session before every input.
            current = await self._edge(self._backend.sessions.retrieve(self._scope, self._session))
            if current.ref != self._session:
                raise ScopeViolation(self._session.id, f"foreign {self.codec.label} input session")
            await self._baseline()
        if new_turn:
            self._input_started = True
            self._resuming = False
        actions = [
            item.action_id
            for item in inputs
            if isinstance(item, UserToolConfirmation | UserToolResult)
        ]
        kind = (
            "send"
            if not actions
            else "origin:"
            + hashlib.sha256(
                json.dumps(sorted(actions), separators=(",", ":")).encode()
            ).hexdigest()[:32]
        )
        expected = self._expected_turn(new_turn)

        receipt = await self._edge(
            self._persistence.mutate(
                self._session,
                kind,
                {"events": [item.model_dump(mode="json") for item in inputs]},
                lambda key: self._deliver(inputs, key, expected),
                SendReceipt,
                _send_status,
            )
        )
        if receipt.status == "outcome_unknown":
            raise TurnConnectionLost(
                f"{self.codec.label} input outcome unknown; replay without resending"
            )
        if receipt.status not in ("queued", "processed"):
            raise ProviderError("upstream", retryable=False, native_code="host_send_rejected")
        if new_turn:
            self._sent_root(receipt)

    async def status(self) -> str:
        session = await self._edge(self._backend.sessions.retrieve(self._scope, self._session))
        if session.ref != self._session:
            raise ScopeViolation(self._session.id, f"foreign {self.codec.label} status")
        return {"provisioning": "rescheduling", "requires_action": "idle"}.get(
            session.state, session.state
        )

    async def _open_source(self) -> AsyncIterator[Event]:
        return await self._edge(self._backend.events.open_stream(self._scope, self._session))

    async def _initial_frames(self) -> list[TurnEvent]:
        return []

    async def open_stream(self, *, read_timeout_s: float) -> TurnStream:
        async with asyncio.timeout(_timeout(read_timeout_s)):
            await self._baseline()
            source = await self._open_source()
        return _HostedStream(source, self, await self._initial_frames())

    def _observe_replay(self, snapshot: ProjectionSnapshot) -> None:
        """Observe the reconciled state after identifying this invocation's root."""

    async def replay(
        self, *, timeout_s: float = REPLAY_TIMEOUT_S
    ) -> list[BetaManagedAgentsSessionEvent]:
        async with asyncio.timeout(_timeout(timeout_s)):
            await self._baseline()
            snapshot = await self._edge(self._backend.events.reconcile(self._scope, self._session))
            if snapshot.session != self._session:
                raise ScopeViolation(self._session.id, f"foreign {self.codec.label} recovery")
            values = await self._history()
            candidates = {
                value.turn_id
                for value in values
                if value.thread_id is None
                and value.turn_id is not None
                and value.turn_id not in (self._prior_roots or ())
                and value.type in ("session.status_running", "session.turn_ended")
            }
            if self._root is None and self._input_started:
                if len(candidates) > 1:
                    raise ProviderError(
                        "upstream", retryable=False, native_code="ambiguous_host_root"
                    )
                if candidates:
                    self._root = next(iter(candidates))
            self._observe_replay(snapshot)
            # Commit native order; reorder only display records. Saved turn
            # pages precede saved item pages, including their own terminal.
            outcomes = {
                TurnEndedPayload.model_validate(value.payload).outcome
                for value in values
                if value.type == "session.turn_ended"
                and value.turn_id == self._root
                and value.thread_id is None
                and value.authority in ("record", "reconciled")
            }
            if len(outcomes) > 1:
                raise ProviderError(
                    "upstream", retryable=False, native_code="conflicting_root_outcome"
                )
            for value in values:
                self._check_terminal(value)
            values = [await self._record_event(value) for value in values]
            current = [
                value
                for value in values
                if value.turn_id == self._root
                and self._root is not None
                or value.type == "session.status_terminated"
            ]
            current.sort(
                key=lambda value: value.type in ("session.turn_ended", "session.status_terminated")
            )
            # The completed recovery snapshot has already been journaled.
            if "interrupted" in outcomes and not self._stop_asked:
                self._stop_asked = await self._persistence.cancel_asked(self._session)
            # Replay DTOs alone cannot carry a foreign terminal outcome into
            # the legacy finalizer. Use its existing explicit failure/interrupt
            # paths; neither retries delivery or sends another cancel.
            if any(self._failed(outcome) for outcome in outcomes):
                raise self._root_error(
                    next(
                        (
                            TurnEndedPayload.model_validate(value.payload).native_reason
                            for value in current
                            if value.type == "session.turn_ended"
                            and value.authority in ("record", "reconciled")
                            and value.thread_id is None
                        ),
                        None,
                    )
                )
            if "interrupted" in outcomes:
                from daimon.core.turn.driver import InterruptedDuringRecovery

                raise InterruptedDuringRecovery(phase="replay")
            result: list[BetaManagedAgentsSessionEvent] = []
            for value in current:
                shown = self._shown(value)
                if value.authority not in ("record", "reconciled") or shown is None:
                    continue
                if value.type == "session.turn_ended":
                    payload = TurnEndedPayload.model_validate(value.payload)
                    if self._terminal is not None and self._terminal != payload.outcome:
                        raise ProviderError(
                            "upstream", retryable=False, native_code="conflicting_root_outcome"
                        )
                    self._terminal = payload.outcome
                result.extend(self._display(shown))
            return result

    async def replay_usage(self, *, timeout_s: float = 8.0) -> tuple[UsageObservation, ...]:
        if self._root is None:
            return ()
        async with asyncio.timeout(_timeout(timeout_s)):
            values: list[UsageObservation] = []
            if isinstance(self._backend.usage, OpenAIUsage | SelfHostedUsage):
                # A listing reads every ended turn's items for its searches, and any
                # failed read can end a reconnect; read only the root turn.
                values.extend(
                    await self._edge(
                        self._backend.usage.reconcile_turn(self._scope, self._session, self._root)
                    )
                )
                if any(value.session != self._session for value in values):
                    raise ScopeViolation(self._session.id, f"foreign {self.codec.label} usage")
                return tuple(values)
            cursor: str | None = None
            seen: set[str] = set()
            # Newest first: a poll costs a few pages however long the thread is.
            for _ in range(self._usage_pages):
                page = await self._edge(
                    self._backend.usage.list(
                        self._scope,
                        self._session,
                        page=PageRequest(cursor=cursor, order="desc", limit=self._usage_page_size),
                    )
                )
                for observation in page.data:
                    if observation.session != self._session:
                        raise ScopeViolation(self._session.id, f"foreign {self.codec.label} usage")
                    if observation.turn_id == self._root and observation.thread_id is None:
                        values.append(observation)
                if self._usage_found(values) or not page.has_more:
                    return tuple(values)
                cursor = page.next_cursor
                if not cursor or cursor in seen:
                    raise ProviderError(
                        "upstream", retryable=False, native_code="host_usage_cursor"
                    )
                seen.add(cursor)
            raise ProviderError("upstream", retryable=False, native_code="host_usage_bound")

    def _usage_found(self, values: list[UsageObservation]) -> bool:
        """Whether the newest-first usage walk may stop early."""
        return False

    async def _cancel(self, turn: str, key: str) -> CancelReceipt:
        return await self._backend.events.cancel(self._scope, self._session, turn_id=turn, key=key)

    async def interrupt(self, *, timeout_s: float) -> StopObservation:
        self._stop_asked = True
        deadline = datetime.now(UTC) + timedelta(seconds=_timeout(timeout_s))
        label = self.codec.label
        try:
            async with asyncio.timeout(timeout_s):
                if self._root is None:
                    session = await self._edge(
                        self._backend.sessions.retrieve(self._scope, self._session)
                    )
                    if session.ref != self._session:
                        raise ScopeViolation(self._session.id, f"foreign {label} interrupt target")
                    root = session.active_root_turn
                    if root is None or root in (self._prior_roots or ()) or not self._input_started:
                        raise UnsupportedCapability(
                            ("host_cancel_root_identity",), self.codec.profile
                        )
                    self._root = root

                receipt = await self._edge(
                    self._persistence.mutate(
                        self._session,
                        "cancel",
                        {"turn_id": self._root},
                        lambda key: self._cancel(self._root or "", key),
                        CancelReceipt,
                        _cancel_status,
                    )
                )
                if receipt.session != self._session or receipt.turn_id != self._root:
                    raise ScopeViolation(self._session.id, f"foreign {label} cancellation receipt")
                while True:
                    observed = await self._edge(
                        self._backend.events.wait_stopped(self._scope, receipt, deadline=deadline)
                    )
                    if observed.receipt_operation_id != receipt.operation_id:
                        raise ProviderError(
                            "upstream", retryable=False, native_code="foreign_stop_observation"
                        )
                    if observed.stopped:
                        if observed.outcome is None:
                            raise ProviderError(
                                "upstream", retryable=False, native_code="missing_stop_outcome"
                            )
                        stopped = await self._stop_event(receipt, observed)
                        self._check_terminal(stopped)
                        await self._persistence.record(
                            self._session, stopped, source_key=self._journal_source(stopped)
                        )
                        await self._persistence.stopped(receipt.operation_id, self._session)
                        self._terminal = observed.outcome
                        return observed
                    await asyncio.sleep(
                        min(0.1, max(0, (deadline - datetime.now(UTC)).total_seconds()))
                    )
        except TimeoutError:
            raise TurnError(
                kind="interrupt_timeout",
                message=f"{label} root stop was not observed within the deadline",
            ) from None

    async def archive(self) -> None:
        # The provider has no archive primitive. Preserve that typed refusal;
        # retiring a host binding must never silently hard-delete its session.
        raise UnsupportedCapability(("session_archive",), self.codec.profile)


OpenAIBaselineLoader = Callable[
    [ResourceRef, tuple[str, ...]], Awaitable[tuple[tuple[str, ...], bool]]
]


class OpenAITurnIO(HostedTurnIO):
    codec = OPENAI
    #: OpenAI's event stream replays nothing: a turn that ended before it connected,
    #: or between a reconcile and it, is never reported there, and keep-alive frames
    #: hide the silence (probe 2026-10-23). The driver asks for the session status
    #: whenever the stream yields nothing for this long (J4 acb5cd66).
    idle_check_s: float | None = 15.0
    # 500 turns, ten at a time, stopping at the root's one observation.
    _usage_pages, _usage_page_size = 50, 10

    def __init__(
        self,
        backend: ManagedAgents,
        scope: Scope,
        session: ResourceRef,
        *,
        persistence: HostedPersistence,
        root_turn_id: str | None = None,
        baseline_loader: OpenAIBaselineLoader | None = None,
        spend_guard: SpendGuard | None = None,
        connect: Callable[[str], Awaitable[None]] | None = None,
    ) -> None:
        super().__init__(
            backend,
            scope,
            session,
            persistence=persistence,
            root_turn_id=root_turn_id,
            spend_guard=spend_guard,
        )
        self._baseline_loader = baseline_loader
        self._awaiting_action = False
        # An eval session's: its executor starts when the session asks for it, and the
        # turn answers its function calls.
        self._connect = connect
        self.host_calls = connect is not None

    async def abandon_native(self, *, timeout_s: float = 5.0) -> None:
        """Stop an unanswered root before releasing its admitted turn lease."""
        if (
            not self._awaiting_action
            or self._root is None
            or self._terminal is not None
            or self._terminated
            or self._stop_asked
        ):
            return
        try:
            async with asyncio.timeout(timeout_s):
                current = await self._edge(
                    self._backend.sessions.retrieve(self._scope, self._session)
                )
                if (
                    current.ref == self._session
                    and current.state == "requires_action"
                    and current.active_root_turn == self._root
                    and self._has_unanswered_actions(current.required_actions)
                ):
                    await self.interrupt(timeout_s=timeout_s)
        except (
            ProviderError,
            ScopeViolation,
            TimeoutError,
            TurnConnectionLost,
            TurnError,
            UnsupportedCapability,
        ) as error:
            log.warning(
                "turn.openai_pause_stop_unconfirmed",
                session_id=self._session.id,
                causes=backend_refusal_causes(error),
            )

    async def _connect_pending(self, actions: Sequence[RequiredAction]) -> bool:
        """Start the executor each environment connection asks for; whether any did."""
        asks = [a.id for a in actions if a.kind == "environment_connection"]
        if asks and self._connect is not None:
            for environment_id in asks:
                await self._connect(environment_id)
            return True
        return False

    async def accept_record(self, event: Event) -> list[TurnEvent]:
        frames = await super().accept_record(event)
        payload = event.typed_payload()
        if isinstance(payload, RequiresActionPayload):
            await self._connect_pending(payload.actions)
        return frames

    def _has_unanswered_actions(self, actions: Sequence[RequiredAction]) -> bool:
        return any(
            action.payload.get("turn_id") in (None, self._root)
            and (action.kind != "environment_connection" or self._connect is None)
            for action in actions
        )

    def _observe_replay(self, snapshot: ProjectionSnapshot) -> None:
        self._awaiting_action = (
            self._root is not None
            and snapshot.active_root_turn == self._root
            and snapshot.state == "requires_action"
            and self._has_unanswered_actions(snapshot.required_actions)
        )

    async def send(self, events: Sequence[BetaManagedAgentsEventParams]) -> None:
        await super().send(events)
        if any(
            event["type"] in ("user.tool_confirmation", "user.custom_tool_result")
            for event in events
        ):
            self._awaiting_action = False

    def _frames(self, event: Event) -> list[TurnEvent]:
        if (
            event.type == "session.requires_action"
            and event.turn_id == self._root
            and event.thread_id is None
        ):
            payload = RequiresActionPayload.model_validate(event.payload)
            self._awaiting_action = self._has_unanswered_actions(payload.actions)
        return super()._frames(event)

    def _display(self, event: Event) -> tuple[DisplayEvent, ...]:
        if event.type == "session.requires_action" and self._connect is not None:
            payload = RequiresActionPayload.model_validate(event.payload)
            # A connection request is the executor's to answer, not a pause to show.
            kept = tuple(a for a in payload.actions if a.kind != "environment_connection")
            if not kept:
                return ()
            event = event.model_copy(
                update={"payload": RequiresActionPayload(actions=kept).model_dump(mode="json")}
            )
        return super()._display(event)

    async def status(self) -> str:
        if self._connect is not None:
            # A session waiting on its executor is still running once that starts.
            current = await self._edge(self._backend.sessions.retrieve(self._scope, self._session))
            if await self._connect_pending(current.required_actions):
                return "running"
        return await super().status()

    async def retained_usage(self) -> tuple[UsageObservation, ...]:
        if self._root is None or not isinstance(self._backend.usage, OpenAIUsage):
            return ()
        return await self._backend.usage.retained_turn(self._scope, self._session, self._root)

    async def _history(self) -> list[Event]:
        return await self._paged_history(None, bound=_PAGE_BOUND, limit=_HISTORY_PAGE)

    async def _take_baseline(self) -> None:
        values = await self._history()
        self._prior_roots = {e.turn_id for e in values if e.turn_id is not None}
        if self._baseline_loader is not None:
            roots, resumed = await self._baseline_loader(
                self._session, tuple(sorted(self._prior_roots))
            )
            self._prior_roots = set(roots)
            self._resuming = resumed
            self._input_started = self._input_started or resumed

    def _journal_source(self, event: Event) -> str:
        return openai_state.journal_source(event)

    def _usage_found(self, values: list[UsageObservation]) -> bool:
        return bool(values)

    async def _stop_event(self, receipt: CancelReceipt, observed: StopObservation) -> Event:
        return Event(
            id="openai:stop:" + receipt.operation_id,
            session_id=self._session.id,
            sequence=0,
            type="session.turn_ended",
            turn_id=receipt.turn_id,
            observed_at=observed.observed_at,
            authority="record",
            payload=TurnEndedPayload(
                root_turn_id=receipt.turn_id,
                outcome=observed.outcome or "interrupted",
                native_reason="observed_stop",
            ).model_dump(mode="json"),
            native=NativeProvenance(
                provider="openai", api_revision=SCHEMA_DATE, event_type="turn_stop_observation"
            ),
        )


SelfHostedBaselineLoader = Callable[
    [ResourceRef, tuple[str, ...], int], Awaitable[tuple[tuple[str, ...], bool, int]]
]


class SelfHostedTurnIO(HostedTurnIO):
    codec = SELFHOSTED
    _usage_pages, _usage_page_size = 5, 100
    _root: str | None

    def _sent_root(self, receipt: SendReceipt) -> None:
        # A resumed send can return its saved receipt before the event stream
        # reveals the root. Recovery offers open immediately after this call.
        if self._root is None and receipt.turn_id is not None:
            self._root = receipt.turn_id

    def __init__(
        self,
        backend: ManagedAgents,
        scope: Scope,
        session: ResourceRef,
        *,
        persistence: HostedPersistence,
        root_turn_id: str | None = None,
        history_cursor: Callable[[ResourceRef], Awaitable[int]] | None = None,
        explicit_ask: Callable[[str], bool] | None = None,
        notice_loader: Callable[[ResourceRef], Awaitable[Event | None]] | None = None,
        baseline_loader: SelfHostedBaselineLoader | None = None,
        spend_guard: SpendGuard | None = None,
        message_key: str | None = None,
        steer_text: Callable[[ResourceRef, str], Awaitable[tuple[str, str] | None]] | None = None,
    ) -> None:
        super().__init__(
            backend,
            scope,
            session,
            persistence=persistence,
            root_turn_id=root_turn_id,
            spend_guard=spend_guard,
        )
        #: The turn's durable key, which names the person's message in the record.
        self._message_key = message_key
        self._steer_text = steer_text
        self._baseline_loader = baseline_loader
        self._notice_loader = notice_loader
        self._history_cursor = history_cursor
        self._explicit_ask = explicit_ask
        self._action_ids: dict[str, str] = {}
        #: A worker's approval as the reply shows it, to its thread and own call id.
        self._worker_calls: dict[str, tuple[str, str]] = {}
        self._after = 0
        #: Steered messages journaled; the fallback does not write them again.
        self._steers_recorded: set[str] = set()
        self._steer_messages: dict[str, UserMessage] = {}
        self._steer_record_lock = asyncio.Lock()
        if (reply := steering.current.get()) is not None and reply.session == session.id:
            reply.recorded = self._recorded_taken

    async def _record_event(self, event: Event) -> Event:
        """Bind the harness's taken-input event to the offered message before journaling."""
        if (
            event.type != "user.message"
            or event.turn_id != self._root
            or event.thread_id is not None
            or event.authority not in ("record", "reconciled")
        ):
            return await super()._record_event(event)
        payload = UserMessagePayload.model_validate(event.payload)
        if payload.mode != "steer":
            return await super()._record_event(event)
        key = self._taken_key(event, payload)
        if key is None:
            return await super()._record_event(event)
        async with self._steer_record_lock:
            message = self._steer_messages.get(key)
            text = (
                tuple(part for part in message.content if isinstance(part, TextPart))
                if message is not None
                else ()
            )
            if (
                not text
                and self._steer_text is not None
                and (saved := await self._steer_text(self._session, payload.input_id or key))
            ):
                key, saved_text = saved
                text = (TextPart(text=saved_text),)
            if text:
                enriched = payload.model_copy(update={"content": text}).model_dump(mode="json")
                event = event.model_copy(update={"payload": enriched})
            event = await super()._record_event(event)
            # The receipt fallback can have won the user.message source key. Keep
            # the harness's later proof separately so a restarted queue can tell
            # a taken input from a merely queued receipt.
            taken_id = "selfhosted:taken:" + key
            await super()._record_event(
                Event(
                    type="native.daimon.steer_taken",
                    payload={"key": key, "input_id": payload.input_id},
                    id=taken_id,
                    session_id=self._session.id,
                    turn_id=event.turn_id,
                    sequence=0,
                    observed_at=event.observed_at,
                    authority="record",
                    native=NativeProvenance(
                        provider="selfhosted",
                        api_revision="daimon-steer-taken@1",
                        event_id=taken_id,
                        cursor=event.native.cursor,
                    ),
                )
            )
            self._steers_recorded.add(key)
        if (reply := steering.current.get()) is not None:
            reply.confirm(key)
        return event

    def _taken_key(self, event: Event, payload: UserMessagePayload) -> str | None:
        """The harness input id is the offer key on the wire, including after reattach."""
        if not payload.input_id or event.native.event_type != "user_input":
            return None
        if isinstance(self._backend.events, SteerKeyLookup):
            known = self._backend.events.steer_key(self._session, payload.input_id)
            if known is not None:
                return known
        return payload.input_id

    async def _recorded_taken(self, key: str) -> bool:
        """Check the harness's saved input, using the same key after a worker handover."""
        store = getattr(self._persistence, "store", None)
        if store is None:
            return False
        after = -1
        input_id = steer_input_id(self._session, key)
        while events := await store.read_events(self._session.id, after=after):
            for event in events:
                if event.turn_id != self._root:
                    continue
                if event.type == "native.daimon.steer_taken" and event.payload.get("key") in (
                    key,
                    input_id,
                ):
                    return True
                if event.type == "user.message" and event.native.event_type == "user_input":
                    payload = UserMessagePayload.model_validate(event.payload)
                    if payload.input_id == input_id:
                        return True
            after = events[-1].sequence
        return False

    async def _history(self) -> list[Event]:
        # A single model turn can exceed thousands of journal records. Advance
        # by cursor until exhausted; replay/interrupt own the wall-clock bound.
        return await self._paged_history(str(self._after), bound=None, limit=100)

    async def _take_baseline(self) -> None:
        page = await self._edge(
            self._backend.events.list(
                self._scope, self._session, page=PageRequest(order="desc", limit=1)
            )
        )
        values = list(page.data)
        for event in values:
            self._validate(event)
        self._after = max((event.sequence for event in values), default=0)
        if self._history_cursor is not None:
            self._after = max(self._after, await self._history_cursor(self._session))
        self._prior_roots = {e.turn_id for e in values if e.turn_id is not None}
        if self._baseline_loader is not None:
            roots, resumed, self._after = await self._baseline_loader(
                self._session, tuple(sorted(self._prior_roots)), self._after
            )
            self._prior_roots = set(roots)
            self._resuming = resumed
            self._input_started = self._input_started or resumed

    def _journal_source(self, event: Event) -> str:
        if event.type == "user.message" and event.turn_id == self._root:
            payload = UserMessagePayload.model_validate(event.payload)
            key = self._taken_key(event, payload) if payload.mode == "steer" else None
            if key is not None:
                # The receipt fallback and the harness's taken-input event are
                # one person's message, whichever reaches the journal first.
                return "selfhosted:message:steer:" + (payload.input_id or key)
        return selfhosted_state.journal_source(event)

    def _root_error(self, native_reason: str | None) -> ProviderError | TurnError:
        # Stopped by the harness at the reply's time limit: what a Claude reply shows there.
        return ceiling_error() if native_reason == "deadline" else root_failed(native_reason)

    @contextmanager
    def _nothing_sent(self) -> Generator[None]:
        """A harness lost before it was sent the person's message is not still working on it,
        and a retry only replays: the reply fails at once, as any failed service does."""
        try:
            yield
        except (TurnConnectionLost, TimeoutError) as error:
            if self._input_started or self._root is not None:
                raise
            raise ProviderError(
                "upstream", retryable=True, native_code=HARNESS_UNREACHABLE
            ) from error
        except ProviderError as error:
            busy = error.category == "rate_limited"
            if (
                self._input_started
                or not error.retryable
                or not (busy or error.category == "upstream")
            ):
                raise
            raise ProviderError(
                error.category,
                retryable=True,
                native_code=HARNESS_BUSY if busy else HARNESS_UNREACHABLE,
                native_error_code=error.native_error_code,
            ) from error

    async def open_stream(self, *, read_timeout_s: float) -> TurnStream:
        with self._nothing_sent():
            return await super().open_stream(read_timeout_s=read_timeout_s)

    async def send(self, events: Sequence[BetaManagedAgentsEventParams]) -> None:
        with self._nothing_sent():
            await super().send(events)
        if (reply := steering.current.get()) is not None:
            reply.open(self._session.id, self._steer, self._end, recorded=self._recorded_taken)

    async def wait_for_room(self) -> None:
        """A reply waiting on an approval holds no place in the harness's pool: once decided, it
        starts again when a place is free. Any other failure is the send's to report."""
        clock = asyncio.get_running_loop().time
        until = clock() + _ROOM_WAIT_S
        while clock() < until:
            try:
                await self._backend.events.reconcile(self._scope, self._session)
                return
            except ProviderError as error:
                if error.native_error_code != POOL_FULL:
                    return
            await asyncio.sleep(_ROOM_POLL_S)

    async def _end(self) -> None:
        """End this reply's turn, which nobody reads any more, unless it ended or its own
        stop asked already; a steered message it still holds then reads as undelivered."""
        if self._root is None or self._terminal is not None or self._stop_asked:
            return
        await self._cancel(self._root, "steer-end-" + self._root)

    async def _steer(self, text: str, key: str, media: Sequence[MediaBlockParam]) -> str:
        """Steer a person's message into this reply's own turn, through its own admission;
        its media read as a new reply's input (`_inputs`)."""
        if self._root is None:
            raise ProviderError("conflict", retryable=False, native_code="turn_not_running")
        content = [*media, *([{"type": "text", "text": text}] if text else [])]
        event = cast(BetaManagedAgentsEventParams, {"type": "user.message", "content": content})
        (read,) = _inputs((event,), self.codec, host_calls=False)
        message = cast(UserMessage, read).model_copy(update={"mode": "steer"})
        self._steer_messages[key] = message
        receipt = await self._resent(
            partial(super()._deliver, (message,), key, self._root),
        )
        if receipt.status in ("queued", "processed"):
            async with self._steer_record_lock:
                if key not in self._steers_recorded:
                    # Preserve the harness's queued or processed receipt if this
                    # fallback journal write outlives the reply's fence.
                    try:
                        await self._record_message(
                            message, "steer:" + steer_input_id(self._session, key)
                        )
                    except ScopeViolation as error:
                        if error.reason != "turn does not hold its binding's lease":
                            raise
                    except StaleFence:
                        # The receipt remains authoritative. Keep an unexpected
                        # pre-terminal fence handover visible to operators.
                        if self._terminal is None:
                            log.warning(
                                "turn.steer_fallback_stale_fence", session_id=self._session.id
                            )
                    else:
                        self._steers_recorded.add(key)
        return receipt.status

    async def _record_message(self, message: UserMessage, key: str) -> None:
        """Journal a person's message with its text (`selfhosted_state.message_event`)."""
        cursor = None
        if self._history_cursor is not None:
            cursor = str(await self._history_cursor(self._session))
        event = selfhosted_state.message_event(self._session, message, key, cursor=cursor)
        await self._persistence.record(self._session, event, source_key=event.id)

    def _shown(self, event: Event) -> Event | None:
        """A worker's approval shows on the reply, as Claude's threads post theirs."""
        if event.type != "session.requires_action":
            return super()._shown(event)
        payload = RequiresActionPayload.model_validate(event.payload)
        actions = tuple(self._keyed(action) for action in payload.actions)
        shown = RequiresActionPayload(actions=actions).model_dump(mode="json")
        return Event.model_validate({**event.model_dump(), "thread_id": None, "payload": shown})

    def _keyed(self, action: RequiredAction) -> RequiredAction:
        """A worker's action under its own call key (`call_key`), never its bare call id."""
        thread_id = action.payload.get("thread_id")
        if not action.call_id or not isinstance(thread_id, str):
            return action
        key = selfhosted_state.call_key(action.call_id, thread_id)
        self._worker_calls[key] = (thread_id, action.call_id)
        return action.model_copy(update={"call_id": key})

    def _learn_actions(self, payload: RequiresActionPayload) -> None:
        for action in payload.actions:
            if action.call_id:
                self._action_ids[action.call_id] = action.id

    def _display(self, event: Event) -> tuple[DisplayEvent, ...]:
        payload = event.typed_payload()
        if isinstance(payload, RequiresActionPayload):
            self._learn_actions(payload)
        result: list[DisplayEvent] = []
        for display in super()._display(event):
            if self._explicit_ask is not None and isinstance(
                display, BetaManagedAgentsAgentToolUseEvent | BetaManagedAgentsAgentMCPToolUseEvent
            ):
                qualified = (
                    display.mcp_server_name + "/" + display.name
                    if display.type == "agent.mcp_tool_use"
                    else display.name
                )
                if display.evaluated_permission != "deny":
                    # The host pauses execution to inspect safety and saved rules;
                    # this pause does not itself require a user confirmation.
                    display = display.model_copy(
                        update={
                            "evaluated_permission": "ask"
                            if self._explicit_ask(qualified)
                            else "allow"
                        }
                    )
            result.append(display)
        return tuple(result)

    async def _resolve_inputs(
        self, events: Sequence[BetaManagedAgentsEventParams], inputs: tuple[InputEvent, ...]
    ) -> tuple[InputEvent, ...] | None:
        if any(
            isinstance(item, UserToolConfirmation | UserToolResult)
            and item.action_id not in self._action_ids
            for item in inputs
        ):
            async with asyncio.timeout(REPLAY_TIMEOUT_S):
                snapshot = await self._edge(
                    self._backend.events.reconcile(self._scope, self._session)
                )
                if snapshot.session != self._session:
                    raise ScopeViolation(self._session.id, "foreign SelfHosted confirmation")
                for action in map(self._keyed, snapshot.required_actions):
                    if action.call_id:
                        self._action_ids[action.call_id] = action.id
                # Completed actions have left the pending projection. Their
                # durable approval records still identify the original batch,
                # allowing the driver to recover already-settled receipts.
                for event in await self._history():
                    shown = self._shown(event)
                    if (
                        event.turn_id != self._root
                        or shown is None
                        or event.authority not in ("record", "reconciled")
                    ):
                        continue
                    payload = shown.typed_payload()
                    if isinstance(payload, RequiresActionPayload):
                        self._learn_actions(payload)
        resolved: list[InputEvent] = []
        for item in inputs:
            if isinstance(item, UserToolConfirmation | UserToolResult):
                action_id = self._action_ids.get(item.action_id)
                if action_id is None:
                    raise UnsupportedCapability(
                        ("host_origin_confirmation_identity",), self.codec.profile
                    )
                item = item.model_copy(update={"action_id": action_id})
            resolved.append(item)
        if len(resolved) > 1:
            if any(isinstance(item, UserMessage) for item in resolved):
                raise UnsupportedCapability(("host_turn_input_batch",), self.codec.profile)
            # Each approval has its own durable action identity. The harness
            # accepts one action per request, even when the UI answers a batch.
            for event in events:
                await self.send((event,))
            return None
        if len(resolved) == 1 and isinstance(answer := resolved[0], UserToolConfirmation):
            # Journaled before the harness runs the call, which proves it from this record.
            key = cast(UserToolConfirmation, inputs[0]).action_id
            thread_id, call_id = self._worker_calls.get(key, (None, key))
            cursor = None
            if self._history_cursor is not None:
                cursor = str(await self._history_cursor(self._session))
            decision = selfhosted_state.decision_event(
                self._session,
                call_id,
                answer,
                cursor=cursor,
                on_card=self.codec.tool_display_id(key) in approved_on_card.get(),
                thread_id=thread_id,
            )
            await self._persistence.record(self._session, decision, source_key=decision.id)
        if (
            self._message_key is not None
            and len(resolved) == 1
            and isinstance(message := resolved[0], UserMessage)
        ):
            await self._record_message(message, self._message_key)
        return tuple(resolved)

    def _expected_turn(self, new_turn: bool) -> str | None:
        if not new_turn and self._root is None:
            raise UnsupportedCapability(("host_approval_root_identity",), self.codec.profile)
        return self._root if not new_turn else None

    async def _resent[R: SendReceipt | CancelReceipt](self, send: Callable[[], Awaitable[R]]) -> R:
        """The harness takes a message, a decision or a stop once, by its id: one whose answer
        was lost goes again, or the reply would wait for it until its time limit."""
        for wait in _RESEND_AFTER_S:
            try:
                receipt = await send()
            except ProviderError as error:
                if not error.retryable or error.category == "rate_limited":
                    raise
            else:
                # A stop's unknown outcome is the harness's answer, not a lost one.
                if not isinstance(receipt, SendReceipt) or receipt.status != "outcome_unknown":
                    return receipt
            await asyncio.sleep(wait)
        return await send()

    async def _deliver(
        self, inputs: tuple[InputEvent, ...], key: str, expected: str | None
    ) -> SendReceipt:
        send = partial(super()._deliver, inputs, key, expected)
        try:
            return await self._resent(send)
        except ProviderError as error:
            if error.native_code != "turn_already_running":
                raise
        await self._end_left_over()
        return await self._resent(send)

    async def _end_left_over(self) -> None:
        """End a turn this conversation's earlier reply lost: this reply holds the conversation,
        so nobody reads that one any more."""
        events = self._backend.events
        turn = (await events.reconcile(self._scope, self._session)).active_root_turn
        if turn is None:
            return
        receipt = await self._cancel(turn, "left-over-" + turn)
        await events.wait_stopped(
            self._scope, receipt, deadline=datetime.now(UTC) + timedelta(seconds=REPLAY_TIMEOUT_S)
        )

    async def _cancel(self, turn: str, key: str) -> CancelReceipt:
        return await self._resent(partial(super()._cancel, turn, key))

    async def replay_usage(self, *, timeout_s: float = 8.0) -> tuple[UsageObservation, ...]:
        """A stopped reply the harness no longer answers has told the person so already; its
        last requests are read later (`note_unread_tail`)."""
        try:
            return await super().replay_usage(timeout_s=timeout_s)
        except (ProviderError, TurnConnectionLost, TimeoutError) as error:
            if not self._stop_asked or (isinstance(error, ProviderError) and not error.retryable):
                raise
            return ()

    async def _open_source(self) -> AsyncIterator[Event]:
        return await self._edge(
            self._backend.events.open_stream(self._scope, self._session, after=str(self._after))
        )

    async def _initial_frames(self) -> list[TurnEvent]:
        notice = (
            await self._notice_loader(self._session) if self._notice_loader is not None else None
        )
        if notice is None:
            return []
        return [
            TurnEvent(display, notice)
            for display in display_batch(notice, session_id=self._session.id, codec=self.codec)
        ]

    async def _stop_event(self, receipt: CancelReceipt, observed: StopObservation) -> Event:
        stopped = next(
            (
                event
                for event in await self._history()
                if event.turn_id == receipt.turn_id and event.type == "session.turn_ended"
            ),
            None,
        )
        if stopped is None:
            raise ProviderError("upstream", retryable=True, native_code="stop_event_unavailable")
        return stopped
