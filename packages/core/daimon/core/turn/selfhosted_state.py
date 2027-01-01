"""Invocation checkpoints in the host's fenced journal, independent of any SDK."""

import hashlib
from collections.abc import Mapping
from datetime import UTC, datetime

from daimon.core.turn.persistence import TurnPersistence, current_persistence
from mux.contracts.actions import UserMessage, UserToolConfirmation
from mux.contracts.events import (
    AgentMessagePayload,
    Event,
    NativeProvenance,
    TextPart,
    UserMessagePayload,
)
from mux.contracts.ids import Page, PageRequest, ResourceRef, Scope
from mux.drivers.selfhosted.wire import CALL_META, CallRef, wire_id
from mux.errors import ProviderError, ScopeViolation
from mux.state.store import StateStore
from pydantic import ValidationError


def persistence(session: ResourceRef) -> TurnPersistence:
    active = current_persistence.get()
    if active is None:
        raise ScopeViolation(session.id, "self-hosted state requires an active admitted lease")
    active.check_session(active.scope, session)
    return active


def journal_source(event: Event) -> str:
    return event.native.event_id or event.id


#: The host's record of an answer to a paused call. The harness cannot write one:
#: its own unknown events are journaled as `native.selfhosted.*`.
DECISION_EVENT = "native.daimon.tool_confirmation"
DECISION_REVISION = "daimon-host-decision@1"


def call_key(call_id: str, thread_id: str | None) -> str:
    """A call's identity across a reply's threads: each worker names its calls itself.

    The driver escapes `/` in both ids (`wire_id`), so no two calls share a key."""
    return call_id if thread_id is None else thread_id + "/" + call_id


def requested_call_key(meta: Mapping[str, object]) -> str | None:
    """The `call_key` of the harness call an MCP request's `_meta` names, else None."""
    try:
        ref = CallRef.model_validate(meta.get(CALL_META))
    except ValidationError:
        return None
    thread = None if ref.thread_id is None else wire_id(ref.thread_id)
    return call_key(wire_id(ref.call_id), thread)


def decision_event(
    session: ResourceRef,
    call_id: str,
    answer: UserToolConfirmation,
    *,
    cursor: str | None,
    on_card: bool,
    thread_id: str | None = None,
) -> Event:
    """The journal record of ``answer`` to ``call_id``, keyed by its action.

    ``on_card``: a person pressed Approve on Daimon's card for this call; false when
    the host answered alone. ``cursor`` keeps the projection's harness cursor where it is.
    ``thread_id``: the worker that made the call, as on its own events.
    """
    identity = "selfhosted:decision:" + answer.action_id
    return Event(
        type=DECISION_EVENT,
        payload={
            "call_id": call_id,
            "action_id": answer.action_id,
            "decision": answer.decision,
            "on_card": on_card and answer.decision == "allow",
        },
        id=identity,
        session_id=session.id,
        thread_id=thread_id,
        sequence=0,
        observed_at=datetime.now(UTC),
        authority="record",
        native=NativeProvenance(
            provider="selfhosted", api_revision=DECISION_REVISION, event_id=identity, cursor=cursor
        ),
    )


#: The host's record of a person's message: the harness reports a sent one not at
#: all and a steered one without its text, so a reader of the conversation would lose it.
MESSAGE_REVISION = "daimon-host-message@1"


def message_event(
    session: ResourceRef, message: UserMessage, key: str, *, cursor: str | None
) -> Event:
    """The journal record of ``message``, keyed by its send (``key``).

    ``cursor`` keeps the projection's harness cursor where it is. Only its text is kept:
    attached images, videos and files go to the harness and never into the journal."""
    identity = "selfhosted:message:" + key
    text = tuple(part for part in message.content if isinstance(part, TextPart))
    return Event(
        type="user.message",
        payload=UserMessagePayload(input_id=identity, content=text, mode=message.mode).model_dump(
            mode="json"
        ),
        id=identity,
        session_id=session.id,
        sequence=0,
        observed_at=datetime.now(UTC),
        authority="record",
        native=NativeProvenance(
            provider="selfhosted", api_revision=MESSAGE_REVISION, event_id=identity, cursor=cursor
        ),
    )


class RecordedEvents:
    """A released session's events as the host journaled them, each person's message
    with its text (`message_event`); a reader of its conversation reads these."""

    def __init__(self, store: StateStore, session: ResourceRef) -> None:
        self._store, self._session = store, session

    async def list(self, scope: Scope, session: ResourceRef, *, page: PageRequest) -> Page[Event]:
        if session != self._session:
            raise ScopeViolation(session.id, "recorded events belong to another session")
        values: list[Event] = []
        after = -1
        for _ in range(100):
            rows = await self._store.read_events(session.id, after=after, limit=1000)
            if not rows:
                break
            values.extend(rows)
            after = rows[-1].sequence
        else:
            raise ProviderError("upstream", retryable=False, native_code="record_limit")
        cursor = int(page.cursor) if page.cursor is not None else None
        if page.order == "desc":
            values = [e for e in reversed(values) if cursor is None or e.sequence < cursor]
        else:
            values = [e for e in values if cursor is None or e.sequence > cursor]
        count = page.limit or 100
        more = len(values) > count
        values = values[:count]
        return Page(
            data=tuple(values),
            has_more=more,
            next_cursor=str(values[-1].sequence) if more else None,
        )


async def invocation_baseline(
    session: ResourceRef, observed_roots: tuple[str, ...], after: int
) -> tuple[tuple[str, ...], bool, int]:
    """Persist the invocation's starting cursor by key, without scanning history."""
    from pydantic import BaseModel

    class Baseline(BaseModel):
        roots: tuple[str, ...]
        after: int

    active = persistence(session)

    async def capture(key: str) -> Baseline:
        return Baseline(roots=observed_roots, after=after)

    saved = await active.mutate(
        session, "baseline", {}, capture, Baseline, lambda value: "processed"
    )
    operation = await active.store.get_operation(active.scope, active.operation_key + ":send:0")
    return (
        saved.roots,
        operation is not None and operation.operation.status != "pending",
        saved.after,
    )


async def skipped_skill_notice(session: ResourceRef, text: str) -> Event | None:
    """Journal one host-authored notice for this bound thread before display.

    The turn lease serializes the marker with sends. Reconnecting or starting
    another turn on the binding cannot repeat the same words or send them to the
    model. A skill left out later makes other words, which are told too.
    """
    if not text:
        return None
    active = persistence(session)
    said = hashlib.sha256(text.encode()).hexdigest()[:16]
    identity = f"selfhosted:skipped-skills:{active.binding.id}:{said}"
    after = -1
    for _ in range(100):
        rows = await active.store.read_events(session.id, after=after, limit=1000)
        if any(row.id == identity for row in rows):
            return None
        if not rows:
            break
        if rows[-1].sequence <= after:
            raise ValueError("nonadvancing self-hosted notice journal")
        after = rows[-1].sequence
    else:
        raise ValueError("self-hosted notice journal exceeds bounded read")
    event = Event(
        type="agent.message",
        payload=AgentMessagePayload(
            item_id=identity, content=(TextPart(text=text),), complete=True
        ).model_dump(mode="json"),
        id=identity,
        session_id=session.id,
        sequence=0,
        observed_at=datetime.now(UTC),
        authority="record",
        native=NativeProvenance(provider="selfhosted", api_revision="daimon-host-notice@1"),
    )
    await active.record(session, event, source_key=identity)
    return event
