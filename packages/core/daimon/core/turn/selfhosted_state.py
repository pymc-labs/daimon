"""Invocation checkpoints in the host's fenced journal, independent of any SDK."""

from datetime import UTC, datetime

from daimon.core.turn.persistence import TurnPersistence, current_persistence
from mux.contracts.actions import UserToolConfirmation
from mux.contracts.events import AgentMessagePayload, Event, NativeProvenance, TextPart
from mux.contracts.ids import ResourceRef
from mux.errors import ScopeViolation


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
    another turn on the binding cannot repeat it or send it to the model.
    """
    if not text:
        return None
    active = persistence(session)
    identity = "selfhosted:skipped-skills:" + active.binding.id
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
