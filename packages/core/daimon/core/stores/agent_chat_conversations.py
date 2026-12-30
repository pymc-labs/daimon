"""Agent chat conversations with agents on another provider, and their report bundles.

A conversation runs one turn at a time (`turn_id`, `message`, its `sender` and their `role`
facts); each message sent meanwhile waits in the scalar `next_*` fields. The
`next_turn_id` is also the first waiting offer's key. Definitive receipts are
separate durable facts, never another representation of the waiting queue.
Every write names the turn it expects, so a
runner that lost its turn (resumed elsewhere, archived) changes nothing.
"""

from __future__ import annotations

import uuid
from collections.abc import Callable, Sequence
from datetime import datetime
from decimal import Decimal
from typing import Any, Literal

from daimon.core._models import AgentChatBundle, AgentChatConversation, Journal
from daimon.core.access_policy import CHANNEL_SCOPE_PREFIX
from daimon.core.turn import steering
from mux.contracts.ids import ResourceRef
from mux.drivers.selfhosted import steer_input_id
from pydantic import BaseModel, ConfigDict, Field, TypeAdapter
from sqlalchemy import ColumnElement, Update, cast, delete, literal, select, update
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.ext.asyncio import AsyncSession

#: The prefix of the one thread each conversation's turns bind (`agent_chat_scope`).
SCOPE_PREFIX = f"{CHANNEL_SCOPE_PREFIX}agent-chat:"

ConversationStatus = Literal["running", "idle", "failed"]


class RequestCost(BaseModel):
    """One self-hosted model request's raw cost, before markup, as its newest `revision`
    prices it: None when nothing prices it; `estimated` while the provider has not measured
    it (the estimate of what it sent)."""

    model_config = ConfigDict(frozen=True)

    usd: Decimal | None
    estimated: bool
    revision: int


class TurnCost(BaseModel):
    """One turn's raw cost, before markup: `usd` settled (None once something in it has no
    price), measured self-hosted requests included, and its `harness` turns' requests
    `pending` a measure, at their estimate."""

    model_config = ConfigDict(frozen=True)

    turn_id: str
    started_at: datetime
    usd: Decimal | None = Decimal(0)
    harness: tuple[str, ...] = ()
    pending: dict[str, RequestCost] = Field(default_factory=dict[str, RequestCost])


_TURN_COSTS = TypeAdapter(list[TurnCost])


class Sender(BaseModel):
    """Who sent a turn's message, beside its role facts: the principal on its platform, the
    surface, and whether a signed-in person sent it (not an agent's key)."""

    model_config = ConfigDict(frozen=True)

    platform: str
    external_user_id: str
    surface: str
    signed_in_person: bool = False


class QueuedFollowUp(BaseModel):
    """The scalar waiting message, whose turn id is its offer key."""

    turn_id: str
    text: str
    role: str | None = None
    role_ids: list[str] = Field(default_factory=list)
    sender: Sender | None = None


class CostSince(BaseModel):
    """The turns started since a time: their cost (None when part has no price), whether
    it holds an estimate, and whether a request in them has neither a measure nor an estimate
    yet (`unknown`), so nothing can tell their cost."""

    usd: Decimal | None
    estimated: bool
    turns: int
    unknown: bool


def cost_since(turns: Sequence[TurnCost], since: datetime) -> CostSince:
    """The turns started at or after `since`, as one cost: each turn's settled cost plus
    its requests' estimates."""
    kept = [turn for turn in turns if turn.started_at >= since]
    pending = [cost for turn in kept for cost in turn.pending.values()]
    parts = [turn.usd for turn in kept] + [cost.usd for cost in pending]
    usd = None if None in parts else sum((p for p in parts if p is not None), Decimal(0))
    unknown = any(cost.usd is None and not cost.estimated for cost in pending)
    return CostSince(
        usd=usd, estimated=any(c.estimated for c in pending), turns=len(kept), unknown=unknown
    )


class AgentChatConversationRow(BaseModel):
    model_config = ConfigDict(frozen=True, from_attributes=True)

    id: uuid.UUID
    tenant_id: uuid.UUID
    account_id: uuid.UUID
    external_user_id: str
    agent_id: str
    agent_name: str
    platform: str
    channel_id: str
    surface: str
    personal_memory: bool
    billing_exempt: str | None
    seal_ids: str
    bundle_id: uuid.UUID | None
    isolated: bool
    agent_revision: str
    title: str | None
    session_id: str | None
    status: ConversationStatus
    turn_id: str | None
    message: str | None
    role: str | None
    role_ids: list[str]
    sender: Sender | None
    turn_started_at: datetime | None
    next_turn_id: str | None
    next_message: str | None
    next_role: str | None
    next_role_ids: list[str]
    next_sender: Sender | None
    processed_offers: dict[str, str]
    cancel_requested: bool
    cost_usd: Decimal | None
    turn_costs: list[TurnCost]
    error: str | None
    runner_seen_at: datetime | None
    created_at: datetime
    updated_at: datetime
    archived_at: datetime | None

    @property
    def cost_estimated(self) -> bool:
        """Whether `cost_usd` counts the estimate of a request not measured yet."""
        return bool(self.turn_costs) and any(
            cost.estimated for cost in self.turn_costs[-1].pending.values()
        )


class AgentChatBundleRow(BaseModel):
    model_config = ConfigDict(frozen=True, from_attributes=True)

    id: uuid.UUID
    tenant_id: uuid.UUID
    agent_id: str
    sha256: str
    content: bytes
    expires_at: datetime


def _dumped(sender: Sender | None) -> dict[str, Any] | None:
    return None if sender is None else sender.model_dump(mode="json")


def _where(tenant_id: uuid.UUID, conversation_id: uuid.UUID) -> tuple[ColumnElement[bool], ...]:
    return (
        AgentChatConversation.tenant_id == tenant_id,
        AgentChatConversation.id == conversation_id,
    )


async def create(
    session: AsyncSession,
    *,
    conversation_id: uuid.UUID,
    tenant_id: uuid.UUID,
    account_id: uuid.UUID,
    external_user_id: str,
    agent_id: str,
    agent_name: str,
    platform: str,
    channel_id: str,
    surface: str,
    personal_memory: bool,
    billing_exempt: str | None,
    seal_ids: str = "",
    bundle_id: uuid.UUID | None = None,
    agent_revision: str,
    title: str | None,
    now: datetime,
) -> AgentChatConversationRow:
    """A conversation with no turn yet (`begin_turn` starts one), whose turns carry the
    report bundle `bundle_id` until one ends without error and, given one, run isolated."""
    row = AgentChatConversation(
        id=conversation_id,
        tenant_id=tenant_id,
        account_id=account_id,
        external_user_id=external_user_id,
        agent_id=agent_id,
        agent_name=agent_name,
        platform=platform,
        channel_id=channel_id,
        surface=surface,
        personal_memory=personal_memory,
        billing_exempt=billing_exempt,
        seal_ids=seal_ids,
        bundle_id=bundle_id,
        isolated=bundle_id is not None,
        agent_revision=agent_revision,
        title=title,
        status="idle",
        created_at=now,
        updated_at=now,
    )
    session.add(row)
    await session.flush()
    return _row(row)


async def get(
    session: AsyncSession, *, tenant_id: uuid.UUID, conversation_id: uuid.UUID
) -> AgentChatConversationRow | None:
    row = await session.scalar(
        select(AgentChatConversation).where(*_where(tenant_id, conversation_id))
    )
    return None if row is None else _row(row)


async def get_locked(
    session: AsyncSession, *, tenant_id: uuid.UUID, conversation_id: uuid.UUID
) -> AgentChatConversationRow | None:
    """Hold the row through the offer proof check and the queue/start decision."""
    row = await session.scalar(
        select(AgentChatConversation).where(*_where(tenant_id, conversation_id)).with_for_update()
    )
    return None if row is None else _row(row)


async def list_owned(
    session: AsyncSession, *, tenant_id: uuid.UUID, account_id: uuid.UUID, agent_id: str
) -> list[AgentChatConversationRow]:
    """The account's conversations with the agent, newest first."""
    rows = await session.scalars(
        select(AgentChatConversation)
        .where(
            AgentChatConversation.tenant_id == tenant_id,
            AgentChatConversation.account_id == account_id,
            AgentChatConversation.agent_id == agent_id,
        )
        .order_by(AgentChatConversation.created_at.desc())
    )
    return [_row(row) for row in rows]


async def _updated(session: AsyncSession, statement: Update) -> AgentChatConversationRow | None:
    row = await session.scalar(
        statement.returning(AgentChatConversation).execution_options(synchronize_session="fetch")
    )
    return None if row is None else _row(row)


async def begin_turn(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    conversation_id: uuid.UUID,
    turn_id: str,
    message: str,
    now: datetime,
    role: str | None = None,
    role_ids: Sequence[str] = (),
    sender: Sender | None = None,
) -> AgentChatConversationRow | None:
    """Start a turn on a conversation with none running; None when one runs or it is archived."""
    return await _updated(
        session,
        update(AgentChatConversation)
        .where(
            *_where(tenant_id, conversation_id),
            AgentChatConversation.status != "running",
            AgentChatConversation.archived_at.is_(None),
        )
        .values(
            status="running",
            turn_id=turn_id,
            message=message,
            role=role,
            role_ids=list(role_ids),
            sender=_dumped(sender),
            turn_started_at=now,
            cancel_requested=False,
            cost_usd=None,
            turn_costs=AgentChatConversation.turn_costs.op("||")(_entry(turn_id, now)),
            error=None,
            runner_seen_at=now,
            updated_at=now,
        ),
    )


def _queued(current: AgentChatConversation) -> list[QueuedFollowUp]:
    # Older workers preserve next_turn_id on append and clear it on drain. The
    # message and all its authority facts come from these same scalar fields.
    if current.next_message is None or current.next_turn_id is None:
        return []
    return [
        QueuedFollowUp(
            turn_id=current.next_turn_id,
            text=current.next_message,
            role=current.next_role,
            role_ids=current.next_role_ids,
            sender=(
                None if current.next_sender is None else Sender.model_validate(current.next_sender)
            ),
        )
    ]


def _row(current: AgentChatConversation) -> AgentChatConversationRow:
    return AgentChatConversationRow.model_validate(current)


async def queued_text_for_input(
    session: AsyncSession, *, tenant_id: uuid.UUID, target: ResourceRef, input_id: str
) -> tuple[str, str] | None:
    """The durable offer key and text for a harness input replayed by a new worker."""
    current = await session.scalar(
        select(AgentChatConversation).where(
            AgentChatConversation.tenant_id == tenant_id,
            AgentChatConversation.session_id == target.id,
        )
    )
    if current is None:
        return None
    # The queue is work still to do. Its key can locate an immutable offer,
    # but its appendable text cannot describe what the harness received.
    for key, text in current.processed_offers.items():
        if steer_input_id(target, key) == input_id:
            return key, text
    key = current.next_turn_id
    if key is not None and steer_input_id(target, key) == input_id:
        text = await _offered_text(session, target.id, input_id)
        if text is not None:
            return key, text
    return None


async def _offered_text(session: AsyncSession, session_id: str, input_id: str) -> str | None:
    """The text journaled for an offer at its send, never a later queued append."""
    event = await session.scalar(
        select(Journal.event).where(
            Journal.session_id == session_id,
            Journal.source_key == "selfhosted:message:steer:" + input_id,
        )
    )
    if event is None or event.get("type") != "user.message":
        return None
    payload = event.get("payload", {})
    if payload.get("mode") != "steer":
        return None
    parts = payload.get("content", [])
    if len(parts) != 1 or parts[0].get("type") != "text":
        return None
    return parts[0].get("text")


async def recoverable_offer(
    session: AsyncSession, row: AgentChatConversationRow
) -> tuple[str, str] | None:
    """An exact saved offer for this running reply and its own admitted sender."""
    if (
        row.session_id is None
        or row.next_turn_id is None
        or row.next_message is None
        or row.next_sender is None
        or row.next_sender != row.sender
        or row.next_role != row.role
        or row.next_role_ids != row.role_ids
    ):
        return None
    text = await _offered_text(session, row.session_id, row.next_turn_id)
    if text is None or text != row.next_message:
        return None
    return row.next_turn_id, text


async def record_processed_offer(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    conversation_id: uuid.UUID,
    key: str,
    text: str,
) -> None:
    """Persist a definitive harness receipt before any reply decision relies on it."""
    current = await session.scalar(
        select(AgentChatConversation).where(*_where(tenant_id, conversation_id)).with_for_update()
    )
    if current is not None and current.archived_at is None:
        current.processed_offers = {**current.processed_offers, key: text}
        # A worker rolled back to the scalar queue must not dispatch this
        # definitively processed message. Never clear a joined later message.
        if current.next_turn_id == key and current.next_message == text:
            current.next_turn_id = current.next_message = current.next_role = None
            current.next_role_ids = []
            current.next_sender = None
        await session.flush()


async def consume_processed_offer(
    session: AsyncSession, *, tenant_id: uuid.UUID, conversation_id: uuid.UUID, key: str
) -> AgentChatConversationRow | None:
    """The sender has read this receipt under the lock; it needs no heartbeat copy."""
    current = await session.scalar(
        select(AgentChatConversation).where(*_where(tenant_id, conversation_id)).with_for_update()
    )
    if current is None:
        return None
    if key in current.processed_offers:
        current.processed_offers = {
            name: text for name, text in current.processed_offers.items() if name != key
        }
        await session.flush()
    return _row(current)


async def recorded_taken(
    session: AsyncSession, session_id: str | None, key: str, text: str
) -> bool:
    """The harness took this exact queued input, including its original text."""
    if session_id is None:
        return False
    marker = await session.scalar(
        select(Journal.event).where(
            Journal.session_id == session_id,
            Journal.source_key == "selfhosted:taken:" + key,
        )
    )
    input_id = marker.get("payload", {}).get("input_id", key) if marker is not None else key
    rows = await session.scalars(
        select(Journal.event).where(
            Journal.session_id == session_id,
            Journal.source_key.in_(
                ("selfhosted:message:steer:" + input_id, "selfhosted:message:steer:" + key)
            ),
        )
    )
    events = list(rows)
    # Older journal rows have no marker and no copied text. Their session and
    # input id still prove the harness event; the separate send row proves text.
    raw = await session.scalars(
        select(Journal.event).where(
            Journal.session_id == session_id,
            Journal.event["type"].astext == "user.message",
            Journal.event["native"]["event_type"].astext == "user_input",
            Journal.event["payload"]["input_id"].astext == input_id,
        )
    )
    proof = (
        marker is not None
        and marker.get("payload", {}).get("key") == key
        or bool(list(raw))
        or any(
            event.get("type") == "user.message"
            and event.get("native", {}).get("event_type") == "user_input"
            and event.get("payload", {}).get("input_id") == key
            for event in events
        )
    )
    return proof and any(
        event.get("type") == "user.message"
        and any(
            part.get("type") == "text" and part.get("text") == text
            for part in event.get("payload", {}).get("content", [])
        )
        for event in events
    )


class UnsettledOffers(Exception):
    """Release the row before asking the harness about these queued keys."""

    def __init__(self, keys: tuple[str, ...]) -> None:
        self.keys = keys


async def _next_reply(
    session: AsyncSession, current: AgentChatConversation
) -> list[QueuedFollowUp]:
    _, waiting = await steering.partition_followups(
        _queued(current),
        lambda item: item.turn_id,
        recorded=lambda key: recorded_taken(
            session, current.session_id, key, current.next_message or ""
        ),
        receipt_processed=lambda item: current.processed_offers.get(item.turn_id) == item.text,
        resolve_unsettled=False,
    )
    if not waiting:
        current.next_turn_id = current.next_message = current.next_role = None
        current.next_role_ids = []
        current.next_sender = None
    return waiting


async def queue_next(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    conversation_id: uuid.UUID,
    turn_id: str,
    message: str,
    now: datetime,
    role: str | None = None,
    role_ids: Sequence[str] = (),
    sender: Sender | None = None,
    offer_key: str | None = None,
    receipt_processed: bool = False,
) -> AgentChatConversationRow | None:
    """Queue `message` behind the running turn, joined to a follow-up already waiting (whose
    turn id it keeps); None when no turn runs or it is archived."""
    if offer_key not in (None, turn_id):
        raise ValueError("an agent-chat offer key must be its queued turn id")
    current = await session.scalar(
        select(AgentChatConversation).where(*_where(tenant_id, conversation_id)).with_for_update()
    )
    if current is None or current.status != "running" or current.archived_at is not None:
        return None
    if keys := steering.unsettled_keys(
        tuple(key for key in (current.next_turn_id, offer_key) if key is not None)
    ):
        raise UnsettledOffers(keys)
    await _next_reply(session, current)
    if receipt_processed:
        current.processed_offers = {**current.processed_offers, turn_id: message}
        if current.next_turn_id == turn_id and current.next_message == message:
            current.next_turn_id = current.next_message = current.next_role = None
            current.next_role_ids = []
            current.next_sender = None
    else:
        current.next_turn_id = current.next_turn_id or turn_id
        current.next_message = (
            message if current.next_message is None else current.next_message + "\n\n" + message
        )
        current.next_role = role
        current.next_role_ids = list(role_ids)
        current.next_sender = _dumped(sender)
    current.updated_at = now
    await session.flush()
    return _row(current)


async def finish_turn(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    conversation_id: uuid.UUID,
    turn_id: str,
    error: str | None,
    cost_usd: Decimal | None,
    now: datetime,
    retain_processed: Callable[[], Sequence[str]] | None = None,
) -> AgentChatConversationRow | None:
    """End `turn_id`: its queued follow-up starts at once, else the conversation rests (idle,
    or failed with `error`). None when `turn_id` is no longer the conversation's turn."""
    current = await session.scalar(
        select(AgentChatConversation)
        .where(*_where(tenant_id, conversation_id), AgentChatConversation.turn_id == turn_id)
        .with_for_update()
    )
    if current is None or current.status != "running":
        return None
    if keys := steering.unsettled_keys(tuple(item.turn_id for item in _queued(current))):
        raise UnsettledOffers(keys)
    if error is None:
        current.bundle_id = None
    shown = _settle(current, turn_id, cost_usd)
    waiting = await _next_reply(session, current)
    # A sender that offered through this still-running process may be waiting
    # for its row-lock decision. All other receipts served the finished reply.
    keep: set[str] = set(retain_processed()) if retain_processed is not None else set()
    current.processed_offers = {
        key: text for key, text in current.processed_offers.items() if key in keep
    }
    if waiting and current.archived_at is None:
        current.turn_id, current.message = current.next_turn_id, current.next_message
        current.role, current.role_ids = current.next_role, current.next_role_ids
        current.sender = current.next_sender
        current.next_turn_id = current.next_message = current.next_role = None
        current.next_sender = None
        current.next_role_ids = []
        current.turn_started_at = current.runner_seen_at = now
        current.cost_usd = current.error = None
        turns = [*_turns(current), TurnCost(turn_id=current.turn_id or "", started_at=now)]
        current.turn_costs = _TURN_COSTS.dump_python(turns, mode="json")
        current.cancel_requested = False
    else:
        current.status = "idle" if error is None else "failed"
        current.message = current.next_turn_id = current.next_message = current.next_role = None
        current.sender = current.next_sender = None
        current.next_role_ids = []
        current.cost_usd, current.error = shown, error
        current.cancel_requested = False
    current.updated_at = now
    await session.flush()
    return _row(current)


async def set_cost(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    conversation_id: uuid.UUID,
    turn_id: str,
    cost_usd: Decimal,
) -> bool:
    """A turn's cost settled after it ended, kept with its turn; False while it runs or
    when the conversation has no such turn. A turn of self-hosted requests keeps theirs
    (`note_request_cost`)."""
    row = await session.scalar(
        select(AgentChatConversation).where(*_where(tenant_id, conversation_id)).with_for_update()
    )
    if row is None or (row.turn_id == turn_id and row.status == "running"):
        return False
    if not any(turn.turn_id == turn_id for turn in _turns(row)):
        return False
    shown = _settle(row, turn_id, cost_usd)
    if row.turn_id == turn_id:
        row.cost_usd = shown
    await session.flush()
    return True


def _turns(row: AgentChatConversation) -> list[TurnCost]:
    return _TURN_COSTS.validate_python(row.turn_costs)


def _entry(turn_id: str, now: datetime) -> ColumnElement[Any]:
    entry = TurnCost(turn_id=turn_id, started_at=now)
    return cast(literal(_TURN_COSTS.dump_json([entry]).decode()), JSONB)


def _settle(row: AgentChatConversation, turn_id: str, cost_usd: Decimal | None) -> Decimal | None:
    """Keep `cost_usd` as `turn_id`'s settled cost, unless self-hosted requests price it;
    the turn's cost shown."""
    turns = _turns(row)
    for index, turn in enumerate(turns):
        if turn.turn_id == turn_id:
            if not turn.harness:
                turns[index] = turn = turn.model_copy(update={"usd": cost_usd})
            row.turn_costs = _TURN_COSTS.dump_python(turns, mode="json")
            return cost_since([turn], turn.started_at).usd
    return cost_usd


async def note_request_cost(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    session_id: str,
    turn_id: str,
    request_id: str,
    cost: RequestCost,
    measured: bool,
    running: bool,
) -> bool:
    """A self-hosted request's cost in the conversation whose session ran it, read by any
    process. A request of harness turn `turn_id` joins the conversation turn that ran it
    (the running one, when `running`): pending at its estimate until `measured`, then in
    its turn's settled cost. An older revision changes nothing. True once a measured cost
    is counted: the caller keeps that with the request, which is never noted again."""
    row = await session.scalar(
        select(AgentChatConversation)
        .where(
            AgentChatConversation.tenant_id == tenant_id,
            AgentChatConversation.session_id == session_id,
        )
        .limit(1)
        .with_for_update()
    )
    if row is None:
        return False
    turns = _turns(row)
    index = next((i for i, turn in enumerate(turns) if turn_id in turn.harness), None)
    if index is None and running and row.status == "running" and turns:
        index = len(turns) - 1
        turns[index] = turns[index].model_copy(update={"harness": (*turns[index].harness, turn_id)})
    if index is None:
        return False
    turn = turns[index]
    prior = turn.pending.get(request_id)
    if prior is not None and prior.revision > cost.revision:
        return False
    pending = {key: value for key, value in turn.pending.items() if key != request_id}
    if measured:
        usd = None if turn.usd is None or cost.usd is None else turn.usd + cost.usd
        turn = turn.model_copy(update={"usd": usd, "pending": pending})
    else:
        turn = turn.model_copy(update={"pending": {**pending, request_id: cost}})
    turns[index] = turn
    row.turn_costs = _TURN_COSTS.dump_python(turns, mode="json")
    if index == len(turns) - 1 and row.status != "running":
        row.cost_usd = cost_since([turn], turn.started_at).usd
    await session.flush()
    return measured


async def heartbeat(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    conversation_id: uuid.UUID,
    turn_id: str,
    now: datetime,
    stale_before: datetime | None = None,
) -> AgentChatConversationRow | None:
    """The runner of `turn_id` is alive at `now`; None once that turn is not running. With
    `stale_before`, a claim: it succeeds only for a running turn whose runner was last seen
    before then, so one process wins."""
    conditions: list[ColumnElement[bool]] = [
        *_where(tenant_id, conversation_id),
        AgentChatConversation.turn_id == turn_id,
        AgentChatConversation.status == "running",
    ]
    if stale_before is not None:
        conditions.append(AgentChatConversation.runner_seen_at < stale_before)
    return await _updated(
        session, update(AgentChatConversation).where(*conditions).values(runner_seen_at=now)
    )


async def list_stale(
    session: AsyncSession, *, stale_before: datetime, limit: int
) -> list[AgentChatConversationRow]:
    """Every team's running turns whose runner was last seen before `stale_before`, the
    longest silent first: the ones a `heartbeat` claim may take."""
    rows = await session.scalars(
        select(AgentChatConversation)
        .where(
            AgentChatConversation.status == "running",
            AgentChatConversation.runner_seen_at < stale_before,
        )
        .order_by(AgentChatConversation.runner_seen_at)
        .limit(limit)
    )
    return [_row(row) for row in rows]


async def set_session(
    session: AsyncSession, *, tenant_id: uuid.UUID, conversation_id: uuid.UUID, session_id: str
) -> None:
    """The provider session the conversation's turns run in."""
    await session.execute(
        update(AgentChatConversation)
        .where(*_where(tenant_id, conversation_id))
        .values(session_id=session_id)
    )


async def request_cancel(
    session: AsyncSession, *, tenant_id: uuid.UUID, conversation_id: uuid.UUID, now: datetime
) -> AgentChatConversationRow | None:
    """Ask the running turn's runner to stop it; None when no turn runs."""
    return await _updated(
        session,
        update(AgentChatConversation)
        .where(*_where(tenant_id, conversation_id), AgentChatConversation.status == "running")
        .values(cancel_requested=True, updated_at=now),
    )


async def archive(
    session: AsyncSession, *, tenant_id: uuid.UUID, conversation_id: uuid.UUID, now: datetime
) -> AgentChatConversationRow | None:
    """Archive the conversation, dropping a queued follow-up; None when it was already."""
    return await _updated(
        session,
        update(AgentChatConversation)
        .where(*_where(tenant_id, conversation_id), AgentChatConversation.archived_at.is_(None))
        .values(
            archived_at=now,
            next_turn_id=None,
            next_message=None,
            processed_offers={},
            updated_at=now,
        ),
    )


async def put_bundle(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    agent_id: str,
    sha256: str,
    content: bytes,
    expires_at: datetime,
) -> AgentChatBundleRow:
    row = AgentChatBundle(
        tenant_id=tenant_id,
        agent_id=agent_id,
        sha256=sha256,
        content=content,
        expires_at=expires_at,
    )
    session.add(row)
    await session.flush()
    return AgentChatBundleRow.model_validate(row)


async def get_bundle(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    agent_id: str,
    bundle_id: uuid.UUID,
    now: datetime,
) -> AgentChatBundleRow | None:
    """The agent's bundle while it has not expired."""
    row = await session.scalar(
        select(AgentChatBundle).where(
            AgentChatBundle.tenant_id == tenant_id,
            AgentChatBundle.agent_id == agent_id,
            AgentChatBundle.id == bundle_id,
            AgentChatBundle.expires_at > now,
        )
    )
    return None if row is None else AgentChatBundleRow.model_validate(row)


async def bundle_kept(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    agent_id: str,
    bundle_id: uuid.UUID,
    now: datetime,
) -> bool:
    """Whether the agent's bundle is kept and has not expired, read without its bytes."""
    return (
        await session.scalar(
            select(AgentChatBundle.id).where(
                AgentChatBundle.tenant_id == tenant_id,
                AgentChatBundle.agent_id == agent_id,
                AgentChatBundle.id == bundle_id,
                AgentChatBundle.expires_at > now,
            )
        )
        is not None
    )


async def delete_expired_bundles(session: AsyncSession, *, now: datetime) -> int:
    result = await session.execute(delete(AgentChatBundle).where(AgentChatBundle.expires_at <= now))
    return int(getattr(result, "rowcount", 0) or 0)
