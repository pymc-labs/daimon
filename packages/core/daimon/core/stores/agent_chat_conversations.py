"""Agent chat conversations with agents on another provider, and their report bundles.

A conversation runs one turn at a time (`turn_id`, `message`, its `sender` and their `role`
facts); each message sent meanwhile waits with its offer key in `next_items`. The
`next_*` fields show those messages as one follow-up under the newest sender.
Every write names the turn it expects, so a
runner that lost its turn (resumed elsewhere, archived) changes nothing.
"""

from __future__ import annotations

import uuid
from collections.abc import Sequence
from datetime import datetime
from decimal import Decimal
from typing import Any, Literal

from daimon.core._models import AgentChatBundle, AgentChatConversation, Journal
from daimon.core.access_policy import CHANNEL_SCOPE_PREFIX
from daimon.core.turn import steering
from pydantic import BaseModel, ConfigDict, Field, TypeAdapter
from sqlalchemy import ColumnElement, Update, cast, delete, literal, or_, select, update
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
    """One waiting message, including the key of an offer a running reply may take."""

    turn_id: str
    text: str
    offer_key: str | None = None
    receipt_processed: bool = False
    role: str | None = None
    role_ids: list[str] = Field(default_factory=list)
    sender: Sender | None = None


_QUEUED = TypeAdapter(list[QueuedFollowUp])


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
    next_items: list[QueuedFollowUp]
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
    # The scalar fields are the authority while older workers can write this row.
    # Their append changes next_message alone; their drain clears it alone.
    if current.next_message is None:
        return []
    items = [
        item for item in _QUEUED.validate_python(current.next_items) if not item.receipt_processed
    ]
    if items:
        text = "\n\n".join(item.text for item in items)
        if current.next_message == text:
            return items
        if current.next_message.startswith(text + "\n\n"):
            return [
                *items,
                QueuedFollowUp(
                    turn_id=current.next_turn_id or "",
                    text=current.next_message[len(text) + 2 :],
                    role=current.next_role,
                    role_ids=current.next_role_ids,
                    sender=(
                        None
                        if current.next_sender is None
                        else Sender.model_validate(current.next_sender)
                    ),
                ),
            ]
    # A row queued by code before the keyed-list migration is still a reply.
    return [
        QueuedFollowUp(
            turn_id=current.next_turn_id or "",
            text=current.next_message,
            role=current.next_role,
            role_ids=current.next_role_ids,
            sender=(
                None if current.next_sender is None else Sender.model_validate(current.next_sender)
            ),
        )
    ]


def _set_queued(current: AgentChatConversation, items: list[QueuedFollowUp]) -> None:
    # Keep processed text for replay, but never project it into the scalar queue:
    # a worker rolled back to those fields must not start another reply for it.
    current.next_items = _QUEUED.dump_python(items, mode="json")
    waiting = [item for item in items if not item.receipt_processed]
    if not waiting:
        current.next_turn_id = current.next_message = current.next_role = None
        current.next_role_ids = []
        current.next_sender = None
        return
    current.next_turn_id = waiting[0].turn_id
    current.next_message = "\n\n".join(item.text for item in waiting)
    current.next_role = waiting[-1].role
    current.next_role_ids = waiting[-1].role_ids
    current.next_sender = _dumped(waiting[-1].sender)


def _processed_shadow(current: AgentChatConversation) -> list[QueuedFollowUp]:
    return [item for item in _QUEUED.validate_python(current.next_items) if item.receipt_processed]


def _row(current: AgentChatConversation) -> AgentChatConversationRow:
    """Expose the legacy queue's latest append or clear on every store read."""
    row = AgentChatConversationRow.model_validate(current)
    return row.model_copy(update={"next_items": [*_processed_shadow(current), *_queued(current)]})


async def queued_text_for_input(
    session: AsyncSession, *, tenant_id: uuid.UUID, session_id: str, key: str
) -> str | None:
    """The durable queued text for a harness input replayed by a new worker."""
    current = await session.scalar(
        select(AgentChatConversation).where(
            AgentChatConversation.tenant_id == tenant_id,
            AgentChatConversation.session_id == session_id,
        )
    )
    if current is None:
        return None
    for item in _QUEUED.validate_python(current.next_items):
        if item.offer_key == key:
            return item.text
    return None


async def recorded_taken(session: AsyncSession, session_id: str | None, key: str) -> bool:
    """The queued key matched a harness input event, even after a process restart."""
    if session_id is None:
        return False
    return (
        await session.scalar(
            select(Journal.sequence).where(
                Journal.session_id == session_id,
                or_(
                    (
                        (Journal.source_key == "selfhosted:taken:" + key)
                        & (Journal.event["type"].astext == "native.daimon.steer_taken")
                    ),
                    (
                        (Journal.event["type"].astext == "user.message")
                        & (Journal.event["payload"]["input_id"].astext == key)
                        & (Journal.event["native"]["event_type"].astext == "user_input")
                    ),
                ),
            )
        )
        is not None
    )


async def queued_offer_keys(
    session: AsyncSession, *, tenant_id: uuid.UUID, conversation_id: uuid.UUID
) -> tuple[str, ...]:
    """Snapshot keys for harness settlement outside the conversation row lock."""
    current = await session.scalar(
        select(AgentChatConversation).where(*_where(tenant_id, conversation_id))
    )
    if current is None:
        return ()
    return tuple(item.offer_key for item in _queued(current) if item.offer_key is not None)


async def _next_reply(
    session: AsyncSession, current: AgentChatConversation
) -> list[QueuedFollowUp]:
    _, waiting = await steering.partition_followups(
        _queued(current),
        lambda item: item.offer_key,
        recorded=lambda key: recorded_taken(session, current.session_id, key),
        receipt_processed=lambda item: item.receipt_processed,
        resolve_unsettled=False,
    )
    _set_queued(current, waiting)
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
    current = await session.scalar(
        select(AgentChatConversation).where(*_where(tenant_id, conversation_id)).with_for_update()
    )
    if current is None or current.status != "running" or current.archived_at is not None:
        return None
    _set_queued(
        current,
        [
            *_processed_shadow(current),
            *_queued(current),
            QueuedFollowUp(
                turn_id=turn_id,
                text=message,
                offer_key=offer_key,
                receipt_processed=receipt_processed,
                role=role,
                role_ids=list(role_ids),
                sender=sender,
            ),
        ],
    )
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
    if error is None:
        current.bundle_id = None
    shown = _settle(current, turn_id, cost_usd)
    waiting = await _next_reply(session, current)
    if waiting and current.archived_at is None:
        current.turn_id, current.message = current.next_turn_id, current.next_message
        current.role, current.role_ids = current.next_role, current.next_role_ids
        current.sender = current.next_sender
        current.next_turn_id = current.next_message = current.next_role = None
        current.next_sender = None
        current.next_role_ids = []
        current.next_items = []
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
        current.next_items = []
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
            next_items=[],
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
