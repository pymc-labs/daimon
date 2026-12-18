"""Agent chat conversations with agents on another provider, and their report bundles.

A conversation runs one turn at a time (`turn_id`, `message`, its sender's `role` facts); a
message sent meanwhile that the running turn does not take waits as the one follow-up
(`next_turn_id`, `next_message`, `next_role`), later ones joined to it under the newest
sender's role facts. Every write names the turn it expects, so a
runner that lost its turn (resumed elsewhere, archived) changes nothing.
"""

from __future__ import annotations

import uuid
from collections.abc import Sequence
from datetime import datetime
from decimal import Decimal
from typing import Literal

from daimon.core._models import AgentChatBundle, AgentChatConversation
from pydantic import BaseModel, ConfigDict, TypeAdapter
from sqlalchemy import ColumnElement, Update, delete, select, update
from sqlalchemy.ext.asyncio import AsyncSession

ConversationStatus = Literal["running", "idle", "failed"]


class RequestCost(BaseModel):
    """One self-hosted model request's raw cost, before markup, as its newest `revision`
    prices it: None when nothing prices it; `estimated` while the provider has not measured
    it (the estimate of what it sent)."""

    model_config = ConfigDict(frozen=True)

    usd: Decimal | None
    estimated: bool
    revision: int


#: A turn's requests, by harness turn, then request id.
RequestCosts = dict[str, dict[str, RequestCost]]
_REQUEST_COSTS = TypeAdapter(RequestCosts)


def _total(costs: RequestCosts) -> Decimal | None:
    values = [cost.usd for requests in costs.values() for cost in requests.values()]
    if None in values:
        return None
    return sum((value for value in values if value is not None), Decimal(0))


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
    turn_started_at: datetime | None
    next_turn_id: str | None
    next_message: str | None
    next_role: str | None
    next_role_ids: list[str]
    cancel_requested: bool
    cost_usd: Decimal | None
    request_costs: RequestCosts
    error: str | None
    runner_seen_at: datetime | None
    created_at: datetime
    updated_at: datetime
    archived_at: datetime | None

    @property
    def cost_estimated(self) -> bool:
        """Whether `cost_usd` counts the estimate of a request not measured yet."""
        return any(
            c.estimated for requests in self.request_costs.values() for c in requests.values()
        )


class AgentChatBundleRow(BaseModel):
    model_config = ConfigDict(frozen=True, from_attributes=True)

    id: uuid.UUID
    tenant_id: uuid.UUID
    agent_id: str
    sha256: str
    content: bytes
    expires_at: datetime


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
    return AgentChatConversationRow.model_validate(row)


async def get(
    session: AsyncSession, *, tenant_id: uuid.UUID, conversation_id: uuid.UUID
) -> AgentChatConversationRow | None:
    row = await session.scalar(
        select(AgentChatConversation).where(*_where(tenant_id, conversation_id))
    )
    return None if row is None else AgentChatConversationRow.model_validate(row)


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
    return [AgentChatConversationRow.model_validate(row) for row in rows]


async def _updated(session: AsyncSession, statement: Update) -> AgentChatConversationRow | None:
    row = await session.scalar(
        statement.returning(AgentChatConversation).execution_options(synchronize_session="fetch")
    )
    return None if row is None else AgentChatConversationRow.model_validate(row)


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
            turn_started_at=now,
            cancel_requested=False,
            cost_usd=None,
            request_costs={},
            error=None,
            runner_seen_at=now,
            updated_at=now,
        ),
    )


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
) -> AgentChatConversationRow | None:
    """Queue `message` behind the running turn, joined to a follow-up already waiting (whose
    turn id it keeps); None when no turn runs or it is archived."""
    current = await session.scalar(
        select(AgentChatConversation).where(*_where(tenant_id, conversation_id)).with_for_update()
    )
    if current is None or current.status != "running" or current.archived_at is not None:
        return None
    if current.next_message is None:
        current.next_turn_id, current.next_message = turn_id, message
    else:
        current.next_message = f"{current.next_message}\n\n{message}"
    current.next_role, current.next_role_ids = role, list(role_ids)
    current.updated_at = now
    await session.flush()
    return AgentChatConversationRow.model_validate(current)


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
    if current.next_message is not None and current.archived_at is None:
        current.turn_id, current.message = current.next_turn_id, current.next_message
        current.role, current.role_ids = current.next_role, current.next_role_ids
        current.next_turn_id = current.next_message = current.next_role = None
        current.next_role_ids = []
        current.turn_started_at = current.runner_seen_at = now
        current.cost_usd = current.error = None
        current.request_costs = {}
        current.cancel_requested = False
    else:
        current.status = "idle" if error is None else "failed"
        current.message = current.next_turn_id = current.next_message = current.next_role = None
        current.next_role_ids = []
        # A self-hosted turn's cost is its requests' (`note_request_cost`).
        costs = _REQUEST_COSTS.validate_python(current.request_costs)
        current.cost_usd, current.error = (_total(costs) if costs else cost_usd), error
        current.cancel_requested = False
    current.updated_at = now
    await session.flush()
    return AgentChatConversationRow.model_validate(current)


async def set_cost(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    conversation_id: uuid.UUID,
    turn_id: str,
    cost_usd: Decimal,
) -> bool:
    """A turn's cost settled after it ended; False once another turn started. A turn of
    self-hosted requests takes theirs instead (`note_request_cost`)."""
    result = await _updated(
        session,
        update(AgentChatConversation)
        .where(
            *_where(tenant_id, conversation_id),
            AgentChatConversation.turn_id == turn_id,
            AgentChatConversation.status != "running",
            AgentChatConversation.request_costs == {},
        )
        .values(cost_usd=cost_usd),
    )
    return result is not None


async def note_request_cost(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    session_id: str,
    turn_id: str,
    request_id: str,
    cost: RequestCost,
    running: bool,
) -> None:
    """A self-hosted request's cost in the conversation whose session ran it, read by any
    process: one of the running turn (`running`) joins that turn's requests; another of a
    harness turn the latest turn ran replaces an older revision, and an ended turn's cost
    follows. A request of an earlier turn changes nothing."""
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
        return
    costs = _REQUEST_COSTS.validate_python(row.request_costs)
    requests = costs.get(turn_id)
    if requests is None and not (running and row.status == "running"):
        return
    prior = (requests or {}).get(request_id)
    if prior is not None and prior.revision > cost.revision:
        return
    costs[turn_id] = {**(requests or {}), request_id: cost}
    row.request_costs = _REQUEST_COSTS.dump_python(costs, mode="json")
    if row.status != "running":
        row.cost_usd = _total(costs)
    await session.flush()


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
        .values(archived_at=now, next_turn_id=None, next_message=None, updated_at=now),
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


async def delete_expired_bundles(session: AsyncSession, *, now: datetime) -> int:
    result = await session.execute(delete(AgentChatBundle).where(AgentChatBundle.expires_at <= now))
    return int(getattr(result, "rowcount", 0) or 0)
