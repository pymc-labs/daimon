"""Async store for agent_posted_messages: what each agent posted.

Rows come from the channel tools (`source='tool'`) and from the chat
adapters for what a turn posted (`source='turn'`, `'auto_thread'`) and for a
routine's result (`source='routine'`).

The channel tidy tools read this to decide whether a message is the calling
agent's own. Rows hold ids and a keyed HMAC of the text, never the text.
Rows older than the audit retention are removed with `prune_posts`.

No try/except anywhere in this module: exceptions propagate to the adapter
boundary. Callers own the transaction; every write ends with
`await session.flush()`.
"""

from __future__ import annotations

import uuid
from collections.abc import Collection
from dataclasses import dataclass
from datetime import datetime
from typing import Any, Literal, cast

from daimon.core._models import AgentPostedMessage
from pydantic import BaseModel, ConfigDict
from sqlalchemy import CursorResult, and_, delete, func, literal_column, select, update
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.sql.elements import ColumnClause

PostKind = Literal["message", "thread"]
PostSource = Literal["tool", "turn", "auto_thread", "routine", "workflow"]
# A turn's progress card, answer, notice or controls card, or a routine result.
PostRole = Literal["status", "answer", "notice", "controls", "routine"]


class AgentPostRow(BaseModel):
    model_config = ConfigDict(from_attributes=True, frozen=True)

    id: uuid.UUID
    tenant_id: uuid.UUID
    platform: str
    channel_id: str
    message_id: str
    parent_channel_id: str | None
    thread_ts: str | None
    kind: PostKind
    agent_id: uuid.UUID
    content_hmac: str | None
    source: PostSource
    requester_platform_user_id: str | None
    turn_card_intent_id: uuid.UUID | None
    role: PostRole | None = None
    delivery_id: uuid.UUID | None = None
    posted_at: datetime
    deleted_at: datetime | None


@dataclass(frozen=True)
class PostOwner:
    agent_id: uuid.UUID | None
    session_id: str | None


async def post_owner(
    session: AsyncSession, *, post: AgentPostRow | None, thread_id: str
) -> PostOwner:
    """Attribute feedback to its recorded post, never the latest thread writer."""
    if post is None:
        return PostOwner(None, None)
    if post.requester_platform_user_id is None:
        return PostOwner(post.agent_id, None)
    from daimon.core.ma_identity import derive_agent_uuid
    from daimon.core.stores.identity import find_platform_principal
    from daimon.core.stores.thread_sessions import get_live_thread_session

    principal = await find_platform_principal(
        session,
        tenant_id=post.tenant_id,
        platform=post.platform,
        external_id=post.requester_platform_user_id,
    )
    if principal is None:
        return PostOwner(post.agent_id, None)
    live = await get_live_thread_session(
        session,
        tenant_id=post.tenant_id,
        platform=post.platform,
        thread_id=thread_id,
        account_id=principal.account_id,
    )
    if (
        live is None
        or live.ma_agent_id is None
        or derive_agent_uuid(tenant_id=post.tenant_id, ma_agent_id=live.ma_agent_id)
        != post.agent_id
    ):
        return PostOwner(post.agent_id, None)
    return PostOwner(post.agent_id, live.ma_session_id)


async def record_post(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    platform: str,
    channel_id: str,
    message_id: str,
    agent_id: uuid.UUID,
    kind: PostKind = "message",
    parent_channel_id: str | None = None,
    thread_ts: str | None = None,
    content_hmac: str | None = None,
    source: PostSource = "tool",
    requester_platform_user_id: str | None = None,
    turn_card_intent_id: uuid.UUID | None = None,
    role: PostRole | None = None,
    delivery_id: uuid.UUID | None = None,
) -> None:
    """Record one post. A second record of the same target keeps the first owner."""
    await session.execute(
        pg_insert(AgentPostedMessage)
        .values(
            tenant_id=tenant_id,
            platform=platform,
            channel_id=channel_id,
            message_id=message_id,
            parent_channel_id=parent_channel_id,
            thread_ts=thread_ts,
            kind=kind,
            agent_id=agent_id,
            content_hmac=content_hmac,
            source=source,
            requester_platform_user_id=requester_platform_user_id,
            turn_card_intent_id=turn_card_intent_id,
            role=role,
            delivery_id=delivery_id,
        )
        .on_conflict_do_nothing(constraint="uq_agent_posted_messages_target")
    )
    await session.flush()


async def get_post(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    platform: str,
    channel_id: str,
    message_id: str,
    for_update: bool = False,
) -> AgentPostRow | None:
    """The live (not deleted) post at this target, whoever posted it."""
    stmt = select(AgentPostedMessage).where(
        AgentPostedMessage.tenant_id == tenant_id,
        AgentPostedMessage.platform == platform,
        AgentPostedMessage.channel_id == channel_id,
        AgentPostedMessage.message_id == message_id,
        AgentPostedMessage.deleted_at.is_(None),
    )
    if for_update:
        stmt = stmt.with_for_update()
    row = await session.scalar(stmt)
    return AgentPostRow.model_validate(row) if row is not None else None


async def parents_of(
    session: AsyncSession, *, tenant_id: uuid.UUID, channel_ids: Collection[str]
) -> frozenset[str]:
    """The parents an agent's own tool posts in `channel_ids` are recorded under.

    A deleted post counts: this asks where a thread sits, not what is still there.
    """
    if not channel_ids:
        return frozenset()
    rows = await session.scalars(
        select(AgentPostedMessage.parent_channel_id)
        .where(
            AgentPostedMessage.tenant_id == tenant_id,
            AgentPostedMessage.source == "tool",
            AgentPostedMessage.channel_id.in_(channel_ids),
            AgentPostedMessage.parent_channel_id.is_not(None),
        )
        .distinct()
    )
    return frozenset(p for p in rows if p is not None)


async def list_posts_in(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    platform: str,
    channel_id: str,
    message_ids: list[str],
) -> list[AgentPostRow]:
    """The live posts among `message_ids` in one channel."""
    if not message_ids:
        return []
    rows = await session.scalars(
        select(AgentPostedMessage).where(
            AgentPostedMessage.tenant_id == tenant_id,
            AgentPostedMessage.platform == platform,
            AgentPostedMessage.channel_id == channel_id,
            AgentPostedMessage.message_id.in_(message_ids),
            AgentPostedMessage.deleted_at.is_(None),
        )
    )
    return [AgentPostRow.model_validate(row) for row in rows.all()]


async def find_own_posts(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    platform: str,
    agent_id: uuid.UUID,
    message_id: str,
    limit: int = 2,
) -> list[AgentPostRow]:
    """`agent_id`'s live posts and threads with this id, in whichever channel: a post named
    by its id alone. A thread is its own row (`kind="thread"`), keyed by its parent, and
    comes before a message of the same id. More than one channel means the id alone does
    not say which post is meant."""
    rows = await session.scalars(
        select(AgentPostedMessage)
        .where(
            AgentPostedMessage.tenant_id == tenant_id,
            AgentPostedMessage.platform == platform,
            AgentPostedMessage.agent_id == agent_id,
            AgentPostedMessage.message_id == message_id,
            AgentPostedMessage.deleted_at.is_(None),
        )
        .order_by(AgentPostedMessage.kind.desc(), AgentPostedMessage.posted_at.desc())
        .limit(limit)
    )
    return [AgentPostRow.model_validate(row) for row in rows.all()]


async def list_recent_posts(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    platform: str,
    channel_id: str,
    agent_id: uuid.UUID,
    limit: int,
    thread_ts: str | None = None,
) -> list[AgentPostRow]:
    """`agent_id`'s newest live messages in one channel, newest first; with `thread_ts`,
    only that thread's root and replies."""
    in_thread = (
        []
        if thread_ts is None
        else [
            (AgentPostedMessage.thread_ts == thread_ts)
            | (AgentPostedMessage.message_id == thread_ts)
        ]
    )
    rows = await session.scalars(
        select(AgentPostedMessage)
        .where(
            AgentPostedMessage.tenant_id == tenant_id,
            AgentPostedMessage.platform == platform,
            AgentPostedMessage.channel_id == channel_id,
            AgentPostedMessage.agent_id == agent_id,
            AgentPostedMessage.kind == "message",
            AgentPostedMessage.deleted_at.is_(None),
            *in_thread,
        )
        .order_by(AgentPostedMessage.posted_at.desc(), AgentPostedMessage.message_id.desc())
        .limit(limit)
    )
    return [AgentPostRow.model_validate(row) for row in rows.all()]


async def list_reply_posts(session: AsyncSession, *, post: AgentPostRow) -> list[AgentPostRow]:
    """The live messages of `post`'s reply, newest first.

    A turn's reply is its posts in that channel, a routine's is one delivery's
    chunks, and any other post is a reply of its own.
    """
    if post.turn_card_intent_id is not None:
        group = (
            AgentPostedMessage.channel_id == post.channel_id,
            AgentPostedMessage.turn_card_intent_id == post.turn_card_intent_id,
        )
    elif post.delivery_id is not None:
        group = (AgentPostedMessage.delivery_id == post.delivery_id,)
    else:
        group = (AgentPostedMessage.id == post.id,)
    rows = await session.scalars(
        select(AgentPostedMessage)
        .where(
            AgentPostedMessage.tenant_id == post.tenant_id,
            AgentPostedMessage.platform == post.platform,
            AgentPostedMessage.agent_id == post.agent_id,
            AgentPostedMessage.kind == "message",
            AgentPostedMessage.deleted_at.is_(None),
            *group,
        )
        .order_by(AgentPostedMessage.posted_at.desc(), AgentPostedMessage.message_id.desc())
    )
    return [AgentPostRow.model_validate(row) for row in rows.all()]


async def set_post_hash(
    session: AsyncSession, *, post_id: uuid.UUID, content_hmac: str | None
) -> None:
    """After an edit: the hash of the text the message now carries."""
    await session.execute(
        update(AgentPostedMessage)
        .where(AgentPostedMessage.id == post_id)
        .values(content_hmac=content_hmac)
    )
    await session.flush()


async def set_post_role(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    platform: str,
    channel_id: str,
    message_id: str,
    role: PostRole,
) -> None:
    """A post edited into another role, such as a status card into the answer."""
    await session.execute(
        update(AgentPostedMessage)
        .where(
            AgentPostedMessage.tenant_id == tenant_id,
            AgentPostedMessage.platform == platform,
            AgentPostedMessage.channel_id == channel_id,
            AgentPostedMessage.message_id == message_id,
        )
        .values(role=role)
    )
    await session.flush()


async def mark_deleted(session: AsyncSession, *, post_ids: list[uuid.UUID], now: datetime) -> None:
    """Keep the row for the record; a deleted post is no longer anyone's to act on."""
    if not post_ids:
        return
    await session.execute(
        update(AgentPostedMessage).where(AgentPostedMessage.id.in_(post_ids)).values(deleted_at=now)
    )
    await session.flush()


def _requester_rows(tenant_id: uuid.UUID, platform: str, platform_user_id: str) -> Any:  # noqa: ANN401
    return (
        AgentPostedMessage.tenant_id == tenant_id,
        AgentPostedMessage.platform == platform,
        AgentPostedMessage.requester_platform_user_id == platform_user_id,
    )


async def count_requester(
    session: AsyncSession, *, tenant_id: uuid.UUID, platform: str, platform_user_id: str
) -> int:
    """How many recorded posts name this person as who asked (erasure preview)."""
    count = await session.scalar(
        select(func.count())
        .select_from(AgentPostedMessage)
        .where(*_requester_rows(tenant_id, platform, platform_user_id))
    )
    return count or 0


async def clear_requester(
    session: AsyncSession, *, tenant_id: uuid.UUID, platform: str, platform_user_id: str
) -> int:
    """Erasure: drop a person's id from the posts recorded for their turns and threads.

    The posts stay owned by their agent; with no requester, only a server admin
    (or the opener of the thread they are in) can have them tidied.
    """
    result = await session.execute(
        update(AgentPostedMessage)
        .where(*_requester_rows(tenant_id, platform, platform_user_id))
        .values(requester_platform_user_id=None)
    )
    await session.flush()
    return cast(CursorResult[Any], result).rowcount


async def prune_posts(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    older_than: datetime,
    limit: int | None = None,
) -> int:
    """Remove a tenant's post records older than the cutoff (`daimon audit prune`).

    A pruned post can no longer be tidied with the tools. With `limit` it removes at
    most that many, oldest first, for a batched sweep.
    """
    if older_than.utcoffset() is None:
        raise ValueError("older_than must include a timezone")
    condition = and_(
        AgentPostedMessage.tenant_id == tenant_id, AgentPostedMessage.posted_at < older_than
    )
    statement = delete(AgentPostedMessage).where(condition)
    if limit is not None:
        ctid: ColumnClause[Any] = literal_column("ctid")
        oldest = (
            select(ctid)
            .select_from(AgentPostedMessage)
            .where(condition)
            .order_by(AgentPostedMessage.posted_at)
            .limit(limit)
        )
        statement = delete(AgentPostedMessage).where(ctid.in_(oldest))
    result = await session.execute(statement)
    await session.flush()
    return cast(CursorResult[Any], result).rowcount
