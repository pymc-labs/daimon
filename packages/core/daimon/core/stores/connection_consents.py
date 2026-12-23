"""Consents: a person let one agent use their connections in one conversation.

A consent ends 24 hours after it was given, when the conversation gets a newer session, or
when the agent is blocked (`feature_values.set_feature_value` drops them). The key is the
person, the agent, the platform and the conversation, so none stands for another.
"""

from __future__ import annotations

import uuid
from dataclasses import asdict, dataclass
from datetime import datetime, timedelta
from typing import Any, Final, cast

from daimon.core._models import ConnectionConsent
from daimon.core.stores.thread_sessions import get_live_thread_session
from sqlalchemy import CursorResult, delete, func, select
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession

LASTS: Final = timedelta(hours=24)


@dataclass(frozen=True)
class ConsentKey:
    """Whose connections, for which agent (its Managed Agents id), in which conversation.
    All of it comes from the running turn, never from what a tool was given."""

    tenant_id: uuid.UUID
    account_id: uuid.UUID
    agent_id: str
    platform: str
    thread_id: str

    def __post_init__(self) -> None:
        if not (self.agent_id and self.platform and self.thread_id):
            raise ValueError("a consent names its agent, platform and conversation")


async def allow(session: AsyncSession, key: ConsentKey) -> None:
    """The person said yes, now. Their consents that ran out go."""
    await session.execute(
        delete(ConnectionConsent).where(
            ConnectionConsent.account_id == key.account_id,
            ConnectionConsent.allowed_at < func.now() - LASTS,
        )
    )
    stmt = insert(ConnectionConsent).values(**asdict(key))
    await session.execute(
        stmt.on_conflict_do_update(
            constraint="pk_connection_consents", set_={"allowed_at": func.now()}
        )
    )


async def is_allowed(session: AsyncSession, key: ConsentKey, *, now: datetime) -> bool:
    """Whether the consent stands at `now`. A conversation with no live session keeps it until
    it runs out."""
    allowed_at = await session.scalar(select(ConnectionConsent.allowed_at).filter_by(**asdict(key)))
    if allowed_at is None or now >= allowed_at + LASTS:
        return False
    live = await get_live_thread_session(
        session,
        tenant_id=key.tenant_id,
        platform=key.platform,
        thread_id=key.thread_id,
        account_id=key.account_id,
    )
    return live is None or live.created_at <= allowed_at


async def end_for_agent(session: AsyncSession, *, tenant_id: uuid.UUID, agent_id: str) -> None:
    """The agent is blocked: everyone is asked again if it is let back in."""
    await session.execute(
        delete(ConnectionConsent).filter_by(tenant_id=tenant_id, agent_id=agent_id)
    )


async def count_for_account(session: AsyncSession, *, account_id: uuid.UUID) -> int:
    counted = select(func.count()).select_from(ConnectionConsent).filter_by(account_id=account_id)
    return await session.scalar(counted) or 0


async def delete_for_account(
    session: AsyncSession, *, account_id: uuid.UUID, tenant_id: uuid.UUID | None = None
) -> int:
    """A privacy purge, or only `tenant_id`'s when the person left that workspace."""
    stmt = delete(ConnectionConsent).where(ConnectionConsent.account_id == account_id)
    if tenant_id is not None:
        stmt = stmt.where(ConnectionConsent.tenant_id == tenant_id)
    return cast(CursorResult[Any], await session.execute(stmt)).rowcount
