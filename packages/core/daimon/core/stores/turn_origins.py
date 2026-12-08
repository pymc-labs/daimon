"""Short-lived, caller-bound control contexts for platform turns."""

from __future__ import annotations

import uuid
from datetime import datetime
from typing import Any, cast

from daimon.core._models import TurnOrigin
from daimon.core.ids import AccountId, Platform, TenantId
from daimon.core.stores.domain import Role, TurnOriginRow, TurnStarter
from daimon.core.stores.mux_state import require_lease
from mux.state.lease import Lease
from sqlalchemy import CursorResult, delete, select, text, update
from sqlalchemy.ext.asyncio import AsyncSession


async def create_origin(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    account_id: uuid.UUID,
    platform: str,
    parent_channel_id: str,
    thread_id: str,
    responder_ma_agent_id: str,
    responder_name: str,
    configuration_target_ma_agent_id: str | None,
    configuration_target_name: str | None,
    role: Role,
    expires_at: datetime,
    now: datetime,
    sender_foreign: bool,
    shared_channel: bool,
    is_setup: bool = False,
    attended: bool = True,
    chat_session_id: str | None = None,
    platform_channel_id: str | None = None,
    platform_message_id: str | None = None,
    helper_of: uuid.UUID | None = None,
    helper_key: str | None = None,
    own_dm_reach: bool = False,
    public_thread: bool = False,
    origin_id: uuid.UUID | None = None,
    started_by: TurnStarter | None = None,
) -> TurnOriginRow:
    """``origin_id`` is given only for a wake's turn (`daimon.core.turn_origin.wake_turn`)."""
    await session.execute(delete(TurnOrigin).where(TurnOrigin.expires_at <= now))
    origin = TurnOrigin(
        id=origin_id or uuid.uuid4(),
        is_setup=is_setup,
        attended=attended,
        chat_session_id=chat_session_id,
        sender_foreign=sender_foreign,
        shared_channel=shared_channel,
        created_at=now,
        tenant_id=tenant_id,
        account_id=account_id,
        platform=platform,
        parent_channel_id=parent_channel_id,
        thread_id=thread_id,
        responder_ma_agent_id=responder_ma_agent_id,
        responder_name=responder_name,
        configuration_target_ma_agent_id=configuration_target_ma_agent_id,
        configuration_target_name=configuration_target_name,
        role=role.value,
        expires_at=expires_at,
        platform_channel_id=platform_channel_id,
        platform_message_id=platform_message_id,
        helper_of=helper_of,
        helper_key=helper_key,
        own_dm_reach=own_dm_reach,
        public_thread=public_thread,
        started_by=started_by,
    )
    session.add(origin)
    await session.flush()
    return TurnOriginRow.model_validate(origin)


async def get_active_origin(
    session: AsyncSession,
    *,
    origin_id: uuid.UUID,
    tenant_id: uuid.UUID,
    account_id: uuid.UUID,
    platform: str,
    now: datetime,
    for_update: bool = False,
) -> TurnOriginRow | None:
    statement = select(TurnOrigin).where(
        TurnOrigin.id == origin_id,
        TurnOrigin.tenant_id == tenant_id,
        TurnOrigin.account_id == account_id,
        TurnOrigin.platform == platform,
        TurnOrigin.expires_at > now,
    )
    if for_update:
        statement = statement.with_for_update()
    origin = await session.scalar(statement)
    return TurnOriginRow.model_validate(origin) if origin is not None else None


async def get_live_origin(
    session: AsyncSession,
    *,
    origin_id: uuid.UUID,
    tenant_id: uuid.UUID,
    platform: str,
    now: datetime,
) -> TurnOriginRow | None:
    """A live origin by its server-side id alone; callers take the account from the row."""
    origin = await session.scalar(
        select(TurnOrigin).where(
            TurnOrigin.id == origin_id,
            TurnOrigin.tenant_id == tenant_id,
            TurnOrigin.platform == platform,
            TurnOrigin.expires_at > now,
        )
    )
    return TurnOriginRow.model_validate(origin) if origin is not None else None


async def get_session_origin(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    account_id: uuid.UUID,
    platform: str,
    chat_session_id: str,
    now: datetime,
) -> TurnOriginRow | None:
    """Resolve exactly one live origin bound to the signed execution grant."""
    rows = list(
        await session.scalars(
            select(TurnOrigin)
            .where(
                TurnOrigin.tenant_id == tenant_id,
                TurnOrigin.account_id == account_id,
                TurnOrigin.platform == platform,
                TurnOrigin.chat_session_id == chat_session_id,
                TurnOrigin.expires_at > now,
            )
            .limit(2)
        )
    )
    return TurnOriginRow.model_validate(rows[0]) if len(rows) == 1 else None


async def session_origins(
    session: AsyncSession,
    *,
    tenant_id: TenantId,
    account_id: AccountId,
    platform: Platform,
    chat_session_id: str,
    now: datetime,
) -> list[TurnOriginRow]:
    """Every live origin bound to the signed execution grant: none, one or several.

    `get_session_origin`'s query without its limit, for a caller that must tell no
    origin from more than one (both are None there).
    """
    rows = await session.scalars(
        select(TurnOrigin).where(
            TurnOrigin.tenant_id == tenant_id,
            TurnOrigin.account_id == account_id,
            TurnOrigin.platform == platform,
            TurnOrigin.chat_session_id == chat_session_id,
            TurnOrigin.expires_at > now,
        )
    )
    return [TurnOriginRow.model_validate(row) for row in rows]


async def thread_requester_accounts(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    platform: str,
    thread_id: str,
    now: datetime,
) -> set[uuid.UUID]:
    """Everyone who took a turn in one thread recently (an origin not yet expired)."""
    rows = await session.scalars(
        select(TurnOrigin.account_id)
        .where(
            TurnOrigin.tenant_id == tenant_id,
            TurnOrigin.platform == platform,
            TurnOrigin.thread_id == thread_id,
            TurnOrigin.expires_at > now,
        )
        .distinct()
    )
    return set(rows)


async def list_active_origins(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    account_id: uuid.UUID,
    platform: str,
    now: datetime,
) -> list[TurnOriginRow]:
    """Every turn of this caller running now, oldest first."""
    rows = await session.scalars(
        select(TurnOrigin)
        .where(
            TurnOrigin.tenant_id == tenant_id,
            TurnOrigin.account_id == account_id,
            TurnOrigin.platform == platform,
            TurnOrigin.expires_at > now,
        )
        .order_by(TurnOrigin.created_at, TurnOrigin.id)
    )
    return [TurnOriginRow.model_validate(row) for row in rows]


async def update_origin_target(
    session: AsyncSession,
    *,
    origin_id: uuid.UUID,
    configuration_target_ma_agent_id: str,
    configuration_target_name: str,
) -> TurnOriginRow:
    origin = (
        await session.execute(
            update(TurnOrigin)
            .where(TurnOrigin.id == origin_id)
            .values(
                configuration_target_ma_agent_id=configuration_target_ma_agent_id,
                configuration_target_name=configuration_target_name,
            )
            .returning(TurnOrigin)
        )
    ).scalar_one()
    return TurnOriginRow.model_validate(origin)


async def mark_serving_helpers(
    session: AsyncSession, *, origin_id: uuid.UUID, self_helpers: bool = False
) -> None:
    await session.execute(
        update(TurnOrigin)
        .where(TurnOrigin.id == origin_id)
        .values(serves_helpers=True, self_helpers=self_helpers)
    )


async def bind_origin_session(
    session: AsyncSession,
    *,
    origin_id: uuid.UUID,
    chat_session_id: str | None,
    human_invocation: bool | None = None,
    memory_read_only: bool | None = None,
    attended: bool | None = None,
    lease: Lease | None = None,
) -> None:
    """Bind the live execution to its server-prepared session's signed grant."""
    if chat_session_id is not None:
        if lease is not None:
            await require_lease(session, lease)
        # Session reuse after a crashed turn must not retain its attended origin.
        # Serialize binders for the grant so two origins cannot both gain it.
        await session.execute(
            text("SELECT pg_advisory_xact_lock(hashtextextended(:key, 0))"),
            {"key": f"turn-origin-session:{chat_session_id}"},
        )
        await session.execute(
            update(TurnOrigin)
            .where(TurnOrigin.chat_session_id == chat_session_id, TurnOrigin.id != origin_id)
            .values(chat_session_id=None)
        )
    values: dict[str, Any] = {
        "chat_session_id": chat_session_id,
    }
    # Native runtimes rebind the signed grant without changing its admission stamp.
    if chat_session_id is None or memory_read_only is not None:
        values["memory_read_only"] = memory_read_only if chat_session_id is not None else None
    if attended is not None:
        values["attended"] = TurnOrigin.attended & attended
    if human_invocation is not None:
        values["human_invocation"] = human_invocation
    await session.execute(update(TurnOrigin).where(TurnOrigin.id == origin_id).values(**values))


async def mark_reach_read(session: AsyncSession, *, origin_id: uuid.UUID) -> bool:
    """Record that this turn read a limited room through own-DM reach.

    False when the origin is gone. The mark is never cleared while the origin lives.
    """
    result = await session.execute(
        update(TurnOrigin).where(TurnOrigin.id == origin_id).values(reach_read=True)
    )
    return cast(CursorResult[Any], result).rowcount == 1


async def delete_origin(
    session: AsyncSession,
    *,
    origin_id: uuid.UUID,
) -> None:
    await session.execute(delete(TurnOrigin).where(TurnOrigin.id == origin_id))


async def request_thread_archive(
    session: AsyncSession, *, origin_id: uuid.UUID, thread_id: str, now: datetime
) -> bool:
    """Ask for this live turn's own thread to be archived when the turn ends.

    False when the origin is gone (the turn ended) or runs in another thread.
    """
    result = await session.execute(
        update(TurnOrigin)
        .where(
            TurnOrigin.id == origin_id,
            TurnOrigin.thread_id == thread_id,
            TurnOrigin.expires_at > now,
        )
        .values(archive_requested_at=now)
    )
    await session.flush()
    return cast(CursorResult[Any], result).rowcount == 1


async def thread_archive_requested(session: AsyncSession, *, origin_id: uuid.UUID) -> bool:
    """Whether the agent asked, during this turn, to archive the turn's thread."""
    requested = await session.scalar(
        select(TurnOrigin.archive_requested_at).where(TurnOrigin.id == origin_id)
    )
    return requested is not None
