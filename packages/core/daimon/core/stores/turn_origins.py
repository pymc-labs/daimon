"""Short-lived, caller-bound control contexts for platform turns."""

from __future__ import annotations

import uuid
from collections.abc import Callable
from datetime import datetime
from typing import Any, Literal, cast

from daimon.core._models import PlatformPrincipal, TurnOrigin
from daimon.core.session_fence_retry import try_fence
from daimon.core.stores import check_persisted_read, read_persisted_columns
from daimon.core.stores.domain import ReadStamp, Role, TurnOriginRow
from daimon.core.stores.mux_state import current_lease, require_lease
from mux.errors import ScopeViolation
from mux.state.lease import Lease, StaleFence
from pydantic import ValidationError
from sqlalchemy import (
    ColumnElement,
    CursorResult,
    DateTime,
    Text,
    and_,
    case,
    delete,
    func,
    literal,
    or_,
    select,
    text,
    update,
)
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from sqlalchemy.sql.selectable import ScalarSelect


def _confirmed(check: Callable[[], bool] | None) -> bool:
    try:
        return check is not None and check() is True
    except Exception:
        return False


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
    direct_mention_message_id: str | None = None,
    direct_mention_user_id: str | None = None,
    mention_check: Callable[[], bool] | None = None,
    helper_of: uuid.UUID | None = None,
    helper_key: str | None = None,
    own_dm_reach: bool = False,
    public_thread: bool = False,
    origin_id: uuid.UUID | None = None,
) -> TurnOriginRow:
    """``origin_id`` is given only for a wake's turn (`daimon.core.turn_origin.wake_turn`)."""
    await session.execute(delete(TurnOrigin).where(TurnOrigin.expires_at <= now))
    if attended and direct_mention_message_id is not None and not _confirmed(mention_check):
        direct_mention_message_id = None
    original_author = (
        direct_mention_user_id
        if attended
        and direct_mention_message_id
        and direct_mention_message_id.strip()
        and direct_mention_message_id == platform_message_id
        and direct_mention_user_id
        and direct_mention_user_id.strip()
        and platform == "discord"
        and public_thread
        and not shared_channel
        and not sender_foreign
        and not is_setup
        and helper_of is None
        and helper_key is None
        else None
    )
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
        direct_mention_message_id=direct_mention_message_id if attended else None,
        direct_mention_user_id=original_author,
        helper_of=helper_of,
        helper_key=helper_key,
        own_dm_reach=own_dm_reach,
        public_thread=public_thread,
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


async def get_executing_origin(
    session: AsyncSession,
    *,
    origin_id: uuid.UUID,
    tenant_id: uuid.UUID,
    account_id: uuid.UUID,
    now: datetime,
) -> TurnOriginRow | None:
    """The executing turn's own origin, on whatever platform it started: a chat app,
    the web app or the operator's CLI."""
    origin = await session.scalar(
        select(TurnOrigin).where(
            TurnOrigin.id == origin_id,
            TurnOrigin.tenant_id == tenant_id,
            TurnOrigin.account_id == account_id,
            TurnOrigin.expires_at > now,
        )
    )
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
    platform: str | None,
    chat_session_id: str,
    now: datetime,
) -> TurnOriginRow | None:
    """Resolve exactly one live origin bound to the signed execution grant.

    `platform` None finds it wherever the turn runs: one person's grant can be on the web.
    """
    rows = list(
        await session.scalars(
            select(TurnOrigin)
            .where(
                TurnOrigin.tenant_id == tenant_id,
                TurnOrigin.account_id == account_id,
                *(() if platform is None else (TurnOrigin.platform == platform,)),
                TurnOrigin.chat_session_id == chat_session_id,
                TurnOrigin.expires_at > now,
            )
            .limit(2)
        )
    )
    return TurnOriginRow.model_validate(rows[0]) if len(rows) == 1 else None


async def lock_origin_grant(session: AsyncSession, *, grant: str) -> None:
    await try_fence(
        session,
        f"turn-origin-session:{grant}",
        shared=True,
        schema_scoped=False,
        timeout_s=20.0,
    )


async def read_execution_origin(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    account_id: uuid.UUID,
    grant: str,
    lock: Literal["none", "share", "update"],
) -> TurnOriginRow | Literal["missing", "expired", "invalid"]:
    if lock not in ("none", "share", "update"):
        raise ValueError("invalid origin lock mode")
    scope = (
        TurnOrigin.tenant_id == tenant_id,
        TurnOrigin.account_id == account_id,
        TurnOrigin.platform == "discord",
        TurnOrigin.chat_session_id == grant,
    )
    columns = TurnOrigin.__table__.c
    live = (
        select(*(columns[name] for name in TurnOriginRow.model_fields))
        .where(*scope, TurnOrigin.expires_at > func.clock_timestamp())
        .order_by(TurnOrigin.id.asc())
        .limit(2)
    )
    statement = live if lock == "none" else live.with_for_update(read=lock == "share")
    rows = (await read_persisted_columns(session, statement, reject_new=True)).mappings().all()
    if len(rows) == 1 and lock != "none":
        locked_id = rows[0]["id"]
        rows = (await read_persisted_columns(session, live, reject_new=True)).mappings().all()
        if len(rows) == 1 and rows[0]["id"] != locked_id:
            return "invalid"
    if len(rows) > 1:
        return "invalid"
    if not rows:
        expired = select(TurnOrigin.id).where(
            *scope, TurnOrigin.expires_at <= func.clock_timestamp()
        )
        found = await read_persisted_columns(session, select(expired.exists()), reject_new=True)
        return "expired" if found.scalar_one() else "missing"
    try:
        return TurnOriginRow.model_validate(rows[0])
    except ValidationError:
        return "invalid"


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


def _stamp_clock() -> ScalarSelect[datetime]:
    clock = (
        select(func.clock_timestamp(type_=DateTime(timezone=True)).label("sampled_at"))
        .cte("stamp_clock")
        .prefix_with("MATERIALIZED")
    )
    return select(clock.c.sampled_at).scalar_subquery()


def _eligible_principal(
    *,
    active: Lease,
    now: ColumnElement[datetime],
    attended: ColumnElement[bool],
    human: ColumnElement[bool],
    private_owner_id: str | None = None,
    private_user_id: str | None = None,
) -> ScalarSelect[uuid.UUID]:
    origin = TurnOrigin
    principal = PlatformPrincipal
    slot = active.slot
    assert slot.account_id is not None
    if private_user_id is not None:
        place = (
            origin.thread_id.startswith("dm:"),
            origin.own_dm_reach.is_(True),
            origin.public_thread.is_(False),
            origin.platform_message_id.is_not(None),
            func.btrim(origin.platform_message_id) != "",
            origin.platform_channel_id == origin.parent_channel_id,
            origin.direct_mention_message_id.is_(None),
            origin.direct_mention_user_id.is_(None),
        )
        user = literal(private_user_id)
    elif private_owner_id is not None:
        place = (
            origin.parent_channel_id == origin.thread_id,
            origin.thread_id.startswith("dm:"),
            origin.own_dm_reach.is_(True),
            origin.public_thread.is_(False),
            origin.platform_message_id.is_(None),
            origin.direct_mention_message_id.is_(None),
            origin.direct_mention_user_id.is_(None),
        )
        user = literal(private_owner_id)
    else:
        place = (
            origin.direct_mention_message_id.is_not(None),
            origin.platform_message_id.is_not(None),
            origin.direct_mention_message_id == origin.platform_message_id,
            func.btrim(origin.direct_mention_message_id) != "",
            origin.direct_mention_user_id.is_not(None),
            func.btrim(origin.direct_mention_user_id) != "",
            origin.public_thread.is_(True),
        )
        user = origin.direct_mention_user_id
    return (
        select(principal.id)
        .where(
            origin.tenant_id == uuid.UUID(slot.tenant_id),
            origin.account_id == uuid.UUID(slot.account_id),
            origin.platform == "discord",
            origin.thread_id == slot.thread.thread_id,
            *place,
            attended,
            human,
            origin.shared_channel.is_(False),
            origin.sender_foreign.is_(False),
            origin.is_setup.is_(False),
            origin.helper_of.is_(None),
            origin.helper_key.is_(None),
            origin.expires_at > now,
            literal(active.expires_at, type_=DateTime(timezone=True)) > now,
            principal.tenant_id == origin.tenant_id,
            principal.platform == "discord",
            principal.external_id == user,
            principal.account_id == origin.account_id,
            principal.foreign_home_id.is_(None),
        )
        .correlate(origin)
        .scalar_subquery()
    )


async def read_stamp_in(
    session: AsyncSession,
    *,
    origin_id: uuid.UUID,
    grant: str,
    lease: Lease,
) -> ReadStamp | None:
    """Read evidence as seen by the caller's transaction, including its own flushed writes."""
    slot = lease.slot
    if (
        slot.account_id is None
        or slot.thread.channel.platform != "discord"
        or not grant.strip()
        or not lease.holder.strip()
        or not lease.turn_id.strip()
        or lease.fence <= 0
    ):
        return None
    try:
        uuid.UUID(slot.tenant_id)
        uuid.UUID(slot.account_id)
    except ValueError:
        return None
    current = await current_lease(session, slot, lock=False, expected=lease)
    if isinstance(current, str):
        return None
    active, _ = current
    principal = _eligible_principal(
        active=active,
        now=_stamp_clock(),
        attended=TurnOrigin.attended.is_(True),
        human=TurnOrigin.human_invocation.is_(True),
    )
    selected = await read_persisted_columns(
        session,
        select(
            TurnOrigin.id,
            TurnOrigin.direct_mention_message_id,
            TurnOrigin.direct_mention_user_id,
            principal,
            TurnOrigin.chat_session_id,
            TurnOrigin.lease_holder,
            TurnOrigin.lease_fence,
        ).where(
            TurnOrigin.id == origin_id,
            TurnOrigin.chat_session_id == grant,
            TurnOrigin.lease_holder == active.holder,
            TurnOrigin.lease_fence == active.fence,
        ),
        reject_new=True,
    )
    row = selected.one_or_none()
    if row is None:
        return None
    origin, message, author, principal_id, binding, holder, fence = row
    if any(value is None for value in row):
        return None
    return ReadStamp(origin, message, author, principal_id, binding, holder, fence)


async def committed_read_stamp(
    sessions: async_sessionmaker[AsyncSession],
    *,
    origin_id: uuid.UUID,
    grant: str,
    lease: Lease,
) -> tuple[str, str, int] | None:
    """Confirm a published stamp after waiting for its exact origin row."""
    slot = lease.slot
    if slot.account_id is None or slot.thread.channel.platform != "discord":
        return None
    try:
        async with sessions() as db:
            await require_lease(db, lease)
            found = await db.scalar(
                select(TurnOrigin.id)
                .where(
                    TurnOrigin.id == origin_id,
                    TurnOrigin.chat_session_id == grant,
                    TurnOrigin.lease_holder == lease.holder,
                    TurnOrigin.lease_fence == lease.fence,
                    TurnOrigin.tenant_id == uuid.UUID(slot.tenant_id),
                    TurnOrigin.account_id == uuid.UUID(slot.account_id),
                    TurnOrigin.platform == "discord",
                    TurnOrigin.thread_id == slot.thread.thread_id,
                )
                .with_for_update(read=True, of=TurnOrigin)
            )
            if found is None:
                return None
            stamp = await read_stamp_in(db, origin_id=origin_id, grant=grant, lease=lease)
            return (stamp.grant, stamp.holder, stamp.fence) if stamp is not None else None
    except Exception:
        return None


async def revoke_origin_read_stamp(
    session: AsyncSession,
    *,
    origin_id: uuid.UUID,
    expected_binding: tuple[str, str, int],
    hosted: bool = False,
) -> None:
    """Withdraw signed-read evidence without changing execution ownership.

    The platform message and any release record survive Stop.
    """
    grant, holder, fence = expected_binding
    private = TurnOrigin.thread_id.startswith("dm:")
    await session.execute(
        update(TurnOrigin)
        .where(
            TurnOrigin.id == origin_id,
            TurnOrigin.chat_session_id == grant,
            TurnOrigin.lease_holder == holder,
            TurnOrigin.lease_fence == fence,
            or_(TurnOrigin.direct_mention_message_id.is_not(None), private),
        )
        .values(
            direct_mention_message_id=None,
            # Keep the stamped holder as evidence that Stop withdrew a hosted DM stamp.
            lease_holder=TurnOrigin.lease_holder
            if hosted
            else case((private, None), else_=TurnOrigin.lease_holder),
            lease_fence=case((private, None), else_=TurnOrigin.lease_fence),
        )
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
    direct_mention_message_id: str | None = None,
    direct_mention_user_id: str | None = None,
    mention_check: Callable[[], bool] | None = None,
    private_owner_id: str | None = None,
    private_user_id: str | None = None,
    expected_binding: tuple[str, str, int] | None = None,
) -> tuple[str, str, int] | None:
    """Return a provisional cleanup key. Only committed_read_stamp proves publication."""
    active = None
    private_routine = (
        private_owner_id is not None and attended is False and human_invocation is False
    )
    private_live = (
        private_user_id is not None
        and bool(private_user_id.strip())
        and private_owner_id is None
        and direct_mention_message_id is None
        and direct_mention_user_id is None
        and attended is True
        and human_invocation is True
    )
    mention = (
        direct_mention_message_id is not None
        and direct_mention_user_id is not None
        and attended is True
        and human_invocation is True
    )
    if lease is not None:
        if (
            chat_session_id
            and chat_session_id.strip()
            and (private_routine or private_live or mention)
            and lease.slot.account_id is not None
            and lease.slot.thread.channel.platform == "discord"
        ):
            try:
                current = await current_lease(session, lease.slot, lock=True, expected=lease)
            except ScopeViolation as exc:
                raise StaleFence(lease.slot.describe(), lease.fence) from exc
            if isinstance(current, str):
                raise StaleFence(lease.slot.describe(), lease.fence)
            active, _ = current
        else:
            await require_lease(session, lease)
    if chat_session_id is not None:
        await session.execute(
            text("SELECT pg_advisory_xact_lock(hashtextextended(:key, 0))"),
            {"key": f"turn-origin-session:{chat_session_id}"},
        )
    values: dict[str, Any] = {"chat_session_id": chat_session_id}
    if chat_session_id is None or memory_read_only is not None:
        values["memory_read_only"] = memory_read_only if chat_session_id is not None else None
    if attended is not None:
        values["attended"] = TurnOrigin.attended & attended
    if human_invocation is not None:
        values["human_invocation"] = human_invocation
    target = update(TurnOrigin).where(TurnOrigin.id == origin_id)
    displaced = (
        update(TurnOrigin)
        .where(TurnOrigin.chat_session_id == chat_session_id, TurnOrigin.id != origin_id)
        .values(chat_session_id=None, lease_holder=None, lease_fence=None)
    )
    if lease is not None:
        if chat_session_id is not None:
            await session.execute(displaced)
        values.update(lease_holder=None, lease_fence=None)
        if active is not None:
            locked = await session.scalar(
                select(TurnOrigin.id)
                .where(TurnOrigin.id == origin_id)
                .with_for_update(key_share=True)
            )
            if locked is None:
                return None
        if active is not None and (private_routine or private_live):
            stamp = _eligible_principal(
                active=active,
                now=_stamp_clock(),
                private_owner_id=private_owner_id,
                private_user_id=private_user_id,
                attended=TurnOrigin.attended.is_(private_live),
                human=literal(True) if private_live else TurnOrigin.human_invocation.is_not(True),
            ).is_not(None)
        elif active is not None and mention and _confirmed(mention_check):
            assert direct_mention_message_id is not None and direct_mention_user_id is not None
            principal = _eligible_principal(
                active=active,
                now=_stamp_clock(),
                attended=and_(TurnOrigin.attended.is_(True), literal(attended is True)),
                human=literal(human_invocation is True),
            )
            stamp = and_(
                TurnOrigin.direct_mention_message_id == direct_mention_message_id,
                TurnOrigin.direct_mention_user_id == direct_mention_user_id,
                principal.is_not(None),
            )
        else:
            await session.execute(target.values(**values))
            return None
        values["lease_holder"] = case((stamp, active.holder))
        values["lease_fence"] = case((stamp, active.fence))
    elif chat_session_id is not None:
        # A native rebind cannot move a stamped origin onto another grant.
        target = target.where(
            TurnOrigin.lease_holder.is_(None) | (TurnOrigin.chat_session_id == chat_session_id)
        )
    elif expected_binding is not None:
        expected_grant, expected_holder, expected_fence = expected_binding
        target = target.where(
            TurnOrigin.chat_session_id == expected_grant,
            or_(
                and_(
                    TurnOrigin.lease_holder == expected_holder,
                    TurnOrigin.lease_fence == expected_fence,
                ),
                # Stop may have already withdrawn this private binding's stamp.
                and_(
                    TurnOrigin.thread_id.startswith("dm:"),
                    or_(
                        TurnOrigin.lease_holder.is_(None),
                        TurnOrigin.lease_holder == expected_holder,
                    ),
                    TurnOrigin.lease_fence.is_(None),
                ),
            ),
        )
        values["lease_holder"] = None
        values["lease_fence"] = None
    else:
        target = target.where(TurnOrigin.lease_holder.is_(None))
    if chat_session_id is None:
        await session.execute(target.values(**values))
        return None

    bound = (
        await session.execute(
            target.values(**values).returning(TurnOrigin.lease_holder, TurnOrigin.lease_fence)
        )
    ).one_or_none()
    if bound is None:
        return None
    if lease is None:
        await session.execute(displaced)
        return None
    holder, fence = bound
    if holder is None or fence is None:
        return None
    return chat_session_id, holder, fence


async def mark_reach_read(session: AsyncSession, *, origin_id: uuid.UUID) -> bool:
    """Record that this turn read a limited room through own-DM reach.

    False when the origin is gone. The mark is never cleared while the origin lives.
    """
    result = await session.execute(
        update(TurnOrigin).where(TurnOrigin.id == origin_id).values(reach_read=True)
    )
    return cast(CursorResult[Any], result).rowcount == 1


def _original_release_identity(
    *,
    origin_id: uuid.UUID,
    tenant_id: uuid.UUID,
    account_id: uuid.UUID,
    parent_channel_id: str,
    thread_id: str,
    message_id: str,
    author_id: str,
) -> tuple[ColumnElement[bool], ...] | None:
    if parent_channel_id == thread_id or not all(
        value.strip() for value in (parent_channel_id, thread_id, message_id, author_id)
    ):
        return None
    return (
        TurnOrigin.id == origin_id,
        TurnOrigin.tenant_id == tenant_id,
        TurnOrigin.account_id == account_id,
        TurnOrigin.platform == "discord",
        TurnOrigin.parent_channel_id == parent_channel_id,
        TurnOrigin.thread_id == thread_id,
        TurnOrigin.platform_message_id == message_id,
        TurnOrigin.direct_mention_user_id == author_id,
        TurnOrigin.public_thread.is_(True),
        TurnOrigin.shared_channel.is_(False),
        TurnOrigin.sender_foreign.is_(False),
        TurnOrigin.is_setup.is_(False),
        TurnOrigin.helper_of.is_(None),
        TurnOrigin.helper_key.is_(None),
        TurnOrigin.expires_at > func.clock_timestamp(),
    )


async def read_origin_release_in(
    session: AsyncSession,
    *,
    origin_id: uuid.UUID,
    tenant_id: uuid.UUID,
    account_id: uuid.UUID,
    parent_channel_id: str,
    thread_id: str,
    message_id: str,
    author_id: str,
) -> tuple[int | None, str | None] | None:
    identity = _original_release_identity(
        origin_id=origin_id,
        tenant_id=tenant_id,
        account_id=account_id,
        parent_channel_id=parent_channel_id,
        thread_id=thread_id,
        message_id=message_id,
        author_id=author_id,
    )
    if identity is None:
        return None

    # Stop withdraws the mention, while an existing record still restricts the answer.
    # Casting to text distinguishes JSON null from SQL NULL.
    statement = select(
        TurnOrigin.door_release_revision, TurnOrigin.door_release_evidence.cast(Text)
    ).where(
        *identity,
        or_(
            TurnOrigin.direct_mention_message_id == message_id,
            and_(
                TurnOrigin.direct_mention_message_id.is_(None),
                or_(
                    TurnOrigin.door_release_revision.is_not(None),
                    TurnOrigin.door_release_evidence.is_not(None),
                ),
            ),
        ),
    )
    row = (await read_persisted_columns(session, statement, reject_new=True)).one_or_none()
    if row is None:
        return None
    revision, source = row
    return revision, source


async def record_door_release_in(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    account_id: uuid.UUID,
    parent_channel_id: str,
    thread_id: str,
    stamp: ReadStamp,
    release_revision: int,
    release_evidence: dict[str, Any],
) -> bool:
    """The caller must hold the origin update lock and owns commit. This operation does not verify lock ownership."""  # noqa: E501
    identity = _original_release_identity(
        origin_id=stamp.origin_id,
        tenant_id=tenant_id,
        account_id=account_id,
        parent_channel_id=parent_channel_id,
        thread_id=thread_id,
        message_id=stamp.message_id,
        author_id=stamp.author_id,
    )
    if identity is None or not stamp.grant.strip() or not stamp.holder.strip() or stamp.fence <= 0:
        return False

    check_persisted_read(session, select(TurnOrigin.id), reject_new=True)
    statement = (
        update(TurnOrigin)
        .where(
            *identity,
            TurnOrigin.direct_mention_message_id == stamp.message_id,
            TurnOrigin.chat_session_id == stamp.grant,
            TurnOrigin.lease_holder == stamp.holder,
            TurnOrigin.lease_fence == stamp.fence,
            TurnOrigin.door_release_revision.is_(None),
            TurnOrigin.door_release_evidence.is_(None),
        )
        .values(door_release_revision=release_revision, door_release_evidence=release_evidence)
        .returning(TurnOrigin.id)
        .execution_options(synchronize_session=False)
    )
    with session.no_autoflush:
        changed = (await session.execute(statement)).scalar_one_or_none()
    return changed is not None


async def mark_private_answer_withheld(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    account_id: uuid.UUID,
    parent_channel_id: str,
    thread_id: str,
    stamp: ReadStamp,
    release_revision: int,
    release_evidence: dict[str, Any],
) -> bool:
    """Record a positive under the caller's lock for the checked, acknowledged release."""
    statement = (
        update(TurnOrigin)
        .where(
            TurnOrigin.id == stamp.origin_id,
            TurnOrigin.tenant_id == tenant_id,
            TurnOrigin.account_id == account_id,
            TurnOrigin.platform == "discord",
            TurnOrigin.parent_channel_id == parent_channel_id,
            TurnOrigin.thread_id == thread_id,
            TurnOrigin.platform_message_id == stamp.message_id,
            TurnOrigin.direct_mention_message_id == stamp.message_id,
            TurnOrigin.direct_mention_user_id == stamp.author_id,
            TurnOrigin.chat_session_id == stamp.grant,
            TurnOrigin.lease_holder == stamp.holder,
            TurnOrigin.lease_fence == stamp.fence,
            TurnOrigin.door_release_revision == release_revision,
            TurnOrigin.door_release_evidence == release_evidence,
            TurnOrigin.expires_at > func.clock_timestamp(),
            TurnOrigin.private_answer_withheld.is_(None),
        )
        .values(private_answer_withheld=True)
        .returning(TurnOrigin.id)
        .execution_options(synchronize_session=False)
    )
    return (await session.scalar(statement)) is not None


def private_answer_withheld_at_cleanup() -> ColumnElement[bool]:
    """Project the live, unwithdrawn signal from the origin being removed."""
    return and_(
        TurnOrigin.private_answer_withheld.is_(True),
        TurnOrigin.direct_mention_message_id.is_not(None),
        TurnOrigin.expires_at > func.clock_timestamp(),
    ).label("private_answer_withheld")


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
