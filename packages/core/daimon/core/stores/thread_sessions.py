"""thread_sessions store — newest-row-wins + keep-dead-rows model.

A Discord thread maps to ONE persisted MA session per caller. Multiple rows may
exist for the same (tenant_id, platform, thread_id, account_id) 4-tuple: the
live lookup returns the newest live row (ORDER BY created_at DESC LIMIT 1) that
belongs to the requesting caller's account. Dead rows are kept as audit so the
recreate-on-4xx path can insert a second row without losing the history of prior
sessions.

Security invariant: get_live_thread_session filters by account_id equality —
NULL rows (frozen pre-migration rows) never match any non-null caller, so every
existing thread cold-creates a fresh per-caller session on the next turn.

No unique constraint on thread identity — recreate intentionally inserts a
second row while marking the old row 'dead'.

The read helpers have deliberately different purposes:
`get_live_thread_session` is the turn pipeline's caller-scoped lookup (see the
security invariant above); `get_latest_thread_session` drops the account_id
predicate and exists only to give message feedback an attribution hint.
`get_thread_session_for_chat_grant` also crosses account ownership, but only to
label a hand-off summary with the Space of the session that actually ran.
"""

from __future__ import annotations

import asyncio
import uuid as _uuid
from collections.abc import Collection, Mapping
from datetime import datetime
from typing import TYPE_CHECKING, Any, Literal, cast

from daimon.core._models import JournalSession, Tenant, ThreadLease, ThreadSession, UsageEvent
from daimon.core.errors import SessionRetired
from daimon.core.session_snapshot import (
    SessionSnapshot,
    fingerprint_identity,
    refreshed_unavailable_state,
)
from daimon.core.stores.access_policy import lock_access_policy
from daimon.core.stores.domain import (
    SessionPlace,
    ThreadSessionRow,
    TransferKind,
    UnsavedWorkChoice,
)
from daimon.core.stores.worker_ownership import owner_is_alive
from daimon.core.who_answers import Origin, hold_record
from mux.state.lease import Lease
from pydantic import JsonValue, ValidationError
from sqlalchemy import and_, func, or_, select, text, update
from sqlalchemy.engine import CursorResult
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

if TYPE_CHECKING:
    from daimon.core.github_app_session import AppSessionAccess


async def claude_session_origin(
    session: AsyncSession, *, tenant_id: _uuid.UUID, ma_session_id: str
) -> Origin | None:
    """The recorded responder of a Claude session, including a released or dead one."""
    row = await session.scalar(
        select(ThreadSession)
        .where(
            ThreadSession.tenant_id == tenant_id,
            ThreadSession.ma_session_id == ma_session_id,
        )
        .order_by(ThreadSession.created_at.desc(), ThreadSession.id.desc())
        .limit(1)
    )
    if row is None or row.ma_agent_id is None:
        return None
    snapshot = row.effective_config or {}
    space, key = snapshot.get("space_binding"), snapshot.get("mcp_hold")
    return Origin(
        agent=row.ma_agent_id,
        space=space if isinstance(space, str) else None,
        # A snapshot names its hold, None for none; a row with no snapshot recorded neither.
        hold=hold_record(key) if snapshot and (key is None or isinstance(key, str)) else None,
    )


async def live_effective_config_for_ma_session(
    session: AsyncSession, *, ma_session_id: str
) -> dict[str, Any] | None:
    """The stored snapshot of the live row mapped to `ma_session_id`, or None."""
    return await session.scalar(
        select(ThreadSession.effective_config)
        .where(ThreadSession.ma_session_id == ma_session_id, ThreadSession.status == "live")
        .limit(1)
    )


async def get_live_thread_session(
    session: AsyncSession,
    *,
    tenant_id: _uuid.UUID,
    platform: str,
    thread_id: str,
    account_id: _uuid.UUID,
) -> ThreadSessionRow | None:
    """Return the newest live row for (tenant_id, platform, thread_id, account_id), or None.

    The account_id filter is a plain equality predicate — no OR IS NULL branch.
    Rows with account_id NULL (pre-migration frozen rows) never match any live
    caller, so those threads cold-create a fresh per-caller session on the next
    turn (security guard).
    """
    orm = (
        await session.execute(
            select(ThreadSession)
            .where(
                ThreadSession.tenant_id == tenant_id,
                ThreadSession.platform == platform,
                ThreadSession.thread_id == thread_id,
                ThreadSession.account_id == account_id,
                ThreadSession.status == "live",
            )
            .order_by(ThreadSession.created_at.desc())
            .limit(1)
        )
    ).scalar_one_or_none()
    if orm is None:
        return None
    return ThreadSessionRow.model_validate(orm)


async def lock_execution_tenant(session: AsyncSession, *, tenant_id: _uuid.UUID) -> None:
    (
        await session.execute(
            select(Tenant.id).where(Tenant.id == tenant_id).with_for_update(read=True)
        )
    ).scalar_one()


async def read_execution_mapping(
    session: AsyncSession,
    *,
    tenant_id: _uuid.UUID,
    account_id: _uuid.UUID,
    thread_id: str,
    lock: bool,
) -> ThreadSessionRow | Literal["missing", "changed", "invalid"]:
    from daimon.core.stores import read_persisted_columns

    scope = (
        ThreadSession.tenant_id == tenant_id,
        ThreadSession.platform == "discord",
        ThreadSession.thread_id == thread_id,
        ThreadSession.account_id.is_not(None),
        ThreadSession.account_id == account_id,
        ThreadSession.status == "live",
    )
    columns = ThreadSession.__table__.c
    query = select(*(columns[name] for name in ThreadSessionRow.model_fields)).where(*scope)
    newest = query.order_by(ThreadSession.created_at.desc(), ThreadSession.id.desc()).limit(2)
    rows = (await read_persisted_columns(session, newest, reject_new=True)).mappings().all()
    if not rows:
        return "missing"
    if len(rows) == 2 and rows[0]["created_at"] == rows[1]["created_at"]:
        return "invalid"
    row = rows[0]
    if lock:
        # The caller holds the shared tenant row lock before selecting a mapping.
        selected = query.where(ThreadSession.id == row["id"]).with_for_update(read=True)
        locked = (
            (await read_persisted_columns(session, selected, reject_new=True))
            .mappings()
            .one_or_none()
        )
        if locked is None:
            return "changed"
        rows = (await read_persisted_columns(session, newest, reject_new=True)).mappings().all()
        if len(rows) == 2 and rows[0]["created_at"] == rows[1]["created_at"]:
            return "invalid"
        if not rows or rows[0]["id"] != locked["id"]:
            return "changed"
        row = locked
    try:
        return ThreadSessionRow.model_validate(row)
    except ValidationError:
        return "invalid"


async def list_live_thread_sessions(
    session: AsyncSession,
    *,
    tenant_id: _uuid.UUID,
    platform: str,
    thread_id: str,
) -> list[ThreadSessionRow]:
    """Every caller's live row in one thread, newest first.

    For a decision about the thread itself (who may hand it over), never to
    bind or resume a session: that stays caller-scoped (`get_live_thread_session`).
    """
    rows = (
        await session.execute(
            select(ThreadSession)
            .execution_options(populate_existing=True)
            .where(
                ThreadSession.tenant_id == tenant_id,
                ThreadSession.platform == platform,
                ThreadSession.thread_id == thread_id,
                ThreadSession.status == "live",
            )
            .order_by(ThreadSession.created_at.desc())
        )
    ).scalars()
    return [ThreadSessionRow.model_validate(row) for row in rows]


async def thread_session_accounts(
    session: AsyncSession,
    *,
    tenant_id: _uuid.UUID,
    platform: str,
    thread_id: str,
) -> set[_uuid.UUID | None]:
    """Everyone who has had a session in one thread, live or closed (None: no account).

    For a decision about the thread itself, like `list_live_thread_sessions`.
    """
    rows = await session.scalars(
        select(ThreadSession.account_id)
        .where(
            ThreadSession.tenant_id == tenant_id,
            ThreadSession.platform == platform,
            ThreadSession.thread_id == thread_id,
        )
        .distinct()
    )
    return set(rows)


async def list_live_sessions_for_agent(
    session: AsyncSession, *, tenant_id: _uuid.UUID, agent_id: _uuid.UUID
) -> list[ThreadSessionRow]:
    """Find live MA sessions for an agent during an explicit GitHub mode switch."""
    from daimon.core.ma_identity import derive_agent_uuid

    rows = await session.scalars(
        select(ThreadSession).where(
            ThreadSession.tenant_id == tenant_id,
            ThreadSession.status == "live",
        )
    )
    return [
        ThreadSessionRow.model_validate(row)
        for row in rows
        if row.ma_agent_id is not None
        and derive_agent_uuid(tenant_id=tenant_id, ma_agent_id=row.ma_agent_id) == agent_id
    ]


async def mark_workspace_fresh_start(
    session: AsyncSession, *, tenant_id: _uuid.UUID, at: datetime, dry_run: bool
) -> int:
    """Count or mark live thread sessions that have no pending fresh start."""
    pending = (
        ThreadSession.tenant_id == tenant_id,
        ThreadSession.status == "live",
        ThreadSession.fresh_start_requested_at.is_(None),
    )
    if dry_run:
        return int(
            await session.scalar(select(func.count()).select_from(ThreadSession).where(*pending))
            or 0
        )
    marked = (
        update(ThreadSession)
        .where(*pending)
        .values(fresh_start_requested_at=at)
        .returning(ThreadSession.id)
        .cte("marked")
    )
    return int(await session.scalar(select(func.count()).select_from(marked)) or 0)


async def is_github_key_restart(session: AsyncSession, *, mapping_id: _uuid.UUID) -> bool:
    """Whether this session replaced a PAT session marked when its key was retired."""
    current = await session.get(ThreadSession, mapping_id)
    if current is None or current.predecessor_id is None:
        return False
    old = await session.get(ThreadSession, current.predecessor_id)
    return old is not None and old.github_key_restart_notice


async def get_thread_session_at(
    session: AsyncSession,
    *,
    tenant_id: _uuid.UUID,
    platform: str,
    thread_id: str,
    account_id: _uuid.UUID,
    at: datetime,
) -> ThreadSessionRow | None:
    """The caller's newest row in the thread created at or before `at`, any status.

    That is the session the caller was talking to at `at`; dead and
    superseded rows are kept, so it is found after it was replaced.
    """
    orm = (
        await session.execute(
            select(ThreadSession)
            .where(
                ThreadSession.tenant_id == tenant_id,
                ThreadSession.platform == platform,
                ThreadSession.thread_id == thread_id,
                ThreadSession.account_id == account_id,
                ThreadSession.created_at <= at,
            )
            .order_by(ThreadSession.created_at.desc())
            .limit(1)
        )
    ).scalar_one_or_none()
    return None if orm is None else ThreadSessionRow.model_validate(orm)


async def thread_id_for_chat_grant(
    session: AsyncSession, *, tenant_id: _uuid.UUID, account_id: _uuid.UUID, grant: str
) -> str | None:
    """Find the newest conversation row recorded for this account's session grant."""
    return (
        await session.execute(
            select(ThreadSession.thread_id)
            .where(
                ThreadSession.tenant_id == tenant_id,
                ThreadSession.account_id == account_id,
                ThreadSession.effective_config["chat_session_id"].astext == grant,
            )
            .order_by(ThreadSession.created_at.desc(), ThreadSession.id.desc())
            .limit(1)
        )
    ).scalar_one_or_none()


async def get_thread_session_for_chat_grant(
    session: AsyncSession,
    *,
    tenant_id: _uuid.UUID,
    platform: str,
    thread_id: str,
    grant: str,
) -> ThreadSessionRow | None:
    """The Claude row whose grant ran this origin, including shared and retired rows.

    Used only to label a hand-off summary with the source Space. A grant is scoped to
    this tenant, platform and thread; it grants no read of the row's conversation.
    """
    row = await session.scalar(
        select(ThreadSession)
        .where(
            ThreadSession.tenant_id == tenant_id,
            ThreadSession.platform == platform,
            ThreadSession.thread_id == thread_id,
            ThreadSession.effective_config["chat_session_id"].astext == grant,
        )
        .order_by(ThreadSession.created_at.desc(), ThreadSession.id.desc())
        .limit(1)
    )
    return ThreadSessionRow.model_validate(row) if row is not None else None


async def thread_had_receiver(
    session: AsyncSession, *, tenant_id: _uuid.UUID, platform: str, thread_id: str
) -> bool:
    """Whether any stored session of the thread was given a signed receiver.

    Whoever's session and whatever its status: what one session read can reach a later
    one in ways no row records. Reads the stored JSON, so a configuration this version
    can't parse still counts.
    """
    found = await session.scalar(
        select(ThreadSession.id)
        .where(
            ThreadSession.tenant_id == tenant_id,
            ThreadSession.platform == platform,
            ThreadSession.thread_id == thread_id,
            or_(
                ThreadSession.effective_config.contains({"has_declared_receiver": True}),
                ThreadSession.effective_config["door_mount"].astext.is_not(None),
            ),
        )
        .limit(1)
    )
    return found is not None


async def list_live_session_channel_ids(
    session: AsyncSession,
    *,
    tenant_id: _uuid.UUID,
    ma_agent_id: str,
    caller_account_id: _uuid.UUID | None = None,
) -> list[str | None]:
    """The channels the live sessions with `ma_agent_id` run in; None for an unknown one.

    A session runs in the channel recorded at its creation and in every one
    its spend was attributed to (`usage_events.channel_id`), which also places
    rows older than the column; counting both never places a session in fewer
    channels than either. A session with neither has no known channel. The
    caller's own sessions are left out; None for `caller_account_id` counts
    them all, as `is_agent_shared_for_key_changes` does.
    """
    statement = (
        select(ThreadSession.id, ThreadSession.channel_id, UsageEvent.channel_id)
        .select_from(ThreadSession)
        .outerjoin(
            UsageEvent,
            and_(
                UsageEvent.tenant_id == ThreadSession.tenant_id,
                UsageEvent.managed_session_id == ThreadSession.ma_session_id,
                UsageEvent.channel_id.is_not(None),
            ),
        )
        .where(
            ThreadSession.tenant_id == tenant_id,
            ThreadSession.ma_agent_id == ma_agent_id,
            ThreadSession.status == "live",
        )
    )
    if caller_account_id is not None:
        statement = statement.where(ThreadSession.account_id.is_distinct_from(caller_account_id))
    by_session: dict[_uuid.UUID, set[str]] = {}
    for row_id, recorded, spent in (await session.execute(statement.distinct())).tuples():
        by_session.setdefault(row_id, set()).update(c for c in (recorded, spent) if c is not None)
    channels: set[str | None] = {channel for found in by_session.values() for channel in found}
    if any(not found for found in by_session.values()):
        channels.add(None)
    return list(channels)


async def thread_in_channel(
    session: AsyncSession,
    *,
    tenant_id: _uuid.UUID,
    platform: str,
    channel_id: str,
    thread_key: str,
) -> bool:
    """Whether the workspace has a session in this thread that ran in this channel."""
    found = await session.scalar(
        select(ThreadSession.id)
        .where(
            ThreadSession.tenant_id == tenant_id,
            ThreadSession.platform == platform,
            ThreadSession.thread_id == thread_key,
            ThreadSession.ran_in() == channel_id,
        )
        .limit(1)
    )
    return found is not None


async def get_latest_thread_session(
    session: AsyncSession,
    *,
    tenant_id: _uuid.UUID,
    platform: str,
    thread_id: str,
) -> ThreadSessionRow | None:
    """Return the newest live row for (tenant_id, platform, thread_id), or None.

    Deliberately NOT the session-lookup used by the turn pipeline — dropping
    the `account_id` predicate that `get_live_thread_session` applies also
    drops the caller-isolation guarantee that predicate exists to provide.
    This helper exists for attribution hints only (message feedback resolving
    which session likely authored a reacted-to message) and must never be
    used to bind or resume a session.
    """
    orm = (
        await session.execute(
            select(ThreadSession)
            .where(
                ThreadSession.tenant_id == tenant_id,
                ThreadSession.platform == platform,
                ThreadSession.thread_id == thread_id,
                ThreadSession.status == "live",
            )
            .order_by(ThreadSession.created_at.desc())
            .limit(1)
        )
    ).scalar_one_or_none()
    if orm is None:
        return None
    return ThreadSessionRow.model_validate(orm)


async def recent_agents(
    session: AsyncSession, *, accounts: Mapping[_uuid.UUID, _uuid.UUID]
) -> list[tuple[_uuid.UUID, str]]:
    """The (tenant, Managed Agents id) pairs these accounts (by tenant) talked to, latest first."""
    rows = await session.execute(
        select(ThreadSession.tenant_id, ThreadSession.ma_agent_id)
        .where(
            ThreadSession.tenant_id.in_(accounts.keys()),
            ThreadSession.account_id.in_(accounts.values()),
            ThreadSession.ma_agent_id.is_not(None),
        )
        .group_by(ThreadSession.tenant_id, ThreadSession.ma_agent_id)
        .order_by(func.max(ThreadSession.last_turn_at).desc())
    )
    return [(tenant_id, agent) for tenant_id, agent in rows if agent is not None]


async def last_model_marks(
    session: AsyncSession, *, tenant_id: _uuid.UUID, platform: str, thread_id: str
) -> tuple[str, ...] | None:
    """The model and effort emoji a turn last showed in a thread.

    `record_model_marks` writes them to every session of the thread, so the newest
    marked row holds them. Only the emoji, never a session, is read across accounts.
    """
    marks = await session.scalar(
        select(ThreadSession.model_marks)
        .where(
            ThreadSession.tenant_id == tenant_id,
            ThreadSession.platform == platform,
            ThreadSession.thread_id == thread_id,
            ThreadSession.model_marks.is_not(None),
        )
        .order_by(ThreadSession.created_at.desc())
        .limit(1)
    )
    return None if marks is None else tuple(marks)


async def record_model_marks(
    session: AsyncSession,
    *,
    tenant_id: _uuid.UUID,
    platform: str,
    thread_id: str,
    marks: tuple[str, ...],
) -> None:
    """Record the emoji a turn has just shown in a thread, on each of the thread's sessions."""
    await session.execute(
        update(ThreadSession)
        .where(
            ThreadSession.tenant_id == tenant_id,
            ThreadSession.platform == platform,
            ThreadSession.thread_id == thread_id,
        )
        .values(model_marks=list(marks))
    )


async def create_thread_session(
    session: AsyncSession,
    *,
    tenant_id: _uuid.UUID,
    platform: str,
    thread_id: str,
    account_id: _uuid.UUID,
    ma_session_id: str,
    ma_agent_id: str | None = None,
    channel_id: str | None = None,
    budget_channel_id: str | None = None,
    watermark_message_id: str | None = None,
    created_at: datetime | None = None,
    effective_config: SessionSnapshot | None = None,
    identity_fingerprint: str | None = None,
    mutable_fingerprint: str | None = None,
    eval_key: dict[str, JsonValue] | None = None,
    predecessor_id: _uuid.UUID | None = None,
    transfer_file_id: str | None = None,
    transfer_kind: TransferKind | None = None,
    seal_ids: frozenset[str] | None = None,
    id: _uuid.UUID | None = None,
    place: SessionPlace | None = None,
) -> ThreadSessionRow:
    """Insert a new thread-session mapping row and return the Pydantic domain type.

    `id` is the row's id when the caller had to name it before the session existed.

    account_id is the calling user's account and is persisted on the row so that
    get_live_thread_session can scope future lookups to the same caller.
    `channel_id` is the channel the session runs for, which agent reach reads.

    The optional `created_at` kwarg is provided so tests can control ordering
    deterministically for newest-row-wins assertions. When None, the DB
    server_default (now()) applies.

    `effective_config` is the configuration the freshly created MA session
    froze, with its two fingerprints; omitting it writes a row that reads as
    "configuration unknown", which is exactly what every pre-continuity row is.
    `predecessor_id`, `transfer_file_id` and `transfer_kind` are set only when
    this row replaces an earlier session and carries its work forward. `place` is where
    the session runs, which work outside a turn reads.
    """
    await lock_access_policy(session, tenant_id=tenant_id)
    kwargs: dict[str, object] = {
        "seal_ids": None if seal_ids is None else sorted(seal_ids),
        "tenant_id": tenant_id,
        "platform": platform,
        "thread_id": thread_id,
        "account_id": account_id,
        "ma_session_id": ma_session_id,
        "ma_agent_id": ma_agent_id,
        "channel_id": channel_id,
        "budget_channel_id": budget_channel_id,
        "watermark_message_id": watermark_message_id,
        "effective_config": (
            None if effective_config is None else effective_config.model_dump(mode="json")
        ),
        "identity_fingerprint": identity_fingerprint,
        "mutable_fingerprint": mutable_fingerprint,
        "eval_key": eval_key,
        "predecessor_id": predecessor_id,
        "transfer_file_id": transfer_file_id,
        "transfer_kind": transfer_kind,
        **(place.columns() if place is not None else {}),
    }
    if created_at is not None:
        kwargs["created_at"] = created_at
    if id is not None:
        kwargs["id"] = id
    orm = ThreadSession(**kwargs)
    session.add(orm)
    await session.flush()
    await session.refresh(orm)
    row = ThreadSessionRow.model_validate(orm)
    # Imported here: the watch store reads live sessions from this module.
    from daimon.core.stores.watches import follow_live_session

    await follow_live_session(session, row)
    return row


async def set_budget_channel_stamp(
    session: AsyncSession, *, id: _uuid.UUID, budget_channel_id: str | None
) -> None:
    """Backfill the immutable MA stamp on a legacy mapping after reading MA."""
    await session.execute(
        update(ThreadSession)
        .where(ThreadSession.id == id, ThreadSession.budget_channel_id == "")
        .values(budget_channel_id=budget_channel_id)
    )


async def update_watermark(
    session: AsyncSession,
    *,
    id: _uuid.UUID,
    watermark_message_id: str,
    delivered_answer_chunk_ids: tuple[str, ...] = (),
) -> None:
    """Persist the consumed-input card and overflow IDs as one atomic update."""
    await session.execute(
        update(ThreadSession)
        .where(ThreadSession.id == id)
        .values(
            watermark_message_id=watermark_message_id,
            delivered_answer_chunk_ids=list(delivered_answer_chunk_ids),
        )
    )
    await session.flush()


async def mark_turn_active(
    session: AsyncSession,
    *,
    id: _uuid.UUID,
    active_turn_message_id: str,
    now: datetime,
    owner_key: int | None = None,
    active_turn_channel_id: str | None = None,
    deadline: datetime | None = None,
) -> None:
    """Record that a turn is running and which message is rendering it.

    Written once the embed exists and the mapping row is known. The pair is
    what lets a restarted process find embeds it can never finish -- the
    process holding them is gone, and nothing else knows they were mid-flight.

    active_turn_channel_id is optional because a Discord message id is
    globally addressable on its own, while a Slack message is identified by
    (channel, ts). A caller that omits it stores NULL, which is the correct
    reading for Discord.

    `deadline` is the turn's own, stored so a turn allowed longer than the standard window
    is not read as abandoned; omitted, the standard window applies.
    """
    await session.execute(
        update(ThreadSession)
        .where(ThreadSession.id == id)
        .values(
            active_turn_message_id=active_turn_message_id,
            active_turn_owner_key=owner_key,
            active_turn_started_at=now,
            active_turn_channel_id=active_turn_channel_id,
            active_turn_deadline=deadline,
        )
    )
    await session.flush()


async def clear_active_turn(
    session: AsyncSession,
    *,
    id: _uuid.UUID,
) -> None:
    """Clear the in-flight marker, whichever turn wrote it.

    Only for a record whose conversation is gone. A turn that ends releases its own marker
    (`daimon.core.turn.bookkeeping.release_turn_marker`): another turn may have marked the
    same record since.

    All marker columns are cleared together so a cleared row carries no
    dead channel id.
    """
    await session.execute(
        update(ThreadSession)
        .where(ThreadSession.id == id)
        .values(
            active_turn_message_id=None,
            active_turn_owner_key=None,
            active_turn_started_at=None,
            active_turn_channel_id=None,
            active_turn_deadline=None,
        )
    )
    await session.flush()


async def clear_active_turn_if_message_id(
    session: AsyncSession,
    *,
    id: _uuid.UUID,
    expected_message_id: str,
) -> bool:
    """Clear the in-flight marker only if it still names the message the caller
    read earlier. Returns whether it cleared.

    For the turn that wrote it, and for the boot sweep, which read it earlier.
    Neither may clobber a marker another turn has written since.

    A `False` return is safe, not merely tolerated: the marker no longer
    matching means a live process wrote a new one after the caller's read, and
    that process will clear it on its own terminal path -- or crash, in which
    case the next boot's sweep finds it. A skip can never strand a row. A NULL
    marker never equals a string either, so a row that was already cleared
    also returns `False` rather than raising.

    The id predicate confines the write to the one row the caller named, so
    two rows that happen to carry the same message id cannot be crossed.
    """
    result = await session.execute(
        update(ThreadSession)
        .where(
            ThreadSession.id == id,
            ThreadSession.active_turn_message_id == expected_message_id,
        )
        .values(
            active_turn_message_id=None,
            active_turn_owner_key=None,
            active_turn_started_at=None,
            active_turn_channel_id=None,
            active_turn_deadline=None,
        )
    )
    rowcount = cast(CursorResult[Any], result).rowcount
    await session.flush()
    return rowcount == 1


async def transfer_active_turn(
    session: AsyncSession,
    *,
    from_id: _uuid.UUID,
    to_id: _uuid.UUID,
    expected_message_id: str,
) -> bool:
    """Move a turn's in-flight marker onto the mapping its turn continues on.

    Dead-session recovery moves a running turn onto a replacement mapping. The
    marker must follow before the replacement's turn is sent, or a restart
    leaves boot recovery pointing at the dead session while the replacement
    runs unwatched. Moves only the marker that still names `expected_message_id`
    (the caller's own card), owner and start time included, and never over a
    different turn's marker on the target: another turn adopted first and its
    marker already covers that session. Returns whether it moved.
    """
    if from_id == to_id:
        return False
    source = await session.scalar(
        select(ThreadSession)
        .where(
            ThreadSession.id == from_id,
            ThreadSession.active_turn_message_id == expected_message_id,
        )
        .with_for_update()
    )
    target = await session.scalar(
        select(ThreadSession).where(ThreadSession.id == to_id).with_for_update()
    )
    if (
        source is None
        or target is None
        or target.active_turn_message_id not in (None, expected_message_id)
    ):
        return False
    target.active_turn_message_id = source.active_turn_message_id
    target.active_turn_owner_key = source.active_turn_owner_key
    target.active_turn_started_at = source.active_turn_started_at
    target.active_turn_channel_id = source.active_turn_channel_id
    target.active_turn_deadline = source.active_turn_deadline
    source.active_turn_message_id = None
    source.active_turn_owner_key = None
    source.active_turn_started_at = None
    source.active_turn_channel_id = None
    source.active_turn_deadline = None
    await session.flush()
    return True


async def list_orphaned_turns(
    session: AsyncSession,
    *,
    platform: str,
) -> list[ThreadSessionRow]:
    """Rows still flagged as mid-turn, i.e. turns no live process owns.

    Only meaningful at process start: a turn cannot outlive the process
    rendering it, so any marker still set when we boot belongs to a turn that
    died with the previous container.

    Discord recovery additionally checks the process owner advisory lock.
    Other adapter callers still assume one adapter process per platform. With two, this would
    reap the other's in-flight turns -- and the boot sweeps now also send each
    reaped row's MA session a `user.interrupt`, so they would stop those live
    turns outright. Gate on an owner id before scaling out.
    """
    rows = (
        await session.execute(
            select(ThreadSession).where(
                ThreadSession.platform == platform,
                ThreadSession.active_turn_message_id.is_not(None),
            )
        )
    ).scalars()
    return [ThreadSessionRow.model_validate(row) for row in rows]


async def mark_dead(
    session: AsyncSession,
    *,
    id: _uuid.UUID,
) -> None:
    """Mark a live mapping row as dead (session expired or recreated).

    A replacement or fresh start may have already ended it. Keep that status
    in the audit trail, even if the change committed while this update waited.
    """
    await session.execute(
        update(ThreadSession)
        .where(ThreadSession.id == id, ThreadSession.status == "live")
        .values(status="dead")
    )
    await session.flush()


async def retire_ceiling_mapping(
    sessions: async_sessionmaker[AsyncSession],
    *,
    id: _uuid.UUID,
    ma_session_id: str,
    lease: Lease | None,
) -> None:
    """Retire the original mapping under its own lease or when existing slots are idle."""
    from daimon.core.stores import mux_erasure, mux_state

    matches = (
        ThreadSession.id == id,
        ThreadSession.status == "live",
        ThreadSession.ma_session_id == ma_session_id,
    )
    statement = update(ThreadSession).where(*matches).values(status="dead")
    async with asyncio.timeout(5), sessions.begin() as session:
        await session.execute(text("SET LOCAL lock_timeout = '250ms'"))
        # Authorization locks the lease before the mapping. Hold that order even
        # when this turn timed out before it could acquire a lease of its own.
        if lease is not None:
            current = await mux_state.current_lease(session, lease.slot, lock=True, expected=lease)
            if isinstance(current, str):
                return
        else:
            mapping = (
                await session.execute(
                    select(
                        ThreadSession.tenant_id,
                        ThreadSession.platform,
                        ThreadSession.thread_id,
                        ThreadSession.account_id,
                    ).where(*matches)
                )
            ).one_or_none()
            if mapping is None:
                return
            tenant_id, platform, thread_id, account_id = mapping
            account = str(account_id) if account_id is not None else None
            # Account erasure fences writers before deleting leases and mappings.
            await mux_erasure.fence_writers(session, account)
            await lock_execution_tenant(session, tenant_id=tenant_id)

            # A first acquisition can still race retirement when no lease row exists yet.
            active_leases = (
                await session.scalars(
                    select(ThreadLease.active)
                    .where(
                        ThreadLease.tenant_id == tenant_id,
                        ThreadLease.platform == platform,
                        ThreadLease.thread_id == thread_id,
                        or_(ThreadLease.account_id.is_(None), ThreadLease.account_id == account),
                    )
                    .order_by(ThreadLease.id)
                    .with_for_update()
                )
            ).all()
            if active_leases:
                now = await mux_state.database_clock(session)
                if any(
                    active is not None and Lease.model_validate(active).expires_at > now
                    for active in active_leases
                ):
                    return
            statement = statement.where(
                ThreadSession.tenant_id == tenant_id,
                ThreadSession.platform == platform,
                ThreadSession.thread_id == thread_id,
                ThreadSession.account_id.is_not_distinct_from(account_id),
            )
        await session.execute(statement)


async def get_thread_session_by_id(
    session: AsyncSession,
    *,
    id: _uuid.UUID,
) -> ThreadSessionRow | None:
    """Return a mapping row by id regardless of status (live or dead).

    Unlike `get_live_thread_session`, this does not filter on `status` -- it
    exists for callers (audit trails, dead-session-recovery assertions) that
    need to read a specific row's current status rather than look up the
    newest live row for a caller.
    """
    orm = (
        await session.execute(select(ThreadSession).where(ThreadSession.id == id))
    ).scalar_one_or_none()
    if orm is None:
        return None
    return ThreadSessionRow.model_validate(orm)


async def session_owner_tenants(session: AsyncSession, *, ma_session_id: str) -> set[_uuid.UUID]:
    """Every tenant recorded as owning a provider session, live or retired.

    A chat or routine thread records its session in `thread_sessions`; a
    mux-journalled session records its owner in `journal_session`. An empty
    set means nothing records the session (e.g. one made by
    `daimon sessions create`).
    """
    threads = select(ThreadSession.tenant_id).where(ThreadSession.ma_session_id == ma_session_id)
    journals = select(JournalSession.tenant_id).where(JournalSession.session_id == ma_session_id)
    rows = await session.execute(threads.union(journals))
    return set(rows.scalars())


async def update_agent_identity(session: AsyncSession, *, id: _uuid.UUID, ma_agent_id: str) -> None:
    """Record the identity observed on MA without replacing session history."""
    await session.execute(
        update(ThreadSession).where(ThreadSession.id == id).values(ma_agent_id=ma_agent_id)
    )
    await session.flush()


async def invalidate_session_tools(session: AsyncSession, *, ma_session_id: str) -> None:
    """Force the next bind to reconcile tools after a temporary override.

    Empty tool hashes cannot match an actual configuration. Preserve environment,
    vault, identity and resource metadata: only the tools need reconciliation.
    Commit before provider mutation so interruption cannot hide restricted tools
    behind a cached configuration. Legacy NULL snapshots remain unknown.
    """
    await session.execute(
        update(ThreadSession)
        .where(
            ThreadSession.ma_session_id == ma_session_id,
            ThreadSession.status == "live",
            func.jsonb_typeof(ThreadSession.effective_config) == "object",
        )
        .values(
            effective_config=ThreadSession.effective_config.op("||")(
                {"tools_sha256": "", "mcp_servers_sha256": ""}
            ),
            mutable_fingerprint=None,
        )
    )
    await session.flush()


async def record_snapshot(
    session: AsyncSession,
    *,
    id: _uuid.UUID,
    snapshot: SessionSnapshot,
    identity_fingerprint: str,
    mutable_fingerprint: str,
) -> None:
    """Persist the configuration this session is running, with both fingerprints.

    Written on create and again when a legacy row is backfilled from a
    `sessions.retrieve`. Both fingerprints are supplied by the caller rather
    than computed here: the store does not import hashing logic, and a caller
    that compared fingerprints already has them.
    """
    await session.execute(
        update(ThreadSession)
        .where(ThreadSession.id == id)
        .values(
            effective_config=snapshot.model_dump(mode="json"),
            identity_fingerprint=identity_fingerprint,
            mutable_fingerprint=mutable_fingerprint,
        )
    )
    await session.flush()


async def record_app_token_refresh(
    session: AsyncSession,
    *,
    ma_session_id: str,
    issued_at: int,
    access: AppSessionAccess | None = None,
    now: datetime | None = None,
) -> None:
    """Carry a scheduler or CLI token swap into every live mapping of the MA session."""
    if access is not None and now is None:
        raise ValueError("now is required when recording App access")
    rows = await session.scalars(
        select(ThreadSession).where(
            ThreadSession.ma_session_id == ma_session_id,
            ThreadSession.status == "live",
        )
    )
    for row in rows:
        config = row.effective_config
        if config is not None and config.get("github_mode") == "app":
            snapshot = SessionSnapshot.model_validate(config)
            legacy_issued_at = issued_at
            updated = {**config, "repo_token_issued_at": legacy_issued_at}
            if access is not None:
                assert now is not None
                excluded = access.excluded_repo_urls
                updated.update(
                    repo_urls=tuple(
                        url for url in config.get("repo_urls", ()) if url not in excluded
                    ),
                    token_repo_urls=access.token_repo_urls,
                    token_scopes=access.token_scopes,
                    token_issued_at_by_installation={
                        installation_id: min(
                            token.issued_at or issued_at
                            for token in access.tokens
                            if token.installation_id == installation_id
                        )
                        for installation_id in {scope[0] for scope in access.token_scopes}
                    },
                    **refreshed_unavailable_state(snapshot, excluded, now=now),
                )
                refreshed = SessionSnapshot.model_validate(updated)
                row.identity_fingerprint = fingerprint_identity(refreshed)
                updated = refreshed.model_dump(mode="json")
            row.effective_config = updated
    await session.flush()


async def set_pending_unsaved_work(
    session: AsyncSession,
    *,
    id: _uuid.UUID,
    choice: UnsavedWorkChoice,
) -> None:
    """Record what this caller said to do with uncommitted repository changes.

    Written when the answer arrives, read by the replacement it governs, and
    cleared the moment the row stops being live (`mark_superseded` /
    `mark_retired`) so an answer can never be applied to a second, unrelated
    replacement. A later answer overwrites an earlier one: the last thing the
    caller said is the one that holds.
    """
    await session.execute(
        update(ThreadSession).where(ThreadSession.id == id).values(pending_unsaved_work=choice)
    )
    await session.flush()


async def update_mutable_fingerprint(
    session: AsyncSession,
    *,
    id: _uuid.UUID,
    snapshot: SessionSnapshot,
    mutable_fingerprint: str,
) -> None:
    """Record an in-place refresh: new mutable axis, same session, same identity.

    `identity_fingerprint` is deliberately left alone — an in-place update that
    moved the identity axis would be a bug, and overwriting it here would hide
    that the row no longer describes the session MA is running.
    """
    await session.execute(
        update(ThreadSession)
        .where(ThreadSession.id == id)
        .values(
            effective_config=snapshot.model_dump(mode="json"),
            mutable_fingerprint=mutable_fingerprint,
        )
    )
    await session.flush()


async def thread_ids_for_sessions(
    session: AsyncSession,
    *,
    tenant_id: _uuid.UUID,
    ma_session_ids: list[str],
) -> dict[str, str]:
    """Map each of `ma_session_ids` that some thread ran on to that thread's id.

    Any status, any account: the transcript tools use it to tell a channel
    conversation from a headless one when a session predates the channel stamp
    (`daimon.core.defaults.metadata.MA_METADATA_KEY_CHANNEL`).
    """
    if not ma_session_ids:
        return {}
    rows = await session.execute(
        select(ThreadSession.ma_session_id, ThreadSession.thread_id).where(
            ThreadSession.tenant_id == tenant_id,
            ThreadSession.ma_session_id.in_(ma_session_ids),
        )
    )
    return {ma_session_id: thread_id for ma_session_id, thread_id in rows.all()}


async def recorded_thread_parents(
    session: AsyncSession, *, tenant_id: _uuid.UUID, thread_ids: Collection[str]
) -> dict[str, frozenset[str]]:
    """Of `thread_ids`, the ones a session ran in as a thread, each with its
    channels. Any status, any account."""
    if not thread_ids:
        return {}
    rows = await session.execute(
        select(ThreadSession.thread_id, ThreadSession.ran_in())
        .where(
            ThreadSession.tenant_id == tenant_id,
            ThreadSession.thread_id.in_(thread_ids),
            ThreadSession.ran_in().is_not(None),
            ThreadSession.ran_in() != ThreadSession.thread_id,
        )
        .distinct()
    )
    parents: dict[str, set[str]] = {}
    for thread_id, channel_id in rows.tuples():
        parents.setdefault(thread_id, set()).add(cast(str, channel_id))
    return {t: frozenset(c) for t, c in parents.items()}


async def record_session_seals(
    session: AsyncSession,
    *,
    tenant_id: _uuid.UUID | None,
    ma_session_id: str,
    seals: frozenset[str],
    channel_id: str | None = None,
) -> None:
    """Publish restrictions before MA stamping; union prevents a stale read relaxing them."""
    if tenant_id is None:
        tenant_id = (
            await session.execute(
                select(ThreadSession.tenant_id)
                .where(ThreadSession.ma_session_id == ma_session_id)
                .limit(1)
            )
        ).scalar_one_or_none()
        if tenant_id is None:
            return
    await lock_access_policy(session, tenant_id=tenant_id)
    rows = (
        await session.execute(
            select(ThreadSession)
            .where(
                ThreadSession.tenant_id == tenant_id, ThreadSession.ma_session_id == ma_session_id
            )
            .execution_options(populate_existing=True)
        )
    ).scalars()
    for row in rows:
        row.seal_ids = sorted(set(row.seal_ids or ()) | seals)
        if row.origin_channel_id is None and row.channel_id is None:
            # A row of before, whose place nothing recorded. Where it ran is never its budget.
            row.channel_id = channel_id
    await session.flush()


async def require_writable_session(db: AsyncSession, session_id: str) -> None:
    rows = (
        await db.execute(
            select(ThreadSession.id, ThreadSession.status).where(
                ThreadSession.ma_session_id == session_id
            )
        )
    ).all()
    for mapping_id, status in rows:
        successor = (
            await db.execute(
                select(ThreadSession.id).where(ThreadSession.predecessor_id == mapping_id).limit(1)
            )
        ).first()
        if status != "live" or successor is not None:
            raise SessionRetired("This conversation moved. Continue in the new one.")


async def read_session_seals(
    session: AsyncSession, *, tenant_id: _uuid.UUID, ma_session_id: str
) -> frozenset[str]:
    """Monotone facts published before MA stamps; NULL has no known ids."""
    values = (
        await session.execute(
            select(ThreadSession.seal_ids).where(
                ThreadSession.tenant_id == tenant_id, ThreadSession.ma_session_id == ma_session_id
            )
        )
    ).scalars()
    return frozenset(seal for value in values for seal in value or ())


async def lock_orphaned_turn(
    session: AsyncSession, *, row: ThreadSessionRow
) -> ThreadSessionRow | None:
    """Serialize recovery edits, while allowing a new turn to move its marker."""
    from sqlalchemy import func

    if not await session.scalar(
        select(func.pg_try_advisory_xact_lock(func.hashtextextended(f"daimon:orphan:{row.id}", 0)))
    ):
        return None
    orm = await session.scalar(
        select(ThreadSession).where(
            ThreadSession.id == row.id,
            ThreadSession.active_turn_message_id == row.active_turn_message_id,
        )
    )
    if orm is None:
        return None
    if orm.active_turn_owner_key is not None and await owner_is_alive(
        session, orm.active_turn_owner_key
    ):
        return None
    return ThreadSessionRow.model_validate(orm)


async def retire_dm_scope(
    session: AsyncSession, *, tenant_id: _uuid.UUID, platform: str, scope_id: str
) -> list[str]:
    """Retire a private scope's live provider mappings; returns their MA session ids."""
    retired = (
        await session.execute(
            update(ThreadSession)
            .where(
                ThreadSession.tenant_id == tenant_id,
                ThreadSession.platform == platform,
                ThreadSession.thread_id == scope_id,
                ThreadSession.status == "live",
            )
            .values(status="dead")
            .returning(ThreadSession.ma_session_id)
        )
    ).scalars()
    ids = list(retired)
    await session.flush()
    return ids
