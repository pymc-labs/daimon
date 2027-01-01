"""Exactly-once admission gate for inbound Slack events (STURN-02).

Dedup key is the logical event triple (team_id, channel, event_ts), NOT
envelope_id. Slack Socket Mode reconnect redelivers the same logical event
with a fresh envelope_id, so keying on envelope_id would admit duplicates.

With `slack_message_lifecycle` on a process is a writer: `claim_event` records that it has to
finish the message, and the transitions of `message_endings` over `SLACK_ROWS` record how that
ended. Otherwise it is a reader and only inserts the key, as earlier releases do.

No try/except — DB exceptions propagate to the adapter listener boundary per
the project's error-propagation rule.
"""

from __future__ import annotations

from datetime import datetime
from typing import Any, Literal, cast

import structlog
from daimon.core._models import SlackBotToken, SlackEventDedup, Tenant
from daimon.core.stores.message_endings import Key, MessageRows, owing, prunable, standing
from daimon.core.stores.message_workers import pin_worker, register_stopped_worker
from sqlalchemy import (
    ARRAY,
    ColumnElement,
    CursorResult,
    Table,
    Text,
    and_,
    column,
    delete,
    exists,
    func,
    literal,
    select,
    tuple_,
)
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession

_log = structlog.get_logger(__name__)

SLACK_ROWS = MessageRows(
    table=cast(Table, SlackEventDedup.__table__),
    key=("team_id", "channel", "event_ts"),
    extra=("thread_ts", "visible"),
)

#: The scheduler prunes, and owns no message.
_NO_OWNER = 0


def slack_key(team_id: str, channel: str, event_ts: str) -> Key:
    """One event's key. The only place that builds one, so that every holder agrees on it."""
    return (team_id, channel, event_ts)


def slack_events_in_scope() -> ColumnElement[bool]:
    """Rows of the workspaces a recovery notice may go to, as SQL: installed, not archived.

    An archived workspace gets none, also when this deployment still answers there.
    """
    team_id = SLACK_ROWS.table.c.team_id
    token = SlackBotToken.__table__.alias()
    tenant = Tenant.__table__.alias()
    return and_(
        exists().where(token.c.team_id == team_id).correlate_except(token),
        exists()
        .where(
            tenant.c.platform == "slack",
            tenant.c.external_id == team_id,
            tenant.c.archived_at.is_(None),
            tenant.c.retired_at.is_(None),
        )
        .correlate_except(tenant),
    )


async def insert_if_new(
    session: AsyncSession,
    *,
    team_id: str,
    channel: str,
    event_ts: str,
) -> bool:
    """Insert the (team_id, channel, event_ts) triple if it does not exist.

    Returns True on a genuine first insert, False when the triple is already
    present (ON CONFLICT DO NOTHING, rowcount 0). The caller is responsible
    for committing the session after checking the return value.
    """
    stmt = (
        pg_insert(SlackEventDedup)
        .values(team_id=team_id, channel=channel, event_ts=event_ts)
        .on_conflict_do_nothing(index_elements=["team_id", "channel", "event_ts"])
    )
    result = await session.execute(stmt)
    await session.flush()
    return cast(CursorResult[Any], result).rowcount == 1


async def event_recorded(
    session: AsyncSession, *, team_id: str, channel: str, event_ts: str
) -> bool:
    """Whether somebody has the event already. Only one that no workflow took gets a row."""
    c = SlackEventDedup
    this = (c.team_id == team_id, c.channel == channel, c.event_ts == event_ts)
    return bool(await session.scalar(select(exists().where(*this))))


async def claim_event(
    session: AsyncSession,
    *,
    team_id: str,
    channel: str,
    event_ts: str,
    thread_ts: str,
    visible: bool,
    owner_key: int,
) -> Literal["new", "duplicate", "fenced"]:
    """Take an event as a writer: this process has to finish it. Commit whatever it says.

    `fenced`: others may count this process as dead. The row stays, for the next process to
    tell the sender. A process silent for long enough can have lost its registration; the row
    then gets a stopped one, which no heartbeat revives.
    """
    taken = await session.scalar(
        pg_insert(SlackEventDedup)
        .values(
            team_id=team_id,
            channel=channel,
            event_ts=event_ts,
            thread_ts=thread_ts,
            visible=visible,
            owner_key=owner_key,
            handled=False,
        )
        .on_conflict_do_nothing(index_elements=["team_id", "channel", "event_ts"])
        .returning(SlackEventDedup.event_ts)
    )
    if taken is None:
        return "duplicate"
    # After the insert: every writer locks the message before the registration.
    if not await pin_worker(session, owner_key=owner_key):
        await register_stopped_worker(session, owner_key=owner_key, platform="slack", mode="writer")
        return "fenced"
    is_alive, is_writer = await standing(session, me=owner_key)
    if not is_writer:
        raise RuntimeError("only a writer may claim: nothing would finish this message")
    return "new" if is_alive else "fenced"


async def record_receipt(
    session: AsyncSession,
    *,
    team_id: str,
    channel: str,
    event_ts: str,
    thread_ts: str,
    visible: bool,
    owner_key: int,
) -> bool:
    """Record an event whose claim gave no answer as ended and told. True when this wrote it.

    The key makes it wait for a claim that is still committing, so only one of the two gets
    the row. It owes nothing: whoever wrote it tells the sender once.
    """
    written = await session.scalar(
        pg_insert(SlackEventDedup)
        .values(
            team_id=team_id,
            channel=channel,
            event_ts=event_ts,
            thread_ts=thread_ts,
            visible=visible,
            owner_key=owner_key,
            handled=True,
            ending="failed",
            decided_at=func.clock_timestamp(),
            shown_at=func.clock_timestamp(),
        )
        .on_conflict_do_nothing(index_elements=["team_id", "channel", "event_ts"])
        .returning(SlackEventDedup.event_ts)
    )
    return written is not None


async def delete_event_dedup_for_team(session: AsyncSession, *, team_id: str) -> int:
    """Delete every slack_event_dedup row for a workspace. Idempotent.

    Returns rowcount; never raises on 0. Used by the Slack uninstall teardown. Notices still
    owed go too: without the workspace's token nobody can be told. The DELETE takes its rows from
    a sub-select that locks them in key order, as every writer of this table does; no key leaves
    the database.
    """
    c = SLACK_ROWS.table.c
    key = (c.team_id, c.channel, c.event_ts)
    locked = select(*key).where(c.team_id == team_id).order_by(*key).with_for_update()
    once = locked.cte("locked").prefix_with("MATERIALIZED")
    result = await session.execute(
        delete(SLACK_ROWS.table).where(tuple_(*key).in_(select(*once.c)))
    )
    rowcount = cast(CursorResult[Any], result).rowcount
    await session.flush()
    return rowcount


async def delete_event_dedup_older_than(
    session: AsyncSession,
    *,
    cutoff: datetime,
    limit: int = 500,
) -> int:
    """Delete up to `limit` slack_event_dedup rows settled before `cutoff`.

    What a process still has to finish or tell stays, as `prunable` says. The keys are
    selected first, with a `LIMIT` and past rows somebody has locked, so one sweep tick
    cannot lock the whole table. The DELETE names them as three arrays, however many they
    are, and asks the condition again. Returns the rowcount.
    """
    c = SLACK_ROWS.table.c
    key = (c.team_id, c.channel, c.event_ts)
    old = prunable(SLACK_ROWS, me=_NO_OWNER, before=cutoff, scope=slack_events_in_scope())
    found = await session.execute(
        select(*key)
        .where(old)
        .order_by(*key)
        .limit(limit)
        .with_for_update(skip_locked=True, of=SLACK_ROWS.table)
    )
    keys = [tuple(row) for row in found]
    if not keys:
        return 0
    arrays = (literal([each[i] for each in keys], ARRAY(Text())) for i in range(len(key)))
    wanted = func.unnest(*arrays).table_valued(*(column(part.name, Text()) for part in key))
    deleted = await session.execute(
        delete(SLACK_ROWS.table)
        .where(tuple_(*key).in_(select(*wanted.render_derived().c)), old)
        .returning(owing(SLACK_ROWS))
    )
    debts = list(deleted.scalars())
    if any(debts):
        _log.warning("slack.event_dedup.pruned_owing", count=sum(debts))
    return len(debts)
