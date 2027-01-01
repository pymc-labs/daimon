"""Liveness of adapter processes holding a PostgreSQL session advisory lock."""

from datetime import timedelta

from daimon.core._models import DiscordWorkerHeartbeat, MessageWorker, Tenant
from sqlalchemy import (
    BigInteger,
    Boolean,
    ColumnElement,
    DateTime,
    SmallInteger,
    SQLColumnExpression,
    Text,
    cast,
    column,
    exists,
    func,
    literal,
    literal_column,
    or_,
    select,
    table,
    text,
)
from sqlalchemy.dialects.postgresql import OID
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncSession

# Discord gives up a retry budget after a failed beat, so it is gone, hard exit included,
# before the grace ends: its gateway handover rests on that timing. Teams gives up at the
# revival limit and may outlive the grace; the fence on its claims is what excludes it.
OWNER_PROBE_INTERVAL_S = 5
OWNER_PROBE_TIMEOUT_S = 5
OWNER_RETRY_BUDGET_S = 30
OWNER_HARD_EXIT_S = 100
OWNER_SCHEDULING_MARGIN_S = 40
OWNER_REVIVAL_LIMIT_S = (
    OWNER_PROBE_INTERVAL_S + OWNER_PROBE_TIMEOUT_S + OWNER_RETRY_BUDGET_S + OWNER_HARD_EXIT_S
)
# Silent for that long, a Teams process may not beat again. Others count it as dead a margin
# later, which covers event-loop scheduling, connection teardown and a beat that commits
# late: until it does, they judge the process by the beat before it.
OWNER_LOSS_GRACE_S = OWNER_REVIVAL_LIMIT_S + OWNER_SCHEDULING_MARGIN_S


_PG_LOCKS = table(
    "pg_locks",
    column("locktype", Text),
    column("granted", Boolean),
    column("database", OID),
    column("classid", OID),
    column("objid", OID),
    column("objsubid", SmallInteger),
)
_PG_DATABASE = table("pg_database", column("oid", OID), column("datname", Text))
# Rendered in the SQL: a bound 32 would be a bigint, and bigint >> bigint does not exist.
_WORD = literal_column("32", BigInteger)
_LOW_WORD = literal_column("4294967295", BigInteger)


def alive(owner: SQLColumnExpression[int] | int) -> ColumnElement[bool]:
    """Whether a process still counts as running, as SQL for use inside another statement.

    True while it holds its advisory lock, or while either heartbeat table saw it inside
    the grace. `owner` is a key, or a column of the enclosing statement.
    """
    key = literal(owner, BigInteger) if isinstance(owner, int) else owner
    # Aliased, so a statement over either table can test its own `owner_key`.
    discord = DiscordWorkerHeartbeat.__table__.alias()
    worker = MessageWorker.__table__.alias()
    recent = func.clock_timestamp(type_=DateTime(timezone=True)) - timedelta(
        seconds=OWNER_LOSS_GRACE_S
    )
    database = (
        select(_PG_DATABASE.c.oid)
        .where(_PG_DATABASE.c.datname == func.current_database())
        .scalar_subquery()
    )
    return or_(
        exists()
        .where(
            _PG_LOCKS.c.locktype == "advisory",
            _PG_LOCKS.c.granted,
            _PG_LOCKS.c.objsubid == 1,
            _PG_LOCKS.c.database == database,
            _PG_LOCKS.c.classid == cast(key.op(">>")(_WORD).op("&")(_LOW_WORD), OID),
            _PG_LOCKS.c.objid == cast(key.op("&")(_LOW_WORD), OID),
        )
        .correlate_except(_PG_LOCKS),
        exists()
        .where(discord.c.owner_key == key, discord.c.seen_at > recent)
        .correlate_except(discord),
        exists()
        .where(worker.c.owner_key == key, worker.c.last_seen_at > recent)
        .correlate_except(worker),
    )


async def owner_is_alive(session: AsyncSession | AsyncConnection, owner_key: int) -> bool:
    """Keep a disconnected owner protected until its fail-stop bound expires."""
    return bool(await session.scalar(select(alive(owner_key))))


_LIVE_JOBS = text("""
    SELECT count(*) FROM long_job
     WHERE tenant_id = :tenant AND finished_at IS NULL AND lease_expires_at > clock_timestamp()
""")


async def running_work(session: AsyncSession) -> tuple[int, int, int]:
    """Process locks, conversations and long jobs the database still shows as running.

    Any advisory lock another connection holds counts: bots, the scheduler and the web app
    each hold one for life. A process without one (an API, a relay) is not seen here.
    """
    from daimon.core.stores.long_jobs import scope

    row = await session.execute(
        text("""
        SELECT
            (SELECT count(*) FROM pg_locks
              WHERE locktype = 'advisory' AND granted
                AND pid IS DISTINCT FROM pg_backend_pid()
                AND database = (SELECT oid FROM pg_database
                                WHERE datname = current_database())),
            (SELECT count(*) FROM thread_lease
              WHERE (active ->> 'expires_at')::timestamptz > clock_timestamp())
    """)
    )
    locks, conversations = row.one()
    jobs = 0
    # The database shows a workspace's jobs only to a reader that names the workspace.
    for tenant_id in (await session.scalars(select(Tenant.id))).all():
        await scope(session, tenant_id)
        jobs += await session.scalar(_LIVE_JOBS, {"tenant": tenant_id}) or 0
    return locks, conversations, jobs
