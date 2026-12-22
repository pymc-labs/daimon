"""Liveness of adapter processes holding a PostgreSQL session advisory lock."""

from daimon.core._models import Tenant
from sqlalchemy import select, text
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncSession

# From the last committed heartbeat, stop occurs within probe interval + probe
# timeout + reconnect budget + hard exit. The margin covers event-loop scheduling
# and connection teardown; this timing bound is required for exclusion.
OWNER_PROBE_INTERVAL_S = 5
OWNER_PROBE_TIMEOUT_S = 5
OWNER_RETRY_BUDGET_S = 30
OWNER_HARD_EXIT_S = 100
OWNER_SCHEDULING_MARGIN_S = 40
OWNER_LOSS_GRACE_S = (
    OWNER_PROBE_INTERVAL_S
    + OWNER_PROBE_TIMEOUT_S
    + OWNER_RETRY_BUDGET_S
    + OWNER_HARD_EXIT_S
    + OWNER_SCHEDULING_MARGIN_S
)


async def owner_is_alive(session: AsyncSession | AsyncConnection, owner_key: int) -> bool:
    """Keep a disconnected owner protected until its fail-stop bound expires."""
    return bool(
        await session.scalar(
            text("""
        SELECT EXISTS (
            SELECT 1 FROM pg_locks
            WHERE locktype = 'advisory' AND granted AND objsubid = 1
              AND database = (SELECT oid FROM pg_database
                              WHERE datname = current_database())
              AND classid = CAST(:upper AS oid) AND objid = CAST(:lower AS oid)
        ) OR EXISTS (
            SELECT 1 FROM discord_worker_heartbeats
            WHERE owner_key = :key
              AND seen_at > clock_timestamp() - (:grace * interval '1 second')
        )
    """),
            {
                "upper": owner_key >> 32,
                "lower": owner_key & 0xFFFFFFFF,
                "key": owner_key,
                "grace": OWNER_LOSS_GRACE_S,
            },
        )
    )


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
