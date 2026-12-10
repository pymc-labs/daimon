"""The chat process's marks: what Discord announced changed, written where the copy reads it.

Discord tells the chat process that a message was edited or deleted, messages were deleted in
bulk, or a thread or channel was deleted (`daimon.adapters.discord.data_changes`). Each becomes
a row of `data.day_marks` on every source that copies the server, in one transaction per
server. From that commit the reading policy hides a delete, a whole-room delete and a removed
thread; an edit leaves the old words readable until the copy reads the day again
(`daimon.data.copy`). `write_marks` is the chat process's writer of a fresh mark,
`hide_named_days` a scrub's (`daimon.data.sources.scrub`) and `hold_for_review` the copy's own
hold on a day it no longer finds (`daimon.data.copy.review`); otherwise the copy writes only a
refused one.

What the copy's scheduler is handed, whole: a new row has `seq = nextval('data.change_seq')`,
`refusals` 0 from the column's default, and NULL `refused_at`, `walk_seq` and `walked_through`;
a repeat changes only `seq`, so a refusal and its count stay. Nothing else is written: no
`source_work` update, no due time, no notice.

The source's work row is the lock shared with `publish`. `hold_work` takes it FOR KEY SHARE,
in `source_id` order, before any other row of the store, and the writer never upgrades it:

- `publish` and the copy's removal of held days (`daimon.data.copy.review.settle`) take it
  FOR UPDATE, so each waits for a writer that holds it, and a writer waits for either at most
  `lock_wait_ms` per lock, then fails; its caller keeps the batch.
- The worker's lease and fence update only non-key columns of the row, which KEY SHARE does
  not block. A mark committed after a read took its number outlives that read's commit, which
  deletes only older marks (`CopyLease.tla`).
- Mark rows are taken in key order (the insert is sorted), so two writers wait for each other
  but do not deadlock. The worker's day commit deletes a day's marks in the planner's order.
  Its ordinary plan, an index scan, takes them in the writer's key order, so the two cannot
  deadlock under it; a sequential or bitmap scan can take them in another order, and then the
  two can deadlock on two marks of one day: Postgres aborts one. For that case the writer's
  caller keeps its batch and tries again; the worker tries its write once more, and after a
  second abort refuses the unit (its mark counts a refusal) and skips the room for the run.

A scrub holds the work rows of every source of the workspace (`hold_workspace_work`), retired
ones too, in the same mode and order, then the scrub gate, and writes a `delete` mark on each
stored day that names the person, in one statement.

The chat process imports this module, so it imports nothing of `daimon.data.copy` or
`daimon.data.connectors`: their packages load the rate budgets that chat never touches.
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC, date, datetime
from typing import Final

from daimon.core.audience import scope
from daimon.core.config import Settings
from daimon.core.data_store.query import all_rows, first_row
from daimon.core.directory import NO_DAY, MarkKind
from daimon.core.ids import SourceId, TenantId
from daimon.data.demo_chat import DEMO_CHAT_ROWS, demo_chat_on
from pydantic import BaseModel
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine

#: Discord's epoch, in milliseconds since 1970: a snowflake's top bits count from it.
DISCORD_EPOCH_MS: Final = 1_420_070_400_000
#: The longest a mark's write waits for one lock, `publish`'s on a work row among them.
MARK_LOCK_WAIT_MS: Final = 2_000


def day_of(snowflake: int | str) -> date:
    """The UTC day a snowflake was made on: the day the copy stores a message under."""
    ms = (int(snowflake) >> 22) + DISCORD_EPOCH_MS
    return datetime.fromtimestamp(ms / 1000, UTC).date()


@dataclass(frozen=True, slots=True)
class MarkIn:
    """One mark to write: a day of a room (`edit`, `delete`), or a whole room or thread
    (`room_edit`, `room_delete`, `thread_gone`) on `NO_DAY`. `channel_id` is the Discord id of
    the room that holds the days: a thread's own id for a message in a thread."""

    channel_id: str
    kind: MarkKind
    day: date = NO_DAY


#: Every source that copies the server and takes marks: started or published, active or
#: disabled (it heals when enabled again); a retired one takes none.
_HOLD_WORK_FOR_MARK = (
    "SELECT w.source_id FROM data.source_work w JOIN data.sources s ON s.id = w.source_id "
    "WHERE s.kind = 'discord' AND s.connection = :g "
    "AND s.publication IN ('started', 'shadow', 'published') "
    "ORDER BY w.source_id FOR KEY SHARE OF w"
)
#: Every source of the workspace with a work row, whatever its publication: a purged one has
#: none left.
_WORKSPACE_WORK = "SELECT source_id FROM data.source_work WHERE tenant_id = :t ORDER BY source_id"
_HOLD_WORKSPACE_WORK = f"{_WORKSPACE_WORK} FOR KEY SHARE"
#: A `delete` mark on each stored day that names the person, in key order as `_UPSERT` takes
#: them; the days marked come back. A purge's last step deletes those of its source.
_HIDE_NAMED = (
    "INSERT INTO data.day_marks (source_id, tenant_id, channel_id, day, kind) "
    "SELECT DISTINCT r.source_id, r.tenant_id, r.payload->>'channel', "
    "CAST(r.payload->>'day' AS date), 'delete' FROM data.record_people p "
    "JOIN data.records r ON r.id = p.record_id "
    "WHERE p.tenant_id = :t AND p.person_key = :k ORDER BY 1, 3, 4 "
    "ON CONFLICT (source_id, channel_id, kind, day) DO UPDATE SET seq = nextval('data.change_seq') "
    "RETURNING source_id"
)
_FEATURE = f"SELECT {DEMO_CHAT_ROWS} AS rows"
_UPSERT = (
    "INSERT INTO data.day_marks (source_id, tenant_id, channel_id, day, kind) "
    "SELECT :s, :t, c, d, k FROM unnest(CAST(:c AS text[]), CAST(:d AS date[]), "
    "CAST(:k AS text[])) AS m(c, d, k) ORDER BY c, k, d "
    "ON CONFLICT (source_id, channel_id, kind, day) DO UPDATE SET seq = nextval('data.change_seq')"
)
#: The copy's hold on each day, in key order; a day already held keeps its mark as it is.
_HOLD = (
    "INSERT INTO data.day_marks (source_id, tenant_id, channel_id, day, kind) "
    "SELECT :s, :t, c, d, 'review' FROM unnest(CAST(:c AS text[]), CAST(:d AS date[])) "
    "AS m(c, d) ORDER BY c, d ON CONFLICT (source_id, channel_id, kind, day) DO NOTHING"
)


class _Held(BaseModel):
    source_id: SourceId


class _Feature(BaseModel):
    rows: str


async def copies_on(conn: AsyncConnection, tenant: TenantId, settings: Settings) -> bool:
    """Whether Server history is on for the workspace, by the worker's own rule, read in the
    caller's transaction, which it names the workspace for: the mark writer's and the
    directory's one switch. The deployment's setting comes from ``settings``, this process's
    own, and no lock holds it: while a switch-off at the deployment rolls out, a process
    started before it still reads on."""
    await scope(conn, tenant)
    feature = await first_row(conn, _Feature, _FEATURE, {})
    return feature is not None and demo_chat_on(settings, tenant, feature.rows)


async def hold_work(
    conn: AsyncConnection, guild: str, *, wait_ms: int = MARK_LOCK_WAIT_MS
) -> list[SourceId]:
    """The work rows of the sources that copy `guild`, held FOR KEY SHARE until the caller's
    transaction ends, in `source_id` order. The first lock of the transaction on the store's
    rows, and never upgraded: the caller then takes no lease, no fence and no `publish`.
    Each lock waits at most `wait_ms` (the rest of the transaction too), then Postgres
    raises `lock_not_available`."""
    await conn.execute(text(f"SET LOCAL lock_timeout = {int(wait_ms)}"))
    return [r.source_id for r in await all_rows(conn, _Held, _HOLD_WORK_FOR_MARK, {"g": guild})]


async def write_marks(
    engine: AsyncEngine,
    tenant: TenantId,
    guild: str,
    marks: Sequence[MarkIn],
    settings: Settings,
    *,
    lock_wait_ms: int = MARK_LOCK_WAIT_MS,
) -> int:
    """Write `marks` on every source of the workspace `tenant` that copies `guild`, in one
    transaction: the rows written, 0 with Server history off in the workspace (nothing is owed)
    or no such source. The caller passes the server's own workspace. Server history is read by the
    worker's own rule. Raises what the store raises; nothing is written then."""
    if not marks:
        return 0
    async with engine.begin() as conn:
        if not await copies_on(conn, tenant, settings):
            return 0
        unique = list(dict.fromkeys(marks))
        written = 0
        for source in await hold_work(conn, guild, wait_ms=lock_wait_ms):
            args = {
                "s": source,
                "t": tenant,
                "c": [m.channel_id for m in unique],
                "d": [m.day for m in unique],
                "k": [m.kind for m in unique],
            }
            written += (await conn.execute(text(_UPSERT), args)).rowcount
    return written


async def hold_workspace_work(conn: AsyncConnection, tenant: TenantId) -> list[SourceId]:
    """The work rows of every source of the workspace that has one, retired ones too, held
    FOR KEY SHARE until the caller's transaction ends, in `source_id` order, with no lock
    wait of its own: the first lock of a scrub. A row deleted while it waited (a purge's last
    step) is not held."""
    await scope(conn, tenant)
    return [r.source_id for r in await all_rows(conn, _Held, _HOLD_WORKSPACE_WORK, {"t": tenant})]


async def started_since(
    conn: AsyncConnection, tenant: TenantId, held: list[SourceId]
) -> list[SourceId]:
    """The workspace's work rows, read now and not locked, that are not among ``held``: the
    sources started since ``held`` was taken, which a scrub must hold before it marks."""
    rows = await all_rows(conn, _Held, _WORKSPACE_WORK, {"t": tenant})
    return [r.source_id for r in rows if r.source_id not in held]


async def hide_named_days(conn: AsyncConnection, tenant: TenantId, person_key: str) -> int:
    """A `delete` mark on every stored day of the workspace that names `person_key`, in one
    statement, so the reading policy hides each from this commit. The caller holds every
    work row (`hold_workspace_work`) and the scrub gate. Written whatever Server history says,
    unlike `write_marks`: it only hides, and a copy that is off reads nothing again until it
    is on. Returns how many days it marked."""
    return len(await all_rows(conn, _Held, _HIDE_NAMED, {"t": tenant, "k": person_key}))


async def hold_for_review(
    conn: AsyncConnection, tenant: TenantId, source: SourceId, days: Sequence[tuple[str, date]]
) -> None:
    """A `review` mark on each day (channel and day) of the source, so the reading policy
    hides it from this commit: the copy's hold on a stored day Discord no longer shows. The
    caller holds the source's work row under its lease (or raised the lease's number), and
    lists the days in `daimon.data.copy.review.stage`."""
    if not days:
        return
    args = {"s": source, "t": tenant, "c": [c for c, _ in days], "d": [d for _, d in days]}
    await conn.execute(text(_HOLD), args)
