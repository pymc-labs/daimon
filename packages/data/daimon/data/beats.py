"""The copy worker's heartbeat: what each worker process reports, and what `status` makes of it.

A worker process writes its row of `data.worker_beats` every `BEAT_EVERY` seconds
(`daimon.data.service`): the units of work its loop has committed and its steps that failed in
a row. `progress_at` moves only when the count went up. A report is fresh within
`Limits.beat_max` of the database's clock, which leases use too; only fresh rows count, since
every process start adds a row. `WorkerPart` says, for a source that copies, that no worker
has reported (`worker.silent`), that one reports and has done no work for `Limits.stall_max`
while the source has work a worker can do now (`worker.stalled`: `daimon.data.copy.runnable`,
the worker's own read of what is due, so work waiting on Discord does not count and work due
beside it does), or that its steps fail (`worker.failing`).
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from typing import Final

from daimon.core.data_store.query import first_row
from daimon.data.copy import runnable
from daimon.data.sources import words
from daimon.data.status import Context, Line, Slot
from pydantic import BaseModel, ConfigDict
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine

#: Seconds between a worker's reports.
BEAT_EVERY: Final = 30.0


@dataclass(frozen=True, slots=True)
class Limits:
    """How long a copy worker may go without reporting (`beat_max`), or reporting with no unit
    of work committed while there is work (`stall_max`), before it is said to have stopped or
    to be stuck."""

    beat_max: timedelta = timedelta(minutes=2)
    stall_max: timedelta = timedelta(minutes=30)


_BEAT = """INSERT INTO data.worker_beats (worker, units, failed_steps, release)
VALUES (:w, :u, :f, :r)
ON CONFLICT (worker) DO UPDATE SET beat_at = now(), units = excluded.units,
  failed_steps = excluded.failed_steps, release = excluded.release,
  progress_at = CASE WHEN excluded.units > data.worker_beats.units THEN now()
                ELSE data.worker_beats.progress_at END"""
#: The fresh reports, and the latest of any age, each through the index on `beat_at`: never
#: the whole history of reports.
READ_BEATS = (
    "SELECT (SELECT max(beat_at) FROM data.worker_beats) AS last_beat, count(*) AS fresh, "
    "max(progress_at) AS progress_at, coalesce(max(failed_steps), 0) AS failed_steps, "
    "now() AS now FROM data.worker_beats WHERE beat_at >= now() - CAST(:beat_max AS interval)"
)


class _Beats(BaseModel):
    model_config = ConfigDict(frozen=True)

    last_beat: datetime | None
    fresh: int
    progress_at: datetime | None
    failed_steps: int
    now: datetime


async def beat(
    engine: AsyncEngine, worker: str, units: int, *, failed_steps: int, release: str
) -> None:
    """Report that `worker` is alive, with its loop's committed units and failed steps."""
    args = {"w": worker, "u": units, "f": failed_steps, "r": release}
    async with engine.begin() as conn:
        await conn.execute(text(_BEAT), args)


#: The states in which a worker is expected.
_EXPECTED: Final = ("stopped", "first_copy", "waiting", "catching_up", "up_to_date")


@dataclass(frozen=True, slots=True)
class WorkerPart:
    """How the deployment's copy worker is doing, said on each source that needs one; nothing
    while it is healthy."""

    limits: Limits = field(default_factory=Limits)
    slot: Slot = "worker"

    async def lines(self, at: Context) -> Sequence[Line]:
        state = at.state()
        if state not in _EXPECTED:
            return ()
        args = {"beat_max": self.limits.beat_max}
        beats = await first_row(at.conn, _Beats, READ_BEATS, args)
        if beats is None or not beats.fresh or beats.progress_at is None:
            last = None if beats is None else beats.last_beat
            return (Line("worker.silent", "problem", words.worker_silent(last)),)
        out: list[Line] = []
        idle = beats.progress_at < beats.now - self.limits.stall_max
        if idle and await runnable(at.conn, at.source, at.now):
            out.append(Line("worker.stalled", "problem", words.worker_stalled(beats.progress_at)))
        if beats.failed_steps:
            out.append(Line("worker.failing", "problem", words.worker_failing(beats.failed_steps)))
        return out
