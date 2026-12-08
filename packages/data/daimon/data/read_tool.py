"""The demo chat's one read: where the read rule is applied to stored records.

The caller builds the audience (who asks, from where, which rooms they read) from its own
call; this function applies it through the store's read entry (``open_for``), in one
transaction under one read context, so everything it returns was allowed under one decision.
With no audience it reads nothing. An audience that has expired, or that the directory or the
content moved past, raises ``StaleRead`` and reads nothing: the caller builds it again.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime

from daimon.core.audience import AudienceContext
from daimon.core.ids import RecordId
from daimon.data.store import CHUNKS_VIEW, RECORDS_VIEW, open_for, stale_reads
from pydantic import BaseModel, ConfigDict
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine

__all__ = ["MAX_RECORDS", "DemoRecord", "read_demo_records"]

MAX_RECORDS = 20
"""The most records one read returns."""

_NEWEST = (
    "SELECT r.id, r.title, string_agg(c.text, '' ORDER BY c.ord) AS text "
    f"FROM {RECORDS_VIEW} r JOIN {CHUNKS_VIEW} c ON c.record_id = r.id "
    "GROUP BY r.id, r.title, r.occurred_at ORDER BY r.occurred_at DESC, r.title, r.id "
    "LIMIT :n"
)


@dataclass(frozen=True, slots=True)
class DemoRecord:
    """One stored record as the reader sees it: its id, title and text."""

    id: RecordId
    title: str
    text: str


class _Row(BaseModel):
    model_config = ConfigDict(frozen=True)

    id: RecordId
    title: str
    text: str


async def read_demo_records(
    engine: AsyncEngine,
    audience: AudienceContext | None,
    *,
    limit: int = MAX_RECORDS,
    now: datetime | None = None,
) -> list[DemoRecord]:
    """The newest records the asker may read from where they ask, with their text, at most
    ``limit`` (1 to ``MAX_RECORDS``). ``now`` is the time of use (default: the audience's
    own clock)."""
    if audience is None:
        return []
    limit = max(1, min(limit, MAX_RECORDS))
    async with stale_reads(), engine.begin() as conn:
        await open_for(conn, audience, now=now or audience.use_time())
        result = await conn.execute(text(_NEWEST), {"n": limit})
        rows = [_Row.model_validate(row, from_attributes=True) for row in result]
    return [DemoRecord(row.id, row.title, row.text) for row in rows]
