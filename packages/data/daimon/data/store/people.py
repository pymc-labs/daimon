"""Who a stored day names: written with the day, found and cleared by a scrub.

`data.record_people` lists each person a day names, by key (`daimon.core.ids.person_identity`)
and role, for the day's current revision: a day's write replaces its rows and moves its
revision in one transaction, and a deferred foreign key refuses a commit that moved one without
the other. The rows come from the messages as the copy read them, never from the words, so a
person is found by key whatever name they had. A day's `people_rev` says the rows were built
for its revision, also when it names nobody; a day with words and without that mark was
stored before the rows existed and cannot be found by key (`unready`).
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from typing import Literal

from daimon.core.audience import scope
from daimon.core.data_store.query import all_rows
from daimon.core.ids import RecordId, SourceId, TenantId
from pydantic import BaseModel, ConfigDict
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncConnection

type PersonRole = Literal["author", "mention"]
"""How a day names a person: as the author of a message, or mentioned in one."""


@dataclass(frozen=True, slots=True, order=True)
class PersonRef:
    """A person a day names, in one role, and how many times."""

    key: str
    role: PersonRole
    n: int = 1


_WRITE = (
    "INSERT INTO data.record_people (record_id, tenant_id, source_id, revision, person_key, "
    "role, n) SELECT :i, :t, :s, :v, k, r, n FROM unnest(CAST(:k AS text[]), "
    "CAST(:r AS text[]), CAST(:n AS integer[])) AS p(k, r, n)"
)
_FORGET = "DELETE FROM data.record_people WHERE record_id = ANY(CAST(:i AS uuid[]))"
#: The one lookup of the days an erasure touches (`data.erasure_days`): those that name a
#: person, which a scrub rewrites, and while any is asked for, those whose people were never
#: recorded. The reader's rule withholds both while an erased account waits (`erasure_withheld`).
ERASURE_DAYS = "data.erasure_days"
#: Days that still name the person, locked in id order, as every writer of days locks them.
_NAMING = (
    "SELECT r.id FROM data.records r WHERE r.tenant_id = :t AND r.id IN ("
    f"SELECT d.record_id FROM {ERASURE_DAYS}(:t, ARRAY[CAST(:k AS text)]) AS d WHERE d.named) "
    "ORDER BY r.id LIMIT :n FOR UPDATE OF r"
)
#: Of the locked days, those that still name the person, read again now that they are held:
#: one the copy rewrote while the lock was awaited names them no more and keeps its words.
#: Each takes a new revision, so a vector of its old words cannot be attached to it, and loses
#: the first message it names (`first_message`), which may be the person's: a read links to
#: its room until the copy renders it again.
_CLEAR = (
    "UPDATE data.records r SET body = '[]', revision = v.rev, people_rev = v.rev, "
    "payload = r.payload - 'first_message' FROM ("
    "SELECT d.id, nextval('data.content_rev_seq') AS rev FROM unnest(CAST(:i AS uuid[])) "
    "AS d(id)) v WHERE r.id = v.id AND EXISTS (SELECT 1 FROM data.record_people p "
    "WHERE p.record_id = r.id AND p.person_key = :k) RETURNING r.id"
)
#: Chunk rows in id order: word handling's batch takes them in that order too, holding no day.
_CHUNKS = (
    "DELETE FROM data.chunks WHERE id IN (SELECT id FROM data.chunks "
    "WHERE record_id = ANY(CAST(:i AS uuid[])) ORDER BY id FOR UPDATE)"
)
#: By source, including one being purged: its days keep their words until the purge ends.
_UNREADY = (
    "SELECT s.connection, s.publication = 'purging' AS purging, count(*) AS days "
    "FROM data.records r JOIN data.sources s ON s.id = r.source_id "
    "WHERE r.tenant_id = :t AND r.body <> '[]'::jsonb "
    "AND r.people_rev IS DISTINCT FROM r.revision GROUP BY 1, 2 ORDER BY 1, 2"
)


class _Day(BaseModel):
    model_config = ConfigDict(frozen=True)

    id: RecordId


class Unready(BaseModel):
    """A source's stored days that a scrub cannot find by key: its connection (a Discord
    server's id), whether a purge of it has begun and not ended, and how many."""

    model_config = ConfigDict(frozen=True)

    connection: str
    purging: bool
    days: int


async def write_people(
    conn: AsyncConnection,
    day: RecordId,
    at: tuple[TenantId, SourceId],
    revision: int,
    people: Sequence[PersonRef],
) -> None:
    """The rows of who ``day`` names at ``revision``, in the day's own write, after its old
    rows are gone (``forget_people``)."""
    if not people:
        return
    tenant, source = at
    args = {
        "i": day,
        "t": tenant,
        "s": source,
        "v": revision,
        "k": [p.key for p in people],
        "r": [p.role for p in people],
        "n": [p.n for p in people],
    }
    await conn.execute(text(_WRITE), args)


async def forget_people(conn: AsyncConnection, days: Sequence[RecordId]) -> None:
    """Every row of who ``days`` name, for a write that replaces them."""
    await conn.execute(text(_FORGET), {"i": list(days)})


async def unready(conn: AsyncConnection, tenant: TenantId) -> list[Unready]:
    """By source, the stored days with words that have no rows built for their revision:
    stored before who a day names was kept, so a scrub cannot find them by key. A source whose
    purge stopped part way is among them: its days keep their words until the purge ends."""
    await scope(conn, tenant)
    return await all_rows(conn, Unready, _UNREADY, {"t": tenant})


async def clear_named(
    conn: AsyncConnection, tenant: TenantId, person_key: str, limit: int
) -> int | None:
    """Delete the words, chunks (their stored words and vectors with them) and who-appears
    rows of up to ``limit`` stored days that name ``person_key``, the days locked in id
    order; each keeps its row, with no words and a new revision, until it is read again.
    How many were cleared, or None when no stored day names the person."""
    await scope(conn, tenant)
    args = {"t": tenant, "k": person_key}
    locked = await all_rows(conn, _Day, _NAMING, {**args, "n": limit})
    if not locked:
        return None
    cleared = await all_rows(conn, _Day, _CLEAR, {**args, "i": [d.id for d in locked]})
    ids = [d.id for d in cleared]
    await conn.execute(text(_CHUNKS), {"i": ids})
    await forget_people(conn, ids)
    return len(ids)
