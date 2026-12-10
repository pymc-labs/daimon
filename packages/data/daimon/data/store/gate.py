"""The scrub gate: a day that names people is written under the tombstones in force.

Each workspace has one row in `data.scrub_state`, its gate, whose generation moves with each
person scrubbed; `data.tombstones` keeps each scrubbed person's key for good. A writer of a
day that names people (the Discord copy) holds the gate FOR SHARE from before it renders the
day to its commit (`hold_gate`): the tombstones it renders with are read in a statement after
the lock is held, so none can be added until the day is stored. The keys of erased accounts
waiting for their scrub (`data.erasures`) are read with them, so a copy started after an
erasure never stores the name. Its write checks the
generation it rendered under (`check_rendered_under`): a day rendered before a scrub
committed is `ScrubStale` and is not stored. The copy renders in its write's own
transaction, holding the gate (`daimon.data.copy.state.Render`), so its days are never stale.
A scrub takes the gate FOR UPDATE (`take_exclusive`): it waits for every write in flight and
holds new ones off until its tombstone has committed (`entomb`).

The gate is the second lock of the store's order: after the sources' work rows, before the
day rows (`daimon.data.sources.scrub`).
"""

from __future__ import annotations

from dataclasses import dataclass

from daimon.core.audience import scope
from daimon.core.data_store.query import first_row
from daimon.core.errors import DaimonError
from daimon.core.ids import TenantId
from pydantic import BaseModel, ConfigDict
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncConnection

_ENSURE = "INSERT INTO data.scrub_state (tenant_id) VALUES (:t) ON CONFLICT DO NOTHING"
#: The row locked and its generation read in one statement: one that waited for a scrub's
#: lock reads the row the scrub left.
_SHARE = "SELECT generation FROM data.scrub_state WHERE tenant_id = :t FOR SHARE"
_UPDATE = "SELECT generation FROM data.scrub_state WHERE tenant_id = :t FOR UPDATE"
#: The tombstones, and the erased accounts still waiting for the copy worker's scrub
#: (`daimon.data.sources.erased`): a day rendered meanwhile never stores their names either.
_KEYS = (
    "SELECT coalesce(array_agg(person_key), '{}') AS keys FROM ("
    "SELECT person_key FROM data.tombstones WHERE tenant_id = :t "
    "UNION SELECT person_key FROM data.erasures WHERE tenant_id = :t) AS k"
)
_ENTOMB = (
    "INSERT INTO data.tombstones (tenant_id, person_key, generation) "
    "SELECT :t, :k, generation + 1 FROM data.scrub_state WHERE tenant_id = :t "
    "ON CONFLICT DO NOTHING RETURNING generation"
)
_MOVE = "UPDATE data.scrub_state SET generation = :g WHERE tenant_id = :t"


class ScrubStale(DaimonError):
    """A day rendered under an older scrub generation than the one in force: it may name a
    person scrubbed since, so it is not stored."""


@dataclass(frozen=True, slots=True)
class Tombstones:
    """The keys a day renders as "name removed" in a workspace: each scrubbed person's and
    each erased account's waiting for its scrub; and the generation the scrubs make up."""

    generation: int
    keys: frozenset[str]


class _Generation(BaseModel):
    model_config = ConfigDict(frozen=True)

    generation: int


class _Keys(BaseModel):
    model_config = ConfigDict(frozen=True)

    keys: list[str]


async def _locked(conn: AsyncConnection, tenant: TenantId, lock: str) -> int:
    """The workspace's gate locked by ``lock``, made first if it has none; its generation."""
    await scope(conn, tenant)
    got = await first_row(conn, _Generation, lock, {"t": tenant})
    if got is None:
        await conn.execute(text(_ENSURE), {"t": tenant})
        got = await first_row(conn, _Generation, lock, {"t": tenant})
    if got is None:
        raise LookupError(f"workspace {tenant} has no scrub gate")
    return got.generation


async def hold_gate(conn: AsyncConnection, tenant: TenantId) -> Tombstones:
    """Hold the gate shared until the caller's transaction ends, then read the tombstones in
    a statement of its own, so they are every one committed before the lock and none can be
    added while it is held. The first lock a writer takes after its source's work row."""
    generation = await _locked(conn, tenant, _SHARE)
    keys = await first_row(conn, _Keys, _KEYS, {"t": tenant})
    return Tombstones(generation, frozenset(keys.keys if keys else ()))


async def check_rendered_under(conn: AsyncConnection, tenant: TenantId, rendered: int) -> None:
    """Hold the gate shared to the end of the caller's transaction and refuse a day rendered
    under another generation than the one in force (`ScrubStale`)."""
    now = await _locked(conn, tenant, _SHARE)
    if now != rendered:
        raise ScrubStale(f"rendered under scrub generation {rendered}, now {now}")


async def take_exclusive(conn: AsyncConnection, tenant: TenantId) -> int:
    """The gate for a scrub, held until its transaction ends: every write holding it shared
    has committed, and no new one starts. Returns its generation."""
    return await _locked(conn, tenant, _UPDATE)


async def entomb(conn: AsyncConnection, tenant: TenantId, person_key: str) -> bool:
    """Keep ``person_key`` as scrubbed, for good, and move the generation, under the gate the
    caller holds exclusively. False when it was already kept: nothing changes."""
    made = await first_row(conn, _Generation, _ENTOMB, {"t": tenant, "k": person_key})
    if made is None:
        return False
    await conn.execute(text(_MOVE), {"t": tenant, "g": made.generation})
    return True
