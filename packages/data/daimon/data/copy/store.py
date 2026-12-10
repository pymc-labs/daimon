"""The copy's store: the one object through which a worker and its runner reach the copy's
tables.

`Store` is made of four parts: the numbered lease, the fence every write of a run starts with
and the stamp of the unit a write ends (`lease`); the writes of a run's outcomes (`outcomes`);
what the copy does next (`next_work`); and the bot credential's stop (`stop`). The rest is
here: the publication's boundary, what a run reads of its source once, a change number before a
read, the bot's budget, and a copy from the start.

`draw` takes a request's token from the bot's rate budget and reads Demo chat and the
credential's stop in the same statement: off or stopped rolls the token back. It needs no
lease, so a client that plans a copy before any source exists draws the same way.

`reset_progress` sets back what `RESET` lists, so a resumed source copies again from the start.
"""

from __future__ import annotations

from collections.abc import Mapping
from typing import Final

from daimon.core.data_store.query import first_row
from daimon.core.ids import BotId, SourceId, TenantId
from daimon.core.limits.discord_budget import (
    TAKE_SQL,
    Draw,
    DrawClass,
    cool,
    parse_draw,
    refused,
    take_params,
)
from daimon.data.copy.next_work import NextWork
from daimon.data.copy.outcomes import Outcomes
from daimon.data.copy.publication import debts, publish
from daimon.data.copy.state import Debts, FeatureOff, Lease, LeaseLost, ProviderKind, Work
from daimon.data.copy.stop import Credentials, CredentialStopped, Fingerprint
from daimon.data.demo_chat import DEMO_CHAT_ROWS
from pydantic import BaseModel, ConfigDict
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncConnection

_DRAW = (
    f"SELECT b.wait, b.why, {DEMO_CHAT_ROWS} AS features, EXISTS (SELECT 1 FROM "
    "data.credential_state c WHERE c.fingerprint = :fp AND c.stopped_at IS NOT NULL) AS stopped "
    f"FROM ({TAKE_SQL}) AS b"
)
_NEXT_SEQ = "SELECT nextval('data.change_seq') AS n"
_HOLD = f"SELECT {DEMO_CHAT_ROWS} AS features FROM data.source_work WHERE source_id = :s FOR UPDATE"
_WORK = (
    "SELECT s.kind, s.connection, s.excluded, data.still_copying(w.source_id) AS first_copy "
    "FROM data.source_work w JOIN data.sources s ON s.id = w.source_id WHERE w.source_id = :s"
)


class _Row(BaseModel):
    model_config = ConfigDict(frozen=True)


class _Held(_Row):
    features: str


class _Drawn(_Row):
    wait: float
    why: str
    features: str
    stopped: bool


class _Seq(_Row):
    n: int


class _WorkRow(_Row):
    kind: ProviderKind
    connection: str
    excluded: list[str]
    first_copy: bool


#: What a copy from the start sets back, by table and column: every room's place, newest
#: message and state, each parent's listing, the schedule's run and each pass's place, and
#: how often Discord refused a mark. The one list: a column that records how far a copy got
#: belongs here, or a resumed source keeps it. A row keeps its `born`: it is the row's own.
#: A mark's refusal goes with it safely, since every room is `scanning` again and reads
#: nothing until its own copy has ended.
RESET: Final[Mapping[str, Mapping[str, str]]] = {
    "copy_positions": {
        "state": "'scanning'",
        "committed_day": "NULL",
        "scanned_head": "NULL",
        "reason": "NULL",
        "unconfirmed": "false",
        "listed_head": "NULL",
        "new_pass": "NULL",
    },
    "parent_listings": {
        "full_listed": "false",
        "listed_through": "NULL",
        "list_before": "NULL",
        "list_started": "NULL",
    },
    "source_work": {
        "first_copy": "true",
        "continue_at": "NULL",
        "rewalk_since": "NULL",
        "rewalk_room": "NULL",
        "rewalk_day": "NULL",
        "rewalk_born": "NULL",
        "new_room": "NULL",
        "copy_item": "NULL",
        "copy_born": "0",
        "mark_run": "0",
        "sweep_room": "NULL",
        "sweep_day": "NULL",
        "sweep_upto": "NULL",
        "sweep_due_at": "NULL",
        "sweep_born": "NULL",
        "sweep_tick": "0",
        "continue_wait": "false",
    },
    "day_marks": {"refusals": "0", "refused_at": "NULL"},
}


async def reset_progress(conn: AsyncConnection, source: SourceId) -> None:
    """Set back everything `RESET` lists, in the caller's transaction, which holds the work
    row: the source copies again from the start, and no room reads until its own copy has
    ended again. Its marks (Discord's refusals of them forgotten), pending threads and stored
    days stay."""
    for table, columns in RESET.items():
        sets = ", ".join(f"{column} = {value}" for column, value in columns.items())
        await conn.execute(
            text(f"UPDATE data.{table} SET {sets} WHERE source_id = :s"), {"s": source}
        )


class Store(Outcomes, NextWork, Credentials):
    """The copy's tables for one deployment, with the fields of `Leased`: the lease and the
    fence, the writes of a run's outcomes, what to do next, the credential's stop, and the rest
    of this module."""

    async def draw(
        self,
        tenant: TenantId,
        bot: BotId,
        draw: DrawClass,
        *,
        route: str | None,
        credential: Fingerprint | None = None,
    ) -> Draw:
        """One request's token from the bot's budget, with Demo chat and the `credential`'s
        stop read in the same statement: off raises `FeatureOff`, stopped `CredentialStopped`,
        and the token goes back."""
        args = {**take_params(bot, draw, route=route), "fp": credential}
        async with self._begin(tenant) as conn:
            row = await first_row(conn, _Drawn, _DRAW, args)
            if row is None:
                raise RuntimeError("the budget's take gave no row")
            if credential is not None and row.stopped:
                raise CredentialStopped
            if not self._on(tenant, row.features):
                raise FeatureOff(f"Demo chat is off in workspace {tenant}")
            return parse_draw(row.wait, row.why)

    async def cool(self, tenant: TenantId, bot: BotId, *, on: str, seconds: float) -> None:
        """A 429's cooldown on the bot's budget, `on` the whole bot (``"global"``) or one
        route: every taker honours it. Writes no row of the copy. Given the run's floor however
        late: a cooldown lost would send every taker into it."""
        async with self._begin(tenant, floored=True) as conn:
            await cool(conn, bot, scope=on, seconds=seconds)

    async def refusal(self, tenant: TenantId, bot: BotId, status: int) -> None:
        """One refused answer (401, 403 or 429) counted on the bot's budget: past the limit,
        every take waits. Writes no row of the copy. Given the run's floor however late: a
        count lost is a refusal the limit never sees."""
        async with self._begin(tenant, floored=True) as conn:
            await refused(conn, bot, status=status)

    async def next_seq(self) -> int:
        """A change number, taken before a read's first page."""
        async with self.engine.connect() as conn:
            got = await first_row(conn, _Seq, _NEXT_SEQ, {})
            await conn.commit()
        if got is None:
            raise RuntimeError("the change sequence gave no number")
        return got.n

    async def debts(self, conn: AsyncConnection, source: SourceId) -> Debts:
        """What the source owes, in the caller's transaction, by the schedule's clock."""
        return await debts(conn, source, now=None if self.now is None else self.now())

    async def owed(self, lease: Lease) -> bool:
        """Whether the source owes anything (`debts`) or still holds a day an operator
        approved for removal: a run that skipped either ends `held`."""
        async with self._begin(lease.tenant) as conn:
            owed = await self.debts(conn, lease.source)
            return not owed.none() or owed.approved > 0

    async def publish(
        self, tenant: TenantId, source: SourceId, *, complete: bool = False
    ) -> Debts | None:
        """The publication (`publish`), with Demo chat read in the statement that holds the work
        row: None published (or already). Off raises `FeatureOff`; a source that is not
        `started` raises `NotStarted`. With `complete`, nothing is written
        and what is owed is returned unless the first copy is done and nothing is owed."""
        async with self._begin(tenant) as conn:
            row = await first_row(conn, _Held, _HOLD, {"s": source})
            if row is None:
                return await self.debts(conn, source)
            if not self._on(tenant, row.features):
                raise FeatureOff(f"Demo chat is off in workspace {tenant}")
            return await publish(
                conn, source, now=None if self.now is None else self.now(), complete=complete
            )

    async def work(self, lease: Lease) -> Work:
        """What the run reads of its source once: who it is, what is left out and whether its
        first copy runs (`data.still_copying`)."""
        async with self._begin(lease.tenant) as conn:
            row = await first_row(conn, _WorkRow, _WORK, {"s": lease.source})
        if row is None:
            raise LeaseLost(f"source {lease.source} has no work row")
        return Work(
            kind=row.kind,
            connection=row.connection,
            excluded=frozenset(row.excluded),
            first_copy=row.first_copy,
        )
