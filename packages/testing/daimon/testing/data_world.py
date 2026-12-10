"""A workspace with a source in the data store, made and written by the app's test login; the
server history's read as one call of its tool makes it, with that call's receipt; and the receipts
as main's login reads them back.

The demo's seed uses `World` outside pytest, so the template's module (which imports pytest) is
imported here for its type alone."""

from __future__ import annotations

import uuid
from collections.abc import Callable, Collection, Mapping, Sequence, Set
from dataclasses import dataclass, replace
from datetime import UTC, datetime
from typing import TYPE_CHECKING

from daimon.core.audience import PUBLIC, AccessExpr, AudienceContext, scope
from daimon.core.directory import claim_publication, record_main_set
from daimon.core.ids import HolderKey, ReceiptId, RecordId, SourceId, TenantId
from daimon.data.read_tool import MAX_RECORDS, DemoRecord, read_demo_records
from daimon.data.store import (
    CHAT_WINDOW,
    CallReceipt,
    Deadline,
    Epochs,
    Publication,
    RecordIn,
    Visible,
    main_set,
    visible_to,
    write_record,
)
from daimon.data.store.read import open_read
from pydantic import BaseModel
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine, create_async_engine
from sqlalchemy.pool import AsyncAdaptedQueuePool

if TYPE_CHECKING:
    from daimon.testing.data_template import DataTemplate


@dataclass(frozen=True, slots=True)
class DataDb:
    """A cloned database and the logins that connect to it."""

    template: DataTemplate
    name: str

    def engine(self, role: str | None = None, *, connections: int = 5) -> AsyncEngine:
        """An engine as ``role`` (the app's test login by default) that keeps up to
        ``connections`` connections and hands them out again, checked before each use, as a
        server's pool does (`daimon.core.db.build_engine`); with 1, every use shares one
        session."""
        url = self.template.url(role or self.template.app_role, self.name)
        return create_async_engine(
            url,
            poolclass=AsyncAdaptedQueuePool,
            pool_size=connections,
            max_overflow=0,
            pool_pre_ping=True,
        )


@dataclass(frozen=True, slots=True)
class Written:
    """A record a test wrote, and the id of its access expression."""

    id: RecordId
    acl: int


#: Main's room facts are fresh past every test's clock unless a test says otherwise.
FRESH_UNTIL = datetime(2100, 1, 1, tzinfo=UTC)
#: The day a written record is of, unless a test says otherwise.
DAY = datetime(2026, 12, 1, tzinfo=UTC)

_MAIN_PUBLISHES = (
    "INSERT INTO discord_audience_state (tenant_id, complete, generation, fresh_until, "
    "updated_at) VALUES (:t, true, 1, :f, now()) ON CONFLICT (tenant_id) DO UPDATE SET "
    "complete = true, generation = discord_audience_state.generation + 1, fresh_until = :f "
    "RETURNING generation, changes, withdrawals"
)
_MAIN_AS_IT_IS = (
    "SELECT generation, changes, withdrawals FROM discord_audience_state WHERE tenant_id = :t"
)


@dataclass(frozen=True, slots=True)
class World:
    """One workspace with a published source, made by the app's test login. ``owner`` is
    main's own login, which writes main's rows (``tenants``): the store's login holds no
    grant to write them."""

    engine: AsyncEngine
    owner: AsyncEngine
    tenant_id: TenantId
    source_id: SourceId

    async def as_owner(self, sql: str, params: Mapping[str, object]) -> None:
        """Run ``sql`` as main's own login, in its own transaction."""
        async with self.owner.begin() as conn:
            await conn.execute(text(sql), dict(params))

    async def main_writes(
        self, *, fresh_until: datetime | None = FRESH_UNTIL
    ) -> tuple[int, int, int]:
        """`main_writes` for this workspace."""
        return await main_writes(self.owner, self.tenant_id, fresh_until=fresh_until)

    async def main_publishes(
        self, *, fresh_until: datetime | None = FRESH_UNTIL
    ) -> tuple[int, int, int]:
        """`main_publishes` for this workspace."""
        return await main_publishes(
            self.engine, self.owner, self.tenant_id, fresh_until=fresh_until
        )

    async def other_workspace(self) -> TenantId:
        """A second workspace, as main records one."""
        return await add_workspace(self.owner)

    async def add_source(self, publication: Publication = "published") -> SourceId:
        """A source of this workspace, written as the app's test login."""
        source_id = SourceId(uuid.uuid4())
        async with self.engine.begin() as conn:
            await scope(conn, self.tenant_id)
            await conn.execute(
                text(
                    "INSERT INTO data.sources (id, tenant_id, kind, connection, publication) "
                    "VALUES (:i, :t, 'chat', :c, :p)"
                ),
                {"i": source_id, "t": self.tenant_id, "c": str(source_id), "p": publication},
            )
        return source_id

    async def write(
        self,
        expr: AccessExpr,
        *,
        source_id: SourceId | None = None,
        title: str = "day",
        chunks: tuple[str, ...] = ("hello",),
        occurred_at: datetime = DAY,
    ) -> Written:
        record = RecordIn(
            id=RecordId(uuid.uuid4()),
            tenant_id=self.tenant_id,
            source_id=source_id or self.source_id,
            kind=CHAT_WINDOW,
            expr=expr,
            title=title,
            payload={"room": "general"},
            chunks=chunks,
            occurred_at=occurred_at,
        )
        async with self.engine.begin() as conn:
            acl = await write_record(conn, record)
        return Written(record.id, acl)

    async def visible_to(self, held: Set[HolderKey]) -> list[Visible]:
        """The expressions a reader holding ``held`` may see, as the store works them out."""
        async with self.engine.begin() as conn:
            await scope(conn, self.tenant_id)
            return await visible_to(conn, self.tenant_id, held)

    def call(self) -> CallReceipt:
        """One call of server history's read in this workspace, as its receipt starts."""
        return call_receipt(self.tenant_id)

    async def read(
        self,
        audience: AudienceContext,
        *,
        limit: int = MAX_RECORDS,
        query: str | None = None,
    ) -> list[DemoRecord]:
        """What ``audience`` is shown by one call of the read, with its own receipt."""
        return await read_demo_records(
            self.engine, audience, receipt=self.call(), limit=limit, query=query
        )


def call_receipt(tenant_id: TenantId, tool: str = "search_server_history") -> CallReceipt:
    """One call of ``tool`` (server history's read) in workspace ``tenant_id``, as its receipt
    starts, with a deadline a minute away."""
    return CallReceipt(
        ReceiptId(uuid.uuid4()), tenant_id, None, tool, deadline=Deadline.after(60.0)
    )


def on_clock(audience: AudienceContext, now: Callable[[], datetime]) -> AudienceContext:
    """``audience`` whose own time (``use_time``, which a read checks main's facts at) is
    ``now()``."""
    start = audience.at
    return replace(audience, clock=lambda: (now() - start).total_seconds(), built=0.0)


def reads(expr: AccessExpr, held: Set[HolderKey]) -> bool:
    """The oracle, written apart from the store's: a reader holding ``held`` (and always
    ``public``) may read ``expr`` when every clause has a holder it holds."""
    have = {*held, PUBLIC}
    return all(any(h in have for h in clause) for clause in expr.clauses)


async def main_writes(
    owner: AsyncEngine, tenant_id: TenantId, *, fresh_until: datetime | None = FRESH_UNTIL
) -> tuple[int, int, int]:
    """Main writes a new set of the server's room facts, complete and fresh until
    ``fresh_until``, by its own login (None: its facts stay as a test wrote them). Main's mark
    and withdrawal count."""
    async with owner.begin() as conn:
        if fresh_until is None:
            row = await conn.execute(text(_MAIN_AS_IT_IS), {"t": tenant_id})
        else:
            row = await conn.execute(text(_MAIN_PUBLISHES), {"t": tenant_id, "f": fresh_until})
        generation, changes, withdrawals = row.one()
    return generation, changes, withdrawals


async def main_publishes(
    app: AsyncEngine,
    owner: AsyncEngine,
    tenant_id: TenantId,
    *,
    fresh_until: datetime | None = FRESH_UNTIL,
) -> tuple[int, int, int]:
    """Main publishes the server's room facts (`main_writes`), and the directory records it
    was written for them, as a whole publication does (by the app's login): a read of the
    workspace opens. Main's mark and withdrawal count."""
    generation, changes, withdrawals = await main_writes(owner, tenant_id, fresh_until=fresh_until)
    async with app.begin() as conn:
        await claim_publication(conn, tenant_id, main_mark=(generation, changes))
        await record_main_set(
            conn, tenant_id, main_mark=(generation, changes), withdrawals=withdrawals
        )
    return generation, changes, withdrawals


async def open_bound(
    conn: AsyncConnection,
    tenant_id: TenantId,
    visible: Sequence[Visible],
    epochs: Epochs,
    *,
    rooms: Collection[str] = (),
) -> None:
    """Open a read context from expressions worked out by the test, bound to main's facts as
    they stand, as the Discord reader opens one (``read_for``): for a test that reads a Discord
    source without building an audience."""
    state = await main_set(conn, tenant_id, generation=None, clock=lambda: datetime.now(UTC))
    await open_read(
        conn, tenant_id=tenant_id, visible=visible, epochs=epochs, main=state, rooms=rooms
    )


async def add_workspace(owner: AsyncEngine) -> TenantId:
    """A workspace, as main records one, written by main's own login."""
    tenant_id = TenantId(uuid.uuid4())
    async with owner.begin() as conn:
        await conn.execute(
            text("INSERT INTO tenants (id, platform, external_id) VALUES (:i, 'discord', :e)"),
            {"i": tenant_id, "e": str(tenant_id)},
        )
    return tenant_id


async def make_world(engine: AsyncEngine, *, owner: AsyncEngine) -> World:
    """A workspace (main's `tenants` row, written by main's own login) with one published
    source, written by the app's test login."""
    tenant_id = await add_workspace(owner)
    bare = World(engine, owner, tenant_id, SourceId(uuid.uuid4()))
    return World(engine, owner, tenant_id, await bare.add_source())


class StoredItem(BaseModel):
    """One released item of a stored receipt."""

    ref: str
    why: str
    expr_id: int | None
    label: str | None
    owner_account_id: uuid.UUID | None


class StoredReceipt(BaseModel):
    """A read receipt as main's login reads it back, with its items in order."""

    tool: str
    outcome: str
    token_id: uuid.UUID | None
    account_id: uuid.UUID | None
    turn_origin_id: uuid.UUID | None
    place: str | None
    attempts: int
    content_epoch: int | None
    directory_generation: int | None
    file_revision: int | None
    items: list[StoredItem]


_RECEIPTS = text(
    "SELECT r.tool, r.outcome, r.token_id, r.account_id, r.turn_origin_id, r.place, "
    "r.attempts, r.content_epoch, r.directory_generation, r.file_revision, "
    "coalesce((SELECT json_agg(json_build_object('ref', i.ref, 'why', i.why, "
    "'expr_id', i.expr_id, 'label', i.label, 'owner_account_id', i.owner_account_id) "
    "ORDER BY i.ord) FROM data.read_receipt_items i WHERE i.receipt_id = r.id), '[]') "
    "AS items FROM data.read_receipts r WHERE r.tenant_id = :t ORDER BY r.created_at"
)


async def stored_receipts(owner: AsyncEngine, tenant_id: TenantId) -> list[StoredReceipt]:
    """The workspace's read receipts, oldest first, read by main's login, which owns them."""
    async with owner.connect() as conn:
        rows = await conn.execute(_RECEIPTS, {"t": tenant_id})
        return [StoredReceipt.model_validate(row, from_attributes=True) for row in rows]
