"""A workspace with a source in the data store, made and written by the app's test login.

The demo's seed uses `World` outside pytest, so the template's module (which imports pytest) is
imported here for its type alone."""

from __future__ import annotations

import uuid
from collections.abc import Mapping, Set
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import TYPE_CHECKING

from daimon.core.audience import PUBLIC, AccessExpr, scope
from daimon.core.ids import HolderKey, RecordId, SourceId, TenantId
from daimon.core.ma_identity import discord_workspace
from daimon.data.store import (
    CHAT_WINDOW,
    Publication,
    RecordIn,
    Visible,
    visible_to,
    write_record,
)
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine, create_async_engine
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
        ``connections`` connections and hands them out again, as a server's pool does; with 1,
        every use shares one session."""
        url = self.template.url(role or self.template.app_role, self.name)
        return create_async_engine(
            url, poolclass=AsyncAdaptedQueuePool, pool_size=connections, max_overflow=0
        )


@dataclass(frozen=True, slots=True)
class Written:
    """A record a test wrote, and the id of its access expression."""

    id: RecordId
    acl: int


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
            occurred_at=datetime(2026, 12, 1, tzinfo=UTC),
        )
        async with self.engine.begin() as conn:
            acl = await write_record(conn, record)
        return Written(record.id, acl)

    async def visible_to(self, held: Set[HolderKey]) -> list[Visible]:
        """The expressions a reader holding ``held`` may see, as the store works them out."""
        async with self.engine.begin() as conn:
            return await visible_to(conn, self.tenant_id, held)


def reads(expr: AccessExpr, held: Set[HolderKey]) -> bool:
    """The oracle, written apart from the store's: a reader holding ``held`` (and always
    ``public``) may read ``expr`` when every clause has a holder it holds."""
    have = {*held, PUBLIC}
    return all(any(h in have for h in clause) for clause in expr.clauses)


async def add_workspace(owner: AsyncEngine, guild: str | None = None) -> TenantId:
    """A workspace, as main records one, written by main's own login: the Discord server
    ``guild``'s own, or a new one."""
    tenant_id = discord_workspace(guild) if guild else TenantId(uuid.uuid4())
    async with owner.begin() as conn:
        await conn.execute(
            text("INSERT INTO tenants (id, platform, external_id) VALUES (:i, 'discord', :e)"),
            {"i": tenant_id, "e": guild or str(tenant_id)},
        )
    return tenant_id


async def make_world(engine: AsyncEngine, *, owner: AsyncEngine) -> World:
    """A workspace (main's `tenants` row, written by main's own login) with one published
    source, written by the app's test login."""
    tenant_id = await add_workspace(owner)
    bare = World(engine, owner, tenant_id, SourceId(uuid.uuid4()))
    return World(engine, owner, tenant_id, await bare.add_source())
