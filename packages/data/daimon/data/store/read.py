"""The store's read entry: open a read context, then read through the views.

``open_read`` writes this transaction's read context (the workspace, the access expressions
the reader may see, and the content epoch and directory generation they were worked out at),
then switches the connection to the reader role. That role holds no table: it reads
``data.records_v`` and ``data.chunks_v``, whose owner's row policy keeps a row only when the
context names its workspace and access expression. A record's row carries that expression's id
(``acl``), so a read can say why it was readable; the expression's holders stay unreadable.
With no context it reads nothing; with one
that has gone stale the statement raises (``DA001``), which ``stale_reads`` turns into
``StaleRead`` for the caller to work out what the reader may see again. ``open_for`` opens the
context of an audience (``AudienceContext``) under main's per-room rule.
"""

from __future__ import annotations

from collections.abc import AsyncGenerator, Collection, Iterable, Sequence
from contextlib import asynccontextmanager
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Literal, NamedTuple

from daimon.core.audience import AccessExpr, AudienceContext, scope
from daimon.core.data_store.query import all_rows
from daimon.core.data_store.roles import reader_role
from daimon.core.errors import DaimonError
from daimon.core.ids import HolderKey, SourceId, TenantId
from daimon.data.store.write import content_epoch
from pydantic import BaseModel, ConfigDict
from sqlalchemy import text
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncConnection

RECORDS_VIEW = "data.records_v"
CHUNKS_VIEW = "data.chunks_v"
#: Main's tables the store's login reads (its per-room read rules), each through a view in
#: `data` with a name of its own, always written in full, that shows the columns those rules
#: read for the workspace the transaction names (``scope``), and no row when none is named. The
#: login holds no grant on the tables themselves. The views stop a query that forgot its
#: filter; they are not a wall against a process that holds the store's login, which can name
#: any workspace.
MAIN_VIEWS: tuple[str, ...] = (
    "data.ws_tenants",
    "data.ws_tenant_access_policies",
    "data.ws_feature_values",
    "data.ws_discord_audience_state",
    "data.ws_discord_channel_audience",
)
#: The SQLSTATE ``data.ctx_row`` raises when a context has gone stale.
STALE_STATE = "DA001"


class StaleRead(DaimonError):
    """What a read was worked out from has moved since (the content, the directory) or its
    audience has expired: nothing was read. Work out what the reader may see again."""

    code: Literal["stale_context"] = "stale_context"


@dataclass(frozen=True, slots=True)
class Epochs:
    """The epochs a list of visible expressions was worked out at: the data store's content
    epoch and, for a list worked out from the directory, its generation (None: not checked)."""

    content: int
    directory: int | None = None


class Visible(NamedTuple):
    """One access expression the reader may see, and the source that holds it."""

    expr_id: int
    source_id: SourceId


_OPEN = (
    "INSERT INTO data.read_contexts (pid, xact, tenant_id, content_epoch, "
    "directory_generation, acls, acl_sources, rooms, valid_until) "
    "VALUES (pg_backend_pid(), pg_current_xact_id(), :t, :e, :g, "
    "CAST(:a AS integer[]), CAST(:s AS uuid[]), CAST(:r AS text[]), "
    "clock_timestamp() + CAST(:v AS interval)) "
    "ON CONFLICT (pid) DO UPDATE SET xact = excluded.xact, "
    "tenant_id = excluded.tenant_id, content_epoch = excluded.content_epoch, "
    "directory_generation = excluded.directory_generation, "
    "acls = excluded.acls, acl_sources = excluded.acl_sources, rooms = excluded.rooms, "
    "valid_until = excluded.valid_until, written_at = clock_timestamp()"
)


async def open_read(
    conn: AsyncConnection,
    *,
    tenant_id: TenantId,
    visible: Sequence[Visible],
    epochs: Epochs,
    valid_for: timedelta | None = None,
    rooms: Collection[str] = (),
) -> None:
    """Write this transaction's read context and switch to the reader role.

    ``epochs`` are the workspace's epochs (``current_epochs``) at the moment ``visible`` was
    worked out; ``valid_for`` how long the audience it came from has left (None: no expiry),
    stored as a time on the database's clock. ``rooms`` are the rooms the audience of the read
    may read, which only `coverage` reads. Call it inside the transaction that reads; the
    role and the context end with it. The database checks each pair against its own rows: an
    expression counts only with the source that holds it, while that source is published and
    active, so a pair that does not match reads nothing.
    """
    await scope(conn, tenant_id)
    pairs = sorted(set(visible))
    await conn.execute(
        text(_OPEN),
        {
            "t": tenant_id,
            "e": epochs.content,
            "g": epochs.directory,
            "a": [v.expr_id for v in pairs],
            "s": [v.source_id for v in pairs],
            "r": sorted(rooms),
            "v": valid_for,
        },
    )
    await conn.execute(text(f'SET LOCAL ROLE "{reader_role()}"'))


async def current_epochs(conn: AsyncConnection, tenant_id: TenantId) -> Epochs:
    """The workspace's epochs now: take them before working out what a reader may see."""
    return Epochs(content=await content_epoch(conn, tenant_id))


class _StoredExpr(BaseModel):
    model_config = ConfigDict(frozen=True)

    id: int
    source_id: SourceId
    clauses: str


async def visible_to(
    conn: AsyncConnection,
    tenant_id: TenantId,
    held: Iterable[HolderKey],
    *,
    with_readers: Sequence[Iterable[HolderKey]] | None = (),
) -> list[Visible]:
    """The expressions of the workspace that a reader holding ``held`` may see.

    It scans the workspace's expressions and tests each one here. Take ``current_epochs``
    BEFORE calling this and pass them to ``open_read`` with the result, so a change in between
    is caught.

    ``with_readers`` is the place rule: in a shared room, the holder keys of every reader of the
    room, and an expression is visible only if each of them (and the asker) may see it. The
    rule sits in the read context's list, so the views' row policy applies it. ``None`` means
    the place is not known: nothing is visible.
    """
    if with_readers is None:
        return []
    await scope(conn, tenant_id)
    mine = frozenset(held)
    others = [frozenset(r) for r in with_readers]
    stored = await all_rows(
        conn,
        _StoredExpr,
        "SELECT id, source_id, clauses::text AS clauses FROM data.access_exprs "
        "WHERE tenant_id = :t",
        {"t": tenant_id},
    )
    exprs = [(row, AccessExpr.from_json(row.clauses)) for row in stored]
    return [
        Visible(row.id, row.source_id)
        for row, expr in exprs
        if expr.allows(mine) and all(expr.allows(other) for other in others)
    ]


async def open_for(conn: AsyncConnection, audience: AudienceContext, *, now: datetime) -> None:
    """Open the read context of ``audience`` in this transaction, used at ``now``.

    Raises ``StaleRead`` when the audience has expired. Main's per-room rule, when the audience
    carries one, is read here, on this connection inside this transaction, just before what it
    may see is worked out; nothing it decides is carried in from before. The context carries
    the audience's directory generation and what is left of it on the database's clock, so a
    publication since it was built, or its use past its expiry, makes the read raise ``DA001``
    (``stale_reads`` turns that into ``StaleRead``)."""
    started = audience.clock()
    left = audience.valid_until - now
    if left <= timedelta(0):
        raise StaleRead("the audience has expired")
    if audience.room_rule is not None:
        audience = audience.narrowed(await audience.room_rule(conn, now))
    content = await content_epoch(conn, audience.tenant_id)
    visible = await visible_to(
        conn, audience.tenant_id, audience.held, with_readers=audience.room_readers
    )
    await open_read(
        conn,
        tenant_id=audience.tenant_id,
        visible=visible,
        epochs=Epochs(content, audience.generation),
        valid_for=left - timedelta(seconds=audience.clock() - started),
        rooms=audience.readable_rooms(),
    )


_HOLD_SOURCE = text("SELECT 1 FROM data.sources WHERE tenant_id = :t AND id = :s FOR SHARE")
_HOLD_DIRECTORY = text("SELECT 1 FROM public.dir_generations WHERE tenant_id = :t FOR SHARE")


@dataclass(frozen=True, slots=True)
class Coverage:
    """What is missing from what this read's audience may read, as yes-or-no answers, never a
    name or a count, and about no room outside the audience: some of it is still being
    copied (`copying`), some could not be copied for want of access (`cannot`), some is
    hidden for now by a mark or by its parent (`hidden`), some is not in the copy for a cause
    the copy has no answer for yet (`absent`)."""

    copying: bool = False
    cannot: bool = False
    hidden: bool = False
    absent: bool = False

    def with_(self, other: Coverage) -> Coverage:
        """What either answer says is missing. A read runs under read committed, so a room
        that finishes between its content query and its final coverage query is in the
        content of neither: the answer from before the first query keeps its say, and the
        notice is a limit of this read, not a claim about the copy now."""
        return Coverage(
            self.copying or other.copying,
            self.cannot or other.cannot,
            self.hidden or other.hidden,
            self.absent or other.absent,
        )


class _Coverage(BaseModel):
    model_config = ConfigDict(frozen=True)

    copying: bool
    cannot: bool
    hidden: bool
    absent: bool


async def coverage(conn: AsyncConnection) -> Coverage:
    """The coverage of the audience whose context this transaction holds (`open_read`).
    `data.coverage()` reads the rooms from the context row, which the same expiry, epoch and
    directory generation guard as the content, and takes none from the caller."""
    rows = await all_rows(
        conn, _Coverage, "SELECT copying, cannot, hidden, absent FROM data.coverage()", {}
    )
    row = rows[0]
    return Coverage(row.copying, row.cannot, row.hidden, row.absent)


async def hold_readers(conn: AsyncConnection, tenant_id: TenantId, *, source_id: SourceId) -> bool:
    """Hold what says who may read a record of ``source_id`` until the transaction ends.

    Takes the source's row (its publication and state) and the workspace's directory
    generation row for share, so neither a source's retirement nor a directory publication can
    commit before this transaction does. Share locks never wait on each other, so two changes
    never wait on one another here, and a read takes no lock at all. The content epoch is
    neither held nor moved: a change that does not alter who may read leaves every reader's
    context valid. Call it after locking the record the transaction changes and before
    deciding again with ``open_for``: record, source, then directory, the order the writers
    that move them take.

    False when there is nothing to hold, so nothing may be decided as held: the source is
    gone, or the workspace has no generation row, which only a directory the store's login
    never published lacks."""
    await scope(conn, tenant_id)
    source = (await conn.execute(_HOLD_SOURCE, {"t": tenant_id, "s": source_id})).first()
    directory = (await conn.execute(_HOLD_DIRECTORY, {"t": tenant_id})).first()
    return source is not None and directory is not None


def sql_state(exc: BaseException) -> str | None:
    """The SQLSTATE the server sent with a database error, which the driver's error carries as
    its ``sqlstate``; None for any other error."""
    if not isinstance(exc, DBAPIError) or exc.orig is None:
        return None
    state: object = vars(exc.orig).get("sqlstate")
    return state if isinstance(state, str) else None


def is_stale(exc: BaseException) -> bool:
    """Whether a database error is the read context's ``DA001`` (stale)."""
    return sql_state(exc) == STALE_STATE


async def check_read_context(conn: AsyncConnection) -> None:
    """Raise ``DA001``, as a read through the views does, where this transaction's read context
    has gone stale since it was opened (``stale_reads`` turns it into ``StaleRead``); nothing
    where it holds. It checks the context as it stands and never opens another. It is a check at
    one moment: the context can go stale after it and before the answer is delivered, as with any
    read."""
    await conn.execute(text("SELECT data.ctx_workspace()"))


@asynccontextmanager
async def stale_reads() -> AsyncGenerator[None]:
    """Turn a stale read context (``DA001``) raised inside the block into ``StaleRead``. Put it
    outside the transaction, so the transaction has rolled back when it is raised."""
    try:
        yield
    except DBAPIError as exc:
        if is_stale(exc):
            raise StaleRead("the read context went stale") from exc
        raise
