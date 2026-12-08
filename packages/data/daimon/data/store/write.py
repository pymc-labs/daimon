"""The store's write entry: intern an access expression, write a record with its chunks.

Runs as the store's login, which holds the write group: its row policy lets it touch only
the workspace the transaction names (``daimon.tenant_id``), so a write can never land in
another workspace's rows.
"""

from __future__ import annotations

import json
import uuid
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime
from typing import Literal, get_args

from daimon.core.audience import AccessExpr, scope
from daimon.core.errors import DaimonError
from daimon.core.ids import RecordId, SourceId, TenantId
from pydantic import BaseModel, ConfigDict
from sqlalchemy import BigInteger, literal_column, select, text
from sqlalchemy.ext.asyncio import AsyncConnection

RecordKind = Literal["chat.window"]
"""What a record is. The store holds one kind so far: a chat room's messages for one day."""
Publication = Literal["shadow", "published", "retired"]
"""Whether a source's records may be read: only a published one's are."""
SourceStatus = Literal["active", "disabled"]
"""Whether a source runs: only an active one's records may be read."""

CHAT_WINDOW: RecordKind = "chat.window"
RECORD_KINDS: frozenset[str] = frozenset(get_args(RecordKind))


RefusalCode = Literal["kind_not_held", "expr_not_storable", "expr_gone"]


class StoreRefused(DaimonError, ValueError):
    """A record or expression the store does not hold; `code` names which rule it breaks."""

    def __init__(self, code: RefusalCode, detail: str) -> None:
        super().__init__(detail)
        self.code: RefusalCode = code


@dataclass(frozen=True, slots=True)
class RecordIn:
    """A record as a source gives it. ``chunks`` is its free text, one chunk per entry."""

    id: RecordId
    tenant_id: TenantId
    source_id: SourceId
    kind: RecordKind
    expr: AccessExpr
    title: str
    payload: Mapping[str, object]
    chunks: Sequence[str]
    occurred_at: datetime


class _Id(BaseModel):
    model_config = ConfigDict(frozen=True)

    id: int


async def first_row[M: BaseModel](
    conn: AsyncConnection, model: type[M], sql: str, params: Mapping[str, object]
) -> M | None:
    """The first row ``sql`` returns, parsed into ``model`` by column name, or None."""
    row = (await conn.execute(text(sql), dict(params))).first()
    return None if row is None else model.model_validate(row, from_attributes=True)


async def all_rows[M: BaseModel](
    conn: AsyncConnection, model: type[M], sql: str, params: Mapping[str, object]
) -> list[M]:
    """Every row ``sql`` returns, each parsed into ``model`` by column name."""
    result = await conn.execute(text(sql), dict(params))
    return [model.model_validate(row, from_attributes=True) for row in result]


_INTERN = (
    "INSERT INTO data.access_exprs (tenant_id, source_id, key_hash, clauses, n_clauses) "
    "VALUES (:t, :s, :h, CAST(:c AS jsonb), :n) "
    "ON CONFLICT (tenant_id, source_id, key_hash) DO NOTHING RETURNING id"
)
_INTERNED = (
    "SELECT id FROM data.access_exprs WHERE tenant_id = :t AND source_id = :s AND key_hash = :h"
)


async def intern(
    conn: AsyncConnection, tenant_id: TenantId, source_id: SourceId, expr: AccessExpr
) -> int:
    """The id of ``expr`` for this workspace and source, stored once however often it is asked."""
    if not expr.storable:
        raise StoreRefused(
            "expr_not_storable",
            "the store holds no time-qualified room key and at most 8 clauses",
        )
    await scope(conn, tenant_id)
    params = {"t": tenant_id, "s": source_id, "h": expr.key_hash(source_id)}
    made = await first_row(
        conn, _Id, _INTERN, {**params, "c": expr.canonical_json(), "n": len(expr.clauses)}
    )
    # A second statement: in read committed it sees a row another transaction committed
    # while this one's insert waited on it.
    found = made or await first_row(conn, _Id, _INTERNED, params)
    if found is None:
        raise StoreRefused("expr_gone", "the expression went while it was stored: its source went")
    return found.id


async def write_record(conn: AsyncConnection, record: RecordIn) -> int:
    """Store one record and its chunks; returns the id of its access expression."""
    if record.kind not in RECORD_KINDS:
        raise StoreRefused(
            "kind_not_held", f"the store holds {CHAT_WINDOW} records so far, not {record.kind}"
        )
    acl = await intern(conn, record.tenant_id, record.source_id, record.expr)
    await conn.execute(
        text(
            "INSERT INTO data.records (id, tenant_id, source_id, kind, acl, occurred_at, title, "
            "payload, body) VALUES (:i, :t, :s, :k, :a, :o, :n, CAST(:p AS jsonb), "
            "CAST(:b AS jsonb))"
        ),
        {
            "i": record.id,
            "t": record.tenant_id,
            "s": record.source_id,
            "k": record.kind,
            "a": acl,
            "o": record.occurred_at,
            "n": record.title,
            "p": json.dumps(dict(record.payload)),
            "b": json.dumps(list(record.chunks)),
        },
    )
    await _write_chunks(conn, record, acl)
    return acl


async def _write_chunks(conn: AsyncConnection, record: RecordIn, acl: int) -> None:
    """Each chunk carries its record's workspace, source, kind, expression and time."""
    for ord_, chunk in enumerate(record.chunks):
        await conn.execute(
            text(
                "INSERT INTO data.chunks (id, record_id, tenant_id, source_id, kind, acl, "
                "occurred_at, ord, text) VALUES (:i, :r, :t, :s, :k, :a, :o, :d, :x)"
            ),
            {
                "i": uuid.uuid5(record.id, str(ord_)),
                "r": record.id,
                "t": record.tenant_id,
                "s": record.source_id,
                "k": record.kind,
                "a": acl,
                "o": record.occurred_at,
                "d": ord_,
                "x": chunk,
            },
        )


_EPOCH = (
    select(literal_column("content_epoch", BigInteger))
    .select_from(text("data.workspace_content_epochs"))
    .where(text("tenant_id = :t"))
)


async def content_epoch(conn: AsyncConnection, tenant_id: TenantId) -> int:
    """The workspace's content epoch: it moves only when who may read changes (a record moves
    to another access expression or goes, or a source changes state), never for a record's
    words, facts or title. A missing row is epoch 1."""
    await scope(conn, tenant_id)
    epoch = (await conn.execute(_EPOCH, {"t": tenant_id})).scalar()
    return 1 if epoch is None else epoch
