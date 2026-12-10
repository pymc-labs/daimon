"""The store's write entry: intern an access expression, write a record with its chunks and
who it names.

Runs as the store's login, which holds the write group: its row policy lets it touch only
the workspace the transaction names (``daimon.tenant_id``), so a write can never land in
another workspace's rows. Every write of a record takes a new revision from one sequence, so
a record deleted and written again never carries a number it had before. A record that names
people was rendered under the scrub gate, and its write checks it still holds (`gate`).
"""

from __future__ import annotations

import json
import uuid
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime
from typing import Literal, get_args

from daimon.core.audience import AccessExpr, scope
from daimon.core.data_store.query import first_row
from daimon.core.db_transient import sqlstate
from daimon.core.errors import DaimonError
from daimon.core.ids import RecordId, SourceId, TenantId
from daimon.data.store.gate import check_rendered_under
from daimon.data.store.people import PersonRef, forget_people, write_people
from pydantic import BaseModel, ConfigDict, JsonValue, TypeAdapter
from sqlalchemy import BigInteger, DateTime, LargeBinary, Text, Uuid, literal_column, select, text
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncConnection

RecordKind = Literal["chat.window"]
"""What a record is. The store holds one kind so far: a chat room's messages for one day."""
Publication = Literal["started", "shadow", "published", "retired", "purging", "purged"]
"""Whether a source's records may be read: only a published one's are. A source starts
`started`, copied and read by nobody; `shadow` is the same state's older name, kept while a
release that writes it may still run. An operator retires a source (nobody reads it and it
stops copying), resumes a retired one (`started` again) or purges it: `purging` while its
stored days are deleted, then `purged`, and neither ever changes again."""
SourceKind = Literal["discord", "chat"]
"""Where a source's records come from, as the sources' check holds it: a copied Discord server,
or a chat the store is given (the demo's made-up chat)."""
SourceStatus = Literal["active", "disabled"]
"""Whether a source runs: only an active one's records may be read."""

CHAT_WINDOW: RecordKind = "chat.window"
RECORD_KINDS: frozenset[str] = frozenset(get_args(RecordKind))


RefusalCode = Literal[
    "kind_not_held", "expr_not_storable", "expr_gone", "record_gone", "not_placed"
]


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
    people: Sequence[PersonRef] = ()
    """Who the record names, from what its source read, never from its words."""
    rendered_under: int | None = None
    """The scrub generation the record was rendered under (`hold_gate`): its write holds the
    gate and refuses it when a scrub committed since (`ScrubStale`). None for a record whose
    source names nobody; it takes no gate."""


class _Revision(BaseModel):
    model_config = ConfigDict(frozen=True)

    revision: int


class _Id(BaseModel):
    model_config = ConfigDict(frozen=True)

    id: int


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


def _columns(record: RecordIn, acl: int) -> Mapping[str, object]:
    """The record's own columns, bound as its insert and its replacement write them."""
    return {
        "i": record.id,
        "t": record.tenant_id,
        "s": record.source_id,
        "k": record.kind,
        "a": acl,
        "o": record.occurred_at,
        "n": record.title,
        "p": json.dumps(dict(record.payload)),
        "b": json.dumps(list(record.chunks)),
    }


#: The SQLSTATE the records table's trigger raises for a day of a source read room by room that
#: does not name its room, that room's channel and a day written YYYY-MM-DD
#: (`data.day_placed`, migration `day_placement`).
_NOT_PLACED = "DAY01"


async def _admitted(conn: AsyncConnection, record: RecordIn) -> tuple[int, Mapping[str, object]]:
    """Refuse a kind the store does not hold, intern the record's access expression and bind
    its columns: the expression's id and the columns its insert and its replacement write."""
    if record.kind not in RECORD_KINDS:
        raise StoreRefused(
            "kind_not_held", f"the store holds {CHAT_WINDOW} records so far, not {record.kind}"
        )
    acl = await intern(conn, record.tenant_id, record.source_id, record.expr)
    return acl, _columns(record, acl)


async def _write_row(
    conn: AsyncConnection, statement: str, record: RecordIn, columns: Mapping[str, object]
) -> int | None:
    """The record's insert or update, with the trigger's refusal of a day that does not name
    its place raised as `not_placed`; the refusal fails the transaction, so nothing is kept.
    Returns the revision it wrote, or None when no row was there to update."""
    try:
        written = await first_row(conn, _Revision, statement, columns)
        return None if written is None else written.revision
    except DBAPIError as error:
        if sqlstate(error) == _NOT_PLACED:
            raise StoreRefused(
                "not_placed",
                f"record {record.id}: a source read room by room stores a day only with its "
                "room, that room's channel and a day written YYYY-MM-DD",
            ) from error
        raise


#: A record's insert, under a new revision for which its who-appears rows are built.
_INSERT = (
    "INSERT INTO data.records (id, tenant_id, source_id, kind, acl, occurred_at, title, "
    "payload, body, revision, people_rev) SELECT :i, :t, :s, :k, :a, :o, :n, "
    "CAST(:p AS jsonb), CAST(:b AS jsonb), v.rev, v.rev "
    "FROM (SELECT nextval('data.content_rev_seq') AS rev) v RETURNING revision"
)
#: A record's replacement in place, under a new revision; its title set by hand and that
#: title's version stay.
_REPLACE = (
    "UPDATE data.records r SET kind = :k, acl = :a, occurred_at = :o, title = :n, "
    "payload = CAST(:p AS jsonb), body = CAST(:b AS jsonb), revision = v.rev, "
    "people_rev = v.rev FROM (SELECT nextval('data.content_rev_seq') AS rev) v "
    "WHERE r.id = :i AND r.tenant_id = :t AND r.source_id = :s RETURNING r.revision"
)
#: The record's row first, before its chunks: a scrub's batch on the day waits for the
#: rewrite, or the rewrite for the batch.
_HOLD_DAY = (
    "SELECT 1 FROM data.records WHERE id = :i AND tenant_id = :t AND source_id = :s FOR UPDATE"
)


async def _gate(conn: AsyncConnection, record: RecordIn) -> None:
    """A record rendered under the scrub gate checks it first, and holds it to its commit."""
    if record.rendered_under is not None:
        await check_rendered_under(conn, record.tenant_id, record.rendered_under)


async def write_record(conn: AsyncConnection, record: RecordIn) -> int:
    """Store one record, its chunks and who it names; returns the id of its access
    expression."""
    await _gate(conn, record)
    acl, columns = await _admitted(conn, record)
    revision = await _write_row(conn, _INSERT, record, columns)
    if revision is None:
        raise RuntimeError(f"record {record.id}: the insert gave no revision")
    await _write_chunks(conn, record, acl)
    await write_people(
        conn, record.id, (record.tenant_id, record.source_id), revision, record.people
    )
    return acl


async def _write_chunks(conn: AsyncConnection, record: RecordIn, acl: int) -> None:
    """Each chunk carries its record's workspace, source, kind, expression and time, and the
    word handling its source names, which its stored words are built by. The source's row is
    held shared until the write commits, so a change of the handling waits for it and then
    finds its chunks (`daimon.data.sources.word_handling`)."""
    for ord_, chunk in enumerate(record.chunks):
        await conn.execute(
            text(
                "INSERT INTO data.chunks (id, record_id, tenant_id, source_id, kind, acl, "
                "occurred_at, ord, text, word_handling) SELECT :i, :r, :t, s.id, :k, :a, :o, "
                ":d, :x, s.word_handling FROM data.sources s WHERE s.id = :s FOR SHARE"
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


#: A record's facts and text as JSON reads them back: lists for tuples, string keys.
_PAYLOAD: TypeAdapter[dict[str, JsonValue]] = TypeAdapter(dict[str, JsonValue])
_BODY: TypeAdapter[tuple[str, ...]] = TypeAdapter(tuple[str, ...])
_PEOPLE: TypeAdapter[frozenset[tuple[str, str, int]] | None] = TypeAdapter(
    frozenset[tuple[str, str, int]] | None
)

type Named = frozenset[tuple[str, str, int]]
"""Who a record names: each person's key, role and count."""


@dataclass(frozen=True, slots=True)
class StoredRecord:
    """What the store holds of a record its source wrote: its facts, its words, its source's
    title, who may read it (its access expression's key), its time and who it names, so a
    re-read that changed any of them is seen. A person's title is not here: a re-read never
    changes it. ``people`` is None when the record was stored before who it names was kept:
    it differs from any re-read, so the next one writes it."""

    id: RecordId
    payload: Mapping[str, JsonValue]
    body: tuple[str, ...]
    title: str = ""
    expr_key: bytes = b""
    occurred_at: datetime | None = None
    people: Named | None = frozenset()

    @staticmethod
    def of(record: RecordIn) -> StoredRecord:
        """What writing ``record`` leaves stored, as ``stored_records`` reads it back."""
        return StoredRecord(
            record.id,
            _PAYLOAD.validate_json(json.dumps(dict(record.payload))),
            tuple(record.chunks),
            record.title,
            record.expr.key_hash(record.source_id),
            record.occurred_at,
            frozenset((p.key, p.role, p.n) for p in record.people),
        )

    def unchanged(self, record: RecordIn) -> bool:
        """Whether writing ``record`` would change nothing stored."""
        return self == StoredRecord.of(record)


_STORED_ROW = select(
    literal_column("r.id", Uuid(as_uuid=True)),
    literal_column("r.payload::text", Text),
    literal_column("r.body::text", Text),
    literal_column("r.title", Text),
    literal_column("a.key_hash", LargeBinary),
    literal_column("r.occurred_at", DateTime(timezone=True)),
    literal_column(
        "CASE WHEN r.people_rev = r.revision THEN coalesce((SELECT jsonb_agg(jsonb_build_array("
        "p.person_key, p.role, p.n)) FROM data.record_people p WHERE p.record_id = r.id), "
        "'[]') ELSE 'null' END::text",
        Text,
    ),
).select_from(
    text(
        "data.records r JOIN data.access_exprs a "
        "ON a.id = r.acl AND a.tenant_id = r.tenant_id AND a.source_id = r.source_id"
    )
)
_STORED = _STORED_ROW.where(text("r.tenant_id = :t AND r.source_id = :s")).order_by(text("r.id"))
_STORED_ONE = _STORED_ROW.where(text("r.tenant_id = :t AND r.id = :i"))


def _stored(row: tuple[uuid.UUID, str, str, str, bytes, datetime, str]) -> StoredRecord:
    i, payload, body, title, key, at, people = row
    return StoredRecord(
        RecordId(i),
        _PAYLOAD.validate_json(payload),
        _BODY.validate_json(body),
        title,
        key,
        at,
        _PEOPLE.validate_json(people),
    )


async def stored_records(
    conn: AsyncConnection, tenant_id: TenantId, source_id: SourceId
) -> list[StoredRecord]:
    """Every record this source has stored in the workspace."""
    await scope(conn, tenant_id)
    rows = (await conn.execute(_STORED, {"t": tenant_id, "s": source_id})).tuples().all()
    return [_stored(row) for row in rows]


async def stored_record(
    conn: AsyncConnection, tenant_id: TenantId, record_id: RecordId
) -> StoredRecord | None:
    """One record as the store holds it, or None when it is not stored."""
    await scope(conn, tenant_id)
    row = (await conn.execute(_STORED_ONE, {"t": tenant_id, "i": record_id})).tuples().first()
    return None if row is None else _stored(row)


async def replace_record(conn: AsyncConnection, record: RecordIn) -> int:
    """Replace a stored record's source fields, chunks and who it names in place, under a new
    revision: the title a person set on it (``title_override``) and that title's version
    stay. Only a change of its access expression moves the workspace's content epoch. Returns
    its access expression's id."""
    await _gate(conn, record)
    # Bound before anything is deleted: a record that cannot be serialized writes nothing.
    acl, columns = await _admitted(conn, record)
    day = {"i": record.id, "t": record.tenant_id, "s": record.source_id}
    held = await conn.execute(text(_HOLD_DAY), day)
    if held.first() is None:
        raise StoreRefused("record_gone", f"record {record.id} is not stored to replace")
    await conn.execute(
        text("DELETE FROM data.chunks WHERE tenant_id = :t AND record_id = :i"),
        {"t": record.tenant_id, "i": record.id},
    )
    await forget_people(conn, [record.id])
    revision = await _write_row(conn, _REPLACE, record, columns)
    if revision is None:
        raise StoreRefused("record_gone", f"record {record.id} is not stored to replace")
    await _write_chunks(conn, record, acl)
    await write_people(
        conn, record.id, (record.tenant_id, record.source_id), revision, record.people
    )
    return acl


async def delete_records(
    conn: AsyncConnection, tenant_id: TenantId, ids: Sequence[RecordId]
) -> int:
    """Remove records of the workspace, their chunks with them; the content epoch moves.
    Returns how many were there."""
    await scope(conn, tenant_id)
    done = await conn.execute(
        text("DELETE FROM data.records WHERE tenant_id = :t AND id = ANY(CAST(:i AS uuid[]))"),
        {"t": tenant_id, "i": list(ids)},
    )
    return done.rowcount
