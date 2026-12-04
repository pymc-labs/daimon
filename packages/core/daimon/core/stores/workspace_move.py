"""Store for a workspace move: the old-to-new map and the database-wide rewrite.

The rewrite does not list the columns that hold Anthropic IDs. It reads every
text, JSON and text-array column in the schema, replaces each mapped ID and
skill version wherever it occurs, and a second pass proves none is left. A new
column that stores an ID is therefore covered without anyone remembering it.

Tables in `KEPT_AS_HISTORY` are never rewritten: append-only ledgers refuse
updates, and this module's own map must keep the old IDs.
"""

from __future__ import annotations

import re
import uuid
from collections.abc import Iterable, Mapping
from dataclasses import dataclass, field
from typing import Any

from daimon.core._models import WorkspaceMoveMap
from daimon.core.stores.domain import WorkspaceMoveMapRow
from daimon.core.workspace_move import (
    UUID_TOKEN,
    IdMap,
    WorkspaceMoveError,
    derived_agent_uuids,
    id_tokens,
    mapped_tokens,
    rewrite_text,
    skill_version_id_forms,
)
from sqlalchemy import CursorResult, Result, TextClause, select, text
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncSession

#: Tables whose rows keep the old IDs: the move's own map, Alembic's version
#: row, and the two ledgers a trigger keeps append-only.
KEPT_AS_HISTORY: frozenset[str] = frozenset(
    {"workspace_move_map", "alembic_version", "workflow_run_events", "security_audit_events"}
)

#: Approved workflow nodes are pinned by a hash of the node. A node that names a
#: moved resource would change under the rewrite and lose its approval, so the
#: rewrite refuses instead.
WORKFLOW_SPEC_COLUMNS: frozenset[str] = frozenset(
    {"workflow_versions.spec", "workflows.draft_spec", "workflow_publish_requests.spec"}
)

_SCALAR_TYPES = frozenset({"text", "character varying"})
_SCANNED_TYPES = frozenset(
    {"text", "character varying", "json", "jsonb", "text[]", "character varying[]", "uuid"}
)
#: A cheap database-side filter: rows that may hold an ID of a copied kind.
_ID_PREFILTER = r"(agent|env|memstore|skill|skill_version|skver)_01"
#: Derived agent UUIDs are version-5 UUIDs.
_UUID5_PREFILTER = r"[0-9a-f]{8}-[0-9a-f]{4}-5[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}"


@dataclass(frozen=True)
class StoredColumn:
    """One column that can hold an ID inside its text."""

    table: str
    column: str
    type_name: str

    @property
    def is_scalar(self) -> bool:
        return self.type_name in _SCALAR_TYPES

    @property
    def is_uuid(self) -> bool:
        return self.type_name == "uuid"

    def label(self) -> str:
        return f"{self.table}.{self.column}"


@dataclass(frozen=True)
class RefusedRow:
    """A row the database would not let the rewrite change (a guard trigger)."""

    column: str
    ctid: str
    error: str


@dataclass
class RewriteReport:
    """What the rewrite changed, per column, and what it could not."""

    rows_by_column: dict[str, int] = field(default_factory=dict[str, int])
    refused: list[RefusedRow] = field(default_factory=list[RefusedRow])

    @property
    def rows(self) -> int:
        return sum(self.rows_by_column.values())


async def list_map(session: AsyncSession) -> list[WorkspaceMoveMapRow]:
    rows = await session.scalars(select(WorkspaceMoveMap).order_by(WorkspaceMoveMap.kind))
    return [WorkspaceMoveMapRow.model_validate(row) for row in rows]


async def upsert_map_entry(session: AsyncSession, row: WorkspaceMoveMapRow) -> None:
    """Record a copy; a re-copy of the same old ID replaces its new ID and version."""
    statement = insert(WorkspaceMoveMap).values(
        kind=row.kind, old_id=row.old_id, new_id=row.new_id, source_version=row.source_version
    )
    await session.execute(
        statement.on_conflict_do_update(
            index_elements=["kind", "old_id"],
            set_={
                "new_id": statement.excluded.new_id,
                "source_version": statement.excluded.source_version,
            },
        )
    )


def id_map_from_rows(
    rows: Iterable[WorkspaceMoveMapRow], *, tenant_ids: Iterable[uuid.UUID]
) -> IdMap:
    """The rewrite map: copied IDs, skill versions in every form, derived agent UUIDs."""
    ids: dict[str, str] = {}
    versions: dict[str, str] = {}
    for row in rows:
        if row.kind == "skill_version":
            versions[row.old_id] = row.new_id
        elif row.kind == "skill_version_id":
            ids.update(skill_version_id_forms(row.old_id, row.new_id))
        else:
            ids[row.old_id] = row.new_id
    agents = {old: new for old, new in ids.items() if old.startswith("agent_")}
    ids.update(derived_agent_uuids(agents, tenant_ids))
    return IdMap(ids=ids, versions=versions)


def _uuid_pairs(id_map: IdMap) -> tuple[list[str], list[str]]:
    pairs = [(old, new) for old, new in id_map.ids.items() if UUID_TOKEN.fullmatch(old)]
    return [old for old, _ in pairs], [new for _, new in pairs]


async def list_stored_columns(session: AsyncSession) -> list[StoredColumn]:
    """Every text, JSON and text-array column of the current schema's tables."""
    result = await session.execute(
        text(
            """
            SELECT c.relname, a.attname, format_type(a.atttypid, a.atttypmod)
            FROM pg_attribute a
            JOIN pg_class c ON c.oid = a.attrelid
            JOIN pg_namespace n ON n.oid = c.relnamespace
            WHERE n.nspname = current_schema()
              AND c.relkind IN ('r', 'p')
              AND a.attnum > 0
              AND NOT a.attisdropped
              AND a.attgenerated = ''
            ORDER BY c.relname, a.attnum
            """
        )
    )
    columns = [
        StoredColumn(table=table, column=column, type_name=_base_type(type_name))
        for table, column, type_name in result.tuples()
        if table not in KEPT_AS_HISTORY and _base_type(type_name) in _SCANNED_TYPES
    ]
    tables = sorted({column.table for column in columns})
    if not tables:
        return []
    # One round trip to skip empty tables: most of a small schema is empty.
    non_empty = await session.execute(
        text(
            " UNION ALL ".join(
                f"SELECT {index} WHERE EXISTS (SELECT 1 FROM {_quote(table)})"
                for index, table in enumerate(tables)
            )
        )
    )
    kept = {tables[int(index)] for (index,) in non_empty.tuples()}
    return [column for column in columns if column.table in kept]


def _base_type(type_name: str) -> str:
    """`character varying(64)` and `character varying(64)[]` lose their length."""
    return re.sub(r"\(\d+\)", "", type_name)


def _quote(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def _prefilter(id_map: IdMap | None) -> str:
    pattern = _ID_PREFILTER
    if id_map is not None and _uuid_pairs(id_map)[0]:
        pattern += f"|{_UUID5_PREFILTER}"
    if id_map is not None and id_map.versions:
        versions = "|".join(sorted(id_map.versions))
        pattern += f"|(^|[^0-9.])({versions})($|[^0-9.])"
    return pattern


async def _matching_rows(
    session: AsyncSession, column: StoredColumn, pattern: str
) -> list[tuple[str, str]]:
    result = await session.execute(
        text(
            f"SELECT ctid::text, {_quote(column.column)}::text FROM {_quote(column.table)} "
            f"WHERE {_quote(column.column)}::text ~ :pattern"
        ),
        {"pattern": pattern},
    )
    return [(ctid, value) for ctid, value in result.tuples()]


async def _uuid_rows(
    session: AsyncSession, column: StoredColumn, olds: list[str]
) -> list[tuple[str, str]]:
    if not olds:
        return []
    result = await session.execute(
        text(
            f"SELECT ctid::text, {_quote(column.column)}::text FROM {_quote(column.table)} "
            f"WHERE {_quote(column.column)} = ANY(CAST(:olds AS uuid[]))"
        ),
        {"olds": olds},
    )
    return [(ctid, value) for ctid, value in result.tuples()]


async def collect_id_tokens(session: AsyncSession) -> dict[str, set[str]]:
    """Every Anthropic ID of a copied kind stored anywhere, with the columns it is in."""
    found: dict[str, set[str]] = {}
    for column in await list_stored_columns(session):
        if column.is_uuid:
            continue
        for _, value in await _matching_rows(session, column, _ID_PREFILTER):
            for token in id_tokens(value):
                found.setdefault(token, set()).add(column.label())
    return found


async def find_mapped_ids(
    session: AsyncSession,
    id_map: IdMap,
    *,
    refused: Iterable[RefusedRow] = (),
    only: frozenset[str] | None = None,
) -> dict[str, set[str]]:
    """Columns still holding a mapped old ID or version, by token. Empty after a rewrite.

    Rows a guard refused to change in this same transaction are not counted:
    they belong to an account being erased and keep their old IDs.
    """
    found: dict[str, set[str]] = {}
    skipped = {(row.column, row.ctid) for row in refused}
    pattern = _prefilter(id_map)
    uuid_olds, _ = _uuid_pairs(id_map)
    for column in await list_stored_columns(session):
        if only is not None and column.label() not in only:
            continue
        if column.is_uuid:
            for ctid, value in await _uuid_rows(session, column, uuid_olds):
                if (column.label(), ctid) not in skipped:
                    found.setdefault(value, set()).add(column.label())
            continue
        for ctid, value in await _matching_rows(session, column, pattern):
            if (column.label(), ctid) in skipped:
                continue
            for token in mapped_tokens(value, id_map):
                found.setdefault(token, set()).add(column.label())
    return found


async def rewrite_stored_ids(session: AsyncSession, id_map: IdMap) -> RewriteReport:
    """Rewrite every mapped ID and version in the schema, in the caller's transaction.

    Whole-value matches in plain text columns are rewritten in one statement
    per column; IDs inside longer text, JSON or arrays are rewritten per value
    and written back in batches. A row the database refuses is reported and
    left as it was; the rest of its column is still rewritten.
    """
    report = RewriteReport()
    if id_map.is_empty():
        return report
    in_specs = {
        token
        for token, columns in (
            await find_mapped_ids(session, id_map, only=WORKFLOW_SPEC_COLUMNS)
        ).items()
        if columns
    }
    if in_specs:
        raise WorkspaceMoveError(
            f"workflow specs name {len(in_specs)} moved resources (first: {sorted(in_specs)[0]}); "
            "their approvals pin the node's hash. Change those workflows to name the agent "
            "or skill by name before the move."
        )
    pairs: Mapping[str, str] = {**id_map.ids, **id_map.versions}
    olds, news = list(pairs), list(pairs.values())
    pattern = _prefilter(id_map)
    uuid_olds, uuid_news = _uuid_pairs(id_map)
    for column in await list_stored_columns(session):
        changed = 0
        if column.is_uuid:
            if uuid_olds:
                changed = await _rewrite_whole_values(session, column, uuid_olds, uuid_news, report)
            if changed:
                report.rows_by_column[column.label()] = changed
            continue
        if column.is_scalar:
            changed += await _rewrite_whole_values(session, column, olds, news, report)
        # A row refused above still holds its old value; don't try it twice.
        refused = {row.ctid for row in report.refused if row.column == column.label()}
        updates = [
            {"ctid": ctid, "value": rewritten}
            for ctid, value in await _matching_rows(session, column, pattern)
            if ctid not in refused and (rewritten := rewrite_text(value, id_map)) != value
        ]
        changed += await _apply_updates(session, column, updates, report)
        if changed:
            report.rows_by_column[column.label()] = changed
    return report


async def _rewrite_whole_values(
    session: AsyncSession,
    column: StoredColumn,
    olds: list[str],
    news: list[str],
    report: RewriteReport,
) -> int:
    name = _quote(column.column)
    element = "uuid" if column.is_uuid else "text"
    statement = text(
        f"UPDATE {_quote(column.table)} AS t SET {name} = m.new "
        f"FROM unnest(CAST(:olds AS {element}[]), CAST(:news AS {element}[])) AS m(old, new) "
        f"WHERE t.{name} = m.old"
    )
    try:
        async with session.begin_nested():
            result = await session.execute(statement, {"olds": olds, "news": news})
    except DBAPIError as error:
        if not _is_guard_refusal(error):
            raise
        # A guard trigger refused a row; fall back to the row-by-row path,
        # which reports exactly the refused rows.
        rows = await session.execute(
            text(
                f"SELECT ctid::text, {name}::text FROM {_quote(column.table)} "
                f"WHERE {name} = ANY(CAST(:olds AS {element}[]))"
            ),
            {"olds": olds},
        )
        lookup = dict(zip(olds, news, strict=True))
        updates = [{"ctid": ctid, "value": lookup[value]} for ctid, value in rows.tuples()]
        return await _apply_updates(session, column, updates, report)
    return _rowcount(result)


def _rowcount(result: Result[Any]) -> int:
    if not isinstance(result, CursorResult):
        raise TypeError("an UPDATE returns a cursor result")
    return result.rowcount


async def _apply_updates(
    session: AsyncSession,
    column: StoredColumn,
    updates: list[dict[str, str]],
    report: RewriteReport,
) -> int:
    statement = text(
        f"UPDATE {_quote(column.table)} AS t SET {_quote(column.column)} = "
        f"CAST(u.value AS {column.type_name}) "
        "FROM unnest(CAST(CAST(:ctids AS text[]) AS tid[]), CAST(:values AS text[])) "
        "AS u(ctid, value) WHERE t.ctid = u.ctid"
    )
    return await _apply_batch(session, statement, column, updates, report)


async def _apply_batch(
    session: AsyncSession,
    statement: TextClause,
    column: StoredColumn,
    updates: list[dict[str, str]],
    report: RewriteReport,
) -> int:
    """Apply a batch in one statement; on a refusal, halve it until the refused rows are alone.

    A few refused rows in a large column cost a few dozen statements, not one
    savepoint per row.
    """
    if not updates:
        return 0
    try:
        async with session.begin_nested():
            await session.execute(
                statement,
                {
                    "ctids": [update["ctid"] for update in updates],
                    "values": [update["value"] for update in updates],
                },
            )
        return len(updates)
    except DBAPIError as error:
        if not _is_guard_refusal(error):
            raise
        if len(updates) == 1:
            report.refused.append(
                RefusedRow(
                    column=column.label(),
                    ctid=updates[0]["ctid"],
                    error=str(error.orig).splitlines()[0],
                )
            )
            return 0
    middle = len(updates) // 2
    return await _apply_batch(
        session, statement, column, updates[:middle], report
    ) + await _apply_batch(session, statement, column, updates[middle:], report)


#: A row the database refuses to change: a guard trigger's RAISE EXCEPTION or
#: restrict_violation, or a CHECK added NOT VALID that the old row predates
#: (any update to such a row fails, whatever it changes).
_GUARD_SQLSTATES = frozenset({"P0001", "23001", "23514"})


def _is_guard_refusal(error: DBAPIError) -> bool:
    return getattr(error.orig, "sqlstate", None) in _GUARD_SQLSTATES
