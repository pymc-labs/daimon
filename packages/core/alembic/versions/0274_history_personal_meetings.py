"""A person's own recordings in their own place: the store's side of the live check.

A copied meeting shows in a place whose Spaces hold its collection, as before. In a
person's own place (`p_own`) it also shows when the recorder lists that person among its
people (`meeting_people`, `email::<address>`), from any copied collection (`_mine`), but
only after it was opened at the recorder, just now, as that person (the live check,
`daimon.core.history_search`): the same pattern as a Drive file shared with them by name.

- `_arm` (in place, same arguments) ranks such a meeting's parts with the rest, when the
  search names no room or person.
- `meeting_pick` lists the meetings of the ranked parts that the place reaches only as the
  person's own, for the live check; no text.
- `release` (in place, same arguments) releases such a part only for a meeting in
  `p_opened` as `meeting:<id>` (the live check opened it as every person), checked again
  in its own snapshot.
- `meetings_withheld`: the meetings the person's own place finds by the query's words that
  this place does not reach, at most `p_limit`; `live` says whether the live check must open
  it first (a meeting the person's own Spaces hold needs none).

`_arm` and `release` are replaced in place, as the owner, with the Drive reads migration's
bodies and the changes in `_CHANGES`. The downgrade puts those bodies back and drops what
this added.

Revision ID: 0274_history_personal_meetings
Revises: 0273_history_withheld

downgrade: safe
schema: contract
"""

from __future__ import annotations

import importlib.util
from pathlib import Path
from types import ModuleType
from typing import NamedTuple

from alembic import op

revision: str = "0274_history_personal_meetings"
down_revision: str | None = "0273_history_withheld"
branch_labels: str | None = None
depends_on: str | None = None

SCHEMA = "history"


def _module(pattern: str) -> ModuleType:
    (path,) = Path(__file__).parent.glob(pattern)
    spec = importlib.util.spec_from_file_location(f"history_{path.stem}", path)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


_READ = _module("*_history_drive_read.py")


class Roles(NamedTuple):
    """The store's database roles, as the history store's first migration names them."""

    definer: str = "definer"
    sync_writer: str = "sync_writer"
    reader: str = "reader"
    replayer: str = "replayer"


ROLES = Roles()

# `{schema}` is filled in with plain `str.replace`.
_FUNCTIONS = (
    # Whether meeting `p_item` is one of the person's own here: a person's own place, with
    # every person it is shown for among the meeting's people.
    """
    CREATE FUNCTION {schema}._mine(p_tenant uuid, p_item uuid, p_people text[],
                                   p_own boolean)
      RETURNS boolean LANGUAGE sql STABLE SET search_path = pg_catalog AS $$
      SELECT coalesce(p_own, false) AND cardinality(coalesce(p_people, '{}')) > 0
         AND EXISTS (SELECT 1 FROM {schema}.items i
                      WHERE i.tenant_id = p_tenant AND i.id = p_item
                        AND i.origin = 'meetings' AND i.state = 'shown')
         AND NOT EXISTS (
           SELECT 1 FROM unnest(p_people) x(who)
            WHERE NOT EXISTS (SELECT 1 FROM {schema}.meeting_people m
                               WHERE m.tenant_id = p_tenant AND m.item_id = p_item
                                 AND m.person = x.who))
    $$
    """,
    # The meetings of the parts `p_parts` the place reaches only as the person's own (not
    # by a collection it holds, `p_meetings`), each part once, in the parts' order: what
    # the live check opens.
    """
    CREATE FUNCTION {schema}.meeting_pick(p_tenant uuid, p_parts uuid[], p_meetings text[],
                                          p_people text[], p_own boolean)
      RETURNS TABLE (part_id uuid, meeting text)
      LANGUAGE plpgsql STABLE SECURITY DEFINER SET search_path = pg_catalog AS $$
    #variable_conflict use_column
    BEGIN
      PERFORM {schema}._scoped(p_tenant);
      RETURN QUERY
        SELECT p.id, i.ext_id
          FROM unnest(coalesce(p_parts, '{}')) WITH ORDINALITY AS x(pid, ord)
          JOIN {schema}.parts p ON p.tenant_id = p_tenant AND p.id = x.pid
          JOIN {schema}.items i ON i.tenant_id = p_tenant AND i.id = p.item_id
         WHERE p.origin = 'meetings' AND NOT p.hidden
           AND p.read_key NOT IN (SELECT s.unit FROM {schema}._shown(p_tenant, p_meetings) s)
           AND {schema}._mine(p_tenant, p.item_id, p_people, p_own)
         ORDER BY x.ord;
    END $$
    """,
    # The meetings the person's own place (`p_wide_*`) finds by any of the query's words,
    # within the dates, that this place does not reach: at most `p_limit`, those needing no
    # live check first, then best match. `live`: reached only as the person's own.
    """
    CREATE FUNCTION {schema}.meetings_withheld(p_tenant uuid, p_query text,
                                               p_since timestamptz, p_until timestamptz,
                                               p_meetings text[], p_people text[],
                                               p_own boolean, p_wide_meetings text[],
                                               p_wide_people text[], p_limit integer)
      RETURNS TABLE (meeting text, live boolean)
      LANGUAGE plpgsql STABLE SECURITY DEFINER SET search_path = pg_catalog AS $$
    #variable_conflict use_column
    BEGIN
      PERFORM {schema}._scoped(p_tenant);
      RETURN QUERY
        SELECT w.ext_id, w.live FROM (
          SELECT i.ext_id, max(ts_rank(p.tsv, q.tsq)) AS score,
                 NOT bool_or(p.read_key IN (
                   SELECT s.unit FROM {schema}._shown(p_tenant, p_wide_meetings) s)) AS live
            FROM {schema}.parts p
            JOIN {schema}.items i
              ON i.tenant_id = p_tenant AND i.id = p.item_id AND i.state = 'shown',
                 (SELECT {schema}._any_word('english', p_query) AS tsq) q
           WHERE q.tsq IS NOT NULL AND p.tenant_id = p_tenant AND p.origin = 'meetings'
             AND NOT p.hidden AND p.tsv @@ q.tsq
             AND (p_since IS NULL OR p.at >= p_since) AND (p_until IS NULL OR p.at < p_until)
             AND p.read_key NOT IN (
               SELECT s.unit FROM {schema}._shown(p_tenant, p_meetings) s)
             AND NOT {schema}._mine(p_tenant, p.item_id, p_people, p_own)
             AND (p.read_key IN (SELECT s.unit FROM {schema}._shown(p_tenant, p_wide_meetings) s)
                  OR {schema}._mine(p_tenant, p.item_id, p_wide_people, true))
           GROUP BY i.ext_id) w
         ORDER BY w.live, w.score DESC, w.ext_id
         LIMIT greatest(coalesce(p_limit, 0), 0);
    END $$
    """,
)

_CHANGES: tuple[tuple[str, tuple[tuple[str, str], ...]], ...] = (
    (
        "{schema}._arm(",
        (
            (
                "AND {schema}._drive_may($1, p.read_key, $12, $13, $14)))\n      $may$;",
                "AND {schema}._drive_may($1, p.read_key, $12, $13, $14))\n"
                "          OR (p.origin = 'meetings' AND $6 IS NULL AND $7 IS NULL\n"
                "              AND {schema}._mine($1, p.item_id, $13, $14)))\n      $may$;",
            ),
        ),
    ),
    (
        "{schema}.release(",
        (
            (
                "                                            p_people, p_own)))\n"
                "           FOR SHARE OF p NOWAIT),",
                "                                            p_people, p_own))\n"
                "                OR (p.origin = 'meetings' AND p_ids IS NULL\n"
                "                    AND {schema}._mine(p_tenant, p.item_id, p_people, p_own)\n"
                "                    AND EXISTS (\n"
                "                      SELECT 1 FROM {schema}.items i\n"
                "                       WHERE i.tenant_id = p_tenant AND i.id = p.item_id\n"
                "                         AND 'meeting:' || i.ext_id"
                " = ANY (coalesce(p_opened, '{}')))))\n"
                "           FOR SHARE OF p NOWAIT),",
            ),
        ),
    ),
)
"""Each read replaced in place, by its head among the Drive reads migration's bodies, with
each change made to that body: (as it was, as it is)."""

_READS = (
    "{schema}.meeting_pick(uuid,uuid[],text[],text[],boolean)",
    "{schema}.meetings_withheld(uuid,text,timestamptz,timestamptz,text[],text[],boolean,"
    "text[],text[],integer)",
)

_DROPS = (
    *(f"FUNCTION {routine}" for routine in reversed(_READS)),
    "FUNCTION {schema}._mine(uuid,uuid,text[],boolean)",
)


def _bodies(*, changed: bool, schema: str) -> list[str]:
    """`_arm` and `release` as the Drive reads migration made them, or with the person's own
    meetings; each to replace the function in place."""
    made = _READ.statements(schema)
    out: list[str] = []
    for head, changes in _CHANGES:
        name = head.replace("{schema}", schema)
        (body,) = (sql for sql in made if f"FUNCTION {name}" in sql)
        if changed:
            for was, now in changes:
                was, now = (s.replace("{schema}", schema) for s in (was, now))
                assert body.count(was) == 1, f"{head}: {was!r} is not in the body once"
                body = body.replace(was, now)
        out.append(body.replace("CREATE FUNCTION", "CREATE OR REPLACE FUNCTION", 1))
    return out


def statements(schema: str = SCHEMA) -> list[str]:
    """The new functions and their callers, in order; the changed reads are apart
    (`install`)."""
    callers = [
        f"INSERT INTO {{schema}}.callers (routine, login) VALUES ('{routine}', 'reader')"
        for routine in _READS
    ]
    return [sql.replace("{schema}", schema) for sql in (*_FUNCTIONS, *callers)]


def install(schema: str = SCHEMA, roles: Roles = ROLES) -> list[str]:
    """Add the person's own meetings to the reads, then settle the store."""
    for sql in statements(schema):
        op.execute(sql)
    _READ.as_table_owner(schema, *_bodies(changed=True, schema=schema))
    return _READ.settle(schema, roles)


def uninstall(schema: str = SCHEMA, roles: Roles = ROLES) -> None:
    """Put the reads back and drop what this added. Nothing of the copy is touched."""
    del roles
    for routine in _READS:
        op.execute(
            f"DELETE FROM {schema}.callers WHERE routine = '{routine.replace('{schema}', schema)}'"
        )
    _READ.as_table_owner(
        schema,
        *_bodies(changed=False, schema=schema),
        *(f"DROP {target.replace('{schema}', schema)}" for target in _DROPS),
    )


def upgrade() -> None:
    install()


def downgrade() -> None:
    uninstall()
