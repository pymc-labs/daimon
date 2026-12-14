"""Find, release and report the copied Drive files: the store's side of the live check.

A Drive file shows only after it was opened in Drive, just now, as each person it is shown
for (the live check, `daimon.core.history_search`), and only within what the place reaches
in the store (`_drive_may`):

- a file under a folder a Space opens here (`p_folders`) that is shared with everyone in
  the workspace (an `everyone` grant). Outside the person's own place (a room, where others
  read what the check proved only for the asker), the folder's copy must show now by the
  same rule as every other source's units (`_shown`: a complete pass within the source's
  bound, no access loss, not gone), and the file's sharing must have been read within the
  copy's own re-read interval for its age, plus that bound (`_drive_reread`); stale or
  missing facts show nothing there;
- in a person's own place (`p_own`), also a file of any copied folder shared with each of
  the people it is shown for by name (`p_people`, `email::<address>`);
- never without a person to show it for: with `p_people` empty no Drive file shows.

The reads take Drive as new overloads, so the release before this one, which never passes
it, reads as it did:

- `search` (and its `_arm`) ranks Drive parts with the rest, when the search names no room
  or person, as a meeting part is ranked.
- `drive_pick` lists the files of the ranked parts the place reaches, for the live check;
  no text.
- `release` releases a Drive part only for a file in `p_opened` (the files the live check
  opened as every person) that the place still reaches, checked again in its own snapshot,
  with the item shown; it comes with its file's name, in a search or an opened part. It
  locks the folders' units as it locks the other sources' units.
- `drive_withheld`: the Drive files the person's own place would find by the query's
  words that this place does not reach, at most `p_limit`: the caller opens them in the
  same live check before it says anything was held back.
- `status` takes the folders a Space opens here (`drive:<folder>`); a folder whose copy
  stopped for a sign-in says `sign_in`.

Each new body is the posts migration's (or, for `search`, the meetings migration's) with the
changes in `_CHANGES`; nothing in place is replaced. The downgrade drops what this added.

Revision ID: 0272_history_drive_read
Revises: 0271_history_drive_copy

downgrade: safe
schema: contract
"""

from __future__ import annotations

import importlib.util
import logging
from pathlib import Path
from types import ModuleType
from typing import NamedTuple

import sqlalchemy as sa
from alembic import op

revision: str = "0272_history_drive_read"
down_revision: str | None = "0271_history_drive_copy"
branch_labels: str | None = None
depends_on: str | None = None

SCHEMA = "history"

_log = logging.getLogger("alembic.runtime.migration")


class Roles(NamedTuple):
    """The store's database roles, as the history store's first migration names them."""

    definer: str = "definer"
    sync_writer: str = "sync_writer"
    reader: str = "reader"
    replayer: str = "replayer"


ROLES = Roles()

_DRIVE = "p_folders text[], p_people text[], p_own boolean"
"""The Drive arguments every read here takes, in this order."""

# `{schema}` is filled in with plain `str.replace`.
_FUNCTIONS = (
    # How long the copy waits before it reads again the sharing of a file last changed at
    # `p_modified`: the rule `drive_due` (the Drive copy's migration) reads files by.
    """
    CREATE FUNCTION {schema}._drive_reread(p_modified timestamptz) RETURNS interval
      LANGUAGE sql STABLE SET search_path = pg_catalog AS $$
      SELECT CASE WHEN p_modified > now() - interval '7 days' THEN interval '1 hour'
                  WHEN p_modified > now() - interval '90 days' THEN interval '1 day'
                  ELSE interval '7 days' END
    $$
    """,
    # Whether the place reaches the Drive file of read key `p_key` (`gfile:<id>`), as the
    # module says; the live check is the caller's.
    """
    CREATE FUNCTION {schema}._drive_may(p_tenant uuid, p_key text, p_folders text[],
                                        p_people text[], p_own boolean)
      RETURNS boolean LANGUAGE sql STABLE SET search_path = pg_catalog AS $$
      SELECT cardinality(coalesce(p_people, '{}')) > 0
         AND EXISTS (SELECT 1 FROM {schema}.items i
                      WHERE i.tenant_id = p_tenant AND i.read_key = p_key
                        AND i.origin = 'drive' AND i.state = 'shown')
         AND ((EXISTS (SELECT 1 FROM {schema}.drive_roots r
                        WHERE r.tenant_id = p_tenant AND r.ext_id = substr(p_key, 7)
                          AND r.root = ANY (coalesce(p_folders, '{}'))
                          AND (coalesce(p_own, false)
                               OR ('drive:' || r.root IN (
                                     SELECT s.unit
                                       FROM {schema}._shown(p_tenant, ARRAY['drive:' || r.root]) s)
                                   AND EXISTS (
                                     SELECT 1 FROM {schema}.passes u
                                      WHERE u.tenant_id = p_tenant AND u.unit = 'drive:' || r.root
                                        AND u.complete_at <= statement_timestamp()))))
               AND EXISTS (SELECT 1 FROM {schema}.grants g
                            WHERE g.tenant_id = p_tenant AND g.read_key = p_key
                              AND g.kind = 'everyone')
               AND (coalesce(p_own, false)
                    OR EXISTS (SELECT 1 FROM {schema}.drive_files f
                                 JOIN {schema}.origins o ON o.origin = 'drive'
                                WHERE f.tenant_id = p_tenant AND f.ext_id = substr(p_key, 7)
                                  AND f.read_at <= statement_timestamp()
                                  AND f.read_at >= statement_timestamp()
                                    - {schema}._drive_reread(f.modified_at) - o.max_age)))
              OR (coalesce(p_own, false)
                  AND NOT EXISTS (
                    SELECT 1 FROM unnest(p_people) x(who)
                     WHERE NOT EXISTS (SELECT 1 FROM {schema}.grants g
                                        WHERE g.tenant_id = p_tenant AND g.read_key = p_key
                                          AND g.kind = 'identity' AND g.who = x.who))))
    $$
    """,
    # The Drive files of the parts `p_parts` the place reaches, each once, in the parts'
    # order: what the live check opens.
    """
    CREATE FUNCTION {schema}.drive_pick(p_tenant uuid, p_parts uuid[], p_folders text[],
                                        p_people text[], p_own boolean)
      RETURNS TABLE (part_id uuid, file text)
      LANGUAGE plpgsql STABLE SECURITY DEFINER SET search_path = pg_catalog AS $$
    #variable_conflict use_column
    BEGIN
      PERFORM {schema}._scoped(p_tenant);
      RETURN QUERY
        SELECT p.id, substr(p.read_key, 7)
          FROM unnest(coalesce(p_parts, '{}')) WITH ORDINALITY AS x(pid, ord)
          JOIN {schema}.parts p ON p.tenant_id = p_tenant AND p.id = x.pid
         WHERE p.origin = 'drive' AND NOT p.hidden
           AND {schema}._drive_may(p_tenant, p.read_key, p_folders, p_people, p_own)
         ORDER BY x.ord;
    END $$
    """,
    # The Drive files the person's own place (`p_wide_*`) finds by any of the query's words,
    # within the dates, that this place does not reach: at most `p_limit`, best match first.
    # Only a file the live check then opens lets the answer say something was held back.
    """
    CREATE FUNCTION {schema}.drive_withheld(p_tenant uuid, p_query text, p_since timestamptz,
                                            p_until timestamptz, p_folders text[],
                                            p_people text[], p_own boolean,
                                            p_wide_folders text[], p_wide_people text[],
                                            p_limit integer)
      RETURNS TABLE (file text)
      LANGUAGE plpgsql STABLE SECURITY DEFINER SET search_path = pg_catalog AS $$
    #variable_conflict use_column
    BEGIN
      PERFORM {schema}._scoped(p_tenant);
      RETURN QUERY
        SELECT substr(w.read_key, 7) FROM (
          SELECT p.read_key, max(ts_rank(p.tsv, q.tsq)) AS score
            FROM {schema}.parts p, (SELECT {schema}._any_word('english', p_query) AS tsq) q
           WHERE q.tsq IS NOT NULL AND p.tenant_id = p_tenant AND p.origin = 'drive'
             AND NOT p.hidden AND p.tsv @@ q.tsq
             AND (p_since IS NULL OR p.at >= p_since) AND (p_until IS NULL OR p.at < p_until)
             AND {schema}._drive_may(p_tenant, p.read_key, p_wide_folders, p_wide_people, true)
             AND NOT {schema}._drive_may(p_tenant, p.read_key, p_folders, p_people, p_own)
           GROUP BY p.read_key) w
         ORDER BY w.score DESC, w.read_key
         LIMIT greatest(coalesce(p_limit, 0), 0);
    END $$
    """,
)

_ARM_DRIVE = """
          OR (p.origin = 'drive' AND $6 IS NULL AND $7 IS NULL
              AND {schema}._drive_may($1, p.read_key, $12, $13, $14)))
      $may$;"""

_CHANGES: tuple[tuple[str, str, tuple[tuple[str, str], ...]], ...] = (
    (
        "{schema}._arm(",
        "p_meetings text[])",
        (
            (
                "p_meetings text[])\n      RETURNS TABLE (id uuid, score real",
                f"p_meetings text[], {_DRIVE})\n      RETURNS TABLE (id uuid, score real",
            ),
            ("AND i.state = 'shown')))\n      $may$;", "AND i.state = 'shown'))" + _ARM_DRIVE),
            (
                "p_until, p_limit, p_meetings;\n        RETURN;",
                "p_until, p_limit, p_meetings, p_folders, p_people, p_own;\n        RETURN;",
            ),
            (
                "p_until, p_limit, p_meetings;\n    END $$",
                "p_until, p_limit, p_meetings, p_folders, p_people, p_own;\n    END $$",
            ),
        ),
    ),
    (
        "{schema}.search(",
        "p_meetings text[])",
        (
            (
                "p_meetings text[])\n      RETURNS TABLE (part_id uuid, rank integer)",
                f"p_meetings text[], {_DRIVE})\n      RETURNS TABLE (part_id uuid, rank integer)",
            ),
            (
                "p_query, NULL, p_room, p_author,\n"
                "                               p_since, p_until, {depth}, p_meetings)",
                "p_query, NULL, p_room, p_author,\n"
                "                               p_since, p_until, {depth}, p_meetings,\n"
                "                               p_folders, p_people, p_own)",
            ),
            (
                "NULL, p_vector, p_room, p_author,\n"
                "                               p_since, p_until, {depth}, p_meetings)",
                "NULL, p_vector, p_room, p_author,\n"
                "                               p_since, p_until, {depth}, p_meetings,\n"
                "                               p_folders, p_people, p_own)",
            ),
        ),
    ),
    (
        "{schema}.status(",
        "p_meetings text[])",
        (
            (
                "p_meetings text[])\n",
                "p_meetings text[],\n                                    p_folders text[])\n",
            ),
            (
                "coalesce(p_meetings, '{}');",
                "coalesce(p_meetings, '{}')\n"
                "      || ARRAY(SELECT 'drive:' || f FROM unnest(coalesce(p_folders, '{}')) f);",
            ),
            (
                "WHEN r.unit LIKE 'meetings:%' AND u.note = 'sign_in' THEN 'sign_in'",
                "WHEN r.unit LIKE 'meetings:%' AND u.note = 'sign_in' THEN 'sign_in'\n"
                "                    WHEN r.unit LIKE 'drive:%' AND u.note = 'sign_in'"
                " THEN 'sign_in'",
            ),
        ),
    ),
    (
        "{schema}.release(",
        "p_meetings text[])",
        (
            (
                "p_ids text[], p_meetings text[])",
                "p_ids text[], p_meetings text[],\n"
                f"                                     {_DRIVE}, p_opened text[])",
            ),
            (
                "WHERE NOT p.hidden AND p.read_key = ANY (v_units)\n"
                "           AND (p.origin = 'discord'\n"
                "                OR (p.origin IN ('meetings', 'posts')\n"
                "                    AND p.read_key = ANY (coalesce(p_meetings, '{}'))))",
                "WHERE NOT p.hidden\n"
                "           AND ((p.read_key = ANY (v_units)\n"
                "                 AND (p.origin = 'discord'\n"
                "                      OR (p.origin IN ('meetings', 'posts')\n"
                "                          AND p.read_key = ANY (coalesce(p_meetings, '{}')))))\n"
                "                OR (p.origin = 'drive' AND p_ids IS NULL\n"
                "                    AND substr(p.read_key, 7) = ANY (coalesce(p_opened, '{}'))\n"
                "                    AND {schema}._drive_may(p_tenant, p.read_key, p_folders,\n"
                "                                            p_people, p_own)))",
            ),
            (
                "AND u.unit = ANY (coalesce(p_rooms, '{}') || coalesce(p_meetings, '{}'))",
                "AND u.unit = ANY (coalesce(p_rooms, '{}') || coalesce(p_meetings, '{}')\n"
                "                             || ARRAY(SELECT 'drive:' || f\n"
                "                                        FROM unnest(coalesce(p_folders, '{}'))"
                " f))",
            ),
            (
                "WHERE ok.origin IN ('meetings', 'posts') AND p_ids IS NULL",
                "WHERE ok.origin IN ('meetings', 'posts', 'drive') AND p_ids IS NULL",
            ),
        ),
    ),
)
"""Each Drive read, made from the read of the same name among the posts migration's bodies
(the meetings migration's for `search`), found by its head and the end of its old
arguments, with each change made to that body: (as it was, as it is). A Drive part goes
where a meeting part goes once the place reaches its file and the live check opened it."""

_READS = (
    "{schema}.search(uuid,text[],text[],text,real[],text,text,timestamptz,timestamptz,integer,"
    "text[],text[],text[],boolean)",
    "{schema}.status(uuid,text[],text[],text[])",
    "{schema}.release(uuid,uuid,text,text,uuid[],text[],text[],text,interval,text[],bigint[],"
    "text[],text,text,text[],text[],text[],text[],boolean,text[])",
    "{schema}.drive_pick(uuid,uuid[],text[],text[],boolean)",
    "{schema}.drive_withheld(uuid,text,timestamptz,timestamptz,text[],text[],boolean,text[],"
    "text[],integer)",
)

_CALLERS = tuple((routine, "reader") for routine in _READS)

_DROPS = (
    *(f"FUNCTION {routine}" for routine in reversed(_READS)),
    "FUNCTION {schema}._arm(uuid,text[],text[],text,real[],text,text,timestamptz,timestamptz,"
    "integer,text[],text[],text[],boolean)",
    "FUNCTION {schema}._drive_may(uuid,text,text[],text[],boolean)",
    "FUNCTION {schema}._drive_reread(timestamptz)",
)


def _module(pattern: str) -> ModuleType:
    (path,) = Path(__file__).parent.glob(pattern)
    spec = importlib.util.spec_from_file_location(f"history_{path.stem}", path)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _bodies(schema: str) -> list[str]:
    """The four Drive reads, each a new function beside the one it is made from."""
    meetings, posts = _module("*_history_meetings.py"), _module("*_history_company_posts.py")
    made = posts._bodies(changed=True, schema=schema)  # pyright: ignore[reportPrivateUsage]
    found = [*made, *(meetings._replacing(s, schema) for s in meetings._FUNCTIONS)]  # pyright: ignore[reportPrivateUsage]
    out: list[str] = []
    for head, ends, changes in _CHANGES:
        name = head.replace("{schema}", schema)
        body = next(
            sql for sql in found if f"FUNCTION {name}" in sql and ends in sql.split("RETURNS", 1)[0]
        )
        for was, now in changes:
            was, now = (_filled(meetings, s, schema) for s in (was, now))
            assert body.count(was) == 1, f"{head}: {was!r} is not in the body once"
            body = body.replace(was, now)
        out.append(body.replace("CREATE OR REPLACE FUNCTION", "CREATE FUNCTION", 1))
    return out


def _filled(meetings: ModuleType, sql: str, schema: str) -> str:
    return meetings._filled(sql, schema)  # pyright: ignore[reportPrivateUsage]


def statements(schema: str = SCHEMA) -> list[str]:
    """Every statement that adds the Drive reads to the store in `schema`, in order."""
    callers = [
        f"INSERT INTO {{schema}}.callers (routine, login) VALUES ('{routine}', '{login}')"
        for routine, login in _CALLERS
    ]
    return [
        *(sql.replace("{schema}", schema) for sql in _FUNCTIONS[:2]),
        *_bodies(schema),
        *(sql.replace("{schema}", schema) for sql in (*_FUNCTIONS[2:], *callers)),
    ]


def settle(schema: str = SCHEMA, roles: Roles = ROLES) -> list[str]:
    """Hand the new functions to the store's roles that exist; logs what is missing."""
    missing: list[str] = list(
        op.get_bind()
        .execute(
            sa.text(f"SELECT {schema}.settle(:definer, :sync_writer, :reader, :replayer)"),
            roles._asdict(),
        )
        .scalar_one()
    )
    for line in missing:
        _log.warning("history store: %s; run SELECT %s.settle(); once it is ready", line, schema)
    return missing


def as_table_owner(schema: str, *sqls: str) -> None:
    """Run `sqls` as the owner of the store's tables, as dropping what was settled onto the
    owner role needs (the restricted migrating login holds it with SET, not INHERIT); its
    own role is set back after."""
    owner, me, role = (
        op.get_bind()
        .execute(
            sa.text(
                "SELECT pg_get_userbyid(c.relowner), current_user, current_setting('role')"
                " FROM pg_class c WHERE c.oid = CAST(:t AS regclass)"
            ),
            {"t": f"{schema}.parts"},
        )
        .one()
    )
    if owner == me:
        for sql in sqls:
            op.execute(sql)
        return
    op.execute(f"SET LOCAL ROLE {_quoted(owner)}")
    for sql in sqls:
        op.execute(sql)
    op.execute("SET LOCAL ROLE NONE" if role == "none" else f"SET LOCAL ROLE {_quoted(role)}")


def _quoted(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def install(schema: str = SCHEMA, roles: Roles = ROLES) -> list[str]:
    """Add the Drive reads, then settle the store."""
    for sql in statements(schema):
        op.execute(sql)
    return settle(schema, roles)


def uninstall(schema: str = SCHEMA, roles: Roles = ROLES) -> None:
    """Drop what this added. Nothing of the copy is touched."""
    del roles
    for routine, _ in _CALLERS:
        op.execute(
            f"DELETE FROM {schema}.callers WHERE routine = '{routine.replace('{schema}', schema)}'"
        )
    as_table_owner(schema, *(f"DROP {target.replace('{schema}', schema)}" for target in _DROPS))


def upgrade() -> None:
    install()


def downgrade() -> None:
    uninstall()
