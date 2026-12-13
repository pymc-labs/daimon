"""The history store's search of copied chat, for the history tools' login (`reader`).

Every read is a function that decides, inside it and per row, what the asking place may see:
the caller passes the place decision's rooms (`chat_rooms`) and thread rule (`threads_arg`),
and a function returns nothing of any other room, not even a count. A room marked lost or
gone (`no_access_since`, `gone_at`), one whose copy is not fresh, a hidden window, a deleted
message and a message by an erased person never appear. The caller scopes its transaction to
the workspace (`daimon.tenant_id`) first, and the `reader` login reads no table.

- `search` ranks the search windows that match any of the words of a query, best first.
- `withheld` says whether a wider place (the person's own) would find a match this place
  may not show, so the answer can say something was left out without saying what.
- `waiting` says whether a room this place may read is still being copied or refreshed.
- `candidates` lists the messages of some windows, from a point and up to a count, each
  saying whether the copy worker read it again within a bound; the caller confirms the
  others with Discord first.
- `release` re-checks each room, window and message as they are now and locks them, writes
  the search receipt, and returns the messages: only those read again within the bound or
  confirmed by the caller at the version they were checked, and none of a room or thread
  Discord just refused the caller (`p_denied`).

Lock order. `release` takes the workspace's erasure lock shared (it may wait for an erasure,
holding nothing else), then `passes`, `parts` and `messages` rows FOR SHARE NOWAIT, in that
order: it never waits for a row, so it is in no cycle of waits. The copy worker's functions
each hold the source's lock and take the erasure lock shared (`_guard`), then rows in their
own order: a page write takes `messages` and `parts`, then `passes` (`put_cursor`); a
removal takes `parts`, `messages`, then `passes`; a mark takes `passes` alone. A writer that
meets a release's row lock waits for the release's commit, which is short: the release
awaits no network while it holds its locks. An erasure takes the erasure lock exclusive
before any row, so it waits for running releases and new ones wait for it, holding nothing.

For the copy worker (`sync_writer`), `put_read` records a range of a room's ids that it has
just read whole from Discord (`seen`, kept a day), which is what "read again within the bound"
means.

Contract by the repository's rule (a new table under row security, functions registered in
`callers`, and the store settled). The table is created by the migrating login, which owns
the schema, and handed to the owner role by `settle`; its downgrade drops it as that role.

Revision ID: 0266_history_search
Revises: 0265_history_chat_upkeep

downgrade: destructive
schema: contract
"""

from __future__ import annotations

import logging
from typing import NamedTuple

import sqlalchemy as sa
from alembic import op

revision: str = "0266_history_search"
down_revision: str | None = "0265_history_chat_upkeep"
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

# `{schema}` is filled in by `statements` with plain `str.replace`, so SQL's own braces stay.
_TABLES = (
    # Each range of a room's ids (after, through] the worker read whole from Discord, and
    # when it asked; no upper end when `through` is NULL. Kept a day (`put_read`).
    """
    CREATE TABLE {schema}.seen (
      tenant_id uuid NOT NULL REFERENCES {tenants} (id) ON DELETE CASCADE,
      room text NOT NULL,
      after numeric NOT NULL,
      through numeric,
      at timestamptz NOT NULL)
    """,
    "CREATE INDEX seen_room ON {schema}.seen (tenant_id, room, at)",
    "ALTER TABLE {schema}.seen ENABLE ROW LEVEL SECURITY",
    "ALTER TABLE {schema}.seen FORCE ROW LEVEL SECURITY",
    "CREATE POLICY by_tenant ON {schema}.seen USING"
    " (tenant_id = NULLIF(current_setting('daimon.tenant_id', true), '')::uuid)",
)

_FUNCTIONS = (
    # Every read starts here: the caller's transaction is scoped to the workspace it names.
    """
    CREATE FUNCTION {schema}._scoped(p_tenant uuid) RETURNS void
      LANGUAGE plpgsql STABLE SET search_path = pg_catalog AS $$
    BEGIN
      IF p_tenant IS NULL
         OR NULLIF(current_setting('daimon.tenant_id', true), '')::uuid IS DISTINCT FROM p_tenant
      THEN
        RAISE EXCEPTION USING ERRCODE = 'insufficient_privilege',
          MESSAGE = 'the read is not scoped to this workspace';
      END IF;
    END $$
    """,
    # The rooms of `p_rooms` whose copy may show now: neither mark set, and a complete pass
    # within the source's bound.
    """
    CREATE FUNCTION {schema}._shown(p_tenant uuid, p_rooms text[]) RETURNS TABLE (unit text)
      LANGUAGE sql STABLE SET search_path = pg_catalog AS $$
      SELECT u.unit FROM {schema}.passes u JOIN {schema}.origins o ON o.origin = u.origin
       WHERE u.tenant_id = p_tenant AND u.origin = 'discord'
         AND u.unit = ANY (coalesce(p_rooms, '{}'))
         AND u.no_access_since IS NULL AND u.gone_at IS NULL
         AND u.complete_at >= statement_timestamp() - o.max_age
    $$
    """,
    # The place's thread rule (`Audience.threads_arg`): the threads it closes, or `*` and the
    # only threads it lets through.
    """
    CREATE FUNCTION {schema}._shut(p_thread text, p_threads text[]) RETURNS boolean
      LANGUAGE sql IMMUTABLE SET search_path = pg_catalog AS $$
      SELECT p_thread IS NOT NULL AND CASE
        WHEN p_threads[1] = '*' THEN p_thread <> ALL (p_threads[2:])
        ELSE p_thread = ANY (coalesce(p_threads, '{}')) END
    $$
    """,
    # Whether the worker read message `p_id` of `p_room` again within `p_within`.
    """
    CREATE FUNCTION {schema}._seen(p_tenant uuid, p_room text, p_id text, p_within interval)
      RETURNS boolean LANGUAGE sql STABLE SET search_path = pg_catalog AS $$
      SELECT EXISTS (
        SELECT 1 FROM {schema}.seen s
         WHERE s.tenant_id = p_tenant AND s.room = p_room
           AND s.at >= statement_timestamp() - p_within
           AND p_id::numeric > s.after AND (s.through IS NULL OR p_id::numeric <= s.through))
    $$
    """,
    # Any of the query's words, in the given text search configuration.
    """
    CREATE FUNCTION {schema}._any_word(p_config regconfig, p_query text) RETURNS tsquery
      LANGUAGE sql STABLE SET search_path = pg_catalog AS $$
      SELECT NULLIF(replace(plainto_tsquery(p_config, coalesce(p_query, ''))::text,
                            ' & ', ' | '), '')::tsquery
    $$
    """,
    # The windows matching the query that the rooms and thread rule may show, with the
    # search's own filters (a room, an author, a time span), each with its word score.
    """
    CREATE FUNCTION {schema}._hits(p_tenant uuid, p_rooms text[], p_threads text[],
                                   p_query text, p_room text, p_author text,
                                   p_since timestamptz, p_until timestamptz)
      RETURNS TABLE (id uuid, score real, at timestamptz)
      LANGUAGE sql STABLE SET search_path = pg_catalog AS $$
      SELECT p.id, ts_rank(p.tsv, q.tsq), p.at
        FROM {schema}.parts p, (SELECT {schema}._any_word('english', p_query) AS tsq) q
       WHERE p.tenant_id = p_tenant AND p.origin = 'discord' AND NOT p.hidden
         AND q.tsq IS NOT NULL AND p.tsv @@ q.tsq
         AND p.read_key IN (SELECT s.unit FROM {schema}._shown(p_tenant, p_rooms) s)
         AND (p_room IS NULL OR p.read_key = p_room)
         AND (p_since IS NULL OR p.at >= p_since) AND (p_until IS NULL OR p.at < p_until)
         AND EXISTS (SELECT 1 FROM {schema}.messages m
                      WHERE m.tenant_id = p_tenant AND m.part_id = p.id AND NOT m.deleted
                        AND NOT {schema}._shut(m.thread, p_threads)
                        AND (p_author IS NULL OR m.author = p_author))
    $$
    """,
    """
    CREATE FUNCTION {schema}.search(p_tenant uuid, p_rooms text[], p_threads text[],
                                    p_query text, p_room text, p_author text,
                                    p_since timestamptz, p_until timestamptz, p_limit integer)
      RETURNS TABLE (part_id uuid, rank integer)
      LANGUAGE plpgsql STABLE SECURITY DEFINER SET search_path = pg_catalog AS $$
    #variable_conflict use_column
    BEGIN
      PERFORM {schema}._scoped(p_tenant);
      RETURN QUERY
        SELECT h.id, (row_number() OVER (ORDER BY h.score DESC, h.at DESC, h.id))::integer
          FROM {schema}._hits(p_tenant, p_rooms, p_threads, p_query, p_room, p_author,
                              p_since, p_until) h
         ORDER BY 2 LIMIT least(greatest(coalesce(p_limit, 10), 1), 50);
    END $$
    """,
    """
    CREATE FUNCTION {schema}.withheld(p_tenant uuid, p_rooms text[], p_threads text[],
                                      p_wide_rooms text[], p_wide_threads text[],
                                      p_query text, p_room text, p_author text,
                                      p_since timestamptz, p_until timestamptz)
      RETURNS boolean LANGUAGE plpgsql STABLE SECURITY DEFINER SET search_path = pg_catalog AS $$
    #variable_conflict use_column
    BEGIN
      PERFORM {schema}._scoped(p_tenant);
      RETURN EXISTS (
        SELECT 1 FROM {schema}._hits(p_tenant, p_wide_rooms, p_wide_threads, p_query, p_room,
                                     p_author, p_since, p_until) w
         WHERE w.id NOT IN (SELECT h.id FROM {schema}._hits(p_tenant, p_rooms, p_threads,
                                                            p_query, p_room, p_author,
                                                            p_since, p_until) h));
    END $$
    """,
    """
    CREATE FUNCTION {schema}.waiting(p_tenant uuid, p_rooms text[]) RETURNS boolean
      LANGUAGE plpgsql STABLE SECURITY DEFINER SET search_path = pg_catalog AS $$
    #variable_conflict use_column
    BEGIN
      PERFORM {schema}._scoped(p_tenant);
      RETURN EXISTS (
        SELECT 1 FROM {schema}.passes u
         WHERE u.tenant_id = p_tenant AND u.origin = 'discord'
           AND u.unit = ANY (coalesce(p_rooms, '{}'))
           AND u.no_access_since IS NULL AND u.gone_at IS NULL
           AND u.unit NOT IN (SELECT s.unit FROM {schema}._shown(p_tenant, p_rooms) s));
    END $$
    """,
    # The messages of the windows `p_parts` the place may show, oldest first: those with ids
    # after `p_after` (all when NULL), at most `p_limit` (all when NULL). Each comes with the
    # room deciding who reads it, the stamp a confirmation is bound to, and whether the
    # worker read it again within `p_within`.
    """
    CREATE FUNCTION {schema}.candidates(p_tenant uuid, p_parts uuid[], p_rooms text[],
                                        p_threads text[], p_within interval, p_after text,
                                        p_limit integer)
      RETURNS TABLE (part_id uuid, unit text, room text, id text, stamp bigint,
                     edited_at timestamptz, seen boolean)
      LANGUAGE plpgsql STABLE SECURITY DEFINER SET search_path = pg_catalog AS $$
    #variable_conflict use_column
    BEGIN
      PERFORM {schema}._scoped(p_tenant);
      RETURN QUERY
        SELECT m.part_id, m.unit, m.room, m.id, m.stamp, m.edited_at,
               {schema}._seen(p_tenant, m.room, m.id, p_within)
          FROM {schema}.parts p
          JOIN {schema}.messages m ON m.tenant_id = p_tenant AND m.part_id = p.id
         WHERE p.tenant_id = p_tenant AND p.id = ANY (coalesce(p_parts, '{}'))
           AND p.origin = 'discord' AND NOT p.hidden
           AND p.read_key IN (SELECT s.unit FROM {schema}._shown(p_tenant, p_rooms) s)
           AND NOT m.deleted AND NOT {schema}._shut(m.thread, p_threads)
           AND NOT {schema}._erased(p_tenant, 'discord::' || m.author)
           AND (p_after IS NULL OR m.id::numeric > p_after::numeric)
         ORDER BY m.id::numeric
         LIMIT p_limit;
    END $$
    """,
    # The one release. It takes the workspace's erasure lock shared (waiting, while it holds
    # nothing else), so an erasure lands wholly before (this sees it) or after. Then, each
    # FOR SHARE NOWAIT and in this order: the rooms whose copy may show (`passes`), the
    # windows (`parts`), the messages. A lock held by a writer fails the release at once
    # (55P03) rather than wait, so a release is never in a cycle of waits; the caller tries
    # again. A writer that meets a release's lock waits for its commit: a mark of the room
    # lands after the release, and one committed before the room was locked is seen by its
    # re-check, so the room is left out. The receipt names the windows released, and the
    # text returned is the text just checked.
    # `p_checked` and `p_stamps` name the messages the caller confirmed with Discord, at the
    # stamp they had then; `p_denied` the rooms and threads Discord refused the caller just
    # now, of which nothing shows, however recently it was read; `p_after` and `p_through`
    # bound the message ids released (no bound when NULL).
    """
    CREATE FUNCTION {schema}.release(p_tenant uuid, p_account uuid, p_place text, p_tool text,
                                     p_parts uuid[], p_rooms text[], p_threads text[],
                                     p_query text, p_within interval, p_checked text[],
                                     p_stamps bigint[], p_denied text[], p_after text,
                                     p_through text)
      RETURNS TABLE (part_id uuid, id text, unit text, room text, thread text,
                     sent_at timestamptz, author text, author_is_bot boolean, text text,
                     edited_at timestamptz, attachments text[], matched boolean)
      LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog AS $$
    #variable_conflict use_column
    DECLARE v_receipt uuid := gen_random_uuid(); v_units text[];
    BEGIN
      PERFORM {schema}._scoped(p_tenant);
      IF p_place IS NULL OR p_tool IS NULL OR p_within IS NULL THEN
        RAISE EXCEPTION 'release: a place, a tool and a bound are required';
      END IF;
      PERFORM pg_advisory_xact_lock_shared({schema}.lock_key(p_tenant, '*erasure*'));
      v_units := ARRAY(
        SELECT u.unit FROM {schema}.passes u JOIN {schema}.origins o ON o.origin = u.origin
         WHERE u.tenant_id = p_tenant AND u.origin = 'discord'
           AND u.unit = ANY (coalesce(p_rooms, '{}'))
           AND u.unit <> ALL (coalesce(p_denied, '{}'))
           AND u.no_access_since IS NULL AND u.gone_at IS NULL
           AND u.complete_at >= statement_timestamp() - o.max_age
         ORDER BY u.unit
           FOR SHARE OF u NOWAIT);
      RETURN QUERY
      WITH cand AS (
        SELECT x.pid, x.ord::integer AS ord
          FROM unnest(coalesce(p_parts, '{}')) WITH ORDINALITY AS x(pid, ord)),
      ok AS MATERIALIZED (
        SELECT c.ord, p.id AS pid
          FROM cand c JOIN {schema}.parts p ON p.tenant_id = p_tenant AND p.id = c.pid
         WHERE p.origin = 'discord' AND NOT p.hidden AND p.read_key = ANY (v_units)
           FOR SHARE OF p NOWAIT),
      confirmed AS (
        SELECT c.id, c.stamp FROM unnest(coalesce(p_checked, '{}'),
                                         coalesce(p_stamps, '{}')) AS c(id, stamp)),
      msgs AS MATERIALIZED (
        SELECT ok.ord, m.part_id, m.id, m.unit, m.room, m.thread, m.sent_at, m.author,
               m.author_is_bot, m.text, m.edited_at, m.attachments, m.tsv
          FROM ok JOIN {schema}.messages m ON m.tenant_id = p_tenant AND m.part_id = ok.pid
         WHERE NOT m.deleted AND NOT {schema}._shut(m.thread, p_threads)
           AND m.room <> ALL (coalesce(p_denied, '{}'))
           AND (p_after IS NULL OR m.id::numeric > p_after::numeric)
           AND (p_through IS NULL OR m.id::numeric <= p_through::numeric)
           AND NOT {schema}._erased(p_tenant, 'discord::' || m.author)
           AND ({schema}._seen(p_tenant, m.room, m.id, p_within)
                OR (m.id, m.stamp) IN (SELECT c.id, c.stamp FROM confirmed c))
           FOR SHARE OF m NOWAIT),
      r AS (
        INSERT INTO {schema}.receipts (id, tenant_id, account_id, place, tool, outcome)
        VALUES (v_receipt, p_tenant, p_account, p_place, p_tool,
                CASE WHEN EXISTS (SELECT 1 FROM msgs) THEN 'released' ELSE 'nothing' END)
        RETURNING id),
      ri AS (
        INSERT INTO {schema}.receipt_items (receipt_id, tenant_id, ord, part_id, why)
        SELECT (SELECT r.id FROM r), p_tenant, row_number() OVER (ORDER BY g.ord), g.part_id,
               'source'
          FROM (SELECT DISTINCT msgs.ord, msgs.part_id FROM msgs) g
        RETURNING 1)
      SELECT msgs.part_id, msgs.id, msgs.unit, msgs.room, msgs.thread, msgs.sent_at, msgs.author,
             msgs.author_is_bot, msgs.text, msgs.edited_at, msgs.attachments,
             coalesce(msgs.tsv @@ {schema}._any_word('simple', p_query), false)
        FROM msgs
       WHERE (SELECT count(*) FROM ri) >= 0 AND EXISTS (SELECT 1 FROM r)
       ORDER BY msgs.ord, msgs.sent_at, msgs.id::numeric;
    END $$
    """,
    # The worker read a room's ids (after, through] whole from Discord at `p_at` (now, if
    # later or not given). The room's ranges a day older go: no bound is longer.
    """
    CREATE FUNCTION {schema}.put_read(p_tenant uuid, p_room text, p_after text, p_through text,
                                      p_at timestamptz)
      RETURNS void LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog AS $$
    DECLARE v_at timestamptz := least(now(), coalesce(p_at, now()));
    BEGIN
      PERFORM {schema}._guard(p_tenant, 'discord');
      IF p_room IS NULL OR p_after IS NULL THEN
        RAISE EXCEPTION 'put_read: a room and a start are required';
      END IF;
      DELETE FROM {schema}.seen
       WHERE tenant_id = p_tenant AND room = p_room AND at < v_at - interval '1 day';
      INSERT INTO {schema}.seen (tenant_id, room, after, through, at)
      VALUES (p_tenant, p_room, p_after::numeric, p_through::numeric, v_at);
    END $$
    """,
)

_READS = (
    "{schema}.search(uuid,text[],text[],text,text,text,timestamptz,timestamptz,integer)",
    "{schema}.withheld(uuid,text[],text[],text[],text[],text,text,text,timestamptz,timestamptz)",
    "{schema}.waiting(uuid,text[])",
    "{schema}.candidates(uuid,uuid[],text[],text[],interval,text,integer)",
    "{schema}.release(uuid,uuid,text,text,uuid[],text[],text[],text,interval,text[],bigint[],"
    "text[],text,text)",
)

_CALLERS = (
    *((routine, "reader") for routine in _READS),
    ("{schema}.put_read(uuid,text,text,text,timestamptz)", "sync_writer"),
)

_DROPS = (
    "FUNCTION {schema}.put_read(uuid,text,text,text,timestamptz)",
    *(f"FUNCTION {routine}" for routine in reversed(_READS)),
    "FUNCTION {schema}._hits(uuid,text[],text[],text,text,text,timestamptz,timestamptz)",
    "FUNCTION {schema}._any_word(regconfig,text)",
    "FUNCTION {schema}._seen(uuid,text,text,interval)",
    "FUNCTION {schema}._shut(text,text[])",
    "FUNCTION {schema}._shown(uuid,text[])",
    "FUNCTION {schema}._scoped(uuid)",
    "TABLE {schema}.seen",
)


def statements(schema: str = SCHEMA, tenants: str = "public.tenants") -> list[str]:
    """Every statement that adds the search to the store in `schema`, in order, beside the
    workspaces table `tenants`."""
    callers = [
        f"INSERT INTO {{schema}}.callers (routine, login) VALUES ('{routine}', '{login}')"
        for routine, login in _CALLERS
    ]
    return [
        sql.replace("{schema}", schema).replace("{tenants}", tenants)
        for sql in (*_TABLES, *_FUNCTIONS, *callers)
    ]


def settle(schema: str = SCHEMA, roles: Roles = ROLES) -> list[str]:
    """Hand the new table and functions to the store's roles that exist; logs what is
    missing."""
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
    owner role needs. A restricted migrating login holds that role with SET but not
    INHERIT, so it acts as the owner only after SET ROLE; its own role is set back after,
    for the rest of the migration's transaction."""
    owner, me, role = (
        op.get_bind()
        .execute(
            sa.text(
                "SELECT pg_get_userbyid(c.relowner), current_user, current_setting('role')"
                " FROM pg_class c WHERE c.oid = CAST(:t AS regclass)"
            ),
            {"t": f"{schema}.messages"},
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
    """Add the search beside the current schema's `tenants`, then settle the store."""
    bind = op.get_bind()
    tenants = bind.dialect.identifier_preparer.quote_schema(
        bind.scalar(sa.text("SELECT current_schema()"))
    )
    # The foreign key locks `tenants` briefly: wait at most 5 s for it.
    op.execute("SET LOCAL lock_timeout = '5s'")
    for sql in statements(schema, f"{tenants}.tenants"):
        op.execute(sql)
    return settle(schema, roles)


def uninstall(schema: str = SCHEMA) -> None:
    for routine, _ in _CALLERS:
        op.execute(
            f"DELETE FROM {schema}.callers WHERE routine = '{routine.replace('{schema}', schema)}'"
        )
    as_table_owner(schema, *(f"DROP {target.replace('{schema}', schema)}" for target in _DROPS))


def upgrade() -> None:
    install()


def downgrade() -> None:
    uninstall()
