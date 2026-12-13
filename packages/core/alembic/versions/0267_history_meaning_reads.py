"""The history store's search by meaning, its message listing and its status, for the
history tools' login (`reader`), and the copy worker's meaning writes (`sync_writer`).

- Search ranks windows two ways and fuses the ranks (reciprocal rank fusion, k = `FUSION_K`,
  each way's best `ARM_DEPTH` windows): by the query's words, and by the nearness of each
  window's meaning vector to the query's. Both ways run through one function (`_arm`), so
  one rule decides which windows a place may see; only the match and the order differ.
  Without a query vector, or without pgvector, search ranks by words alone.
- `listing` lists the messages a place may see, newest or oldest first, from a point, with
  the same rule as `candidates`, which it shares (`_listed`); `release` takes the ids listed
  (`p_ids`), so it releases those messages and no others of their windows.
- `status` says, for each of the rooms a place may see and no other, whether its copy shows
  now, since when it is copied and as of when.
- The worker computes a window's vector after the window is built (`unembedded`) and writes
  it only while the window still holds the text it was computed from (`put_vector`), under
  the source's meaning lock (`<origin>/meaning`), not its copy lock, so copying goes on
  while the provider is waited for. A text the provider refuses on its own is marked
  (`refuse_vector`, the new column `parts.refused`) and not sent again until it changes.
- `put_message` empties its window's text and vector in the transaction that deletes or
  edits one of its messages, as an erasure already did (`_empty_parts`); the rebuilt window
  waits for a new vector.

The meaning index (`parts_near`) is built when the store is made, on its empty table. This
migration first replaces `settle`, which built a missing index with a plain CREATE INDEX
inside its transaction, by one that never builds it and reports the concurrent statements
instead; then adds pgvector where this login may (`add_extension`); then builds a missing or
invalid index with CREATE INDEX CONCURRENTLY, outside the migration's transaction and as the
table's owner, so the copy worker's writes and searches go on while it builds
(`build_index`). Only `build_index` builds the index from here on, empty table or not. A
retry after a failure at any step starts again from the safe `settle`, and a build left
invalid is dropped and built again. Until the index exists, search by meaning ranks by an
exact scan of the windows the place may see, under the same rule (`_arm`).

The functions this replaces keep their signatures (`_hits`, `candidates`, the nine-argument
`search` and the fourteen-argument `release` become calls of the new ones), so the release
before this one runs unchanged on it; the downgrade puts their first bodies back, with the
first `put_message` and, after its last settle, the first `settle`.

Revision ID: 0267_history_meaning_reads
Revises: 0266_history_search

downgrade: destructive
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

revision: str = "0267_history_meaning_reads"
down_revision: str | None = "0266_history_search"
branch_labels: str | None = None
depends_on: str | None = None

SCHEMA = "history"
DIMENSIONS = 384
ARM_DEPTH = 100
"""Windows each way of ranking hands to the fusion."""
FUSION_K = 60

_log = logging.getLogger("alembic.runtime.migration")


class Roles(NamedTuple):
    """The store's database roles, as the history store's first migration names them."""

    definer: str = "definer"
    sync_writer: str = "sync_writer"
    reader: str = "reader"
    replayer: str = "replayer"


ROLES = Roles()

_VECTOR = (
    "SELECT n.nspname FROM pg_catalog.pg_extension e"
    " JOIN pg_catalog.pg_namespace n ON n.oid = e.extnamespace WHERE e.extname = 'vector'"
)

# `{schema}`, `{dimensions}`, `{depth}` and `{k}` are filled in by `statements` with plain
# `str.replace`, so SQL's own braces stay.
_FUNCTIONS = (
    # The windows a place may see that match a query, best first, at most `p_limit` (all
    # when NULL): by words without `p_vector`, by meaning with it. `v_may` is the one rule
    # of which windows a place may see, for both: the rooms whose copy shows, not hidden,
    # the search's own room, author and dates, and a message the thread rule lets through.
    """
    CREATE FUNCTION {schema}._arm(p_tenant uuid, p_rooms text[], p_threads text[], p_query text,
                                  p_vector real[], p_room text, p_author text,
                                  p_since timestamptz, p_until timestamptz, p_limit integer)
      RETURNS TABLE (id uuid, score real, at timestamptz)
      LANGUAGE plpgsql STABLE SET search_path = pg_catalog AS $$
    DECLARE
      v_may constant text := $may$
        p.tenant_id = $1 AND p.origin = 'discord' AND NOT p.hidden
        AND p.read_key IN (SELECT s.unit FROM {schema}._shown($1, $2) s)
        AND ($6 IS NULL OR p.read_key = $6)
        AND ($8 IS NULL OR p.at >= $8) AND ($9 IS NULL OR p.at < $9)
        AND EXISTS (SELECT 1 FROM {schema}.messages m
                     WHERE m.tenant_id = $1 AND m.part_id = p.id AND NOT m.deleted
                       AND NOT {schema}._shut(m.thread, $3)
                       AND ($7 IS NULL OR m.author = $7))
      $may$;
      v_vector name;
    BEGIN
      IF p_vector IS NULL THEN
        RETURN QUERY EXECUTE
          'SELECT p.id, ts_rank(p.tsv, q.tsq), p.at FROM {schema}.parts p,'
          ' (SELECT {schema}._any_word(''english'', $4) AS tsq) q'
          ' WHERE q.tsq IS NOT NULL AND p.tsv @@ q.tsq AND ' || v_may ||
          ' ORDER BY 2 DESC, p.at DESC, p.id LIMIT $10'
          USING p_tenant, p_rooms, p_threads, p_query, p_vector, p_room, p_author, p_since,
                p_until, p_limit;
        RETURN;
      END IF;
      SELECT n.nspname INTO v_vector FROM pg_extension e
        JOIN pg_namespace n ON n.oid = e.extnamespace WHERE e.extname = 'vector';
      IF v_vector IS NULL THEN
        RETURN;
      END IF;
      -- The index search goes on past windows the rule leaves out (pgvector 0.8 and later;
      -- an older one keeps its plain index search).
      BEGIN
        PERFORM set_config('hnsw.ef_search', '{depth}', true);
      EXCEPTION WHEN OTHERS THEN NULL;
      END;
      BEGIN
        PERFORM set_config('hnsw.iterative_scan', 'relaxed_order', true);
      EXCEPTION WHEN OTHERS THEN NULL;
      END;
      RETURN QUERY EXECUTE format(
        'SELECT x.id, x.score, x.at FROM (SELECT p.id, p.at, (1 - (p.embedding::%1$I.vector(%2$s)'
        ' OPERATOR(%1$I.<=>) $5::%1$I.vector(%2$s)))::real AS score FROM {schema}.parts p'
        ' WHERE p.embedding IS NOT NULL AND %3$s ORDER BY p.embedding::%1$I.vector(%2$s)'
        ' OPERATOR(%1$I.<=>) $5::%1$I.vector(%2$s) LIMIT $10) x'
        ' ORDER BY x.score DESC, x.id', v_vector, {dimensions}, v_may)
        USING p_tenant, p_rooms, p_threads, p_query, p_vector, p_room, p_author, p_since,
              p_until, p_limit;
    END $$
    """,
    """
    CREATE FUNCTION {schema}._hits(p_tenant uuid, p_rooms text[], p_threads text[],
                                   p_query text, p_room text, p_author text,
                                   p_since timestamptz, p_until timestamptz)
      RETURNS TABLE (id uuid, score real, at timestamptz)
      LANGUAGE sql STABLE SET search_path = pg_catalog AS $$
      SELECT a.id, a.score, a.at
        FROM {schema}._arm(p_tenant, p_rooms, p_threads, p_query, NULL, p_room, p_author,
                           p_since, p_until, NULL) a
    $$
    """,
    # Words and meaning, fused by rank: each window scores 1 / (k + its rank) in each way
    # that found it.
    """
    CREATE FUNCTION {schema}.search(p_tenant uuid, p_rooms text[], p_threads text[],
                                    p_query text, p_vector real[], p_room text, p_author text,
                                    p_since timestamptz, p_until timestamptz, p_limit integer)
      RETURNS TABLE (part_id uuid, rank integer)
      LANGUAGE plpgsql STABLE SECURITY DEFINER SET search_path = pg_catalog AS $$
    #variable_conflict use_column
    BEGIN
      PERFORM {schema}._scoped(p_tenant);
      IF p_vector IS NOT NULL AND coalesce(array_length(p_vector, 1), 0) <> {dimensions} THEN
        RAISE EXCEPTION 'search: a query vector has {dimensions} numbers';
      END IF;
      RETURN QUERY
        WITH ranks AS (
          SELECT w.id, row_number() OVER (ORDER BY w.score DESC, w.at DESC, w.id) AS r
            FROM {schema}._arm(p_tenant, p_rooms, p_threads, p_query, NULL, p_room, p_author,
                               p_since, p_until, {depth}) w
          UNION ALL
          SELECT n.id, row_number() OVER (ORDER BY n.score DESC, n.id)
            FROM {schema}._arm(p_tenant, p_rooms, p_threads, NULL, p_vector, p_room, p_author,
                               p_since, p_until, {depth}) n
           WHERE p_vector IS NOT NULL)
        SELECT f.id, (row_number() OVER (ORDER BY f.score DESC, f.best, f.id))::integer
          FROM (SELECT r.id, sum(1.0 / ({k} + r.r)) AS score, min(r.r) AS best
                  FROM ranks r GROUP BY r.id) f
         ORDER BY 2 LIMIT least(greatest(coalesce(p_limit, 10), 1), 50);
    END $$
    """,
    """
    CREATE FUNCTION {schema}.search(p_tenant uuid, p_rooms text[], p_threads text[],
                                    p_query text, p_room text, p_author text,
                                    p_since timestamptz, p_until timestamptz, p_limit integer)
      RETURNS TABLE (part_id uuid, rank integer)
      LANGUAGE plpgsql STABLE SECURITY DEFINER SET search_path = pg_catalog AS $$
    #variable_conflict use_column
    BEGIN
      RETURN QUERY SELECT * FROM {schema}.search(p_tenant, p_rooms, p_threads, p_query,
                                                 NULL::real[], p_room, p_author, p_since,
                                                 p_until, p_limit);
    END $$
    """,
    # The messages a place may see, of the windows `p_parts` (all when NULL), with the
    # listing's own filters, oldest first or newest first (`p_newest`), from past `p_after`,
    # at most `p_limit`. Each comes with the room deciding who reads it, the stamp a
    # confirmation is bound to, and whether the worker read it again within `p_within`.
    """
    CREATE FUNCTION {schema}._listed(p_tenant uuid, p_rooms text[], p_threads text[],
                                     p_parts uuid[], p_room text, p_thread text,
                                     p_authors text[], p_words text, p_since timestamptz,
                                     p_until timestamptz, p_within interval, p_after text,
                                     p_newest boolean, p_limit integer)
      RETURNS TABLE (part_id uuid, unit text, room text, id text, stamp bigint,
                     edited_at timestamptz, seen boolean)
      LANGUAGE sql STABLE SET search_path = pg_catalog AS $$
      SELECT m.part_id, m.unit, m.room, m.id, m.stamp, m.edited_at,
             {schema}._seen(p_tenant, m.room, m.id, p_within)
        FROM {schema}.messages m
        JOIN {schema}.parts p ON p.tenant_id = p_tenant AND p.id = m.part_id
       WHERE m.tenant_id = p_tenant
         AND (p_parts IS NULL OR m.part_id = ANY (p_parts))
         AND p.origin = 'discord' AND NOT p.hidden
         AND p.read_key IN (SELECT s.unit FROM {schema}._shown(p_tenant, p_rooms) s)
         AND NOT m.deleted AND NOT {schema}._shut(m.thread, p_threads)
         AND NOT {schema}._erased(p_tenant, 'discord::' || m.author)
         AND (p_room IS NULL OR m.unit = p_room)
         AND (p_thread IS NULL OR m.room = p_thread)
         AND (p_authors IS NULL OR m.author = ANY (p_authors))
         AND (p_words IS NULL
              OR m.tsv @@ (SELECT {schema}._any_word('simple', p_words)))
         AND (p_since IS NULL OR m.sent_at >= p_since)
         AND (p_until IS NULL OR m.sent_at < p_until)
         AND (p_after IS NULL OR CASE WHEN p_newest THEN m.id::numeric < p_after::numeric
                                      ELSE m.id::numeric > p_after::numeric END)
       ORDER BY CASE WHEN p_newest THEN -m.id::numeric ELSE m.id::numeric END
       LIMIT p_limit
    $$
    """,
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
      RETURN QUERY SELECT * FROM {schema}._listed(p_tenant, p_rooms, p_threads,
                                                  coalesce(p_parts, '{}'), NULL, NULL, NULL,
                                                  NULL, NULL, NULL, p_within, p_after, false,
                                                  p_limit);
    END $$
    """,
    """
    CREATE FUNCTION {schema}.listing(p_tenant uuid, p_rooms text[], p_threads text[],
                                     p_room text, p_thread text, p_authors text[], p_words text,
                                     p_since timestamptz, p_until timestamptz,
                                     p_within interval, p_after text, p_newest boolean,
                                     p_limit integer)
      RETURNS TABLE (part_id uuid, unit text, room text, id text, stamp bigint,
                     edited_at timestamptz, seen boolean)
      LANGUAGE plpgsql STABLE SECURITY DEFINER SET search_path = pg_catalog AS $$
    #variable_conflict use_column
    BEGIN
      PERFORM {schema}._scoped(p_tenant);
      RETURN QUERY SELECT * FROM {schema}._listed(p_tenant, p_rooms, p_threads, NULL, p_room,
                                                  p_thread, p_authors, p_words, p_since,
                                                  p_until, p_within, p_after,
                                                  coalesce(p_newest, false),
                                                  least(greatest(coalesce(p_limit, 50), 1), 201));
    END $$
    """,
    # Each of the rooms `p_rooms` (a place's own, and no other): `shown` (its copy shows
    # now), `copying` (first copy under way), `stale` (being brought up to date), `unreadable`
    # (Daimon can't read it now), `gone` or `not_copied`; as of when its last complete pass
    # started, and its first copied message's id.
    """
    CREATE FUNCTION {schema}.status(p_tenant uuid, p_rooms text[])
      RETURNS TABLE (unit text, state text, copied_at timestamptz, first_id text)
      LANGUAGE plpgsql STABLE SECURITY DEFINER SET search_path = pg_catalog AS $$
    #variable_conflict use_column
    BEGIN
      PERFORM {schema}._scoped(p_tenant);
      RETURN QUERY
        SELECT r.unit,
               CASE WHEN u.unit IS NULL THEN 'not_copied'
                    WHEN u.gone_at IS NOT NULL THEN 'gone'
                    WHEN u.no_access_since IS NOT NULL THEN 'unreadable'
                    WHEN r.unit IN (SELECT s.unit FROM {schema}._shown(p_tenant, p_rooms) s)
                      THEN 'shown'
                    WHEN NOT u.first_copy_done THEN 'copying'
                    ELSE 'stale' END,
               u.complete_at,
               (SELECT m.id FROM {schema}.messages m
                 WHERE m.tenant_id = p_tenant AND m.room = r.unit AND NOT m.deleted
                 ORDER BY m.id::numeric LIMIT 1)
          FROM (SELECT DISTINCT x AS unit FROM unnest(coalesce(p_rooms, '{}')) x) r
          LEFT JOIN {schema}.passes u
            ON u.tenant_id = p_tenant AND u.origin = 'discord' AND u.unit = r.unit
         ORDER BY r.unit;
    END $$
    """,
    # The one release, as the search's first migration made it, and `p_ids`: only these
    # messages (all of the windows' when NULL).
    """
    CREATE FUNCTION {schema}.release(p_tenant uuid, p_account uuid, p_place text, p_tool text,
                                     p_parts uuid[], p_rooms text[], p_threads text[],
                                     p_query text, p_within interval, p_checked text[],
                                     p_stamps bigint[], p_denied text[], p_after text,
                                     p_through text, p_ids text[])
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
           AND (p_ids IS NULL OR m.id = ANY (p_ids))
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
    BEGIN
      RETURN QUERY SELECT * FROM {schema}.release(p_tenant, p_account, p_place, p_tool,
                                                  p_parts, p_rooms, p_threads, p_query,
                                                  p_within, p_checked, p_stamps, p_denied,
                                                  p_after, p_through, NULL::text[]);
    END $$
    """,
    # Built windows with text and no vector yet, newest first, but for one whose text the
    # provider refused: what the worker sends for their vectors (the room's name, then the
    # text). The three meaning writes prove the source's meaning lock (`<origin>/meaning`),
    # not its copy lock, so copying goes on while the provider is waited for.
    """
    CREATE FUNCTION {schema}.unembedded(p_tenant uuid, p_origin text, p_limit integer)
      RETURNS TABLE (id uuid, version bigint, body text)
      LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog AS $$
    #variable_conflict use_column
    BEGIN
      PERFORM {schema}._guard(p_tenant, p_origin || '/meaning');
      RETURN QUERY
        SELECT p.id, p.version, concat_ws(E'\\n', nullif(p.title, ''), p.text)
          FROM {schema}.parts p
         WHERE p.tenant_id = p_tenant AND p.origin = p_origin AND p.embedding IS NULL
           AND p.text <> '' AND NOT p.hidden AND p.need <= p.version
           AND p.refused IS DISTINCT FROM p.version
         ORDER BY p.at DESC, p.id LIMIT p_limit;
    END $$
    """,
    # A window's vector lands only on the text it was computed from: the same version, not
    # changed or emptied since, and none yet.
    """
    CREATE FUNCTION {schema}.put_vector(p_tenant uuid, p_origin text, p_part uuid,
                                        p_version bigint, p_embedding real[])
      RETURNS boolean LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog AS $$
    BEGIN
      PERFORM {schema}._guard(p_tenant, p_origin || '/meaning');
      UPDATE {schema}.parts SET embedding = p_embedding
       WHERE tenant_id = p_tenant AND id = p_part AND origin = p_origin
         AND version = p_version AND need <= version AND NOT hidden
         AND embedding IS NULL AND text <> '';
      RETURN FOUND;
    END $$
    """,
    # The provider refused this text of the window on its own: it is not sent again until
    # the window is rebuilt with other text (a new version).
    """
    CREATE FUNCTION {schema}.refuse_vector(p_tenant uuid, p_origin text, p_part uuid,
                                           p_version bigint)
      RETURNS boolean LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog AS $$
    BEGIN
      PERFORM {schema}._guard(p_tenant, p_origin || '/meaning');
      UPDATE {schema}.parts SET refused = p_version
       WHERE tenant_id = p_tenant AND id = p_part AND origin = p_origin
         AND version = p_version AND embedding IS NULL;
      RETURN FOUND;
    END $$
    """,
)

_COLUMN = "ALTER TABLE {schema}.parts ADD COLUMN refused bigint"
"""The version of a window's text the provider refused, as the owner of `parts` adds it."""

_REPLACED = (
    "{schema}._hits(uuid,text[],text[],text,text,text,timestamptz,timestamptz)",
    "{schema}.search(uuid,text[],text[],text,text,text,timestamptz,timestamptz,integer)",
    "{schema}.candidates(uuid,uuid[],text[],text[],interval,text,integer)",
    "{schema}.release(uuid,uuid,text,text,uuid[],text[],text[],text,interval,text[],bigint[],"
    "text[],text,text)",
)
"""The search's first functions this one turns into calls of the new ones."""

_READS = (
    "{schema}.search(uuid,text[],text[],text,real[],text,text,timestamptz,timestamptz,integer)",
    "{schema}.listing(uuid,text[],text[],text,text,text[],text,timestamptz,timestamptz,"
    "interval,text,boolean,integer)",
    "{schema}.status(uuid,text[])",
    "{schema}.release(uuid,uuid,text,text,uuid[],text[],text[],text,interval,text[],bigint[],"
    "text[],text,text,text[])",
)

_CALLERS = (
    *((routine, "reader") for routine in _READS),
    ("{schema}.unembedded(uuid,text,integer)", "sync_writer"),
    ("{schema}.put_vector(uuid,text,uuid,bigint,real[])", "sync_writer"),
    ("{schema}.refuse_vector(uuid,text,uuid,bigint)", "sync_writer"),
)

_DROPS = (
    "{schema}.refuse_vector(uuid,text,uuid,bigint)",
    "{schema}.put_vector(uuid,text,uuid,bigint,real[])",
    "{schema}.unembedded(uuid,text,integer)",
    *_REPLACED,
    *reversed(_READS),
    "{schema}._listed(uuid,text[],text[],uuid[],text,text,text[],text,timestamptz,timestamptz,"
    "interval,text,boolean,integer)",
    "{schema}._arm(uuid,text[],text[],text,real[],text,text,timestamptz,timestamptz,integer)",
)


def statements(schema: str = SCHEMA) -> list[str]:
    """Every statement that adds the meaning search, the listing and the status to the
    store in `schema`, in order, once the functions they replace are gone."""
    callers = [
        f"INSERT INTO {{schema}}.callers (routine, login) VALUES ('{routine}', '{login}')"
        for routine, login in _CALLERS
    ]
    filled = {
        "{schema}": schema,
        "{dimensions}": str(DIMENSIONS),
        "{depth}": str(ARM_DEPTH),
        "{k}": str(FUSION_K),
    }
    out: list[str] = []
    for sql in (*_FUNCTIONS, *callers):
        for key, value in filled.items():
            sql = sql.replace(key, value)
        out.append(sql)
    return out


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


def _owner(schema: str) -> tuple[str, str, str]:
    """The owner of the store's tables, this login, and the role it has set."""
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
    return owner, me, role


def as_table_owner(schema: str, *sqls: str) -> None:
    """Run `sqls` as the owner of the store's tables, as dropping what was settled onto the
    owner role needs (the restricted migrating login holds it with SET, not INHERIT)."""
    owner, me, role = _owner(schema)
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


def build_index(schema: str = SCHEMA) -> bool:
    """Build the meaning index where pgvector is installed and the index is missing, or was
    left invalid by a build that failed; True when it built one.

    CREATE INDEX CONCURRENTLY, outside the migration's transaction and as the owner of
    `parts`: the copy worker's writes and searches go on while it builds. The safe `settle`
    never builds it, so this is the one place it is built."""
    bind = op.get_bind()
    vector = bind.scalar(sa.text(_VECTOR))
    if vector is None:
        return False
    index = f"{schema}.parts_near"
    valid = bind.scalar(
        sa.text("SELECT i.indisvalid FROM pg_index i WHERE i.indexrelid = to_regclass(:n)"),
        {"n": index},
    )
    if valid:
        return False
    owner, me, role = _owner(schema)
    with op.get_context().autocommit_block():
        if owner != me:
            op.execute(f"SET ROLE {_quoted(owner)}")
        try:
            if valid is False:
                op.execute(f"DROP INDEX CONCURRENTLY {index}")
            op.execute(
                f"CREATE INDEX CONCURRENTLY parts_near ON {schema}.parts USING hnsw "
                f"((embedding::{_quoted(vector)}.vector({DIMENSIONS})) "
                f"{_quoted(vector)}.vector_cosine_ops)"
            )
        finally:
            if owner != me:
                op.execute("SET ROLE NONE" if role == "none" else f"SET ROLE {_quoted(role)}")
    return True


_STEP_7 = "  -- 7. The meaning index, built by the owner of `parts` (the role set just above).\n"
_STEP_7_END = "  PERFORM pg_catalog.set_config('role', v_role, true);\n  RETURN v_missing;\n"
_SAFE_STEP_7 = """\
  -- 7. The meaning index is never built here: a plain build takes a lock that holds back
  --    every write to `parts` until it ends, and nothing stops a write landing between a
  --    look at the table and the build. Where it is missing, or was left invalid by a build
  --    that failed, the statements that build it concurrently are reported instead, for the
  --    owner of `parts` (the migration's `build_index` runs them).
  IF v_vector IS NULL THEN
    v_missing := v_missing || 'no pgvector: search by meaning is off'::text;
  ELSIF NOT coalesce((SELECT i.indisvalid FROM pg_catalog.pg_index i
                       WHERE i.indexrelid = pg_catalog.to_regclass(
                               pg_catalog.format('%I.parts_near', v_schema))), false) THEN
    v_missing := v_missing || pg_catalog.format(
      'no meaning index: search by meaning reads every window until the owner of %I.parts '
      'runs: DROP INDEX CONCURRENTLY IF EXISTS %I.parts_near; '
      'CREATE INDEX CONCURRENTLY parts_near ON %I.parts USING hnsw '
      '((embedding::%I.vector(%s)) %I.vector_cosine_ops)',
      v_schema, v_schema, v_schema, v_vector, {dimensions}, v_vector);
  END IF;
"""

_PUT_MESSAGE_PARTS = """\
        UPDATE {schema}.parts
           SET need = greatest(need, p_stamp),
               hidden = hidden OR p_deleted OR v_old.text IS DISTINCT FROM v_text
                        OR v_old.attachments IS DISTINCT FROM v_files
         WHERE tenant_id = p_tenant AND id = v_old.part_id;
"""
_PUT_MESSAGE_EMPTIES = """\
        UPDATE {schema}.parts SET need = greatest(need, p_stamp)
         WHERE tenant_id = p_tenant AND id = v_old.part_id;
        -- A deletion or an edit takes the window's text and vector with it, now; the
        -- rebuilt window waits for a vector of its new text.
        IF p_deleted OR v_old.text IS DISTINCT FROM v_text
           OR v_old.attachments IS DISTINCT FROM v_files THEN
          PERFORM {schema}._empty_parts(p_tenant, ARRAY[v_old.part_id], p_stamp);
        END IF;
"""


def _module(pattern: str) -> ModuleType:
    """An earlier store migration, whose functions this one replaces or puts back."""
    (path,) = Path(__file__).parent.glob(pattern)
    spec = importlib.util.spec_from_file_location(f"history_{path.stem}", path)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _filled(sql: str, schema: str) -> str:
    sql = sql.replace("{schema}", schema).replace("{dimensions}", str(DIMENSIONS))
    return sql.replace("CREATE FUNCTION", "CREATE OR REPLACE FUNCTION", 1)


def _settles(schema: str, *, safe: bool) -> str:
    """The store's `settle`: as first made, or (`safe`) never building the meaning index and
    reporting the concurrent build instead, so no `settle()` holds back writes."""
    first = _module("*_history_store.py")._SETTLE  # pyright: ignore[reportPrivateUsage]
    start, end = first.index(_STEP_7), first.index(_STEP_7_END)
    body = first[:start] + _SAFE_STEP_7 + first[end:] if safe else first
    return _filled(body, schema)


def _put_message(schema: str, *, empties: bool) -> str:
    """The chat copy's `put_message`: as first made, or (`empties`) emptying the window's
    text and vector in the transaction that deletes or edits one of its messages."""
    copy = _module("*_history_chat_copy.py")._FUNCTIONS  # pyright: ignore[reportPrivateUsage]
    (first,) = (sql for sql in copy if "FUNCTION {schema}.put_message(" in sql)
    assert _PUT_MESSAGE_PARTS in first, "the chat copy's put_message is not as expected"
    return _filled(
        first.replace(_PUT_MESSAGE_PARTS, _PUT_MESSAGE_EMPTIES) if empties else first, schema
    )


_ADD_EXTENSION = """
DO $$
BEGIN
  IF NOT EXISTS (SELECT 1 FROM pg_catalog.pg_extension WHERE extname = 'vector')
     AND EXISTS (SELECT 1 FROM pg_catalog.pg_available_extensions WHERE name = 'vector') THEN
    BEGIN
      CREATE EXTENSION IF NOT EXISTS vector SCHEMA public;
    EXCEPTION WHEN insufficient_privilege THEN NULL;
    END;
  END IF;
END $$
"""


def add_extension() -> None:
    """pgvector, where the server offers it and this login may add it, as `settle` adds it:
    before `build_index`, so an index wanted on a filled table is built concurrently."""
    op.execute(_ADD_EXTENSION)


def install(schema: str = SCHEMA, roles: Roles = ROLES) -> list[str]:
    """Make `settle` leave the meaning index to `build_index`, empty a window with its
    message, replace the search's first functions, add the new ones, then settle."""
    op.execute(_settles(schema, safe=True))
    as_table_owner(
        schema,
        _COLUMN.replace("{schema}", schema),
        _put_message(schema, empties=True),
        *(f"DROP FUNCTION {r.replace('{schema}', schema)}" for r in _REPLACED),
    )
    for sql in statements(schema):
        op.execute(sql)
    return settle(schema, roles)


def uninstall(schema: str = SCHEMA, roles: Roles = ROLES) -> None:
    """Drop what this added and put the replaced functions back as they were."""
    for routine, _ in _CALLERS:
        op.execute(
            f"DELETE FROM {schema}.callers WHERE routine = '{routine.replace('{schema}', schema)}'"
        )
    as_table_owner(
        schema,
        *(f"DROP FUNCTION {target.replace('{schema}', schema)}" for target in _DROPS),
        _put_message(schema, empties=False),
        f"ALTER TABLE {schema}.parts DROP COLUMN refused",
    )
    heads = tuple(f"CREATE FUNCTION {r.split('(')[0]}(" for r in _REPLACED)
    first = _module("*_history_search.py")
    for sql in first._FUNCTIONS:  # pyright: ignore[reportPrivateUsage]
        if sql.strip().startswith(heads):
            op.execute(sql.replace("{schema}", schema))
    settle(schema, roles)
    # Last, after the settle above, which builds no index.
    op.execute(_settles(schema, safe=False))


def upgrade() -> None:
    # The safe `settle` first, so no step below, nor a retry after a failure in one, can
    # leave the first one in place; `build_index`'s autocommit block commits it.
    op.execute(_settles(SCHEMA, safe=True))
    add_extension()
    build_index()
    install()


def downgrade() -> None:
    uninstall()
