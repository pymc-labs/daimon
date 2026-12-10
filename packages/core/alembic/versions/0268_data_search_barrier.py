"""data_search_barrier: search by words through one protected relation, with a period.

`data.chunk_search_v` is the one relation a search reads: each chunk joined to its record
through `data.records_v`, a security-barrier view owned by the view owner, so the chunks and
records policies (workspace, access expression, publication, room readiness and the marks
on a day) hide a row before any step that depends on the query's words runs on it. Nothing
over `tsvector` or `tsquery` is leakproof, so the planner cannot move the match, the rank or
the sort below those conditions; no word index sits in front of the view.

A chunk stores its words as `tsv`, a generated column, built by the chunk's own word
handling: `stemmed` (English stems, no stop words: `data.english_nostop`, the default) or
`plain` (`simple`). A source names the handling its new chunks take (`word_handling`) and
the generation of the last command that set it (`word_handling_gen`). Adding `tsv` rewrites
`data.chunks`.

`data.search_words(q, lim, since, until)` runs with its caller's rights and reads only the
view: each chunk is matched and ranked by the handling it carries, a day's best chunk stands
for it, and the days come by score, then title, then id. `since` and `until` bound the day's
time (`since` included, `until` not). It refuses, with SQLSTATE `DA004` and no detail, a
null query, one over 500 characters, a limit outside 0 to 100, or `since` not before
`until`. Each record's `revision` is null: there is none yet.

`data.search_text(q, lim)`, which the previous release calls, keeps its name and result and
answers from `search_words`. The search by meaning is the migrate step's
(`daimon.data.store.search_setup`): it changes `data.search_vectors` to answer nothing and
takes the reader's grant on `data.chunk_vectors_v` away, so no reader compares a vector
outside the view.

It is a contract change: it replaces a function the previous release runs, and text search
objects and a stored generated column are not on the expand list. The downgrade drops what
it adds and puts back the earlier `search_text`, with `jit = off` and its comment. It leaves
`search_vectors` as the migrate step left it: the next migrate run of the older release
remakes its earlier body and the grant.

Role names take the optional prefix of `data_store` (`alembic -x role_prefix=<p>`).

downgrade: destructive
schema: contract
"""

from __future__ import annotations

import re

from alembic import context, op

revision: str = "0268_data_search_barrier"
down_revision: str | None = "0267_directory_fence"
branch_labels: str | None = None
depends_on: str | None = None

#: Why each search runs with `jit = off`, as migration `search_jit_off` says on the first.
WHY = (
    "jit = off: the planner overestimates the chunks joined to their records through the "
    "reading policies, so a few thousand days price this search past jit_above_cost and every "
    "call would pay to compile it."
)
#: A word handling's column, on a source (the handling its new chunks take) and on a chunk.
HANDLING = (
    "word_handling text NOT NULL DEFAULT 'stemmed' CHECK (word_handling IN ('stemmed', 'plain'))"
)
#: The words a chunk's handling stores: the one expression `tsv` is generated from.
WORDS = (
    "to_tsvector(CASE word_handling WHEN 'plain' THEN 'pg_catalog.simple'::regconfig "
    "ELSE 'data.english_nostop'::regconfig END, text)"
)
_TOKENS = (
    "asciiword, word, numword, asciihword, hword, numhword, hword_asciipart, hword_part, "
    "hword_numpart"
)
_WORD_HANDLING = (
    f"ALTER TABLE data.sources ADD COLUMN {HANDLING}",
    "ALTER TABLE data.sources ADD COLUMN word_handling_gen bigint NOT NULL DEFAULT 0",
    f"ALTER TABLE data.chunks ADD COLUMN {HANDLING}",
    "CREATE TEXT SEARCH DICTIONARY data.english_stem_nostop "
    "(TEMPLATE = snowball, Language = english)",
    "CREATE TEXT SEARCH CONFIGURATION data.english_nostop (COPY = pg_catalog.simple)",
    f"ALTER TEXT SEARCH CONFIGURATION data.english_nostop ALTER MAPPING FOR {_TOKENS} "
    "WITH data.english_stem_nostop",
    f"ALTER TABLE data.chunks ADD COLUMN tsv tsvector GENERATED ALWAYS AS ({WORDS}) STORED",
)
_VIEW = """CREATE VIEW data.chunk_search_v WITH (security_barrier) AS
  SELECT c.id AS chunk_id, c.record_id, c.ord, c.text, c.tsv, c.word_handling, r.title,
         c.occurred_at, CAST(NULL AS bigint) AS revision
    FROM data.chunks c JOIN data.records_v r ON r.id = c.record_id"""
SEARCH_WORDS = "data.search_words(text, integer, timestamptz, timestamptz)"
_SEARCH_WORDS = """CREATE FUNCTION data.search_words(q text, lim integer,
    since timestamptz DEFAULT NULL, until timestamptz DEFAULT NULL)
RETURNS TABLE (record_id uuid, title text, chunk_text text, score real, revision bigint)
LANGUAGE plpgsql STABLE SET search_path = pg_catalog, pg_temp SET jit = off AS $search$
#variable_conflict use_column
DECLARE
  plain tsquery;
  stemmed tsquery;
  -- The period as plain values: a bound written as an expression of the arguments stays
  -- above the barrier, where it cuts only after every readable chunk has been matched.
  lo timestamptz := coalesce(since, '-infinity');
  hi timestamptz := coalesce(until, 'infinity');
BEGIN
  IF q IS NULL OR length(q) > 500 OR lim IS NULL OR lim < 0 OR lim > 100 OR since >= until THEN
    RAISE EXCEPTION 'search request refused' USING ERRCODE = 'DA004';
  END IF;
  plain := websearch_to_tsquery('pg_catalog.simple', q);
  stemmed := websearch_to_tsquery('data.english_nostop', q);
  IF numnode(plain) = 0 AND numnode(stemmed) = 0 THEN
    RETURN;
  END IF;
  RETURN QUERY
  SELECT h.record_id, h.title, h.text, h.score, h.revision FROM (
    SELECT DISTINCT ON (w.record_id) w.record_id, w.title, w.text, w.revision,
           ts_rank(w.tsv, CASE w.word_handling WHEN 'plain' THEN plain ELSE stemmed END) AS score
      FROM data.chunk_search_v w
     WHERE w.occurred_at >= lo AND w.occurred_at < hi
       AND w.tsv @@ CASE w.word_handling WHEN 'plain' THEN plain ELSE stemmed END
     ORDER BY w.record_id, score DESC, w.ord, w.chunk_id) h
  ORDER BY h.score DESC, h.title, h.record_id
  LIMIT lim;
END $search$"""
SEARCH_TEXT = "data.search_text(text, integer)"
_SEARCH_TEXT = """CREATE OR REPLACE FUNCTION data.search_text(q text, lim integer)
RETURNS TABLE (record_id uuid, title text, chunk_text text, score real)
LANGUAGE sql STABLE SET search_path = pg_catalog, pg_temp SET jit = off AS $search$
  SELECT record_id, title, chunk_text, score FROM data.search_words(q, lim)
$search$"""
#: `search_text` as migration `data_search` made it, which the downgrade puts back.
_SEARCH_TEXT_BEFORE = """CREATE OR REPLACE FUNCTION data.search_text(q text, lim integer)
RETURNS TABLE (record_id uuid, title text, chunk_text text, score real)
LANGUAGE sql STABLE SET search_path = pg_catalog, pg_temp SET jit = off AS $search$
  SELECT h.record_id, h.title, h.chunk_text, h.score FROM (
    SELECT DISTINCT ON (r.id) r.id AS record_id, r.title, c.text AS chunk_text,
           ts_rank(to_tsvector('simple', c.text), query.q) AS score, c.ord
      FROM data.chunks_v c
      JOIN data.records_v r ON r.id = c.record_id,
      LATERAL (SELECT websearch_to_tsquery('simple', search_text.q) AS q) query
     WHERE to_tsvector('simple', c.text) @@ query.q
     ORDER BY r.id, score DESC, c.ord) h
  ORDER BY h.score DESC, h.title, h.record_id
  LIMIT greatest(lim, 0)
$search$"""


def _prefix() -> str:
    prefix = context.get_x_argument(as_dictionary=True).get("role_prefix", "")
    if prefix and not re.fullmatch(r"[a-z][a-z0-9_]{0,24}", prefix):
        raise RuntimeError("role_prefix is lower-case letters, digits and underscores")
    return prefix


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    p = _prefix()
    read, view_owner = f"{p}daimon_data_read", f"{p}daimon_data_view_owner"
    for statement in _WORD_HANDLING:
        op.execute(statement)
    op.execute(_VIEW)
    # Granted while the login owns it; the view owner keeps the grant.
    op.execute(f"GRANT SELECT ON data.chunk_search_v TO {read}")
    op.execute(f"GRANT CREATE ON SCHEMA data TO {view_owner}")
    op.execute(f"ALTER VIEW data.chunk_search_v OWNER TO {view_owner}")
    op.execute(f"REVOKE CREATE ON SCHEMA data FROM {view_owner}")
    op.execute(_SEARCH_WORDS)
    op.execute(f"COMMENT ON FUNCTION {SEARCH_WORDS} IS '{WHY}'")
    op.execute(f"REVOKE ALL ON FUNCTION {SEARCH_WORDS} FROM PUBLIC")
    op.execute(f"GRANT EXECUTE ON FUNCTION {SEARCH_WORDS} TO {read}")
    op.execute(_SEARCH_TEXT)


def downgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.execute(_SEARCH_TEXT_BEFORE)
    op.execute(f"DROP FUNCTION {SEARCH_WORDS}")
    op.execute("DROP VIEW data.chunk_search_v")
    op.execute("ALTER TABLE data.chunks DROP COLUMN tsv")
    op.execute("ALTER TABLE data.chunks DROP COLUMN word_handling")
    op.execute("ALTER TABLE data.sources DROP COLUMN word_handling_gen")
    op.execute("ALTER TABLE data.sources DROP COLUMN word_handling")
    op.execute("DROP TEXT SEARCH CONFIGURATION data.english_nostop")
    op.execute("DROP TEXT SEARCH DICTIONARY data.english_stem_nostop")
