"""data_search: the data store's search by words.

`data.search_text(q, lim)` ranks the stored chunks by their words: `websearch_to_tsquery`
against each chunk's `to_tsvector`, in the `simple` configuration, scored by `ts_rank`. A
day's best chunk stands for it (a tie goes to the earlier chunk), and the days come by score,
then title, then id, up to `lim`. It runs with its caller's rights, never as its definer, and
reads only `data.chunks_v` and `data.records_v`, by schema, on a search path of `pg_catalog`
then `pg_temp`. So the read context and the row policy that guard those views guard a search
before it ranks and before it limits: a day the reader may not read is never ranked. EXECUTE
goes to the read role alone.

The search by meaning is no migration's: a migration head plus the installed extensions
decide the schema. Where pgvector is installed, the step Alembic's environment runs after
every online run adds it, as the migration login (`daimon.data.store.install_optional`). The
downgrade drops what that step added too, with its embeddings.

Role names take the optional prefix of `data_store` (`alembic -x role_prefix=<p>`).

downgrade: destructive
schema: expand
"""

from __future__ import annotations

import re

from alembic import context, op

revision: str = "0256_data_search"
down_revision: str | None = "0255_turn_origin_started_by"
branch_labels: str | None = None
depends_on: str | None = None

_SEARCH_TEXT = """CREATE FUNCTION data.search_text(q text, lim integer)
RETURNS TABLE (record_id uuid, title text, chunk_text text, score real)
LANGUAGE sql STABLE SET search_path = pg_catalog, pg_temp AS $search$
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
    read = f"{_prefix()}daimon_data_read"
    op.execute(_SEARCH_TEXT)
    op.execute("REVOKE ALL ON FUNCTION data.search_text(text, integer) FROM PUBLIC")
    op.execute(f"GRANT EXECUTE ON FUNCTION data.search_text(text, integer) TO {read}")


def downgrade() -> None:
    """Drops the search by words, and the search by meaning if the migrate step added it: its
    function, and the embedding column with the view of it (the schema's owner may drop the
    view, which belongs to the view owner)."""
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.execute("DROP FUNCTION IF EXISTS data.search_vectors(text, integer)")
    op.execute("DROP VIEW IF EXISTS data.chunk_vectors_v")
    op.execute("ALTER TABLE data.chunks DROP COLUMN IF EXISTS embedding")
    op.execute("DROP FUNCTION data.search_text(text, integer)")
