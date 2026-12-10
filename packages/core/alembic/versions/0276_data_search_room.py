"""data_search_room: a search by words can keep to one room and its threads, or one thread.

`data.chunk_search_v` gains `room_key`, the room each chunk's day was said in (its record's
`payload->>'room'`, as `data.records_v` shows it), as its last column. The view is replaced in
place as its owner, the view owner, so its grants stay.

`data.search_words(q, lim, since, until, room)` is the search with a room: as the search
without one (`data_search_barrier`), and with `room` it matches, ranks and limits only the days
of that room (its key exactly) and of its threads (a key that continues with `/`), or, when
it names a thread by its own id, of that thread (a key of the same platform and workspace that
ends with `/` and the id), beside the period, inside the protected relation. A null `room`
keeps to no room. It runs with its caller's rights, without JIT, and only the read role may run
it. The search without a room keeps its signature and body for the previous release.

It adds a column at the end of a view and a function, and changes nothing the previous
release uses. It is still a contract change: replacing the view as its owner takes the owner's
role, and CREATE on the schema for that role, for the length of the statement, which the expand
list does not hold.

The downgrade drops the new search and puts the view back as `data_scrub` left it, with its
grant and its owner.

Role names take the optional prefix of `data_store` (`alembic -x role_prefix=<p>`).

downgrade: safe
schema: contract
"""

from __future__ import annotations

import re

import sqlalchemy as sa
from alembic import context, op

revision: str = "0276_data_search_room"
down_revision: str | None = "0275_first_copy_notice"
branch_labels: str | None = None
depends_on: str | None = None

#: Why each search runs with `jit = off`, as migration `data_search_barrier` says on its own.
WHY = (
    "jit = off: the planner overestimates the chunks joined to their records through the "
    "reading policies, so a few thousand days price this search past jit_above_cost and every "
    "call would pay to compile it."
)
_CHUNK_SEARCH_V = """CREATE OR REPLACE VIEW data.chunk_search_v WITH (security_barrier) AS
  SELECT c.id AS chunk_id, c.record_id, c.ord, c.text, c.tsv, c.word_handling, r.title,
         c.occurred_at, r.revision, r.payload->>'room' AS room_key
    FROM data.chunks c JOIN data.records_v r ON r.id = c.record_id"""
#: The view as `data_scrub` left it, which the downgrade puts back.
_CHUNK_SEARCH_V_BEFORE = """CREATE VIEW data.chunk_search_v WITH (security_barrier) AS
  SELECT c.id AS chunk_id, c.record_id, c.ord, c.text, c.tsv, c.word_handling, r.title,
         c.occurred_at, r.revision
    FROM data.chunks c JOIN data.records_v r ON r.id = c.record_id"""
SEARCH_WORDS = "data.search_words(text, integer, timestamptz, timestamptz, text)"
_SEARCH_WORDS = """CREATE FUNCTION data.search_words(q text, lim integer,
    since timestamptz, until timestamptz, room text)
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
  -- A thread's key is its room's, then `/` and the thread's id: the room's threads continue
  -- its key, and a thread named by its own id (`<platform>:<workspace>:<id>`) is the one key
  -- of that platform and workspace that ends with `/` and that id. The slash is part of each
  -- match, so no id matches as the start or the end of another.
  threads text := room || '/';
  home text := regexp_replace(room, '[^:]*$', '');
  thread text := '/' || split_part(room, ':', 3);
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
       AND (room IS NULL OR w.room_key = room OR starts_with(w.room_key, threads)
            OR (starts_with(w.room_key, home) AND right(w.room_key, length(thread)) = thread))
       AND w.tsv @@ CASE w.word_handling WHEN 'plain' THEN plain ELSE stemmed END
     ORDER BY w.record_id, score DESC, w.ord, w.chunk_id) h
  ORDER BY h.score DESC, h.title, h.record_id
  LIMIT lim;
END $search$"""


def _prefix() -> str:
    prefix = context.get_x_argument(as_dictionary=True).get("role_prefix", "")
    if prefix and not re.fullmatch(r"[a-z][a-z0-9_]{0,24}", prefix):
        raise RuntimeError("role_prefix is lower-case letters, digits and underscores")
    return prefix


def _as_view_owner(p: str, statements: tuple[str, ...]) -> None:
    """Run ``statements`` as the views' owner, as `data_scrub` does: replacing a view needs its
    owner, and its grants stay with it. The owner holds CREATE on the schema only while they
    run, and the login holds the owner's role only while they run where it was taken back."""
    view_owner = f"{p}daimon_data_view_owner"
    has_set = sa.text("SELECT pg_has_role(current_user, :r, 'SET')")
    lent = not op.get_bind().execute(has_set, {"r": view_owner}).scalar()
    if lent:
        op.execute(
            f"GRANT {view_owner} TO CURRENT_USER WITH INHERIT FALSE, SET TRUE "
            "GRANTED BY CURRENT_USER"
        )
    op.execute(f"GRANT CREATE ON SCHEMA data TO {view_owner}")
    op.execute(f"SET LOCAL ROLE {view_owner}")
    for statement in statements:
        op.execute(statement)
    op.execute("RESET ROLE")
    op.execute(f"REVOKE CREATE ON SCHEMA data FROM {view_owner}")
    if lent:
        op.execute(f"REVOKE {view_owner} FROM CURRENT_USER GRANTED BY CURRENT_USER")


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    p = _prefix()
    _as_view_owner(p, (_CHUNK_SEARCH_V,))
    op.execute(_SEARCH_WORDS)
    op.execute(f"COMMENT ON FUNCTION {SEARCH_WORDS} IS '{WHY}'")
    op.execute(f"REVOKE ALL ON FUNCTION {SEARCH_WORDS} FROM PUBLIC")
    op.execute(f"GRANT EXECUTE ON FUNCTION {SEARCH_WORDS} TO {p}daimon_data_read")


def downgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    p = _prefix()
    op.execute(f"DROP FUNCTION {SEARCH_WORDS}")
    # The login owns the schema, so it may drop the view; the owner makes it again.
    op.execute("DROP VIEW data.chunk_search_v")
    restore = f"GRANT SELECT ON data.chunk_search_v TO {p}daimon_data_read"
    _as_view_owner(p, (_CHUNK_SEARCH_V_BEFORE, restore))
