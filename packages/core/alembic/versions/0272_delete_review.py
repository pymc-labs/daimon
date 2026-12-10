"""delete_review: a day the copy no longer finds is hidden and held for review, never deleted at
once; a refused bot credential is one durable stop.

- `data.day_marks` takes a `review` mark: the copy's own hold on a stored day that Discord no
  longer shows. The reading policy hides it, as it hides every kind but an edit (and a whole-room
  edit not refused). The copy reads it as neither a change to read nor a kind it does not know.
- `data.review_candidates`: each held day, by record, with the change number it was held at
  (`stage`) and why. A day found again goes from it; a day removed goes with its record.
- `data.review_approvals`: an operator's approval of one candidate at one staging number, and
  the lease number of the run that read the day again and found it still gone
  (`confirmed_in`): only that run may remove it. An approval goes with its candidate, so it
  never covers a day held again later.
- `data.source_work.high_water`: the baseline the delete limit is measured from: raised to the
  stored count when a day is held, lowered only by what an approval removed.
- `data.credential_state`: one row per bot credential, keyed by a fingerprint that cannot be
  turned back into it: when Discord refused it (401), and the stored back-off of the bot's own-id
  request, which has no rate budget. It holds no workspace: one credential serves every source.
- Three rules, each written once here, for `due_sources`, the copy and its status alike:
  `data.paused` (a mark Discord refused `PAUSE` times in a row waits for an operator) and
  `data.room_paused` (so does every other read of its room); `data.held_days` (a held day is
  a candidate with its `review` mark, approved or not, and marked when another mark names
  its day or its whole room); `data.deletable_days` (what the run holding a lease may
  remove: the approved days it read again and found gone, and the days no approval names
  when removing all of those keeps the copy within `data.within_limit`, `data.review_limit`
  of its baseline; a marked day never).
- `data.due_sources` keeps every condition of `fair_order` and changes two: a source with an
  approved held day, not marked, has work while that day's `review` mark may be tried, and a
  paused room's work (its marks, its listing, its found threads, its approved days) is no
  longer work until an operator lets it be tried again. A `review` mark alone wakes nothing.

The per-source tables are deleted with their source, have row security on and forced with the
write group's rule for the workspace the transaction names, and the definer reads both for
`due_sources`. The rules' functions run with their caller's rights, the write group's and the
definer's. `credential_state` has no row rule and only the write group reads and writes it.
Every new table refuses TRUNCATE. No reader is granted anything.

It is a contract change: it widens the CHECK on `day_marks`, which the previous release writes,
and replaces `due_sources`, which it runs. The previous release's worker idles on this head
(`data.schema_head()`); its reader of marks counts a `review` mark as a kind it cannot settle.
The downgrade deletes every `review` mark, puts back the CHECK and `fair_order`'s
`due_sources`, and drops the rest with its rows and the rules' functions: held days show again
until the copy reads them.

Role names take the optional prefix of `data_store` (`alembic -x role_prefix=<p>`).

downgrade: destructive
schema: contract
"""

from __future__ import annotations

import importlib.util
import re
from pathlib import Path

from alembic import context, op

revision: str = "0272_delete_review"
down_revision: str | None = "0271_data_scrub"
branch_labels: str | None = None
depends_on: str | None = None

#: The kinds of mark the store takes: `copy_work`'s, which the copy settles, and `review`, the
#: copy's hold on a day it no longer finds (`daimon.data.copy.publication.HELD_KINDS`).
MARK_KINDS = "('edit', 'delete', 'thread_gone', 'room_edit', 'room_delete', 'review')"
#: The tables this migration creates, in the order they are made.
TABLES = ("review_candidates", "review_approvals", "credential_state")
#: The tables that hold rows of one source.
SOURCE_TABLES = ("review_candidates", "review_approvals")
#: Refusals in a row after which a mark waits for an operator (`data.paused`).
PAUSE = 12
#: The day of a whole-room or whole-thread mark (`daimon.core.directory.NO_DAY`).
_NO_DAY = "DATE '1970-01-01'"
#: Why a day is held (`daimon.data.copy.review.StageWhy`).
_WHY = "('between', 'after_last', 'empty_day', 'room_gone')"

_SOURCE_FK = (
    "FOREIGN KEY (source_id, tenant_id) REFERENCES data.sources (id, tenant_id)\n"
    "    ON UPDATE RESTRICT ON DELETE CASCADE"
)

_KIND_CHECK = "ALTER TABLE data.day_marks {} CONSTRAINT day_marks_kind_check"

_TABLES: tuple[str, ...] = (
    "ALTER TABLE data.source_work "
    "ADD COLUMN high_water integer NOT NULL DEFAULT 0 CHECK (high_water >= 0)",
    f"""CREATE TABLE data.review_candidates (
  source_id uuid NOT NULL,
  tenant_id uuid NOT NULL,
  record_id uuid NOT NULL REFERENCES data.records (id) ON DELETE CASCADE,
  channel_id text NOT NULL,
  day date NOT NULL,
  stage bigint NOT NULL DEFAULT nextval('data.change_seq'),
  why text NOT NULL CHECK (why IN {_WHY}),
  staged_at timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (source_id, record_id),
  {_SOURCE_FK})""",
    f"""CREATE TABLE data.review_approvals (
  source_id uuid NOT NULL,
  tenant_id uuid NOT NULL,
  record_id uuid NOT NULL,
  stage bigint NOT NULL,
  approved_by text NOT NULL,
  approved_at timestamptz NOT NULL DEFAULT now(),
  confirmed_in bigint,
  PRIMARY KEY (source_id, record_id, stage),
  FOREIGN KEY (source_id, record_id) REFERENCES data.review_candidates (source_id, record_id)
    ON DELETE CASCADE,
  {_SOURCE_FK})""",
    """CREATE TABLE data.credential_state (
  fingerprint text PRIMARY KEY CHECK (fingerprint ~ '^[0-9a-f]{16}$'),
  stopped_at timestamptz,
  stop_status smallint,
  bootstrap_failures integer NOT NULL DEFAULT 0 CHECK (bootstrap_failures >= 0),
  next_try timestamptz,
  cleared_at timestamptz,
  updated_at timestamptz NOT NULL DEFAULT now())""",
)

#: The rules, each one text, by signature: the copy, its status and `due_sources` call them.
#: The first three have no settings, so the planner inlines them, and name all they call.
RULES: tuple[tuple[str, str], ...] = (
    (
        "data.paused(integer)",
        f"""CREATE FUNCTION data.paused(_refusals integer) RETURNS boolean
  LANGUAGE sql IMMUTABLE PARALLEL SAFE AS $$ SELECT _refusals >= {PAUSE} $$""",
    ),
    (
        "data.review_limit(bigint)",
        """CREATE FUNCTION data.review_limit(_baseline bigint) RETURNS bigint
  LANGUAGE sql IMMUTABLE PARALLEL SAFE AS $$
  SELECT least(greatest(200, CAST(ceil(_baseline * 0.10) AS bigint)), _baseline / 2) $$""",
    ),
    (
        "data.within_limit(bigint, bigint, bigint)",
        """CREATE FUNCTION data.within_limit(_stored bigint, _held bigint, _baseline bigint)
  RETURNS boolean LANGUAGE sql IMMUTABLE PARALLEL SAFE AS $$
  SELECT _stored - _held >= greatest(_baseline, _stored)
                            - data.review_limit(greatest(_baseline, _stored)) $$""",
    ),
    (
        "data.room_paused(uuid, text)",
        """CREATE FUNCTION data.room_paused(_source uuid, _channel text) RETURNS boolean
  LANGUAGE sql STABLE SET search_path = pg_catalog, pg_temp AS $$
  SELECT EXISTS (SELECT 1 FROM data.day_marks x WHERE x.source_id = _source
                  AND x.channel_id = _channel AND data.paused(x.refusals)) $$""",
    ),
    (
        "data.held_days(uuid)",
        f"""CREATE FUNCTION data.held_days(_source uuid)
  RETURNS TABLE (record_id uuid, channel_id text, day date, stage bigint, why text,
                 approved boolean, confirmed_in bigint, marked boolean, refusals integer,
                 refused_at timestamptz)
  LANGUAGE sql STABLE SET search_path = pg_catalog, pg_temp AS $$
  SELECT c.record_id, c.channel_id, c.day, c.stage, c.why, a.record_id IS NOT NULL,
         a.confirmed_in,
         EXISTS (SELECT 1 FROM data.day_marks n WHERE n.source_id = c.source_id
                  AND n.channel_id = c.channel_id AND n.kind <> 'review'
                  AND n.day IN (c.day, {_NO_DAY})),
         m.refusals, m.refused_at
    FROM data.review_candidates c
    JOIN data.day_marks m ON m.source_id = c.source_id AND m.channel_id = c.channel_id
     AND m.day = c.day AND m.kind = 'review'
    LEFT JOIN data.review_approvals a ON a.source_id = c.source_id
     AND a.record_id = c.record_id AND a.stage = c.stage
   WHERE c.source_id = _source $$""",
    ),
    (
        "data.deletable_days(uuid, bigint)",
        """CREATE FUNCTION data.deletable_days(_source uuid, _lease bigint)
  RETURNS TABLE (record_id uuid, approved boolean)
  LANGUAGE sql STABLE SET search_path = pg_catalog, pg_temp AS $$
  WITH held AS (SELECT * FROM data.held_days(_source)),
       confirmed AS (SELECT h.record_id FROM held h WHERE h.approved AND NOT h.marked
                      AND h.confirmed_in = _lease)
  SELECT c.record_id, true FROM confirmed c
  UNION ALL
  SELECT h.record_id, false FROM held h
   WHERE NOT h.approved AND NOT h.marked
     AND EXISTS (SELECT 1 FROM held u WHERE NOT u.approved AND NOT u.marked)
     AND (SELECT data.within_limit(k.stored - k.confirmed, k.unapproved,
                                   greatest(w.high_water - k.confirmed, 0))
            FROM data.source_work w,
                 (SELECT (SELECT count(*) FROM data.records r WHERE r.source_id = _source)
                           AS stored,
                         (SELECT count(*) FROM confirmed) AS confirmed,
                         (SELECT count(*) FROM held u WHERE NOT u.approved) AS unapproved) k
           WHERE w.source_id = _source) $$""",
    ),
)

#: `fair_order`'s body, with one more kind of work, an approved held day, not marked, whose
#: `review` mark may be tried, which the copy reads again before it removes it, a mark's wait
#: that ends only by an operator once it is paused, and a paused room waking nothing until
#: then. Nothing else changes.
_DUE = """CREATE FUNCTION data.due_sources(_now timestamptz DEFAULT NULL)
  RETURNS TABLE (tenant_id uuid, source_id uuid)
  LANGUAGE sql STABLE SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
  SELECT w.tenant_id, w.source_id
    FROM data.source_work w JOIN data.sources s ON s.id = w.source_id
   WHERE s.publication IN ('started', 'published') AND s.status = 'active'
     AND (w.lease_until IS NULL OR w.lease_until < now())
     AND (w.continue_at IS NULL OR w.continue_at <= coalesce(_now, now())
          OR NOT w.continue_wait
             AND EXISTS (SELECT 1 FROM data.day_marks m WHERE m.source_id = w.source_id
                          AND m.refusals = 0 AND {mark}))
     AND (data.still_copying(w.source_id)
          OR w.new_due_at <= coalesce(_now, now()) OR w.new_room IS NOT NULL
          OR w.rewalk_due_at <= coalesce(_now, now()) OR w.rewalk_room IS NOT NULL
          OR w.sweep_due_at <= coalesce(_now, now())
          OR EXISTS (SELECT 1 FROM data.parent_listings l WHERE l.source_id = w.source_id
                     AND (NOT l.full_listed OR l.due) AND NOT {delete_waits}
                     AND {listing_free})
          OR EXISTS (SELECT 1 FROM data.day_marks m WHERE m.source_id = w.source_id
                     AND {mark_due} AND {mark})
          OR EXISTS (SELECT 1 FROM data.pending_threads p WHERE p.source_id = w.source_id
                     AND {pending_readable})
          OR EXISTS (SELECT 1 FROM data.held_days(w.source_id) m
                     WHERE m.approved AND NOT m.marked AND {mark_due} AND {held_free}))
   ORDER BY w.run_ended_at NULLS FIRST, w.source_id
$$"""

_WORKSPACE = "tenant_id = NULLIF(current_setting('daimon.tenant_id', true), '')::uuid"
_DUE_SOURCES = "data.due_sources(timestamptz)"


def _prefix() -> str:
    prefix = context.get_x_argument(as_dictionary=True).get("role_prefix", "")
    if prefix and not re.fullmatch(r"[a-z][a-z0-9_]{0,24}", prefix):
        raise RuntimeError("role_prefix is lower-case letters, digits and underscores")
    return prefix


def _earlier(name: str, sql: str) -> str:
    """The SQL `sql` of a migration of main's before this one."""
    spec = importlib.util.spec_from_file_location(name, Path(__file__).with_name(f"{name}.py"))
    assert spec is not None and spec.loader is not None, name
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    found: object = getattr(module, sql)
    if not isinstance(found, str):
        raise TypeError(f"{name}.{sql} is not SQL")
    return found


def _free(source: str, channel: str) -> str:
    """The room is not paused: a paused room is asked nothing
    (`daimon.data.copy.next_work.NextWork.paused_rooms`), so its work wakes nothing."""
    return f"NOT data.room_paused({source}, {channel})"


def due_sql() -> str:
    """This migration's `due_sources`, with `fair_order`'s conditions filled in as it wrote
    them, a mark's wait (also where a whole-room delete holds its parent's listing) ending
    only by an operator once it is paused, and no work of a paused room waking the source."""
    waited = _earlier("0266_fair_order", "_MARK_DUE")
    mark_due = f"(NOT data.paused(m.refusals) AND {waited})"
    delete_waits = _earlier("0266_fair_order", "_DELETE_WAITS")
    assert waited in delete_waits
    readable = _earlier("0266_fair_order", "_READABLE").format(t="p", col="thread_id")
    mark = _earlier("0266_fair_order", "_MARK")
    pieces = {
        "mark": f"{mark} AND {_free('m.source_id', 'm.channel_id')}",
        "mark_due": mark_due,
        "delete_waits": delete_waits.replace(waited, mark_due),
        "listing_free": _free("l.source_id", "l.parent_id"),
        "pending_readable": f"{readable} AND {_free('p.source_id', 'p.thread_id')}",
        "held_free": _free("w.source_id", "m.channel_id"),
    }
    return _DUE.format(**pieces)


def _make_due(sql: str, write: str, definer: str) -> None:
    """`due_sources` made again and handed to the definer, as `fair_order` makes it: who may
    run it is set while the login owns it."""
    op.execute(f"DROP FUNCTION IF EXISTS {_DUE_SOURCES}")
    op.execute(sql)
    op.execute(f"REVOKE ALL ON FUNCTION {_DUE_SOURCES} FROM PUBLIC")
    op.execute(f"GRANT EXECUTE ON FUNCTION {_DUE_SOURCES} TO {write}")
    op.execute(f"GRANT CREATE ON SCHEMA data TO {definer}")
    op.execute(f"ALTER FUNCTION {_DUE_SOURCES} OWNER TO {definer}")
    op.execute(f"REVOKE CREATE ON SCHEMA data FROM {definer}")


def _make_rules(write: str, definer: str) -> None:
    """The rules, each run with its caller's rights by the write group and the definer, whose
    `due_sources` calls them; PUBLIC runs none."""
    for signature, sql in RULES:
        op.execute(sql)
        op.execute(f"REVOKE ALL ON FUNCTION {signature} FROM PUBLIC")
        op.execute(f"GRANT EXECUTE ON FUNCTION {signature} TO {write}, {definer}")


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    p = _prefix()
    write, definer = f"{p}daimon_data_write", f"{p}daimon_data_definer"
    op.execute(_KIND_CHECK.format("DROP"))
    op.execute(f"{_KIND_CHECK.format('ADD')} CHECK (kind IN {MARK_KINDS})")
    for statement in _TABLES:
        op.execute(statement)
    for table in TABLES:
        op.execute(
            f"CREATE TRIGGER {table}_truncate BEFORE TRUNCATE ON data.{table} "
            "FOR EACH STATEMENT EXECUTE FUNCTION data.refuse_truncate('delete its rows')"
        )
    op.execute(f"GRANT SELECT, INSERT, UPDATE ON data.credential_state TO {write}")
    for table in SOURCE_TABLES:
        op.execute(f"ALTER TABLE data.{table} ENABLE ROW LEVEL SECURITY")
        op.execute(f"ALTER TABLE data.{table} FORCE ROW LEVEL SECURITY")
        op.execute(f"GRANT SELECT, INSERT, UPDATE, DELETE ON data.{table} TO {write}")
        op.execute(
            f"CREATE POLICY tenant_write ON data.{table} FOR ALL TO {write} "
            f"USING ({_WORKSPACE}) WITH CHECK ({_WORKSPACE})"
        )
    for table in SOURCE_TABLES:
        op.execute(f"GRANT SELECT ON data.{table} TO {definer}")
        op.execute(
            f"CREATE POLICY definer_read ON data.{table} FOR SELECT TO {definer} USING (true)"
        )
    _make_rules(write, definer)
    _make_due(due_sql(), write, definer)


def downgrade() -> None:
    """Every held day shows again (its `review` mark goes), the tables go with their rows,
    and `due_sources` is `fair_order`'s again."""
    op.execute("SET LOCAL lock_timeout = '5s'")
    p = _prefix()
    write, definer = f"{p}daimon_data_write", f"{p}daimon_data_definer"
    _make_due(_earlier("0266_fair_order", "_DUE"), write, definer)
    for signature, _ in reversed(RULES):
        op.execute(f"DROP FUNCTION {signature}")
    for table in reversed(TABLES):
        op.execute(f"DROP TABLE data.{table}")
    op.execute("ALTER TABLE data.source_work DROP COLUMN high_water")
    # The owner deletes every workspace's held marks with the forced row security lifted for
    # the one statement.
    op.execute("ALTER TABLE data.day_marks NO FORCE ROW LEVEL SECURITY")
    op.execute("DELETE FROM data.day_marks WHERE kind = 'review'")
    op.execute("ALTER TABLE data.day_marks FORCE ROW LEVEL SECURITY")
    op.execute(_KIND_CHECK.format("DROP"))
    kinds = _earlier("0259_copy_work", "MARK_KINDS")
    op.execute(f"{_KIND_CHECK.format('ADD')} CHECK (kind IN {kinds})")
