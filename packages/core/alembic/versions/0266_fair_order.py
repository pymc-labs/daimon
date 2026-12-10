"""fair_order: the copy's order of work keeps its place in the rows.

The kinds of work under the marks (`copy`, `new`, `daily`) take turns in the order they were
last served (`source_work.served`, the one served longest ago first). The transaction that
writes a unit's outcome also moves its kind to the back and the kind's cursor past the item:
`copy_item`, `new_room`, the re-check's own `rewalk_room` and `rewalk_day`, and the slow
sweep's `sweep_room` and `sweep_day`. `mark_run` counts mark units in a row.

Every pass works the list that existed when it began: rows carry `born`, a number of
`data.change_seq` (`copy_positions`, `parent_listings`, `pending_threads`), and a pass keeps
the number it began at (`copy_born`, `rewalk_born`, `sweep_born`); the pass for new messages
numbers its rooms instead (`source_work.new_pass`, `copy_positions.new_pass`).
`copy_positions.listed_head` is the newest message the last inventory listed for the room
('' when it listed the room with none, NULL when it did not list it). A parent's listing is
read in slices (`list_before` with `list_started`, both set or both
empty). The slow sweep reads days older than the re-check's window, up to `sweep_upto`, fixed
when its pass began; `sweep_tick` counts the re-check's day units since its last unit, and
`sweep_due_at` says when it may take one while no recent work is due. `day_marks.refusals`
counts how often Discord refused a mark's read; from the second refusal it waits one minute,
doubling to fifteen. `continue_wait` says a continuation is Discord's or the budget's wait,
which a fresh mark does not cut short.

`data.still_copying(source)` is the one fact that a source is still copying: it has had no
inventory yet (no `new_due_at`), or a recorded room is `scanning` or holds a no-access answer
not yet confirmed. `data.coverage()` asks it for the source-wide part of its `copying` answer,
beside each audience room's own; `data.due_sources` and the copy's code read it by name. Only
the write group may run it: a reader learns it only through `coverage()`, for the rooms its
audience may read. `source_work.first_copy` stays for the previous release's workers, which
still write it; nothing here reads it.

`data.due_sources` keeps its signature: a source with a continuation is woken by a fresh mark
unless the wait is Discord's or the budget's; a refused mark is work once its wait is over, and
a parent's listing is not work while a refused whole-room delete of it waits; a pass for new
messages under way is work, and so is the sweep once its `sweep_due_at` comes. Of
the sources it returns, the one whose last run ended longest ago (`run_ended_at`, written when
a run gives its lease back; never run: first) comes first, so a source that always has work
cannot keep another waiting.

It is a contract change: it replaces two functions the previous release runs. Every column
is nullable or has a default, and the previous release reads none of them. The order's
guarantees hold only once no worker of the previous release runs a source. The downgrade puts
back both functions as they were before it drops the helper, then the columns: the order's
places are lost and a later copy replays them; a previous worker reads `first_copy` again as
the new code left it.

Role names take the optional prefix of `data_store` (`alembic -x role_prefix=<p>`).

downgrade: destructive
schema: contract
"""

from __future__ import annotations

import importlib.util
import re
from pathlib import Path

from alembic import context, op

revision: str = "0266_fair_order"
down_revision: str | None = "0265_day_placement"
branch_labels: str | None = None
depends_on: str | None = None

_COLUMNS = (
    "ALTER TABLE data.source_work "
    "ADD COLUMN served text[] NOT NULL DEFAULT '{copy,new,daily}' "
    "CONSTRAINT source_work_served_check "
    "CHECK (served @> ARRAY['copy', 'new', 'daily'] AND cardinality(served) = 3), "
    "ADD COLUMN mark_run smallint NOT NULL DEFAULT 0, "
    "ADD COLUMN copy_item text, ADD COLUMN copy_born bigint NOT NULL DEFAULT 0, "
    "ADD COLUMN new_room text, ADD COLUMN new_pass bigint NOT NULL DEFAULT 0, "
    "ADD COLUMN rewalk_born bigint, "
    "ADD COLUMN sweep_room text, ADD COLUMN sweep_day date, ADD COLUMN sweep_upto date, "
    "ADD COLUMN sweep_due_at timestamptz, ADD COLUMN sweep_born bigint, "
    "ADD COLUMN sweep_tick smallint NOT NULL DEFAULT 0, "
    "ADD COLUMN continue_wait boolean NOT NULL DEFAULT false, "
    "ADD COLUMN run_ended_at timestamptz",
    "ALTER TABLE data.copy_positions ADD COLUMN listed_head text, ADD COLUMN new_pass bigint, "
    "ADD COLUMN born bigint NOT NULL DEFAULT nextval('data.change_seq')",
    "ALTER TABLE data.parent_listings ADD COLUMN list_before timestamptz, "
    "ADD COLUMN list_started timestamptz, "
    "ADD COLUMN born bigint NOT NULL DEFAULT nextval('data.change_seq'), "
    "ADD CONSTRAINT parent_listings_slice_check "
    "CHECK ((list_before IS NULL) = (list_started IS NULL))",
    "ALTER TABLE data.pending_threads "
    "ADD COLUMN born bigint NOT NULL DEFAULT nextval('data.change_seq')",
    "ALTER TABLE data.day_marks ADD COLUMN refusals smallint NOT NULL DEFAULT 0",
)

_DROPS = (
    "ALTER TABLE data.day_marks DROP COLUMN refusals",
    "ALTER TABLE data.pending_threads DROP COLUMN born",
    "ALTER TABLE data.parent_listings DROP CONSTRAINT parent_listings_slice_check, "
    "DROP COLUMN list_before, DROP COLUMN list_started, DROP COLUMN born",
    "ALTER TABLE data.copy_positions DROP COLUMN listed_head, DROP COLUMN new_pass, "
    "DROP COLUMN born",
    "ALTER TABLE data.source_work DROP COLUMN served, DROP COLUMN mark_run, "
    "DROP COLUMN copy_item, DROP COLUMN copy_born, DROP COLUMN new_room, DROP COLUMN new_pass, "
    "DROP COLUMN rewalk_born, DROP COLUMN sweep_room, DROP COLUMN sweep_day, "
    "DROP COLUMN sweep_upto, DROP COLUMN sweep_due_at, DROP COLUMN sweep_born, "
    "DROP COLUMN sweep_tick, DROP COLUMN continue_wait, DROP COLUMN run_ended_at",
)

_STILL_COPYING = """CREATE FUNCTION data.still_copying(_s uuid) RETURNS boolean
  LANGUAGE sql STABLE SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
  SELECT coalesce((SELECT w.new_due_at IS NULL FROM data.source_work w
                    WHERE w.source_id = _s), true)
      OR EXISTS (SELECT 1 FROM data.copy_positions c WHERE c.source_id = _s
                  AND (c.state = 'scanning' OR c.unconfirmed))
$$"""

#: A mark is due unless Discord refused it twice or more and its wait is not over: one minute
#: from the second refusal, doubling to fifteen (`daimon.data.copy.state.Mark.due`).
_MARK_DUE = (
    "(m.refusals < 2 OR m.refused_at IS NULL OR m.refused_at + make_interval(secs => "
    "least(900, 60 * power(2, m.refusals - 2))) <= coalesce(_now, now()))"
)
#: A mark or a found thread of a room the bot cannot read waits for the room.
_READABLE = (
    "NOT EXISTS (SELECT 1 FROM data.copy_positions c WHERE c.source_id = {t}.source_id "
    "AND c.channel_id = {t}.{col} AND c.state = 'cannot_read')"
)
#: The kinds of mark this copy settles (`copy_work`): a later version's kind wakes nothing.
_KINDS = "('edit', 'delete', 'thread_gone', 'room_edit', 'room_delete')"
_MARK = f"m.kind IN {_KINDS} AND {_READABLE.format(t='m', col='channel_id')}"
#: A parent `l` whose whole-room delete Discord refused owes nothing until that mark may be
#: tried again (`daimon.data.copy.next_work._COPY_ITEMS`).
_DELETE_WAITS = (
    "EXISTS (SELECT 1 FROM data.day_marks m WHERE m.source_id = l.source_id "
    f"AND m.channel_id = l.parent_id AND m.kind = 'room_delete' AND NOT {_MARK_DUE})"
)

_DUE = f"""CREATE FUNCTION data.due_sources(_now timestamptz DEFAULT NULL)
  RETURNS TABLE (tenant_id uuid, source_id uuid)
  LANGUAGE sql STABLE SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
  SELECT w.tenant_id, w.source_id
    FROM data.source_work w JOIN data.sources s ON s.id = w.source_id
   WHERE s.publication IN ('started', 'published') AND s.status = 'active'
     AND (w.lease_until IS NULL OR w.lease_until < now())
     AND (w.continue_at IS NULL OR w.continue_at <= coalesce(_now, now())
          OR NOT w.continue_wait
             AND EXISTS (SELECT 1 FROM data.day_marks m WHERE m.source_id = w.source_id
                          AND m.refusals = 0 AND {_MARK}))
     AND (data.still_copying(w.source_id)
          OR w.new_due_at <= coalesce(_now, now()) OR w.new_room IS NOT NULL
          OR w.rewalk_due_at <= coalesce(_now, now()) OR w.rewalk_room IS NOT NULL
          OR w.sweep_due_at <= coalesce(_now, now())
          OR EXISTS (SELECT 1 FROM data.parent_listings l WHERE l.source_id = w.source_id
                     AND (NOT l.full_listed OR l.due) AND NOT {_DELETE_WAITS})
          OR EXISTS (SELECT 1 FROM data.day_marks m WHERE m.source_id = w.source_id
                     AND {_MARK_DUE} AND {_MARK})
          OR EXISTS (SELECT 1 FROM data.pending_threads p WHERE p.source_id = w.source_id
                     AND {_READABLE.format(t="p", col="thread_id")}))
   ORDER BY w.run_ended_at NULLS FIRST, w.source_id
$$"""

#: `room_readiness`'s answers, with the source-wide part asked of `data.still_copying`: a room
#: of the audience is `copying` while it is scanned, a listing of it is paged or a thread found
#: in it is not yet read, and so is every room of a source that is still copying.
_COVERAGE = """CREATE FUNCTION data.coverage(OUT copying boolean, OUT cannot boolean,
    OUT hidden boolean, OUT absent boolean) LANGUAGE plpgsql STABLE SECURITY DEFINER
  SET search_path = pg_catalog, pg_temp AS $$
DECLARE c data.read_contexts := data.ctx_row();
BEGIN
  copying := false; cannot := false; hidden := false; absent := false;
  IF c.pid IS NULL THEN RETURN; END IF;
  SELECT coalesce(bool_or(q.copying), false), coalesce(bool_or(q.cannot), false),
         coalesce(bool_or(q.hidden), false), coalesce(bool_or(q.absent), false)
    INTO copying, cannot, hidden, absent
    FROM (
      SELECT u.copying OR coalesce(ps.listing OR ps.found, false)
               OR data.still_copying(s.id) AS copying,
             u.cannot OR coalesce(ps.access IS NOT NULL, false) AS cannot,
             u.hidden AS hidden,
             NOT coalesce(u.own, false) AND ps.parent_id IS NULL
               OR coalesce(ps.held OR ps.found_refused, false) AS absent
        FROM data.sources s
        JOIN unnest(c.rooms) AS a(room_key)
          ON starts_with(a.room_key, 'discord:' || s.connection || ':')
        LEFT JOIN data.parent_state ps
          ON ps.source_id = s.id AND ps.parent_id = substring(a.room_key from '[^:]+$')
        CROSS JOIN LATERAL (
          SELECT coalesce(bool_or(r.state = 'scanning'
                                  AND NOT (r.own_cannot OR r.parent_cannot)), false) AS copying,
                 coalesce(bool_or(r.own_cannot OR r.parent_cannot), false) AS cannot,
                 coalesce(bool_or(r.state = 'scanned' AND NOT (r.own_cannot OR r.parent_cannot)
                                  AND (r.own_hides OR r.parent_hides OR r.day_hidden)), false)
                   AS hidden,
                 bool_or(r.room_key = a.room_key) AS own
            FROM data.room_state r
           WHERE r.source_id = s.id AND (r.room_key = a.room_key OR r.parent_key = a.room_key)
        ) u
       WHERE s.tenant_id = c.tenant_id AND s.readiness = 'rooms'
         AND s.publication = 'published' AND s.status = 'active'
    ) q;
END $$"""


def _prefix() -> str:
    prefix = context.get_x_argument(as_dictionary=True).get("role_prefix", "")
    if prefix and not re.fullmatch(r"[a-z][a-z0-9_]{0,24}", prefix):
        raise RuntimeError("role_prefix is lower-case letters, digits and underscores")
    return prefix


#: The functions this migration makes or makes again.
_DUE_SOURCES = "data.due_sources(timestamptz)"
_COVERAGE_FN = "data.coverage()"
_STILL = "data.still_copying(uuid)"


def _earlier(name: str, sql: str) -> str:
    """The SQL `sql` of a migration of main's before this one: a function the downgrade puts
    back as that migration made it."""
    spec = importlib.util.spec_from_file_location(name, Path(__file__).with_name(f"{name}.py"))
    assert spec is not None and spec.loader is not None, name
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    found: object = getattr(module, sql)
    if not isinstance(found, str):
        raise TypeError(f"{name}.{sql} is not SQL")
    return found


def _make(signature: str, sql: str, caller: str, definer: str) -> None:
    """A function made (again: the login cannot replace one the definer owns, but may drop it
    from the schema it owns) and handed to the definer. Who may run it is set while the login
    owns it: the login holds the definer group without INHERIT, so after the hand-over its
    REVOKE and GRANT would change nothing."""
    op.execute(f"DROP FUNCTION IF EXISTS {signature}")
    op.execute(sql)
    op.execute(f"REVOKE ALL ON FUNCTION {signature} FROM PUBLIC")
    op.execute(f"GRANT EXECUTE ON FUNCTION {signature} TO {caller}")
    op.execute(f"GRANT CREATE ON SCHEMA data TO {definer}")
    op.execute(f"ALTER FUNCTION {signature} OWNER TO {definer}")
    op.execute(f"REVOKE CREATE ON SCHEMA data FROM {definer}")


def _roles() -> tuple[str, str, str]:
    p = _prefix()
    return f"{p}daimon_data_write", f"{p}daimon_data_read", f"{p}daimon_data_definer"


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    write, read, definer = _roles()
    for statement in _COLUMNS:
        op.execute(statement)
    _make(_STILL, _STILL_COPYING, write, definer)
    _make(_DUE_SOURCES, _DUE, write, definer)
    _make(_COVERAGE_FN, _COVERAGE, read, definer)


def downgrade() -> None:
    """Both functions as the earlier migrations made them, before the helper they call goes."""
    op.execute("SET LOCAL lock_timeout = '5s'")
    write, read, definer = _roles()
    _make(_COVERAGE_FN, _earlier("0262_room_readiness", "_COVERAGE"), read, definer)
    _make(_DUE_SOURCES, _earlier("0259_copy_work", "_DUE"), write, definer)
    op.execute(f"DROP FUNCTION {_STILL}")
    for statement in _DROPS:
        op.execute(statement)
