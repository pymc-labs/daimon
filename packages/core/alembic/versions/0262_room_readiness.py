"""room_readiness: a copied room is readable when its own copy has reached its end.

`data.sources.readiness` says how a source's records become readable: `rooms` (a record needs a
room key and a room whose own copy has ended) or `atomic` (a connector that writes a whole
window at once: readable as soon as the source is). The column has no default, and each kind
has exactly one strategy (`_KINDS`): a check refuses any other pairing. Sources that exist take
their strategy from their kind; a kind this migration does not know fails it, loudly. The
previous release inserts sources without the column, so a trigger fills it from the kind; a
kind nobody declared is left empty and the insert fails.

A mark hides unless it is one that hides nothing (`_SHOWS`): an ordinary day `edit`, refused or
not, and a whole-room `room_edit` that was not refused. Every other mark, of any kind a later
version adds too, hides its day, or with no day (`_NO_DAY`) its whole room; so a new kind hides
until a migration says it does not.

`data.room_state` is one row per recorded room (a channel or a thread, found by its position),
with the facts about it: its state, whether a mark or a refusal covers it, whether its parent
does, whether one of its days is hidden. `data.open_rooms` is the rooms that read: `scanned`,
covered by nothing, with a parent that covers nothing. The `records` policy requires it for a
`rooms` source, and a hiding mark on the record's own channel and day hides that day; the
`chunks` policy requires its record to pass the records policy, so chunks, both searches and
every other reader of the two views follow one rule. `ctx_acls` is unchanged: an access
expression is per rule, not per room.

`copy_positions.parent_key` and `parent_channel` are derived from a thread's room key once.
`parent_listings.access` is a parent's own access fact, set only by a no-access answer to its
listing or to its own read, kept by every other failure and cleared only by a complete
listing. A parent held as refused or not readable when this runs gets it too, since the cause
was not kept and the parent is hidden until a complete listing proves it back.

`read_contexts.rooms` carries the rooms the audience of the read may read. `data.coverage()`
answers, from the context row that `ctx_row` checks for freshness, whether some of those rooms,
or the public threads in them, are still being copied, cannot be read, are hidden for now, or
are not in the copy; while the first copy of a source the audience reads runs, part of it is
still being copied. It takes no room from its caller and returns four yes-or-no answers, never
a name or a count. Its rights are set while the migration login owns it, before the hand-over
to the definer group. Like every function that reads the context, it stays parallel unsafe:
the context is found by the backend's pid.

It is a contract change: the two `content_read` policies are replaced, and the previous
release's source inserts rely on the trigger. Everything else only adds.

Role names take the optional prefix of `data_store` (`alembic -x role_prefix=<p>`).

downgrade: destructive
schema: contract
"""

from __future__ import annotations

import re

from alembic import context, op

revision: str = "0262_room_readiness"
down_revision: str | None = "0261_pending_refused"
branch_labels: str | None = None
depends_on: str | None = None

_WORKSPACE = "tenant_id = (SELECT data.ctx_workspace())"
_VISIBLE_ACL = "acl = ANY ((SELECT data.ctx_acls())::integer[])"
#: The tables the views read as the view owner, each under the workspace's rule.
_VIEW_READS = ("sources", "copy_positions", "parent_listings", "day_marks", "pending_threads")

#: The day a mark of a whole room or thread carries (`daimon.core.directory.NO_DAY`).
_NO_DAY = "DATE '1970-01-01'"
#: The one list of marks that hide nothing, of mark `m`. Every other mark hides.
_SHOWS = "(m.kind = 'edit' OR (m.kind = 'room_edit' AND m.refused_at IS NULL))"
_REFUSED_ROOM = "m.kind = 'room_edit' AND m.refused_at IS NOT NULL"


#: Every match below is a key `IN` a subquery that names no outer row, never a correlated
#: `EXISTS`: that lets the planner build each subquery's hash once and cost it once, which it
#: does on the plans measured, though nothing makes it (a test of the room rule keeps two reads
#: priced so). A correlated `EXISTS` is costed as a loop per row: at 100,000 days that prices
#: a read a thousand times over and picks a join that compares every chunk with every record.


def _marks_on(channel: str, where: str) -> str:
    """Whether a mark of the room's source on `channel` matches `where`."""
    return (
        f"(c.source_id, {channel}) IN "
        f"(SELECT m.source_id, m.channel_id FROM data.day_marks m WHERE {where})"
    )


#: A parent whose own read was refused for want of access, or whose listing said so.
_PARENT_CLOSED = """((c.source_id, c.parent_key) IN
             (SELECT p.source_id, p.room_key FROM data.copy_positions p
               WHERE p.state = 'cannot_read')
           OR (c.source_id, c.parent_channel) IN
             (SELECT l.source_id, l.parent_id FROM data.parent_listings l
               WHERE l.access IS NOT NULL))"""

#: One row per recorded room. A room `hides` when a whole-room mark that is not on the list
#: covers it; a refused whole-room mark and a `cannot_read` state also make it "cannot", which
#: the notice tells apart from "hidden". A thread's parent is found by the thread's key: a
#: closed parent, or one a whole-room mark covers, hides its threads.
_ROOM_STATE = f"""CREATE VIEW data.room_state AS
  SELECT c.source_id, c.room_key, c.channel_id, c.parent_key, c.parent_channel, c.state,
         {_marks_on("c.channel_id", f"m.day = {_NO_DAY} AND NOT {_SHOWS}")} AS own_hides,
         c.state = 'cannot_read'
           OR {_marks_on("c.channel_id", f"m.day = {_NO_DAY} AND {_REFUSED_ROOM}")} AS own_cannot,
         c.parent_key IS NOT NULL AND {_PARENT_CLOSED} AS parent_closed,
         c.parent_key IS NOT NULL
           AND {_marks_on("c.parent_channel", f"m.day = {_NO_DAY} AND NOT {_SHOWS}")}
           AS parent_hides,
         c.parent_key IS NOT NULL AND ({_PARENT_CLOSED}
           OR {_marks_on("c.parent_channel", f"m.day = {_NO_DAY} AND {_REFUSED_ROOM}")})
           AS parent_cannot,
         {_marks_on("c.channel_id", f"m.day <> {_NO_DAY} AND NOT {_SHOWS}")} AS day_hidden
    FROM data.copy_positions c"""

_OPEN_ROOMS = """CREATE VIEW data.open_rooms AS
  SELECT source_id, room_key FROM data.room_state
   WHERE state = 'scanned' AND NOT own_hides AND NOT parent_closed AND NOT parent_hides"""

#: One row per parent with a listing row: its own access fact, whether its listing is still
#: being paged, held, and the threads found but not yet read, and refused when last read.
_PARENT_STATE = """CREATE VIEW data.parent_state AS
  SELECT l.source_id, l.parent_id, l.access,
         NOT l.full_listed AND l.held_reason IS NULL AND l.access IS NULL AS listing,
         l.held_reason IS NOT NULL AND l.access IS NULL AS held,
         EXISTS (SELECT 1 FROM data.pending_threads t WHERE t.source_id = l.source_id
                  AND t.parent_id = l.parent_id AND t.refused_at IS NULL) AS found,
         EXISTS (SELECT 1 FROM data.pending_threads t WHERE t.source_id = l.source_id
                  AND t.parent_id = l.parent_id AND t.refused_at IS NOT NULL) AS found_refused
    FROM data.parent_listings l"""

#: A record reads when its source is `atomic`, or its source is `rooms`, its room is open and
#: no hiding mark names its own channel and day (a thread's day names the thread). The day is
#: compared as a date, so the marks' key serves the whole match; a day that is not one matches
#: no mark. A source of no known strategy reads nothing.
_RECORD_OPEN = f"""(records.source_id IN
      (SELECT s.id FROM data.sources s WHERE s.readiness = 'atomic')
    OR ((records.source_id, payload->>'room') IN
          (SELECT o.source_id, o.room_key FROM data.open_rooms o
             JOIN data.sources s ON s.id = o.source_id WHERE s.readiness = 'rooms')
        AND NOT coalesce((records.source_id, payload->>'channel',
                          CASE WHEN pg_input_is_valid(payload->>'day', 'date')
                               THEN CAST(payload->>'day' AS date) END)
                         IN (SELECT m.source_id, m.channel_id, m.day FROM data.day_marks m
                              WHERE NOT {_SHOWS}), false)))"""

#: What the audience's rooms of each published, active `rooms` source owe, as four answers,
#: each decided room by room before they are put together, so one room's cause never hides
#: another's. A room of the audience with no position and no listing is not in the copy
#: (`absent`); one being scanned, or a listing being paged, or a thread found and not yet read,
#: is `copying`, and so is every room of a source whose first copy is still running: its new
#: messages wait for that copy to end. A refused room, a parent with no access, and the threads
#: under it are `cannot` (and not also `hidden`); a scanned room or day a mark or its parent's
#: mark hides is `hidden`. A parent held by a refusal that is not no-access, or a found thread
#: Discord refused, is `absent`: the copy has no answer for it yet.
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
               OR coalesce(w.first_copy, false) AS copying,
             u.cannot OR coalesce(ps.access IS NOT NULL, false) AS cannot,
             u.hidden AS hidden,
             NOT coalesce(u.own, false) AND ps.parent_id IS NULL
               OR coalesce(ps.held OR ps.found_refused, false) AS absent
        FROM data.sources s
        JOIN unnest(c.rooms) AS a(room_key)
          ON starts_with(a.room_key, 'discord:' || s.connection || ':')
        LEFT JOIN data.source_work w ON w.source_id = s.id AND w.tenant_id = s.tenant_id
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

#: The one declaration of a kind's strategy. The backfill, the previous release's insert and
#: the check on every insert and update are all written from it; a new kind of source adds its
#: line here (and in a migration that redoes the check), and until then it cannot exist.
_KINDS = {"discord": "rooms", "chat": "atomic"}
_BY_KIND = "CASE {k} " + " ".join(f"WHEN '{k}' THEN '{r}'" for k, r in _KINDS.items()) + " END"
_KIND_CHECK = " OR ".join(f"(kind = '{k}' AND readiness = '{r}')" for k, r in _KINDS.items())

_SOURCE_READINESS = f"""CREATE FUNCTION data.sources_readiness() RETURNS trigger
  LANGUAGE plpgsql AS $$
BEGIN
  IF NEW.readiness IS NULL THEN
    NEW.readiness := {_BY_KIND.format(k="NEW.kind")};
  END IF;
  RETURN NEW;
END $$"""

#: The lookups `coverage` makes by a room's parent: its threads' positions and found threads.
_INDEXES = (
    "CREATE INDEX copy_positions_parent ON data.copy_positions (source_id, parent_key)",
    "CREATE INDEX pending_threads_parent ON data.pending_threads (source_id, parent_id)",
)


def _prefix() -> str:
    prefix = context.get_x_argument(as_dictionary=True).get("role_prefix", "")
    if prefix and not re.fullmatch(r"[a-z][a-z0-9_]{0,24}", prefix):
        raise RuntimeError("role_prefix is lower-case letters, digits and underscores")
    return prefix


def _backfill(table: str, statement: str) -> None:
    """An update of every row of a table whose row security is forced, even on its owner, to
    its workspace: the owner lifts the force for the statement and puts it back."""
    op.execute(f"ALTER TABLE data.{table} NO FORCE ROW LEVEL SECURITY")
    op.execute(statement)
    op.execute(f"ALTER TABLE data.{table} FORCE ROW LEVEL SECURITY")


def _view(name: str, sql: str, definer: str, view_owner: str) -> None:
    """A view the view owner owns (it reads the tables under its policies) and the definer's
    functions may read. Rights are set before the hand-over."""
    op.execute(sql)
    op.execute(f"GRANT SELECT ON data.{name} TO {definer}")
    op.execute(f"GRANT CREATE ON SCHEMA data TO {view_owner}")
    op.execute(f"ALTER VIEW data.{name} OWNER TO {view_owner}")
    op.execute(f"REVOKE CREATE ON SCHEMA data FROM {view_owner}")


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    p = _prefix()
    read, view_owner = f"{p}daimon_data_read", f"{p}daimon_data_view_owner"
    definer = f"{p}daimon_data_definer"
    # A source's strategy: from its kind, for what exists; a kind not known here fails the
    # NOT NULL, so no source is left outside the rule.
    op.execute("ALTER TABLE data.sources ADD COLUMN readiness text")
    _backfill("sources", "UPDATE data.sources SET readiness = " + _BY_KIND.format(k="kind"))
    op.execute("ALTER TABLE data.sources ALTER COLUMN readiness SET NOT NULL")
    op.execute(
        f"ALTER TABLE data.sources ADD CONSTRAINT sources_readiness_check CHECK ({_KIND_CHECK})"
    )
    # What the previous release writes, a source with no strategy, takes it from its kind.
    op.execute(_SOURCE_READINESS)
    op.execute("REVOKE ALL ON FUNCTION data.sources_readiness() FROM PUBLIC")
    op.execute(
        "CREATE TRIGGER sources_readiness BEFORE INSERT ON data.sources "
        "FOR EACH ROW EXECUTE FUNCTION data.sources_readiness()"
    )
    op.execute(
        "ALTER TABLE data.parent_listings ADD COLUMN access text "
        "CHECK (access IN ('missing_access', 'missing_permissions'))"
    )
    _backfill(
        "parent_listings",
        "UPDATE data.parent_listings SET access = 'missing_access' "
        "WHERE held_reason IN ('refused', 'not_readable')",
    )
    op.execute(
        "ALTER TABLE data.copy_positions "
        "ADD COLUMN parent_key text GENERATED ALWAYS AS "
        "(CASE WHEN room_key ~ '/[^/]+$' THEN regexp_replace(room_key, '/[^/]+$', '') END) STORED, "
        "ADD COLUMN parent_channel text GENERATED ALWAYS AS "
        "(substring(room_key from ':([^:/]+)/[^/]+$')) STORED"
    )
    for index in _INDEXES:
        op.execute(index)
    op.execute("ALTER TABLE data.read_contexts ADD COLUMN rooms text[] NOT NULL DEFAULT '{}'")
    for table in _VIEW_READS:
        op.execute(f"GRANT SELECT ON data.{table} TO {view_owner}")
        op.execute(
            f"CREATE POLICY content_read ON data.{table} FOR SELECT TO {view_owner} "
            f"USING ({_WORKSPACE})"
        )
    _view("room_state", _ROOM_STATE, definer, view_owner)
    _view("open_rooms", _OPEN_ROOMS, definer, view_owner)
    _view("parent_state", _PARENT_STATE, definer, view_owner)
    op.execute("DROP POLICY content_read ON data.records")
    op.execute(
        f"CREATE POLICY content_read ON data.records FOR SELECT TO {view_owner} "
        f"USING ({_WORKSPACE} AND {_VISIBLE_ACL} AND {_RECORD_OPEN})"
    )
    op.execute("DROP POLICY content_read ON data.chunks")
    op.execute(
        f"CREATE POLICY content_read ON data.chunks FOR SELECT TO {view_owner} "
        f"USING ({_WORKSPACE} AND {_VISIBLE_ACL} AND "
        "chunks.record_id IN (SELECT r.id FROM data.records r))"
    )
    op.execute(_COVERAGE)
    # Who may run it is set while the login owns it: the login holds the definer group without
    # INHERIT, so after the hand-over its REVOKE and GRANT would change nothing. The hand-over
    # carries the rights to the new owner.
    op.execute("REVOKE ALL ON FUNCTION data.coverage() FROM PUBLIC")
    op.execute(f"GRANT EXECUTE ON FUNCTION data.coverage() TO {read}")
    op.execute(f"GRANT CREATE ON SCHEMA data TO {definer}")
    op.execute(f"ALTER FUNCTION data.coverage() OWNER TO {definer}")
    op.execute(f"REVOKE CREATE ON SCHEMA data FROM {definer}")


def downgrade() -> None:
    """Puts the two policies back as `data_store` made them (nothing since changed them) and
    drops what this added. A later migration that replaces them must change this too.

    After it, a published source reads whole again: the days of a room whose copy has not
    ended, of a room or thread a mark or a refusal hides, and each day a mark hides become
    readable to whoever holds their access."""
    op.execute("SET LOCAL lock_timeout = '5s'")
    p = _prefix()
    view_owner = f"{p}daimon_data_view_owner"
    op.execute("DROP FUNCTION data.coverage()")
    for table in ("chunks", "records"):
        op.execute(f"DROP POLICY content_read ON data.{table}")
        op.execute(
            f"CREATE POLICY content_read ON data.{table} FOR SELECT TO {view_owner} "
            f"USING ({_WORKSPACE} AND {_VISIBLE_ACL})"
        )
    for view in ("parent_state", "open_rooms", "room_state"):
        op.execute(f"DROP VIEW data.{view}")
    for table in _VIEW_READS:
        op.execute(f"DROP POLICY content_read ON data.{table}")
        op.execute(f"REVOKE SELECT ON data.{table} FROM {view_owner}")
    op.execute("ALTER TABLE data.read_contexts DROP COLUMN rooms")
    op.execute("DROP INDEX data.pending_threads_parent")
    op.execute("ALTER TABLE data.copy_positions DROP COLUMN parent_channel, DROP COLUMN parent_key")
    op.execute("ALTER TABLE data.parent_listings DROP COLUMN access")
    op.execute("DROP TRIGGER sources_readiness ON data.sources")
    op.execute("DROP FUNCTION data.sources_readiness()")
    op.execute("ALTER TABLE data.sources DROP COLUMN readiness")
