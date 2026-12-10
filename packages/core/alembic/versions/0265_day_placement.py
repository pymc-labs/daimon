"""day_placement: a stored day of a source read room by room names its place.

A record of a `rooms` source is a day of one room: its payload names the room (`room`), the
channel its marks name (`channel`) and the day (`day`, a date written YYYY-MM-DD). The records
policy matches a hiding mark against the channel and the day, so a record that lacked either,
whose day was not such a date, or whose channel was another room's, missed its own marks and
read. `data.day_placed(payload)` is the one test of a day's place: the room is present, the
channel is the room's own (the last part of its key, as `daimon.core.ids.discord_room` writes
it: a channel's id, or a thread's after its parent's), and the day has exactly the shape
YYYY-MM-DD and is a real date. PostgreSQL reads that shape the same under every `DateStyle`,
and nothing of another shape reaches the date test, so no lenient cast decides it. The test
reads the row alone, so a day is checked whether or not its room has a copy position yet.

The rule holds where a day is written, so a read pays nothing for it: the `records_day_placed`
trigger refuses to insert a record of a `rooms` source that fails the test, or to update one
into it, with SQLSTATE `DAY01`, which the store reports as `not_placed`
(`daimon.data.store.write`). `atomic` sources are unchanged. Since a day is checked only when
it is written, a source keeps the kind and the strategy it was inserted with: the
`sources_keep_strategy` trigger refuses an update that changes either. The records policy
matches the day as stored against each mark's day written the same way, and a comparison with
the marks that comes out unknown denies the day; the chunks policy reads its record through the
records policy, so it follows.

The upgrade does not keep such days silently. When stored days of a `rooms` source fail the test,
it stops before changing anything, with one line per source, for example::

    The upgrade stopped: source 5f0c... (Discord server 9000...) has 2 stored days that do not
    name their room, that room's channel and a day written YYYY-MM-DD. The reading rule cannot
    tell whether Discord hides them, and from this upgrade on the store refuses such days. Row
    security hides them from every other login, so as a database superuser find them with:
    SELECT id FROM data.records WHERE source_id = '5f0c...' AND NOT (<the test>). Delete them,
    then run the upgrade again. To copy those days from Discord again, run `daimon sources
    retire --guild 9000...`, then `daimon sources resume --guild 9000...`. Nobody can read it
    until you publish it again, and then each room only once its own copy is done: `daimon
    sources publish --guild 9000...`.

After it, no stored day fails the test and none can be written. A trigger does not run on rows
written with triggers off: loaded by a restore with `--disable-triggers`, or loaded or updated
(a record, or a source's strategy) under `session_replication_role = replica`. After such a
write, find those days as a superuser with
`SELECT r.id FROM data.records r JOIN data.sources s ON s.id = r.source_id WHERE s.readiness =
'rooms' AND NOT data.day_placed(r.payload)` and delete them.

It is a contract change: the records policy the previous release reads through is replaced.
The downgrade drops the triggers and their functions, and puts back the previous policy, under
which a day that does not name its channel or a plain day reads.

Role names take the optional prefix of `data_store` (`alembic -x role_prefix=<p>`).

downgrade: safe
schema: contract
"""

from __future__ import annotations

import re

import sqlalchemy as sa
from alembic import context, op

revision: str = "0265_day_placement"
down_revision: str | None = "0264_search_jit_off"
branch_labels: str | None = None
depends_on: str | None = None

#: A field of the payload, as text. Every name in the test is qualified by its schema, the
#: type name `pg_input_is_valid` reads too: the function has no search path of its own (a
#: setting would stop the planner inlining it into the trigger's condition), so no caller's
#: search path changes it.
_ROOM, _CHANNEL, _DAY_TEXT = (
    f"(payload OPERATOR(pg_catalog.->>) '{field}')" for field in ("room", "channel", "day")
)
#: Whether `payload` names a room, that room's channel and a plain day: always true or false,
#: never unknown, and it raises on nothing. Only a day of the shape YYYY-MM-DD, which PostgreSQL
#: reads the same under every `DateStyle`, reaches the date test.
_PLACED = f"""CASE WHEN {_ROOM} OPERATOR(pg_catalog.<>) ''
          AND {_CHANNEL} OPERATOR(pg_catalog.=) pg_catalog.substring({_ROOM}, '[^:/]+$')
          AND {_DAY_TEXT} OPERATOR(pg_catalog.~) '^[0-9]{{4}}-[0-9]{{2}}-[0-9]{{2}}$'
     THEN pg_catalog.pg_input_is_valid({_DAY_TEXT}, 'pg_catalog.date')
     ELSE false END"""

_DAY_PLACED = f"""CREATE FUNCTION data.day_placed(payload jsonb) RETURNS boolean
  LANGUAGE sql STABLE AS $$ SELECT {_PLACED} $$"""

#: The SQLSTATE of a refused day; the store's write path reads it as `not_placed`.
NOT_PLACED = "DAY01"

#: Only a record that fails the test reaches the function, which lets it through only when its
#: source is visibly `atomic`: a source read room by room, or one this transaction cannot see yet
#: (made by another that has not committed), is refused. A copied day that names its place costs
#: the condition alone.
_REFUSE_UNPLACED = (
    f"""CREATE FUNCTION data.refuse_unplaced_day() RETURNS trigger LANGUAGE plpgsql
  SET search_path = pg_catalog, pg_temp AS $$
BEGIN
  IF NOT EXISTS (SELECT FROM data.sources s
                  WHERE s.id = NEW.source_id AND s.readiness = 'atomic') THEN
    RAISE EXCEPTION USING ERRCODE = '{NOT_PLACED}', MESSAGE = format('record %s: a source read '
      'room by room stores a day only with its room, that room''s channel and a day written '
      'YYYY-MM-DD', NEW.id);
  END IF;
  RETURN NEW;
END $$""",
    "REVOKE ALL ON FUNCTION data.refuse_unplaced_day() FROM PUBLIC",
    """CREATE TRIGGER records_day_placed BEFORE INSERT OR UPDATE OF source_id, payload
  ON data.records FOR EACH ROW WHEN (NOT data.day_placed(NEW.payload))
  EXECUTE FUNCTION data.refuse_unplaced_day()""",
)

#: A day is checked when it is written, so its source's strategy may not change under it: a
#: source keeps the kind and the strategy it was inserted with (`room_readiness` pairs them).
_KEEP_STRATEGY = (
    """CREATE FUNCTION data.keep_source_strategy() RETURNS trigger LANGUAGE plpgsql
  SET search_path = pg_catalog, pg_temp AS $$
BEGIN
  RAISE EXCEPTION 'source %: a source keeps the kind and the strategy it was made with', OLD.id;
END $$""",
    "REVOKE ALL ON FUNCTION data.keep_source_strategy() FROM PUBLIC",
    """CREATE TRIGGER sources_keep_strategy BEFORE UPDATE OF kind, readiness
  ON data.sources FOR EACH ROW
  WHEN (OLD.kind IS DISTINCT FROM NEW.kind OR OLD.readiness IS DISTINCT FROM NEW.readiness)
  EXECUTE FUNCTION data.keep_source_strategy()""",
)

_WORKSPACE = "tenant_id = (SELECT data.ctx_workspace())"
_VISIBLE_ACL = "acl = ANY ((SELECT data.ctx_acls())::integer[])"
_SHOWS = "(m.kind = 'edit' OR (m.kind = 'room_edit' AND m.refused_at IS NULL))"
_ATOMIC = "records.source_id IN (SELECT s.id FROM data.sources s WHERE s.readiness = 'atomic')"
_ROOM_OPEN = """(records.source_id, payload->>'room') IN
          (SELECT o.source_id, o.room_key FROM data.open_rooms o
             JOIN data.sources s ON s.id = o.source_id WHERE s.readiness = 'rooms')"""
_DAY = "CASE WHEN pg_input_is_valid(payload->>'day', 'date') THEN CAST(payload->>'day' AS date) END"
_HIDING_MARKS = (
    f"(SELECT m.source_id, m.channel_id, m.day FROM data.day_marks m WHERE NOT {_SHOWS})"
)

#: The hiding marks with their day written as a placed record writes it, so a record's day is
#: matched as it is stored: the marks are hashed once per read, and no record's day is parsed
#: again for the match.
_HIDING_DAYS = (
    "(SELECT m.source_id, m.channel_id, to_char(m.day, 'YYYY-MM-DD') FROM data.day_marks m "
    f"WHERE NOT {_SHOWS})"
)

#: A record reads when its source is `atomic`, or its source is `rooms`, its room is open and no
#: hiding mark names its channel and day. A comparison with the marks that comes out unknown
#: denies it. A source of no known strategy reads nothing.
_RECORD_OPEN = f"""({_ATOMIC}
    OR ({_ROOM_OPEN}
        AND NOT ((records.source_id, payload->>'channel', payload->>'day') IN {_HIDING_DAYS})))"""

#: The policy `room_readiness` made, which the downgrade puts back.
_RECORD_OPEN_BEFORE = f"""({_ATOMIC}
    OR ({_ROOM_OPEN}
        AND NOT coalesce((records.source_id, payload->>'channel', {_DAY})
                         IN {_HIDING_MARKS}, false)))"""

_UNPLACED = """SELECT s.id, s.connection, count(*) FROM data.records r
  JOIN data.sources s ON s.id = r.source_id
 WHERE s.readiness = 'rooms' AND NOT data.day_placed(r.payload)
 GROUP BY s.id, s.connection ORDER BY s.id"""


def _prefix() -> str:
    prefix = context.get_x_argument(as_dictionary=True).get("role_prefix", "")
    if prefix and not re.fullmatch(r"[a-z][a-z0-9_]{0,24}", prefix):
        raise RuntimeError("role_prefix is lower-case letters, digits and underscores")
    return prefix


def _stop_on_unplaced() -> None:
    """Stop the upgrade when a stored day of a `rooms` source fails the test: the reading rule
    cannot match it against its room's marks, and nothing would say so. The owner reads every
    workspace's rows with the forced row security lifted for the one query."""
    for table in ("records", "sources"):
        op.execute(f"ALTER TABLE data.{table} NO FORCE ROW LEVEL SECURITY")
    found = op.get_bind().execute(sa.text(_UNPLACED)).tuples().all()
    for table in ("records", "sources"):
        op.execute(f"ALTER TABLE data.{table} FORCE ROW LEVEL SECURITY")
    if not found:
        return
    test = " ".join(_PLACED.split())
    raise RuntimeError(
        "\n".join(
            f"The upgrade stopped: source {source} (Discord server {server}) has {count} stored "
            f"{'day' if count == 1 else 'days'} that do not name their room, that room's "
            "channel and a day written YYYY-MM-DD. The reading rule cannot tell whether Discord "
            "hides them, and from this upgrade on the store refuses such days. Row security "
            "hides them from every other login, so as a database superuser find them with: "
            f"SELECT id FROM data.records WHERE source_id = '{source}' AND NOT ({test}). "
            "Delete them, then run the upgrade again. To copy those days from Discord again, "
            f"run `daimon sources retire --guild {server}`, then `daimon sources resume --guild "
            f"{server}`. Nobody can read it until you publish it again, and then each room "
            f"only once its own copy is done: `daimon sources publish --guild {server}`."
            for source, server, count in found
        )
    )


def _records_policy(view_owner: str, open_rule: str) -> None:
    op.execute("DROP POLICY content_read ON data.records")
    op.execute(
        f"CREATE POLICY content_read ON data.records FOR SELECT TO {view_owner} "
        f"USING ({_WORKSPACE} AND {_VISIBLE_ACL} AND {open_rule})"
    )


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    p = _prefix()
    op.execute(_DAY_PLACED)
    # The trigger's condition runs with the rights of whoever writes.
    op.execute("REVOKE ALL ON FUNCTION data.day_placed(jsonb) FROM PUBLIC")
    op.execute(f"GRANT EXECUTE ON FUNCTION data.day_placed(jsonb) TO {p}daimon_data_write")
    _stop_on_unplaced()
    for statement in (*_KEEP_STRATEGY, *_REFUSE_UNPLACED):
        op.execute(statement)
    _records_policy(f"{p}daimon_data_view_owner", _RECORD_OPEN)


def downgrade() -> None:
    """Puts back the records policy `room_readiness` made, under which a day that does not name
    its channel or a plain day reads, and drops the triggers and their functions."""
    op.execute("SET LOCAL lock_timeout = '5s'")
    _records_policy(f"{_prefix()}daimon_data_view_owner", _RECORD_OPEN_BEFORE)
    op.execute("DROP FUNCTION data.keep_source_strategy() CASCADE")
    op.execute("DROP FUNCTION data.refuse_unplaced_day() CASCADE")
    op.execute("DROP FUNCTION data.day_placed(jsonb)")
