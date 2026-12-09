"""day_placement: a stored day of a source read room by room reads only when it names its place.

A record of a `rooms` source is a day of one room: its payload names the room (`room`), the
channel its marks name (`channel`) and the day (`day`, a date written YYYY-MM-DD). The records
policy matches a hiding mark against the channel and the day, so a record that lacks either, or
whose day is not such a date, matched no mark and read. `data.day_placed(payload)` is the one
test of a day's place: the room and the channel are present and not empty, and the day has
exactly the shape YYYY-MM-DD and is a real date. PostgreSQL reads that shape the same under
every `DateStyle`, and nothing of another shape reaches the date test, so no lenient cast
decides it. The records policy requires it for a `rooms` source and matches the day as stored
against each mark's day written the same way; a comparison it cannot decide denies the day.
The chunks policy reads its record through the records policy, so it follows. `atomic`
sources are unchanged. The store's write path asks the same function before it writes or
replaces a record (`daimon.data.store.write`).

The upgrade refuses to hide days silently. When stored days of a `rooms` source fail the test,
it stops before changing anything, with one line per source, for example::

    The upgrade stopped: source 5f0c... (Discord server 9000...) has 2 stored days that do not
    name their room, their channel and a day written YYYY-MM-DD. The new reading rule would
    hide them from every reader. Find them with: SELECT id FROM data.records WHERE source_id =
    '5f0c...' AND NOT (<the test>). Delete them, then run the upgrade again. To copy those days
    from Discord again, run `daimon sources retire --guild 9000...`, then
    `daimon sources resume --guild 9000...`.

It is a contract change: the records policy the previous release reads through is replaced.
The downgrade puts back the previous policy, under which such a day reads again, and drops the
function.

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

#: A field of the payload, as text. Every name in the test is qualified by its schema: the
#: function has no search path of its own (a setting would stop the planner inlining it into
#: the policy, which then calls it once per record), so no caller's search path changes it.
_ROOM, _CHANNEL, _DAY_TEXT = (
    f"(payload OPERATOR(pg_catalog.->>) '{field}')" for field in ("room", "channel", "day")
)
#: Whether `payload` names a room, a channel and a plain day: always true or false, never
#: unknown, and it raises on nothing. Only a day of the shape YYYY-MM-DD, which PostgreSQL reads
#: the same under every `DateStyle`, reaches the date test.
_PLACED = f"""CASE WHEN {_ROOM} OPERATOR(pg_catalog.<>) ''
          AND {_CHANNEL} OPERATOR(pg_catalog.<>) ''
          AND {_DAY_TEXT} OPERATOR(pg_catalog.~) '^[0-9]{{4}}-[0-9]{{2}}-[0-9]{{2}}$'
     THEN pg_catalog.pg_input_is_valid({_DAY_TEXT}, 'date')
     ELSE false END"""

_DAY_PLACED = f"""CREATE FUNCTION data.day_placed(payload jsonb) RETURNS boolean
  LANGUAGE sql STABLE AS $$ SELECT {_PLACED} $$"""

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

#: A record reads when its source is `atomic`, or its source is `rooms`, its room is open, it
#: names its whole place and no hiding mark names its channel and day. A comparison with the
#: marks that comes out unknown denies it. A source of no known strategy reads nothing.
_RECORD_OPEN = f"""({_ATOMIC}
    OR ({_ROOM_OPEN}
        AND data.day_placed(payload)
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


def _refuse_unplaced() -> None:
    """Stop the upgrade when a stored day of a `rooms` source fails the test: the new policy
    would hide it from everyone without a word. The owner reads every workspace's rows with
    the forced row security lifted for the one query."""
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
            f"{'day' if count == 1 else 'days'} that do not name their room, their channel and "
            "a day written YYYY-MM-DD. The new reading rule would hide them from every reader. "
            f"Find them with: SELECT id FROM data.records WHERE source_id = '{source}' AND NOT "
            f"({test}). Delete them, then run the upgrade again. To copy those days from "
            f"Discord again, run `daimon sources retire --guild {server}`, then "
            f"`daimon sources resume --guild {server}`."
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
    write, read = f"{p}daimon_data_write", f"{p}daimon_data_read"
    op.execute(_DAY_PLACED)
    # A function in a policy runs with the rights of whoever reads, not the view's owner.
    op.execute("REVOKE ALL ON FUNCTION data.day_placed(jsonb) FROM PUBLIC")
    op.execute(f"GRANT EXECUTE ON FUNCTION data.day_placed(jsonb) TO {read}, {write}")
    _refuse_unplaced()
    _records_policy(f"{p}daimon_data_view_owner", _RECORD_OPEN)


def downgrade() -> None:
    """Puts back the records policy `room_readiness` made, under which a day that does not name
    its channel or a plain day reads, and drops the function."""
    op.execute("SET LOCAL lock_timeout = '5s'")
    _records_policy(f"{_prefix()}daimon_data_view_owner", _RECORD_OPEN_BEFORE)
    op.execute("DROP FUNCTION data.day_placed(jsonb)")
