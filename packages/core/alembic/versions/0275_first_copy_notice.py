"""first_copy_notice: a read says part of its history is still being copied only while the first
copy of a source it reads has not reached its end, and a parent's first listing is part of it.

`data.still_copying(source)` is the one fact that a source's first copy has not reached its
end, read by the operator's status, the order of work and the read's notice alike. It holds
while the source has had no inventory yet; while a recorded room or thread is `scanning` (its
first scan has not reached `scanned`, the state a room reads in) or holds a no-access answer
not yet confirmed; and while a parent's first archived listing is running (`FIRST_LISTING`:
not yet complete, not held, no access fact), which also covers the threads that listing has
found and not yet recorded. A listing that cannot complete for now (held for a refusal, a
page Discord cannot page past, or the bot's want of access) does not keep it true: the read
tells it by its cause (`cannot` for no access, else `absent`), and the status names it on its
own line.

`data.coverage()` answers `copying` from that fact alone. What the copy does after the first
copy is catch-up and is not told: a thread found and not yet read, a listing paged again, a
pass for new messages, a daily re-check. A thread found that the bot cannot read is `cannot`,
by its own position.

It is a contract change: it replaces two functions the previous release runs, with the same
signatures; the previous release's order of work reads the wider fact too. The downgrade puts
back both functions as `fair_order` made them.

Role names take the optional prefix of `data_store` (`alembic -x role_prefix=<p>`).

downgrade: safe
schema: contract
"""

from __future__ import annotations

import importlib.util
import re
from pathlib import Path

from alembic import context, op

revision: str = "0275_first_copy_notice"
down_revision: str | None = "0274_erased_accounts"
branch_labels: str | None = None
depends_on: str | None = None

#: A parent `l`'s first archived listing is running: not yet complete, not held for any
#: reason, no no-access answer (`data.parent_state.listing` is the same test), and no
#: whole-room delete of it that Discord refused twice or more, which holds the listing until
#: it may be tried again (`fair_order`'s `_DELETE_WAITS`, without its clock). Any other
#: incomplete listing cannot complete for now and waits: one with a no-access answer is told
#: as `cannot`, one held for another reason (a refusal, a page Discord cannot page past) as
#: `absent`, each with its own status line, and a refused delete by its mark.
FIRST_LISTING = (
    "NOT l.full_listed AND l.held_reason IS NULL AND l.access IS NULL "
    "AND NOT EXISTS (SELECT 1 FROM data.day_marks m WHERE m.source_id = l.source_id "
    "AND m.channel_id = l.parent_id AND m.kind = 'room_delete' AND m.refusals >= 2 "
    "AND m.refused_at IS NOT NULL)"
)

_STILL_COPYING = f"""CREATE FUNCTION data.still_copying(_s uuid) RETURNS boolean
  LANGUAGE sql STABLE SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
  SELECT coalesce((SELECT w.new_due_at IS NULL FROM data.source_work w
                    WHERE w.source_id = _s), true)
      OR EXISTS (SELECT 1 FROM data.copy_positions c WHERE c.source_id = _s
                  AND (c.state = 'scanning' OR c.unconfirmed))
      OR EXISTS (SELECT 1 FROM data.parent_listings l WHERE l.source_id = _s
                  AND {FIRST_LISTING})
$$"""

#: What the audience's rooms of each published, active `rooms` source owe, as four answers,
#: each decided room by room before they are put together, so one room's cause never hides
#: another's. `copying`: the source's first copy has not reached its end
#: (`data.still_copying`). A refused room, a parent with no access, and the threads under it
#: are `cannot` (and not also `hidden`); a scanned room or day a mark or its parent's mark
#: hides is `hidden`. A room of the audience with no position and no listing is not in the
#: copy (`absent`), and so are the threads of a parent whose listing is held for another
#: reason and a found thread Discord refused: the copy has no answer for them yet.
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
      SELECT data.still_copying(s.id) AS copying,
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
          SELECT coalesce(bool_or(r.own_cannot OR r.parent_cannot), false) AS cannot,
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

_COVERAGE_FN = "data.coverage()"
_STILL = "data.still_copying(uuid)"


def _prefix() -> str:
    prefix = context.get_x_argument(as_dictionary=True).get("role_prefix", "")
    if prefix and not re.fullmatch(r"[a-z][a-z0-9_]{0,24}", prefix):
        raise RuntimeError("role_prefix is lower-case letters, digits and underscores")
    return prefix


def _earlier(name: str, sql: str) -> str:
    """The SQL `sql` of a migration of main's before this one: the function the downgrade puts
    back as that migration made it."""
    spec = importlib.util.spec_from_file_location(name, Path(__file__).with_name(f"{name}.py"))
    assert spec is not None and spec.loader is not None, name
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    found: object = getattr(module, sql)
    if not isinstance(found, str):
        raise TypeError(f"{name}.{sql} is not SQL")
    return found


def _make(signature: str, sql: str, caller: str) -> None:
    """A function made again (the login cannot replace one the definer owns, but may drop it
    from the schema it owns) and handed to the definer. Who may run it is set while the login
    owns it: the login holds the definer group without INHERIT, so after the hand-over its
    REVOKE and GRANT would change nothing."""
    definer = f"{_prefix()}daimon_data_definer"
    op.execute(f"DROP FUNCTION IF EXISTS {signature}")
    op.execute(sql)
    op.execute(f"REVOKE ALL ON FUNCTION {signature} FROM PUBLIC")
    op.execute(f"GRANT EXECUTE ON FUNCTION {signature} TO {caller}")
    op.execute(f"GRANT CREATE ON SCHEMA data TO {definer}")
    op.execute(f"ALTER FUNCTION {signature} OWNER TO {definer}")
    op.execute(f"REVOKE CREATE ON SCHEMA data FROM {definer}")


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    p = _prefix()
    _make(_STILL, _STILL_COPYING, f"{p}daimon_data_write")
    _make(_COVERAGE_FN, _COVERAGE, f"{p}daimon_data_read")


def downgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    p = _prefix()
    _make(_STILL, _earlier("0266_fair_order", "_STILL_COPYING"), f"{p}daimon_data_write")
    _make(_COVERAGE_FN, _earlier("0266_fair_order", "_COVERAGE"), f"{p}daimon_data_read")
