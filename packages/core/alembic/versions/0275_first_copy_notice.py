"""first_copy_notice: a read says part of its history is still being copied only while the first
copy of a source it reads has not reached its end.

`data.coverage()` answers `copying` from one fact, `data.still_copying(source)`, the one the
operator's status reads for its first copy: the source has had no inventory yet, or a recorded
room or thread is `scanning` (its first scan has not reached `scanned`, the state a room reads
in) or holds a no-access answer not yet confirmed. A room of the audience in its first scan,
or a thread under it, is such a room. What the copy does after that is catch-up and is not
told: a thread found and not yet read, a parent's archived listing, a pass for new messages, a
daily re-check. A thread found that the bot cannot read is `cannot`, by its own position. The
other three answers are as before.

It is a contract change: it replaces a function the previous release runs, with the same
signature and answers. The downgrade puts back the function as `fair_order` made it.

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

#: What the audience's rooms of each published, active `rooms` source owe, as four answers,
#: each decided room by room before they are put together, so one room's cause never hides
#: another's. `copying`: the source's first copy has not reached its end
#: (`data.still_copying`). A refused room, a parent with no access, and the threads under it
#: are `cannot` (and not also `hidden`); a scanned room or day a mark or its parent's mark
#: hides is `hidden`. A room of the audience with no position and no listing is not in the
#: copy (`absent`), and so is a parent held by a refusal that is not no-access, or a found
#: thread Discord refused: the copy has no answer for it yet.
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


def _make(sql: str) -> None:
    """The function made again (the login cannot replace one the definer owns, but may drop it
    from the schema it owns) and handed to the definer. Who may run it is set while the login
    owns it: the login holds the definer group without INHERIT, so after the hand-over its
    REVOKE and GRANT would change nothing."""
    p = _prefix()
    read, definer = f"{p}daimon_data_read", f"{p}daimon_data_definer"
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.execute(f"DROP FUNCTION IF EXISTS {_COVERAGE_FN}")
    op.execute(sql)
    op.execute(f"REVOKE ALL ON FUNCTION {_COVERAGE_FN} FROM PUBLIC")
    op.execute(f"GRANT EXECUTE ON FUNCTION {_COVERAGE_FN} TO {read}")
    op.execute(f"GRANT CREATE ON SCHEMA data TO {definer}")
    op.execute(f"ALTER FUNCTION {_COVERAGE_FN} OWNER TO {definer}")
    op.execute(f"REVOKE CREATE ON SCHEMA data FROM {definer}")


def upgrade() -> None:
    _make(_COVERAGE)


def downgrade() -> None:
    _make(_earlier("0266_fair_order", "_COVERAGE"))
