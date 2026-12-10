"""copy_work: what the copy of a source still has to do, and the numbered lease of its worker.

Per source, `data.source_work` holds the schedule (the first copy, the pass for new messages,
the daily re-check and where it got to, when to continue), why Discord refused the bot the
whole server (`server_cannot_read`, which stops the source until a run's server-wide questions
are answered again), how many channels that hold messages the server had at the last inventory
(`server_channels`), whether that inventory found every channel left out by the operator
(`all_excluded`), and a lease whose number rises at every take. Every write of a run
checks that number as its first statement, in its own transaction, so a run that lost its
lease commits nothing. Lease times are the database's
clock, so workers whose clocks disagree agree on who holds a lease; the number only goes up.

`data.copy_positions` keeps, per source and room, the last day committed in order, the
newest message a scan to the room's end proved copied, and where the room
stands: `scanning` (the first copy recorded it, or a scan started it), `scanned` (a scan reached
its newest message) or `cannot_read` (Discord said the bot has no access, with the reason). A
room that became `cannot_read` is `unconfirmed` until a server-wide question is answered: the
answer may have been the bot losing the whole server, and a refused question puts it back to
`scanning`. The first copy ends only once no room is `scanning` and every `scanned` room the
run's inventory lists reached the newest message listed. A `cannot_read` room's marks, and a
`cannot_read` thread's pending row, wait for it: the worker's listing of due sources does not
count them.
`data.pending_threads` keeps the threads a listing found that no scan has finished, with the
newest message the listing saw. `data.parent_listings` keeps, per thread parent, what its
listing of archived threads still owes: whether a full listing completed, the database's
clock read just before that listing's first request, whether the daily listing is due, and why
it is held. `data.day_marks` keeps the changes the chat process saw (an edit, a delete, a
deleted thread, a whole room) and the days Discord refused to read, each with a number from
`data.change_seq`: a read that took its own number later consumes only older marks.

`data.sources` gains `excluded`, the rooms the operator left out, and the publication
`started`, its new default: a source copies and takes marks while nobody reads it, until it is
published. `shadow` is that state's older name: its rows become `started`, and it stays
allowed so the previous release still runs; the store's read still shows only `published`.

`data.due_sources(_now)` lists ids across workspaces, for the worker's loop: a started or
published active source with a work row, a free lease (by the database's clock) and work due
(by `_now`, the schedule's clock, the database's when it is NULL). It is SECURITY DEFINER,
owned by the store's definer group, and only the write group may run it. Handing it over
uses SET on that group, which the store's upgrade lent the migration login.

Every new table carries its workspace and is deleted with its source. A copied source keeps its
id: the tables refuse a new one, because a day's record id derives from it. Each table has row
security on and forced with the write group's rule for the workspace the transaction names,
and refuses TRUNCATE (`data.refuse_truncate`).

It is a contract change only for `data.sources`'s publication: its check gains `started` and
keeps every value the previous release writes, and `shadow` rows move to `started`, which the
previous release never reads (its read shows only `published`). Everything else only adds.

Role names take the optional prefix of `data_store` (`alembic -x role_prefix=<p>`).

downgrade: destructive
schema: contract
"""

from __future__ import annotations

import re

from alembic import context, op

revision: str = "0259_copy_work"
down_revision: str | None = "0258_discord_rate_budget"
branch_labels: str | None = None
depends_on: str | None = None

#: The tables this migration creates, in the order they are made.
TABLES = ("source_work", "parent_listings", "copy_positions", "pending_threads", "day_marks")
#: The tables the definer's listing of due sources reads.
DUE_READS = ("source_work", "parent_listings", "pending_threads", "day_marks", "copy_positions")
FUNCTIONS = ("data.due_sources(timestamptz)", "data.refuse_lease_back()")
#: The kinds of mark this copy writes and settles (`daimon.core.directory.MarkKind`). Only they
#: make a source due: a later version's kind waits for that version's worker, and this one
#: reads it as owed (`daimon.data.copy.publication.read_marks`).
MARK_KINDS = "('edit', 'delete', 'thread_gone', 'room_edit', 'room_delete')"

#: Deleted with the source; a new id for a copied source is refused, since a day's record id
#: derives from its source's id and would no longer be found by the next read of that day.
_FK = (
    "FOREIGN KEY (source_id, tenant_id) REFERENCES data.sources (id, tenant_id)\n"
    "    ON UPDATE RESTRICT ON DELETE CASCADE"
)

_COLUMNS: tuple[str, ...] = (
    # The rooms an operator left out, by name or id: never read, never stored.
    "ALTER TABLE data.sources ADD COLUMN excluded text[] NOT NULL DEFAULT '{}'",
)

_TABLES: tuple[str, ...] = (
    f"""CREATE TABLE data.source_work (
  source_id uuid PRIMARY KEY,
  tenant_id uuid NOT NULL,
  first_copy boolean NOT NULL DEFAULT true,
  new_due_at timestamptz,
  rewalk_due_at timestamptz,
  rewalk_since date,
  rewalk_room text,
  rewalk_day date,
  lease_epoch bigint NOT NULL DEFAULT 0 CHECK (lease_epoch >= 0),
  lease_holder text,
  lease_until timestamptz,
  continue_at timestamptz,
  server_cannot_read text CHECK (server_cannot_read IN ('missing_access', 'missing_permissions')),
  server_channels integer NOT NULL DEFAULT 0 CHECK (server_channels >= 0),
  all_excluded boolean NOT NULL DEFAULT false,
  {_FK})""",
    f"""CREATE TABLE data.parent_listings (
  source_id uuid NOT NULL,
  tenant_id uuid NOT NULL,
  parent_id text NOT NULL,
  name text NOT NULL DEFAULT '',
  full_listed boolean NOT NULL DEFAULT false,
  listed_through timestamptz,
  due boolean NOT NULL DEFAULT false,
  held_reason text CHECK (held_reason IN ('refused', 'not_readable', 'paging_stuck')),
  held_since timestamptz,
  PRIMARY KEY (source_id, parent_id),
  {_FK})""",
    f"""CREATE TABLE data.copy_positions (
  source_id uuid NOT NULL,
  tenant_id uuid NOT NULL,
  room_key text NOT NULL,
  channel_id text NOT NULL,
  committed_day date,
  scanned_head text,
  state text NOT NULL DEFAULT 'scanning' CHECK (state IN ('scanning', 'scanned', 'cannot_read')),
  reason text CHECK (reason IN ('missing_access', 'missing_permissions')),
  CHECK ((state = 'cannot_read') = (reason IS NOT NULL)),
  unconfirmed boolean NOT NULL DEFAULT false CHECK (NOT unconfirmed OR state = 'cannot_read'),
  PRIMARY KEY (source_id, room_key),
  {_FK})""",
    "CREATE INDEX copy_positions_channel ON data.copy_positions (source_id, channel_id)",
    f"""CREATE TABLE data.pending_threads (
  source_id uuid NOT NULL,
  tenant_id uuid NOT NULL,
  thread_id text NOT NULL,
  parent_id text NOT NULL,
  name text NOT NULL,
  archived_at timestamptz,
  head text,
  PRIMARY KEY (source_id, thread_id),
  {_FK})""",
    "CREATE SEQUENCE data.change_seq",
    f"""CREATE TABLE data.day_marks (
  source_id uuid NOT NULL,
  tenant_id uuid NOT NULL,
  channel_id text NOT NULL,
  day date NOT NULL,
  kind text NOT NULL
    CHECK (kind IN {MARK_KINDS}),
  seq bigint NOT NULL DEFAULT nextval('data.change_seq'),
  walk_seq bigint,
  walked_through date,
  refused_at timestamptz,
  PRIMARY KEY (source_id, channel_id, kind, day),
  {_FK})""",
)

# The lease's number only goes up: one set back would let a run that lost its lease match it
# again and commit.
_LEASE_UP: tuple[str, ...] = (
    """CREATE FUNCTION data.refuse_lease_back() RETURNS trigger LANGUAGE plpgsql
  SET search_path = pg_catalog, pg_temp AS $$
BEGIN
  RAISE EXCEPTION USING MESSAGE = format('data.source_work.lease_epoch never goes back: a run '
    'holding lease %s would match again', NEW.lease_epoch);
END $$""",
    """CREATE TRIGGER source_work_lease_up BEFORE UPDATE ON data.source_work
  FOR EACH ROW WHEN (NEW.lease_epoch < OLD.lease_epoch)
  EXECUTE FUNCTION data.refuse_lease_back()""",
)

# Ids only, across workspaces: which sources may have work. The worker then opens a
# transaction in each one's workspace, checks Server history there and takes the lease there. A
# source copies whether or not it is readable yet: started or published. The lease is free by
# the database's clock; the schedule is due by `_now`. A mark on a room Discord said the bot
# cannot read is not due, nor a pending thread it cannot read: the pass for new messages, on its
# schedule, reads the room again, and a run reads the thread again.
_DUE = f"""CREATE FUNCTION data.due_sources(_now timestamptz DEFAULT NULL)
  RETURNS TABLE (tenant_id uuid, source_id uuid)
  LANGUAGE sql STABLE SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
  SELECT w.tenant_id, w.source_id
    FROM data.source_work w JOIN data.sources s ON s.id = w.source_id
   WHERE s.publication IN ('started', 'published') AND s.status = 'active'
     AND (w.lease_until IS NULL OR w.lease_until < now())
     AND (w.continue_at IS NULL OR w.continue_at <= coalesce(_now, now()))
     AND (w.first_copy OR w.new_due_at <= coalesce(_now, now())
          OR w.rewalk_due_at <= coalesce(_now, now()) OR w.rewalk_room IS NOT NULL
          OR EXISTS (SELECT 1 FROM data.parent_listings l WHERE l.source_id = w.source_id
                     AND (NOT l.full_listed OR l.due))
          OR EXISTS (SELECT 1 FROM data.day_marks m WHERE m.source_id = w.source_id
                     AND m.kind IN {MARK_KINDS} AND NOT EXISTS (SELECT 1 FROM data.copy_positions c
                                     WHERE c.source_id = m.source_id
                                       AND c.channel_id = m.channel_id
                                       AND c.state = 'cannot_read'))
          OR EXISTS (SELECT 1 FROM data.pending_threads p WHERE p.source_id = w.source_id
                     AND NOT EXISTS (SELECT 1 FROM data.copy_positions c
                                     WHERE c.source_id = p.source_id
                                       AND c.channel_id = p.thread_id
                                       AND c.state = 'cannot_read')))
   ORDER BY w.continue_at NULLS FIRST, w.source_id
$$"""

_WORKSPACE = "tenant_id = NULLIF(current_setting('daimon.tenant_id', true), '')::uuid"


def _prefix() -> str:
    prefix = context.get_x_argument(as_dictionary=True).get("role_prefix", "")
    if prefix and not re.fullmatch(r"[a-z][a-z0-9_]{0,24}", prefix):
        raise RuntimeError("role_prefix is lower-case letters, digits and underscores")
    return prefix


def _publication() -> None:
    """`started` joins the publications and becomes the default; `shadow` rows take it."""
    op.execute("ALTER TABLE data.sources DROP CONSTRAINT sources_publication_check")
    op.execute(
        "ALTER TABLE data.sources ADD CONSTRAINT sources_publication_check "
        "CHECK (publication IN ('started', 'shadow', 'published', 'retired'))"
    )
    op.execute("ALTER TABLE data.sources ALTER COLUMN publication SET DEFAULT 'started'")
    op.execute("UPDATE data.sources SET publication = 'started' WHERE publication = 'shadow'")


def _tables(p: str) -> None:
    write, definer = f"{p}daimon_data_write", f"{p}daimon_data_definer"
    for statement in _COLUMNS:
        op.execute(statement)
    for statement in _TABLES:
        op.execute(statement)
    for statement in _LEASE_UP:
        op.execute(statement)
    op.execute("REVOKE ALL ON FUNCTION data.refuse_lease_back() FROM PUBLIC")
    for table in TABLES:
        op.execute(f"ALTER TABLE data.{table} ENABLE ROW LEVEL SECURITY")
        op.execute(f"ALTER TABLE data.{table} FORCE ROW LEVEL SECURITY")
        op.execute(f"GRANT SELECT, INSERT, UPDATE, DELETE ON data.{table} TO {write}")
        op.execute(
            f"CREATE POLICY tenant_write ON data.{table} FOR ALL TO {write} "
            f"USING ({_WORKSPACE}) WITH CHECK ({_WORKSPACE})"
        )
        op.execute(
            f"CREATE TRIGGER {table}_truncate BEFORE TRUNCATE ON data.{table} "
            "FOR EACH STATEMENT EXECUTE FUNCTION data.refuse_truncate('delete its rows')"
        )
    op.execute(f"GRANT USAGE ON SEQUENCE data.change_seq TO {write}")
    for table in DUE_READS:
        op.execute(f"GRANT SELECT ON data.{table} TO {definer}")
        op.execute(
            f"CREATE POLICY definer_read ON data.{table} FOR SELECT TO {definer} USING (true)"
        )


def _due(p: str) -> None:
    write, definer = f"{p}daimon_data_write", f"{p}daimon_data_definer"
    op.execute(_DUE)
    # Who may run it is set while the login owns it: the login holds the definer group without
    # INHERIT, so after the hand-over its REVOKE and GRANT would change nothing. The hand-over
    # carries the rights to the new owner.
    op.execute("REVOKE ALL ON FUNCTION data.due_sources(timestamptz) FROM PUBLIC")
    op.execute(f"GRANT EXECUTE ON FUNCTION data.due_sources(timestamptz) TO {write}")
    op.execute(f"GRANT CREATE ON SCHEMA data TO {definer}")
    op.execute(f"ALTER FUNCTION data.due_sources(timestamptz) OWNER TO {definer}")
    op.execute(f"REVOKE CREATE ON SCHEMA data FROM {definer}")


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    p = _prefix()
    _publication()
    _tables(p)
    _due(p)


def downgrade() -> None:
    """Drops the function and the tables with their rows (every lease, position, pending
    thread, listing debt and mark), and the left-out list. `started` rows become `shadow` again
    under the previous check."""
    op.execute("SET LOCAL lock_timeout = '5s'")
    for table in reversed(TABLES):
        op.execute(f"DROP TABLE data.{table}")
    for function in FUNCTIONS:
        op.execute(f"DROP FUNCTION {function}")
    op.execute("DROP SEQUENCE data.change_seq")
    op.execute("ALTER TABLE data.sources DROP COLUMN excluded")
    op.execute("ALTER TABLE data.sources DROP CONSTRAINT sources_publication_check")
    op.execute("UPDATE data.sources SET publication = 'shadow' WHERE publication = 'started'")
    op.execute(
        "ALTER TABLE data.sources ADD CONSTRAINT sources_publication_check "
        "CHECK (publication IN ('shadow', 'published', 'retired'))"
    )
    op.execute("ALTER TABLE data.sources ALTER COLUMN publication SET DEFAULT 'shadow'")
