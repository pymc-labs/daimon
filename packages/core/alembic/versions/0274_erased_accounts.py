"""erased_accounts: an erased account's name waits here until the copy worker takes it out.

When a person erases their account, main's purge (`daimon.core.purge.purge_account`) calls
`data.erase_from_copies` in its own transaction, once for each workspace where the account
has a Discord identity, so the request commits or rolls back with the erasure:

- `data.erasures`: one row per workspace and person key, waiting for the copy worker: when it
  was asked, why its last try was refused (`old_copy`, `busy` or `stopped`) and when to try
  again. The worker scrubs the person from the workspace's copied days, puts "an erased
  account" in place of them as a change's maker in the change journal, and deletes the row;
  the key then stays only in the workspace's tombstones. While the row waits, the copy renders
  the person as it renders a tombstone's, so a source started meanwhile never stores the name
  (`daimon.data.store.gate`).
- `data.erase_from_copies(workspace, guild, people, record)`: whether the workspace has ever
  started a copy (it has a row in `data.sources`, in any state); with `record`, a waiting row
  for each of `people` too, kept once however often it is asked. A workspace that never
  started a copy keeps nothing. Before it answers no to a request, it takes the lock
  `daimon sources start` takes for the server (`guild`) and looks again, so a start and an
  erasure are ordered: an erasure that commits after a start always leaves its rows. It takes
  no lock the copy holds. It is SECURITY DEFINER, owned by the store's definer group, and its
  EXECUTE is held by the migration login alone, which is main's login: the one object of the
  store main calls. Main's login owns the schema; row security, forced, keeps it off the rows.
  With `record`, it also moves the workspace's erasure generation.
- `data.erasure_generations`: one number per workspace, which each purge that records a request
  moves up in its own transaction and nothing moves down; a workspace without a row is at 0.
  A read takes it when it opens and again at its release, and refuses what it read when it
  moved, so a request committed while a read runs refuses that read even when the worker has
  already taken it (`daimon.data.store.read`).
- `data.erasures_due()`: the workspaces with a row due, across workspaces, for the worker's
  loop; owned by the definer group, and only the write group may run it.
- `data.erasure_days(workspace, people)`: the one lookup of the days an erasure touches: each
  stored day that names one of `people` (`named`, the days the scrub rewrites), and, while
  `people` is not empty, each day with words whose people were never recorded (stored before
  they were kept, or left by a purge that stopped part way), which no lookup by key can clear.
  `data.withheld_days(workspace)` is that lookup for the workspace's waiting requests, and
  `data.withheld_here()` for the read context's workspace, the one the reader may run: worked
  out once a statement, for the workspace, then kept to the days of the context's
  expressions. `records_unready` indexes the days with words whose people were not recorded.
- `erasure_withheld`: a restrictive row rule of the reader's on `data.records`, so every view
  that reads it (`records_v`, `chunks_v`, `chunk_search_v`) keeps it to the days no waiting
  request withholds, from the request's commit, as a hiding mark keeps a day.
- `data.erasure_hides()`: whether the read context's rooms hold a withheld day, for the read's
  "hidden for now" notice: by place, whatever the read asks for.
- `data.erasures.blocked`: the sources whose days stopped the last try (`old_copy`), with
  their counts, for the status's remedy.
- `change_journal_maker`: a change journal row written for a person with a waiting request or
  a tombstone is written with "an erased account" as its maker. The trigger holds the
  workspace's erasure lock shared (`data.erasure_lock`) until its transaction ends; the copy
  worker takes it exclusively and lets it go before it rewrites a person's rows, so every row
  written before the request has committed and is rewritten, and every row after is written
  with "an erased account": none is left with the key.

The table has row security on and forced: the write group reads, updates and deletes the rows
of the workspace its transaction names; the definer reads every row and only adds. It refuses
TRUNCATE and goes with its workspace; so does `data.erasure_generations`, which the write
group reads for its workspace and the definer alone writes. The definer group reads `data.records`,
`data.record_people` and `data.tombstones` for the lookup and the trigger.

The downgrade drops the trigger, the row rule, the index, the functions and the tables with
the requests still waiting: their names stay in the copy, readable again, until an operator
scrubs them (`daimon sources scrub`).

It only adds, but lends the definer group CREATE on the existing schema for the hand-over and
grants as that group, so it is a contract change by the check's reading; the previous release
uses nothing it changes.

Role names take the optional prefix of `data_store` (`alembic -x role_prefix=<p>`).

downgrade: destructive
schema: contract
"""

from __future__ import annotations

import re

from alembic import context, op

revision: str = "0274_erased_accounts"
down_revision: str | None = "0273_main_facts_age"
branch_labels: str | None = None
depends_on: str | None = None

#: The tables this migration creates.
TABLES = ("erasures", "erasure_generations")
#: The one function main's login may call, with its argument types as the catalogue names it.
ERASE = "data.erase_from_copies(uuid, text, text[], boolean)"
DUE = "data.erasures_due()"
DAYS = "data.erasure_days(uuid, text[])"
WITHHELD = "data.withheld_days(uuid)"
HERE = "data.withheld_here()"
HIDES = "data.erasure_hides()"
LOCK = "data.erasure_lock(uuid)"
MAKER = "data.journal_maker()"
#: The maker the journal's trigger writes, as `daimon.core.changes.ERASED_MAKER` names it.
ERASED_MAKER = "an erased account"
#: What the definer group reads, every row, for the lookup and the journal's trigger.
DEFINER_READS = ("records", "record_people", "tombstones")
#: Why a try was refused: stored days the scrub cannot search, sources that kept starting, or
#: batches Postgres kept aborting as deadlocks.
REFUSALS = ("old_copy", "busy", "stopped")

_TABLE = f"""CREATE TABLE data.erasures (
  tenant_id uuid NOT NULL REFERENCES tenants (id) ON UPDATE CASCADE ON DELETE CASCADE,
  person_key text NOT NULL,
  requested_at timestamptz NOT NULL DEFAULT now(),
  refused text CHECK (refused IN {REFUSALS!r}),
  try_at timestamptz NOT NULL DEFAULT now(),
  blocked jsonb,
  PRIMARY KEY (tenant_id, person_key))"""
_GENERATIONS = """CREATE TABLE data.erasure_generations (
  tenant_id uuid PRIMARY KEY REFERENCES tenants (id) ON UPDATE CASCADE ON DELETE CASCADE,
  generation bigint NOT NULL CHECK (generation > 0))"""
#: A generation set back would let a read opened at the lower value release again.
_BACK = """CREATE FUNCTION data.refuse_erasure_back() RETURNS trigger LANGUAGE plpgsql
  SET search_path = pg_catalog, pg_temp AS $$
BEGIN
  RAISE EXCEPTION USING MESSAGE = format('data.%s never goes back: a read opened at '
    'generation %s would release again', TG_TABLE_NAME, NEW.generation);
END $$"""
_UP = """CREATE TRIGGER erasure_generations_up BEFORE UPDATE ON data.erasure_generations
  FOR EACH ROW WHEN (NEW.generation < OLD.generation) EXECUTE FUNCTION data.refuse_erasure_back()"""
#: The days the lookup's second branch scans, while a request waits.
_UNREADY = """CREATE INDEX records_unready ON data.records (tenant_id)
  WHERE body <> '[]'::jsonb AND people_rev IS DISTINCT FROM revision"""

#: The first look needs no lock: a workspace with a source answers yes whatever a start does.
#: Only a workspace with none takes the start's lock and looks again.
_ERASE = """CREATE FUNCTION data.erase_from_copies(
    workspace uuid, guild text, people text[], record boolean)
  RETURNS boolean LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
BEGIN
  IF NOT EXISTS (SELECT 1 FROM data.sources WHERE tenant_id = workspace) THEN
    IF NOT record THEN
      RETURN false;
    END IF;
    PERFORM pg_advisory_xact_lock(hashtextextended('daimon.sources:' || guild, 0));
    IF NOT EXISTS (SELECT 1 FROM data.sources WHERE tenant_id = workspace) THEN
      RETURN false;
    END IF;
  END IF;
  IF record THEN
    INSERT INTO data.erasures (tenant_id, person_key)
      SELECT workspace, p FROM unnest(people) AS p ON CONFLICT DO NOTHING;
    INSERT INTO data.erasure_generations AS g (tenant_id, generation) VALUES (workspace, 1)
      ON CONFLICT (tenant_id) DO UPDATE SET generation = g.generation + 1;
  END IF;
  RETURN true;
END $$"""

_DUE = """CREATE FUNCTION data.erasures_due() RETURNS SETOF uuid
  LANGUAGE sql STABLE SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
  SELECT DISTINCT tenant_id FROM data.erasures WHERE try_at <= now() $$"""

#: The one lookup. A day with words whose people were not built for its revision cannot be
#: cleared by key: it is withheld whole while any request waits (the second branch alone).
_DAYS = """CREATE FUNCTION data.erasure_days(workspace uuid, people text[])
  RETURNS TABLE (record_id uuid, named boolean)
  LANGUAGE sql STABLE SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
  SELECT p.record_id, true FROM data.record_people p
   WHERE p.tenant_id = workspace AND p.person_key = ANY (people)
  UNION
  SELECT r.id, false FROM data.records r
   WHERE r.tenant_id = workspace AND cardinality(people) > 0 AND r.body <> '[]'::jsonb
     AND r.people_rev IS DISTINCT FROM r.revision $$"""

_WITHHELD = """CREATE FUNCTION data.withheld_days(workspace uuid) RETURNS SETOF uuid
  LANGUAGE sql STABLE SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
  SELECT d.record_id FROM data.erasure_days(workspace, ARRAY(
    SELECT e.person_key FROM data.erasures e WHERE e.tenant_id = workspace)) AS d $$"""

#: A row rule's function runs with the reader's rights: the reader may ask only of its own
#: context's workspace, and is told only of days whose expression its context names. The set
#: is worked out once, for the workspace, and only then kept to those days: a definer function
#: is not inlined, so one given a row's workspace would run once a row. The context's
#: expressions are read once too, as a subquery: a function call in the filter runs once a row.
_HERE = """CREATE FUNCTION data.withheld_here() RETURNS SETOF uuid
  LANGUAGE sql STABLE SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
  SELECT r.id FROM data.withheld_days((SELECT data.ctx_workspace())) AS w(d)
    JOIN data.records r ON r.id = w.d
   WHERE r.acl = ANY ((SELECT data.ctx_acls())::integer[]) $$"""

#: A withheld day of a room of the read's audience, or of a thread of one: the notice is the
#: place's, so a read for the name and a read for any word say the same.
_HIDES = """CREATE FUNCTION data.erasure_hides() RETURNS boolean
  LANGUAGE plpgsql STABLE SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
DECLARE c data.read_contexts := data.ctx_row();
BEGIN
  IF c.pid IS NULL THEN RETURN false; END IF;
  RETURN EXISTS (
    SELECT 1 FROM data.records d JOIN data.sources s ON s.id = d.source_id
     WHERE d.tenant_id = c.tenant_id AND s.publication = 'published' AND s.status = 'active'
       AND d.id IN (SELECT data.withheld_days(c.tenant_id))
       AND (d.payload ->> 'room' = ANY (c.rooms)
            OR regexp_replace(d.payload ->> 'room', '/[^/]+$', '') = ANY (c.rooms)));
END $$"""

_LOCK = """CREATE FUNCTION data.erasure_lock(workspace uuid) RETURNS bigint
  LANGUAGE sql IMMUTABLE SET search_path = pg_catalog, pg_temp AS $$
  SELECT hashtextextended('daimon.erasures:' || workspace::text, 0) $$"""

_MAKER = f"""CREATE FUNCTION data.journal_maker() RETURNS trigger
  LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
BEGIN
  PERFORM pg_advisory_xact_lock_shared(data.erasure_lock(NEW.tenant_id));
  IF EXISTS (SELECT 1 FROM data.tombstones t
              WHERE t.tenant_id = NEW.tenant_id AND t.person_key = NEW.maker)
     OR EXISTS (SELECT 1 FROM data.erasures e
                 WHERE e.tenant_id = NEW.tenant_id AND e.person_key = NEW.maker) THEN
    NEW.maker := '{ERASED_MAKER}';
  END IF;
  RETURN NEW;
END $$"""
_MAKER_TRIGGER = f"""CREATE TRIGGER change_journal_maker BEFORE INSERT ON public.change_journal
  FOR EACH ROW EXECUTE FUNCTION {MAKER}"""

_WORKSPACE = "tenant_id = NULLIF(current_setting('daimon.tenant_id', true), '')::uuid"
_NOT_WITHHELD = "records.id NOT IN (SELECT data.withheld_here())"


def _prefix() -> str:
    prefix = context.get_x_argument(as_dictionary=True).get("role_prefix", "")
    if prefix and not re.fullmatch(r"[a-z][a-z0-9_]{0,24}", prefix):
        raise RuntimeError("role_prefix is lower-case letters, digits and underscores")
    return prefix


def _table(write: str, definer: str) -> None:
    op.execute(_TABLE)
    op.execute("ALTER TABLE data.erasures ENABLE ROW LEVEL SECURITY")
    op.execute("ALTER TABLE data.erasures FORCE ROW LEVEL SECURITY")
    op.execute(f"GRANT SELECT, UPDATE, DELETE ON data.erasures TO {write}")
    op.execute(
        f"CREATE POLICY tenant_write ON data.erasures FOR ALL TO {write} "
        f"USING ({_WORKSPACE}) WITH CHECK ({_WORKSPACE})"
    )
    op.execute(f"GRANT SELECT, INSERT ON data.erasures TO {definer}")
    op.execute(_GENERATIONS)
    op.execute("ALTER TABLE data.erasure_generations ENABLE ROW LEVEL SECURITY")
    op.execute("ALTER TABLE data.erasure_generations FORCE ROW LEVEL SECURITY")
    op.execute(f"GRANT SELECT ON data.erasure_generations TO {write}")
    op.execute(
        f"CREATE POLICY tenant_read ON data.erasure_generations FOR SELECT TO {write} "
        f"USING ({_WORKSPACE})"
    )
    op.execute(f"GRANT SELECT, INSERT, UPDATE ON data.erasure_generations TO {definer}")
    op.execute(
        f"CREATE POLICY definer_move ON data.erasure_generations FOR ALL TO {definer} "
        "USING (true) WITH CHECK (true)"
    )
    for statement in (_BACK, _UP):
        op.execute(statement)
    op.execute("REVOKE ALL ON FUNCTION data.refuse_erasure_back() FROM PUBLIC")
    op.execute(
        "CREATE TRIGGER erasure_generations_truncate BEFORE TRUNCATE ON data.erasure_generations "
        "FOR EACH STATEMENT EXECUTE FUNCTION data.refuse_truncate('its rows go only with their "
        "workspace')"
    )
    op.execute(f"CREATE POLICY definer_read ON data.erasures FOR SELECT TO {definer} USING (true)")
    op.execute(
        f"CREATE POLICY definer_add ON data.erasures FOR INSERT TO {definer} WITH CHECK (true)"
    )
    op.execute(
        "CREATE TRIGGER erasures_truncate BEFORE TRUNCATE ON data.erasures "
        "FOR EACH STATEMENT EXECUTE FUNCTION data.refuse_truncate('delete its rows')"
    )
    for table in DEFINER_READS:
        op.execute(f"GRANT SELECT ON data.{table} TO {definer}")
        op.execute(
            f"CREATE POLICY definer_read ON data.{table} FOR SELECT TO {definer} USING (true)"
        )


def _reads(view_owner: str) -> None:
    """The records' restrictive rule keeps every view to the days no request withholds."""
    op.execute(_UNREADY)
    op.execute(
        f"CREATE POLICY erasure_withheld ON data.records AS RESTRICTIVE FOR SELECT "
        f"TO {view_owner} USING ({_NOT_WITHHELD})"
    )


def _functions(write: str, read: str, definer: str) -> None:
    """The functions handed to the definer group, as `copy_work` hands over its listing; the
    trigger is made while the login still owns its function. The hand-over moves the login's
    own right to the new owner, so the login's EXECUTE on `erase_from_copies` is granted after
    it, by the owner."""
    owned = (ERASE, DUE, DAYS, WITHHELD, HERE, HIDES, LOCK, MAKER)
    made = (_ERASE, _DUE, _DAYS, _WITHHELD, _HERE, _HIDES, _LOCK, _MAKER, _MAKER_TRIGGER)
    for statement in made:
        op.execute(statement)
    for function in owned:
        op.execute(f"REVOKE ALL ON FUNCTION {function} FROM PUBLIC")
    for function, callers in (
        (DUE, (write,)),
        (DAYS, (write,)),
        (HERE, (read,)),
        (HIDES, (read,)),
        (LOCK, (write,)),
    ):
        op.execute(f"GRANT EXECUTE ON FUNCTION {function} TO {', '.join(callers)}")
    op.execute(f"GRANT CREATE ON SCHEMA data TO {definer}")
    for function in owned:
        op.execute(f"ALTER FUNCTION {function} OWNER TO {definer}")
    op.execute(f"REVOKE CREATE ON SCHEMA data FROM {definer}")
    op.execute(f"SET LOCAL ROLE {definer}")
    op.execute(f"GRANT EXECUTE ON FUNCTION {ERASE} TO SESSION_USER")
    op.execute("RESET ROLE")


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    p = _prefix()
    write, read = f"{p}daimon_data_write", f"{p}daimon_data_read"
    view_owner, definer = f"{p}daimon_data_view_owner", f"{p}daimon_data_definer"
    _table(write, definer)
    _functions(write, read, definer)
    _reads(view_owner)


def downgrade() -> None:
    """Drops the trigger, the row rule, the functions, the definer's reads and the table with
    every request still waiting."""
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.execute("DROP TRIGGER change_journal_maker ON public.change_journal")
    op.execute("DROP POLICY erasure_withheld ON data.records")
    op.execute("DROP INDEX data.records_unready")
    for function in (MAKER, LOCK, HIDES, HERE, WITHHELD, DAYS, DUE, ERASE):
        op.execute(f"DROP FUNCTION {function}")
    for table in DEFINER_READS:
        op.execute(f"DROP POLICY definer_read ON data.{table}")
        op.execute(f"REVOKE SELECT ON data.{table} FROM {_prefix()}daimon_data_definer")
    op.execute("DROP TABLE data.erasure_generations")
    op.execute("DROP FUNCTION data.refuse_erasure_back()")
    op.execute("DROP TABLE data.erasures")
