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
- `data.erasures_due()`: the workspaces with a row due, across workspaces, for the worker's
  loop; owned by the definer group, and only the write group may run it.

The table has row security on and forced: the write group reads, updates and deletes the rows
of the workspace its transaction names; the definer reads every row and only adds. It refuses
TRUNCATE and goes with its workspace.

The downgrade drops the table with the requests still waiting: their names stay in the copy
until an operator scrubs them (`daimon sources scrub`).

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

revision: str = "0272_erased_accounts"
down_revision: str | None = "0271_data_scrub"
branch_labels: str | None = None
depends_on: str | None = None

#: The tables this migration creates.
TABLES = ("erasures",)
#: The one function main's login may call, with its argument types as the catalogue names it.
ERASE = "data.erase_from_copies(uuid, text, text[], boolean)"
DUE = "data.erasures_due()"
#: Why a try was refused: stored days the scrub cannot search, sources that kept starting, or
#: batches Postgres kept aborting as deadlocks.
REFUSALS = ("old_copy", "busy", "stopped")

_TABLE = f"""CREATE TABLE data.erasures (
  tenant_id uuid NOT NULL REFERENCES tenants (id) ON UPDATE CASCADE ON DELETE CASCADE,
  person_key text NOT NULL,
  requested_at timestamptz NOT NULL DEFAULT now(),
  refused text CHECK (refused IN {REFUSALS!r}),
  try_at timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (tenant_id, person_key))"""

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
  END IF;
  RETURN true;
END $$"""

_DUE = """CREATE FUNCTION data.erasures_due() RETURNS SETOF uuid
  LANGUAGE sql STABLE SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
  SELECT DISTINCT tenant_id FROM data.erasures WHERE try_at <= now() $$"""

_WORKSPACE = "tenant_id = NULLIF(current_setting('daimon.tenant_id', true), '')::uuid"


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
    op.execute(f"CREATE POLICY definer_read ON data.erasures FOR SELECT TO {definer} USING (true)")
    op.execute(
        f"CREATE POLICY definer_add ON data.erasures FOR INSERT TO {definer} WITH CHECK (true)"
    )
    op.execute(
        "CREATE TRIGGER erasures_truncate BEFORE TRUNCATE ON data.erasures "
        "FOR EACH STATEMENT EXECUTE FUNCTION data.refuse_truncate('delete its rows')"
    )


def _functions(write: str, definer: str) -> None:
    """Both functions handed to the definer group, as `copy_work` hands over its listing. The
    hand-over moves the login's own right to the new owner, so the login's EXECUTE on
    `erase_from_copies` is granted after it, by the owner."""
    op.execute(_ERASE)
    op.execute(_DUE)
    for function in (ERASE, DUE):
        op.execute(f"REVOKE ALL ON FUNCTION {function} FROM PUBLIC")
    op.execute(f"GRANT EXECUTE ON FUNCTION {DUE} TO {write}")
    op.execute(f"GRANT CREATE ON SCHEMA data TO {definer}")
    for function in (ERASE, DUE):
        op.execute(f"ALTER FUNCTION {function} OWNER TO {definer}")
    op.execute(f"REVOKE CREATE ON SCHEMA data FROM {definer}")
    op.execute(f"SET LOCAL ROLE {definer}")
    op.execute(f"GRANT EXECUTE ON FUNCTION {ERASE} TO SESSION_USER")
    op.execute("RESET ROLE")


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    p = _prefix()
    write, definer = f"{p}daimon_data_write", f"{p}daimon_data_definer"
    _table(write, definer)
    _functions(write, definer)


def downgrade() -> None:
    """Drops both functions and the table with every request still waiting."""
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.execute(f"DROP FUNCTION {DUE}")
    op.execute(f"DROP FUNCTION {ERASE}")
    op.execute("DROP TABLE data.erasures")
