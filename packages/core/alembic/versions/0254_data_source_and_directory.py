"""data_source_and_directory: a source's runs and cursor, and the directory of who reads each room.

`data.sync_state` keeps a source's typed, versioned cursor and `data.runs` one row per run of
the source, both written by the store's write group under its row rule for the workspace the
transaction names, and both deleted with their source.

The directory tables hold what a chat process publishes about each room: the workspace
(`dir_workspaces`), each room and until when its answer holds (`dir_rooms`), the people it
lists (`dir_room_readers`, with the time a late joiner's history starts), the populations it
is open to without listing them (`dir_room_unlisted`) and the facts of each person
(`dir_people`). Every row carries its workspace and is deleted with it by a foreign key.

Row security is on and forced on every directory table, with a row rule keyed by the
workspace the transaction names for the app's group and for no other role. So no role but
that group reads or writes any of their rows, the tables' owner included. Row security binds
rows only: it does not stop the owner's TRUNCATE or its DDL (ALTER, DROP, DISABLE TRIGGER).
A TRUNCATE would remove rows without moving the count below, so the store's
`data.refuse_truncate()` refuses it on every directory table, also when a cascade reaches
one, naming what to do instead; DDL stays the migration's.

`dir_generations` counts, per workspace, every change of who reads what: a row added,
removed or re-keyed, and an answer whose freshness is shortened. A refresh that extends
freshness, or a room's new name, moves nothing. A read context built at an older count is
stale (`data.ctx_row`, whose definer group reads this table). The count only goes up, like
the store's content epoch: a trigger refuses a lower value, and its row is deleted only with
its workspace, so a read made stale never matches again.

Only a member of the app's group moves the count, and not the tables' owner or a member of
it. A foreign key's cascade runs the triggers as the tables' owner from Postgres 18 and,
before it, as the user who deleted the parent row. When main's login or the owner deletes a
workspace, neither writes a count, which would name a workspace no longer there. When the
store's login deletes a room, the room's own row has moved the count. A role that both
deletes workspaces and belongs to the app's group would write a count during the cascade,
which the foreign key may refuse; the store's login may not delete a workspace, and main's
login belongs to no group of the store's.

The store's login may still raise the count itself, which only makes reads stale; it can
neither lower it nor delete its row. Beyond that, the count guards against the races of the
store's own code, not against SQL sent on purpose, the same trust as the workspace views of
main's tables: a process that holds the store's login is trusted. Taking its right to write
the count (the bumps in definer functions, the login reading the count only) is a later
change.

Role names take the optional prefix of `data_store` (`alembic -x role_prefix=<p>`).

downgrade: destructive
schema: expand
"""

from __future__ import annotations

import re

from alembic import context, op

revision: str = "0254_data_source_and_directory"
down_revision: str | None = "0253_data_store"
branch_labels: str | None = None
depends_on: str | None = None

#: The source tables of the store, written by its write group.
SOURCE_TABLES = ("data.sync_state", "data.runs")
#: The directory tables, in `public` beside the tables of main's they describe, written by the
#: app's group. `dir_generations` is last: the definer group reads it too.
DIRECTORY_TABLES = (
    "dir_workspaces",
    "dir_rooms",
    "dir_room_readers",
    "dir_room_unlisted",
    "dir_people",
    "dir_generations",
)
#: The tables whose rows the app's group deletes: all but the count. A count's row goes only
#: with its workspace, by the foreign key; one the store's login deleted would set the count
#: back to its first.
DELETED_BY_APP = (
    "dir_workspaces",
    "dir_rooms",
    "dir_room_readers",
    "dir_room_unlisted",
    "dir_people",
)
#: The directory's trigger functions. A TRUNCATE is refused by the store's
#: `data.refuse_truncate()`.
FUNCTIONS = ("public.dir_bump_generation()", "public.dir_refuse_generation_back()")

_SOURCE: tuple[str, ...] = (
    """CREATE TABLE data.sync_state (
  source_id uuid PRIMARY KEY,
  tenant_id uuid NOT NULL,
  cursor jsonb NOT NULL DEFAULT '{}',
  cursor_version integer NOT NULL DEFAULT 1,
  last_sync_at timestamptz,
  FOREIGN KEY (source_id, tenant_id) REFERENCES data.sources (id, tenant_id)
    ON UPDATE CASCADE ON DELETE CASCADE)""",
    """CREATE TABLE data.runs (
  id uuid PRIMARY KEY,
  tenant_id uuid NOT NULL,
  source_id uuid NOT NULL,
  started_at timestamptz NOT NULL,
  finished_at timestamptz,
  status text NOT NULL CHECK (status IN ('running', 'ok', 'error')),
  error text,
  counts jsonb NOT NULL DEFAULT '{}',
  FOREIGN KEY (source_id, tenant_id) REFERENCES data.sources (id, tenant_id)
    ON UPDATE CASCADE ON DELETE CASCADE)""",
    "CREATE INDEX runs_source ON data.runs (source_id, started_at DESC)",
)

_DIRECTORY: tuple[str, ...] = (
    """CREATE TABLE public.dir_workspaces (
  tenant_id uuid PRIMARY KEY REFERENCES tenants (id) ON UPDATE CASCADE ON DELETE CASCADE,
  name text NOT NULL,
  read_at timestamptz NOT NULL,
  valid_until timestamptz NOT NULL)""",
    """CREATE TABLE public.dir_rooms (
  tenant_id uuid NOT NULL REFERENCES tenants (id) ON UPDATE CASCADE ON DELETE CASCADE,
  room_key text NOT NULL,
  name text NOT NULL DEFAULT '',
  kind text NOT NULL,
  read_at timestamptz NOT NULL,
  valid_until timestamptz NOT NULL,
  PRIMARY KEY (tenant_id, room_key))""",
    """CREATE TABLE public.dir_room_readers (
  tenant_id uuid NOT NULL,
  room_key text NOT NULL,
  identity_key text NOT NULL,
  origin text NOT NULL CHECK (origin IN ('home', 'guest', 'external', 'app', 'unknown')),
  via text NOT NULL,
  history_from timestamptz,
  PRIMARY KEY (tenant_id, room_key, identity_key),
  FOREIGN KEY (tenant_id, room_key) REFERENCES public.dir_rooms (tenant_id, room_key)
    ON UPDATE CASCADE ON DELETE CASCADE)""",
    "CREATE INDEX dir_room_readers_identity ON public.dir_room_readers (tenant_id, identity_key)",
    """CREATE TABLE public.dir_room_unlisted (
  tenant_id uuid NOT NULL,
  room_key text NOT NULL,
  population text NOT NULL CHECK (population IN ('workspace_full_members')),
  PRIMARY KEY (tenant_id, room_key, population),
  FOREIGN KEY (tenant_id, room_key) REFERENCES public.dir_rooms (tenant_id, room_key)
    ON UPDATE CASCADE ON DELETE CASCADE)""",
    """CREATE TABLE public.dir_people (
  tenant_id uuid NOT NULL REFERENCES tenants (id) ON UPDATE CASCADE ON DELETE CASCADE,
  identity_key text NOT NULL,
  name text NOT NULL DEFAULT '',
  origin text NOT NULL CHECK (origin IN ('home', 'guest', 'external', 'app', 'unknown')),
  read_at timestamptz NOT NULL,
  valid_until timestamptz NOT NULL,
  PRIMARY KEY (tenant_id, identity_key))""",
    # Deleted with its workspace: the cascade that deletes the workspace's other rows writes no
    # count for it (see the trigger function). A workspace without a row is at its first
    # count, 1; a row is written only by a move, so it starts above that.
    """CREATE TABLE public.dir_generations (
  tenant_id uuid PRIMARY KEY REFERENCES tenants (id) ON UPDATE CASCADE ON DELETE CASCADE,
  generation bigint NOT NULL CHECK (generation > 1))""",
)

# A room or a person added or removed, re-keyed, or given another kind or origin moves the
# count; so does an answer that now holds for less time. A refresh that extends freshness, or
# a new name, moves nothing: an audience built on the old answer expires no later than it.
# Any change of a listed reader or a population moves it.
_TRIGGERS: tuple[str, ...] = (
    """CREATE TRIGGER dir_rooms_generation AFTER INSERT OR DELETE ON public.dir_rooms
  FOR EACH ROW EXECUTE FUNCTION public.dir_bump_generation()""",
    """CREATE TRIGGER dir_rooms_changed AFTER UPDATE ON public.dir_rooms FOR EACH ROW
  WHEN ((OLD.tenant_id, OLD.room_key, OLD.kind) IS DISTINCT FROM
        (NEW.tenant_id, NEW.room_key, NEW.kind) OR NEW.valid_until < OLD.valid_until)
  EXECUTE FUNCTION public.dir_bump_generation()""",
    """CREATE TRIGGER dir_room_readers_generation AFTER INSERT OR UPDATE OR DELETE
  ON public.dir_room_readers FOR EACH ROW EXECUTE FUNCTION public.dir_bump_generation()""",
    """CREATE TRIGGER dir_room_unlisted_generation AFTER INSERT OR UPDATE OR DELETE
  ON public.dir_room_unlisted FOR EACH ROW EXECUTE FUNCTION public.dir_bump_generation()""",
    """CREATE TRIGGER dir_people_generation AFTER INSERT OR DELETE ON public.dir_people
  FOR EACH ROW EXECUTE FUNCTION public.dir_bump_generation()""",
    """CREATE TRIGGER dir_people_changed AFTER UPDATE ON public.dir_people FOR EACH ROW
  WHEN ((OLD.tenant_id, OLD.identity_key, OLD.origin) IS DISTINCT FROM
        (NEW.tenant_id, NEW.identity_key, NEW.origin) OR NEW.valid_until < OLD.valid_until)
  EXECUTE FUNCTION public.dir_bump_generation()""",
    # The count only goes up: one set back would let a read worked out at the lower value
    # match again. A workspace moved to a new id keeps its count.
    """CREATE TRIGGER dir_generations_up BEFORE UPDATE ON public.dir_generations FOR EACH ROW
  WHEN (NEW.generation < OLD.generation) EXECUTE FUNCTION public.dir_refuse_generation_back()""",
)

_WORKSPACE = "tenant_id = NULLIF(current_setting('daimon.tenant_id', true), '')::uuid"


def _prefix() -> str:
    prefix = context.get_x_argument(as_dictionary=True).get("role_prefix", "")
    if prefix and not re.fullmatch(r"[a-z][a-z0-9_]{0,24}", prefix):
        raise RuntimeError("role_prefix is lower-case letters, digits and underscores")
    return prefix


def _source_tables(p: str) -> None:
    write = f"{p}daimon_data_write"
    for statement in _SOURCE:
        op.execute(statement)
    for table in SOURCE_TABLES:
        op.execute(f"ALTER TABLE {table} ENABLE ROW LEVEL SECURITY")
        op.execute(f"ALTER TABLE {table} FORCE ROW LEVEL SECURITY")
        op.execute(f"GRANT SELECT, INSERT, UPDATE, DELETE ON {table} TO {write}")
        op.execute(
            f"CREATE POLICY tenant_write ON {table} FOR ALL TO {write} "
            f"USING ({_WORKSPACE}) WITH CHECK ({_WORKSPACE})"
        )


def _directory_tables(p: str) -> None:
    app, definer = f"{p}daimon_app", f"{p}daimon_data_definer"
    for statement in _DIRECTORY:
        op.execute(statement)
    # The count moves only for a member of the app's group (the store's login), never for the
    # tables' owner or a member of it (a superuser is one), nor for a role without the group:
    # main's login, which may hold every right on main's schema, deletes a workspace without
    # writing a count for it. A cascade runs as the owner from Postgres 18, and as the user
    # who started it before 18; a room deleted by the store's login has moved the count with
    # its own row. It names every object by its schema and searches only pg_catalog, then
    # pg_temp.
    op.execute(
        f"""CREATE FUNCTION public.dir_bump_generation() RETURNS trigger LANGUAGE plpgsql
  SET search_path = pg_catalog, pg_temp AS $$
DECLARE t uuid;
BEGIN
  IF NOT coalesce((SELECT pg_has_role('{app}', 'USAGE')
                          AND NOT pg_has_role(c.relowner, 'MEMBER')
                     FROM pg_class c JOIN pg_namespace s ON s.oid = c.relnamespace
                    WHERE s.nspname = 'public' AND c.relname = 'dir_generations'),
                  false) THEN
    RETURN NULL;
  END IF;
  IF TG_OP = 'DELETE' THEN t := OLD.tenant_id; ELSE t := NEW.tenant_id; END IF;
  INSERT INTO public.dir_generations AS g (tenant_id, generation) VALUES (t, 2)
  ON CONFLICT (tenant_id) DO UPDATE SET generation = g.generation + 1;
  RETURN NULL;
END $$"""
    )
    op.execute("REVOKE ALL ON FUNCTION public.dir_bump_generation() FROM PUBLIC")
    op.execute(
        """CREATE FUNCTION public.dir_refuse_generation_back() RETURNS trigger LANGUAGE plpgsql
  SET search_path = pg_catalog, pg_temp AS $$
BEGIN
  RAISE EXCEPTION USING MESSAGE = format('public.%s never goes back: a read worked out at '
    'generation %s would match again', TG_TABLE_NAME, NEW.generation);
END $$"""
    )
    op.execute("REVOKE ALL ON FUNCTION public.dir_refuse_generation_back() FROM PUBLIC")
    for statement in _TRIGGERS:
        op.execute(statement)
    # A TRUNCATE runs no row trigger, so it would remove rows without moving the count. The
    # store's function, owned by this login, names the table and what to do instead.
    for table in DELETED_BY_APP:
        op.execute(
            f"CREATE TRIGGER {table}_truncate BEFORE TRUNCATE ON public.{table} "
            "FOR EACH STATEMENT EXECUTE FUNCTION "
            "data.refuse_truncate('delete its rows, which moves the directory''s generation')"
        )
    op.execute(
        "CREATE TRIGGER dir_generations_truncate BEFORE TRUNCATE ON public.dir_generations "
        "FOR EACH STATEMENT EXECUTE FUNCTION "
        "data.refuse_truncate('its rows go only with their workspace')"
    )
    for table in DIRECTORY_TABLES:
        op.execute(f"ALTER TABLE public.{table} ENABLE ROW LEVEL SECURITY")
        op.execute(f"ALTER TABLE public.{table} FORCE ROW LEVEL SECURITY")
        op.execute(f"GRANT SELECT, INSERT, UPDATE ON public.{table} TO {app}")
        op.execute(
            f"CREATE POLICY tenant_write ON public.{table} FOR ALL TO {app} "
            f"USING ({_WORKSPACE}) WITH CHECK ({_WORKSPACE})"
        )
    for table in DELETED_BY_APP:
        op.execute(f"GRANT DELETE ON public.{table} TO {app}")
    # The store's context check reads the count as the definer group (`data.ctx_row`).
    op.execute(f"GRANT SELECT ON public.dir_generations TO {definer}")
    op.execute(
        f"CREATE POLICY definer_read ON public.dir_generations FOR SELECT TO {definer} USING (true)"
    )


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    p = _prefix()
    _source_tables(p)
    _directory_tables(p)


# Run first by the downgrade: a login that may not drop the tables the upgrade made is refused
# before anything changes, with the login to run it as.
_OWNER_ONLY = """DO $owner_only$
DECLARE
  maker oid := (SELECT c.relowner FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
                 WHERE n.nspname = 'public' AND c.relname = 'dir_generations');
BEGIN
  IF maker IS NOT NULL AND NOT pg_has_role(maker, 'USAGE') THEN
    RAISE EXCEPTION USING
      MESSAGE = format('The directory''s downgrade drops the tables its upgrade made, so it '
        'runs as %I, the login that ran the upgrade, not as %I.',
        pg_get_userbyid(maker), current_user),
      HINT = format('Run the downgrade as %I.', pg_get_userbyid(maker));
  END IF;
END $owner_only$"""


def downgrade() -> None:
    """Drops the tables with their rows, policies and triggers, and the trigger functions.
    The group roles and their grants on `data_store`'s objects stay. Run by a login that may
    not drop the tables, it refuses before it changes anything, naming the login to use."""
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.execute(_OWNER_ONLY)
    for table in reversed(DIRECTORY_TABLES):
        op.execute(f"DROP TABLE public.{table}")
    for function in FUNCTIONS:
        op.execute(f"DROP FUNCTION {function}")
    for table in reversed(SOURCE_TABLES):
        op.execute(f"DROP TABLE {table}")
