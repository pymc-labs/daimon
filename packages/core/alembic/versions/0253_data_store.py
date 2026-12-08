"""data_store: schema `data` with the store's narrowest tables, row policies and roles.

One record kind (a chat day window) is stored with its chunks under row rules that follow
the reader: a reader sees a record only when its access expression is in the read context
the reading transaction wrote. Creates the five NOLOGIN group roles where they are absent,
accepting an existing one only when it is safe, and hands the views and the context
functions to their own owners. It grants and revokes only on what it creates: no grant on
any table of main's and no default privilege. A login and its memberships are the
operator's step (`daimon.data.store.check_data_login`).

Row security binds rows only, not the tables' owner's TRUNCATE or DDL, so a trigger refuses
a TRUNCATE on every store table, also when a cascade reaches one; DDL stays the migration's.
A workspace's content epoch only goes up, so a read worked out before a change of who may
read never matches it again.

The store's login reads the five tables of main's that main's per-room read rules use
(`MAIN_READS`) only through views in `data` (`MAIN_VIEWS`). Each is a security barrier
filtered to the workspace the transaction names (`daimon.tenant_id`, set by
`daimon.core.audience.workspace_setting.scope`) and owned by the migration login; with no
workspace named it shows no row. The views stop a query that forgot its filter. They are
not a wall against a process that holds the store's login, which can name any workspace.
Each view names its own columns and has a name of its own (`ws_`), because a view pinned to
the whole table would make every later change to one of main's five tables need a migration
recreating the view, and a view named like main's table could be picked up unqualified.

A migration login that is not a superuser needs CREATEROLE to create the groups, and is
lent the view-owner and definer groups (SET, not INHERIT) to hand them objects. The upgrade
lends only by making a new grant, records that grant's catalog identity in
`data.install_lent`, and the downgrade revokes exactly those grants while they exist; any
other grant stays, and so do the groups, as roles are server-wide. A grant of a group the
login made itself before is used when it has SET and refused when it has not, never
changed. A group that exists already and was made by another role can be lent only by a
login that holds it WITH ADMIN OPTION; the upgrade refuses otherwise, naming the statement
to run.

The role names carry an optional prefix, `alembic -x role_prefix=<p>_ upgrade head`, so
tests can own a set of roles in a shared server. A deployment passes none.

downgrade: destructive
schema: expand
"""

from __future__ import annotations

import re

import sqlalchemy as sa
from alembic import context, op
from sqlalchemy.engine import Connection

revision: str = "0253_data_store"
down_revision: str | None = "0252_workspace_move_map"
branch_labels: str | None = None
depends_on: str | None = None

#: The group roles this migration creates, by the name the roles table gives them.
GROUPS = (
    "daimon_app",
    "daimon_data_write",
    "daimon_data_read",
    "daimon_data_view_owner",
    "daimon_data_definer",
)
#: The groups the migration login hands objects to, and so is lent. The downgrade revokes the
#: grants the upgrade made (`data.install_lent`), never one it found.
LENT = ("daimon_data_view_owner", "daimon_data_definer")

#: The existing tables of main's that the store's login reads: main's per-room read rules (the
#: workspace's access policy, the server's `audience_hold` setting and the room facts it uses),
#: which a read takes in its own transaction, immediately before the rows. The login holds no
#: grant on them, only SELECT on their views (`MAIN_VIEWS`).
MAIN_READS: tuple[str, ...] = (
    "tenants",
    "tenant_access_policies",
    "feature_values",
    "discord_audience_state",
    "discord_channel_audience",
)
#: One view of each in `data`, by its own name, filtered to the transaction's workspace.
MAIN_VIEWS: tuple[str, ...] = (
    "data.ws_tenants",
    "data.ws_tenant_access_policies",
    "data.ws_feature_values",
    "data.ws_discord_audience_state",
    "data.ws_discord_channel_audience",
)
#: The columns each view shows: what the per-room rule reads, and the workspace its filter uses.
MAIN_VIEW_COLUMNS: dict[str, tuple[str, ...]] = {
    # The platform and server id: role access and the automatic room rules need Discord.
    "data.ws_tenants": ("id", "platform", "external_id"),
    # The stored policy and the backends it turns on.
    "data.ws_tenant_access_policies": (
        "tenant_id",
        "policy",
        "enabled_backends",
        "enabled_backends_explicit",
    ),
    # The `audience_hold` mode: where each value is set, the value and whether it is locked.
    "data.ws_feature_values": (
        "tenant_id",
        "tier",
        "agent_id",
        "channel_id",
        "thread_key",
        "routine_id",
        "key",
        "value",
        "locked",
    ),
    # Whether the room facts are complete and fresh, and which generation is current.
    "data.ws_discord_audience_state": ("tenant_id", "complete", "generation", "fresh_until"),
    # Each room's fact, kept by generation.
    "data.ws_discord_channel_audience": (
        "tenant_id",
        "channel_id",
        "parent_id",
        "contained",
        "narrow",
        "team_by_mark",
        "generation",
    ),
}
#: The store's tables that carry a workspace, each written under the write group's row rule.
CONTENT_TABLES = ("sources", "workspace_content_epochs", "access_exprs", "records", "chunks")
#: Every table of the store: its content tables and each backend's read context.
TABLES = (
    "sources",
    "workspace_content_epochs",
    "access_exprs",
    "records",
    "chunks",
    "read_contexts",
)
#: The tables whose rows the store's login deletes: all but the epochs. An epoch row goes only
#: with its workspace, by the foreign key as the tables' owner; one the store's login deleted
#: would set the epoch back to its first.
DELETED_BY_WRITER = ("sources", "access_exprs", "records", "chunks", "read_contexts")
#: What the context functions read as their definer: the backend's context, the epoch, and
#: each expression's source and that source's publication.
DEFINER_READS = ("sources", "workspace_content_epochs", "access_exprs", "read_contexts")

_TABLES: tuple[str, ...] = (
    # The version of a person's title on a record: every write of the title takes a new one,
    # so a value is never seen twice for one record, even after it is deleted and written again.
    "CREATE SEQUENCE data.record_versions",
    """CREATE TABLE data.sources (
  id uuid PRIMARY KEY,
  tenant_id uuid NOT NULL REFERENCES tenants (id) ON UPDATE CASCADE ON DELETE CASCADE,
  kind text NOT NULL,
  connection text NOT NULL,
  publication text NOT NULL DEFAULT 'shadow'
    CHECK (publication IN ('shadow', 'published', 'retired')),
  status text NOT NULL DEFAULT 'active' CHECK (status IN ('active', 'disabled')),
  UNIQUE (id, tenant_id))""",
    # A workspace without a row is at its first epoch, 1; a row is written only by a move, so
    # it starts above that.
    """CREATE TABLE data.workspace_content_epochs (
  tenant_id uuid PRIMARY KEY REFERENCES tenants (id) ON UPDATE CASCADE ON DELETE CASCADE,
  content_epoch bigint NOT NULL CHECK (content_epoch > 1))""",
    """CREATE TABLE data.access_exprs (
  id integer GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  tenant_id uuid NOT NULL,
  source_id uuid NOT NULL,
  key_hash bytea NOT NULL,
  clauses jsonb NOT NULL,
  n_clauses smallint NOT NULL CHECK (n_clauses BETWEEN 1 AND 8),
  UNIQUE (tenant_id, source_id, key_hash),
  UNIQUE (id, tenant_id, source_id),
  FOREIGN KEY (source_id, tenant_id) REFERENCES data.sources (id, tenant_id)
    ON UPDATE CASCADE ON DELETE CASCADE)""",
    """CREATE TABLE data.records (
  id uuid PRIMARY KEY,
  tenant_id uuid NOT NULL,
  source_id uuid NOT NULL,
  kind text NOT NULL,
  acl integer NOT NULL,
  occurred_at timestamptz NOT NULL,
  title text NOT NULL,
  title_override text,
  payload jsonb NOT NULL DEFAULT '{}',
  body jsonb NOT NULL DEFAULT '[]',
  title_version bigint NOT NULL DEFAULT nextval('data.record_versions'),
  UNIQUE (id, tenant_id, source_id, kind, acl, occurred_at),
  FOREIGN KEY (source_id, tenant_id) REFERENCES data.sources (id, tenant_id)
    ON UPDATE CASCADE ON DELETE CASCADE,
  FOREIGN KEY (acl, tenant_id, source_id) REFERENCES data.access_exprs (id, tenant_id, source_id)
    ON UPDATE CASCADE)""",
    "CREATE INDEX records_acl ON data.records (acl)",
    "CREATE INDEX records_source_time ON data.records (source_id, occurred_at DESC)",
    """CREATE TABLE data.chunks (
  id uuid PRIMARY KEY,
  record_id uuid NOT NULL,
  tenant_id uuid NOT NULL,
  source_id uuid NOT NULL,
  kind text NOT NULL,
  acl integer NOT NULL,
  occurred_at timestamptz NOT NULL,
  ord integer NOT NULL,
  text text NOT NULL,
  FOREIGN KEY (record_id, tenant_id, source_id, kind, acl, occurred_at)
    REFERENCES data.records (id, tenant_id, source_id, kind, acl, occurred_at)
    ON UPDATE CASCADE ON DELETE CASCADE)""",
    "CREATE INDEX chunks_workspace_acl ON data.chunks (tenant_id, acl)",
    "CREATE INDEX chunks_record ON data.chunks (record_id)",
    # Unlogged: a context lives for one transaction. An unlogged table may reference a logged
    # one, so a deleted workspace takes its contexts with it.
    """CREATE UNLOGGED TABLE data.read_contexts (
  pid integer PRIMARY KEY,
  xact xid8 NOT NULL,
  tenant_id uuid NOT NULL REFERENCES tenants (id) ON UPDATE CASCADE ON DELETE CASCADE,
  content_epoch bigint NOT NULL,
  directory_generation bigint,
  acls integer[] NOT NULL,
  acl_sources uuid[] NOT NULL,
  -- When the audience the context was worked out from expires, on the database's clock.
  valid_until timestamptz,
  written_at timestamptz NOT NULL DEFAULT clock_timestamp())""",
)

# Each function names every object by its schema and searches only pg_catalog, then pg_temp:
# a caller's search path, or an object of the same name elsewhere, changes nothing it does.
# Only the store's writer moves the epoch: a user who may insert into its table and neither
# owns it nor is a member of its owner (a superuser counts as a member). A foreign key's
# cascade (a workspace deleted or renumbered, a source deleted) runs these triggers as the
# tables' owner from Postgres 18, and before 18 as the user who started it: main's login,
# which may hold no right on this schema. Neither moves the epoch; a source's own delete
# does (`sources_content_d`). Each finds its table by name in the catalog, which needs no
# right on the schema.
_TRIGGERS: tuple[str, ...] = (
    """CREATE FUNCTION data.bump_content_new() RETURNS trigger LANGUAGE plpgsql
  SET search_path = pg_catalog, pg_temp AS $$
BEGIN
  IF NOT coalesce((SELECT NOT pg_has_role(c.relowner, 'MEMBER')
                          AND has_table_privilege(c.oid, 'INSERT')
                     FROM pg_class c JOIN pg_namespace s ON s.oid = c.relnamespace
                    WHERE s.nspname = 'data' AND c.relname = 'workspace_content_epochs'),
                  false) THEN
    RETURN NULL;
  END IF;
  INSERT INTO data.workspace_content_epochs AS w (tenant_id, content_epoch)
  SELECT DISTINCT n.tenant_id, 2 FROM new_rows n
  ON CONFLICT (tenant_id) DO UPDATE SET content_epoch = w.content_epoch + 1;
  RETURN NULL;
END $$""",
    """CREATE FUNCTION data.bump_content_old() RETURNS trigger LANGUAGE plpgsql
  SET search_path = pg_catalog, pg_temp AS $$
BEGIN
  IF NOT coalesce((SELECT NOT pg_has_role(c.relowner, 'MEMBER')
                          AND has_table_privilege(c.oid, 'INSERT')
                     FROM pg_class c JOIN pg_namespace s ON s.oid = c.relnamespace
                    WHERE s.nspname = 'data' AND c.relname = 'workspace_content_epochs'),
                  false) THEN
    RETURN NULL;
  END IF;
  INSERT INTO data.workspace_content_epochs AS w (tenant_id, content_epoch)
  SELECT DISTINCT o.tenant_id, 2 FROM old_rows o
  ON CONFLICT (tenant_id) DO UPDATE SET content_epoch = w.content_epoch + 1;
  RETURN NULL;
END $$""",
    # Who may read a record changed: its access expression or its source moved. Rows are
    # matched by (record, workspace, source, expression) in and out of the statement, so a
    # change of a record's id with its expression, or two records swapping theirs, moves it
    # too. A write of its words, its facts or a person's title leaves the epoch alone, so it
    # never makes a reader stale.
    """CREATE FUNCTION data.bump_content_access() RETURNS trigger LANGUAGE plpgsql
  SET search_path = pg_catalog, pg_temp AS $$
BEGIN
  IF NOT coalesce((SELECT NOT pg_has_role(c.relowner, 'MEMBER')
                          AND has_table_privilege(c.oid, 'INSERT')
                     FROM pg_class c JOIN pg_namespace s ON s.oid = c.relnamespace
                    WHERE s.nspname = 'data' AND c.relname = 'workspace_content_epochs'),
                  false) THEN
    RETURN NULL;
  END IF;
  INSERT INTO data.workspace_content_epochs AS w (tenant_id, content_epoch)
  SELECT DISTINCT d.tenant_id, 2 FROM (
    (SELECT id, tenant_id, source_id, acl FROM old_rows
     EXCEPT SELECT id, tenant_id, source_id, acl FROM new_rows)
    UNION ALL
    (SELECT id, tenant_id, source_id, acl FROM new_rows
     EXCEPT SELECT id, tenant_id, source_id, acl FROM old_rows)) d
  ON CONFLICT (tenant_id) DO UPDATE SET content_epoch = w.content_epoch + 1;
  RETURN NULL;
END $$""",
    # Only a statement that names the title moves its version: a source's re-read of the
    # day (its words, its facts) leaves a person's title and its version alone.
    """CREATE FUNCTION data.records_title_version() RETURNS trigger LANGUAGE plpgsql
  SET search_path = pg_catalog, pg_temp AS $$
BEGIN
  NEW.title_version := nextval('data.record_versions');
  RETURN NEW;
END $$""",
    """CREATE TRIGGER records_title_version BEFORE UPDATE OF title_override ON data.records
  FOR EACH ROW EXECUTE FUNCTION data.records_title_version()""",
    """CREATE TRIGGER records_content_u AFTER UPDATE ON data.records
  REFERENCING OLD TABLE AS old_rows NEW TABLE AS new_rows
  FOR EACH STATEMENT EXECUTE FUNCTION data.bump_content_access()""",
    """CREATE TRIGGER records_content_d AFTER DELETE ON data.records
  REFERENCING OLD TABLE AS old_rows
  FOR EACH STATEMENT EXECUTE FUNCTION data.bump_content_old()""",
    """CREATE TRIGGER sources_content_u AFTER UPDATE ON data.sources
  REFERENCING NEW TABLE AS new_rows
  FOR EACH STATEMENT EXECUTE FUNCTION data.bump_content_new()""",
    # A source deleted takes its records with it by a cascade, whose own trigger is skipped
    # (above): its delete moves the epoch instead.
    """CREATE TRIGGER sources_content_d AFTER DELETE ON data.sources
  REFERENCING OLD TABLE AS old_rows
  FOR EACH STATEMENT EXECUTE FUNCTION data.bump_content_old()""",
    # An expression changed in place keeps its id and every record's list: its clauses (who
    # may read) or its source (whose publication counts, carried to its records by a cascade
    # whose own trigger is skipped). Any update or delete of one moves the epoch here.
    """CREATE TRIGGER access_exprs_content_u AFTER UPDATE ON data.access_exprs
  REFERENCING OLD TABLE AS old_rows
  FOR EACH STATEMENT EXECUTE FUNCTION data.bump_content_old()""",
    """CREATE TRIGGER access_exprs_content_d AFTER DELETE ON data.access_exprs
  REFERENCING OLD TABLE AS old_rows
  FOR EACH STATEMENT EXECUTE FUNCTION data.bump_content_old()""",
    # A TRUNCATE runs no row trigger: on a content table it would remove who may read, or
    # set the epoch back and restart an expression's id, without moving the epoch. A read
    # context's rows only ever fail a read closed when gone, but no one needs to truncate
    # them either, so every store table refuses it.
    # The table is named from the trigger, and what to do instead is the trigger's argument,
    # so any table may use it.
    """CREATE FUNCTION data.refuse_truncate() RETURNS trigger LANGUAGE plpgsql
  SET search_path = pg_catalog, pg_temp AS $$
BEGIN
  RAISE EXCEPTION USING MESSAGE = format('%I.%I is never truncated: %s', TG_TABLE_SCHEMA,
    TG_TABLE_NAME, TG_ARGV[0]);
END $$""",
    """CREATE TRIGGER workspace_content_epochs_truncate
  BEFORE TRUNCATE ON data.workspace_content_epochs FOR EACH STATEMENT
  EXECUTE FUNCTION data.refuse_truncate('its rows go only with their workspace')""",
    """CREATE TRIGGER read_contexts_truncate BEFORE TRUNCATE ON data.read_contexts
  FOR EACH STATEMENT EXECUTE FUNCTION data.refuse_truncate('delete its rows')""",
    # An epoch only goes up: one set back would let a read worked out at the lower value match
    # again. A workspace moved to a new id keeps its epoch.
    """CREATE FUNCTION data.refuse_epoch_back() RETURNS trigger LANGUAGE plpgsql
  SET search_path = pg_catalog, pg_temp AS $$
BEGIN
  RAISE EXCEPTION USING MESSAGE = format('data.%s never goes back: a read worked out at '
    'epoch %s would match again', TG_TABLE_NAME, NEW.content_epoch);
END $$""",
    """CREATE TRIGGER workspace_content_epochs_up BEFORE UPDATE ON data.workspace_content_epochs
  FOR EACH ROW WHEN (NEW.content_epoch < OLD.content_epoch)
  EXECUTE FUNCTION data.refuse_epoch_back()""",
)

_CONTEXT: tuple[str, ...] = (
    """CREATE FUNCTION data.ctx_row() RETURNS data.read_contexts LANGUAGE plpgsql STABLE
  SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
DECLARE c data.read_contexts; e bigint; g bigint;
BEGIN
  SELECT * INTO c FROM data.read_contexts
   WHERE pid = pg_backend_pid() AND xact = pg_current_xact_id_if_assigned();
  IF NOT FOUND THEN RETURN NULL; END IF;
  IF current_setting('transaction_isolation') <> 'read committed' THEN
    RAISE EXCEPTION 'read path needs read committed' USING ERRCODE = 'DA002';
  END IF;
  -- An audience used past its expiry is as stale as a moved epoch or generation.
  IF c.valid_until IS NOT NULL AND clock_timestamp() >= c.valid_until THEN
    RAISE EXCEPTION 'stale read context' USING ERRCODE = 'DA001';
  END IF;
  SELECT coalesce((SELECT content_epoch FROM data.workspace_content_epochs
                    WHERE tenant_id = c.tenant_id), 1) INTO e;
  IF e IS DISTINCT FROM c.content_epoch THEN
    RAISE EXCEPTION 'stale read context' USING ERRCODE = 'DA001';
  END IF;
  -- The directory generation the holder keys were read at: a directory publication since
  -- makes the context stale, as a content change does.
  IF c.directory_generation IS NOT NULL THEN
    SELECT coalesce((SELECT generation FROM public.dir_generations
                      WHERE tenant_id = c.tenant_id), 1) INTO g;
    IF g IS DISTINCT FROM c.directory_generation THEN
      RAISE EXCEPTION 'stale read context' USING ERRCODE = 'DA001';
    END IF;
  END IF;
  RETURN c;
END $$""",
    """CREATE FUNCTION data.ctx_workspace() RETURNS uuid LANGUAGE plpgsql STABLE
  SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
DECLARE c data.read_contexts := data.ctx_row();
BEGIN RETURN c.tenant_id; END $$""",
    """CREATE FUNCTION data.ctx_acls() RETURNS integer[] LANGUAGE plpgsql STABLE
  SECURITY DEFINER SET search_path = pg_catalog, pg_temp
  SET plan_cache_mode = force_custom_plan AS $$
DECLARE c data.read_contexts := data.ctx_row();
BEGIN
  IF c.pid IS NULL THEN RETURN '{}'; END IF;
  -- An expression counts only as the store holds it: in the context's workspace, under the
  -- source the context names beside it, and while that source is published and active. The
  -- context's word for the source is checked against the store's rows, never trusted.
  RETURN coalesce((
    SELECT array_agg(x.id) FROM unnest(c.acls, c.acl_sources) AS t(expr_id, source_id)
      JOIN data.access_exprs x
        ON x.id = t.expr_id AND x.tenant_id = c.tenant_id AND x.source_id = t.source_id
      JOIN data.sources src ON src.id = x.source_id AND src.tenant_id = x.tenant_id
     WHERE src.publication = 'published' AND src.status = 'active'), '{}');
END $$""",
)

_VIEWS: tuple[str, ...] = (
    # A person's title (`title_override`, written by a change) shows over the source's own,
    # which the source's next read may replace. `acl` is the record's access expression id,
    # so a read can say why a record was readable; the expression itself stays unreadable.
    """CREATE VIEW data.records_v WITH (security_barrier) AS
  SELECT id, source_id, kind, occurred_at, coalesce(title_override, title) AS title, payload,
         acl
    FROM data.records""",
    """CREATE VIEW data.chunks_v WITH (security_barrier) AS
  SELECT id, record_id, kind, ord, text FROM data.chunks""",
)

# Main's tables the store's login reads, each through a view filtered to the transaction's
# workspace that shows the columns `MAIN_VIEW_COLUMNS` names, in that order.
_MAIN_VIEWS: tuple[str, ...] = (
    """CREATE VIEW data.ws_tenants WITH (security_barrier) AS
  SELECT id, platform, external_id FROM public.tenants
   WHERE id = NULLIF(current_setting('daimon.tenant_id', true), '')::uuid""",
    """CREATE VIEW data.ws_tenant_access_policies WITH (security_barrier) AS
  SELECT tenant_id, policy, enabled_backends, enabled_backends_explicit
    FROM public.tenant_access_policies
   WHERE tenant_id = NULLIF(current_setting('daimon.tenant_id', true), '')::uuid""",
    """CREATE VIEW data.ws_feature_values WITH (security_barrier) AS
  SELECT tenant_id, tier, agent_id, channel_id, thread_key, routine_id, key, value, locked
    FROM public.feature_values
   WHERE tenant_id = NULLIF(current_setting('daimon.tenant_id', true), '')::uuid""",
    """CREATE VIEW data.ws_discord_audience_state WITH (security_barrier) AS
  SELECT tenant_id, complete, generation, fresh_until FROM public.discord_audience_state
   WHERE tenant_id = NULLIF(current_setting('daimon.tenant_id', true), '')::uuid""",
    """CREATE VIEW data.ws_discord_channel_audience WITH (security_barrier) AS
  SELECT tenant_id, channel_id, parent_id, contained, narrow, team_by_mark, generation
    FROM public.discord_channel_audience
   WHERE tenant_id = NULLIF(current_setting('daimon.tenant_id', true), '')::uuid""",
)

# The grants the upgrade made the migration login, by the oid of each grant's row in
# `pg_auth_members`, with the names for the downgrade's statement, so the downgrade revokes
# those and no other. Only the migration login reads or writes it.
_INSTALL_LENT: tuple[str, ...] = (
    """CREATE TABLE data.install_lent (
  grant_oid oid PRIMARY KEY,
  role_name name NOT NULL,
  member name NOT NULL
)""",
    "ALTER TABLE data.install_lent ENABLE ROW LEVEL SECURITY",
    "ALTER TABLE data.install_lent FORCE ROW LEVEL SECURITY",
    """CREATE POLICY migration_login ON data.install_lent FOR ALL TO CURRENT_USER
  USING (true) WITH CHECK (true)""",
)

# Run by the downgrade before the schema goes: as the login that owns the record, revoke each
# grant it records while that same grant, by its oid, still exists. Another login is refused
# before anything changes. A grant revoked by hand is skipped, and so is one made again
# later, which is a new grant with a new oid.
_TAKE_BACK = """DO $take_back$
DECLARE
  lender oid := (SELECT c.relowner FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
                  WHERE n.nspname = 'data' AND c.relname = 'install_lent');
  lent record;
BEGIN
  IF lender IS NULL THEN
    RETURN;
  END IF;
  IF NOT pg_has_role(lender, 'USAGE') THEN
    RAISE EXCEPTION USING
      MESSAGE = format('The data store''s downgrade takes back the memberships its upgrade '
        'lent, so it runs as %I, the login that ran the upgrade, not as %I.',
        pg_get_userbyid(lender), current_user),
      HINT = format('Run the downgrade as %I.', pg_get_userbyid(lender));
  END IF;
  FOR lent IN SELECT grant_oid, role_name, member FROM data.install_lent LOOP
    IF EXISTS (SELECT 1 FROM pg_auth_members m
                WHERE m.oid = lent.grant_oid AND m.roleid = to_regrole(lent.role_name)
                  AND m.member = to_regrole(lent.member) AND m.grantor = m.member) THEN
      EXECUTE format('REVOKE %I FROM %I GRANTED BY %I', lent.role_name, lent.member, lent.member);
    END IF;
  END LOOP;
END $take_back$"""

# The grant of a group the migration login made itself, if there is one: its oid. A grant is
# one row for each role, member and grantor, so there is at most one.
_OWN_GRANT = """SELECT m.oid FROM pg_auth_members m
 WHERE m.roleid = (SELECT oid FROM pg_roles WHERE rolname = :role)
   AND m.member = (SELECT oid FROM pg_roles WHERE rolname = CURRENT_USER)
   AND m.grantor = m.member"""
_RECORD = """INSERT INTO data.install_lent (grant_oid, role_name, member)
  VALUES (CAST(:grant AS oid), :role, CURRENT_USER)"""

_FUNCTIONS = (
    "data.ctx_row()",
    "data.ctx_workspace()",
    "data.ctx_acls()",
    "data.bump_content_new()",
    "data.bump_content_old()",
    "data.bump_content_access()",
    "data.records_title_version()",
    "data.refuse_truncate()",
    "data.refuse_epoch_back()",
)
_WORKSPACE = "tenant_id = NULLIF(current_setting('daimon.tenant_id', true), '')::uuid"
# A context row belongs to one backend, not to one workspace: a pooled connection serves one
# workspace after another and replaces its own row each time.
_OWN_BACKEND = "pid = pg_backend_pid()"
_VISIBLE = (
    "tenant_id = (SELECT data.ctx_workspace()) AND acl = ANY ((SELECT data.ctx_acls())::integer[])"
)


def _prefix() -> str:
    prefix = context.get_x_argument(as_dictionary=True).get("role_prefix", "")
    if prefix and not re.fullmatch(r"[a-z][a-z0-9_]{0,24}", prefix):
        raise RuntimeError("role_prefix is lower-case letters, digits and underscores")
    return prefix


def ensure_group_role(bind: Connection, name: str) -> None:
    """Create `name` NOLOGIN with no powers, or accept an existing one that is already safe.

    An existing role is accepted only when it has no login, no powers and belongs to no other
    role, so a legacy login's authority is never inherited by accident. A login that may not
    create roles is refused with the statement that gives it the right.
    """
    bind.execute(
        sa.text(
            f"""DO $audit$ BEGIN
          IF NOT EXISTS(SELECT 1 FROM pg_roles WHERE rolname='{name}') THEN
            IF NOT (SELECT rolsuper OR rolcreaterole FROM pg_roles
                     WHERE rolname=current_user) THEN
              RAISE EXCEPTION USING
                MESSAGE = format('The migration login %I cannot create the group role '
                  '{name}: it lacks CREATEROLE.', current_user),
                HINT = format('As a superuser, run ALTER ROLE %I CREATEROLE. Or create '
                  'the role as the migrations would, NOLOGIN with no powers, and run '
                  'GRANT {name} TO %I WITH ADMIN TRUE, INHERIT FALSE, SET FALSE.',
                  current_user, current_user);
            END IF;
            CREATE ROLE {name} NOLOGIN NOINHERIT NOSUPERUSER NOCREATEDB NOCREATEROLE
              NOREPLICATION NOBYPASSRLS;
          END IF;
          IF EXISTS(SELECT 1 FROM pg_roles r WHERE r.rolname='{name}' AND
             (r.rolsuper OR r.rolcreatedb OR r.rolcreaterole OR r.rolreplication
               OR r.rolbypassrls OR r.rolcanlogin))
             OR EXISTS(SELECT 1 FROM pg_auth_members m JOIN pg_roles r ON r.oid=m.member
                WHERE r.rolname='{name}') THEN
            RAISE EXCEPTION 'unsafe existing data database role {name}: it may log in, '
              'has a power, or is a member of another role.';
          END IF;
        END $audit$;"""
        )
    )


def lend_role(bind: Connection, role: str) -> None:
    """Handing objects to a role needs the right to SET ROLE to it. A CREATEROLE migration
    login that is not a superuser holds only ADMIN on the roles it created, so it grants
    itself the role, with SET and without INHERIT: it never takes on the role's reads. The
    login is the grant's grantor, and the grant is always a new one: a grant of the role
    the login made itself before is used as it is when it has SET, and refused when it has
    not, with the statements that settle it, since granting again would change it. A role
    it may not lend (made by another role, no ADMIN held) is refused with the statement to
    run: ADMIN without INHERIT or SET, as if the login had made the role, so it never takes
    on the role's reads either. The group roles stay members of nothing."""
    bind.execute(
        sa.text(
            f"""DO $lend$ BEGIN
          IF EXISTS(SELECT 1 FROM pg_auth_members m
                     WHERE m.roleid = (SELECT oid FROM pg_roles WHERE rolname = '{role}')
                       AND m.member = (SELECT oid FROM pg_roles WHERE rolname = current_user)
                       AND m.grantor = m.member AND NOT m.set_option) THEN
            RAISE EXCEPTION USING
              MESSAGE = format('The migration login %I holds a grant of the group role {role} '
                'it made itself, without SET, and the upgrade does not change a grant it did '
                'not make.', current_user),
              HINT = format('To let the upgrade use that grant, run GRANT {role} TO %I WITH '
                'SET TRUE GRANTED BY %I; to let it make its own, run REVOKE {role} FROM %I '
                'GRANTED BY %I; then run the upgrade again.',
                current_user, current_user, current_user, current_user);
          END IF;
          IF NOT pg_has_role(current_user, '{role}', 'SET') THEN
            IF NOT pg_has_role(current_user, '{role}', 'USAGE WITH ADMIN OPTION') THEN
              RAISE EXCEPTION USING
                MESSAGE = format('The migration login %I may not hand objects to the group '
                  'role {role}: another role made it, and the login does not hold it '
                  'WITH ADMIN OPTION.', current_user),
                HINT = format('As a superuser or an admin of {role}, run GRANT {role} '
                  'TO %I WITH ADMIN TRUE, INHERIT FALSE, SET FALSE.', current_user);
            END IF;
            GRANT {role} TO CURRENT_USER WITH INHERIT FALSE, SET TRUE GRANTED BY CURRENT_USER;
          END IF;
        END $lend$;"""
        )
    )


def _roles(p: str) -> None:
    for role in GROUPS:
        ensure_group_role(op.get_bind(), f"{p}{role}")


def _lend(p: str) -> None:
    """Lend each group, and record the grant when `lend_role` made one: a grant of the login's
    own that was not there before the lend and is there after it."""
    bind = op.get_bind()
    for role in LENT:
        name = f"{p}{role}"
        before = bind.execute(sa.text(_OWN_GRANT), {"role": name}).scalar()
        lend_role(bind, name)
        made = bind.execute(sa.text(_OWN_GRANT), {"role": name}).scalar()
        if before is None and made is not None:
            bind.execute(sa.text(_RECORD), {"grant": made, "role": name})


def _tables(p: str) -> None:
    write, read = f"{p}daimon_data_write", f"{p}daimon_data_read"
    view_owner, definer = f"{p}daimon_data_view_owner", f"{p}daimon_data_definer"
    op.execute("CREATE SCHEMA data")
    for statement in _INSTALL_LENT:
        op.execute(statement)
    app = f"{p}daimon_app"
    op.execute(f"GRANT USAGE ON SCHEMA data TO {app}, {write}, {read}, {view_owner}, {definer}")
    for statement in _TABLES:
        op.execute(statement)
    for statement in _TRIGGERS:
        op.execute(statement)
    for table in ("sources", "access_exprs", "records", "chunks"):
        op.execute(
            f"CREATE TRIGGER {table}_truncate BEFORE TRUNCATE ON data.{table} "
            "FOR EACH STATEMENT EXECUTE FUNCTION "
            "data.refuse_truncate('delete its rows, which moves the content epoch')"
        )
    for statement in _CONTEXT:
        op.execute(statement)
    for statement in _VIEWS:
        op.execute(statement)
    for statement in _MAIN_VIEWS:
        op.execute(statement)
    for table in TABLES:
        op.execute(f"ALTER TABLE data.{table} ENABLE ROW LEVEL SECURITY")
        # The owner skips its table's policies unless the table forces them.
        op.execute(f"ALTER TABLE data.{table} FORCE ROW LEVEL SECURITY")


def _policies(p: str) -> None:
    write = f"{p}daimon_data_write"
    view_owner, definer = f"{p}daimon_data_view_owner", f"{p}daimon_data_definer"
    for table in CONTENT_TABLES:
        op.execute(
            f"CREATE POLICY tenant_write ON data.{table} FOR ALL TO {write} "
            f"USING ({_WORKSPACE}) WITH CHECK ({_WORKSPACE})"
        )
    op.execute(
        f"CREATE POLICY own_backend_write ON data.read_contexts FOR ALL TO {write} "
        f"USING ({_OWN_BACKEND}) WITH CHECK ({_OWN_BACKEND})"
    )
    for table in DEFINER_READS:
        op.execute(
            f"CREATE POLICY definer_read ON data.{table} FOR SELECT TO {definer} USING (true)"
        )
    for table in ("records", "chunks"):
        op.execute(
            f"CREATE POLICY content_read ON data.{table} FOR SELECT TO {view_owner} "
            f"USING ({_VISIBLE})"
        )


def _grants(p: str) -> None:
    app, write, read = f"{p}daimon_app", f"{p}daimon_data_write", f"{p}daimon_data_read"
    view_owner, definer = f"{p}daimon_data_view_owner", f"{p}daimon_data_definer"
    for table in TABLES:
        op.execute(f"GRANT SELECT, INSERT, UPDATE ON data.{table} TO {write}")
    for table in DELETED_BY_WRITER:
        op.execute(f"GRANT DELETE ON data.{table} TO {write}")
    op.execute(f"GRANT USAGE ON SEQUENCE data.record_versions TO {write}")
    for table in DEFINER_READS:
        op.execute(f"GRANT SELECT ON data.{table} TO {definer}")
    for table in ("records", "chunks"):
        op.execute(f"GRANT SELECT ON data.{table} TO {view_owner}")
    for view in MAIN_VIEWS:
        op.execute(f"GRANT SELECT ON {view} TO {app}")
    for function in _FUNCTIONS:
        op.execute(f"REVOKE ALL ON FUNCTION {function} FROM PUBLIC")
    op.execute(f"GRANT EXECUTE ON FUNCTION data.ctx_workspace(), data.ctx_acls() TO {read}")
    op.execute(f"GRANT SELECT ON data.records_v, data.chunks_v TO {read}")


def _owners(p: str) -> None:
    """The context functions belong to the definer and the views to the view owner. Each
    owner needs CREATE on the schema for the move; it is lent for the move and taken back."""
    view_owner, definer = f"{p}daimon_data_view_owner", f"{p}daimon_data_definer"
    op.execute(f"GRANT CREATE ON SCHEMA data TO {definer}")
    op.execute(f"ALTER FUNCTION data.ctx_row() OWNER TO {definer}")
    op.execute(f"ALTER FUNCTION data.ctx_workspace() OWNER TO {definer}")
    op.execute(f"ALTER FUNCTION data.ctx_acls() OWNER TO {definer}")
    op.execute(f"REVOKE CREATE ON SCHEMA data FROM {definer}")
    op.execute(f"GRANT CREATE ON SCHEMA data TO {view_owner}")
    op.execute(f"ALTER VIEW data.records_v OWNER TO {view_owner}")
    op.execute(f"ALTER VIEW data.chunks_v OWNER TO {view_owner}")
    op.execute(f"REVOKE CREATE ON SCHEMA data FROM {view_owner}")


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    p = _prefix()
    _roles(p)
    _tables(p)
    _policies(p)
    _grants(p)
    _lend(p)
    _owners(p)


def downgrade() -> None:
    """Takes back the memberships the upgrade lent, then drops the schema with its rows and
    its views of main's tables.

    The upgrade records in `data.install_lent` each grant it made the migration login, by
    the grant's catalog identity; the downgrade revokes those that still exist, and no other
    grant. A grant the login held before the upgrade was not recorded, so it stays, and so do
    the group roles, which are server-wide. Run by a login without the rights of the one that
    ran the upgrade, the downgrade refuses before it changes anything. A copied database
    shares its installation's lent memberships; downgrade one of them only when no other copy
    needs them.
    """
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.execute(_TAKE_BACK)
    op.execute("DROP SCHEMA data CASCADE")
