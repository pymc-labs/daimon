"""workspace_file_revisions: the applied revisions of each workspace's file.

`daimon workspace-file apply` writes one row per revision; the highest is the head, the
authority for the workspace's groups of people and for who reads each add-on's shared
results. `groups` maps a group to the account ids it holds, `readers` maps
`<family>:<label>` to the groups that read it, and `people` maps each name as written to the
account it resolved to. `digest` is the confirmed plan's and `applied_by` the operator who
applied it. A CHECK keeps the chain linear: revision 1 has no parent, every other names the
one before it, which a foreign key requires to exist, and the primary key refuses a second
apply racing on the same head. A trigger refuses any change in place but an erasure, which
removes one person and sets `redacted_at`.

The table is main's: created in `public`, owned by the migration login, written only by main's
login, with no row rules and no grant to the data store's login. Deleted with its workspace.
A new table: the release still running never reads it.

downgrade: destructive
schema: expand
"""

from __future__ import annotations

from alembic import op

revision: str = "0256_workspace_file_revisions"
down_revision: str | None = "0255_turn_origin_started_by"
branch_labels: str | None = None
depends_on: str | None = None


#: A copy of `daimon.core._workspace_file_guard.as_created()`; a test keeps the two equal.
ERASE_ONLY = (
    """CREATE FUNCTION workspace_file_revisions_erase_only() RETURNS trigger
LANGUAGE plpgsql AS $guard$
DECLARE
    removed text[];
    names text[];
BEGIN
    removed := ARRAY(
        (SELECT p.value #>> '{}' FROM jsonb_each(OLD.people) p
         UNION SELECT a.value #>> '{}'
           FROM jsonb_each(OLD.groups) g, jsonb_array_elements(g.value) a)
        EXCEPT
        (SELECT p.value #>> '{}' FROM jsonb_each(NEW.people) p
         UNION SELECT a.value #>> '{}'
           FROM jsonb_each(NEW.groups) g, jsonb_array_elements(g.value) a));
    names := ARRAY(
        SELECT p.key FROM jsonb_each(OLD.people) p WHERE (p.value #>> '{}') = ANY (removed));
    IF cardinality(removed) = 1
        AND NEW.redacted_at IS NOT NULL
        AND (NEW.tenant_id, NEW.revision, NEW.parent, NEW.readers, NEW.digest, NEW.applied_by,
             NEW.applied_at)
            IS NOT DISTINCT FROM
            (OLD.tenant_id, OLD.revision, OLD.parent, OLD.readers, OLD.digest, OLD.applied_by,
             OLD.applied_at)
        AND NEW.groups = (
            SELECT coalesce(jsonb_object_agg(g.key, (
                SELECT coalesce(jsonb_agg(a.value ORDER BY a.n), '[]'::jsonb)
                FROM jsonb_array_elements(g.value) WITH ORDINALITY a (value, n)
                WHERE NOT (a.value #>> '{}') = ANY (removed))), '{}'::jsonb)
            FROM jsonb_each(OLD.groups) g)
        AND NEW.people = (
            SELECT coalesce(jsonb_object_agg(p.key, p.value), '{}'::jsonb)
            FROM jsonb_each(OLD.people) p
            WHERE NOT (p.value #>> '{}') = ANY (removed))
        AND NEW.body = (CASE
            WHEN jsonb_typeof(OLD.body -> 'groups') = 'object' THEN jsonb_set(
                OLD.body, '{groups}', (
                SELECT coalesce(jsonb_object_agg(g.key, CASE
                    WHEN jsonb_typeof(g.value -> 'people') = 'array' THEN jsonb_set(
                        g.value, '{people}', (
                            SELECT coalesce(jsonb_agg(w.value ORDER BY w.n), '[]'::jsonb)
                            FROM jsonb_array_elements(g.value -> 'people')
                                WITH ORDINALITY w (value, n)
                            WHERE NOT (jsonb_typeof(w.value) = 'string'
                                       AND (w.value #>> '{}') = ANY (names))))
                    ELSE g.value END), '{}'::jsonb)
                FROM jsonb_each(OLD.body -> 'groups') g))
            ELSE OLD.body END)
    THEN
        RETURN NEW;
    END IF;
    RAISE EXCEPTION 'workspace file revision % changes only by erasing a person', OLD.revision
        USING ERRCODE = 'restrict_violation';
END
$guard$""",
    """CREATE TRIGGER workspace_file_revisions_erase_only
BEFORE UPDATE ON workspace_file_revisions
FOR EACH ROW EXECUTE FUNCTION workspace_file_revisions_erase_only()""",
)


def upgrade() -> None:
    # The foreign key takes a lock on `tenants`.
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.execute(
        """CREATE TABLE workspace_file_revisions (
  tenant_id uuid NOT NULL,
  revision integer NOT NULL,
  parent integer,
  body jsonb NOT NULL,
  groups jsonb NOT NULL DEFAULT '{}'::jsonb,
  readers jsonb NOT NULL DEFAULT '{}'::jsonb,
  people jsonb NOT NULL DEFAULT '{}'::jsonb,
  digest text NOT NULL,
  applied_by text NOT NULL,
  applied_at timestamptz NOT NULL DEFAULT now(),
  redacted_at timestamptz,
  CONSTRAINT pk_workspace_file_revisions PRIMARY KEY (tenant_id, revision),
  CONSTRAINT fk_workspace_file_revisions_tenants FOREIGN KEY (tenant_id)
    REFERENCES tenants (id) ON DELETE CASCADE,
  CONSTRAINT fk_workspace_file_revisions_parent FOREIGN KEY (tenant_id, parent)
    REFERENCES workspace_file_revisions (tenant_id, revision),
  CONSTRAINT ck_workspace_file_revisions_revision CHECK (revision > 0),
  CONSTRAINT ck_workspace_file_revisions_chain
    CHECK (parent IS NOT DISTINCT FROM NULLIF(revision - 1, 0)))"""
    )
    for statement in ERASE_ONLY:
        op.execute(statement)


def downgrade() -> None:
    op.execute("DROP TABLE workspace_file_revisions")
    op.execute("DROP FUNCTION IF EXISTS workspace_file_revisions_erase_only()")
