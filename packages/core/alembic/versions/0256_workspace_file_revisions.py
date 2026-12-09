"""workspace_file_revisions: the applied revisions of each workspace's file.

`daimon workspace-file apply` writes one row per revision; the highest is the head, the
authority for the workspace's groups of people and for who reads each add-on's shared
results. `groups` maps a group to the account ids it holds, `readers` maps
`<family>:<label>` to the groups that read it, and `people` maps each name as written to the
account it resolved to. `digest` is the confirmed plan's and `applied_by` the operator who
applied it. A CHECK keeps the chain linear: revision 1 has no parent, every other names the
one before it, and the primary key refuses a second apply racing on the same head.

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
  CONSTRAINT pk_workspace_file_revisions PRIMARY KEY (tenant_id, revision),
  CONSTRAINT fk_workspace_file_revisions_tenants FOREIGN KEY (tenant_id)
    REFERENCES tenants (id) ON DELETE CASCADE,
  CONSTRAINT ck_workspace_file_revisions_revision CHECK (revision > 0),
  CONSTRAINT ck_workspace_file_revisions_chain
    CHECK (parent IS NOT DISTINCT FROM NULLIF(revision - 1, 0)))"""
    )


def downgrade() -> None:
    op.execute("DROP TABLE workspace_file_revisions")
