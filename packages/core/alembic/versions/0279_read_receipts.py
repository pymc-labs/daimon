"""read_receipts: one receipt per call of a Server history tool, and the items it released.

A receipt says who asked (the account, the turn origin and the MCP token), from where, what
the decision was read at (the content epoch, the directory generation and the
file revision), and its outcome. Each released item is an opaque reference and why it was
readable: the record's access expression id, a shared label, or the owning person's local
account id. A receipt never holds an outside account's key, a title or words. Erasing the
owner clears `owner_account_id` and keeps `why`.

The store's write group may insert and read receipts of the workspace its transaction names
(`daimon.tenant_id`), and nothing else: no UPDATE, DELETE or TRUNCATE. Row rules are enabled,
not forced: the tables' owner, main's login, runs retention and erasure, and can lift the
protection. A receipt goes with its workspace, and its items with it. New tables: the
release still running never reads them.

Role names take the optional prefix of `data_store` (`alembic -x role_prefix=<p>`).

downgrade: destructive
schema: expand
"""

from __future__ import annotations

import re

from alembic import context, op

revision: str = "0279_read_receipts"
down_revision: str | None = "0278_identity_fact_views"
branch_labels: str | None = None
depends_on: str | None = None

_RECEIPTS = """CREATE TABLE data.read_receipts (
  id uuid PRIMARY KEY,
  tenant_id uuid NOT NULL REFERENCES tenants (id) ON DELETE CASCADE,
  token_id uuid,
  account_id uuid,
  turn_origin_id uuid,
  place text,
  tool text NOT NULL,
  outcome text NOT NULL
    CHECK (outcome IN ('released', 'nothing', 'discarded', 'refused', 'stale', 'failed')),
  attempts smallint NOT NULL DEFAULT 1 CHECK (attempts >= 1),
  content_epoch bigint,
  directory_generation bigint,
  file_revision integer,
  created_at timestamptz NOT NULL DEFAULT clock_timestamp())"""

_ITEMS = """CREATE TABLE data.read_receipt_items (
  receipt_id uuid NOT NULL REFERENCES data.read_receipts (id) ON DELETE CASCADE,
  tenant_id uuid NOT NULL,
  ord smallint NOT NULL,
  ref text NOT NULL CHECK (length(ref) BETWEEN 1 AND 200),
  why text NOT NULL CHECK (why IN ('expression', 'label', 'owner')),
  expr_id integer,
  label text,
  owner_account_id uuid,
  CHECK (num_nonnulls(expr_id, label, owner_account_id) <= 1),
  PRIMARY KEY (receipt_id, ord))"""

_WORKSPACE = "tenant_id = NULLIF(current_setting('daimon.tenant_id', true), '')::uuid"


def _prefix() -> str:
    prefix = context.get_x_argument(as_dictionary=True).get("role_prefix", "")
    if prefix and not re.fullmatch(r"[a-z][a-z0-9_]{0,24}", prefix):
        raise RuntimeError("role_prefix is lower-case letters, digits and underscores")
    return prefix


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    write = f"{_prefix()}daimon_data_write"
    op.execute(_RECEIPTS)
    op.execute("CREATE INDEX read_receipts_workspace ON data.read_receipts (tenant_id, created_at)")
    op.execute(_ITEMS)
    for table in ("data.read_receipts", "data.read_receipt_items"):
        op.execute(f"ALTER TABLE {table} ENABLE ROW LEVEL SECURITY")
        op.execute(f"GRANT SELECT, INSERT ON {table} TO {write}")
        op.execute(
            f"CREATE POLICY receipt_insert ON {table} FOR INSERT TO {write} "
            f"WITH CHECK ({_WORKSPACE})"
        )
        op.execute(
            f"CREATE POLICY receipt_read ON {table} FOR SELECT TO {write} USING ({_WORKSPACE})"
        )


def downgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.execute("DROP TABLE data.read_receipt_items")
    op.execute("DROP TABLE data.read_receipts")
