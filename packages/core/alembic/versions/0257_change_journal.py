"""change_journal: one row per change a built-in tool makes for a person, in its own transaction.

A row says who made the change (`maker`), with which tool (`tool`) and operation (`op`), to
what (`target`), what it replaced (`before`), what it left (`after`) and how it is undone
(`undo_how`). The application writes it with the change, so a change that did not commit
leaves no row; an attempt that found its target moved is a `failed` row. An undo is a row of
its own whose `undoes` names the change it reverses, and it is that undo's claim: a change has
at most one undo in any state but `failed` (`change_journal_one_undo`), so two undos at once
cannot both go ahead.

The state check holds all four states and the table holds the columns an approval (`revision`,
`approval`, `approved_by`) and an act outside the database (`outside`, `settled_at`) need, so
no later change has to widen a check on a table in use. The application writes only
`confirmed` and `failed` so far, and none of those columns.

Each row carries its workspace (`tenant_id`) and goes with it. Row security is on and forced,
with a row rule keyed by the workspace the transaction names, for the app's group and no other
role: the tables' owner reads no row either. The app's group may read, add and settle rows,
never delete one; a TRUNCATE is refused by the store's `data.refuse_truncate()`, since it
would take the claims with it.

Role names take the optional prefix of `data_store` (`alembic -x role_prefix=<p>`).

downgrade: destructive
schema: expand
"""

from __future__ import annotations

import re

from alembic import context, op

revision: str = "0257_change_journal"
down_revision: str | None = "0256_data_search"
branch_labels: str | None = None
depends_on: str | None = None

#: The journal, in `public` beside the tables of main's its rows belong to.
TABLE = "public.change_journal"

_TABLE: tuple[str, ...] = (
    """CREATE TABLE public.change_journal (
  id uuid PRIMARY KEY,
  tenant_id uuid NOT NULL REFERENCES public.tenants (id) ON DELETE CASCADE,
  tool text NOT NULL,
  op text NOT NULL,
  target text NOT NULL,
  maker text NOT NULL,
  undo_how text NOT NULL CHECK (undo_how IN ('restore', 'none')),
  state text NOT NULL CHECK (state IN ('intended', 'confirmed', 'failed', 'unknown')),
  -- 'intended' and 'unknown' are written when a change acts outside Daimon and settles later
  -- (not built yet)
  intent jsonb NOT NULL DEFAULT '{}',
  before jsonb,
  after jsonb,
  undoes uuid REFERENCES public.change_journal (id),
  error text,
  -- written when a change waits for a person's approval (not built yet):
  revision integer,
  approval uuid,
  approved_by text,
  -- written when a change acts outside Daimon and settles later (not built yet):
  outside jsonb,
  settled_at timestamptz,
  created_at timestamptz NOT NULL,
  -- checks what a change waiting for a person's approval writes (not built yet)
  CONSTRAINT change_journal_approval_pair CHECK ((approval IS NULL) = (approved_by IS NULL)),
  -- check what a change that acts outside Daimon and settles later writes (not built yet)
  CONSTRAINT change_journal_open_is_outside CHECK (
    state NOT IN ('intended', 'unknown') OR outside IS NOT NULL),
  CONSTRAINT change_journal_settled CHECK (
    outside IS NULL OR (state IN ('intended', 'unknown')) = (settled_at IS NULL)))""",
    """CREATE INDEX change_journal_workspace ON public.change_journal
  (tenant_id, created_at DESC)""",
    """CREATE INDEX change_journal_target ON public.change_journal
  (tenant_id, tool, target, created_at DESC) WHERE undoes IS NULL""",
    # Read when a change acts outside Daimon and settles later (not built yet).
    """CREATE INDEX change_journal_open ON public.change_journal (created_at)
  WHERE state IN ('intended', 'unknown')""",
    """CREATE UNIQUE INDEX change_journal_one_undo ON public.change_journal (undoes)
  WHERE state <> 'failed'""",
)

_WORKSPACE = "tenant_id = NULLIF(current_setting('daimon.tenant_id', true), '')::uuid"


def _prefix() -> str:
    prefix = context.get_x_argument(as_dictionary=True).get("role_prefix", "")
    if prefix and not re.fullmatch(r"[a-z][a-z0-9_]{0,24}", prefix):
        raise RuntimeError("role_prefix is lower-case letters, digits and underscores")
    return prefix


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    app = f"{_prefix()}daimon_app"
    for statement in _TABLE:
        op.execute(statement)
    # A TRUNCATE runs no row rule and would take every claim with it. The store's function,
    # owned by this login, names the table and what to do instead.
    op.execute(
        "CREATE TRIGGER change_journal_truncate BEFORE TRUNCATE ON public.change_journal "
        "FOR EACH STATEMENT EXECUTE FUNCTION "
        "data.refuse_truncate('its rows go only with their workspace')"
    )
    op.execute("ALTER TABLE public.change_journal ENABLE ROW LEVEL SECURITY")
    op.execute("ALTER TABLE public.change_journal FORCE ROW LEVEL SECURITY")
    op.execute(f"GRANT SELECT, INSERT, UPDATE ON public.change_journal TO {app}")
    op.execute(
        f"CREATE POLICY tenant_write ON public.change_journal FOR ALL TO {app} "
        f"USING ({_WORKSPACE}) WITH CHECK ({_WORKSPACE})"
    )


def downgrade() -> None:
    """Drops the journal with its rows, row rule and trigger. The app's group stays."""
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.execute("DROP TABLE public.change_journal")
