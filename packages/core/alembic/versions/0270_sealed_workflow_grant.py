"""An admin's approval of a sealed workflow: grant kind `sealed`.

Downgrading deletes `sealed` grants.

downgrade: destructive
schema: contract
"""

from alembic import op

revision = "0270_sealed_workflow_grant"
down_revision = "0269_eval_target_logins"
branch_labels = None
depends_on = None

TABLE = "workflow_grants"
CHECK = "ck_workflow_grants_kind"
KINDS = (
    "unattended_write",
    "builtins",
    "code_network",
    "untrusted_waiver",
    "unverified_webhook",
    "budget_over_default",
    "scoped_write",
)


def _kinds(*values: str) -> None:
    op.drop_constraint(CHECK, TABLE, type_="check")
    op.create_check_constraint(CHECK, TABLE, f"kind IN ({', '.join(map(repr, values))})")


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    _kinds(*KINDS, "sealed")


def downgrade() -> None:
    op.execute(f"DELETE FROM {TABLE} WHERE kind = 'sealed'")
    _kinds(*KINDS)
