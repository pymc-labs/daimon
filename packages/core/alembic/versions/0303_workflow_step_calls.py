"""A workflow step's activity says what each tool call sent, how it went, and who approved it.

Rows from before keep only the tool's name.

downgrade: destructive
schema: expand
"""

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision: str = "0303_workflow_step_calls"
down_revision: str | None = "0302_workflow_version_maker"
branch_labels: str | None = None
depends_on: str | None = None

_TABLE = "workflow_step_activity"
_ACCOUNT = "fk_workflow_step_activity_approved_by_account_id_accounts"


def _one_of(name: str, values: str) -> sa.Column[str]:
    check = sa.CheckConstraint(
        f"{name} IS NULL OR {name} IN ({values})", name=f"ck_{_TABLE}_{name}"
    )
    return sa.Column(name, sa.Text(), check, nullable=True)


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.add_column(_TABLE, sa.Column("call_id", sa.Text(), nullable=True))
    op.add_column(_TABLE, sa.Column("arguments", sa.Text(), nullable=True))
    op.add_column(_TABLE, _one_of("outcome", "'done', 'failed', 'refused', 'waiting'"))
    op.add_column(_TABLE, _one_of("approved_how", "'publish', 'once', 'always'"))
    account = sa.ForeignKey("accounts.id", name=_ACCOUNT, ondelete="SET NULL")
    op.add_column(
        _TABLE,
        sa.Column("approved_by_account_id", postgresql.UUID(as_uuid=True), account, nullable=True),
    )


def downgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    for name in ("approved_by_account_id", "approved_how", "outcome", "arguments", "call_id"):
        op.drop_column(_TABLE, name)
