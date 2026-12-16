"""Eval target logins: a persona's encrypted token for a suite's live MCP server.

One new empty table. Expand only.

downgrade: destructive
schema: expand
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "0268_eval_target_logins"
down_revision: str | None = "0267_eval_world"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    # The foreign keys take a SHARE ROW EXCLUSIVE lock on tenants and eval_suites.
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.create_table(
        "eval_target_logins",
        sa.Column("tenant_id", sa.UUID(), nullable=False),
        sa.Column("suite_id", sa.UUID(), nullable=False),
        sa.Column("url", sa.Text(), nullable=False),
        sa.Column("profile", sa.Text(), nullable=False),
        sa.Column("encrypted_token", sa.LargeBinary(), nullable=False),
        sa.Column(
            "updated_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.ForeignKeyConstraint(["tenant_id"], ["tenants.id"], ondelete="CASCADE"),
        sa.ForeignKeyConstraint(["suite_id"], ["eval_suites.id"], ondelete="CASCADE"),
        sa.PrimaryKeyConstraint("suite_id", "url", "profile"),
    )


def downgrade() -> None:
    op.drop_table("eval_target_logins")
