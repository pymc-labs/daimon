"""Message choices: who gets which private message of Connections, and who turned it off.

One row per person and kind of message: `picked` where an admin chose them, `off` where they
turned it off themselves. Nobody is picked until an admin picks, so the new table changes nothing
for a release still running.

downgrade: destructive
schema: expand
"""

import sqlalchemy as sa
from alembic import op

revision: str = "0299_message_choices"
down_revision: str | None = "0298_connections"
branch_labels: str | None = None
depends_on: str | None = None

_KINDS = "'share', 'review', 'ownerless', 'answers', 'routines'"


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.create_table(
        "message_choices",
        sa.Column("account_id", sa.UUID(), nullable=False),
        sa.Column("kind", sa.String(), nullable=False),
        sa.Column("tenant_id", sa.UUID(), nullable=False),
        sa.Column("picked", sa.Boolean(), server_default=sa.text("false"), nullable=False),
        sa.Column("off", sa.Boolean(), server_default=sa.text("false"), nullable=False),
        sa.Column(
            "updated_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.CheckConstraint(f"kind IN ({_KINDS})", name="ck_message_choices_kind"),
        sa.ForeignKeyConstraint(["account_id"], ["accounts.id"], ondelete="CASCADE"),
        sa.ForeignKeyConstraint(["tenant_id"], ["tenants.id"], ondelete="CASCADE"),
        sa.PrimaryKeyConstraint("account_id", "kind", name="pk_message_choices"),
    )
    op.create_index("ix_message_choices_kind", "message_choices", ["tenant_id", "kind"])


def downgrade() -> None:
    op.drop_table("message_choices")
