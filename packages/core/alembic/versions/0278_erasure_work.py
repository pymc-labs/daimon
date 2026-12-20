"""Keep account erasure work and unconfirmed receiver closures.

downgrade: destructive
schema: expand
"""

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects.postgresql import UUID

revision = "0278_erasure_work"
down_revision = "0277_turn_origin_read_author"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.create_table(
        "erasure_work",
        sa.Column("request_id", UUID(as_uuid=True), primary_key=True),
        sa.Column("account_id", UUID(as_uuid=True)),
        sa.Column("workspace", sa.Text(), nullable=False),
        sa.Column("server", sa.Text(), nullable=False),
        sa.Column("issuer", sa.Text(), nullable=False),
        sa.Column("origin", sa.Text(), nullable=False),
        sa.Column("op", sa.Text(), nullable=False),
        sa.Column("acknowledged_by", sa.Text()),
        sa.Column("acknowledged_at", sa.DateTime(timezone=True)),
        sa.CheckConstraint(
            "op IN ('preview', 'erase')",
            name="ck_erasure_work_op",
        ),
        sa.CheckConstraint(
            """(
                account_id IS NOT NULL
                AND acknowledged_by IS NULL
                AND acknowledged_at IS NULL
            ) OR (
                account_id IS NULL
                AND acknowledged_by IS NOT NULL
                AND btrim(acknowledged_by) <> ''
                AND acknowledged_at IS NOT NULL
            )""",
            name="ck_erasure_work_acknowledgement",
        ),
    )


def downgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.drop_table("erasure_work")
