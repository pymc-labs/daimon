"""Remember a private match withheld from a running turn.

downgrade: destructive
schema: expand
"""

import sqlalchemy as sa
from alembic import op

revision = "0279_turn_origin_withheld"
down_revision = "0278_erasure_work"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.add_column(
        "turn_origins",
        sa.Column("private_answer_withheld", sa.Boolean(), nullable=True),
    )


def downgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.drop_column("turn_origins", "private_answer_withheld")
