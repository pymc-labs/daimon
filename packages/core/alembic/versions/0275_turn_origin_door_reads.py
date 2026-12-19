"""Add message and execution evidence to turn origins.

downgrade: destructive
schema: expand
"""

import sqlalchemy as sa
from alembic import op

revision = "0275_turn_origin_door_reads"
down_revision = "0274_write_proofs"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.add_column("turn_origins", sa.Column("direct_mention_message_id", sa.Text()))
    op.add_column("turn_origins", sa.Column("lease_holder", sa.Text()))
    op.add_column("turn_origins", sa.Column("lease_fence", sa.Integer()))
    op.add_column("turn_origins", sa.Column("door_release_revision", sa.Integer()))


def downgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.drop_column("turn_origins", "door_release_revision")
    op.drop_column("turn_origins", "lease_fence")
    op.drop_column("turn_origins", "lease_holder")
    op.drop_column("turn_origins", "direct_mention_message_id")
