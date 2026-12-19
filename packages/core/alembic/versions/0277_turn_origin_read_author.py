"""Keep the original mention author and signed release evidence.

downgrade: destructive
schema: expand
"""

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects.postgresql import JSONB

revision = "0277_turn_origin_read_author"
down_revision = "0276_discord_signed_evidence"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.add_column(
        "turn_origins",
        sa.Column("direct_mention_user_id", sa.Text()),
    )
    op.add_column(
        "turn_origins",
        sa.Column("door_release_evidence", JSONB(none_as_null=True)),
    )


def downgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.drop_column("turn_origins", "door_release_evidence")
    op.drop_column("turn_origins", "direct_mention_user_id")
