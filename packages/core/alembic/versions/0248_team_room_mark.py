"""Record which Discord rooms are team rooms only by an admin's mark.

`discord_channel_audience.team_by_mark` is true for a room that people with no internal
role can view and that an admin marked as a team room, so it is not contained. A column
with a default: the release still running writes and reads its rows without it, and has no
marked room.

downgrade: safe
schema: expand
"""

import sqlalchemy as sa
from alembic import op

revision = "0248_team_room_mark"
down_revision = "0247_delivered_files"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.add_column(
        "discord_channel_audience",
        sa.Column("team_by_mark", sa.Boolean(), server_default=sa.text("false"), nullable=False),
    )


def downgrade() -> None:
    op.drop_column("discord_channel_audience", "team_by_mark")
