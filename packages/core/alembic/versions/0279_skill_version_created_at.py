"""skill_version_created_at: a catalog skill version records when it was stored.

`neutral_skill_versions.created_at` lets the library list a Daimon-kept skill with the time
it was made and changed, as the skills of a Claude agent show. Rows stored before it get the
time of this migration. The previous release ignores the column. Downgrading drops it.

downgrade: destructive
schema: expand
"""

import sqlalchemy as sa
from alembic import op

revision: str = "0279_skill_version_created_at"
down_revision: str | None = "0278_agent_chat_conversations"
branch_labels: str | None = None
depends_on: str | None = None


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.add_column(
        "neutral_skill_versions",
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.func.now(),
        ),
    )


def downgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.drop_column("neutral_skill_versions", "created_at")
