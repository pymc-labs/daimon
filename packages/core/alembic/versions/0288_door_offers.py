"""door_offers: what a data server said about a file or a tool's teams, for 30 minutes.

A later change shows this on its approval, so the person sees a real title or team.
New table; the previous release reads and writes nothing here.

downgrade: destructive
schema: expand
"""

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision: str = "0288_door_offers"
down_revision: str | None = "0287_turn_hosted_receivers"
branch_labels: str | None = None
depends_on: str | None = None

_UUID = postgresql.UUID(as_uuid=True)
_TS = sa.DateTime(timezone=True)


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.create_table(
        "door_offers",
        sa.Column("tenant_id", _UUID, nullable=False),
        sa.Column("account_id", _UUID, nullable=False),
        sa.Column("conversation", sa.Text(), nullable=False),
        sa.Column("agent_id", _UUID, nullable=False),
        sa.Column("server", sa.Text(), nullable=False),
        sa.Column("kind", sa.Text(), nullable=False),
        sa.Column("subject", sa.Text(), nullable=False),
        sa.Column("facts", postgresql.JSONB(), nullable=False),
        sa.Column("asked_at", _TS, nullable=False),
        sa.Column("seen_at", _TS, nullable=False),
        sa.PrimaryKeyConstraint(
            "tenant_id", "account_id", "conversation", "agent_id", "server", "kind", "subject"
        ),
        sa.ForeignKeyConstraint(["tenant_id"], ["tenants.id"], ondelete="CASCADE"),
        sa.ForeignKeyConstraint(["account_id"], ["accounts.id"], ondelete="CASCADE"),
        sa.CheckConstraint("kind IN ('file', 'teams')", name="ck_door_offers_kind"),
    )
    op.create_index("ix_door_offers_account_id", "door_offers", ["account_id"])
    op.create_index("ix_door_offers_seen_at", "door_offers", ["seen_at"])


def downgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.drop_table("door_offers")
