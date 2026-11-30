"""Keep when a person is away, and when they said they are back.

`away_statuses` holds one row per period a person is away or has limited availability, from
their own `/away` (source `self`) or from a feed. `away_returns` keeps the time of a person's
`/back`, so a feed that pushes the same entry again does not bring the status back.
Two new tables: the release still running ignores them.

downgrade: safe
schema: expand
"""

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects.postgresql import UUID

revision = "0243_away_statuses"
down_revision = "0242_lead_intake_failures"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.create_table(
        "away_statuses",
        sa.Column(
            "id", UUID(as_uuid=True), primary_key=True, server_default=sa.text("gen_random_uuid()")
        ),
        sa.Column(
            "tenant_id",
            UUID(as_uuid=True),
            sa.ForeignKey("tenants.id", ondelete="CASCADE"),
            nullable=False,
        ),
        sa.Column("platform", sa.Text(), nullable=False),
        sa.Column("platform_user_id", sa.Text(), nullable=False),
        sa.Column("source", sa.Text(), nullable=False),
        sa.Column("kind", sa.Text(), nullable=False),
        sa.Column("starts_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("ends_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column(
            "created_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False
        ),
        sa.CheckConstraint("kind IN ('away', 'limited')", name="ck_away_statuses_kind"),
        sa.CheckConstraint("ends_at > starts_at", name="ck_away_statuses_span"),
    )
    op.create_index(
        "ix_away_statuses_person", "away_statuses", ["tenant_id", "platform", "platform_user_id"]
    )
    op.create_index("ix_away_statuses_source", "away_statuses", ["tenant_id", "source"])
    op.create_index(
        "uq_away_statuses_own",
        "away_statuses",
        ["tenant_id", "platform", "platform_user_id"],
        unique=True,
        postgresql_where=sa.text("source = 'self'"),
    )
    op.create_table(
        "away_returns",
        sa.Column(
            "tenant_id",
            UUID(as_uuid=True),
            sa.ForeignKey("tenants.id", ondelete="CASCADE"),
            primary_key=True,
        ),
        sa.Column("platform", sa.Text(), primary_key=True),
        sa.Column("platform_user_id", sa.Text(), primary_key=True),
        sa.Column("back_at", sa.DateTime(timezone=True), nullable=False),
    )


def downgrade() -> None:
    op.drop_table("away_returns")
    op.drop_index("uq_away_statuses_own", table_name="away_statuses")
    op.drop_index("ix_away_statuses_source", table_name="away_statuses")
    op.drop_index("ix_away_statuses_person", table_name="away_statuses")
    op.drop_table("away_statuses")
