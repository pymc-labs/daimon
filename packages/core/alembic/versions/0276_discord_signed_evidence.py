"""Store signed Discord room evidence and withdrawals.

downgrade: destructive
schema: expand
"""

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects.postgresql import JSONB, UUID

revision = "0276_discord_signed_evidence"
down_revision = "0275_turn_origin_door_reads"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.create_table(
        "discord_signed_evidence",
        sa.Column(
            "tenant_id",
            UUID(as_uuid=True),
            sa.ForeignKey("tenants.id", ondelete="CASCADE"),
            primary_key=True,
        ),
        sa.Column("certification", sa.BigInteger(), sa.Identity(always=False), nullable=False),
        sa.Column("generation", sa.BigInteger()),
        sa.Column("holder_owner_key", sa.BigInteger()),
        sa.Column("bot_user_id", sa.Text()),
        sa.Column("contents_sha256", sa.LargeBinary()),
        sa.Column("categories", JSONB(none_as_null=True)),
        sa.Column("scan_started_at", sa.DateTime(timezone=True)),
        sa.Column("confirmed_at", sa.DateTime(timezone=True)),
        sa.CheckConstraint(
            """confirmed_at IS NULL OR (
                generation IS NOT NULL AND generation > 0
                AND holder_owner_key IS NOT NULL
                AND bot_user_id IS NOT NULL AND bot_user_id COLLATE "C" ~ '^[1-9][0-9]*$'
                AND contents_sha256 IS NOT NULL AND octet_length(contents_sha256) = 32
                AND categories IS NOT NULL AND jsonb_typeof(categories) = 'object'
                AND scan_started_at IS NOT NULL AND scan_started_at <= confirmed_at
            )""",
            name="ck_discord_signed_evidence_positive",
        ),
        sa.CheckConstraint(
            """confirmed_at IS NOT NULL OR (
                generation IS NULL AND holder_owner_key IS NULL AND bot_user_id IS NULL
                AND contents_sha256 IS NULL AND categories IS NULL AND scan_started_at IS NULL
            )""",
            name="ck_discord_signed_evidence_tombstone",
        ),
    )


def downgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.drop_table("discord_signed_evidence")
