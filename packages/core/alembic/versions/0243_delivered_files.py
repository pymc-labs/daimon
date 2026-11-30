"""Record every file Daimon delivers from a turn's outputs folder.

`delivered_files` holds one row per delivered file on every platform: where it landed,
its name, size and document key, whether a newer copy replaced it, and a fold under way
(`folding` since `claimed_at`). A row keeps the file's bytes only once its file was taken
off its message. A new table: the release still running never reads it.

downgrade: destructive
schema: expand
"""

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects.postgresql import UUID

revision = "0243_delivered_files"
down_revision = "0242_lead_intake_failures"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.create_table(
        "delivered_files",
        sa.Column(
            "id",
            UUID(as_uuid=True),
            server_default=sa.text("gen_random_uuid()"),
            primary_key=True,
        ),
        sa.Column(
            "tenant_id",
            UUID(as_uuid=True),
            sa.ForeignKey("tenants.id", ondelete="CASCADE"),
            nullable=False,
        ),
        sa.Column("platform", sa.Text(), nullable=False),
        sa.Column("channel_id", sa.Text(), nullable=False),
        sa.Column("message_id", sa.Text(), nullable=True),
        sa.Column("attachment_id", sa.Text(), nullable=True),
        sa.Column("session_id", sa.Text(), nullable=False),
        sa.Column("delivery_batch", UUID(as_uuid=True), nullable=False),
        sa.Column("requester_id", sa.Text(), nullable=True),
        sa.Column("filename", sa.Text(), nullable=False),
        sa.Column("document_key", sa.Text(), nullable=True),
        sa.Column("version_no", sa.Integer(), nullable=False),
        sa.Column("content_type", sa.Text(), nullable=False),
        sa.Column("size_bytes", sa.BigInteger(), nullable=False),
        sa.Column(
            "delivered_at",
            sa.DateTime(timezone=True),
            server_default=sa.func.now(),
            nullable=False,
        ),
        sa.Column("superseded_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("superseded_by", UUID(as_uuid=True), nullable=True),
        sa.Column("fold_state", sa.Text(), server_default=sa.text("'none'"), nullable=False),
        sa.Column("claimed_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("content", sa.LargeBinary(), nullable=True),
        sa.CheckConstraint(
            "fold_state IN ('none', 'folding', 'folded', 'failed')",
            name="ck_delivered_files_fold_state",
        ),
    )
    op.create_index(
        "ix_delivered_files_document",
        "delivered_files",
        ["tenant_id", "platform", "channel_id", "document_key"],
    )
    op.create_index(
        "ix_delivered_files_tenant_delivered", "delivered_files", ["tenant_id", "delivered_at"]
    )


def downgrade() -> None:
    op.drop_index("ix_delivered_files_tenant_delivered", table_name="delivered_files")
    op.drop_index("ix_delivered_files_document", table_name="delivered_files")
    op.drop_table("delivered_files")
