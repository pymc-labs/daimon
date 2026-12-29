"""Keep named mail holds outside ordinary lead records.

downgrade: safe
schema: contract
"""

from __future__ import annotations

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision: str = "0311_named_mail_holds"
down_revision: str | None = "0310_dm_card_shown"
branch_labels: str | None = None
depends_on: str | None = None


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.create_table(
        "lead_named_holds",
        sa.Column("tenant_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("source_digest", sa.Text(), nullable=False),
        sa.Column("encrypted_link", sa.LargeBinary(), nullable=False),
        sa.Column("guild_id", sa.Text(), nullable=False),
        sa.Column("kind", sa.Text(), nullable=False),
        sa.Column("recipient_ids", postgresql.JSONB(), nullable=False),
        sa.Column(
            "deliveries", postgresql.JSONB(), server_default=sa.text("'{}'::jsonb"), nullable=False
        ),
        sa.Column("actor_digest", sa.Text(), nullable=True),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("expires_at", sa.DateTime(timezone=True), nullable=False),
        sa.ForeignKeyConstraint(["tenant_id"], ["tenants.id"], ondelete="CASCADE"),
        sa.ForeignKeyConstraint(
            ["tenant_id", "source_digest"],
            ["lead_mailbox_messages.tenant_id", "lead_mailbox_messages.source_digest"],
            ondelete="CASCADE",
        ),
        sa.PrimaryKeyConstraint("tenant_id", "source_digest"),
    )
    op.create_index("ix_lead_named_holds_expiry", "lead_named_holds", ["expires_at"])
    # Older app releases do not know the private table. Locking the ledger row here
    # serializes their insert with capture and prevents either order from making both.
    op.execute("""
    CREATE FUNCTION lead_settled_mail_guard() RETURNS trigger LANGUAGE plpgsql AS $$
    DECLARE settled boolean;
    BEGIN
      SELECT disposition <> 'discovered' AND intake_id IS NULL INTO settled
      FROM lead_mailbox_messages
      WHERE tenant_id = NEW.tenant_id AND source_digest = NEW.source_digest
      FOR UPDATE;
      IF COALESCE(settled, false) THEN
        RETURN NULL;
      END IF;
      RETURN NEW;
    END $$
    """)
    op.execute(
        "CREATE TRIGGER lead_intake_settled_mail BEFORE INSERT ON lead_intakes "
        "FOR EACH ROW EXECUTE FUNCTION lead_settled_mail_guard()"
    )
    # An older submit reports its blocked insert as a failure. The same ledger
    # guard prevents that failure from appearing in channel-readable health.
    op.execute(
        "CREATE TRIGGER lead_failure_settled_mail BEFORE INSERT ON lead_intake_failures "
        "FOR EACH ROW WHEN (NEW.source_digest IS NOT NULL) "
        "EXECUTE FUNCTION lead_settled_mail_guard()"
    )


def downgrade() -> None:
    op.execute("DROP TRIGGER lead_failure_settled_mail ON lead_intake_failures")
    op.execute("DROP TRIGGER lead_intake_settled_mail ON lead_intakes")
    op.execute("DROP FUNCTION lead_settled_mail_guard()")
    op.drop_index("ix_lead_named_holds_expiry", table_name="lead_named_holds")
    op.drop_table("lead_named_holds")
