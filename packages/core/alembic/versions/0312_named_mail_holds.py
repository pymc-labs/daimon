"""Keep named mail holds outside ordinary lead records.

Downgrade discards delivered and refused holds and removes the insert guard.
Ledger tombstones remain, so undelivered holds must prevent downgrade.

downgrade: destructive
schema: contract
"""

from __future__ import annotations

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision: str = "0312_named_mail_holds"
down_revision: str | None = "0311_github_person_request"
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
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("expires_at", sa.DateTime(timezone=True), nullable=False),
        sa.ForeignKeyConstraint(["tenant_id"], ["tenants.id"], ondelete="CASCADE"),
        sa.ForeignKeyConstraint(
            ["tenant_id", "source_digest"],
            ["lead_mailbox_messages.tenant_id", "lead_mailbox_messages.source_digest"],
            ondelete="CASCADE",
        ),
        sa.CheckConstraint(
            "jsonb_typeof(recipient_ids) = 'array' AND jsonb_array_length(recipient_ids) > 0",
            name="ck_lead_named_holds_recipients",
        ),
        sa.PrimaryKeyConstraint("tenant_id", "source_digest"),
    )
    op.create_index("ix_lead_named_holds_expiry", "lead_named_holds", ["expires_at"])
    # Older app releases do not know the private table. The source lock also works
    # before a ledger row exists, so either order leaves only one representation.
    op.execute("""
    CREATE OR REPLACE FUNCTION lead_settled_mail_guard() RETURNS trigger LANGUAGE plpgsql AS $$
    DECLARE
      ledger_disposition text;
      ledger_expiry timestamptz;
      ledger_intake_id uuid;
    BEGIN
      PERFORM pg_advisory_xact_lock(
        hashtextextended(NEW.tenant_id::text || ':' || NEW.source_digest, 0)
      );
      SELECT disposition, expires_at, intake_id
        INTO ledger_disposition, ledger_expiry, ledger_intake_id
      FROM lead_mailbox_messages
      WHERE tenant_id = NEW.tenant_id AND source_digest = NEW.source_digest
      FOR UPDATE;
      IF ledger_intake_id IS NULL AND
         (ledger_disposition <> 'discovered' OR ledger_expiry <= clock_timestamp()) THEN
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
    # Refuse before touching the guard or table: rolling back code never runs this
    # downgrade, but an explicit schema rollback must not lose pending deliveries.
    op.execute("LOCK TABLE lead_named_holds IN ACCESS EXCLUSIVE MODE")
    pending = (
        op.get_bind()
        .execute(
            sa.text("""
        SELECT EXISTS (
          SELECT 1 FROM lead_named_holds h,
            LATERAL jsonb_array_elements_text(h.recipient_ids) AS recipient(id)
          WHERE COALESCE(h.deliveries -> recipient.id ->> 'state', '')
            NOT IN ('sent', 'refused')
        )
    """)
        )
        .scalar_one()
    )
    if pending:
        raise RuntimeError("undelivered named mail holds prevent downgrade")
    op.execute("DROP TRIGGER lead_failure_settled_mail ON lead_intake_failures")
    op.execute("DROP TRIGGER lead_intake_settled_mail ON lead_intakes")
    op.execute("DROP FUNCTION lead_settled_mail_guard()")
    op.drop_index("ix_lead_named_holds_expiry", table_name="lead_named_holds")
    op.drop_table("lead_named_holds")
