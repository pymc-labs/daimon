"""Rename the stored Discord certification evidence.

schema: contract
downgrade: safe
"""

from alembic import op

revision = "0280_discord_scan_facts"
down_revision = "0279_turn_origin_withheld"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.alter_column(
        "discord_signed_evidence",
        "categories",
        new_column_name="scan_facts",
    )


def downgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.alter_column(
        "discord_signed_evidence",
        "scan_facts",
        new_column_name="categories",
    )
