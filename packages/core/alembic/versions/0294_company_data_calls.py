"""company_data_calls: one row for each call to a company-data server, kept 90 days.

Ids, fixed words and times: no argument, answer, file or room name. The table starts empty, so
its indexes are built plainly. The previous release neither reads nor writes it.

downgrade: destructive
schema: expand
"""

import sqlalchemy as sa
from alembic import op

revision: str = "0294_company_data_calls"
down_revision: str | None = "0293_file_grants"
branch_labels: str | None = None
depends_on: str | None = None


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.create_table(
        "company_data_calls",
        sa.Column("id", sa.Uuid(), primary_key=True),
        sa.Column("at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("tenant_id", sa.Uuid(), nullable=False),
        sa.Column("account_id", sa.Uuid()),
        sa.Column("agent_id", sa.Uuid()),
        sa.Column("server", sa.Text(), nullable=False),
        sa.Column("tool", sa.Text(), nullable=False),
        sa.Column("place", sa.Text()),
        sa.Column("entry", sa.Text(), nullable=False),
        sa.Column("routine_id", sa.Uuid()),
        sa.Column("platform", sa.Text(), nullable=False),
        sa.Column("outcome", sa.Text(), nullable=False),
        sa.Column("reason", sa.Text()),
        sa.Column("sitting_id", sa.Uuid()),
        sa.Column("ms", sa.Integer()),
        sa.Column("server_ms", sa.Integer()),
        sa.ForeignKeyConstraint(["tenant_id"], ["tenants.id"], ondelete="CASCADE"),
        sa.ForeignKeyConstraint(["account_id"], ["accounts.id"], ondelete="SET NULL"),
        sa.CheckConstraint(
            "outcome IN ('answered','tool_error','refused','failed','unknown')",
            name="ck_company_data_calls_outcome",
        ),
        sa.CheckConstraint(
            "entry IN ('chat','routine','workflow','coding_tool')",
            name="ck_company_data_calls_entry",
        ),
        sa.CheckConstraint("place IN ('room','private','app')", name="ck_company_data_calls_place"),
    )
    op.create_index("ix_company_data_calls_tool", "company_data_calls", ["tenant_id", "tool", "at"])
    op.create_index("ix_company_data_calls_time", "company_data_calls", ["tenant_id", "at"])
    op.create_index("ix_company_data_calls_account", "company_data_calls", ["account_id", "at"])


def downgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.drop_table("company_data_calls")
