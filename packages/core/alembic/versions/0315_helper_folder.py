"""Helpers: a folder each turn shares with them, and more than one conversation per agent.

`helper_folder_files` holds the folder's files until the turn's origin goes, and
`turn_origins.helper_folder_token` is the capability in its links; `helper_folder_blocked`
says the asking agent's own sandbox can't reach it. `helper_asks` gains the
helper's own conversation (`lane`), its job in a few words (`title`), for a temporary
helper how the asking agent set it up (`setup`), and `stop_requested`, set while a running
ask is being stopped.

The `child-threads-cutoff` row of `usage_reconcile_progress` records when Claude's own copies
and subagents began to be billed, so no automatic settle bills what they used before, as
`web-search-cutoff` does for searches.

The release still running is not affected: it reads neither the columns, the table nor the row.

downgrade: destructive
schema: contract
"""

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision: str = "0315_helper_folder"
down_revision: str | None = "0314_gemini_pending_deletes"
branch_labels: str | None = None
depends_on: str | None = None

_UUID = postgresql.UUID(as_uuid=True)


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.add_column("turn_origins", sa.Column("helper_folder_token", sa.Text(), nullable=True))
    op.add_column(
        "turn_origins",
        sa.Column(
            "helper_folder_blocked", sa.Boolean(), server_default=sa.text("false"), nullable=False
        ),
    )
    op.add_column("helper_asks", sa.Column("lane", sa.Text(), nullable=True))
    op.add_column("helper_asks", sa.Column("title", sa.Text(), nullable=True))
    op.add_column("helper_asks", sa.Column("setup", postgresql.JSONB(), nullable=True))
    op.add_column(
        "helper_asks",
        sa.Column("stop_requested", sa.Boolean(), server_default=sa.text("false"), nullable=False),
    )
    op.create_table(
        "helper_folder_files",
        sa.Column("origin_id", _UUID, nullable=False),
        sa.Column("path", sa.Text(), nullable=False),
        sa.Column("tenant_id", _UUID, nullable=False),
        sa.Column("content", sa.LargeBinary(), nullable=False),
        sa.Column("size", sa.Integer(), nullable=False),
        sa.Column("sha256", sa.Text(), nullable=False),
        sa.Column(
            "old_sha256s", sa.ARRAY(sa.Text()), server_default=sa.text("'{}'"), nullable=False
        ),
        sa.Column("deleted", sa.Boolean(), server_default=sa.text("false"), nullable=False),
        sa.Column("ask_id", _UUID, nullable=True),
        sa.Column(
            "updated_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False
        ),
        sa.ForeignKeyConstraint(["origin_id"], ["turn_origins.id"], ondelete="CASCADE"),
        sa.ForeignKeyConstraint(["tenant_id"], ["tenants.id"], ondelete="CASCADE"),
        sa.PrimaryKeyConstraint("origin_id", "path", name="pk_helper_folder_files"),
    )
    op.execute(
        "INSERT INTO usage_reconcile_progress (managed_session_id, covered_through) "
        "VALUES ('child-threads-cutoff', now()) ON CONFLICT (managed_session_id) DO NOTHING"
    )


def downgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.execute(
        "DELETE FROM usage_reconcile_progress WHERE managed_session_id = 'child-threads-cutoff'"
    )
    op.drop_table("helper_folder_files")
    op.drop_column("helper_asks", "stop_requested")
    op.drop_column("helper_asks", "setup")
    op.drop_column("helper_asks", "title")
    op.drop_column("helper_asks", "lane")
    op.drop_column("turn_origins", "helper_folder_blocked")
    op.drop_column("turn_origins", "helper_folder_token")
