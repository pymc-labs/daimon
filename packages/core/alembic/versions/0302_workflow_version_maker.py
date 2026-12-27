"""Who made a workflow version's steps, apart from who published it.

`workflow_versions.maker_account_id` is whom its runs act as. Someone else publishing new data
(a schedule's time or values, an input's default) keeps it; until now it was the publisher.
The previous release runs on it too: `contract` only because it backfills.

downgrade: destructive
schema: contract
"""

import sqlalchemy as sa
from alembic import op

revision: str = "0302_workflow_version_maker"
down_revision: str | None = "0301_connections_first_use"
branch_labels: str | None = None
depends_on: str | None = None

TABLE = "workflow_versions"


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.add_column(TABLE, sa.Column("maker_account_id", sa.Uuid(), nullable=True))
    op.create_foreign_key(
        f"fk_{TABLE}_maker_account_id",
        TABLE,
        "accounts",
        ["maker_account_id"],
        ["id"],
        ondelete="SET NULL",
    )
    op.execute(f"UPDATE {TABLE} SET maker_account_id = published_by_account_id")
    op.create_index("ix_workflow_versions_maker", TABLE, ["maker_account_id"])


def downgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.drop_column(TABLE, "maker_account_id")
