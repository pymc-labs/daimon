"""Record how a Discord message ended, and what the pass still owes its sender.

Six nullable columns, and an index of the messages that are still open: every process looks
for those every 30 seconds, and would otherwise read the whole table. An old release writes
none of the columns and runs on.

The index is built concurrently, outside the migration transaction, so writes continue. A
run cut off there leaves the columns, and the index missing or invalid. Run the migration
again: it keeps the columns and builds an invalid index anew. Only adds; marked `contract`
because the migration lint counts any concurrent build with that retry step as one.

downgrade: destructive
schema: contract
"""

import sqlalchemy as sa
from alembic import op

revision: str = "0325_discord_message_endings"
down_revision: str | None = "0324_teams_message_open_idx"
branch_labels: str | None = None
depends_on: str | None = None

TABLE = "discord_message_admissions"
INDEX = "ix_discord_message_admissions_open"
COLUMNS = {
    "ending": "text",
    "decided_at": "timestamptz",
    "shown_at": "timestamptz",
    "offered_intent_id": "uuid",
    "pass_seen_at": "timestamptz",
    "picker_id": "uuid",
}


def add_columns() -> None:
    for name, kind in COLUMNS.items():
        op.execute(f"ALTER TABLE {TABLE} ADD COLUMN IF NOT EXISTS {name} {kind}")


def index_needs_rebuild() -> bool:
    building = op.get_bind().scalar(
        sa.text(
            "SELECT EXISTS (SELECT 1 FROM pg_stat_progress_create_index "
            "WHERE index_relid = pg_index.indexrelid) "
            "FROM pg_index WHERE indexrelid = to_regclass(:n) AND NOT indisvalid"
        ),
        {"n": INDEX},
    )
    if building:
        raise RuntimeError(f"Index build for {INDEX} is still running. Retry the migration later.")
    return building is not None


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    add_columns()
    with op.get_context().autocommit_block():  # commits the columns, releasing their lock
        if index_needs_rebuild():
            op.execute(f"DROP INDEX CONCURRENTLY IF EXISTS {INDEX}")
        op.execute(
            f"CREATE INDEX CONCURRENTLY IF NOT EXISTS {INDEX} "
            f"ON {TABLE} (created_at, tenant_id, message_id) "
            "WHERE handled IS FALSE"
            " OR (shown_at IS NULL AND ending IN ('failed', 'unknown', 'refused'))"
        )


def downgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    for name in reversed(COLUMNS):  # the index goes with its columns
        op.drop_column(TABLE, name)
