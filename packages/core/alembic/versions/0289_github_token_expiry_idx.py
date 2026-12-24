"""Index GitHub token rows by expiry, revoke time and requester.

Every index is built concurrently, outside the migration transaction, so writes
continue; a run cut off mid-build leaves an invalid index, which a retried run
builds again after the previous build has stopped. Only adds indexes; marked `contract` because the
migration lint counts any concurrent build with that retry step as one.

schema: contract
downgrade: safe
"""

from __future__ import annotations

import sqlalchemy as sa
from alembic import op

revision: str = "0289_github_token_expiry_idx"
down_revision: str | None = "0288_door_offers"
branch_labels: str | None = None
depends_on: str | None = None

INDEXES: dict[str, str] = {
    "ix_github_issued_tokens_live_expiry": (
        "github_issued_tokens (expires_at) WHERE status IN ('stored', 'delivered')"
    ),
    "ix_github_issued_tokens_due": (
        "github_issued_tokens (revoke_after)"
        " WHERE status = 'delivered' AND revoke_after IS NOT NULL"
    ),
    "ix_github_issued_tokens_closed": (
        "github_issued_tokens (expires_at) WHERE status IN ('revoked', 'pending')"
    ),
    "ix_github_issued_tokens_requester": "github_issued_tokens (requester_account_id)",
}


def index_needs_rebuild(name: str) -> bool:
    building = op.get_bind().scalar(
        sa.text(
            "SELECT EXISTS (SELECT 1 FROM pg_stat_progress_create_index "
            "WHERE index_relid = pg_index.indexrelid) "
            "FROM pg_index WHERE indexrelid = to_regclass(:n) AND NOT indisvalid"
        ),
        {"n": name},
    )
    if building:
        raise RuntimeError(f"Index build for {name} is still running. Retry the migration later.")
    return building is not None


def upgrade() -> None:
    with op.get_context().autocommit_block():
        for name, definition in INDEXES.items():
            if index_needs_rebuild(name):
                op.execute(f"DROP INDEX CONCURRENTLY IF EXISTS {name}")
            op.execute(f"CREATE INDEX CONCURRENTLY IF NOT EXISTS {name} ON {definition}")


def downgrade() -> None:
    with op.get_context().autocommit_block():
        for name in INDEXES:
            op.execute(f"DROP INDEX CONCURRENTLY IF EXISTS {name}")
