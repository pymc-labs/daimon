"""Index the Teams messages that still wait or whose sender is still owed a notice.

Every look for them reads the oldest first and finds few or none, in a table that keeps a
row for every message of the last days. Without the index each look reads all of it.

Built concurrently, outside the migration transaction, so messages keep being recorded. A
build that is cut off leaves an invalid index, which slows writes a little and serves no
read; the migration run again drops and rebuilds it. Only adds an index; marked `contract`
because the migration lint counts any concurrent build with that retry step as one.

schema: contract
downgrade: safe
"""

from __future__ import annotations

import importlib.util
from pathlib import Path
from typing import TYPE_CHECKING, cast

if TYPE_CHECKING:
    from collections.abc import Callable
from alembic import op

revision: str = "0324_teams_message_open_idx"
down_revision: str | None = "0323_teams_message_lifecycle"
branch_labels: str | None = None
depends_on: str | None = None

INDEX = "ix_teams_message_admissions_open"
DEFINITION = (
    "teams_message_admissions (created_at, tenant_id, channel_id, message_id)"
    " WHERE handled IS FALSE"
    " OR (shown_at IS NULL AND ending IN ('failed', 'unknown', 'refused'))"
)


def _index_retry_check() -> Callable[[str], bool]:
    path = Path(__file__).with_name("0289_github_token_expiry_idx.py")
    spec = importlib.util.spec_from_file_location("migration_github_token_expiry_idx", path)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return cast("Callable[[str], bool]", module.index_needs_rebuild)


def upgrade() -> None:
    needs_rebuild = _index_retry_check()
    with op.get_context().autocommit_block():
        if needs_rebuild(INDEX):
            op.execute(f"DROP INDEX CONCURRENTLY IF EXISTS {INDEX}")
        op.execute(f"CREATE INDEX CONCURRENTLY IF NOT EXISTS {INDEX} ON {DEFINITION}")


def downgrade() -> None:
    with op.get_context().autocommit_block():
        op.execute(f"DROP INDEX CONCURRENTLY IF EXISTS {INDEX}")
