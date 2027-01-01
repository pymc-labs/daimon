"""Index the Slack messages that are still owed something.

The periodic pass looks for them every half minute, also when there are none. The
index is built concurrently, outside the migration transaction, so writes continue. A
build that was cut off leaves an invalid index, which costs writes and serves no read;
running the migration again drops it and builds a new one. Only adds an index; marked
`contract` because the migration lint counts that retry step as one.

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

revision: str = "0326_slack_open_messages_idx"
down_revision: str | None = "0325_slack_message_endings"
branch_labels: str | None = None
depends_on: str | None = None

INDEX = "ix_slack_event_dedup_open"
DEFINITION = (
    "slack_event_dedup (created_at, team_id, channel, event_ts) "
    "WHERE handled IS FALSE "
    "OR (shown_at IS NULL AND ending IN ('failed', 'unknown', 'refused'))"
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
