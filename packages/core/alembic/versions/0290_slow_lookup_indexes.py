"""Index five lookups that scan a table or a whole session.

Every index is built concurrently, outside the migration transaction, so writes
continue. A retried run refuses to drop an active build and rebuilds an
abandoned invalid index. Only adds indexes; marked `contract` because the
migration lint counts any concurrent build with that retry step as one.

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

revision: str = "0290_slow_lookup_indexes"
down_revision: str | None = "0289_github_token_expiry_idx"
branch_labels: str | None = None
depends_on: str | None = None

INDEXES: dict[str, str] = {
    "ix_thread_sessions_ma_session": "thread_sessions (ma_session_id)",
    "ix_journal_session_turn": "journal (session_id, (event ->> 'turn_id'), sequence)",
    "ix_tenant_ledger_payment_intent": (
        "tenant_ledger (payment_intent) WHERE payment_intent IS NOT NULL"
    ),
    "ix_journal_tenant_id": "journal (tenant_id)",
    "ix_security_audit_account": (
        "security_audit_events (account_id, tenant_id) WHERE account_id IS NOT NULL"
    ),
}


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
        for name, definition in INDEXES.items():
            if needs_rebuild(name):
                op.execute(f"DROP INDEX CONCURRENTLY IF EXISTS {name}")
            op.execute(f"CREATE INDEX CONCURRENTLY IF NOT EXISTS {name} ON {definition}")


def downgrade() -> None:
    with op.get_context().autocommit_block():
        for name in INDEXES:
            op.execute(f"DROP INDEX CONCURRENTLY IF EXISTS {name}")
