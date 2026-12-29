"""Workflow triggers take the kind `message`, which any chat message can start.

The check on `workflow_triggers.kind` takes it, and a partial index finds a workspace's message
triggers on every message. No row has the kind yet, so a release still running changes nothing.
Downgrading drops the triggers of the new kind with their events.

downgrade: destructive
schema: contract
"""

import sqlalchemy as sa
from alembic import op

revision: str = "0312_workflow_message_trigger"
down_revision: str | None = "0311_github_person_request"
branch_labels: str | None = None
depends_on: str | None = None

_BEFORE = "'manual', 'schedule', 'webhook', 'event', 'call', 'mention', 'poll'"
_AFTER = "'manual', 'schedule', 'webhook', 'event', 'call', 'mention', 'message', 'poll'"


def _kinds(values: str) -> None:
    op.drop_constraint("ck_workflow_triggers_kind", "workflow_triggers", type_="check")
    op.create_check_constraint(
        "ck_workflow_triggers_kind", "workflow_triggers", f"kind IN ({values})"
    )


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    _kinds(_AFTER)
    op.create_index(
        "ix_workflow_triggers_message",
        "workflow_triggers",
        ["tenant_id"],
        postgresql_where=sa.text("kind = 'message'"),
    )


def downgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.drop_index("ix_workflow_triggers_message", table_name="workflow_triggers")
    op.execute("DELETE FROM workflow_triggers WHERE kind = 'message'")
    _kinds(_BEFORE)
