"""Delete hand-offs left over from a helper's provider switch.

Such a hand-off names a listed helper of an agent that answered the thread itself,
written after the helper was listed. Routing ignored it; a helper can no longer write
one, so the rows are deleted and the check that ignored them goes. A deleted row
cannot be told apart from a deliberate hand-off afterwards.

downgrade: unsupported
schema: contract
"""

from alembic import op

revision = "0273_drop_helper_handoffs"
down_revision = "0272_page_watch_platforms"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.execute(
        """
        DELETE FROM thread_agent_bindings AS b
        WHERE b.kind = 'handoff'
          AND NOT b.deleted
          AND EXISTS (
            SELECT 1
            FROM agent_helpers AS h
            JOIN thread_sessions AS s
              ON s.tenant_id = h.tenant_id AND s.ma_agent_id = h.agent_id
            WHERE h.tenant_id = b.tenant_id
              AND h.helper_agent_id = b.responder_ma_agent_id
              AND h.created_at <= b.updated_at
              AND s.platform = b.platform
              AND s.thread_id = b.thread_id
          )
        """
    )


def downgrade() -> None:
    raise NotImplementedError("Deleted leftover hand-offs cannot be restored")
