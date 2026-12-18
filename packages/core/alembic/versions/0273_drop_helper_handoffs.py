"""Delete hand-offs left over from a helper's provider switch.

Such a hand-off names a listed helper of an agent that answered the thread itself as
the place's agent (channel, else workspace), written after the helper was listed.
Routing ignored it; a helper can no longer write one, so the rows are deleted and the
check that ignored them goes. A downgrade restores nothing: the older build ignored
these rows, and a missing row reads the same.

downgrade: safe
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
            CROSS JOIN LATERAL (
              SELECT COALESCE(
                (SELECT c.agent_name FROM channel_config AS c
                 WHERE c.tenant_id = b.tenant_id AND c.channel_id = b.parent_channel_id
                   AND c.mode = 'agent' AND c.agent_name <> ''),
                (SELECT t.agent_name FROM tenant_config AS t
                 WHERE t.tenant_id = b.tenant_id AND t.mode = 'agent' AND t.agent_name <> '')
              ) AS name
            ) AS place
            WHERE h.tenant_id = b.tenant_id
              AND h.helper_agent_id = b.responder_ma_agent_id
              AND h.created_at <= b.updated_at
              AND s.platform = b.platform
              AND s.thread_id = b.thread_id
              -- The snapshot keeps the native name, which may carry the tenant prefix.
              AND s.effective_config ->> 'agent_name'
                IN (place.name, left(b.tenant_id::text, 8) || '-' || place.name)
          )
        """
    )


def downgrade() -> None:
    """The deleted rows stay gone; the older build ignored them, so nothing reads them."""
    op.execute("SET LOCAL lock_timeout = '5s'")
