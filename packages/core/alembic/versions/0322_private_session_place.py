"""Say where the sessions of an open private chat run, if made before that was kept.

Such a session names only the channel it is billed to, which for a chat opened from a channel is
another one than the direct message it runs in, so nothing queued for the chat could start. Each
gets what a new session of the chat stores, an ended one too: the newest counts, whatever its
status. One without an open conversation of the same account stays as it is. `contract` only because
it writes rows: the previous release runs on it too. A downgrade restores nothing: the place is
true, and that release stores it for its own sessions.

downgrade: safe
schema: contract
"""

from __future__ import annotations

from alembic import op

revision: str = "0322_private_session_place"
down_revision: str | None = "0321_github_request_turn"
branch_labels: str | None = None
depends_on: str | None = None


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.execute(
        """
        UPDATE thread_sessions s SET
            origin_platform = s.platform,
            origin_channel_id = c.channel_id,
            origin_thread_id = s.thread_id
        FROM direct_message_conversations c
        WHERE s.origin_platform IS NULL
          AND s.origin_channel_id IS NULL
          AND c.tenant_id = s.tenant_id
          AND c.platform = s.platform
          AND c.account_id = s.account_id
          AND c.scope_id = s.thread_id
        """
    )


def downgrade() -> None:
    """The places stay: the older release reads them as it reads those of its own sessions."""
    op.execute("SET LOCAL lock_timeout = '5s'")
