"""Unwrap watch channel ids stored as `root='<id>'`.

Some older watches kept `parent_channel_id` as the literal text `root='<id>'` instead of
the channel id. Each such row gets the bare id, and keeps what it had under
`source_state.root_channel_id`. A row that already has that key is left as it is. The
downgrade restores only a row whose kept value is of that form and whose channel id is still
the one the upgrade wrote, so a later edit stays. Data only.

downgrade: safe
schema: contract
"""

from __future__ import annotations

from alembic import op

revision: str = "0255_watch_root_channel_ids"
down_revision: str | None = "0254_discord_raw_audience_facts"
branch_labels: str | None = None
depends_on: str | None = None


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.execute(
        """
        UPDATE watches SET
            source_state = source_state || jsonb_build_object('root_channel_id', parent_channel_id),
            parent_channel_id = substring(parent_channel_id FROM '^root=''([0-9]+)''$')
        WHERE parent_channel_id ~ '^root=''[0-9]+''$'
          AND NOT source_state ? 'root_channel_id'
        """
    )


def downgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.execute(
        """
        UPDATE watches SET
            parent_channel_id = source_state->>'root_channel_id',
            source_state = source_state - 'root_channel_id'
        WHERE source_state->>'root_channel_id' ~ '^root=''[0-9]+''$'
          AND parent_channel_id
            = substring(source_state->>'root_channel_id' FROM '^root=''([0-9]+)''$')
        """
    )
