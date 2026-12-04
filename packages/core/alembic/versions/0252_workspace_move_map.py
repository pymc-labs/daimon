"""workspace_move_map: resources copied to another Anthropic workspace, old ID to new.

`daimon deployment move-workspace copy` records each copied agent, environment,
skill, skill version and memory store here, and its rewrite step reads the map
to rewrite stored references. A new table: the release still running never
reads it.

downgrade: safe
schema: expand
"""

from __future__ import annotations

import sqlalchemy as sa
from alembic import op

revision: str = "0252_workspace_move_map"
down_revision: str | None = "0251_routine_last_problem"
branch_labels: str | None = None
depends_on: str | None = None


def upgrade() -> None:
    op.create_table(
        "workspace_move_map",
        sa.Column("kind", sa.Text(), nullable=False),
        sa.Column("old_id", sa.Text(), nullable=False),
        sa.Column("new_id", sa.Text(), nullable=False),
        sa.Column("source_version", sa.Text(), nullable=True),
        sa.Column(
            "copied_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False
        ),
        sa.Column(
            "updated_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False
        ),
        sa.PrimaryKeyConstraint("kind", "old_id", name="pk_workspace_move_map"),
    )


def downgrade() -> None:
    op.drop_table("workspace_move_map")
