"""Keep what a workflow step's lane held before its first turn.

`workflow_steps.files_before` holds short keys of the files the lane's session listed before
the step's first turn, which the step never takes as its own. Rows that exist already get
`[]`: a step in flight takes the lane's files as before. Rows made later start NULL. A new
nullable column: the release still running never reads it.

downgrade: destructive
schema: expand
"""

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects.postgresql import JSONB

revision = "0248_step_files_before"
down_revision = "0247_delivered_files"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.add_column(
        "workflow_steps",
        sa.Column("files_before", JSONB(), server_default=sa.text("'[]'::jsonb"), nullable=True),
    )
    op.alter_column("workflow_steps", "files_before", server_default=None)


def downgrade() -> None:
    op.drop_column("workflow_steps", "files_before")
