"""Keep what a workflow step's lane held before its first turn.

`workflow_steps.files_before` holds short keys of the files the lane's session listed before
the step's first turn, which the step never takes as its own. NULL until then; a step
already sent when this lands keeps out only what earlier steps hold. A new nullable column:
the release still running never reads it.

downgrade: destructive
schema: expand
"""

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects.postgresql import JSONB

revision = "0250_step_files_before"
down_revision = "0249_mcp_token_renewal_root"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.add_column(
        "workflow_steps",
        sa.Column("files_before", JSONB(), nullable=True),
    )


def downgrade() -> None:
    op.drop_column("workflow_steps", "files_before")
