"""Keep what a routine's latest run reported kept it from its task.

`routines.last_problem` is the category the run that started a streak of them gave
`report_routine_problem`, NULL after a run that reported none, so the routine's owner is
told once per streak. `last_problem_claim_at` is that run's claim, so a notice of it that
goes unsent ends only its own streak. Nullable columns: the release still running neither
reads nor writes them.

downgrade: safe
schema: expand
"""

import sqlalchemy as sa
from alembic import op

revision = "0251_routine_last_problem"
down_revision = "0250_step_files_before"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.add_column("routines", sa.Column("last_problem", sa.Text(), nullable=True))
    op.add_column(
        "routines",
        sa.Column("last_problem_claim_at", sa.DateTime(timezone=True), nullable=True),
    )


def downgrade() -> None:
    op.drop_column("routines", "last_problem_claim_at")
    op.drop_column("routines", "last_problem")
