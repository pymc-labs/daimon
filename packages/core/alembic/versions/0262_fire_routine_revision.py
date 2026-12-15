"""Keep the routine revision a fire started under on its grant.

`lead_intake_executions.routine_revision` is `mcp_identity.routine_revision` of the routine
as the fire claimed it. A tool call of the fire is placed, and its writes approved, only
while the routine still has that revision: an edit during the fire never moves it to
another owner or room. NULL on a grant an older release made, which places nothing.
Nullable column: the release still running neither reads nor writes it.

downgrade: safe
schema: expand
"""

import sqlalchemy as sa
from alembic import op

revision = "0262_fire_routine_revision"
down_revision = "0261_github_user_access_cache"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.add_column("lead_intake_executions", sa.Column("routine_revision", sa.Text(), nullable=True))


def downgrade() -> None:
    op.drop_column("lead_intake_executions", "routine_revision")
