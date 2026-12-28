"""Record when a GitHub access request waits for the person's own account.

downgrade: safe
schema: expand
"""

from __future__ import annotations

import sqlalchemy as sa
from alembic import op

revision: str = "0310_github_person_request"
down_revision: str | None = "0309_github_person_answers"
branch_labels: str | None = None
depends_on: str | None = None


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.add_column("github_access_requests", sa.Column("waits_for", sa.String(), nullable=True))


def downgrade() -> None:
    op.drop_column("github_access_requests", "waits_for")
