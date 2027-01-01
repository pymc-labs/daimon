"""Record the id of the agent that asked for a key, beside its name.

No backfill: a request made before this has no id, and the web refuses its ambiguous follow-up.

downgrade: destructive
schema: expand
"""

from __future__ import annotations

import sqlalchemy as sa
from alembic import op

revision: str = "0323_credential_responder_agent"
down_revision: str | None = "0322_private_session_place"
branch_labels: str | None = None
depends_on: str | None = None


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.add_column("credential_requests", sa.Column("responder_agent_id", sa.Text(), nullable=True))


def downgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.drop_column("credential_requests", "responder_agent_id")
