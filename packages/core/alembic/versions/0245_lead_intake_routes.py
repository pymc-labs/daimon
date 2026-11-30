"""Record the route another team's enquiry was captured for, beside its other plaintext columns.

`lead_intakes.route` holds a routed enquiry's route name and the users its thread tags, so no
release's save of the encrypted payload can drop them. A nullable column: the release still
running ignores it, and never delivers a routed enquiry (its revision is 0).

downgrade: safe
schema: expand
"""

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects.postgresql import JSONB

revision = "0245_lead_intake_routes"
down_revision = "0244_lead_intake_notices"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.add_column("lead_intakes", sa.Column("route", JSONB(), nullable=True))


def downgrade() -> None:
    op.drop_column("lead_intakes", "route")
