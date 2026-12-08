"""turn_origins: who started the turn.

`started_by` is `person` when a person's own message started the turn, `routine` for a
scheduled or event run, and `key` for a turn started with a key. Admission decides it and
the platform that wrote the origin stores it. It is nullable with no default: an origin
written before this migration, or by code that does not set it yet, holds NULL, and a
read that needs a person reads nothing for it. Downgrading drops the column.

downgrade: destructive
schema: expand
"""

import sqlalchemy as sa
from alembic import op

revision: str = "0255_turn_origin_started_by"
down_revision: str | None = "0254_data_source_and_directory"
branch_labels: str | None = None
depends_on: str | None = None


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.add_column("turn_origins", sa.Column("started_by", sa.Text(), nullable=True))


def downgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.drop_column("turn_origins", "started_by")
