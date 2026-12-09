"""addon_bindings: the operator's binding of an add-on family's connection in a workspace.

`daimon addons bind` writes one row per workspace and connection: which family reads
through it and the settings the family's model checked, such as an endpoint. A binding
holds no secret. Deleting a workspace deletes its bindings. Main's login alone writes and
reads it; the data store's login gets no grant. A new table: the release still running
never reads it. Downgrading drops it and the bindings in it.

downgrade: destructive
schema: expand
"""

from __future__ import annotations

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision: str = "0259_addon_bindings"
down_revision: str | None = "0258_account_identities"
branch_labels: str | None = None
depends_on: str | None = None


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.create_table(
        "addon_bindings",
        sa.Column("tenant_id", sa.Uuid(), nullable=False),
        sa.Column("connection", sa.Text(), nullable=False),
        sa.Column("family", sa.Text(), nullable=False),
        sa.Column(
            "settings",
            postgresql.JSONB(astext_type=sa.Text()),
            server_default=sa.text("'{}'::jsonb"),
            nullable=False,
        ),
        sa.Column("set_by", sa.Text(), nullable=False),
        sa.Column(
            "set_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False
        ),
        sa.ForeignKeyConstraint(["tenant_id"], ["tenants.id"], ondelete="CASCADE"),
        sa.PrimaryKeyConstraint("tenant_id", "connection", name="pk_addon_bindings"),
    )


def downgrade() -> None:
    op.drop_table("addon_bindings")
