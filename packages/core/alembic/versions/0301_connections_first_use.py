"""Connections: shared at once, approved once by each person, no review of tools.

`connection_approvals` holds a person's yes to a connection somebody else added, filled from the
yeses they gave before, and `connections.preapproved` leaves the question out (the operator's
connections and those the move made). `connection_shares` loses its state: a share that waited for
an admin now stands, but not one the move asked for by itself, which would open an agent's server
to people nobody chose. `connection_tools` has one row per name, with the strictest level its
wordings had, empty for the default. `connection_consents` keeps only the channels the move wrote.
`connections.paused_by` lets whoever paused one resume it. The requests, the skills, the
messages about them and a timer's note of whose turn set it go, and so do the run asks that failed
for a person: they were told, and the first use asks again. Contract: the release still
running reads the dropped columns and tables. The downgrade brings them back empty, so an admin
reviews again and people are asked again, and the agents' connections go back to asking.

downgrade: destructive
schema: contract
"""

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision: str = "0301_connections_first_use"
down_revision: str | None = "0300_message_choices_publish"
branch_labels: str | None = None
depends_on: str | None = None

_UUID = postgresql.UUID(as_uuid=True)
_PLACE = ("tenant_id", "account_id", "agent_id", "connection_id")
_KINDS = "'share', 'review', 'ownerless', 'publish', 'answers', 'routines'"


def _at(name: str) -> sa.Column[object]:
    return sa.Column(name, sa.DateTime(timezone=True), nullable=True)


def _now(name: str) -> sa.Column[object]:
    return sa.Column(name, sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False)


def _key(table: str, column: str, to: str, ondelete: str = "CASCADE") -> sa.ForeignKeyConstraint:
    name = f"fk_{table}_{column if to == 'accounts' else to}"
    return sa.ForeignKeyConstraint([column], [f"{to}.id"], ondelete=ondelete, name=name)


def _account(table: str, column: str) -> None:
    op.add_column(table, sa.Column(column, _UUID, nullable=True))
    op.create_foreign_key(
        f"fk_{table}_{column}", table, "accounts", [column], ["id"], ondelete="SET NULL"
    )


def _message_kinds(values: str) -> None:
    op.drop_constraint("ck_message_choices_kind", "message_choices", type_="check")
    op.create_check_constraint("ck_message_choices_kind", "message_choices", f"kind IN ({values})")


def _consent_place(*columns: str) -> None:
    op.create_unique_constraint(
        "uq_connection_consents_place", "connection_consents", columns,
        postgresql_nulls_not_distinct=True,
    )  # fmt: skip


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.create_table(
        "connection_approvals",
        sa.Column("connection_id", _UUID, nullable=False),
        sa.Column("account_id", _UUID, nullable=False),
        sa.Column("tenant_id", _UUID, nullable=False),
        _now("approved_at"),
        sa.PrimaryKeyConstraint("connection_id", "account_id", name="pk_connection_approvals"),
        _key("connection_approvals", "connection_id", "connections"),
        _key("connection_approvals", "account_id", "accounts"),
        _key("connection_approvals", "tenant_id", "tenants"),
    )
    op.execute(
        "INSERT INTO connection_approvals (connection_id, account_id, tenant_id, approved_at) "
        "SELECT connection_id, account_id, tenant_id, min(allowed_at) FROM connection_consents "
        "WHERE account_id IS NOT NULL GROUP BY connection_id, account_id, tenant_id"
    )
    op.execute("DELETE FROM connection_consents WHERE kind <> 'channel'")
    # The checks and the unique constraint that name the column go with it.
    op.drop_column("connection_consents", "kind")
    op.alter_column("connection_consents", "platform", server_default=None)
    _consent_place(*_PLACE, "platform", "place_id")

    op.add_column(
        "connections",
        sa.Column("preapproved", sa.Boolean(), server_default=sa.text("false"), nullable=False),
    )
    op.execute(
        "UPDATE connections SET preapproved = true WHERE signed_server IS NOT NULL OR id IN "
        "(SELECT connection_id FROM connection_moves WHERE connection_id IS NOT NULL "
        "UNION SELECT own_connection_id FROM connection_moves WHERE own_connection_id IS NOT NULL)"
    )
    _account("connections", "paused_by")
    op.drop_column("connections", "skills")
    op.drop_column("connections", "reviewed")

    op.execute(
        "DELETE FROM connection_shares s USING connection_requests r "
        "WHERE r.share_id = s.id AND s.state = 'pending' AND r.payload ? 'moved'"
    )
    op.drop_index("ix_connection_shares_state", "connection_shares")
    for column in ("state", "decided_by", "decided_at", "told_at", "retry_at"):
        op.drop_column("connection_shares", column)
    op.create_index("ix_connection_shares_tenant", "connection_shares", ["tenant_id"])

    op.execute(
        "UPDATE connection_tools t SET level = (ARRAY['none', 'ask', 'full'])[s.level] FROM "
        "(SELECT connection_id, name, "
        "min(array_position(ARRAY['none', 'ask', 'full'], level)) AS level "
        "FROM connection_tools GROUP BY connection_id, name) s "
        "WHERE s.connection_id = t.connection_id AND s.name = t.name"
    )
    op.execute(
        "DELETE FROM connection_tools t USING connection_tools newer "
        "WHERE newer.connection_id = t.connection_id AND newer.name = t.name "
        "AND (newer.noted_at, newer.digest) > (t.noted_at, t.digest)"
    )
    # The primary key goes with its column.
    for column in ("digest", "reviewed_by", "reviewed_at"):
        op.drop_column("connection_tools", column)
    op.create_primary_key("pk_connection_tools", "connection_tools", ["connection_id", "name"])

    op.drop_table("connection_requests")
    op.drop_table("connection_skills")
    # Answers about publishing are of the kind `routines` now: who turned them off gets none.
    op.execute(
        "INSERT INTO message_choices (account_id, kind, tenant_id, off) "
        "SELECT account_id, 'routines', tenant_id, true FROM message_choices "
        "WHERE kind = 'answers' AND off ON CONFLICT (account_id, kind) DO UPDATE SET off = true"
    )
    op.execute("DELETE FROM message_choices WHERE kind IN ('share', 'review', 'answers')")
    _message_kinds("'ownerless', 'publish', 'routines'")
    op.drop_column("task_continuations", "own_turn")
    op.execute(
        "UPDATE feature_values SET value = 'on' WHERE key = 'agent_connections' AND value = 'ask'"
    )
    op.execute("DELETE FROM connection_run_asks WHERE state = 'failed' AND account_id IS NOT NULL")


def downgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.execute(
        "UPDATE feature_values SET value = 'ask' WHERE key = 'agent_connections' AND value = 'on'"
    )
    op.add_column(
        "task_continuations",
        sa.Column("own_turn", sa.Boolean(), server_default=sa.text("false"), nullable=False),
    )
    _message_kinds(_KINDS)
    op.create_table(
        "connection_skills",
        sa.Column("tenant_id", _UUID, nullable=False),
        sa.Column("connection_id", _UUID, nullable=False),
        sa.Column("uri", sa.Text(), nullable=False),
        sa.Column("name", sa.Text(), nullable=False),
        sa.Column("digest", sa.Text(), nullable=False),
        sa.Column("state", sa.Text(), server_default="waiting", nullable=False),
        _now("noted_at"),
        sa.PrimaryKeyConstraint("connection_id", "uri", name="pk_connection_skills"),
        _key("connection_skills", "tenant_id", "tenants"),
        _key("connection_skills", "connection_id", "connections"),
        sa.CheckConstraint("state IN ('waiting', 'approved')", name="ck_connection_skills_state"),
    )
    op.create_table(
        "connection_requests",
        sa.Column("id", _UUID, server_default=sa.text("gen_random_uuid()"), nullable=False),
        sa.Column("tenant_id", _UUID, nullable=False),
        sa.Column("kind", sa.Text(), nullable=False),
        sa.Column("connection_id", _UUID, nullable=True),
        sa.Column("share_id", _UUID, nullable=True),
        sa.Column(
            "payload", postgresql.JSONB(), server_default=sa.text("'{}'::jsonb"), nullable=False
        ),
        sa.Column("requested_by", _UUID, nullable=True),
        sa.Column("requester_platform", sa.Text(), nullable=True),
        sa.Column("requester_platform_user_id", sa.Text(), nullable=True),
        sa.Column("state", sa.Text(), server_default="open", nullable=False),
        sa.Column("decided_by", _UUID, nullable=True),
        *(_at(name) for name in ("decided_at", "carded_at", "told_at", "retry_at", "no_admin_at")),
        _now("created_at"),
        sa.PrimaryKeyConstraint("id", name="pk_connection_requests"),
        _key("connection_requests", "tenant_id", "tenants"),
        _key("connection_requests", "connection_id", "connections"),
        _key("connection_requests", "share_id", "connection_shares"),
        _key("connection_requests", "requested_by", "accounts", "SET NULL"),
        _key("connection_requests", "decided_by", "accounts", "SET NULL"),
        sa.CheckConstraint(
            "kind IN ('share', 'tools', 'skills')", name="ck_connection_requests_kind"
        ),
        sa.CheckConstraint(
            "state IN ('open', 'approved', 'declined')", name="ck_connection_requests_state"
        ),
        sa.CheckConstraint(
            "(kind = 'share' OR share_id IS NULL)"
            " AND (kind <> 'share' OR share_id IS NOT NULL OR state = 'declined')"
            " AND (kind = 'share' OR connection_id IS NOT NULL)",
            name="ck_connection_requests_subject",
        ),
    )
    op.create_index(
        "uq_connection_requests_open", "connection_requests", ["connection_id", "kind", "share_id"],
        unique=True, postgresql_where=sa.text("state = 'open'"), postgresql_nulls_not_distinct=True,
    )  # fmt: skip
    op.create_index("ix_connection_requests_state", "connection_requests", ["tenant_id", "state"])

    # A digest cannot be brought back: the next listing notes each tool again, to be reviewed.
    op.execute("DELETE FROM connection_tools")
    op.drop_constraint("pk_connection_tools", "connection_tools", type_="primary")
    op.add_column("connection_tools", sa.Column("digest", sa.Text(), nullable=False))
    _account("connection_tools", "reviewed_by")
    op.add_column("connection_tools", _at("reviewed_at"))
    op.create_primary_key(
        "pk_connection_tools", "connection_tools", ["connection_id", "name", "digest"]
    )

    op.drop_index("ix_connection_shares_tenant", "connection_shares")
    op.add_column(
        "connection_shares",
        sa.Column("state", sa.Text(), server_default="approved", nullable=False),
    )
    op.alter_column("connection_shares", "state", server_default="pending")
    op.create_check_constraint(
        "ck_connection_shares_state", "connection_shares", "state IN ('pending', 'approved')"
    )
    _account("connection_shares", "decided_by")
    for name in ("decided_at", "told_at", "retry_at"):
        op.add_column("connection_shares", _at(name))
    op.create_index("ix_connection_shares_state", "connection_shares", ["tenant_id", "state"])

    op.add_column(
        "connections", sa.Column("skills", sa.Text(), server_default="review", nullable=False)
    )
    op.create_check_constraint(
        "ck_connections_skills", "connections", "skills IN ('review', 'free')"
    )
    op.add_column(
        "connections",
        sa.Column("reviewed", sa.Boolean(), server_default=sa.text("false"), nullable=False),
    )
    op.drop_column("connections", "paused_by")
    op.drop_column("connections", "preapproved")

    op.drop_constraint("uq_connection_consents_place", "connection_consents", type_="unique")
    op.add_column(
        "connection_consents",
        sa.Column("kind", sa.Text(), server_default="channel", nullable=False),
    )
    op.alter_column("connection_consents", "kind", server_default=None)
    op.alter_column("connection_consents", "platform", server_default="")
    _consent_place(*_PLACE, "kind", "platform", "place_id")
    for name, rule in (
        ("kind", "kind IN ('conversation', 'routine', 'watch', 'workflow', 'channel', 'private')"),
        ("person", "account_id IS NOT NULL OR kind = 'channel'"),
        ("platform", "(kind IN ('conversation', 'channel')) = (platform <> '')"),
        ("place", "(kind = 'private') = (place_id = '')"),
    ):
        op.create_check_constraint(f"ck_connection_consents_{name}", "connection_consents", rule)
    op.drop_table("connection_approvals")
