"""main_facts_age: the store's login can tell how long main's room facts have been unusable.

A read of copied history that main's room facts keep out says "try again" only while that can
help: once they have been unusable for longer than a restart or a publish takes, a person must
act (`daimon.data.store.read`). How long is read from main's rows, so the store's views of them
gain the column that dates each:

- `data.ws_discord_audience_state.updated_at`: when the bot last withdrew or published the set.
- `data.ws_tenant_access_policies.updated_at`: when the policy was last written. With no state
  row yet, facts are owed from then on, since the bot publishes them for a server once its
  policy names internal roles.

Each view gains its column at its end; grants on a replaced view stand. Downgrading puts each
view back as it was, with its grants.

Role names take the optional prefix of `data_store` (`alembic -x role_prefix=<p>`).

downgrade: safe
schema: expand
"""

from __future__ import annotations

import re

from alembic import context, op

revision: str = "0273_main_facts_age"
down_revision: str | None = "0272_delete_review"
branch_labels: str | None = None
depends_on: str | None = None

#: The views of main's tables this migration changes, with the columns each shows after it,
#: in order. A view it does not name keeps the columns an earlier migration gave it.
MAIN_VIEW_COLUMNS: dict[str, tuple[str, ...]] = {
    "data.ws_tenant_access_policies": (
        "tenant_id",
        "policy",
        "enabled_backends",
        "enabled_backends_explicit",
        "updated_at",
    ),
    "data.ws_discord_audience_state": (
        "tenant_id",
        "complete",
        "generation",
        "fresh_until",
        "changes",
        "withdrawals",
        "updated_at",
    ),
}

_POLICIES = """CREATE OR REPLACE VIEW data.ws_tenant_access_policies WITH (security_barrier) AS
  SELECT tenant_id, policy, enabled_backends, enabled_backends_explicit, updated_at
    FROM public.tenant_access_policies
   WHERE tenant_id = NULLIF(current_setting('daimon.tenant_id', true), '')::uuid"""
_STATE = """CREATE OR REPLACE VIEW data.ws_discord_audience_state WITH (security_barrier) AS
  SELECT tenant_id, complete, generation, fresh_until, changes, withdrawals, updated_at
    FROM public.discord_audience_state
   WHERE tenant_id = NULLIF(current_setting('daimon.tenant_id', true), '')::uuid"""
#: Each view as it was before, for the downgrade, with the logins that read it.
_BEFORE: tuple[tuple[str, str, tuple[str, ...]], ...] = (
    (
        "data.ws_tenant_access_policies",
        """CREATE VIEW data.ws_tenant_access_policies WITH (security_barrier) AS
  SELECT tenant_id, policy, enabled_backends, enabled_backends_explicit
    FROM public.tenant_access_policies
   WHERE tenant_id = NULLIF(current_setting('daimon.tenant_id', true), '')::uuid""",
        ("daimon_app",),
    ),
    (
        "data.ws_discord_audience_state",
        """CREATE VIEW data.ws_discord_audience_state WITH (security_barrier) AS
  SELECT tenant_id, complete, generation, fresh_until, changes, withdrawals
    FROM public.discord_audience_state
   WHERE tenant_id = NULLIF(current_setting('daimon.tenant_id', true), '')::uuid""",
        ("daimon_app", "daimon_data_definer"),
    ),
)


def _prefix() -> str:
    prefix = context.get_x_argument(as_dictionary=True).get("role_prefix", "")
    if prefix and not re.fullmatch(r"[a-z][a-z0-9_]{0,24}", prefix):
        raise RuntimeError("role_prefix is lower-case letters, digits and underscores")
    return prefix


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.execute(_POLICIES)
    op.execute(_STATE)


def downgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    p = _prefix()
    for name, view, readers in _BEFORE:
        op.execute(f"DROP VIEW {name}")
        op.execute(view)
        for role in readers:
            op.execute(f"GRANT SELECT ON {name} TO {p}{role}")
