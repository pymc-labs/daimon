"""identity_fact_views: the store's login reads a person's whole identity through four views.

A read through Server history decides with each person's local account, their command-line
principals, their accounts at outside tools and the groups of the workspace file's
head revision (`daimon.core.audience.identity`). The store's login reads none of the four tables
that hold these: each is shown through a security-barrier view in `data`, filtered to the
workspace the transaction names (`daimon.tenant_id`), owned by the migration login and granted
SELECT to the store's app group alone. With no workspace named a view shows no row.
`data.ws_file_head` shows only the head (the highest revision), whether or not an erasure
changed it.

The views stop a query that forgot its filter. They are not a wall against a process that
holds the store's login, which can name any workspace. Each names its own columns, so a later
change to one of main's tables needs no new view unless it changes a column named here.

Role names take the optional prefix of `data_store` (`alembic -x role_prefix=<p>`). New views
only: the release still running never reads them.

downgrade: safe
schema: expand
"""

from __future__ import annotations

import re

from alembic import context, op

revision: str = "0275_identity_fact_views"
down_revision: str | None = "0274_addon_bindings"
branch_labels: str | None = None
depends_on: str | None = None

#: Main's tables these views show, in the order of `MAIN_VIEWS`.
MAIN_READS: tuple[str, ...] = (
    "platform_principals",
    "cli_principals",
    "account_identities",
    "workspace_file_revisions",
)
#: One view of each in `data`, by its own name, filtered to the transaction's workspace.
MAIN_VIEWS: tuple[str, ...] = (
    "data.ws_principals",
    "data.ws_cli_principals",
    "data.ws_identities",
    "data.ws_file_head",
)
#: The columns each view shows: what the facts statement reads, and the workspace its filter
#: uses.
MAIN_VIEW_COLUMNS: dict[str, tuple[str, ...]] = {
    # A chat key's account: one unique lookup by workspace, platform and user id.
    "data.ws_principals": ("tenant_id", "platform", "external_id", "account_id"),
    # Each command-line principal of an account.
    "data.ws_cli_principals": ("tenant_id", "os_user", "account_id"),
    # Each outside account linked to an account.
    "data.ws_identities": ("tenant_id", "account_id", "provider", "namespace", "subject"),
    # The head: its number, its add-on families (in the body), its groups and reader lines.
    "data.ws_file_head": ("tenant_id", "revision", "body", "groups", "readers"),
}

_VIEWS: tuple[str, ...] = (
    """CREATE VIEW data.ws_principals WITH (security_barrier) AS
  SELECT tenant_id, platform, external_id, account_id FROM public.platform_principals
   WHERE tenant_id = NULLIF(current_setting('daimon.tenant_id', true), '')::uuid""",
    """CREATE VIEW data.ws_cli_principals WITH (security_barrier) AS
  SELECT tenant_id, os_user, account_id FROM public.cli_principals
   WHERE tenant_id = NULLIF(current_setting('daimon.tenant_id', true), '')::uuid""",
    """CREATE VIEW data.ws_identities WITH (security_barrier) AS
  SELECT tenant_id, account_id, provider, namespace, subject FROM public.account_identities
   WHERE tenant_id = NULLIF(current_setting('daimon.tenant_id', true), '')::uuid""",
    """CREATE VIEW data.ws_file_head WITH (security_barrier) AS
  SELECT tenant_id, revision, body, groups, readers FROM public.workspace_file_revisions
   WHERE tenant_id = NULLIF(current_setting('daimon.tenant_id', true), '')::uuid
   ORDER BY revision DESC LIMIT 1""",
)


def _prefix() -> str:
    prefix = context.get_x_argument(as_dictionary=True).get("role_prefix", "")
    if prefix and not re.fullmatch(r"[a-z][a-z0-9_]{0,24}", prefix):
        raise RuntimeError("role_prefix is lower-case letters, digits and underscores")
    return prefix


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    app = f"{_prefix()}daimon_app"
    for statement in _VIEWS:
        op.execute(statement)
    for view in MAIN_VIEWS:
        op.execute(f"GRANT SELECT ON {view} TO {app}")


def downgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    for view in reversed(MAIN_VIEWS):
        op.execute(f"DROP VIEW {view}")
