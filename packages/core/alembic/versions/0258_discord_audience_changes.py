"""discord_audience_changes: count the changes the bot folds into a server's room facts.

`discord_audience_state.changes` counts the changes the bot folded into a server's complete
set in place (`count_change`), moved only for a workspace whose copy of the
server is on. With `generation` it is main's mark, which a read of the copy compares with
the mark its directory was published under. The bot writes nothing new for any other
workspace, so the column stays 0 there.

The counter only goes up, like the store's content epoch and the directory's generation: a
CHECK keeps it at 0 or more, and a trigger refuses an UPDATE that lowers it, since a value set
back would let a directory published under the lower mark match again. Its row is deleted
only with its workspace. The trigger fires only on an UPDATE that names `changes`, which no
code before this migration writes, so their writes run exactly as before; the migration is
`contract` only because a trigger on an existing table is never classed `expand`.

The store's login reads it through `data.ws_discord_audience_state`, which gains the column
at its end; it gets no grant on the table. Downgrading puts the view back as it was, with its
grant, and drops the column.

Role names take the optional prefix of `data_store` (`alembic -x role_prefix=<p>`).

downgrade: destructive
schema: contract
"""

from __future__ import annotations

import re

import sqlalchemy as sa
from alembic import context, op

revision: str = "0258_discord_audience_changes"
down_revision: str | None = "0257_copy_work"
branch_labels: str | None = None
depends_on: str | None = None

#: The views of main's tables this migration changes, with the columns each shows after it,
#: in order. A view it does not name keeps the columns `data_store` gave it.
MAIN_VIEW_COLUMNS: dict[str, tuple[str, ...]] = {
    # Main's mark: the generation of its complete set and the changes folded into it since.
    "data.ws_discord_audience_state": (
        "tenant_id",
        "complete",
        "generation",
        "fresh_until",
        "changes",
    ),
}

#: The CHECK that keeps the counter at 0 or more.
CHANGES_CHECK = "ck_discord_audience_state_changes"
_REFUSE_BACK = """CREATE FUNCTION public.discord_audience_refuse_changes_back() RETURNS trigger
  LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $$
BEGIN
  RAISE EXCEPTION USING MESSAGE = format('public.%s.changes never goes back: a directory '
    'published under %s changes would match again', TG_TABLE_NAME, NEW.changes);
END $$"""
_CHANGES_UP = """CREATE TRIGGER discord_audience_state_changes_up
  BEFORE UPDATE OF changes ON discord_audience_state FOR EACH ROW
  WHEN (NEW.changes < OLD.changes)
  EXECUTE FUNCTION public.discord_audience_refuse_changes_back()"""
_WITH_CHANGES = """CREATE OR REPLACE VIEW data.ws_discord_audience_state WITH (security_barrier) AS
  SELECT tenant_id, complete, generation, fresh_until, changes FROM public.discord_audience_state
   WHERE tenant_id = NULLIF(current_setting('daimon.tenant_id', true), '')::uuid"""
_WITHOUT_CHANGES = """CREATE VIEW data.ws_discord_audience_state WITH (security_barrier) AS
  SELECT tenant_id, complete, generation, fresh_until FROM public.discord_audience_state
   WHERE tenant_id = NULLIF(current_setting('daimon.tenant_id', true), '')::uuid"""


def _prefix() -> str:
    prefix = context.get_x_argument(as_dictionary=True).get("role_prefix", "")
    if prefix and not re.fullmatch(r"[a-z][a-z0-9_]{0,24}", prefix):
        raise RuntimeError("role_prefix is lower-case letters, digits and underscores")
    return prefix


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.add_column(
        "discord_audience_state",
        sa.Column("changes", sa.BigInteger(), server_default=sa.text("0"), nullable=False),
    )
    op.create_check_constraint(CHANGES_CHECK, "discord_audience_state", "changes >= 0")
    op.execute(_REFUSE_BACK)
    op.execute("REVOKE ALL ON FUNCTION public.discord_audience_refuse_changes_back() FROM PUBLIC")
    op.execute(_CHANGES_UP)
    op.execute(_WITH_CHANGES)


def downgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.execute("DROP VIEW data.ws_discord_audience_state")
    op.execute(_WITHOUT_CHANGES)
    op.execute(f"GRANT SELECT ON data.ws_discord_audience_state TO {_prefix()}daimon_app")
    op.execute("DROP TRIGGER discord_audience_state_changes_up ON discord_audience_state")
    op.execute("DROP FUNCTION public.discord_audience_refuse_changes_back()")
    op.drop_column("discord_audience_state", "changes")
