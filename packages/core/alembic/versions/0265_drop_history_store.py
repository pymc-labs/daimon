"""Drop the history store that `0260_history_store` and `0264_history_chat_copy` built.

Daimon no longer keeps a copy of a workspace's chat. Those two migrations stay in the chain
(a migration on `main` is never edited), so a database that never ran them builds the empty
store and this drops it in the same run. What goes:

- The `history` schema, cascading: its tables, indexes, row policies, functions, the
  `callers` table and every grant on them. Copied rows are lost.
- The per-database limits the store's `settle()` set on its logins
  (`idle_in_transaction_session_timeout`, `lock_timeout`, `statement_timeout`,
  `plan_cache_mode`): each is reset only on a role that exists and only where it still holds
  the value `settle()` wrote. A login that may not reset one is warned about and skipped.
- The `vector` extension, which only the store used, unless something else depends on it or
  this login may not drop it: then it is warned about and left.

The roles themselves (`definer`, `sync_writer`, `reader`, `replayer`) stay: the
infrastructure made them, and they belong to the whole database server. A database that
never had the store is left as it was.

Stop any history copy worker before this runs: its writes fail once the store is gone.

The downgrade builds the store again, empty, with the two earlier migrations' own code.

Revision ID: 0265_drop_history_store
Revises: 0264_history_chat_copy

downgrade: destructive
schema: contract
"""

from __future__ import annotations

import importlib.util
from pathlib import Path
from types import ModuleType
from typing import NamedTuple

import sqlalchemy as sa
from alembic import op

revision: str = "0265_drop_history_store"
down_revision: str | None = "0264_history_chat_copy"
branch_labels: str | None = None
depends_on: str | None = None

SCHEMA = "history"


class Roles(NamedTuple):
    """The store's database roles, as `0260_history_store` names them."""

    definer: str = "definer"
    sync_writer: str = "sync_writer"
    reader: str = "reader"
    replayer: str = "replayer"


ROLES = Roles()

# The limits `settle()` writes for a login (name, value, whether it sets it on that login),
# as in `0260_history_store`; `p_login`, `p_reader` and `p_sync_writer` are bound below.
_LIMITS = """
(VALUES
  ('idle_in_transaction_session_timeout', '10s', true),
  ('lock_timeout', '5s', true),
  ('statement_timeout', CASE WHEN p_login = p_reader THEN '30s' ELSE '120s' END,
   p_login <> p_sync_writer),
  ('plan_cache_mode', 'force_custom_plan', p_login <> p_sync_writer)
) AS s(name, value, wanted)
"""

_RESET_LIMITS = (
    """
DO $reset$
DECLARE
  p_sync_writer text := @sync_writer@;
  p_reader text := @reader@;
  p_replayer text := @replayer@;
  p_login name;
  r record;
BEGIN
  FOREACH p_login IN ARRAY ARRAY[p_sync_writer, p_reader, p_replayer] LOOP
    CONTINUE WHEN NOT EXISTS (SELECT 1 FROM pg_catalog.pg_roles WHERE rolname = p_login);
    FOR r IN
      SELECT s.name, s.value FROM """
    + _LIMITS
    + """ WHERE s.wanted
         AND EXISTS (
           SELECT 1 FROM pg_catalog.pg_db_role_setting d
            WHERE d.setrole = (SELECT oid FROM pg_catalog.pg_roles WHERE rolname = p_login)
              AND d.setdatabase = (SELECT oid FROM pg_catalog.pg_database
                                    WHERE datname = pg_catalog.current_database())
              AND s.name || '=' || s.value = ANY (d.setconfig))
    LOOP
      BEGIN
        EXECUTE pg_catalog.format('ALTER ROLE %I IN DATABASE %I RESET %I', p_login,
                                  pg_catalog.current_database(), r.name);
      EXCEPTION WHEN insufficient_privilege THEN
        RAISE WARNING 'history store: "%" may not reset % on role "%"; an admin of the role '
                      'should run: ALTER ROLE % IN DATABASE % RESET %',
                      current_user, r.name, p_login, p_login,
                      pg_catalog.current_database(), r.name;
      END;
    END LOOP;
  END LOOP;
END $reset$
"""
)

_DROP_VECTOR = """
DO $extension$
BEGIN
  IF EXISTS (SELECT 1 FROM pg_catalog.pg_extension WHERE extname = 'vector') THEN
    DROP EXTENSION vector;
  END IF;
EXCEPTION
  WHEN dependent_objects_still_exist THEN
    RAISE WARNING 'history store: the vector extension is still used by something else; left';
  WHEN insufficient_privilege THEN
    RAISE WARNING 'history store: "%" may not drop the vector extension; left', current_user;
END $extension$
"""


def _literal(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def statements(schema: str = SCHEMA, roles: Roles = ROLES) -> list[str]:
    """Every statement that takes the store in `schema` out, in order. A test passes a schema
    and roles of its own."""
    reset = (
        _RESET_LIMITS.replace("@sync_writer@", _literal(roles.sync_writer))
        .replace("@reader@", _literal(roles.reader))
        .replace("@replayer@", _literal(roles.replayer))
    )
    return [
        "SET LOCAL lock_timeout = '5s'",
        reset,
        f"DROP SCHEMA IF EXISTS {schema} CASCADE",
        _DROP_VECTOR,
    ]


def remove_store(schema: str = SCHEMA, roles: Roles = ROLES) -> None:
    for sql in statements(schema, roles):
        op.execute(sa.text(sql))


def upgrade() -> None:
    remove_store()


def _earlier(slug: str) -> ModuleType:
    """The earlier migration `<number>_<slug>.py` beside this one, loaded by its path."""
    (path,) = (p for p in Path(__file__).parent.glob("*.py") if p.stem.partition("_")[2] == slug)
    spec = importlib.util.spec_from_file_location(f"migration_{slug}", path)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def downgrade() -> None:
    # The empty store, so the two earlier migrations' own downgrades have it to take down.
    # Copied rows do not come back: a database backup holds them.
    _earlier("history_store").install()
    _earlier("history_chat_copy").install()
