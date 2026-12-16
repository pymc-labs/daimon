"""Drop the history store that `0260_history_store` and `0264_history_chat_copy` built.

Daimon no longer keeps a copy of a workspace's chat. Those two migrations stay in the chain
(a migration on `main` is never edited), so a database that never ran them builds the empty
store and this drops it in the same run. Where the `history` schema exists, what goes:

- The schema, cascading: its tables, indexes, row policies, functions, the `callers` table
  and every grant on them. Copied rows are lost.
- The per-database limits the store's `settle()` set on its logins
  (`idle_in_transaction_session_timeout`, `lock_timeout`, `statement_timeout`,
  `plan_cache_mode`): each is reset only on a role that exists and only where it still holds
  the value `settle()` wrote. Where this login may not reset one, it is logged with the
  statement an admin of the role should run, and left.
- The `vector` extension, which the store needed, wherever nothing else uses it: also one
  installed before `0260_history_store`. Where something else still uses it, or this login
  may not drop it, the extension is left and that is logged with the statement its owner
  may run once nothing uses it.

The roles themselves (`definer`, `sync_writer`, `reader`, `replayer`) stay: the
infrastructure made them, and they belong to the whole database server. A database without
the `history` schema is left exactly as it was: no limit is reset and no extension dropped,
since neither can be the store's.

During a deploy the release still running is unharmed: its app never reads the store (its
erasure entry for the store is a stub and the store's tool list is empty). Only a running
history copy worker breaks, so stop it before this runs.

The downgrade builds the store again, empty, with the two earlier migrations' own code.
Copied rows do not come back; a database backup holds them.

Revision ID: 0266_drop_history_store
Revises: 0265_publish_request_cards

downgrade: destructive
schema: contract
"""

from __future__ import annotations

import importlib.util
import logging
from pathlib import Path
from types import ModuleType
from typing import NamedTuple

import sqlalchemy as sa
from alembic import op

revision: str = "0266_drop_history_store"
down_revision: str | None = "0265_publish_request_cards"
branch_labels: str | None = None
depends_on: str | None = None

SCHEMA = "history"
EXTENSION = "vector"

# Not under `alembic`: Alembic puts a NullHandler there and `env.py` sets up no logging, so a
# warning there never reaches the person running `alembic upgrade`. Here it goes to whatever
# the process set up, or else to stderr.
_log = logging.getLogger("daimon.migrations")

_INSUFFICIENT_PRIVILEGE = "42501"
_DEPENDENT_OBJECTS_STILL_EXIST = "2BP01"


class Roles(NamedTuple):
    """The store's database roles, as `0260_history_store` names them."""

    definer: str = "definer"
    sync_writer: str = "sync_writer"
    reader: str = "reader"
    replayer: str = "replayer"


ROLES = Roles()

# Each limit `settle()` wrote for a login that exists and still holds that value, as in
# `0260_history_store`, with the statement that resets it.
_SETTLED = """
SELECT l.login, s.name,
       pg_catalog.format('ALTER ROLE %I IN DATABASE %I RESET %I',
                         l.login, pg_catalog.current_database(), s.name)
  FROM pg_catalog.unnest(CAST(:logins AS text[])) AS l(login)
  JOIN pg_catalog.pg_roles r ON r.rolname = l.login
  JOIN pg_catalog.pg_db_role_setting d
    ON d.setrole = r.oid
   AND d.setdatabase = (SELECT oid FROM pg_catalog.pg_database
                         WHERE datname = pg_catalog.current_database())
 CROSS JOIN LATERAL (VALUES
   ('idle_in_transaction_session_timeout', '10s', true),
   ('lock_timeout', '5s', true),
   ('statement_timeout', CASE WHEN l.login = :reader THEN '30s' ELSE '120s' END,
    l.login <> :sync_writer),
   ('plan_cache_mode', 'force_custom_plan', l.login <> :sync_writer)
 ) AS s(name, value, wanted)
 WHERE s.wanted AND s.name || '=' || s.value = ANY (d.setconfig)
 ORDER BY l.login, s.name
"""


def _sqlstate(err: sa.exc.DBAPIError) -> str | None:
    return getattr(err.orig, "sqlstate", None) or getattr(err.orig, "pgcode", None)


def _attempt(statement: str) -> str | None:
    """Run `statement` in a savepoint; the SQLSTATE it failed with, or None."""
    bind = op.get_bind()
    try:
        with bind.begin_nested():
            bind.execute(sa.text(statement))
    except sa.exc.DBAPIError as err:
        return _sqlstate(err) or "unknown"
    return None


def reset_limits(roles: Roles = ROLES) -> None:
    """Reset each limit `settle()` wrote on the store's logins; log one this login may not."""
    found = op.get_bind().execute(
        sa.text(_SETTLED),
        {
            "logins": [roles.sync_writer, roles.reader, roles.replayer],
            "reader": roles.reader,
            "sync_writer": roles.sync_writer,
        },
    )
    for login, name, statement in found.all():
        failed = _attempt(statement)
        if failed == _INSUFFICIENT_PRIVILEGE:
            _log.warning(
                "history store: this login may not reset %s on role %s, so it is left; "
                "an admin of the role should run: %s;",
                name,
                login,
                statement,
            )
        elif failed is not None:
            raise RuntimeError(f"history store: {statement} failed with SQLSTATE {failed}")


def drop_extension(name: str = EXTENSION) -> None:
    """Drop the extension the store used, never what depends on it; log why it is left
    and the statement that drops it."""
    bind = op.get_bind()
    if not bind.scalar(
        sa.text("SELECT 1 FROM pg_catalog.pg_extension WHERE extname = :name"), {"name": name}
    ):
        return
    statement = str(
        bind.scalar(
            sa.text("SELECT pg_catalog.format('DROP EXTENSION %I', CAST(:n AS text))"), {"n": name}
        )
    )
    failed = _attempt(statement)
    if failed == _DEPENDENT_OBJECTS_STILL_EXIST:
        _log.warning(
            "history store: the %s extension is still used by something else, so it is left; "
            "once nothing uses it, its owner may run: %s;",
            name,
            statement,
        )
    elif failed == _INSUFFICIENT_PRIVILEGE:
        _log.warning(
            "history store: this login may not drop the %s extension, so it is left; once "
            "nothing uses it, its owner may run: %s;",
            name,
            statement,
        )
    elif failed is not None:
        raise RuntimeError(f"history store: {statement} failed with SQLSTATE {failed}")


def remove_store(schema: str = SCHEMA, roles: Roles = ROLES, extension: str = EXTENSION) -> None:
    """Take the store in `schema` out, with the limits and extension it brought. A test
    passes a schema, roles and extension of its own."""
    bind = op.get_bind()
    if not bind.scalar(
        sa.text("SELECT 1 FROM pg_catalog.pg_namespace WHERE nspname = :schema"),
        {"schema": schema},
    ):
        _log.info("history store: no %s schema here, so nothing to remove", schema)
        return
    op.execute(sa.text("SET LOCAL lock_timeout = '5s'"))
    reset_limits(roles)
    op.execute(sa.text(f"DROP SCHEMA {schema} CASCADE"))
    drop_extension(extension)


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
    _earlier("history_store").install()
    _earlier("history_chat_copy").install()
