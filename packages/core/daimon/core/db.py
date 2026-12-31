"""Async engine + session factory builders for daimon-core.

Pure dependency-injection helpers. There is NO module-level engine and NO
`get_session()` singleton — the CLI entrypoint constructs one at startup and
threads the `async_sessionmaker` into stores as an explicit parameter.
"""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator, Iterator
from contextlib import asynccontextmanager, contextmanager
from contextvars import ContextVar
from typing import Final, Literal, TypedDict

import structlog
from daimon.core.config import load_crypto_settings
from daimon.core.db_transient import is_database_io_failure, sqlstate
from sqlalchemy import text
from sqlalchemy.ext.asyncio import (
    AsyncEngine,
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)
from sqlalchemy.pool import NullPool

DatabaseRole = Literal["app", "advisory_lock", "migrate"]

_archive_engine: ContextVar[AsyncEngine | None] = ContextVar("archive_engine", default=None)


@contextmanager
def use_archive_database(engine: AsyncEngine) -> Iterator[None]:
    """Bind the database of an isolated application runtime."""
    token = _archive_engine.set(engine)
    try:
        yield
    finally:
        _archive_engine.reset(token)


@asynccontextmanager
async def archive_database() -> AsyncIterator[async_sessionmaker[AsyncSession]]:
    """Open archive transactions independently of the caller's transaction."""
    bound = _archive_engine.get()
    if bound is not None:
        yield async_sessionmaker(bound, expire_on_commit=False)
        return
    from daimon.core.config import load_settings

    database = load_settings().database
    engine = create_async_engine(
        str(database.url),
        poolclass=NullPool,
        hide_parameters=True,
        **database_connection_options(role="app", apply_role_timeouts=database.apply_role_timeouts),
    )
    if database.apply_role_timeouts:
        engine.update_execution_options(**{_APP_TIMEOUT_POLICY: True})
    try:
        yield async_sessionmaker(engine, expire_on_commit=False)
    finally:
        await engine.dispose()


_KEEPALIVES = {
    "tcp_keepalives_idle": "30",
    "tcp_keepalives_interval": "10",
    "tcp_keepalives_count": "3",
}
_PROVIDER_LOCK_TIMEOUT_MS = "900000"
_ROLE_TIMEOUTS: dict[DatabaseRole, dict[str, str]] = {
    "app": {
        "idle_in_transaction_session_timeout": _PROVIDER_LOCK_TIMEOUT_MS,
        "statement_timeout": "60000",
    },
    "advisory_lock": {
        "idle_in_transaction_session_timeout": _PROVIDER_LOCK_TIMEOUT_MS,
        "lock_timeout": "0",
        "statement_timeout": "0",
    },
    "migrate": {
        "idle_in_transaction_session_timeout": "0",
        "lock_timeout": "0",
        "statement_timeout": "0",
    },
}
_WRITER_TIMEOUTS = {"lock_timeout": "2000", "statement_timeout": "10000"}
_APP_TIMEOUT_POLICY = "daimon_app_timeout_policy"


class _ConnectionOptions(TypedDict, total=False):
    connect_args: dict[str, dict[str, str]]


def database_connection_options(
    *, role: DatabaseRole, apply_role_timeouts: bool
) -> _ConnectionOptions:
    """Share asyncpg startup settings with Alembic's separate engine."""
    if not apply_role_timeouts:
        return {}
    return {"connect_args": {"server_settings": _KEEPALIVES | _ROLE_TIMEOUTS[role]}}


async def allow_provider_lock_wait(session: AsyncSession) -> None:
    """Give a transaction waiting on a provider-backed lock its longer budget."""
    if not session.get_bind().get_execution_options().get(_APP_TIMEOUT_POLICY):
        return
    # Our role default comes from asyncpg's startup packet (source=client).
    # SET LOCAL is source=session, so a caller's own timeout takes precedence.
    await session.execute(
        text("""
            SELECT set_config('statement_timeout', :timeout, true)
            FROM pg_settings
            WHERE name = 'statement_timeout' AND source = 'client'
              AND current_setting('statement_timeout') <> '0'
        """),
        {"timeout": _PROVIDER_LOCK_TIMEOUT_MS},
    )


async def allow_provider_transaction_idle(session: AsyncSession) -> None:
    """Keep a long provider operation's lock transaction alive while it waits on I/O."""
    if not session.get_bind().get_execution_options().get(_APP_TIMEOUT_POLICY):
        return
    # Our role default has source=client. Preserve an explicit SET or SET LOCAL.
    await session.execute(
        text("""
            SELECT set_config('idle_in_transaction_session_timeout', '0', true)
            FROM pg_settings
            WHERE name = 'idle_in_transaction_session_timeout' AND source = 'client'
        """)
    )


def build_writer_engine(url: str, *, apply_role_timeouts: bool = False) -> AsyncEngine:
    """One connection for a background writer, so it never takes one from a request.

    Each statement commits by itself: a writer whose network stops holds no row lock. The server
    ends a statement that waits, so nothing waits behind it either.
    """
    return create_async_engine(
        url,
        pool_size=1,
        max_overflow=0,
        pool_pre_ping=True,
        pool_recycle=1800,
        hide_parameters=True,
        isolation_level="AUTOCOMMIT",
        connect_args={
            "server_settings": (_KEEPALIVES if apply_role_timeouts else {}) | _WRITER_TIMEOUTS
        },
    )


def build_engine(
    url: str,
    *,
    echo: bool = False,
    pool_size: int = 5,
    max_overflow: int = 10,
    pool_timeout: float = 30.0,
    role: DatabaseRole = "app",
    apply_role_timeouts: bool = False,
) -> AsyncEngine:
    """Build an `AsyncEngine` for the given DSN.

    The caller owns lifecycle and must `await engine.dispose()` on shutdown.
    Bounded pools require pool_size + max_overflow >= 4 at startup, reserving
    independent preparation and mutation slots and their nested-query headroom.

    Adapters hold one engine for the whole process lifetime, so pooled
    connections outlive any single turn and go idle for hours between them. A
    managed Postgres reached over a private network path drops such connections
    without a FIN, and the pool cannot tell: it hands the dead socket back and
    the next query fails with `ConnectionDoesNotExistError`. `pool_pre_ping`
    validates on checkout and transparently substitutes a fresh connection;
    `pool_recycle` retires connections before they reach that idle window.

    Pre-ping only covers checkout, so a connection that dies mid-statement
    (a failover, say) still raises — that needs retry at the adapter boundary.
    """
    if pool_size > 0 and max_overflow >= 0 and pool_size + max_overflow < 4:
        raise ValueError(
            "Session fences require pool_size + max_overflow >= 4 "
            "to reserve independent preparation and mutation capacity"
        )
    # hide_parameters keeps bound values (agent keys, tokens) out of the
    # SQL text that database errors carry into logs and error reports.
    engine = create_async_engine(
        url,
        echo=echo,
        pool_pre_ping=True,
        pool_recycle=1800,
        hide_parameters=True,
        pool_size=pool_size,
        max_overflow=max_overflow,
        pool_timeout=pool_timeout,
        **database_connection_options(role=role, apply_role_timeouts=apply_role_timeouts),
    )
    if apply_role_timeouts:
        if role == "app":
            engine.update_execution_options(**{_APP_TIMEOUT_POLICY: True})
        elif role == "advisory_lock":
            # Session-level locks outlive transactions. Leave the connection
            # outside a transaction between probes even if one forgets to commit.
            engine.update_execution_options(isolation_level="AUTOCOMMIT")
    return engine


def build_session_factory(
    engine: AsyncEngine,
    *,
    crypto_keys: tuple[str, ...] | None = None,
    allow_plaintext: bool | None = None,
) -> async_sessionmaker[AsyncSession]:
    """Build an `async_sessionmaker` bound to `engine`.

    `expire_on_commit=False` so Pydantic mapping in stores can read attributes
    after commit without a reload. Without crypto keys, agent key writes are
    refused unless `allow_plaintext` (default: the crypto settings) opts in.
    """
    if crypto_keys is None or allow_plaintext is None:
        crypto = load_crypto_settings()
        if crypto_keys is None:
            crypto_keys = tuple(k.get_secret_value() for k in crypto.keys)
        if allow_plaintext is None:
            allow_plaintext = crypto.allow_plaintext
    if not crypto_keys:
        log = structlog.get_logger(__name__)
        if allow_plaintext:
            log.warning("agent_env.encryption_disabled", allow_plaintext=True)
        else:
            log.error(
                "agent_env.encryption_keys_missing",
                hint="set DAIMON_CRYPTO__KEYS; agent key writes are refused until then",
            )
    return async_sessionmaker(
        engine,
        expire_on_commit=False,
        class_=AsyncSession,
        info={"crypto_keys": crypto_keys, "crypto_allow_plaintext": allow_plaintext},
    )


@asynccontextmanager
async def read_only_snapshot(
    sessions: async_sessionmaker[AsyncSession],
) -> AsyncIterator[AsyncSession]:
    """Read one PostgreSQL snapshot on a fresh transaction that ends on exit."""
    async with sessions() as session:
        await session.execute(text("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY"))
        yield session


MIGRATE_HINT: Final = (
    "database not migrated.\n  run: uv run alembic upgrade head\n"
    "  (with DAIMON_DATABASE_URL set to your target DB)"
)
_UNDEFINED_TABLE: Final = "42P01"
_MIGRATED_CHECK_S: Final = 10


def is_unmigrated(error: BaseException) -> bool:
    """Whether a query failed because a table it needs was never created."""
    return sqlstate(error) == _UNDEFINED_TABLE


async def ensure_database_migrated(sessionmaker: async_sessionmaker[AsyncSession]) -> None:
    """End the process with `MIGRATE_HINT` when the database has no Daimon tables.

    Every process that serves calls this first (`tests/parity/test_database_migrated.py`).
    A database that cannot be reached is left to the caller, which has its own answer to it.
    """
    try:
        async with asyncio.timeout(_MIGRATED_CHECK_S), sessionmaker() as session:
            found = await session.scalar(text("SELECT to_regclass('tenants') IS NOT NULL"))
    except Exception as error:
        if not is_database_io_failure(error):
            raise
        return
    if not found:
        raise SystemExit(MIGRATE_HINT)
