#!/usr/bin/env bash
# Source this file to keep the test URL in the current shell.
export DAIMON_DATABASE__TEST_URL="${DAIMON_DATABASE__TEST_URL:-postgresql+asyncpg://daimon:daimon@localhost:5432/daimon_test_nc_dev}"

uv run python - <<'PY' &&
import asyncio

import asyncpg
import pytest
from daimon.testing.db import preflight_test_database
from sqlalchemy.engine import make_url


async def create_database() -> None:
    try:
        url = make_url(preflight_test_database("public").url)
    except (ValueError, pytest.skip.Exception):
        raise SystemExit(
            "Set DAIMON_DATABASE__TEST_URL to a local daimon_test_nc_<name> database."
        ) from None
    if url.drivername != "postgresql+asyncpg":
        raise SystemExit("Use postgresql+asyncpg:// for DAIMON_DATABASE__TEST_URL.")

    options = url.set(database="postgres").translate_connect_args(username="user")
    connection = await asyncpg.connect(**options)
    try:
        exists = await connection.fetchval(
            "SELECT 1 FROM pg_database WHERE datname = $1", url.database
        )
        if not exists:
            await connection.execute(f'CREATE DATABASE "{url.database}"')
    finally:
        await connection.close()


asyncio.run(create_database())
PY
    # Alembic reads the URL through ConfigParser, which expands percent escapes.
    DAIMON_DATABASE_URL="${DAIMON_DATABASE__TEST_URL//%/%%}" uv run alembic upgrade head
