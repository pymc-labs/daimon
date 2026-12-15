"""The GitHub access schema can be removed and restored on a fresh database."""

from __future__ import annotations

import importlib.util
import uuid
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
from alembic.migration import MigrationContext
from alembic.operations import Operations
from daimon.testing.factories import make_tenant
from sqlalchemy import text
from sqlalchemy.engine import Connection
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession


def _load_migration(revision: str = "0048_github_access_foundation"):
    path = Path(__file__).parents[1] / f"alembic/versions/{revision}.py"
    spec = importlib.util.spec_from_file_location(f"migration_{revision}", path)
    assert spec and spec.loader
    migration = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(migration)
    return migration


@pytest.mark.fresh_schema
async def test_github_access_migration_round_trips(db_session: AsyncSession) -> None:
    tenant = await make_tenant(db_session)
    migration = _load_migration()
    panel_migration = _load_migration("0066_github_panel_notices")
    agent_repos_migration = _load_migration("0079_github_agent_repos")
    authorized_permission_migration = _load_migration("0094_github_authorized_perm")
    conn = await db_session.connection()
    # 0105 removed these legacy columns and tables after 0048. Reconstruct
    # their empty 0048 shape so this migration's downgrade can run on head.
    await db_session.execute(
        text("ALTER TABLE agent_github_grants ADD COLUMN staged boolean NOT NULL DEFAULT true")
    )
    await db_session.execute(
        text(
            "CREATE TABLE agent_github_mode (tenant_id uuid NOT NULL REFERENCES tenants(id) "
            "ON DELETE CASCADE, agent_id uuid NOT NULL, mode text NOT NULL DEFAULT 'legacy', "
            "PRIMARY KEY (tenant_id, agent_id), CHECK (mode IN ('legacy', 'app')))"
        )
    )

    def run(migration_module: object, step: str) -> Callable[[Connection], None]:
        def inner(sync_conn: Connection) -> None:
            with Operations.context(MigrationContext.configure(sync_conn)):
                getattr(migration_module, step)()

        return inner

    await conn.run_sync(run(authorized_permission_migration, "downgrade"))
    await conn.run_sync(run(agent_repos_migration, "downgrade"))
    await conn.run_sync(run(panel_migration, "downgrade"))
    await conn.run_sync(run(migration, "downgrade"))
    gone = await db_session.scalar(
        text("SELECT to_regclass(current_schema() || '.tenant_github_repos')")
    )
    assert gone is None
    await conn.run_sync(run(migration, "upgrade"))
    await conn.run_sync(run(panel_migration, "upgrade"))
    await conn.run_sync(run(agent_repos_migration, "upgrade"))
    await conn.run_sync(run(authorized_permission_migration, "upgrade"))
    restored = await db_session.scalar(
        text("SELECT to_regclass(current_schema() || '.tenant_github_repos')")
    )
    assert restored is not None

    # Installation cache rows are deletable, so these records keep the ID
    # without a foreign key to the cache. Raw SQL: the model has columns later
    # revisions add, which this older table does not have.
    await db_session.execute(
        text(
            "INSERT INTO tenant_github_repos (tenant_id, repo_id, owner_id, installation_id,"
            " repo_full_name, max_access, authorized_by_github_user_id, status, version)"
            " VALUES (:tenant_id, 101, 1, 999999, 'example/repo', 'read', 2, 'active', 1)"
        ),
        {"tenant_id": tenant.id},
    )
    # Exercise the 0048 table itself, before 0049 adds github_user_id.
    await db_session.execute(
        text(
            "INSERT INTO github_issued_tokens "
            "(tenant_id, agent_id, session_id, installation_id, repo_ids, permissions, "
            "grant_versions, expires_at) VALUES "
            "(:tenant_id, :agent_id, 'session', 999999, ARRAY[101]::bigint[], "
            "CAST(:permissions AS jsonb), CAST(:versions AS jsonb), :expires_at)"
        ),
        {
            "tenant_id": tenant.id,
            "agent_id": uuid.uuid4(),
            "permissions": '{"contents":"read"}',
            "versions": '{"grant:101":1,"authorization:101":1}',
            "expires_at": datetime.now(UTC) + timedelta(hours=1),
        },
    )
    with pytest.raises(IntegrityError):
        async with db_session.begin_nested():
            await db_session.execute(
                text(
                    "INSERT INTO agent_github_grants "
                    "(tenant_id, agent_id, repo_id, baseline_access, ceiling_access, staged) "
                    "VALUES (:tenant_id, :agent_id, 101, 'write', 'read', true)"
                ),
                {"tenant_id": tenant.id, "agent_id": uuid.uuid4()},
            )
