"""Committed grants for App permission-group tests."""

import uuid
from typing import Literal, cast

from daimon.core._models import Tenant, TenantGitHubRepo
from daimon.core.stores import github_access, github_app_installations
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker


async def seed_app_permission_groups(
    factory: async_sessionmaker[AsyncSession],
) -> tuple[uuid.UUID, uuid.UUID]:
    tenant_id, agent_id = uuid.uuid4(), uuid.uuid4()
    async with factory.begin() as session:
        session.add(Tenant(id=tenant_id, platform="discord", external_id=str(tenant_id)))
        await session.flush()
        for repo_id, name in ((101, "example/read"), (102, "example/write")):
            session.add(
                TenantGitHubRepo(
                    tenant_id=tenant_id,
                    repo_id=repo_id,
                    owner_id=1,
                    installation_id=771,
                    repo_full_name=name,
                    max_access="write",
                    authorized_by_github_user_id=2,
                    status="active",
                    version=1,
                )
            )
        await session.flush()
        await github_app_installations.upsert_github_app(
            session,
            installation_id=771,
            account_id=1,
            account_login="example",
            account_type="Organization",
            repository_selection="selected",
            suspended_at=None,
        )
        for repo_id, access in ((101, "read"), (102, "write")):
            await github_access.stage_grant(
                session,
                tenant_id=tenant_id,
                agent_id=agent_id,
                repo_id=repo_id,
                baseline_access=cast(Literal["read", "write"], access),
                ceiling_access=cast(Literal["read", "write"], access),
                granted_by_account_id=None,
                is_working_repo=repo_id == 102,
            )
    return tenant_id, agent_id
