"""Explicit GitHub locks for one workspace transaction.

Inside operations ask for workspace grants first, then the workspace row, before
repository and request locks. Outside operations never ask for either of those
first two locks; request rows are the resource both kinds may hold, in ID order.
The caller states its kind by asking for the locks it needs. This helper never
adds the workspace-grants lock implicitly.
"""

from __future__ import annotations

import uuid
from dataclasses import dataclass
from typing import Literal

from daimon.core._models import GitHubAccessRequest, Tenant, TenantGitHubRepo
from sqlalchemy import Select, select, text
from sqlalchemy.ext.asyncio import AsyncSession

WorkspaceLock = Literal["none", "key_share", "share", "no_key_update", "write"]


@dataclass(frozen=True, slots=True)
class LockedRows:
    repositories: tuple[TenantGitHubRepo, ...] = ()
    requests: tuple[GitHubAccessRequest, ...] = ()


async def acquire_github_locks(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    workspace: WorkspaceLock = "none",
    grants: bool = False,
    repository_ids: frozenset[int] = frozenset(),
    repository_query: Select[tuple[TenantGitHubRepo]] | None = None,
    request_query: Select[tuple[GitHubAccessRequest]] | None = None,
    request_skip_locked: bool = False,
) -> LockedRows:
    """Take only the named locks, in the order shared by inside and outside paths.

    Inside callers explicitly pass ``grants=True`` at their transaction's first
    ask. Repeated advisory asks in one transaction are harmless; PostgreSQL holds
    them until commit. A caller needing a stronger workspace lock asks for it on
    that first call, so no shared lock is upgraded later.
    """
    if grants:
        transaction = session.get_transaction()
        await session.execute(
            text("SELECT pg_advisory_xact_lock(hashtextextended(:key, 0))"),
            {"key": f"github-tenant-grants:{tenant_id}"},
        )
        session.info["github_tenant_grant_lock"] = (
            transaction or session.get_transaction(),
            tenant_id,
        )

    if workspace != "none":
        await session.scalar(
            select(Tenant.id)
            .where(Tenant.id == tenant_id)
            .with_for_update(
                read=workspace in ("share", "key_share"),
                key_share=workspace in ("key_share", "no_key_update"),
            )
        )

    for repo_id in sorted(repository_ids):
        await session.execute(
            text("SELECT pg_advisory_xact_lock(hashtextextended(:key, 0))"),
            {"key": f"github-repo-grants:{tenant_id}:{repo_id}"},
        )

    repositories: tuple[TenantGitHubRepo, ...] = ()
    if repository_query is not None:
        repositories = tuple(
            await session.scalars(
                repository_query.with_for_update().execution_options(populate_existing=True)
            )
        )

    requests: tuple[GitHubAccessRequest, ...] = ()
    if request_query is not None:
        requests = tuple(
            await session.scalars(
                request_query.order_by(None)
                .order_by(GitHubAccessRequest.id)
                .with_for_update(skip_locked=request_skip_locked)
                .execution_options(populate_existing=True)
            )
        )
    return LockedRows(repositories, requests)
