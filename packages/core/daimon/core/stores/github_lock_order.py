"""The lock order for GitHub repository and saved-request work.

Within one workspace the order is: workspace row (key share, share or write), workspace
grants advisory lock, repository IDs ascending, then request rows. A caller
omits locks it does not need, and asks for its strongest workspace lock first.
All explicit locks on these resources go through ``acquire_github_locks``.
"""

from __future__ import annotations

import uuid
from dataclasses import dataclass, field
from typing import Literal, cast

from daimon.core._models import GitHubAccessRequest, Tenant, TenantGitHubRepo
from sqlalchemy import Select, select, text
from sqlalchemy.ext.asyncio import AsyncSession

WorkspaceLock = Literal["none", "key_share", "share", "write"]
_STATE = "github_lock_order"


@dataclass(slots=True)
class _Held:
    transaction: object
    tenant_id: uuid.UUID
    workspace: WorkspaceLock = "none"
    grants: bool = False
    repository_ids: set[int] = field(default_factory=lambda: set[int]())
    repository_rows: set[int] = field(default_factory=lambda: set[int]())
    requests: bool = False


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
    """Acquire the caller's lock statement in one order and return locked rows.

    Repeated calls in a transaction may reuse held locks, then move forward in
    the order. A later call cannot upgrade a workspace share lock or go back
    from request rows to repositories; callers must state that need up front.
    ``request_skip_locked`` preserves the finalizer's nonblocking row claim.
    """
    if session.get_transaction() is None:
        await session.connection()
    transaction = session.get_transaction()
    assert transaction is not None
    stored = session.info.get(_STATE)
    held = cast(dict[uuid.UUID, _Held], stored) if isinstance(stored, dict) else {}
    session.info[_STATE] = held
    state = held.get(tenant_id)
    if not isinstance(state, _Held) or state.transaction is not transaction:
        state = _Held(transaction, tenant_id)
        held[tenant_id] = state

    if (workspace == "write" and state.workspace in ("key_share", "share")) or (
        workspace == "share" and state.workspace == "key_share"
    ):
        raise ValueError("GitHub workspace lock strength must be requested first")
    if workspace != "none" and state.workspace == "none":
        if state.grants or state.repository_ids or state.requests:
            raise ValueError("GitHub workspace lock must precede grants and request rows")
        await session.scalar(
            select(Tenant.id)
            .where(Tenant.id == tenant_id)
            .with_for_update(read=workspace != "write", key_share=workspace == "key_share")
        )
        state.workspace = workspace

    needs_grants = grants or bool(repository_ids) or repository_query is not None
    if needs_grants and not state.grants:
        if state.repository_ids or state.requests:
            raise ValueError("GitHub workspace grants must precede repositories and requests")
        await session.execute(
            text("SELECT pg_advisory_xact_lock(hashtextextended(:key, 0))"),
            {"key": f"github-tenant-grants:{tenant_id}"},
        )
        session.info["github_tenant_grant_lock"] = (transaction, tenant_id)
        state.grants = True

    new_ids = repository_ids - state.repository_ids
    if new_ids:
        if state.requests or (state.repository_ids and min(new_ids) < max(state.repository_ids)):
            raise ValueError("GitHub repository locks must precede request rows and sort by ID")
        for repo_id in sorted(new_ids):
            await session.execute(
                text("SELECT pg_advisory_xact_lock(hashtextextended(:key, 0))"),
                {"key": f"github-repo-grants:{tenant_id}:{repo_id}"},
            )
        state.repository_ids.update(new_ids)

    repositories: tuple[TenantGitHubRepo, ...] = ()
    if repository_query is not None:
        # A query may select an absent row, so its advisory repository ID must
        # have been supplied even when no row exists yet.
        if not repository_ids:
            raise ValueError("GitHub repository rows need their advisory IDs")
        if state.requests and not repository_ids.issubset(state.repository_rows):
            raise ValueError("GitHub repository rows must precede request rows")
        query = repository_query
        if not repository_ids.issubset(state.repository_rows):
            query = query.with_for_update()
        repositories = tuple(await session.scalars(query.execution_options(populate_existing=True)))
        state.repository_rows.update(repository_ids)

    requests: tuple[GitHubAccessRequest, ...] = ()
    if request_query is not None:
        requests = tuple(
            await session.scalars(
                request_query.with_for_update(skip_locked=request_skip_locked).execution_options(
                    populate_existing=True
                )
            )
        )
        state.requests |= bool(requests)
    return LockedRows(repositories, requests)
