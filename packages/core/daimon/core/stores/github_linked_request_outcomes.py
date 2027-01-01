"""Commit a linked person's saved GitHub request from one locked snapshot."""

from __future__ import annotations

import uuid
from datetime import UTC, datetime
from typing import Literal

from daimon.core._models import GitHubAccessRequest
from daimon.core.features.staged import github_person_mode
from daimon.core.github_person_decisions import decide_request
from daimon.core.stores.github_access import (
    granted_repositories,
    read_person_request_facts_in_session,
)
from daimon.core.stores.github_access_requests import AccessRequest, ready_and_continue
from daimon.core.stores.github_lock_order import acquire_github_locks
from daimon.core.stores.github_person_identity import GitHubIdentity
from daimon.core.stores.task_continuations import get_continuation
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

LinkedOutcome = Literal["resumed", "checking", "no_access", "ask_again", "handed_out", "gone"]


async def commit_linked_request(
    sessionmaker: async_sessionmaker[AsyncSession],
    *,
    tenant_id: uuid.UUID,
    account_id: uuid.UUID,
    request: AccessRequest,
    linked_identity: GitHubIdentity | None,
) -> LinkedOutcome:
    """Return one committed outcome after reading all decision facts under the locks."""
    async with sessionmaker.begin() as session:
        await acquire_github_locks(session, tenant_id=tenant_id, workspace="share", grants=True)
        locked = await acquire_github_locks(
            session,
            tenant_id=tenant_id,
            request_query=select(GitHubAccessRequest).where(
                GitHubAccessRequest.id == request.id,
                GitHubAccessRequest.tenant_id == tenant_id,
            ),
        )
        current = datetime.now(UTC)
        row = locked.requests[0] if locked.requests else None
        if row is None or row.status not in ("open", "waiting_github") or row.expires_at <= current:
            return "gone"
        # The grants and workspace locks hold the decision facts through commit.
        if row.waits_for == "person":
            facts = await read_person_request_facts_in_session(
                session,
                tenant_id=tenant_id,
                agent_id=row.agent_id,
                account_id=account_id,
                repo_name=row.repo_names[0],
                expected_mode="on",
                expected_identity=linked_identity,
            )
            if facts.mode == "on":
                outcome = decide_request(
                    person=facts.person,
                    agent_has_repo=facts.connected is not None and facts.grant is not None,
                    workspace_limit=facts.connected.max_access if facts.connected else "write",
                    grant_ceiling=facts.grant.ceiling_access if facts.grant else "write",
                    own_level=facts.own_level,
                )
                if outcome == "person_wait":
                    return "checking"
        else:
            mode = await github_person_mode(session, tenant_id, row.agent_id)
            if mode == "on":
                return "ask_again"
            granted = await granted_repositories(
                session,
                tenant_id=tenant_id,
                agent_id=row.agent_id,
                ability="write" if row.required_ability == "write" else "read",
                mode=mode,
            )
            if not {name.casefold() for name in row.repo_names} <= granted.keys():
                return "no_access"
        resumed = await ready_and_continue(
            session, tenant_id=tenant_id, request_id=row.id, now=current
        )
        if not resumed:
            return "gone"
        queued = await get_continuation(session, idempotency_key=row.id)
        return "handed_out" if queued is None else "resumed"
