"""Held GitHub answers and repository visibility for request-time access checks.

Each write uses the caller's short transaction. The old queue remains modelled for
erasure until a contract migration removes it.
"""

from __future__ import annotations

import uuid
from collections.abc import Collection, Mapping
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any, Final, Literal, cast

from daimon.core._models import GitHubAccessQueue, GitHubAccountAccess, GitHubRepoFacts
from daimon.core.stores import github_person_identity
from sqlalchemy import CursorResult, delete, exists, func, literal, or_, select, text, update
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession

TABLES: Final[tuple[str, ...]] = ("github_account_access", "github_access_queue")
Level = Literal["none", "read", "write"]
Visibility = Literal["public", "private", "internal"]


def is_public(visibility: Visibility) -> bool:
    """Only GitHub's public visibility grants read access without a person."""
    return visibility == "public"


@dataclass(frozen=True)
class Answer:
    account_id: uuid.UUID
    repo_id: int
    level: Level
    checked_at: datetime
    fresh_until: datetime


@dataclass(frozen=True)
class RepoFacts:
    repo_id: int
    visibility: Visibility
    checked_at: datetime
    fresh_until: datetime


@dataclass(frozen=True)
class DueAnswer:
    account_id: uuid.UUID
    repo_id: int
    github_user_id: int
    login: str | None
    etag: str | None
    installation_id: int


async def count_for_account(session: AsyncSession, *, account_id: uuid.UUID) -> int:
    total = 0
    for model in (GitHubAccountAccess, GitHubAccessQueue):
        total += (
            await session.scalar(
                select(func.count()).select_from(model).where(model.account_id == account_id)
            )
            or 0
        )
    return total


async def delete_for_account(session: AsyncSession, *, account_id: uuid.UUID) -> int:
    gone = 0
    for model in (GitHubAccountAccess, GitHubAccessQueue):
        done = await session.execute(delete(model).where(model.account_id == account_id))
        gone += cast(CursorResult[Any], done).rowcount
    return gone


async def load(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    accounts: Mapping[uuid.UUID, int],
    repo_ids: Collection[int],
) -> tuple[dict[tuple[uuid.UUID, int], Answer], dict[int, RepoFacts]]:
    """Return held answers only for the GitHub number each person still has."""
    answers: dict[tuple[uuid.UUID, int], Answer] = {}
    if accounts and repo_ids:
        rows = await session.scalars(
            select(GitHubAccountAccess).where(
                GitHubAccountAccess.tenant_id == tenant_id,
                GitHubAccountAccess.account_id.in_(list(accounts)),
                GitHubAccountAccess.repo_id.in_(list(repo_ids)),
            )
        )
        for row in rows:
            if accounts.get(row.account_id) == row.github_user_id:
                answers[(row.account_id, row.repo_id)] = Answer(
                    row.account_id,
                    row.repo_id,
                    cast(Level, row.level),
                    row.checked_at,
                    row.fresh_until,
                )
    facts: dict[int, RepoFacts] = {}
    if repo_ids:
        for row in await session.scalars(
            select(GitHubRepoFacts).where(
                GitHubRepoFacts.tenant_id == tenant_id,
                GitHubRepoFacts.repo_id.in_(list(repo_ids)),
                GitHubRepoFacts.visibility.is_not(None),
            )
        ):
            if row.visibility is not None and row.checked_at and row.fresh_until:
                facts[row.repo_id] = RepoFacts(
                    row.repo_id, cast(Visibility, row.visibility), row.checked_at, row.fresh_until
                )
    return answers, facts


def fresh_held_answer(answer: Answer | RepoFacts | None, *, now: datetime) -> bool:
    """Use the same freshness window for a request and its repository list."""
    return (
        answer is not None
        and answer.fresh_until > now
        and answer.checked_at >= now - timedelta(minutes=75)
    )


async def person_own_level(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    account_id: uuid.UUID,
    github_user_id: int,
    repo_id: int,
) -> Level | None:
    """The account's fresh held answer before workspace and agent limits."""
    answers, _ = await load(
        session,
        tenant_id=tenant_id,
        accounts={account_id: github_user_id},
        repo_ids={repo_id},
    )
    answer = answers.get((account_id, repo_id))
    return answer.level if fresh_held_answer(answer, now=datetime.now(UTC)) and answer else None


async def due_for(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    account_id: uuid.UUID,
    github_user_id: int,
    login: str | None,
    repo_installations: Mapping[int, int],
    soon: datetime,
) -> list[DueAnswer]:
    """Only missing or soon-lapsing answers for one person and agent's repositories."""
    if not repo_installations:
        return []
    held = {
        row.repo_id: row
        for row in await session.scalars(
            select(GitHubAccountAccess).where(
                GitHubAccountAccess.tenant_id == tenant_id,
                GitHubAccountAccess.account_id == account_id,
                GitHubAccountAccess.repo_id.in_(list(repo_installations)),
            )
        )
    }
    due: list[DueAnswer] = []
    for repo_id, installation_id in repo_installations.items():
        row = held.get(repo_id)
        if row is not None and row.github_user_id == github_user_id and row.fresh_until >= soon:
            continue
        same = row is not None and row.github_user_id == github_user_id
        due.append(
            DueAnswer(
                account_id,
                repo_id,
                github_user_id,
                row.login if same and row is not None else login,
                row.etag if same and row is not None else None,
                installation_id,
            )
        )
    return due


async def put_answer(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    due: DueAnswer,
    login: str | None,
    level: Level,
    etag: str | None,
    now: datetime,
    fresh_until: datetime,
) -> None:
    await _lock_answer_account(session, tenant_id=tenant_id, account_id=due.account_id)
    values: dict[str, Any] = {
        "github_user_id": due.github_user_id,
        "login": login,
        "level": level,
        "etag": etag,
        "checked_at": now,
        "fresh_until": fresh_until,
    }
    new = insert(GitHubAccountAccess).from_select(
        ["tenant_id", "account_id", "repo_id", *values],
        select(
            literal(tenant_id),
            literal(due.account_id),
            literal(due.repo_id),
            *(literal(value) for value in values.values()),
        ).where(_is_current_account(tenant_id, due)),
    )
    await session.execute(
        new.on_conflict_do_update(
            index_elements=[
                GitHubAccountAccess.tenant_id,
                GitHubAccountAccess.account_id,
                GitHubAccountAccess.repo_id,
            ],
            set_=values,
            where=or_(
                GitHubAccountAccess.github_user_id != new.excluded.github_user_id,
                GitHubAccountAccess.checked_at <= new.excluded.checked_at,
            ),
        )
    )


def _is_current_account(tenant_id: uuid.UUID, due: DueAnswer):  # type: ignore[no-untyped-def]
    identity = github_person_identity.rows(tenant_id).subquery()
    return exists(
        select(1)
        .select_from(identity)
        .where(
            identity.c.account_id == due.account_id,
            identity.c.number == str(due.github_user_id),
            identity.c.status == "active",
        )
    )


async def _lock_answer_account(
    session: AsyncSession, *, tenant_id: uuid.UUID, account_id: uuid.UUID
) -> None:
    """Serialize every answer write for one person before taking its identity snapshot."""
    await session.execute(
        text("SELECT pg_advisory_xact_lock(hashtextextended(:key, 0))"),
        {"key": f"github-account-access:{tenant_id}:{account_id}"},
    )


async def keep_answer(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    due: DueAnswer,
    now: datetime,
    fresh_until: datetime,
) -> None:
    """A 304 extends only an answer for this exact GitHub account and ETag."""
    await _lock_answer_account(session, tenant_id=tenant_id, account_id=due.account_id)
    await session.execute(
        update(GitHubAccountAccess)
        .where(
            GitHubAccountAccess.tenant_id == tenant_id,
            GitHubAccountAccess.account_id == due.account_id,
            GitHubAccountAccess.repo_id == due.repo_id,
            GitHubAccountAccess.github_user_id == due.github_user_id,
            GitHubAccountAccess.etag == due.etag,
            GitHubAccountAccess.checked_at <= now,
            _is_current_account(tenant_id, due),
        )
        .values(checked_at=now, fresh_until=fresh_until)
    )


async def put_visibility(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    visibility: Mapping[int, Visibility],
    now: datetime,
    fresh_until: datetime,
) -> None:
    """Write one installation listing's repository visibility in one transaction."""
    if not visibility:
        return
    rows = [
        {
            "tenant_id": tenant_id,
            "repo_id": repo_id,
            "visibility": value,
            "checked_at": now,
            "fresh_until": fresh_until,
            "wanted_at": now,
        }
        for repo_id, value in sorted(visibility.items())
    ]
    new = insert(GitHubRepoFacts).values(rows)
    await session.execute(
        new.on_conflict_do_update(
            index_elements=[GitHubRepoFacts.tenant_id, GitHubRepoFacts.repo_id],
            set_={
                "visibility": new.excluded.visibility,
                "checked_at": new.excluded.checked_at,
                "fresh_until": new.excluded.fresh_until,
            },
            where=or_(
                GitHubRepoFacts.checked_at.is_(None),
                GitHubRepoFacts.checked_at <= new.excluded.checked_at,
            ),
        )
    )
