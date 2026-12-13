"""What Daimon keeps of a person's own GitHub access, and the refresh's reads and writes.

`github_account_access` holds GitHub's answer for one person's linked GitHub account and one
repository, with its ETag and until when it counts; `github_access_queue` the answers a
session lacked; `github_repo_facts` each repository's visibility. All are per workspace.

An answer counts only for the GitHub account it was asked about: a person who links another
account has none until it is asked again, and the refresh forgets the answers of a person
with no GitHub link (`forget_unlinked`).

Erasure calls `count_for_account` and `delete_for_account` whatever the
`github_user_access` switch says: a cache filled while the switch was Report only is still
the person's. A repository's visibility is not a person's.

A write that touches both of a person's tables takes `github_account_access` rows before
`github_access_queue` rows: `put_answer` and `keep_answer` write the answer, then take it off
the queue, and every removal goes through `_forget`, so no two of them hold a row the other
waits for.

Every function runs in the caller's session and transaction.
"""

from __future__ import annotations

import uuid
from collections.abc import Collection, Iterable, Mapping
from dataclasses import dataclass
from datetime import datetime
from typing import Any, Final, Literal, cast

from daimon.core._models import (
    AccountExternalId,
    GitHubAccessQueue,
    GitHubAccountAccess,
    GitHubRepoFacts,
    TenantGitHubRepo,
)
from sqlalchemy import (
    ColumnElement,
    CursorResult,
    ScalarSelect,
    Subquery,
    Text,
    and_,
    delete,
    func,
    or_,
    select,
    union_all,
    update,
)
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import InstrumentedAttribute

TABLES: Final[tuple[str, ...]] = ("github_account_access", "github_access_queue")
"""The modelled tables these cover, for the privacy guard (`test_privacy`)."""

_GITHUB: Final = "github"

Level = Literal["none", "read", "write"]
Visibility = Literal["public", "private", "internal"]


@dataclass(frozen=True)
class Answer:
    """GitHub's answer for one person and repository, and until when it counts."""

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


# ---- Erasure ----------------------------------------------------------------------------------


async def count_for_account(session: AsyncSession, *, account_id: uuid.UUID) -> int:
    """How many cached rows erasure would remove for the account."""
    total = 0
    for model in (GitHubAccountAccess, GitHubAccessQueue):
        total += (
            await session.scalar(
                select(func.count()).select_from(model).where(model.account_id == account_id)
            )
            or 0
        )
    return total


async def _forget(
    session: AsyncSession, *, answers: ColumnElement[bool], queued: ColumnElement[bool]
) -> int:
    """Remove the held answers that match `answers`, then the queued ones that match
    `queued`, in the one order (the module's docstring); how many went."""
    held = await session.execute(delete(GitHubAccountAccess).where(answers))
    waiting = await session.execute(delete(GitHubAccessQueue).where(queued))
    return cast(CursorResult[Any], held).rowcount + cast(CursorResult[Any], waiting).rowcount


async def delete_for_account(session: AsyncSession, *, account_id: uuid.UUID) -> int:
    """Remove the account's cached rows; how many went."""
    return await _forget(
        session,
        answers=GitHubAccountAccess.account_id == account_id,
        queued=GitHubAccessQueue.account_id == account_id,
    )


# ---- What a session reads and asks for --------------------------------------------------------


async def load(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    accounts: Mapping[uuid.UUID, int],
    repo_ids: Collection[int],
) -> tuple[dict[tuple[uuid.UUID, int], Answer], dict[int, RepoFacts]]:
    """The stored answers for these people (account to their linked GitHub account number)
    and repositories, each only if asked about that GitHub account, and the repositories'
    visibility. Fresh or not: the caller judges."""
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
        for f in await session.scalars(
            select(GitHubRepoFacts).where(
                GitHubRepoFacts.tenant_id == tenant_id,
                GitHubRepoFacts.repo_id.in_(list(repo_ids)),
                GitHubRepoFacts.visibility.is_not(None),
            )
        ):
            if f.visibility is not None and f.checked_at and f.fresh_until:
                facts[f.repo_id] = RepoFacts(
                    f.repo_id, cast(Visibility, f.visibility), f.checked_at, f.fresh_until
                )
    return answers, facts


async def want(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    pairs: Iterable[tuple[uuid.UUID, int]],
    repos: Iterable[int],
    now: datetime,
) -> None:
    """Queue the answers a session lacked, and the repositories' visibility, for the next
    refresh. An answer or a visibility already held stays until the refresh replaces it."""
    wanted = sorted(set(pairs))
    if wanted:
        rows = [
            {"tenant_id": tenant_id, "account_id": a, "repo_id": r, "wanted_at": now}
            for a, r in wanted
        ]
        new = insert(GitHubAccessQueue).values(rows)
        await session.execute(
            new.on_conflict_do_update(
                index_elements=[
                    GitHubAccessQueue.tenant_id,
                    GitHubAccessQueue.account_id,
                    GitHubAccessQueue.repo_id,
                ],
                set_={"wanted_at": new.excluded.wanted_at},
            )
        )
    for_facts = sorted(set(repos) | {r for _, r in wanted})
    if for_facts:
        rows = [{"tenant_id": tenant_id, "repo_id": r, "wanted_at": now} for r in for_facts]
        await session.execute(
            insert(GitHubRepoFacts)
            .values(rows)
            .on_conflict_do_nothing(
                index_elements=[GitHubRepoFacts.tenant_id, GitHubRepoFacts.repo_id]
            )
        )


# ---- What the refresh reads and writes --------------------------------------------------------


def _ties(tenant_id: uuid.UUID) -> Subquery:
    return (
        select(
            AccountExternalId.account_id,
            AccountExternalId.value.label("number"),
            AccountExternalId.label.label("login"),
        )
        .where(
            AccountExternalId.tenant_id == tenant_id,
            AccountExternalId.kind == _GITHUB,
            AccountExternalId.status == "active",
        )
        .subquery()
    )


async def forget_unlinked(session: AsyncSession, *, tenant_id: uuid.UUID) -> int:
    """Remove the queued and held answers of people with no active GitHub link, and the
    answers asked about a GitHub account their link no longer names. How many went."""
    ties = _ties(tenant_id)
    linked = select(ties.c.account_id)
    other = select(ties.c.account_id).where(
        ties.c.account_id == GitHubAccountAccess.account_id,
        ties.c.number != func.cast(GitHubAccountAccess.github_user_id, Text),
    )
    return await _forget(
        session,
        answers=and_(
            GitHubAccountAccess.tenant_id == tenant_id,
            or_(GitHubAccountAccess.account_id.not_in(linked), other.exists()),
        ),
        queued=and_(
            GitHubAccessQueue.tenant_id == tenant_id, GitHubAccessQueue.account_id.not_in(linked)
        ),
    )


@dataclass(frozen=True)
class DueAnswer:
    """One answer to ask GitHub for: the person's GitHub account number, the login to ask
    as (the one last asked with, else their link's), the ETag of the answer held, and the
    installation that can see the repository."""

    account_id: uuid.UUID
    repo_id: int
    github_user_id: int
    login: str | None
    etag: str | None
    installation_id: int


def _installation(
    tenant_id: uuid.UUID, repo_id: ColumnElement[int] | InstrumentedAttribute[int]
) -> ScalarSelect[int]:
    """The installation that serves a repository: the lowest active one that sees it."""
    return (
        select(func.min(TenantGitHubRepo.installation_id))
        .where(
            TenantGitHubRepo.tenant_id == tenant_id,
            TenantGitHubRepo.repo_id == repo_id,
            TenantGitHubRepo.status == "active",
        )
        .scalar_subquery()
    )


def _servable(installation: ScalarSelect[int], waiting: Collection[int]) -> ColumnElement[bool]:
    """A row an installation can serve now: one sees the repository, and GitHub has not
    asked it to wait. Applied before the limit, so rows nobody can serve never fill a pass."""
    found = installation.is_not(None)
    return and_(found, installation.not_in(list(waiting))) if waiting else found


async def due_answers(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    now: datetime,
    soon: datetime,
    limit: int,
    waiting: Collection[int] = (),
) -> list[DueAnswer]:
    """The answers to ask for now, at most `limit`, longest due first: each queued one
    since it was wanted (a failed ask is queued again at the back, `defer_answer`), and each
    held one since `soon - now` before it lapses. Only for people with an active GitHub
    link, and repositories an installation not in `waiting` can serve."""
    ties = _ties(tenant_id)
    queued = (
        select(
            GitHubAccessQueue.account_id,
            GitHubAccessQueue.repo_id,
            GitHubAccessQueue.wanted_at.label("due_at"),
        )
        .where(GitHubAccessQueue.tenant_id == tenant_id)
        .where(
            ~select(GitHubAccountAccess.account_id)
            .where(
                GitHubAccountAccess.tenant_id == tenant_id,
                GitHubAccountAccess.account_id == GitHubAccessQueue.account_id,
                GitHubAccountAccess.repo_id == GitHubAccessQueue.repo_id,
                GitHubAccountAccess.fresh_until >= soon,
            )
            .exists()
        )
    )
    lapsing = select(
        GitHubAccountAccess.account_id,
        GitHubAccountAccess.repo_id,
        (GitHubAccountAccess.fresh_until - (soon - now)).label("due_at"),
    ).where(
        GitHubAccountAccess.tenant_id == tenant_id,
        GitHubAccountAccess.fresh_until < soon,
        ~select(GitHubAccessQueue.account_id)
        .where(
            GitHubAccessQueue.tenant_id == tenant_id,
            GitHubAccessQueue.account_id == GitHubAccountAccess.account_id,
            GitHubAccessQueue.repo_id == GitHubAccountAccess.repo_id,
        )
        .exists(),
    )
    due = union_all(queued, lapsing).subquery()
    installation = _installation(tenant_id, due.c.repo_id)
    rows = await session.execute(
        select(
            due.c.account_id,
            due.c.repo_id,
            ties.c.number,
            ties.c.login,
            GitHubAccountAccess.github_user_id,
            GitHubAccountAccess.login.label("asked_as"),
            GitHubAccountAccess.etag,
            installation.label("installation_id"),
        )
        .join(ties, ties.c.account_id == due.c.account_id)
        .outerjoin(
            GitHubAccountAccess,
            and_(
                GitHubAccountAccess.tenant_id == tenant_id,
                GitHubAccountAccess.account_id == due.c.account_id,
                GitHubAccountAccess.repo_id == due.c.repo_id,
            ),
        )
        .where(_servable(installation, waiting), ties.c.number.regexp_match("^[0-9]+$"))
        .order_by(due.c.due_at, due.c.account_id, due.c.repo_id)
        .limit(limit)
    )
    found: list[DueAnswer] = []
    for row in rows:
        number = int(row.number)
        # The login and ETag of the answer held count only if it was asked about this
        # GitHub account; else ask as the person's link names them. A held answer with no
        # login is for an account GitHub no longer knew: look it up again first.
        held = row.github_user_id == number
        found.append(
            DueAnswer(
                row.account_id,
                row.repo_id,
                number,
                row.asked_as if held else row.login,
                row.etag if held else None,
                row.installation_id,
            )
        )
    return found


async def defer_answer(
    session: AsyncSession, *, tenant_id: uuid.UUID, due: DueAnswer, now: datetime
) -> None:
    """Asking GitHub for `due` failed: queue it again behind everything due before `now`.
    The answer held, if any, stays until it lapses."""
    new = insert(GitHubAccessQueue).values(
        tenant_id=tenant_id, account_id=due.account_id, repo_id=due.repo_id, wanted_at=now
    )
    await session.execute(
        new.on_conflict_do_update(
            index_elements=[
                GitHubAccessQueue.tenant_id,
                GitHubAccessQueue.account_id,
                GitHubAccessQueue.repo_id,
            ],
            set_={"wanted_at": now},
        )
    )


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
    """Write GitHub's answer for `due` and take it off the queue."""
    values: dict[str, Any] = {
        "github_user_id": due.github_user_id,
        "login": login,
        "level": level,
        "etag": etag,
        "checked_at": now,
        "fresh_until": fresh_until,
    }
    new = insert(GitHubAccountAccess).values(
        tenant_id=tenant_id, account_id=due.account_id, repo_id=due.repo_id, **values
    )
    await session.execute(
        new.on_conflict_do_update(
            index_elements=[
                GitHubAccountAccess.tenant_id,
                GitHubAccountAccess.account_id,
                GitHubAccountAccess.repo_id,
            ],
            set_=values,
        )
    )
    await _dequeue(session, tenant_id, due)


async def keep_answer(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    due: DueAnswer,
    now: datetime,
    fresh_until: datetime,
) -> None:
    """GitHub says the answer held for `due` is unchanged: it counts until `fresh_until`."""
    await session.execute(
        update(GitHubAccountAccess)
        .where(
            GitHubAccountAccess.tenant_id == tenant_id,
            GitHubAccountAccess.account_id == due.account_id,
            GitHubAccountAccess.repo_id == due.repo_id,
        )
        .values(checked_at=now, fresh_until=fresh_until)
    )
    await _dequeue(session, tenant_id, due)


async def _dequeue(session: AsyncSession, tenant_id: uuid.UUID, due: DueAnswer) -> None:
    await session.execute(
        delete(GitHubAccessQueue).where(
            GitHubAccessQueue.tenant_id == tenant_id,
            GitHubAccessQueue.account_id == due.account_id,
            GitHubAccessQueue.repo_id == due.repo_id,
        )
    )


@dataclass(frozen=True)
class DueRepo:
    repo_id: int
    etag: str | None
    installation_id: int


async def due_repos(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    now: datetime,
    soon: datetime,
    limit: int,
    waiting: Collection[int] = (),
) -> list[DueRepo]:
    """The repositories whose visibility to ask for now, at most `limit`, longest due
    first: an unanswered one since it was wanted, an answered one since `soon - now` before
    it lapses, and one whose ask failed since then (`defer_repo`). Only those an
    installation not in `waiting` can serve."""
    installation = _installation(tenant_id, GitHubRepoFacts.repo_id)
    due_at = func.greatest(GitHubRepoFacts.fresh_until - (soon - now), GitHubRepoFacts.wanted_at)
    rows = await session.execute(
        select(GitHubRepoFacts.repo_id, GitHubRepoFacts.etag, installation.label("installation_id"))
        .where(
            GitHubRepoFacts.tenant_id == tenant_id,
            or_(GitHubRepoFacts.visibility.is_(None), GitHubRepoFacts.fresh_until < soon),
            _servable(installation, waiting),
        )
        .order_by(due_at, GitHubRepoFacts.repo_id)
        .limit(limit)
    )
    return [DueRepo(r.repo_id, r.etag, r.installation_id) for r in rows]


async def defer_repo(
    session: AsyncSession, *, tenant_id: uuid.UUID, repo_id: int, now: datetime
) -> None:
    """Asking GitHub for the repository failed: it waits behind everything due before `now`.
    The visibility held, if any, stays until it lapses."""
    await session.execute(
        update(GitHubRepoFacts)
        .where(GitHubRepoFacts.tenant_id == tenant_id, GitHubRepoFacts.repo_id == repo_id)
        .values(wanted_at=now)
    )


async def put_repo_facts(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    repo_id: int,
    visibility: Visibility,
    etag: str | None,
    now: datetime,
    fresh_until: datetime,
) -> None:
    await session.execute(
        update(GitHubRepoFacts)
        .where(GitHubRepoFacts.tenant_id == tenant_id, GitHubRepoFacts.repo_id == repo_id)
        .values(visibility=visibility, etag=etag, checked_at=now, fresh_until=fresh_until)
    )


async def keep_repo_facts(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    repo_id: int,
    now: datetime,
    fresh_until: datetime,
) -> None:
    """GitHub says the repository is unchanged: its visibility counts until `fresh_until`."""
    await session.execute(
        update(GitHubRepoFacts)
        .where(GitHubRepoFacts.tenant_id == tenant_id, GitHubRepoFacts.repo_id == repo_id)
        .values(checked_at=now, fresh_until=fresh_until)
    )
