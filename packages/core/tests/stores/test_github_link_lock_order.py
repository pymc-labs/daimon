"""Where two writers of one person's GitHub link meet in the stores, with every switch Off:
a sign-in and an unlink, and an unlink and the person's erasure. Each test drives the real
functions to one interleaving on two connections, holding each side at a pause point until
the other has reached its own, and records what the stores do: the lock orders that close a
ring are still there (one order for these paths is not built). The sign-in callback and
erasure each run their transaction again when they lose (`retry_transaction`); the callback
tests in the MCP adapter cover what a person sees.

Postgres looks for a ring once, `deadlock_timeout` after a transaction starts to wait, and
aborts the one whose look finds it; which side that is depends on timing (both do happen).
So each test makes the side whose wait closes the ring the one that loses: its connection
looks after 50 ms (`LOSES_DEADLOCKS`), the other's after a minute (`OUTWAITS_DEADLOCKS`).
"""

from __future__ import annotations

import asyncio
import random
import uuid
from collections.abc import AsyncIterator, Awaitable, Callable
from dataclasses import dataclass
from datetime import timedelta
from typing import Any

import pytest
import pytest_asyncio
import structlog
from cryptography.fernet import Fernet, MultiFernet
from daimon.core import purge
from daimon.core._models import Account, GitHubAccountAccess, GitHubUserLink
from daimon.core.db_transient import sqlstate
from daimon.core.purge import purge_account
from daimon.core.stores import accounts as accounts_store
from daimon.core.stores import external_ids, github_links
from daimon.core.stores.tenants import delete_tenant
from daimon.testing.db import LOSES_DEADLOCKS, OUTWAITS_DEADLOCKS, sibling_nullpool_engine
from daimon.testing.factories import make_platform_principal, make_tenant
from sqlalchemy import delete, func, select, text
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

FERNET = MultiFernet([Fernet(Fernet.generate_key())])
type Sessions = async_sessionmaker[AsyncSession]


@dataclass
class _Sides:
    """Sessions for the side that loses the deadlock and for the side that outwaits it."""

    loses: Sessions
    outwaits: Sessions


@pytest_asyncio.fixture
async def sides(db_committing_engine: AsyncEngine) -> AsyncIterator[_Sides]:
    engines = [
        sibling_nullpool_engine(db_committing_engine, settings=settings)
        for settings in (LOSES_DEADLOCKS, OUTWAITS_DEADLOCKS)
    ]
    yield _Sides(*(async_sessionmaker(e, expire_on_commit=False) for e in engines))
    for engine in engines:
        await engine.dispose()


@dataclass
class _Person:
    """A Discord person with an account in two workspaces, both linked to one GitHub
    account, committed."""

    sessions: async_sessionmaker[AsyncSession]
    tenants: tuple[uuid.UUID, uuid.UUID]
    here: uuid.UUID
    there: uuid.UUID
    chat: str
    number: int

    async def close(self) -> None:
        async with self.sessions.begin() as db:
            for tenant in self.tenants:
                await delete_tenant(db, tenant_id=tenant)
            await db.execute(
                delete(GitHubUserLink).where(GitHubUserLink.github_user_id == self.number)
            )


async def _sign_in(db: AsyncSession, account: uuid.UUID, chat: str, number: int) -> None:
    await github_links.save_verified_link(
        db,
        intent_account_id=account,
        platform="discord",
        platform_user_id=chat,
        github_user_id=number,
        login=f"gh{number}",
        access_token="a",
        refresh_token="r",
        expires_in=3600,
        refresh_expires_in=86400,
        fernet=FERNET,
    )


async def _person(sessions: Sessions) -> _Person:
    number = random.randint(10**12, 10**13)
    chat = str(734000000000000000 + number % 10**9)
    async with sessions.begin() as db:
        accounts: list[uuid.UUID] = []
        tenants: list[uuid.UUID] = []
        for name in ("here", "there"):
            tenant = await make_tenant(db, workspace_id=f"w-{name}-{number}")
            principal = await make_platform_principal(
                db, platform="discord", external_id=chat, tenant=tenant
            )
            tenants.append(tenant.id)
            accounts.append(principal.account_id)
        await _sign_in(db, accounts[0], chat, number)
    return _Person(sessions, (tenants[0], tenants[1]), accounts[0], accounts[1], chat, number)


class _Pause:
    """Holds one side at a pause point: `reached` once it gets there, until `go`."""

    def __init__(self) -> None:
        self.reached, self.go, self.pid = asyncio.Event(), asyncio.Event(), 0

    async def __call__(self, session: AsyncSession) -> None:
        self.pid = await session.scalar(select(func.pg_backend_pid())) or 0
        self.reached.set()
        await self.go.wait()


async def _until_blocked(probe: AsyncSession, pid: int) -> None:
    while not await probe.scalar(select(func.cardinality(func.pg_blocking_pids(pid)))):
        await asyncio.sleep(0.005)


async def _run(
    sessions: async_sessionmaker[AsyncSession],
    work: Callable[[AsyncSession], Awaitable[object]],
    pid: list[int] | None = None,
) -> object:
    async with sessions.begin() as db:
        if pid is not None:
            pid.append(await db.scalar(select(func.pg_backend_pid())) or 0)
        return await work(db)


def _deadlock(outcome: object) -> bool:
    return isinstance(outcome, DBAPIError) and sqlstate(outcome) == "40P01"


async def test_a_sign_in_and_an_unlink_of_the_same_person_deadlock_in_the_stores(
    sides: _Sides, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Records what the stores do today. The sign-in has locked the GitHub account's row and
    not yet its account links; the unlink has locked the account's link and not yet the
    GitHub account's row. The sign-in asks for the link and waits; the unlink asks for the
    row and the ring closes: one of them is aborted with a deadlock (40P01), here the
    unlink, and the other goes through. In the product the unlink runs only inside another
    sign-in, and a losing callback runs again."""
    person = await _person(sides.outwaits)
    signing, unlinking = _Pause(), _Pause()
    real_bump = github_links._bump  # pyright: ignore[reportPrivateUsage]

    async def bump(session: AsyncSession, **kwargs: Any) -> object:
        await unlinking(session)  # the unlink holds the link, before the row
        return await real_bump(session, **kwargs)

    monkeypatch.setattr(github_links, "_bump", bump)
    tasks: list[asyncio.Task[object]] = []
    try:
        async with asyncio.timeout(10), person.sessions() as probe:
            await probe.scalar(select(1))  # connected before either side waits
            tasks.append(
                asyncio.create_task(_run(sides.outwaits, _paused_sign_in(signing, person)))
            )
            await signing.reached.wait()
            tasks.append(
                asyncio.create_task(
                    _run(
                        sides.loses,
                        lambda db: github_links.unlink_account(db, account_id=person.here),
                    )
                )
            )
            await unlinking.reached.wait()
            signing.go.set()
            await _until_blocked(probe, signing.pid)
            unlinking.go.set()
            signed, unlinked = await asyncio.gather(*tasks, return_exceptions=True)
        assert _deadlock(unlinked), unlinked
        assert signed is None
    finally:
        signing.go.set()
        unlinking.go.set()
        for task in tasks:
            task.cancel()
        await person.close()


def _paused_sign_in(pause: _Pause, person: _Person) -> Callable[[AsyncSession], Awaitable[None]]:
    """A sign-in that stops at `pause` once it holds the GitHub account's row and before it
    locks any account link."""

    async def sign_in(db: AsyncSession) -> None:
        real_get = db.get

        async def get(entity: Any, ident: Any, **kwargs: Any) -> Any:
            if entity is Account and not pause.reached.is_set():
                await pause(db)
            return await real_get(entity, ident, **kwargs)

        setattr(db, "get", get)  # noqa: B010
        await _sign_in(db, person.here, person.chat, person.number)

    return sign_in


@pytest.mark.parametrize(
    ("first", "cached"),
    [("unlink", "tie"), ("erasure", "tie"), ("unlink", "answers"), ("erasure", "nothing")],
)
async def test_an_unlink_and_the_persons_erasure_deadlock_in_the_stores(
    sides: _Sides,
    monkeypatch: pytest.MonkeyPatch,
    first: str,
    cached: str,
) -> None:
    """Records what the stores do today. Erasure deletes the account's `github` tie and its cached
    GitHub answers first, then the account row, whose cascade needs the account's link. An
    unlink locks that link first, then deletes the tie and, later, the cached answers.

    With a tie (every link the migration copied has one), the unlink meets erasure at the
    tie; with no tie and cached answers (a workspace that was On), at the answers. Either
    way the ring closes and one side is aborted with a deadlock (40P01); here the side that
    went first, whose wait closes the ring once the other waits on it. The unlink then
    fails (in the product, a sign-in callback that runs again); erasure runs again and
    finishes. With neither, which is every account while the switches stay Off, the two
    only wait on each other in turn: both go through."""
    person = await _person(sides.outwaits)
    async with person.sessions.begin() as db:
        if cached == "tie":
            await external_ids.sync_github_identities(db, account_ids=[person.here])
        elif cached == "answers":
            db.add(
                GitHubAccountAccess(
                    tenant_id=person.tenants[0],
                    account_id=person.here,
                    repo_id=9,
                    github_user_id=person.number,
                    level="read",
                    checked_at=func.now(),
                    fresh_until=func.now() + timedelta(hours=1),
                )
            )
    unlinking, erasing = _Pause(), _Pause()
    real_bump = github_links._bump  # pyright: ignore[reportPrivateUsage]
    real_delete = accounts_store.delete_account

    async def bump(session: AsyncSession, **kwargs: Any) -> object:
        if first == "unlink":
            await unlinking(session)  # holds the link, before the tie and the answers
        return await real_bump(session, **kwargs)

    async def delete_account(session: AsyncSession, **kwargs: Any) -> int:
        if first == "erasure":
            await erasing(session)  # has deleted the tie and the answers, not the account
        return await real_delete(session, **kwargs)

    monkeypatch.setattr(github_links, "_bump", bump)
    monkeypatch.setattr(accounts_store, "delete_account", delete_account)
    monkeypatch.setattr(purge, "PURGE_RETRY_PAUSE", (0.0, 0.0))
    unlink_pid: list[int] = []
    tasks: list[asyncio.Task[object]] = []

    def start_unlink() -> None:
        tasks.append(
            asyncio.create_task(
                _run(
                    sides.loses if first == "unlink" else sides.outwaits,
                    lambda db: github_links.unlink_account(db, account_id=person.here),
                    unlink_pid,
                )
            )
        )

    def start_erasure() -> None:
        erasing_with = sides.loses if first == "erasure" else sides.outwaits
        tasks.append(asyncio.create_task(purge_account(sm=erasing_with, account_id=person.here)))

    try:
        with structlog.testing.capture_logs() as logs:
            async with asyncio.timeout(10), person.sessions() as probe:
                await probe.scalar(select(1))  # connected before either side waits
                if first == "unlink":
                    start_unlink()
                    await unlinking.reached.wait()
                    start_erasure()
                    await _wait_for_erasure_to_block(probe, unlinking.pid)
                    unlinking.go.set()
                    unlinked, erased = await asyncio.gather(*tasks, return_exceptions=True)
                else:
                    start_erasure()
                    await erasing.reached.wait()
                    start_unlink()
                    await _blocked_or_done(probe, unlink_pid, tasks[-1])
                    erasing.go.set()
                    erased, unlinked = await asyncio.gather(*tasks, return_exceptions=True)
        retries = [e for e in logs if e["event"] == "purge.account_retry"]
        if cached == "nothing":
            assert unlinked == person.number
            assert isinstance(erased, purge.AccountPurgeResult) and not retries, retries
        elif first == "unlink":
            assert _deadlock(unlinked), unlinked
            assert isinstance(erased, purge.AccountPurgeResult) and not retries, retries
        else:
            assert unlinked == person.number
            assert isinstance(erased, purge.AccountPurgeResult), erased
            assert len(retries) == 1 and "deadlock detected" in retries[0]["error"], retries
    finally:
        unlinking.go.set()
        erasing.go.set()
        for task in tasks:
            task.cancel()
        await person.close()


async def _blocked_or_done(
    probe: AsyncSession, found: list[int], task: asyncio.Task[object]
) -> None:
    """Until the transaction whose pid lands in `found` waits on another, or its task ends."""
    while not task.done() and not (
        found and await probe.scalar(select(func.cardinality(func.pg_blocking_pids(found[0]))))
    ):
        await asyncio.sleep(0.005)


async def _wait_for_erasure_to_block(probe: AsyncSession, holder: int) -> None:
    """Until a transaction of this test waits on `holder` (erasure, at the account's link).
    Other test workers share the database, so only this worker's connections count; the
    probe's transaction keeps one copy of `pg_stat_activity` until it is cleared."""
    waiting = text(
        "SELECT count(*) FROM pg_locks l JOIN pg_stat_activity a ON a.pid = l.pid"
        " WHERE NOT l.granted AND :holder = ANY(pg_blocking_pids(l.pid))"
        " AND a.application_name = current_setting('application_name')"
    )
    while not (
        await probe.execute(text("SELECT pg_stat_clear_snapshot()"))
        and await probe.scalar(waiting, {"holder": holder})
    ):
        await asyncio.sleep(0.005)
