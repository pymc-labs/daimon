"""Held access belongs to the account and GitHub number it was asked about."""

from __future__ import annotations

import asyncio
from datetime import UTC, datetime, timedelta

import pytest
from daimon.core._models import GitHubAccessQueue, GitHubAccountAccess, GitHubRepoFacts
from daimon.core.stores import external_ids
from daimon.core.stores import github_user_access as store
from daimon.core.stores.external_ids import ExternalId
from daimon.core.stores.github_user_access import DueAnswer
from daimon.testing.eventually import eventually
from daimon.testing.factories import make_account, make_tenant
from sqlalchemy import select, text
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

NOW = datetime(2026, 12, 28, 12, tzinfo=UTC)


async def test_a_waiting_old_account_write_does_not_replace_the_new_account(
    committing_sessionmaker: async_sessionmaker[AsyncSession],
    db_nullpool_engine: AsyncEngine,
) -> None:
    sessions = committing_sessionmaker
    observers = async_sessionmaker(db_nullpool_engine)
    async with sessions.begin() as session:
        tenant = await make_tenant(session)
        person = await make_account(session, tenant=tenant)
        await external_ids.link(
            session,
            tenant_id=tenant.id,
            account_id=person.id,
            tie=ExternalId("github", "9001", "imported", label="account-one"),
        )
        await store.put_answer(
            session,
            tenant_id=tenant.id,
            due=DueAnswer(person.id, 6101, 9001, "account-one", None, 4401),
            login="account-one",
            level="read",
            etag=None,
            now=NOW,
            fresh_until=NOW + timedelta(minutes=75),
        )

    async def older_write() -> None:
        async with sessions.begin() as session:
            pid = await session.scalar(text("SELECT pg_backend_pid()"))
            assert isinstance(pid, int)
            old_pid.set_result(pid)
            await store.put_answer(
                session,
                tenant_id=tenant.id,
                due=DueAnswer(person.id, 6101, 9001, "account-one", None, 4401),
                login="account-one",
                level="read",
                etag=None,
                now=NOW + timedelta(seconds=2),
                fresh_until=NOW + timedelta(minutes=75),
            )

    old_pid: asyncio.Future[int] = asyncio.get_running_loop().create_future()
    async with sessions.begin() as newer:
        await external_ids.link(
            newer,
            tenant_id=tenant.id,
            account_id=person.id,
            tie=ExternalId("github", "9002", "imported", label="account-two"),
        )
        await store.put_answer(
            newer,
            tenant_id=tenant.id,
            due=DueAnswer(person.id, 6101, 9002, "account-two", None, 4401),
            login="account-two",
            level="write",
            etag=None,
            now=NOW + timedelta(seconds=1),
            fresh_until=NOW + timedelta(minutes=75),
        )
        older = asyncio.create_task(older_write())
        pid = await old_pid

        async def old_write_waits() -> bool:
            async with observers() as observer:
                return (
                    await observer.scalar(
                        text("SELECT wait_event_type FROM pg_stat_activity WHERE pid = :pid"),
                        {"pid": pid},
                    )
                    == "Lock"
                )

        assert await eventually(old_write_waits), "the older write reached a database lock"
        assert not older.done()
    await older
    async with sessions() as session:
        answers, _ = await store.load(
            session, tenant_id=tenant.id, accounts={person.id: 9002}, repo_ids={6101}
        )
    assert answers[(person.id, 6101)].level == "write"


async def test_a_stale_not_modified_answer_does_not_extend_the_old_account(
    committing_sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    sessions = committing_sessionmaker
    due: DueAnswer
    async with sessions.begin() as session:
        tenant = await make_tenant(session)
        person = await make_account(session, tenant=tenant)
        await external_ids.link(
            session,
            tenant_id=tenant.id,
            account_id=person.id,
            tie=ExternalId("github", "9001", "imported", label="account-one"),
        )
        due = DueAnswer(person.id, 6101, 9001, "account-one", 'W/"held"', 4401)
        await store.put_answer(
            session,
            tenant_id=tenant.id,
            due=due,
            login="account-one",
            level="read",
            etag='W/"held"',
            now=NOW,
            fresh_until=NOW + timedelta(minutes=75),
        )
    async with sessions.begin() as session:
        await external_ids.link(
            session,
            tenant_id=tenant.id,
            account_id=person.id,
            tie=ExternalId("github", "9002", "imported", label="account-two"),
        )
        await store.keep_answer(
            session,
            tenant_id=tenant.id,
            due=due,
            now=NOW + timedelta(seconds=1),
            fresh_until=NOW + timedelta(minutes=76),
        )
    async with sessions() as session:
        row = await session.scalar(
            select(GitHubAccountAccess).where(
                GitHubAccountAccess.tenant_id == tenant.id,
                GitHubAccountAccess.account_id == person.id,
                GitHubAccountAccess.repo_id == 6101,
            )
        )
    assert row is not None
    assert row.checked_at == NOW
    assert row.fresh_until == NOW + timedelta(minutes=75)


@pytest.mark.parametrize("old_offset,new_offset", [(0, 1), (2, 1), (1, 1)])
async def test_only_the_current_account_can_replace_an_answer_across_clock_orders(
    committing_sessionmaker: async_sessionmaker[AsyncSession], old_offset: int, new_offset: int
) -> None:
    sessions = committing_sessionmaker
    async with sessions.begin() as session:
        tenant = await make_tenant(session)
        person = await make_account(session, tenant=tenant)
        await external_ids.link(
            session,
            tenant_id=tenant.id,
            account_id=person.id,
            tie=ExternalId("github", "9001", "imported", label="account-one"),
        )
        await store.put_answer(
            session,
            tenant_id=tenant.id,
            due=DueAnswer(person.id, 6101, 9001, "account-one", None, 4401),
            login="account-one",
            level="read",
            etag=None,
            now=NOW + timedelta(seconds=old_offset),
            fresh_until=NOW + timedelta(minutes=75),
        )
    async with sessions.begin() as session:
        await external_ids.link(
            session,
            tenant_id=tenant.id,
            account_id=person.id,
            tie=ExternalId("github", "9002", "imported", label="account-two"),
        )
        await store.put_answer(
            session,
            tenant_id=tenant.id,
            due=DueAnswer(person.id, 6101, 9002, "account-two", None, 4401),
            login="account-two",
            level="write",
            etag=None,
            now=NOW + timedelta(seconds=new_offset),
            fresh_until=NOW + timedelta(minutes=75),
        )
        await store.put_answer(
            session,
            tenant_id=tenant.id,
            due=DueAnswer(person.id, 6101, 9001, "account-one", None, 4401),
            login="account-one",
            level="read",
            etag=None,
            now=NOW + timedelta(seconds=3),
            fresh_until=NOW + timedelta(minutes=75),
        )
    async with sessions() as session:
        answers, _ = await store.load(
            session, tenant_id=tenant.id, accounts={person.id: 9002}, repo_ids={6101}
        )
    assert answers[(person.id, 6101)].level == "write"
    assert answers[(person.id, 6101)].checked_at == NOW + timedelta(seconds=new_offset)


async def test_due_answers_keep_an_etag_only_for_the_same_github_account(
    db_session: AsyncSession,
) -> None:
    tenant = await make_tenant(db_session)
    person = await make_account(db_session, tenant=tenant)
    await external_ids.link(
        db_session,
        tenant_id=tenant.id,
        account_id=person.id,
        tie=ExternalId("github", "9001", "imported", label="account-one"),
    )
    due = DueAnswer(person.id, 6101, 9001, "account-one", None, 4401)
    await store.put_answer(
        db_session,
        tenant_id=tenant.id,
        due=due,
        login="account-one",
        level="write",
        etag='W/"held"',
        now=NOW,
        fresh_until=NOW + timedelta(minutes=75),
    )
    old_account, _ = await store.load(
        db_session, tenant_id=tenant.id, accounts={person.id: 9001}, repo_ids={6101}
    )
    new_account, _ = await store.load(
        db_session, tenant_id=tenant.id, accounts={person.id: 9002}, repo_ids={6101}
    )
    assert old_account[(person.id, 6101)].level == "write"
    assert new_account == {}
    assert (
        await store.due_for(
            db_session,
            tenant_id=tenant.id,
            account_id=person.id,
            github_user_id=9001,
            login="account-one",
            repo_installations={6101: 4401},
            soon=NOW + timedelta(minutes=30),
        )
        == []
    )
    [same] = await store.due_for(
        db_session,
        tenant_id=tenant.id,
        account_id=person.id,
        github_user_id=9001,
        login="account-one",
        repo_installations={6101: 4401},
        soon=NOW + timedelta(minutes=80),
    )
    assert same.etag == 'W/"held"'
    [other] = await store.due_for(
        db_session,
        tenant_id=tenant.id,
        account_id=person.id,
        github_user_id=9002,
        login="account-two",
        repo_installations={6101: 4401},
        soon=NOW + timedelta(minutes=30),
    )
    assert other.etag is None and other.login == "account-two"


async def test_a_slower_fill_cannot_replace_newer_answers_or_visibility(
    committing_sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    sessions = committing_sessionmaker
    async with sessions.begin() as session:
        tenant = await make_tenant(session)
        person = await make_account(session, tenant=tenant)
        await external_ids.link(
            session,
            tenant_id=tenant.id,
            account_id=person.id,
            tie=ExternalId("github", "9001", "imported", label="account-one"),
        )
    due = DueAnswer(person.id, 6101, 9001, "account-one", 'W/"old"', 4401)
    later = NOW + timedelta(minutes=1)
    async with sessions.begin() as session:
        await store.put_answer(
            session,
            tenant_id=tenant.id,
            due=due,
            login="account-one",
            level="read",
            etag='W/"new"',
            now=later,
            fresh_until=later + timedelta(minutes=75),
        )
        await store.put_visibility(
            session,
            tenant_id=tenant.id,
            visibility={6102: "private", 6101: "private"},
            now=later,
            fresh_until=later + timedelta(minutes=75),
        )
    async with sessions.begin() as session:
        await store.put_answer(
            session,
            tenant_id=tenant.id,
            due=due,
            login="account-one",
            level="write",
            etag='W/"old"',
            now=NOW,
            fresh_until=NOW + timedelta(minutes=75),
        )
        await store.keep_answer(
            session,
            tenant_id=tenant.id,
            due=DueAnswer(person.id, 6101, 9001, "account-one", 'W/"new"', 4401),
            now=NOW,
            fresh_until=NOW + timedelta(minutes=75),
        )
        await store.put_visibility(
            session,
            tenant_id=tenant.id,
            visibility={6101: "public", 6102: "public"},
            now=NOW,
            fresh_until=NOW + timedelta(minutes=75),
        )
    async with sessions() as session:
        answers, facts = await store.load(
            session,
            tenant_id=tenant.id,
            accounts={person.id: 9001},
            repo_ids=(6101, 6102),
        )
    assert answers[(person.id, 6101)].level == "read"
    assert answers[(person.id, 6101)].checked_at == later
    assert {repo: fact.visibility for repo, fact in facts.items()} == {
        6101: "private",
        6102: "private",
    }


async def test_visibility_populates_a_legacy_row_without_a_check_time(
    db_session: AsyncSession,
) -> None:
    tenant = await make_tenant(db_session)
    db_session.add(GitHubRepoFacts(tenant_id=tenant.id, repo_id=6101, wanted_at=NOW))
    await db_session.flush()
    await store.put_visibility(
        db_session,
        tenant_id=tenant.id,
        visibility={6101: "public"},
        now=NOW,
        fresh_until=NOW + timedelta(minutes=75),
    )
    _, facts = await store.load(
        db_session,
        tenant_id=tenant.id,
        accounts={},
        repo_ids=(6101,),
    )
    assert facts[6101].visibility == "public"
    assert facts[6101].checked_at == NOW


async def test_erasure_removes_held_answers_and_the_old_queue(db_session: AsyncSession) -> None:
    tenant = await make_tenant(db_session)
    person = await make_account(db_session, tenant=tenant)
    other = await make_account(db_session, tenant=tenant)
    for account_id, number in ((person.id, 9001), (other.id, 9002)):
        await external_ids.link(
            db_session,
            tenant_id=tenant.id,
            account_id=account_id,
            tie=ExternalId("github", str(number), "imported", label=f"account-{number}"),
        )
        due = DueAnswer(account_id, 6101, number, f"account-{number}", None, 4401)
        await store.put_answer(
            db_session,
            tenant_id=tenant.id,
            due=due,
            login="account-one",
            level="read",
            etag=None,
            now=NOW,
            fresh_until=NOW + timedelta(minutes=75),
        )
    db_session.add(
        GitHubAccessQueue(tenant_id=tenant.id, account_id=person.id, repo_id=6102, wanted_at=NOW)
    )
    await db_session.flush()
    assert await store.count_for_account(db_session, account_id=person.id) == 2
    assert await store.delete_for_account(db_session, account_id=person.id) == 2
    assert await store.count_for_account(db_session, account_id=person.id) == 0
    assert await store.count_for_account(db_session, account_id=other.id) == 1
