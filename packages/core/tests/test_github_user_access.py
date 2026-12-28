"""Held access belongs to the account and GitHub number it was asked about."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

from daimon.core._models import GitHubAccessQueue
from daimon.core.stores import github_user_access as store
from daimon.core.stores.github_user_access import DueAnswer
from daimon.testing.factories import make_account, make_tenant
from sqlalchemy.ext.asyncio import AsyncSession

NOW = datetime(2026, 12, 28, 12, tzinfo=UTC)


async def test_due_answers_keep_an_etag_only_for_the_same_github_account(
    db_session: AsyncSession,
) -> None:
    tenant = await make_tenant(db_session)
    person = await make_account(db_session, tenant=tenant)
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


async def test_erasure_removes_held_answers_and_the_old_queue(db_session: AsyncSession) -> None:
    tenant = await make_tenant(db_session)
    person = await make_account(db_session, tenant=tenant)
    other = await make_account(db_session, tenant=tenant)
    for account_id in (person.id, other.id):
        due = DueAnswer(account_id, 6101, 9001, "account-one", None, 4401)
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
