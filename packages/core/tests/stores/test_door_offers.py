"""What a data server said about a file or a team: the newest answer, for 30 minutes."""

from __future__ import annotations

import uuid
from dataclasses import replace
from datetime import timedelta

import pytest
from daimon.core._models import DoorOffer
from daimon.core.privacy import collect_purge_preview, held_lines
from daimon.core.purge import purge_account
from daimon.core.stores import door_offers
from daimon.core.stores.domain import AccountRow
from daimon.core.stores.door_offers import OfferKey
from daimon.core.stores.mux_state import database_clock
from daimon.testing.factories import make_account, make_platform_principal, make_tenant
from sqlalchemy import update
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

AGENT = uuid.UUID(int=7)


def offer_key(account: AccountRow, *, subject: str = "file-1") -> OfferKey:
    return OfferKey(
        tenant_id=account.tenant_id,
        account_id=account.id,
        conversation=door_offers.private_chat("900"),
        agent_id=AGENT,
        server="records",
        kind="file",
        subject=subject,
    )


async def test_answer_order_and_refresh_on_replacement(db_session: AsyncSession) -> None:
    key = offer_key(await make_account(db_session))
    first_asked = await database_clock(db_session) - timedelta(seconds=1)
    assert await door_offers.save(db_session, key, facts={"title": "First"}, asked_at=first_asked)
    await db_session.execute(
        update(DoorOffer)
        .where(DoorOffer.account_id == key.account_id)
        .values(seen_at=first_asked - timedelta(minutes=25))
    )

    asked = await database_clock(db_session)
    assert await door_offers.save(db_session, key, facts={"title": "New"}, asked_at=asked)
    newer = await door_offers.fresh(db_session, key)
    assert newer is not None
    assert newer.facts == {"title": "New"}
    assert newer.asked_at == asked
    assert newer.seen_at >= asked

    assert await door_offers.save(db_session, key, facts={"title": "Last"}, asked_at=asked)
    last = await door_offers.fresh(db_session, key)
    assert last is not None
    assert last.facts == {"title": "Last"}
    assert last.asked_at == asked
    assert last.seen_at > newer.seen_at

    assert not await door_offers.save(
        db_session, key, facts={"title": "Old"}, asked_at=first_asked
    ), "an answer to an earlier question arrives last and is dropped"
    assert await door_offers.fresh(db_session, key) == last


async def test_two_subjects_are_kept_separately_and_forget_removes_only_one(
    db_session: AsyncSession,
) -> None:
    key = offer_key(await make_account(db_session))
    other = replace(key, subject="file-2")
    asked = await database_clock(db_session)
    assert await door_offers.save(db_session, key, facts={"title": "First"}, asked_at=asked)
    assert await door_offers.save(db_session, other, facts={"title": "Second"}, asked_at=asked)

    first = await door_offers.fresh(db_session, key)
    second = await door_offers.fresh(db_session, other)
    assert first is not None and first.facts == {"title": "First"}
    assert second is not None and second.facts == {"title": "Second"}

    assert await door_offers.forget(db_session, key)
    assert not await door_offers.forget(db_session, key)
    assert await door_offers.fresh(db_session, key) is None
    assert await door_offers.fresh(db_session, other) == second


async def test_each_of_the_seven_key_parts_must_match(db_session: AsyncSession) -> None:
    key = offer_key(await make_account(db_session))
    asked = await database_clock(db_session)
    assert await door_offers.save(db_session, key, facts={"title": "First"}, asked_at=asked)
    assert await door_offers.fresh(db_session, key) is not None

    for different_key in (
        replace(key, tenant_id=uuid.UUID(int=1)),
        replace(key, account_id=uuid.UUID(int=2)),
        replace(key, conversation=door_offers.private_chat("901")),
        replace(key, agent_id=uuid.UUID(int=8)),
        replace(key, server="another-server"),
        replace(key, kind="teams"),
        replace(key, subject="file-2"),
    ):
        assert await door_offers.fresh(db_session, different_key) is None, different_key


@pytest.mark.parametrize(("minutes_old", "expected_fresh"), [(31, False), (29, True)])
async def test_fresh_checks_when_the_answer_was_seen(
    db_session: AsyncSession, minutes_old: int, expected_fresh: bool
) -> None:
    key = offer_key(await make_account(db_session))
    now = await database_clock(db_session)
    assert await door_offers.save(db_session, key, facts={"title": "File"}, asked_at=now)
    await db_session.execute(
        update(DoorOffer)
        .where(DoorOffer.account_id == key.account_id)
        .values(seen_at=now - timedelta(minutes=minutes_old))
    )

    assert (await door_offers.fresh(db_session, key) is not None) is expected_fresh


async def test_account_erasure_counts_and_removes_only_that_accounts_answers(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    tenant = await make_tenant(db_session, workspace_id="700000102")
    account = await make_account(db_session, tenant=tenant)
    other = await make_account(db_session, tenant=tenant)
    await make_platform_principal(
        db_session, platform="discord", external_id="999", tenant=tenant, account=account
    )
    await make_platform_principal(
        db_session, platform="discord", external_id="1000", tenant=tenant, account=other
    )
    key = offer_key(account)
    other_key = offer_key(other)
    asked = await database_clock(db_session)
    assert await door_offers.save(db_session, key, facts={"title": "First"}, asked_at=asked)
    assert await door_offers.save(db_session, other_key, facts={"title": "Second"}, asked_at=asked)
    await db_session.commit()

    preview = await collect_purge_preview(sm=db_session_factory, account_id=account.id)
    assert preview.door_offers.count == 1
    assert "1 file or team lookup" in held_lines(preview)

    report = await purge_account(
        doors=(), confirmation=None, sm=db_session_factory, account_id=account.id
    )
    assert report.db.door_offers == 1
    async with db_session_factory() as session:
        assert await door_offers.fresh(session, key) is None
        kept = await door_offers.fresh(session, other_key)
        assert kept is not None and kept.facts == {"title": "Second"}
