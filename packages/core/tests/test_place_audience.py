"""`decide_place` joins the stored policy and its revision, the raw facts and who asks into
the one Spaces decision, and fails closed: an unknown place, missing facts or an unreadable
policy open nothing. `daimon.core.spaces` itself is tested on its own."""

from __future__ import annotations

import uuid
from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest
import pytest_asyncio
from daimon.core import place_audience, spaces
from daimon.core.call_place import CallPlace
from daimon.core.stores import audience_facts
from daimon.core.stores import discord_raw_facts as raw_facts
from daimon.core.stores.access_policy import AccessPolicyUnreadable, policy_revision
from daimon.core.stores.tenants import delete_tenant
from daimon.testing.factories import make_account, make_platform_principal, make_tenant
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

from .stores.test_discord_raw_facts import FACTS, GENERAL, Sessions

NOW = datetime(2026, 12, 12, 18, 0, tzinfo=UTC)
ASKER = "730000000000000001"


def _web(tenant_id: uuid.UUID, person: uuid.UUID | None) -> CallPlace:
    return CallPlace(tenant_id, "turn", "web", "web", person, None, None, attended=True)


def _room(tenant_id: uuid.UUID) -> CallPlace:
    return CallPlace(tenant_id, "turn", "discord", "channel", None, ASKER, GENERAL)


@pytest.fixture
def no_raw_facts(monkeypatch: pytest.MonkeyPatch) -> None:
    """No raw facts written. The real read opens a transaction of its own, which the
    rolled-back test session cannot give; the facts test below commits instead."""

    async def none(*_: Any, **__: Any) -> None:
        return None

    monkeypatch.setattr(place_audience, "read_raw_facts", none)


@pytest_asyncio.fixture
async def committed(db_committing_engine: AsyncEngine) -> AsyncIterator[tuple[Sessions, uuid.UUID]]:
    sessions = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    async with sessions.begin() as s:
        tenant_id = (await make_tenant(s)).id
    yield sessions, tenant_id
    async with sessions.begin() as s:
        await delete_tenant(s, tenant_id=tenant_id)


@pytest.mark.parametrize(("later", "fresh"), [(timedelta(0), True), (timedelta(hours=1), False)])
async def test_the_decision_reads_the_raw_facts_while_they_are_fresh(
    committed: tuple[Sessions, uuid.UUID], later: timedelta, fresh: bool
) -> None:
    sessions, tenant_id = committed
    async with sessions.begin() as s:
        generation = await audience_facts.publish_facts(
            s, tenant_id=tenant_id, rooms={}, now=NOW, fresh_until=NOW + timedelta(minutes=3)
        )
        await raw_facts.replace_raw_facts(
            s, tenant_id=tenant_id, facts=FACTS, generation=generation, now=NOW
        )

    found = await place_audience.place_decision(sessions, _room(tenant_id), now=NOW + later)

    assert found.facts_generation == generation
    if fresh:
        assert found.audience.reason != spaces.STALE
        assert ASKER in found.audience.readers
    else:
        assert (found.audience.place, found.audience.reason) == ("unknown", spaces.STALE)


async def test_an_unknown_place_reads_no_room_and_opens_none(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def never(*_: Any, **__: Any) -> Any:
        raise AssertionError("an unknown place reads no room facts")

    monkeypatch.setattr(place_audience, "read_raw_facts", never)
    tenant = await make_tenant(db_session)
    await db_session.commit()

    found = await place_audience.decide_place(
        db_session_factory, CallPlace.unknown(tenant.id, "discord")
    )

    assert (found.place, found.chat_rooms, found.readers) == ("unknown", (), ())


@pytest.mark.usefixtures("no_raw_facts")
async def test_a_room_with_no_facts_is_unknown_at_the_policy_revision_read(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    tenant = await make_tenant(db_session)
    await db_session.commit()
    room = _room(tenant.id)

    found = await place_audience.place_decision(db_session_factory, room)

    assert (found.audience.place, found.audience.reason) == ("unknown", spaces.STALE)
    assert found.policy_rev == await policy_revision(db_session, tenant_id=tenant.id)
    assert found.facts_generation is None
    assert await place_audience.decide_place(db_session_factory, room) == found.audience


@pytest.mark.usefixtures("no_raw_facts")
@pytest.mark.parametrize(("linked", "reason"), [(True, spaces.STALE), (False, spaces.NO_DISCORD)])
async def test_a_person_is_read_by_their_discord_account_in_the_workspace(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    linked: bool,
    reason: str,
) -> None:
    """A web app turn has no Discord id of its own: the join finds the person's linked one."""
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    if linked:
        await make_platform_principal(
            db_session, platform="discord", external_id="u-ana", tenant=tenant, account=account
        )
    await db_session.commit()

    audience = await place_audience.decide_place(db_session_factory, _web(tenant.id, account.id))

    assert (audience.place, audience.reason) == ("private", reason)


@pytest.mark.usefixtures("no_raw_facts")
async def test_an_unreadable_policy_opens_nothing(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    tenant = await make_tenant(db_session)
    await db_session.commit()

    async def unreadable(_session: AsyncSession, *, tenant_id: uuid.UUID) -> Any:
        raise AccessPolicyUnreadable(tenant_id=tenant_id)

    monkeypatch.setattr(place_audience, "load_access_policy_and_revision", unreadable)

    found = await place_audience.place_decision(db_session_factory, _web(tenant.id, uuid.uuid4()))

    assert (found.audience.place, found.audience.reason, found.policy_rev) == (
        "unknown",
        spaces.UNREADABLE,
        None,
    )
