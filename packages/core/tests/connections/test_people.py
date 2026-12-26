"""How a person is named on each chat platform."""

from __future__ import annotations

import pytest
from daimon.core.config import McpIdentitySettings
from daimon.core.confirmation import ConnectionCard
from daimon.core.connections.manage_card import manage_card
from daimon.core.connections.model import Actor, Person, Refused
from daimon.core.connections.people import PEOPLE, Listed, can_name, is_id, named, shown
from daimon.core.stores import connections as store
from daimon.core.stores.domain import CHAT_PLATFORMS
from daimon.core.stores.platform_names import KnownName, upsert_user_names
from daimon.core.tool_safety import ToolCall
from daimon.testing.factories import make_account, make_platform_principal, make_tenant
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

_IDS = {
    "discord": ("123456789012345678", "<@123456789012345678>"),
    "slack": ("U0123ABCD", "<@U0123ABCD>"),
    "teams": ("11111111-2222-3333-4444-555555555555", "Ada Lovelace"),
}
_NOT_IDS = {
    "discord": ("<@123>", "U0123ABCD", ""),
    "slack": ("<@U0123ABCD>", "123456", "u0123abcd", ""),
    "teams": ("<@U0123ABCD>", "", "Ada"),
}


def test_every_chat_platform_has_a_row() -> None:
    assert set(PEOPLE) == set(CHAT_PLATFORMS)


@pytest.mark.parametrize("platform", CHAT_PLATFORMS)
async def test_an_id_is_read_and_a_person_is_written_as_the_platform_shows_them(
    db_session: AsyncSession, platform: str
) -> None:
    user_id, written = _IDS[platform]
    assert is_id(platform, user_id)
    assert not any(is_id(platform, bad) for bad in _NOT_IDS[platform])
    assert PEOPLE[platform].ask, "a refusal can say what to give"
    tenant = await make_tenant(db_session, platform=platform)
    account = await make_account(db_session, tenant=tenant)
    await make_platform_principal(
        db_session, platform=platform, external_id=user_id, tenant=tenant, account=account
    )
    everyone = {"tenant_id": tenant.id, "platform": platform}
    before = await shown(db_session, user_ids=[user_id, None], **everyone)
    assert before == ({} if platform == "teams" else {user_id: written}), "no id is ever shown"
    await upsert_user_names(db_session, names={user_id: KnownName("Ada Lovelace")}, **everyone)
    assert await shown(db_session, user_ids=[user_id, None], **everyone) == {user_id: written}


_HERE = (
    Listed("1", "Ada Lovelace", ("ada@example.com",)),
    Listed("2", "Sam  Lee", ("sam.lee@example.com",)),
    Listed("3", "Sam Lee", ("sam@example.com",)),
    Listed("1", "Ada Lovelace", ("ada@example.com",)),
)


@pytest.mark.parametrize(
    "said", ["Ada Lovelace", "@ada  lovelace", "ADA@example.com", " Ada Lovelace "]
)
def test_a_person_is_named_by_their_whole_name_or_address(said: str) -> None:
    found = named("teams", said, _HERE)
    assert isinstance(found, Listed) and found.user_id == "1", "in two teams, and still one person"


def test_two_people_with_one_name_are_asked_about_and_nobody_is_guessed() -> None:
    two = named("teams", "Sam Lee", _HERE)
    assert isinstance(two, Refused) and "2 people here are called Sam Lee" in two.text
    one = named("teams", "sam@example.com", _HERE)
    assert isinstance(one, Listed) and one.user_id == "3", "an address says which one"
    for said in ("Ada", "Lovelace", "Sam Le"):
        found = named("teams", said, _HERE)
        assert isinstance(found, Refused) and "Nobody here is called" in found.text, said


@pytest.mark.parametrize("platform", CHAT_PLATFORMS)
async def test_the_card_takes_a_person_as_the_platform_names_them(
    committing_sessionmaker: async_sessionmaker[AsyncSession], platform: str
) -> None:
    async with committing_sessionmaker.begin() as session:
        tenant = await make_tenant(session, platform=platform)
        account = await make_account(session, tenant=tenant)
        await store.create_connection(
            session, tenant_id=tenant.id, key="docs", name="Docs", sign_in="none",
            url="https://docs.example.com/mcp", signed_server=None, added_by=account.id,
        )  # fmt: skip
    actor = Actor(Person(tenant.id, account.id, platform, "1"), admin=True)

    async def card(person: str) -> object:
        call = ToolCall(
            tool_use_id="t",
            server_name="daimon",
            tool_name="share_connection",
            input={"connection": "docs", "people": [person]},
        )
        return await manage_card(committing_sessionmaker, McpIdentitySettings(), None, actor, call)

    user_id, _ = _IDS[platform]
    by_id = await card(user_id)
    assert isinstance(by_id, ConnectionCard) and user_id in by_id.note, by_id
    by_name = await card("Ada Lovelace")
    if can_name(platform, "Ada Lovelace"):
        assert isinstance(by_name, ConnectionCard) and "With: Ada Lovelace." in by_name.note
    else:
        assert isinstance(by_name, Refused), "a name is no way to name a person there"
