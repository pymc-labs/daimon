"""A press on a connection request card decides as the person who pressed, admin standing read now."""

from __future__ import annotations

import uuid
from datetime import UTC, datetime
from types import SimpleNamespace
from typing import Any, cast

import discord
from daimon.adapters.discord.connection_cards import ConnectionCardControl
from daimon.core.config import McpIdentitySettings
from daimon.core.connections import requests
from daimon.core.connections.model import Actor, Deps, Done, Person, Waiting
from daimon.core.ma_resolver import new_resolver_cache
from daimon.core.scope import DeploymentDefault
from daimon.core.stores import connection_requests as queue
from daimon.core.stores import message_choices
from daimon.core.stores.domain import FeatureTarget
from daimon.core.stores.feature_values import set_feature_value
from daimon.core.stores.identity import get_or_create_platform_principal
from daimon.testing.crypto import make_fernet
from daimon.testing.factories import make_tenant
from daimon.testing.workflows import make_settings
from mux.testing.drivers.anthropic.ma import (
    FakeMAState,
    build_fake_anthropic,
    make_fake_ma_handler,
)
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

ADMIN, MEMBER = 7, 8


class _Card:
    """One card, pressed by `user`; what it shows and what only the presser saw."""

    def __init__(
        self, sm: async_sessionmaker[AsyncSession], deps: Deps, request_id: uuid.UUID
    ) -> None:
        self.sm, self.request_id = sm, request_id
        self.edited: list[str] = []
        self.said: list[str] = []
        self.done = False
        runtime = SimpleNamespace(
            sessionmaker=sm,
            settings=make_settings(),
            anthropic=None,
            deployment_default=DeploymentDefault(),
            resolver_cache=new_resolver_cache(),
            connections=SimpleNamespace(changes=deps),
        )

        async def get_member(user_id: int) -> object:
            perms = SimpleNamespace(administrator=user_id == ADMIN, manage_guild=False)
            return SimpleNamespace(id=user_id, guild_permissions=perms)

        async def no_channel(_: int) -> None:
            return None

        def no_member(_: int) -> None:
            return None

        guild = SimpleNamespace(owner_id=1, get_member=no_member, fetch_member=get_member)
        self.client = SimpleNamespace(
            runtime=runtime, _channel_by_id=no_channel, get_guild={123: guild}.get
        )

    async def _defer(self) -> None:
        self.done = True

    async def _edit(self, **sent: Any) -> None:
        self.edited.append(
            " ".join(getattr(c, "content", "") for c in sent["view"].walk_children())
        )

    async def _say(self, **sent: Any) -> None:
        self.said.append(
            " ".join(getattr(c, "content", "") for c in sent["view"].walk_children()).strip()
        )

    async def press(self, user: int, action: str, card_id: uuid.UUID | None = None) -> None:
        interaction = SimpleNamespace(
            client=self.client,
            user=SimpleNamespace(id=user),
            response=SimpleNamespace(is_done=lambda: self.done, defer=self._defer),
            followup=SimpleNamespace(send=self._say),
            edit_original_response=self._edit,
        )
        custom_id = f"cnr:{card_id or self.request_id}:{action}"
        button = discord.ui.Button[discord.ui.LayoutView](custom_id=custom_id)
        self.done = False
        await ConnectionCardControl(button).callback(cast("Any", interaction))

    async def state(self) -> str:
        async with self.sm() as session:
            row = await queue.get_request(
                session,
                tenant_id=(await queue.tenant_of(session, self.request_id)) or uuid.uuid4(),
                request_id=self.request_id,
            )
        assert row is not None
        return row.state


async def _card(db_session_factory: async_sessionmaker[AsyncSession]) -> _Card:
    sm = db_session_factory
    async with sm.begin() as session:
        tenant = await make_tenant(session, workspace_id="123")
        for user in (ADMIN, MEMBER):
            await get_or_create_platform_principal(
                session, tenant_id=tenant.id, platform="discord", external_id=str(user)
            )
        await set_feature_value(
            session,
            tenant_id=tenant.id,
            target=FeatureTarget("workspace"),
            key="connections",
            value="on",
            set_by=None,
            surface="chat",
        )
        asker = await get_or_create_platform_principal(
            session, tenant_id=tenant.id, platform="discord", external_id=str(MEMBER)
        )
    deps = Deps(
        sessions=sm,
        client=build_fake_anthropic(make_fake_ma_handler(FakeMAState())),
        fernet=make_fernet(),
        identity=McpIdentitySettings(),
        public_url="https://daimon.example.com/mcp",
        clock=lambda: datetime.now(UTC),
    )
    member = Actor(Person(tenant.id, asker.account_id, "discord", str(MEMBER), "123"), admin=False)
    added = await requests.add(
        deps, member, name="Docs", url="https://docs.example.com/mcp", sign_in="none"
    )
    assert isinstance(added, Done) and added.connection is not None
    asked = await requests.share(deps, member, added.connection.id, audience="everyone")
    assert isinstance(asked, Waiting)
    return _Card(sm, deps, asked.request.id)


async def test_a_press_by_someone_who_is_not_an_admin_changes_nothing(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    card = await _card(db_session_factory)
    await card.press(MEMBER, "approve")
    assert card.said == ["Only an admin can do this. Ask an admin."] and not card.edited
    assert await card.state() == "open"


async def test_an_admins_press_decides_and_the_card_shows_it_and_a_second_press_says_so(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    card = await _card(db_session_factory)
    await card.press(ADMIN, "approve")
    [shown] = card.edited
    assert "Approved by" in shown, shown
    assert await card.state() == "approved"

    await card.press(ADMIN, "decline")
    assert card.said == ["Someone already decided this. Nothing changed."]
    assert await card.state() == "approved"


async def test_stop_these_answers_the_presser_alone_and_leaves_the_card_to_decide(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    card = await _card(db_session_factory)
    async with db_session_factory() as session:
        workspace = await queue.tenant_of(session, card.request_id)
    await card.press(ADMIN, "stop-share", workspace)
    assert [text.split(".")[0] for text in card.said] == ["You won't get these any more"]
    assert not card.edited and await card.state() == "open"

    await card.press(ADMIN, "stop-share", workspace)
    assert card.said[0] == card.said[1], "a second press says the same"
    await card.press(ADMIN, "approve")
    assert await card.state() == "approved", "the card still decides"


async def test_stop_these_on_a_publish_request_turns_off_publish_requests(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    card = await _card(db_session_factory)
    async with db_session_factory.begin() as session:
        workspace = await queue.tenant_of(session, card.request_id)
        assert workspace is not None
        admin = await get_or_create_platform_principal(
            session, tenant_id=workspace, platform="discord", external_id=str(ADMIN)
        )
        assert not await message_choices.is_off(
            session, account_id=admin.account_id, kind="publish"
        )
    await card.press(ADMIN, "stop-publish", workspace)
    assert [text.split(".")[0] for text in card.said] == ["You won't get these any more"]
    async with db_session_factory() as session:
        assert await message_choices.is_off(session, account_id=admin.account_id, kind="publish")
        assert not await message_choices.is_off(session, account_id=admin.account_id, kind="share")
