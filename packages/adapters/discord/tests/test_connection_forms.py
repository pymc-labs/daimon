"""The one card that connects a server, on Discord: each press goes to the core as the person who
pressed, and what comes back is drawn. A key or a sign-in link reaches nobody else."""

from __future__ import annotations

import asyncio
import uuid
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock, MagicMock

import discord
import httpx
import pytest
from daimon.adapters.discord.bot import DaimonBot
from daimon.adapters.discord.card import card_view
from daimon.adapters.discord.commands.direct_messages import DirectMessageCog
from daimon.adapters.discord.connection_cards import ConnectionCardControl, retire_lapsed_sign_ins
from daimon.adapters.discord.connection_forms import ConnectionKeyModal
from daimon.adapters.discord.credential_button import CredentialRequestButton
from daimon.adapters.discord.posted_controls import build_card_view
from daimon.adapters.discord.press import LINE_ID
from daimon.adapters.discord.runtime import DiscordRuntime
from daimon.adapters.discord.tool_confirmation import discord_confirmation_hook
from daimon.adapters.discord.workflow_cards import card_sender
from daimon.core.config import McpIdentitySettings
from daimon.core.confirmation import ConfirmationPrompt
from daimon.core.connections import connect
from daimon.core.connections.calls import CallDeps
from daimon.core.connections.connect import Proposed
from daimon.core.connections.here import Here
from daimon.core.connections.model import NOT_YOURS, Actor, Deps, Person
from daimon.core.connections.upstream import UpstreamDeps
from daimon.core.connector_relay import ToolsCache
from daimon.core.continuity.wakes import poll_wakes_once
from daimon.core.credential_requests import (
    CUSTOM_ID_PATTERN,
    CredentialRequestKind,
    build_custom_id,
    mint_request_token,
)
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.ma_resolver import new_resolver_cache
from daimon.core.membership import CachedMembershipResolver, Membership
from daimon.core.notebooks._rate_limit import RateLimiter
from daimon.core.posted_controls import PostedCard, card_for_request
from daimon.core.scope import DeploymentDefault
from daimon.core.stores import agent_owners
from daimon.core.stores import connections as store
from daimon.core.stores.accounts import set_role
from daimon.core.stores.credential_requests import (
    create_credential_request,
    peek_credential_request,
)
from daimon.core.stores.direct_messages import DM_SCOPE_PREFIX, set_dm_enabled
from daimon.core.stores.domain import CredentialRequestRow, FeatureTarget, Role
from daimon.core.stores.feature_values import set_feature_value
from daimon.core.stores.identity import get_or_create_platform_principal
from daimon.testing.connect_contract import (
    CONTRACT,
    PRIVATE_CONTRACT,
    Card,
    Places,
    PrivateRooms,
    Told,
    Who,
    asked,
    private_rooms,
)
from daimon.testing.connection_server import (
    KEY,
    URL,
    ConnectionServer,
    finish_sign_in,
    public_address,
    ready_turns,
)
from daimon.testing.crypto import make_fernet
from daimon.testing.factories import make_tenant
from daimon.testing.first_use_contract import FIRST_USE, Press, Pressed
from daimon.testing.ma_models import ma_agent
from daimon.testing.turn_fakes import deps_for
from daimon.testing.workflows import make_settings
from mux.testing.drivers.anthropic.ma import (
    FakeMAState,
    build_fake_anthropic,
    make_fake_ma_handler,
)
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from .harness import make_bot
from .shared_fakes import posted

_GUILD_ID = 111
_AGENT = "agent_01Helper"
_ROOT = "https://daimon.example.com"
_WORK = "file this bug"
ADMIN, OWNER, MEMBER = 7, 8, 9


def _private_channel(row: CredentialRequestRow) -> int | None:
    """The private chat a card is in, None for one in a server."""
    scope = row.origin_thread_id or ""
    return int(row.channel_id) if scope.startswith(DM_SCOPE_PREFIX) else None


def _shown(calls: list[Any]) -> str:
    """Every word and link in the views these calls sent or edited in."""
    items = [
        item
        for call in calls
        if isinstance(call.kwargs.get("view"), discord.ui.LayoutView)
        for item in call.kwargs["view"].walk_children()
    ]
    texts = [item.content for item in items if isinstance(item, discord.ui.TextDisplay)]
    links = [item.url for item in items if isinstance(item, discord.ui.Button) and item.url]
    return "\n".join([*texts, *map(str, links)])


@dataclass
class Scene:
    """A server with an admin, an agent its owner made, and a member who owns nothing."""

    runtime: DiscordRuntime
    deps: CallDeps
    server: ConnectionServer
    tenant_id: uuid.UUID
    accounts: dict[int, uuid.UUID]
    guilds: list[SimpleNamespace] = field(default_factory=list[SimpleNamespace])
    """The servers the bot can name."""

    def interaction(
        self, user_id: int, *, form: bool = False, private: int | None = None
    ) -> MagicMock:
        """`private` is the private chat it comes from, where there is no server."""
        user = MagicMock(spec=discord.Member if private is None else discord.User)
        user.id = user_id
        if private is None:
            user.guild_permissions = _member(user_id).guild_permissions
        interaction = MagicMock()
        interaction.client.runtime, interaction.client.guilds = self.runtime, self.guilds
        interaction.guild_id, interaction.guild.owner_id = _GUILD_ID, 1
        interaction.user = user
        kinds = discord.InteractionType
        interaction.type = kinds.modal_submit if form else kinds.component
        interaction.message = None if form else posted(view=card_view("The card"), id=444)
        interaction.channel_id = 333
        interaction.channel = MagicMock(spec=discord.Thread)
        interaction.channel.parent_id = 222
        if private is not None:
            interaction.guild_id = interaction.guild = None
            # A form sent from the card's button still carries the card it came from.
            interaction.message = posted(view=card_view("The card"), id=444)
            interaction.original_response = AsyncMock(return_value=interaction.message)
            interaction.channel_id = private
            interaction.channel = MagicMock(spec=discord.DMChannel)
        interaction.response.is_done = MagicMock(return_value=False)
        for sends in (
            interaction.response.defer,
            interaction.response.send_modal,
            interaction.response.send_message,
            interaction.followup.send,
            interaction.delete_original_response,
            interaction.response.edit_message,
            interaction.edit_original_response,
        ):
            sends.side_effect = AsyncMock()
        card = interaction.client.get_partial_messageable.return_value.get_partial_message
        card.return_value.edit = AsyncMock()
        return interaction

    async def post(
        self, user_id: int, card: Proposed, kind: CredentialRequestKind = "connect"
    ) -> CredentialRequestRow:
        """The row the chat tool saves with the card it posts."""
        async with self.runtime.sessionmaker.begin() as session:
            return await create_credential_request(
                session,
                token=mint_request_token(),
                kind=kind,
                tenant_id=self.tenant_id,
                agent_id=derive_agent_uuid(tenant_id=self.tenant_id, ma_agent_id=_AGENT),
                account_id=self.accounts[user_id],
                target=card.name,
                mcp_server_url=card.url,
                connection_id=card.connection_id,
                shown=card.shown.model_dump(mode="json"),
                own_turn=True,
                requester_platform_user_id=str(user_id),
                channel_id="333",
                platform="discord",
                parent_channel_id="222",
                origin_thread_id="333",
                posted_message_id="444",
                expires_at=datetime.now(UTC) + timedelta(minutes=30),
                idempotency_key=uuid.uuid4(),
                target_ma_agent_id=_AGENT,
                target_name="helper",
                requested_work=_WORK,
            )

    async def card(self, user_id: int) -> CredentialRequestRow:
        person = Person(self.tenant_id, self.accounts[user_id], "discord", str(user_id))
        found = await connect.propose(
            self.deps,
            Actor(person, admin=user_id == ADMIN),
            url=URL,
            name=None,
            here=Here(),
        )
        assert isinstance(found, Proposed), found
        return await self.post(user_id, found)

    async def press(
        self, user_id: int, row: CredentialRequestRow, choice: str | None = None
    ) -> MagicMock:
        """A click, through the button Discord rebuilds from its own id."""
        interaction = self.interaction(user_id, private=_private_channel(row))
        custom_id = build_custom_id(row.token, choice)
        match = CUSTOM_ID_PATTERN.fullmatch(custom_id)
        assert match is not None, custom_id
        button = await CredentialRequestButton.from_custom_id(interaction, MagicMock(), match)
        if await button.interaction_check(interaction):
            await button.callback(interaction)
        return interaction

    async def enter(
        self,
        user_id: int,
        row: CredentialRequestRow,
        key: str = KEY,
        modal: ConnectionKeyModal | None = None,
    ) -> MagicMock:
        """The key form, sent."""
        choice = "me" if row.connection_id is None else None
        modal = modal or ConnectionKeyModal(runtime=self.runtime, request_row=row, choice=choice)
        modal.key_input._value = key  # pyright: ignore[reportPrivateUsage]
        interaction = self.interaction(user_id, form=True, private=_private_channel(row))
        await modal.on_submit(interaction)
        return interaction

    async def connection(self) -> store.ConnectionRow | None:
        async with self.runtime.sessionmaker() as session:
            found = await store.list_connections(session, tenant_id=self.tenant_id)
        return found[0] if found else None

    async def used(self, row: CredentialRequestRow) -> bool:
        async with self.runtime.sessionmaker() as session:
            now = await peek_credential_request(session, token=row.token)
        assert now is not None
        return now.used_at is not None


@pytest.fixture
async def scene(committing_sessionmaker: async_sessionmaker[AsyncSession]) -> Scene:
    sessions, server, state = committing_sessionmaker, ConnectionServer(), FakeMAState()
    async with sessions.begin() as session:
        tenant = await make_tenant(session, platform="discord", workspace_id=str(_GUILD_ID))
        accounts = {
            user: (
                await get_or_create_platform_principal(
                    session, tenant_id=tenant.id, platform="discord", external_id=str(user)
                )
            ).account_id
            for user in (ADMIN, OWNER, MEMBER)
        }
        await set_role(session, accounts[ADMIN], Role.ADMIN)
        await set_dm_enabled(session, tenant_id=tenant.id, enabled=True)
        await agent_owners.set_owner(
            session,
            tenant_id=tenant.id,
            agent_id=derive_agent_uuid(tenant_id=tenant.id, ma_agent_id=_AGENT),
            owner_account_id=accounts[OWNER],
            source="created",
        )
        await set_feature_value(
            session, tenant_id=tenant.id, target=FeatureTarget("workspace"), key="connections",
            value="on", set_by=None, surface="chat",
        )  # fmt: skip
    agent = ma_agent(id=_AGENT, name="helper", tenant_id=tenant.id).model_dump(mode="json")
    agent["metadata"]["daimon_account"] = str(accounts[OWNER])
    state.agents[_AGENT] = agent
    client, fernet = build_fake_anthropic(make_fake_ma_handler(state)), make_fernet()

    def clock() -> datetime:
        return datetime.now(UTC)

    changes = Deps(
        sessions=sessions,
        client=client,
        fernet=fernet,
        identity=McpIdentitySettings(),
        public_url=None,
        clock=clock,
    )
    upstream = UpstreamDeps(
        sessions=sessions,
        fernet=fernet,
        identity=McpIdentitySettings(),
        clock=clock,
        resolve=public_address,
        wire=httpx.MockTransport(server),
    )
    deps = CallDeps(
        upstream=upstream,
        settings=make_settings(),
        tools=ToolsCache(),
        app_root_url=_ROOT,
        changes=changes,
    )
    runtime = DiscordRuntime(
        settings=make_settings(),
        anthropic=client,
        sessionmaker=sessions,
        notebook_rate_limiter=RateLimiter(max_requests=999),
        billing_config=None,
        deployment_default=DeploymentDefault(),
        resolver_cache=new_resolver_cache(),
        turn_deps=replace(
            deps_for(None, None),
            fernet=fernet,
            membership_resolver=CachedMembershipResolver(_membership),
        ),
        connections=deps,
    )
    return Scene(runtime, deps, server, tenant.id, accounts)


def _public_card(interaction: MagicMock) -> str:
    card = interaction.client.get_partial_messageable.return_value.get_partial_message
    return _shown(card.return_value.edit.call_args_list)


def _private(interaction: MagicMock) -> str:
    """What the presser alone reads."""
    sent = [
        *interaction.response.send_message.call_args_list,
        *interaction.followup.send.call_args_list,
    ]
    assert all(call.kwargs["ephemeral"] is True for call in sent)
    if interaction.guild_id is None:
        # In a private chat the pressed message is the card itself: it is never deleted.
        interaction.delete_original_response.assert_not_called()
    return "\n".join([_shown(sent), *_lines(interaction)]).strip()


def _lines(interaction: MagicMock) -> list[str]:
    """The line a private chat's pressed message took, where a server gets a notice."""
    edits = [
        *interaction.response.edit_message.call_args_list,
        *interaction.edit_original_response.call_args_list,
    ]
    return [
        item.content
        for call in edits
        if isinstance(call.kwargs.get("view"), discord.ui.LayoutView)
        for item in call.kwargs["view"].walk_children()
        if isinstance(item, discord.ui.TextDisplay) and item.id == LINE_ID
    ]


@dataclass
class _Chat:
    """The scene as the shared contract sees it: a thread both people read."""

    scene: Scene
    platform = "discord"
    drawn: discord.ui.LayoutView | None = None
    calls: list[str] = field(default_factory=list[str])

    def sent(self) -> str:
        return "".join(self.calls)

    @property
    def deps(self) -> CallDeps:
        return self.scene.deps

    @property
    def server(self) -> ConnectionServer:
        return self.scene.server

    def person(self, who: Who) -> Person:
        user = ADMIN if who == "admin" else MEMBER
        return Person(self.scene.tenant_id, self.scene.accounts[user], "discord", str(user))

    def places(self, who: Who) -> Places:
        return {
            "channel_id": "333", "parent_channel_id": "222", "origin_thread_id": "333",
            "posted_message_id": "444",
        }  # fmt: skip

    def _view(self, row: CredentialRequestRow) -> discord.ui.LayoutView:
        return self.drawn or build_card_view(card_for_request(row, state="requested"))

    async def card(self, row: CredentialRequestRow) -> Card:
        return _drawn(self._view(row))

    async def lapse(self) -> None:
        client = self.scene.interaction(MEMBER).client
        await retire_lapsed_sign_ins(client, self.scene.runtime)
        card = client.get_partial_messageable.return_value.get_partial_message.return_value
        edits = card.edit.call_args_list
        self.drawn = edits[-1].kwargs["view"] if edits else self.drawn

    async def press(
        self, who: Who, row: CredentialRequestRow, label: str, key: str | None = None
    ) -> Told:
        user = ADMIN if who == "admin" else MEMBER
        # The card as posted: an old copy of it on somebody's screen may be pressed too.
        pressed = _button(build_card_view(card_for_request(row, state="requested")), label)
        choice = CUSTOM_ID_PATTERN.fullmatch(str(pressed.custom_id))
        assert choice is not None, pressed.custom_id
        interactions = [await self.scene.press(user, row, choice["choice"])]
        if key is not None and interactions[0].response.send_modal.called:
            modal = interactions[0].response.send_modal.call_args.args[0]
            interactions.append(await self.scene.enter(user, row, key, modal))
        for interaction in interactions:
            self.calls.append(repr(interaction.mock_calls))
            message = interaction.client.get_partial_messageable.return_value
            edits = message.get_partial_message.return_value.edit.call_args_list
            self.drawn = edits[-1].kwargs["view"] if edits else self.drawn
        lines = "\n".join(_private(i) for i in interactions).splitlines()
        link = next((line for line in lines if line.startswith(_ROOT)), None)
        return Told("\n".join(line for line in lines if line != link), link)

    async def ask(self, prompt: ConfirmationPrompt, *presses: tuple[Who, str]) -> Pressed:
        channel, posted = MagicMock(), AsyncMock(return_value=MagicMock(edit=AsyncMock()))
        channel.send = posted
        waiting = asyncio.create_task(discord_confirmation_hook(channel)(prompt))
        while not posted.await_count:
            await asyncio.sleep(0)
        view = posted.await_args.kwargs["view"]
        told, after = list[str](), view
        for who, label in presses:
            click = self.scene.interaction(ADMIN if who == "admin" else MEMBER)
            click.response.edit_message = AsyncMock()
            await _button(view, label).callback(click)
            told.append(_private(click))
            if edited := click.response.edit_message.await_args:
                after = edited.kwargs["view"]
        result = await asyncio.wait_for(waiting, 5)
        return Pressed(_drawn(view), tuple(told), _drawn(after), result)

    async def run_card(self, card: PostedCard, *presses: Press) -> Pressed:
        dm, scene = AsyncMock(), self.scene
        acme = SimpleNamespace(id=_GUILD_ID, name="Acme")
        open_dm, client = AsyncMock(return_value=dm), MagicMock(guilds=[acme])
        assert await card_sender(scene.runtime.sessionmaker, open_dm, client=client)(
            scene.tenant_id, str(MEMBER), card
        )
        open_dm.assert_awaited_once_with(_GUILD_ID, MEMBER)
        view = dm.send.await_args.kwargs["view"]
        told, after = list[str](), view
        for press in presses:
            if callable(press):
                await press()
                continue
            who, label = press
            click = scene.interaction(ADMIN if who == "admin" else MEMBER, private=901)
            click.client.guilds = client.guilds
            click.edit_original_response = AsyncMock()
            pressed = ConnectionCardControl(_button(view, label))
            await pressed.callback(click)
            told.append(_private(click))
            if edited := click.edit_original_response.await_args:
                after = edited.kwargs["view"]
        for drawn in (view, after):
            assert "Server: Acme" in _drawn(drawn).words, "it names its server, also once answered"
        return Pressed(_drawn(view), tuple(told), _drawn(after))


def _member(user_id: int) -> SimpleNamespace:
    allowed = SimpleNamespace(administrator=user_id == ADMIN, manage_guild=False)
    return SimpleNamespace(id=user_id, guild_permissions=allowed)


async def _membership(_tenant: uuid.UUID, _guild: str, user: str) -> Membership:
    return Membership(is_member=True, is_admin=user == str(ADMIN))


def _button(view: discord.ui.LayoutView, label: str) -> discord.ui.Button[Any]:
    [button] = [
        i for i in view.walk_children() if isinstance(i, discord.ui.Button) and i.label == label
    ]
    return button


def _drawn(view: discord.ui.LayoutView) -> Card:
    items = list(view.walk_children())
    return Card(
        "\n".join(i.content for i in items if isinstance(i, discord.ui.TextDisplay)),
        tuple(str(i.label) for i in items if isinstance(i, discord.ui.Button)),
    )


@pytest.mark.parametrize("rule", CONTRACT, ids=lambda rule: rule.__name__)
async def test_the_card_does_what_it_does_in_every_chat(scene: Scene, rule: Any) -> None:
    await rule(_Chat(scene))


@pytest.mark.parametrize("rule", FIRST_USE, ids=lambda rule: rule.__name__)
async def test_a_person_is_asked_once_before_a_shared_connection_is_used(
    scene: Scene, rule: Any
) -> None:
    await rule(_Chat(scene))


@dataclass
class _Private(_Chat):
    """A private chat of each person with the agent, and the bot that goes on there."""

    rooms: PrivateRooms = field(kw_only=True)
    bot: DaimonBot = field(kw_only=True)
    dm: MagicMock = field(kw_only=True)

    @classmethod
    async def of(cls, scene: Scene) -> _Private:
        chat, whos = _Chat(scene), ("admin", "member")
        channels: dict[Who, str] = {"admin": str(900 + ADMIN), "member": str(900 + MEMBER)}
        rooms = await private_rooms(
            scene.runtime.sessionmaker, {who: chat.person(who) for who in whos},
            workspace_id=str(_GUILD_ID), channels=channels, routes=channels,
        )  # fmt: skip
        turns = replace(rooms.turns, fernet=scene.deps.upstream.fernet)
        scene.runtime = replace(scene.runtime, anthropic=turns.anthropic, turn_deps=turns)
        bot, dm = make_bot(scene.runtime), MagicMock(spec=discord.DMChannel)
        bot.membership_resolver = turns.membership_resolver
        bot.runtime, dm.id = scene.runtime, int(channels["member"])
        user, sent = MagicMock(spec=discord.User), MagicMock(spec=discord.Message)
        user.id, sent.id = MEMBER, 555
        dm.send, user.create_dm = AsyncMock(return_value=sent), AsyncMock(return_value=dm)
        bot.fetch_user = AsyncMock(return_value=user)
        await bot.add_cog(DirectMessageCog(bot))
        return cls(scene, rooms=rooms, bot=bot, dm=dm)

    def places(self, who: Who) -> Places:
        return self.rooms.places(who, "444")

    async def poll(self) -> list[str]:
        before = len(self.dm.send.call_args_list)
        await poll_wakes_once(
            self.scene.runtime.sessionmaker, platform="discord",
            open_thread=self.bot._open_wake_thread, now=datetime.now(UTC),  # pyright: ignore[reportPrivateUsage]
        )  # fmt: skip
        while tasks := list(self.bot._bg_tasks):  # pyright: ignore[reportPrivateUsage]
            await asyncio.gather(*tasks)
        sends = self.dm.send.call_args_list[before:]
        said = [text for call in sends if (text := call.kwargs.get("content") or "")]
        return [text.split("\n-# ")[0] for text in said]


@pytest.mark.parametrize("rule", (*CONTRACT, *PRIVATE_CONTRACT), ids=lambda rule: rule.__name__)
async def test_a_private_chat_does_what_a_channel_does_and_goes_on(scene: Scene, rule: Any) -> None:
    await rule(await _Private.of(scene))


async def test_a_private_chat_says_which_server_everyone_is_in(scene: Scene) -> None:
    scene.guilds.append(SimpleNamespace(id=_GUILD_ID, name="Acme"))
    scene.server.wants = "key"
    row = await asked(await _Private.of(scene), "member", room=False)
    pressed = await scene.press(MEMBER, row, "everyone")
    form = pressed.response.send_modal.call_args.args[0]
    notes = [i.content for i in form.walk_children() if isinstance(i, discord.ui.TextDisplay)]
    assert notes == ["-# Everyone in Acme will use this key too."]
    card = _public_card(await scene.enter(MEMBER, row, modal=form)).splitlines()
    assert {"-# Server: Acme", "-# Everyone in Acme can use it."} <= set(card)


async def test_a_requester_who_no_longer_manages_the_connection_is_refused(scene: Scene) -> None:
    async with scene.runtime.sessionmaker.begin() as session:
        conn = await store.create_connection(
            session, tenant_id=scene.tenant_id, key="docs", name="Docs", url=URL, sign_in="key",
            signed_server=None, added_by=scene.accounts[MEMBER],
        )  # fmt: skip
    row = await scene.post(MEMBER, connect.key_card(conn))
    async with scene.runtime.sessionmaker.begin() as session:
        await session.execute(text("UPDATE connections SET added_by = NULL"))
    refused = await scene.enter(MEMBER, row)
    after = await scene.connection()
    assert after is not None and after.key_ciphertext is None
    assert NOT_YOURS in _private(refused) + _public_card(refused)


async def test_a_later_person_signs_in_once(scene: Scene) -> None:
    scene.server.wants = "person"
    async with scene.runtime.sessionmaker.begin() as session:
        conn = await store.create_connection(
            session, tenant_id=scene.tenant_id, key="docs", name="Docs", url=URL,
            sign_in="person", signed_server=None, added_by=scene.accounts[ADMIN],
        )  # fmt: skip
        await store.add_share(
            session, tenant_id=conn.tenant_id, connection_id=conn.id, audience="everyone",
            requested_by=scene.accounts[ADMIN],
        )  # fmt: skip
    person = Person(scene.tenant_id, scene.accounts[MEMBER], "discord", str(MEMBER))
    card = await connect.sign_in_card(scene.deps, Actor(person, admin=False), conn, here=Here())
    assert isinstance(card, Proposed)
    row = await scene.post(MEMBER, card, card.kind)
    pressed = await scene.press(MEMBER, row)
    link = next(line for line in _private(pressed).splitlines() if line.startswith(_ROOT))
    await finish_sign_in(scene.deps, link)
    async with scene.runtime.sessionmaker() as session:
        assert await ready_turns(session) == [(scene.accounts[MEMBER], "333", _WORK)]
