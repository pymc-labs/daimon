"""The one card that connects a server, on Discord: each press goes to the core as the person who
pressed, and what comes back is drawn. A key or a sign-in link reaches nobody else."""

from __future__ import annotations

import uuid
from dataclasses import dataclass, replace
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from typing import Any, cast
from unittest.mock import AsyncMock, MagicMock

import discord
import httpx
import pytest
import structlog
from daimon.adapters.discord.connection_cards import ConnectionCardControl, follower
from daimon.adapters.discord.connection_forms import ConnectionKeyModal, press_connection_card
from daimon.adapters.discord.runtime import DiscordRuntime
from daimon.core.config import McpIdentitySettings
from daimon.core.connections import agents, connect
from daimon.core.connections.calls import CallDeps
from daimon.core.connections.connect import Proposed
from daimon.core.connections.model import NOT_YOURS, Actor, Deps, Person
from daimon.core.connections.upstream import UpstreamDeps
from daimon.core.connector_relay import ToolsCache
from daimon.core.credential_requests import CredentialRequestKind, mint_request_token
from daimon.core.github_credentials import decrypt_token
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.ma_resolver import new_resolver_cache
from daimon.core.notebooks._rate_limit import RateLimiter
from daimon.core.posted_controls import PostedCard
from daimon.core.scope import DeploymentDefault
from daimon.core.stores import agent_owners
from daimon.core.stores import connection_requests as queue
from daimon.core.stores import connections as store
from daimon.core.stores.accounts import set_role
from daimon.core.stores.credential_requests import (
    create_credential_request,
    peek_credential_request,
)
from daimon.core.stores.direct_messages import set_dm_enabled
from daimon.core.stores.domain import CredentialRequestRow, FeatureTarget, Role
from daimon.core.stores.feature_values import set_feature_value
from daimon.core.stores.identity import get_or_create_platform_principal
from daimon.testing.connection_server import (
    KEY,
    URL,
    ConnectionServer,
    Wants,
    finish_sign_in,
    public_address,
    ready_turns,
)
from daimon.testing.crypto import make_fernet
from daimon.testing.factories import make_tenant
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

_GUILD_ID = 111
_AGENT = "agent_01Helper"
_ROOT = "https://daimon.example.com"
_WORK = "file this bug"
ADMIN, OWNER, MEMBER = 7, 8, 9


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

    def interaction(self, user_id: int, *, form: bool = False) -> MagicMock:
        user = MagicMock(spec=discord.Member)
        user.id = user_id
        user.guild_permissions = SimpleNamespace(administrator=user_id == ADMIN, manage_guild=False)
        interaction = MagicMock()
        interaction.guild_id, interaction.guild.owner_id = _GUILD_ID, 1
        interaction.user = user
        kinds = discord.InteractionType
        interaction.type = kinds.modal_submit if form else kinds.component
        interaction.message = None if form else SimpleNamespace(id=444)
        interaction.channel_id = 333
        interaction.channel = MagicMock(spec=discord.Thread)
        interaction.channel.parent_id = 222
        for sends in (
            interaction.response.defer,
            interaction.response.send_modal,
            interaction.followup.send,
            interaction.delete_original_response,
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
            await self.runtime.anthropic.beta.agents.retrieve(_AGENT),
            url=URL,
            name=None,
            conversation=None,
        )
        assert isinstance(found, Proposed), found
        return await self.post(user_id, found)

    async def press(self, user_id: int, row: CredentialRequestRow) -> MagicMock:
        interaction = self.interaction(user_id)
        await press_connection_card(interaction, runtime=self.runtime, row=row)
        return interaction

    async def enter(self, user_id: int, row: CredentialRequestRow, key: str = KEY) -> MagicMock:
        """The key form, sent."""
        modal = ConnectionKeyModal(runtime=self.runtime, request_row=row)
        modal.key_input._value = key  # pyright: ignore[reportPrivateUsage]
        interaction = self.interaction(user_id, form=True)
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

    async def goes_on(self) -> list[tuple[uuid.UUID, str | None, str | None]]:
        async with self.runtime.sessionmaker() as session:
            return await ready_turns(session)

    async def admin_cards(self) -> tuple[list[tuple[str, PostedCard]], AsyncMock]:
        """One round of the cards to admins: those sent by private message, and the thread the
        card was asked in."""
        sent: list[tuple[str, PostedCard]] = []
        thread = MagicMock(spec=discord.Thread)
        thread.send = AsyncMock()

        async def send(_tenant: uuid.UUID, user: str, card: PostedCard) -> object:
            sent.append((user, card))
            return object()

        async def channel(channel_id: int) -> object:
            assert channel_id == 333
            return thread

        async def nothing(*_: object) -> None:
            return None

        async def no_round() -> int:
            return 0

        await follower(
            self.runtime, send=send, channel_by_id=channel, links=nothing, workflow_round=no_round
        )()
        return sent, thread.send

    async def approve(self, request_id: uuid.UUID) -> None:
        """The admin's press on the card about this request."""
        member = self.interaction(ADMIN).user
        guild = SimpleNamespace(owner_id=1, get_member={ADMIN: member}.get)
        interaction = MagicMock()
        interaction.client = SimpleNamespace(
            runtime=self.runtime, _channel_by_id=AsyncMock(), get_guild={_GUILD_ID: guild}.get
        )
        interaction.user = member
        interaction.response.defer = AsyncMock()
        interaction.edit_original_response = AsyncMock()
        button = discord.ui.Button[discord.ui.LayoutView](custom_id=f"cnr:{request_id}:approve")
        await ConnectionCardControl(button).callback(cast("Any", interaction))


@pytest.fixture
async def scene(db_session_factory: async_sessionmaker[AsyncSession]) -> Scene:
    sessions, server, state = db_session_factory, ConnectionServer(), FakeMAState()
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
        turn_deps=replace(deps_for(None, None), fernet=fernet),
        connections=deps,
    )
    return Scene(runtime, deps, server, tenant.id, accounts)


def _public_card(interaction: MagicMock) -> str:
    card = interaction.client.get_partial_messageable.return_value.get_partial_message
    return _shown(card.return_value.edit.call_args_list)


def _private(interaction: MagicMock) -> str:
    """What the presser alone reads."""
    sent = interaction.followup.send.call_args_list
    assert all(call.kwargs["ephemeral"] is True for call in sent)
    return _shown(sent)


@pytest.mark.parametrize("wants", ["none", "key", "person"])
@pytest.mark.parametrize("who", [ADMIN, OWNER, MEMBER])
async def test_one_card_ends_in_the_agent_going_on(scene: Scene, who: int, wants: Wants) -> None:
    """Each row of who asks and what the server wants, from the card to the work that waited."""
    scene.server.wants = wants
    row = await scene.card(who)
    pressed = await scene.press(who, row)
    if wants == "key":
        assert isinstance(pressed.response.send_modal.call_args.args[0], ConnectionKeyModal)
        pressed = await scene.enter(who, row)
    elif wants == "person":
        link = next(line for line in _private(pressed).splitlines() if line.startswith(_ROOT))
        assert link not in _public_card(pressed), "the card everyone sees never holds the link"
        assert (await finish_sign_in(scene.deps, link)).kind == "done"
    if wants != "person":
        assert _private(pressed) == "" and _public_card(pressed), "the card itself says it"

    words = [(scene.accounts[who], "333", _WORK)]
    assert await scene.goes_on() == ([] if who == MEMBER else words)
    async with scene.runtime.sessionmaker() as session:
        waits = await queue.list_open(session, tenant_id=scene.tenant_id)
    sent, thread = await scene.admin_cards()
    if who == ADMIN:
        assert sent == [], "an admin who connected it is asked under their own card"
        assert thread.await_count == len(waits) == (0 if wants == "none" else 1)
    else:
        assert [user for user, _ in sent] == [str(ADMIN)] and not thread.await_count
    for request in waits:
        await scene.approve(request.id)
    assert await scene.goes_on() == words, "once, as the asker, in their thread"
    async with scene.runtime.sessionmaker() as session:
        assert await queue.list_open(session, tenant_id=scene.tenant_id) == []


async def test_a_key_is_stored_for_the_connection_and_shown_nowhere(scene: Scene) -> None:
    scene.server.wants = "key"
    row = await scene.card(OWNER)
    with structlog.testing.capture_logs() as logs:
        wrong = await scene.enter(OWNER, row, "sk-wrong-and-secret")
        right = await scene.enter(OWNER, row)
    conn, fernet = await scene.connection(), scene.deps.upstream.fernet
    assert conn is not None and conn.key_ciphertext is not None and fernet is not None
    assert decrypt_token(fernet, conn.key_ciphertext) == KEY and await scene.used(row)
    assert _private(wrong) and not _public_card(wrong), "a refused key is typed again"
    for said in (wrong, right):
        everything = repr(logs) + _private(said) + _public_card(said) + repr(said.mock_calls)
        assert KEY not in everything and "sk-wrong-and-secret" not in everything


async def test_someone_elses_press_changes_nothing(scene: Scene) -> None:
    scene.server.wants = "key"
    row = await scene.card(OWNER)
    other = await scene.enter(MEMBER, row)
    assert _private(other) and KEY not in _private(other) and not _public_card(other)
    assert await scene.connection() is None and not await scene.used(row), "the card still works"


async def test_a_requester_who_no_longer_manages_the_connection_is_refused(scene: Scene) -> None:
    async with scene.runtime.sessionmaker.begin() as session:
        conn = await store.create_connection(
            session, tenant_id=scene.tenant_id, key="docs", name="Docs", url=URL, sign_in="key",
            signed_server=None, added_by=scene.accounts[MEMBER],
        )  # fmt: skip
    row = await scene.post(MEMBER, Proposed(conn.name, conn.url, conn.id, connect.key_card(conn)))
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
        await agents.add_to_agent(session, conn, _AGENT, by=None)
    person = Person(scene.tenant_id, scene.accounts[MEMBER], "discord", str(MEMBER))
    shown = await connect.sign_in_card(scene.deps, Actor(person, admin=False), conn, _AGENT)
    assert isinstance(shown, connect.Shown)
    row = await scene.post(
        MEMBER, Proposed(conn.name, conn.url, conn.id, shown), "connection_sign_in"
    )
    pressed = await scene.press(MEMBER, row)
    link = next(line for line in _private(pressed).splitlines() if line.startswith(_ROOT))
    await finish_sign_in(scene.deps, link)
    assert await scene.goes_on() == [(scene.accounts[MEMBER], "333", _WORK)]
    assert (await scene.admin_cards())[0] == []
