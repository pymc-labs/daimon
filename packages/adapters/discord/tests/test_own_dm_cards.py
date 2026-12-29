"""Daimon's own cards in a person's direct message: who may press them, and what a press does.

Every row is real: the conversation, the card, the membership rule. Only Discord is a fake.
"""

from __future__ import annotations

import uuid
from collections.abc import AsyncIterator, Awaitable, Callable
from dataclasses import dataclass, replace
from datetime import UTC, datetime, timedelta
from typing import Any, cast
from unittest.mock import AsyncMock, MagicMock

import discord
import pytest
from daimon.adapters.discord.bot import DaimonBot
from daimon.adapters.discord.commands.direct_messages import DirectMessageCog
from daimon.adapters.discord.credential_modals import EnvCredentialModal
from daimon.adapters.discord.posted_controls.host_call import HostCallControl
from daimon.adapters.discord.posted_controls.view import build_card_view
from daimon.adapters.discord.runtime import DiscordRuntime
from daimon.adapters.discord.workflow_cards import WorkflowCardControl
from daimon.core.connections.model import Person
from daimon.core.credential_requests import mint_request_token
from daimon.core.discord_card import component_text
from daimon.core.host_calls import card_custom_id, requested_call_card
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.ma_resolver import new_resolver_cache
from daimon.core.membership import CachedMembershipResolver, Membership
from daimon.core.notebooks._rate_limit import RateLimiter
from daimon.core.posted_controls import card_for_request
from daimon.core.scope import DeploymentDefault
from daimon.core.stores import host_call_cards
from daimon.core.stores.accounts import set_role
from daimon.core.stores.agent_files import list_agent_files
from daimon.core.stores.credential_requests import create_credential_request
from daimon.core.stores.direct_messages import (
    DirectMessageRow,
    set_dm_enabled,
    start_conversation,
)
from daimon.core.stores.domain import CredentialRequestRow, Role
from daimon.core.stores.identity import get_or_create_platform_principal
from daimon.core.stores.tenants import get_tenant
from daimon.core.workflows import chat_cards
from daimon.testing.connect_contract import AGENT, PrivateRooms, Who, private_rooms
from daimon.testing.factories import make_tenant
from daimon.testing.workflows import make_settings, make_world
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from .harness import make_bot
from .shared_fakes import posted, press

GUILD, CHANNEL, MESSAGE = 111, 909, 444
ADMIN, MAYA, OTHER = 7, 9, 10
KEY = "a-value-nobody-else-reads"

UNKNOWN = "Daimon could not check that you are in Acme, so nothing was done. Try again in a minute."
LEFT = "You are no longer in Acme, so you can't use this card."
OVER = "This private conversation is over, so nothing was done."


@dataclass
class Dm:
    """Maya's direct message with the bot of a server, whose agent she talks to there."""

    bot: DaimonBot
    rooms: PrivateRooms
    tenant_id: uuid.UUID
    #: What Discord says of each person's membership; someone it does not list has left.
    members: dict[str, Membership]
    #: The edits of pressed messages, as the text they show.
    edits: list[str]

    @property
    def chat(self) -> DirectMessageRow:
        return self.rooms.chats["member"]

    @property
    def sessions(self) -> async_sessionmaker[AsyncSession]:
        return self.bot.runtime.sessionmaker

    def interaction(self, user: int, view: discord.ui.LayoutView) -> Any:
        message = posted(view=view, id=MESSAGE)
        message.channel.id = CHANNEL
        message._state.http = self.bot.http  # pyright: ignore[reportPrivateUsage]
        it = press(message)
        it.user = MagicMock(spec=discord.User, id=user)
        it.client, it.channel_id, it.channel = self.bot, CHANNEL, message.channel
        it.type, it.guild = discord.InteractionType.component, None

        async def deferred(**_: object) -> None:
            it.response.is_done.return_value = True

        async def shown(**sent: Any) -> None:
            self.edits.append("\n".join(component_text(sent["view"].to_components())))

        it.response.defer.side_effect = deferred
        it.response.edit_message.side_effect = shown
        it.edit_original_response.side_effect = shown
        it.original_response = AsyncMock(return_value=message)
        return it


def posted_data() -> dict[str, Any]:
    return {
        "id": str(MESSAGE), "channel_id": str(CHANNEL), "type": 0, "content": "",
        "author": {"id": "1", "username": "daimon", "discriminator": "0", "avatar": None},
        "attachments": [], "embeds": [], "mentions": [], "mention_roles": [],
        "mention_everyone": False, "pinned": False, "tts": False, "components": [],
        "flags": 1 << 15, "timestamp": "2026-12-29T15:00:00+00:00", "edited_timestamp": None,
    }  # fmt: skip


@pytest.fixture
async def dm(committing_sessionmaker: async_sessionmaker[AsyncSession]) -> AsyncIterator[Dm]:
    sessions = committing_sessionmaker
    async with sessions.begin() as session:
        tenant = await make_tenant(session, platform="discord", workspace_id=str(GUILD))
        await set_dm_enabled(session, tenant_id=tenant.id, enabled=True)
        people: dict[Who, Person] = {}
        for who, user in (("admin", ADMIN), ("member", MAYA)):
            principal = await get_or_create_platform_principal(
                session, tenant_id=tenant.id, platform="discord", external_id=str(user)
            )
            people[cast("Who", who)] = Person(tenant.id, principal.account_id, "discord", str(user))
    channels: dict[Who, str] = {"admin": str(CHANNEL + 1), "member": str(CHANNEL)}
    rooms = await private_rooms(
        sessions, people, workspace_id=str(GUILD), channels=channels, routes=channels
    )
    members = {str(user): Membership(is_member=True) for user in (ADMIN, MAYA, OTHER)}

    async def member(_tenant: uuid.UUID, _guild: str, user: str) -> Membership:
        return members.get(user, Membership(is_member=False))

    resolver = CachedMembershipResolver(member)
    turns = replace(rooms.turns, membership_resolver=resolver)
    runtime = DiscordRuntime(
        settings=make_settings(), anthropic=turns.anthropic, sessionmaker=sessions,
        notebook_rate_limiter=RateLimiter(max_requests=999), billing_config=None,
        deployment_default=DeploymentDefault(), resolver_cache=new_resolver_cache(),
        turn_deps=turns,
    )  # fmt: skip
    bot = make_bot(runtime)
    bot.runtime, bot.membership_resolver = runtime, resolver
    guild = MagicMock(spec=discord.Guild, id=GUILD)
    guild.name = "Acme"
    bot._connection._guilds = {GUILD: guild}  # pyright: ignore[reportPrivateUsage]
    await bot.add_cog(DirectMessageCog(bot))
    edits: list[str] = []

    async def edited(_channel: int, _message: int, *, params: Any) -> dict[str, Any]:
        edits.append("\n".join(component_text(params.payload["components"])))
        return posted_data()

    bot.http.edit_message = edited  # type: ignore[method-assign]
    bot.http.get_message = AsyncMock(return_value=posted_data())  # type: ignore[method-assign]
    yield Dm(bot, rooms, tenant.id, members, edits)


async def replaced(dm: Dm) -> None:
    """Maya starts a new conversation in the same direct message."""
    new = dm.chat.model_copy(update={"scope_id": f"dm:{uuid.uuid4()}"})
    async with dm.sessions.begin() as session:
        await start_conversation(session, conversation=new)


# --- the three cards, each pressed as Discord delivers it ---


@dataclass
class Card:
    """One card in Maya's direct message; `press` answers whether what it asks for was done."""

    press: Callable[[int], Awaitable[None]]
    done: Callable[[], Awaitable[bool]]


async def approval(dm: Dm, *, admin: bool = False) -> Card:
    async with dm.sessions.begin() as session:
        made = await host_call_cards.create_card(
            session, tenant_id=dm.tenant_id, origin_id=uuid.uuid4(),
            requester_account_id=dm.chat.account_id, requester_platform_user_id=str(MAYA),
            platform="discord", channel_id=str(CHANNEL), thread_id=dm.chat.scope_id,
            executing_agent_id=derive_agent_uuid(tenant_id=dm.tenant_id, ma_agent_id=AGENT),
            executing_ma_agent_id=AGENT, agent_name="helper", tool_name="delete_allowance",
            args_digest="d1", reference={"args": {"allowance_id": "a1"}, "admin": admin},
            expires_at=datetime.now(UTC) + timedelta(minutes=10),
        )  # fmt: skip
        assert made is not None, "the call is recorded"
        await host_call_cards.mark_posted(session, card_id=made.row.id, message_id=str(MESSAGE))
    view = build_card_view(requested_call_card(made.row))

    async def pressed(user: int) -> None:
        button = discord.ui.Button[discord.ui.LayoutView](
            custom_id=card_custom_id(made.row.id, "approve")
        )
        await HostCallControl(button).callback(dm.interaction(user, view))

    async def done() -> bool:
        async with dm.sessions() as session:
            now = await host_call_cards.get_card(
                session, tenant_id=dm.tenant_id, card_id=made.row.id
            )
        return now is not None and now.status == "approved"

    return Card(pressed, done)


async def key_form(dm: Dm) -> Card:
    agent_id = derive_agent_uuid(tenant_id=dm.tenant_id, ma_agent_id=AGENT)
    async with dm.sessions.begin() as session:
        row: CredentialRequestRow = await create_credential_request(
            session, token=mint_request_token(), kind="env", tenant_id=dm.tenant_id,
            agent_id=agent_id, account_id=dm.chat.account_id, target="TOGGL_TOKEN",
            mcp_server_url=None, requester_platform_user_id=str(MAYA), channel_id=str(CHANNEL),
            platform="discord", parent_channel_id=str(CHANNEL), origin_thread_id=dm.chat.scope_id,
            posted_message_id=str(MESSAGE), expires_at=datetime.now(UTC) + timedelta(minutes=10),
            idempotency_key=uuid.uuid4(), target_ma_agent_id=AGENT, target_name="helper",
            requested_work="log my hours",
        )  # fmt: skip

    async def pressed(user: int) -> None:
        view = build_card_view(card_for_request(row, state="requested"))
        modal = EnvCredentialModal(runtime=dm.bot.runtime, request_row=row)
        modal.value_input._value = KEY  # pyright: ignore[reportPrivateUsage]
        await modal.on_submit(dm.interaction(user, view))

    async def done() -> bool:
        async with dm.sessions() as session:
            files = await list_agent_files(session, tenant_id=dm.tenant_id, agent_id=agent_id)
        return [file.key for file in files] == ["TOGGL_TOKEN"]

    return Card(pressed, done)


CARDS = pytest.mark.parametrize("make", [approval, key_form], ids=lambda make: make.__name__)


@CARDS
async def test_a_card_in_ones_own_dm_does_what_it_asks_when_its_requester_presses(
    dm: Dm, make: Callable[[Dm], Awaitable[Card]]
) -> None:
    card = await make(dm)
    await card.press(MAYA)
    assert await card.done(), dm.edits
    assert not any(KEY in shown for shown in dm.edits), "the value is never shown"


@CARDS
@pytest.mark.parametrize(
    ("member", "said"),
    [(Membership(), UNKNOWN), (Membership(is_member=False), LEFT)],
    ids=["unknown", "left"],
)
async def test_a_card_in_a_dm_does_nothing_unless_its_presser_is_in_its_server_now(
    dm: Dm, make: Callable[[Dm], Awaitable[Card]], member: Membership, said: str
) -> None:
    card = await make(dm)
    dm.members[str(MAYA)] = member
    await card.press(MAYA)
    assert not await card.done(), "nothing is approved or saved"
    assert dm.edits and dm.edits[-1].endswith(said), dm.edits


@CARDS
async def test_a_card_in_a_dm_is_nobody_elses_to_press(
    dm: Dm, make: Callable[[Dm], Awaitable[Card]]
) -> None:
    card = await make(dm)
    await card.press(OTHER)
    assert not await card.done(), "another member's press does nothing"
    await card.press(MAYA)
    assert await card.done(), "and does not use the card up"


@CARDS
async def test_a_card_of_a_replaced_conversation_says_so_and_does_nothing(
    dm: Dm, make: Callable[[Dm], Awaitable[Card]]
) -> None:
    card = await make(dm)
    await replaced(dm)
    await card.press(MAYA)
    assert not await card.done(), "nothing is approved or saved"
    assert OVER in dm.edits[-1] and "Ask Daimon again." in dm.edits[-1], dm.edits
    assert "Approved" not in dm.edits[-1], dm.edits


@pytest.mark.parametrize("admin", [False, True])
async def test_an_approval_that_needs_an_admin_reads_it_from_the_server_now(
    dm: Dm, admin: bool
) -> None:
    card = await approval(dm, admin=True)
    dm.members[str(MAYA)] = Membership(is_member=True, is_admin=admin)
    await card.press(MAYA)
    assert await card.done() is admin, dm.edits


async def test_an_answered_approval_in_a_dm_names_its_server(dm: Dm) -> None:
    card = await approval(dm)
    await card.press(MAYA)
    assert "Server: Acme" in dm.edits[-1], dm.edits


# --- workflow cards: they belong to a workflow, not to a conversation ---


@pytest.mark.parametrize(
    ("member", "said"),
    [
        (Membership(is_member=True), None),
        (Membership(), UNKNOWN),
        (Membership(is_member=False), LEFT),
    ],
    ids=["member", "unknown", "left"],
)
@pytest.mark.parametrize("action", ["pause", "run"])
async def test_a_workflow_card_in_a_dm_acts_only_for_someone_in_its_server_now(
    dm: Dm, member: Membership, said: str | None, action: str
) -> None:
    async with dm.sessions() as session:
        tenant = await get_tenant(session, dm.tenant_id)
        await set_role(session, dm.chat.account_id, Role.ADMIN)
        world = await make_world(session, {"f": {"kind": "finish"}}, "f", tenant=tenant)
    dm.members[str(MAYA)] = member
    view = build_card_view(chat_cards.notice("The workflow"))
    it = dm.interaction(MAYA, view)
    sent: list[str] = []

    async def send(**kwargs: Any) -> Any:
        sent.append("\n".join(component_text(kwargs["view"].to_components())))
        return MagicMock(id=555, channel=it.channel)

    it.channel.send = send
    button = discord.ui.Button[discord.ui.LayoutView](custom_id=f"wfc:{world.workflow_id}:{action}")
    await WorkflowCardControl(button).callback(it)
    if said is not None:
        assert dm.edits[-1].endswith(said) and not sent, (dm.edits, sent)
    elif action == "run":
        assert sent and "Server: Acme" in sent[0], (dm.edits, sent)
    else:
        assert "Server: Acme" in dm.edits[-1] and "Paused" in dm.edits[-1], dm.edits
