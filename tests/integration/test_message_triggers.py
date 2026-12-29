"""A Discord message starts a workflow that spends nothing: the bot's listener records it,
the scheduler's loops run it, the bot's poller reacts to the message."""

from __future__ import annotations

from collections.abc import Sequence
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock, MagicMock

import discord
import pytest
from daimon.adapters.discord.message_triggers import MessageTriggerCog
from daimon.adapters.discord.workflow_delivery import make_discord_workflow_poster
from daimon.adapters.scheduler.workflows import WorkflowEngine, run_once
from daimon.core.access_policy import ChannelRule, TenantAccessPolicy
from daimon.core.audience_facts import RoomFacts
from daimon.core.away import AwayKind
from daimon.core.delivery import JobPoster, poll_once
from daimon.core.membership import CachedMembershipResolver, Membership
from daimon.core.stores import (
    accounts,
    away,
    tenant_ledger,
    tenants,
    workflow_runs,
    workflow_triggers,
)
from daimon.core.stores.access_policy import set_access_policy
from daimon.core.stores.audience_facts import StoredRoom, publish_facts
from daimon.core.stores.workflow_run_events import list_events
from daimon.testing.factories import make_ledger_entry, make_platform_principal
from daimon.testing.workflows import World, make_world
from sqlalchemy.ext.asyncio import AsyncSession

GUILD, ROOM, OUTSIDE, UNKNOWN, VOICE, THREAD = 4000, 5001, 5002, 5003, 5004, 5005
AUTHOR, ALICE, BOB, PRESENT, SOME_BOT, PUBLISHER = 11, 21, 22, 23, 24, 31
QA_DRIVER, BOT_SELF = 600, 900
BEACH, TURTLE = "🏖️", "🐢"

TAGGED: dict[str, Any] = {
    "id": "tagged",
    "kind": "message",
    "match": "message.mentions.exists(p, p.away != null)",
    "inputs": {"away": "${{ message.mentions.exists(p, p.away == 'away') }}"},
}
REACT: dict[str, Any] = {
    "react": {
        "kind": "finish",
        "deliver": {"to": "origin", "react": "${{ inputs.away ? '🏖️' : '🐢' }}"},
    }
}
CAN = discord.Permissions(view_channel=True, read_message_history=True, add_reactions=True)


class Server:
    """A fake Discord server whose members may do `CAN` in every channel but `hidden`."""

    def __init__(self) -> None:
        self.reactions: list[tuple[int, str]] = []
        self.hidden: set[int] = set()
        self.refuses: discord.HTTPException | None = None
        #: Who the bot's cache holds, who is in the server, who is in the private thread.
        self.cached, self.members, self.joined = {PUBLISHER}, {PUBLISHER}, set[int]()
        #: What Discord answers a member lookup with instead (a 5xx).
        self.lookup_fails: discord.HTTPException | None = None
        self.guild = MagicMock(spec=discord.Guild)
        self.guild.id = GUILD
        self.guild.get_member = self._cached
        self.guild.fetch_member = self._fetch_member
        text, voice = discord.TextChannel, discord.VoiceChannel
        kinds = {ROOM: text, OUTSIDE: text, UNKNOWN: text, VOICE: voice}
        self.channels: dict[int, Any] = {i: self._channel(i, kind) for i, kind in kinds.items()}
        thread = self._channel(THREAD, discord.Thread)
        thread.parent, thread.parent_id = self.channels[ROOM], ROOM
        thread.type = discord.ChannelType.public_thread
        thread.is_private.return_value = False
        thread.fetch_member = self._fetch_joined
        self.channels[THREAD] = thread

    def _cached(self, who: int) -> Any:
        return SimpleNamespace(id=who) if who in self.cached else None

    async def _fetch_member(self, who: int) -> Any:
        return await self._lookup(who, self.members)

    async def _fetch_joined(self, who: int) -> Any:
        return await self._lookup(who, self.joined)

    async def _lookup(self, who: int, among: set[int]) -> Any:
        if self.lookup_fails is not None:
            raise self.lookup_fails
        if who not in among:
            raise discord.NotFound(MagicMock(status=404), {"code": 10007, "message": "Unknown"})
        return SimpleNamespace(id=who)

    def _channel(self, channel_id: int, kind: type) -> Any:
        channel = MagicMock(spec=kind)
        channel.id, channel.guild, channel.category_id = channel_id, self.guild, None

        def permissions(who: Any) -> discord.Permissions:
            hidden = channel_id in self.hidden and who is not self.guild.me
            return discord.Permissions.none() if hidden else CAN

        def message(message_id: int) -> Any:
            async def react(emoji: str) -> None:
                if self.refuses is not None:
                    raise self.refuses
                self.reactions.append((message_id, emoji))

            return SimpleNamespace(id=message_id, jump_url="https://chat/m", add_reaction=react)

        channel.permissions_for, channel.jump_url = permissions, "https://chat/c"
        channel.get_partial_message = message
        return channel

    async def fetch(self, channel_id: int) -> Any:
        return self.channels[channel_id]

    def message(self, *tags: int, channel: int = ROOM, author: int = AUTHOR, **kw: Any) -> Any:
        fields = {
            "id": 7001,
            "author": SimpleNamespace(id=author, bot=author in (SOME_BOT, QA_DRIVER)),
            "mentions": [SimpleNamespace(id=t, bot=t == SOME_BOT) for t in tags],
            "guild": self.guild,
            "channel": self.channels[channel],
            "content": "hello there",
            "attachments": [],
            "jump_url": "https://chat/m",
            "webhook_id": None,
            "type": discord.MessageType.default,
        }
        return SimpleNamespace(**fields | kw)


async def _world(db: AsyncSession, trigger: dict[str, Any] = TAGGED) -> World:
    """The away workflow live in a workspace whose balance is spent; ALICE is away and BOB
    limited, and so are the author and a bot."""
    takes = {k: {"type": "boolean"} for k in trigger["inputs"]}
    fields = {"triggers": [trigger], "inputs": {"type": "object", "properties": takes}}
    world = await make_world(db, REACT, "react", workspace_id=str(GUILD), spec_fields=fields)
    now = datetime.now(UTC)
    async with world.sm.begin() as s:
        tenant = await tenants.get_tenant(s, world.tenant_id)
        owner = await accounts.get_account(s, world.owner)
        assert tenant is not None and owner is not None, "the world has both"
        await make_platform_principal(
            s, platform="discord", external_id=str(PUBLISHER), tenant=tenant, account=owner
        )
        await tenants.set_funding_mode(s, tenant_id=tenant.id, funding_mode="prepaid")
        await make_ledger_entry(s, tenant=tenant, delta_usd=Decimal(-1), reason="usage")
        internal = StoredRoom(RoomFacts(contained=False, narrow=False))
        outsiders = StoredRoom(RoomFacts(contained=True, narrow=False))
        await publish_facts(
            s,
            tenant_id=tenant.id,
            rooms={str(ROOM): internal, str(VOICE): internal, str(OUTSIDE): outsiders},
            now=now,
            fresh_until=now + timedelta(hours=1),
        )
        kinds = {ALICE: AwayKind.AWAY, BOB: AwayKind.LIMITED}
        for who, kind in (kinds | dict.fromkeys((AUTHOR, SOME_BOT), AwayKind.AWAY)).items():
            await away.set_own(
                s,
                tenant_id=tenant.id,
                platform="discord",
                platform_user_id=str(who),
                kind=kind,
                starts_at=now - timedelta(days=1),
                ends_at=now + timedelta(days=1),
                now=now,
            )
    return world


async def _said(world: World, server: Server, *messages: Any) -> None:
    """The messages through the bot's listener, then the scheduler's loops and the poller."""
    settings = world.settings
    assert settings.discord is not None, "a Discord deployment"
    drivers = settings.discord.model_copy(
        update={"qa_bot_user_ids": (str(QA_DRIVER), str(BOT_SELF))}
    )
    bot = SimpleNamespace(
        runtime=SimpleNamespace(
            sessionmaker=world.sm, settings=settings.model_copy(update={"discord": drivers})
        ),
        user=SimpleNamespace(id=BOT_SELF),
    )
    cog = MessageTriggerCog(bot)  # type: ignore[arg-type]
    for message in messages:
        await cog.on_message(message)
    await run_once(WorkflowEngine(world.sm, settings, {}))

    async def member(*_: object) -> Membership:
        return Membership(is_member=True)

    poster = make_discord_workflow_poster(
        world.sm,
        settings=settings,
        links=AsyncMock(return_value=None),
        fetch_channel=server.fetch,
        open_dm=AsyncMock(side_effect=AssertionError("nobody is sent a message")),
        membership_resolver=CachedMembershipResolver(member),
        output_client=MagicMock(),
        client=MagicMock(),
    )
    await poll_once(world.sm, platform="discord", post=JobPoster(AsyncMock(), poster))


async def _recorded(world: World) -> Sequence[workflow_triggers.EventRow]:
    async with world.sm() as s:
        [trigger] = await workflow_triggers.list_triggers(s, workflow_id=world.workflow_id)
        return await workflow_triggers.list_events(s, trigger_id=trigger.id, limit=9)


async def _only_run(world: World) -> workflow_runs.RunRow:
    [run_id] = [e.run_id for e in await _recorded(world) if e.run_id is not None]
    return await world.get(run_id)


SERVER = Server()


@pytest.mark.parametrize(
    ("message", "emoji"),
    [
        (SERVER.message(ALICE, PRESENT), BEACH),
        (SERVER.message(BOB), TURTLE),
        (SERVER.message(BOB, ALICE), BEACH),
        (SERVER.message(ALICE, author=QA_DRIVER), BEACH),
        (SERVER.message(ALICE, channel=THREAD), BEACH),
        (SERVER.message(ALICE, channel=VOICE), BEACH),
        (SERVER.message(PRESENT), None),
        (SERVER.message(), None),
        (SERVER.message(AUTHOR), None),
        (SERVER.message(SOME_BOT), None),
        (SERVER.message(ALICE, author=SOME_BOT), None),
        (SERVER.message(ALICE, webhook_id=77), None),
        (SERVER.message(ALICE, type=discord.MessageType.pins_add), None),
        (SERVER.message(ALICE, guild=None), None),
        (SERVER.message(ALICE, channel=OUTSIDE), None),
        (SERVER.message(ALICE, channel=UNKNOWN), None),
    ],
    ids=[
        "away",
        "limited",
        "both",
        "qa driver",
        "thread",
        "voice chat",
        "present",
        "nobody",
        "self",
        "tagged bot",
        "bot author",
        "webhook",
        "system line",
        "direct message",
        "room with outsiders",
        "unknown room",
    ],
)
async def test_a_message_tagging_someone_away_gets_one_reaction_and_costs_nothing(
    db_session: AsyncSession, message: Any, emoji: str | None
) -> None:
    world = await _world(db_session)
    SERVER.reactions.clear()
    await _said(world, SERVER, message, message)  # Discord delivers it twice
    if emoji is None:
        assert not SERVER.reactions and not await _recorded(world), "it leaves no trace"
        return
    assert SERVER.reactions == [(message.id, emoji)]
    run = await _only_run(world)
    assert (run.status, run.cost_usd) == ("succeeded", 0), run
    async with world.sm() as s:
        assert await tenant_ledger.get_balance(s, tenant_id=world.tenant_id) == -1, "unspent"


async def test_a_burst_all_reacts_until_the_minutes_share_is_used(
    db_session: AsyncSession,
) -> None:
    """More at once than the trigger's daily cap would let a workflow that spends start."""
    world, server = await _world(db_session), Server()
    world.settings = world.settings.model_copy(
        update={"workflows": world.settings.workflows.model_copy(update={"webhook_per_minute": 7})}
    )
    await _said(world, server, *(server.message(ALICE, id=n) for n in range(1, 10)))
    assert server.reactions == [(n, BEACH) for n in range(1, 8)]


async def test_a_message_the_publisher_cannot_read_starts_nothing(
    db_session: AsyncSession,
) -> None:
    world, server = await _world(db_session), Server()
    private = server.channels[THREAD]
    private.is_private.return_value, private.members = True, []
    await _said(world, server, server.message(ALICE, channel=THREAD))
    private.is_private.return_value, server.hidden = False, {ROOM}
    await _said(world, server, server.message(ALICE), server.message(ALICE, channel=THREAD))
    assert not server.reactions and not await _recorded(world)


async def test_a_publisher_the_cache_does_not_hold_is_fetched(db_session: AsyncSession) -> None:
    """The bot loads its members after it starts, so the cache is empty for a while."""
    world, server = await _world(db_session), Server()
    server.cached = set()
    message = server.message(ALICE)
    await _said(world, server, message)
    assert server.reactions == [(message.id, BEACH)]


@pytest.mark.parametrize("failure", [None, discord.HTTPException(MagicMock(status=500), "down")])
async def test_a_publisher_who_left_or_cannot_be_looked_up_starts_nothing(
    db_session: AsyncSession, failure: discord.HTTPException | None
) -> None:
    world, server = await _world(db_session), Server()
    server.cached, server.members, server.lookup_fails = set(), set(), failure
    await _said(world, server, server.message(ALICE))
    assert not server.reactions and not await _recorded(world)


async def test_a_private_thread_the_publisher_joined_reacts_though_the_cache_lacks_them(
    db_session: AsyncSession,
) -> None:
    world, server = await _world(db_session), Server()
    private = server.channels[THREAD]
    private.is_private.return_value, private.members = True, []
    server.joined = {PUBLISHER}
    message = server.message(ALICE, channel=THREAD)
    await _said(world, server, message)
    assert server.reactions == [(message.id, BEACH)]


async def test_a_channel_kept_to_its_own_agents_gives_the_trigger_no_words(
    db_session: AsyncSession,
) -> None:
    trigger = TAGGED | {
        "match": "message.text == '' && size(message.files) == 0 && size(message.mentions) == 1"
    }
    world, server = await _world(db_session, trigger), Server()
    file = SimpleNamespace(filename="plan.pdf")
    message = server.message(ALICE, attachments=[file])
    await _said(world, server, message)
    assert not await _recorded(world), "elsewhere the match sees the text"
    async with world.sm.begin() as s:
        rules = {str(ROOM): ChannelRule(readers="own", writers="own")}
        await set_access_policy(
            s, tenant_id=world.tenant_id, policy=TenantAccessPolicy(channel_rules=rules)
        )
    await _said(world, server, message)
    assert server.reactions == [(message.id, BEACH)]


async def test_a_reaction_that_fails_is_recorded_and_tells_nobody(
    db_session: AsyncSession,
) -> None:
    world, server = await _world(db_session), Server()
    server.refuses = discord.Forbidden(MagicMock(status=403), {"code": 50013, "message": "no"})
    await _said(world, server, server.message(ALICE))
    run = await _only_run(world)
    assert run.status == "succeeded", run
    assert await world.delivery_notes() == ["bot_missing_permissions"]
    assert await world.delivery_notes("notice") == [], "nobody is told"
    async with world.sm() as s:
        said = [e.type for e in await list_events(s, run.id)]
    assert "delivery.skipped" in said, said
