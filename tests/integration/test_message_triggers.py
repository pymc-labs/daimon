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
    workflows,
)
from daimon.core.stores.audience_facts import StoredRoom, publish_facts
from daimon.core.stores.workflow_run_events import list_events
from daimon.testing.access_policy import seed_access_policy
from daimon.testing.eventually import eventually
from daimon.testing.factories import make_ledger_entry, make_platform_principal
from daimon.testing.workflows import World, make_world
from discord.ext import commands
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession
from structlog.testing import capture_logs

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
    """A fake Discord server whose members may do `can` in every channel but `hidden`."""

    def __init__(self) -> None:
        self.reactions: list[tuple[int, str]] = []
        self.hidden, self.can = set[int](), CAN
        self.refuses: discord.HTTPException | None = None
        #: Who the bot's cache holds, who is in the server, who is in the private thread.
        self.cached, self.members, self.joined = {PUBLISHER}, {PUBLISHER}, set[int]()
        #: What Discord answers a member lookup with instead (a 5xx), and how many it got.
        self.lookup_fails: discord.HTTPException | None = None
        self.lookups = 0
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
        self.lookups += 1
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
            return discord.Permissions.none() if hidden else self.can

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


async def _world(
    db: AsyncSession, trigger: dict[str, Any] = TAGGED, *others: dict[str, Any]
) -> World:
    """The away workflow live in a workspace whose balance is spent; ALICE is away and BOB
    limited, and so are the author and a bot."""
    takes = {k: {"type": "boolean"} for k in trigger["inputs"]}
    fields = {"triggers": [trigger, *others], "inputs": {"type": "object", "properties": takes}}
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


def _runtime(world: World) -> Any:
    settings = world.settings
    assert settings.discord is not None, "a Discord deployment"
    drivers = settings.discord.model_copy(
        update={"qa_bot_user_ids": (str(QA_DRIVER), str(BOT_SELF))}
    )
    return SimpleNamespace(
        sessionmaker=world.sm, settings=settings.model_copy(update={"discord": drivers})
    )


async def _said(world: World, server: Server, *messages: Any) -> None:
    """The messages through the bot's listener, then the scheduler's loops and the poller."""
    settings = world.settings
    bot = SimpleNamespace(runtime=_runtime(world), user=SimpleNamespace(id=BOT_SELF))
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


async def _trigger(world: World, kind: str = "message") -> workflow_triggers.TriggerRow:
    async with world.sm() as s:
        triggers = await workflow_triggers.list_triggers(s, workflow_id=world.workflow_id)
    [found] = [t for t in triggers if t.kind == kind]
    return found


async def _recorded(world: World) -> Sequence[workflow_triggers.EventRow]:
    trigger = await _trigger(world)
    async with world.sm() as s:
        return await workflow_triggers.list_events(s, trigger_id=trigger.id, limit=100)


async def _only_run(world: World) -> workflow_runs.RunRow:
    [run_id] = [e.run_id for e in await _recorded(world) if e.run_id is not None]
    return await world.get(run_id)


async def test_a_message_that_started_a_workflow_is_still_the_chats(
    db_session: AsyncSession,
) -> None:
    world, server = await _world(db_session), Server()
    said = server.message(ALICE)
    await _said(world, server, said)
    assert [event.delivery_id for event in await _recorded(world)] == [f"discord:{said.id}"]
    async with world.sm() as s:
        assert not await workflow_triggers.chat_message_taken(
            s,
            tenant_id=world.tenant_id,
            platform="discord",
            channel_id=str(ROOM),
            message_id=str(said.id),
        )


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
    assert run.run_as_account_id == world.owner, "it runs as the person who published it"
    async with world.sm() as s:
        assert await tenant_ledger.get_balance(s, tenant_id=world.tenant_id) == -1, "unspent"


async def test_a_burst_reacts_to_sixty_a_minute_and_counts_the_rest(
    db_session: AsyncSession,
) -> None:
    """More at once than the trigger's daily limit would let a workflow that spends start: the
    trigger has already spent more today than that limit."""
    world, server = await _world(db_session, TAGGED | {"spend_cap_usd": 1}), Server()
    earlier = await world.run(trigger_kind="message", trigger_key="tagged", inputs={"away": True})
    async with world.sm.begin() as s:
        await workflow_runs.add_cost(s, run_id=earlier.id, step_id=None, cost_usd=Decimal(5))
        await workflow_runs.update_run(s, earlier.id, ended_at=datetime.now(UTC))
    await _said(world, server, *(server.message(ALICE, id=n) for n in range(1, 63)))
    events = await _recorded(world)
    taken = [e for e in events if e.status != "rejected"]
    # One row a clock minute, which the burst may cross.
    dropped = sum((e.payload or {})["dropped"] for e in events if e.reason == "rate_limited")
    assert (len(taken), dropped) == (60, 2), "the other two are counted"
    assert len([e for e in taken if e.run_id is not None]) > 20, "the daily limit stops none"


async def test_a_workspaces_messages_and_webhooks_share_one_limit(
    db_session: AsyncSession,
) -> None:
    webhook = {"id": "hook", "kind": "webhook", "verify": "bearer"}
    world, server = await _world(db_session, TAGGED, webhook), Server()
    limits = world.settings.workflows
    assert limits.webhook_tenant_per_minute == 600, "the documented limit"
    limits = limits.model_copy(update={"webhook_tenant_per_minute": 2})
    world.settings = world.settings.model_copy(update={"workflows": limits})
    hook, now = await _trigger(world, "webhook"), datetime.now(UTC)
    async with world.sm.begin() as s:
        await workflow_triggers.record_event(s, trigger=hook, status="skipped", received_at=now)
    await _said(world, server, server.message(ALICE, id=1), server.message(ALICE, id=2))
    assert server.reactions == [(1, BEACH)], "the webhook call took the other place"


async def test_a_match_too_costly_for_the_bot_starts_nothing(db_session: AsyncSession) -> None:
    """It runs in the bot, which answers nobody meanwhile. This one compares every two people."""
    pairs = "message.mentions.all(a, message.mentions.exists(b, a.id == b.id))"
    world, server = await _world(db_session, TAGGED | {"match": pairs}), Server()
    await _said(world, server, server.message(ALICE, BOB, id=1))
    await _said(world, server, server.message(ALICE, *range(100, 144), id=2))
    assert server.reactions == [(1, BEACH)]


@pytest.mark.parametrize(
    ("source", "reason", "why"),
    [
        ("message.mentions[5].away == 'away'", "mapping", "`message.mentions[5].away"),
        ("message.text", "invalid_inputs", "Input away must be a boolean"),
    ],
)
async def test_a_message_whose_inputs_fail_is_recorded_and_logged(
    db_session: AsyncSession, source: str, reason: str, why: str
) -> None:
    trigger = TAGGED | {"inputs": {"away": f"${{{{ {source} }}}}"}}
    world, server = await _world(db_session, trigger), Server()
    with capture_logs() as logs:
        await _said(world, server, server.message(ALICE))
    [event] = await _recorded(world)
    assert (event.status, event.reason, event.run_id) == ("rejected", reason, None)
    assert why in (event.message or ""), event.message
    [refused] = [e for e in logs if e["event"] == "trigger.refused"]
    assert (refused["kind"], refused["reason"]) == ("message", reason), refused
    assert not server.reactions


async def test_access_settings_nobody_can_read_start_nothing_and_are_logged(
    db_session: AsyncSession,
) -> None:
    world, server = await _world(db_session), Server()
    async with world.sm.begin() as s:
        await s.execute(
            text("INSERT INTO tenant_access_policies (tenant_id, policy) VALUES (:id, '[]')"),
            {"id": world.tenant_id},
        )
    with capture_logs() as logs:
        await _said(world, server, server.message(ALICE))
    assert not server.reactions and not await _recorded(world)
    [failed] = [e for e in logs if e["event"] == "message_triggers.failed"]
    assert failed["err_type"] == "AccessPolicyUnreadable", failed


async def test_a_message_trigger_reads_the_message_it_was_given(db_session: AsyncSession) -> None:
    trigger = TAGGED | {
        "match": (
            "message.text == 'hello there' && message.author == '11'"
            " && message.files == ['plan.pdf'] && message.link == 'https://chat/m'"
            " && message.mentions[0].id == '21' && message.mentions[0].away == 'away'"
            " && message.mentions[1].away == 'limited' && message.mentions[2].away == null"
        )
    }
    world, server = await _world(db_session, trigger), Server()
    message = server.message(
        ALICE, BOB, PRESENT, attachments=[SimpleNamespace(filename="plan.pdf")]
    )
    await _said(world, server, message)
    assert server.reactions == [(message.id, BEACH)]


async def test_a_trigger_with_channels_hears_them_and_their_threads_and_no_others(
    db_session: AsyncSession,
) -> None:
    trigger = {k: v for k, v in TAGGED.items() if k != "match"} | {"channels": [str(ROOM)]}
    world, server = await _world(db_session, trigger), Server()
    heard = [server.message(PRESENT, id=1), server.message(PRESENT, id=2, channel=THREAD)]
    await _said(world, server, *heard, server.message(PRESENT, id=3, channel=VOICE))
    assert server.reactions == [(1, TURTLE), (2, TURTLE)]


async def test_a_message_is_left_alone_while_its_workflow_needs_an_owner(
    db_session: AsyncSession,
) -> None:
    world, server = await _world(db_session), Server()
    async with world.sm.begin() as s:
        await workflows.set_status(
            s, tenant_id=world.tenant_id, workflow_id=world.workflow_id, status="needs_owner"
        )
    await _said(world, server, server.message(ALICE))
    assert not server.reactions and not await _recorded(world)


class _Chat(commands.Bot):
    """A real bot: what it does with a message besides the trigger's listener is chat."""

    user = SimpleNamespace(id=BOT_SELF)  # type: ignore[assignment]

    def __init__(self) -> None:
        super().__init__(command_prefix="!", intents=discord.Intents.none())
        self.heard: list[int] = []

    async def on_message(self, message: Any) -> None:
        self.heard.append(message.id)


@pytest.mark.parametrize("broken", [False, True])
async def test_chat_gets_the_message_whatever_the_trigger_does(
    db_session: AsyncSession, broken: bool
) -> None:
    world, server = await _world(db_session), Server()
    message = server.message(ALICE)
    async with _Chat() as bot:  # starts its event loop
        bot.runtime = None if broken else _runtime(world)  # type: ignore[attr-defined]
        await bot.add_cog(MessageTriggerCog(bot))  # type: ignore[arg-type]
        bot.dispatch("message", message)

        async def recorded() -> bool:
            return broken or bool(await _recorded(world))

        async def heard() -> bool:
            return bool(bot.heard)

        assert await eventually(heard) and await eventually(recorded)
        assert bot.heard == [message.id]


async def test_a_message_the_publisher_cannot_read_starts_nothing(
    db_session: AsyncSession,
) -> None:
    world, server = await _world(db_session), Server()
    private = server.channels[THREAD]
    private.is_private.return_value, private.members = True, []
    await _said(world, server, *(server.message(ALICE, channel=THREAD, id=n) for n in (1, 2)))
    assert server.lookups == 1, "Discord is not asked again on each message"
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


@pytest.mark.parametrize(
    ("failure", "lookups"), [(None, 1), (discord.HTTPException(MagicMock(status=500), "down"), 2)]
)
async def test_a_publisher_who_left_or_cannot_be_looked_up_starts_nothing(
    db_session: AsyncSession, failure: discord.HTTPException | None, lookups: int
) -> None:
    """Discord is asked again only when it gave no answer."""
    world, server = await _world(db_session), Server()
    server.cached, server.members, server.lookup_fails = set(), set(), failure
    server.channels[THREAD].is_private.return_value = True
    in_thread = server.message(ALICE, channel=THREAD, id=2)
    await _said(world, server, server.message(ALICE, id=1), in_thread)
    assert not server.reactions and not await _recorded(world)
    assert server.lookups == lookups


@pytest.mark.parametrize(
    ("joined", "can", "lookups"),
    [({PUBLISHER}, CAN, 1), (set[int](), CAN | discord.Permissions(manage_threads=True), 0)],
)
async def test_a_private_thread_reacts_for_a_publisher_who_joined_it_or_manages_threads(
    db_session: AsyncSession, joined: set[int], can: discord.Permissions, lookups: int
) -> None:
    """Discord shows a private thread to both; the bot's cache does not name who joined."""
    world, server = await _world(db_session), Server()
    private = server.channels[THREAD]
    private.is_private.return_value, private.members = True, []
    server.joined, server.can = joined, can
    message = server.message(ALICE, channel=THREAD)
    await _said(world, server, message)
    assert (server.reactions, server.lookups) == ([(message.id, BEACH)], lookups)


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
        await seed_access_policy(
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
