"""One server with a recording bot over a real database, for the message record's tests.

Discord is fake objects that remember what was sent to them; the rows, the locks and the
commits are PostgreSQL's. A test scripts what each turn does (`Turn`), breaks a commit by the
statement in it (`Faults`), and compares whole rows: `(handled, ending, shown, mine)`.
"""

from __future__ import annotations

import asyncio
import time
import uuid
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from itertools import count
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock, MagicMock

import discord
from daimon.adapters.discord.bot import DaimonBot
from daimon.adapters.discord.message_lifecycle import HandOver
from daimon.adapters.discord.turn_card_recovery import post_initial_turn_card
from daimon.core.access_policy import TenantAccessPolicy
from daimon.core.config import McpSettings, WorkflowsSettings
from daimon.core.discord_card import component_text
from daimon.core.ma_identity import derive_tenant_uuid
from daimon.core.ma_resolver import new_resolver_cache
from daimon.core.process_owner import OwnerHeartbeat
from daimon.core.scope import DeploymentDefault
from daimon.core.stores import workflows
from daimon.core.stores.identity import get_or_create_platform_principal
from daimon.core.turn_queue import TurnQueue
from daimon.testing.access_policy import seed_access_policy
from daimon.testing.builders import provision_workspace
from daimon.testing.discord_builders import discord_runtime
from daimon.testing.eventually import eventually
from daimon.testing.hang_limit import hang_limit
from daimon.testing.message_processes import new_owner_key, register_process
from daimon.testing.settings_mock import mock_settings
from sqlalchemy import event, text
from sqlalchemy.exc import OperationalError
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

from .harness import arrives, make_bot
from .shared_fakes import make_turn_deps

GUILD = 123456
CHANNEL = 789
TENANT = derive_tenant_uuid(platform="discord", workspace_id=str(GUILD))
ALICE, BOB = 111, 222

#: (handled, ending, whether it was shown, whether this process owns it)
type Row = tuple[bool, str | None, bool, bool]

_ids = count(1)


def snowflake(*, minutes_ago: float = 0.0) -> int:
    """A message id that Discord could have given at that time; each one is new."""
    sent = datetime.now(UTC) - timedelta(minutes=minutes_ago)
    return discord.utils.time_snowflake(sent) + next(_ids) % (1 << 22)


def refused(code: int, status: int = 400) -> discord.HTTPException:
    kind = {403: discord.Forbidden, 404: discord.NotFound}.get(status, discord.HTTPException)
    response: Any = SimpleNamespace(status=status, reason="refused")
    return kind(response, {"code": code, "message": "refused"})


def words(call: Any) -> str:
    """What one fake send showed."""
    view = call.kwargs.get("view")
    return call.args[0] if view is None else "\n".join(component_text(view.to_components()))


class Faults:
    """Breaks transactions by a statement they ran."""

    def __init__(self, engine: AsyncEngine) -> None:
        self._engine = engine.sync_engine
        self._rules: list[tuple[str, bool]] = []
        self._statements: list[Any] = []
        self._at: list[tuple[str, Callable[[], None]]] = []
        self.away = False
        self.broken = 0
        event.listen(self._engine, "before_cursor_execute", self._ran)
        event.listen(self._engine, "commit", self._commits)

    def fail_commit(self, statement: str, *, landed: bool = False, times: int = 1) -> None:
        """The next commits of a transaction that ran `statement` raise; `landed`: the
        database has written it all the same, and only the answer was lost."""
        self._rules += [(statement, landed)] * times

    def fail_statement(self, statement: str, *, after: int = 0) -> None:
        """A statement that contains this one raises: the next one, or a later one."""
        self._statements.append([statement, after])

    def at_statement(self, statement: str, then: Callable[[], None]) -> None:
        """Call `then` each time a statement that contains this one is about to run."""
        self._at.append((statement, then))

    def clear(self) -> None:
        self._at.clear()
        self._rules.clear()
        self._statements.clear()

    def close(self) -> None:
        event.remove(self._engine, "before_cursor_execute", self._ran)
        event.remove(self._engine, "commit", self._commits)

    def _ran(self, conn: Any, _c: Any, statement: str, *_: Any) -> None:
        if self.away:
            raise _gone()
        for wanted, then in self._at:
            if wanted in statement:
                then()
        for rule in self._statements:
            if rule[0] not in statement:
                continue
            if rule[1] == 0:
                self._statements.remove(rule)
                self.broken += 1
                raise _gone()
            rule[1] -= 1
        conn.info.setdefault("ran", []).append(statement)

    def _commits(self, conn: Any) -> None:
        ran = conn.info.pop("ran", [])
        for rule in self._rules:
            if any(rule[0] in statement for statement in ran):
                self._rules.remove(rule)
                self.broken += 1
                if rule[1]:
                    conn.connection.commit()
                else:
                    conn.connection.rollback()
                raise _gone()


def _gone() -> OperationalError:
    return OperationalError("injected", {}, ConnectionError("the database is away"))


@dataclass
class Turn:
    """One call of the bot's turn runner, and the steps a script can take in it."""

    room: Room
    message: discord.Message
    given: dict[str, Any]

    @property
    def hand(self) -> HandOver | None:
        return self.given.get("hand")

    @property
    def text(self) -> str:
        override = self.given.get("content_override")
        return self.message.content if override is None else override

    async def open(self, thread: Any) -> None:
        """Take the thread as the real opener does, in a task of its own."""
        hand, parent = self.hand, asyncio.current_task()
        assert hand is not None

        async def take() -> None:
            self.room.bot._take_opened(thread, self.message, hand, parent)  # pyright: ignore[reportPrivateUsage]

        await asyncio.create_task(take())
        assert hand.lease is not None and hand.lease.start_turn()

    async def card(self, *, post: Callable[[], Awaitable[int]] | None = None) -> uuid.UUID:
        """Hand the messages to a card and post it, through the real transaction."""
        bot, hand = self.room.bot, self.hand
        thread = self.given.get("in_thread") or (hand.thread if hand else self.message.channel)
        ids = self.given.get("admitted_message_ids") or (str(self.message.id),)

        def lifecycle(_id: uuid.UUID, on_first_post: Any) -> Any:
            async def post_initial() -> None:
                posted = await thread.send("card") if post is None else await post()
                number = posted if isinstance(posted, int) else snowflake()
                await on_first_post(SimpleNamespace(id=number))

            return SimpleNamespace(post_initial=post_initial)

        intent, _ = await post_initial_turn_card(
            bot.runtime.sessionmaker,
            tenant_id=TENANT,
            thread_id=str(thread.id),
            channel_id=str(CHANNEL),
            make_lifecycle=lifecycle,
            owner_key=bot.runtime.owner_key,
            **bot._recorded_on_card(thread.id, ids, hand=hand),  # pyright: ignore[reportPrivateUsage]
        )
        return intent.id


async def answers(turn: Turn) -> None:
    """A turn that works: its card is up and it ends. A reader's has nothing to record."""
    if turn.hand is None:
        return
    if turn.hand.thread is None:
        await turn.open(turn.room.thread())
    await turn.card()


@dataclass
class Room:
    bot: DaimonBot
    sessions: async_sessionmaker[AsyncSession]
    faults: Faults
    guild: Any
    channel: Any
    script: Callable[[Turn], Awaitable[None]] = answers
    turns: list[Turn] = field(default_factory=list[Turn])

    @property
    def me(self) -> int:
        return self.bot.runtime.owner_key

    @property
    def heartbeat(self) -> OwnerHeartbeat:
        return self.bot.runtime.heartbeat

    # --- Discord ---

    def thread(self, thread_id: int | None = None) -> Any:
        thread = MagicMock(spec=discord.Thread)
        thread.id = snowflake() if thread_id is None else thread_id
        thread.parent_id, thread.parent, thread.guild = CHANNEL, self.channel, self.guild
        thread.send = AsyncMock(side_effect=lambda *_a, **_k: SimpleNamespace(id=snowflake()))
        thread.edit = AsyncMock()
        thread.jump_url = f"https://discord.test/{thread.id}"
        self.bot._connection._guilds[GUILD] = self.guild  # pyright: ignore[reportPrivateUsage]
        self.channels[thread.id] = thread
        return thread

    channels: dict[int, Any] = field(default_factory=dict[int, Any])

    def message(
        self,
        words: str = "<@999> hello",
        *,
        where: Any = None,
        author: int = ALICE,
        minutes_ago: float = 0.0,
        mentions: bool = True,
    ) -> Any:
        message = MagicMock(spec=discord.Message)
        message.id = snowflake(minutes_ago=minutes_ago)
        message.content = words
        message.author = MagicMock(spec=discord.Member)
        message.author.bot, message.author.id = False, author
        message.author.display_name, message.author.roles = f"person {author}", []
        message.guild = self.guild
        message.channel = self.channel if where is None else where
        message.add_reaction, message.remove_reaction = AsyncMock(), AsyncMock()
        message.reply = AsyncMock()
        message.jump_url = f"https://discord.test/{message.id}"
        message.attachments, message.reference, message.webhook_id = [], None, None
        # Every message here is for the bot, unless the test says "no mention".
        message.mentions = [SimpleNamespace(id=999)] if mentions else []
        message.raw_mentions = [m.id for m in message.mentions]
        return message

    async def arrives(self, message: Any) -> None:
        await arrives(self.bot, message)

    def history_is(self, *messages: Any) -> None:
        """What Discord returns for each channel's history, oldest first."""
        for place in {m.channel.id: m.channel for m in messages}.values():
            there = sorted((m for m in messages if m.channel is place), key=lambda m: m.id)

            def read(*, after: Any, there: list[Any] = there, **_: object) -> Any:
                since = (
                    discord.utils.time_snowflake(after) if isinstance(after, datetime) else after.id
                )

                async def each() -> AsyncIterator[Any]:
                    for message in there:
                        if message.id > since:
                            yield message

                return each()

            place.history = MagicMock(side_effect=read)

    def edit_of(self, message: Any) -> Any:
        """The gateway's event for an edit that made this message a mention."""
        message.channel.fetch_message = AsyncMock(return_value=message)
        event = MagicMock(spec=discord.RawMessageUpdateEvent)
        event.message_id, event.channel_id = message.id, message.channel.id
        event.guild_id, event.cached_message = GUILD, None
        event.data = {
            "edited_timestamp": datetime.now(UTC).isoformat(),
            "author": {"id": str(message.author.id)},
            "mentions": [{"id": "999"}],
            "content": message.content,
        }
        return event

    def told(self, place: Any = None) -> list[str]:
        """Every notice and card sent there, in order."""
        return [words(call) for call in (place or self.channel).send.await_args_list]

    def fill(self, limit: str) -> None:
        """Leave no room for one more turn, for this server or the whole deployment."""
        self.bot.turn_queue = TurnQueue(
            platform="discord",
            global_cap=0 if limit == "deployment" else None,
            max_queued_per_tenant=0,
            max_queued=0,
            max_wait_s=1.0,
        )
        if limit == "tenant":
            settings: Any = self.bot.runtime.settings
            settings.discord.max_concurrent_turns_per_tenant = 0

    # --- The database ---

    async def row(self, message: Any) -> Row | None:
        async with self.sessions() as session:
            found = (
                await session.execute(
                    text(
                        "SELECT handled, ending, shown_at IS NOT NULL, owner_key"
                        " FROM discord_message_admissions WHERE message_id = :id"
                    ),
                    {"id": str(message.id)},
                )
            ).one_or_none()
        return None if found is None else (found[0], found[1], found[2], found[3] == self.me)

    async def sql(self, statement: str, **values: Any) -> Any:
        async with self.sessions.begin() as session:
            result: Any = await session.execute(text(statement), values)
            return result.rowcount if not result.returns_rows else result.scalar()

    async def protect(self, *places: int, categories: tuple[int, ...] = ()) -> None:
        """Nobody may post in these channels, threads or categories."""
        rule = {"writers": "none"}
        policy = TenantAccessPolicy(
            channel_rules={str(place): rule for place in places},
            category_rules={str(category): rule for category in categories},
        )
        async with self.sessions.begin() as session:
            await seed_access_policy(session, tenant_id=TENANT, policy=policy)

    async def workflow_listens(self) -> None:
        """Publish a workflow of Alice's that every mention in this server starts."""
        nodes = {"f": {"kind": "finish"}}
        tag = {"id": "tag", "kind": "mention"}
        spec = {"schema": "daimon.workflow/v1", "name": "T", "start": "f", "nodes": nodes}
        spec["triggers"] = [tag]
        now = datetime.now(UTC)
        async with self.sessions.begin() as session:
            person = await get_or_create_platform_principal(
                session, tenant_id=TENANT, platform="discord", external_id=str(ALICE)
            )
            flow = await workflows.create_workflow(
                session, tenant_id=TENANT, owner_account_id=person.account_id, name="T", spec=spec
            )
            await workflows.publish_version(
                session,
                tenant_id=TENANT,
                workflow_id=flow.id,
                spec=spec,
                spec_hash="h",
                source="web",
                published_by=person.account_id,
                now=now,
            )

    async def workflow_starts(self) -> int:
        return await self.sql("SELECT count(*) FROM workflow_runs")

    async def left_by(
        self,
        mode: str | None,
        message: Any,
        *,
        silent_for_s: float | None = None,
        **columns: Any,
    ) -> int:
        """A row another process left: a stopped one unless `silent_for_s`, and one that never
        registered (an earlier release) for None."""
        owner = new_owner_key()
        async with self.sessions.begin() as session:
            if mode is not None:
                await register_process(
                    session,
                    platform="discord",
                    mode="writer" if mode == "writer" else "reader",
                    owner_key=owner,
                    silent_for_s=silent_for_s,
                )
            row = {
                "tenant_id": TENANT,
                "channel_id": str(message.channel.id),
                "message_id": str(message.id),
                "owner_key": owner,
                "handled": False,
                **columns,
            }
            names = ", ".join(row)
            marks = ", ".join(f":{name}" for name in row)
            await session.execute(
                text(f"INSERT INTO discord_message_admissions ({names}) VALUES ({marks})"), row
            )
        return owner

    async def pass_once(self) -> None:
        await self.bot._messages.message_pass.run_once()  # pyright: ignore[reportPrivateUsage]

    @asynccontextmanager
    async def row_locked(self, message: Any) -> AsyncIterator[AsyncSession]:
        """Another transaction holds the message's row until the block ends."""
        async with self.sessions() as session:
            await session.execute(
                text("SELECT 1 FROM discord_message_admissions WHERE message_id = :id FOR UPDATE"),
                {"id": str(message.id)},
            )
            try:
                yield session
            finally:
                await session.rollback()

    async def waits_for_a_lock(self) -> None:
        """Until some statement of this database waits for a row."""

        async def waiting() -> bool:
            async with self.sessions() as session:
                return bool(
                    await session.scalar(
                        text(
                            "SELECT count(*) FROM pg_stat_activity WHERE wait_event_type = 'Lock'"
                            " AND query LIKE '%discord_message_admissions%'"
                        )
                    )
                )

        assert await eventually(waiting), "nothing waited for the row"

    # --- The bot ---

    async def settle(self) -> None:
        """Wait for everything the bot does in the background, but not for its pass loop."""

        async def idle() -> bool:
            bot = self.bot
            queue = bot._messages.queue  # pyright: ignore[reportPrivateUsage]
            busy = [
                *bot._bg_tasks,  # pyright: ignore[reportPrivateUsage]
                *(queue._shared.leavings if queue is not None else ()),  # pyright: ignore[reportPrivateUsage]
                *bot._messages.message_pass._joined,  # pyright: ignore[reportPrivateUsage]
            ]
            return not busy

        assert await eventually(idle), "the bot still works in the background"

    def holds(self, message: Any) -> bool:
        """Whether a task of this process still has the message."""
        return self.bot._messages.held.held((TENANT, str(message.id)))  # pyright: ignore[reportPrivateUsage]


@asynccontextmanager
async def open_room(
    engine: AsyncEngine,
    *,
    mode: str = "writer",
    replay_minutes: int = 0,
    status_reactions: str = "off",
) -> AsyncIterator[Room]:
    """A bot that is alive and registered, in a server that is set up."""
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    await provision_workspace(sessions, str(GUILD), signup_credit=Decimal("10"))
    settings = mock_settings(
        status_reactions=status_reactions, workflows="on", workflow_mentions="on"
    )
    settings.mcp, settings.workflows = McpSettings(), WorkflowsSettings()
    configured = MagicMock()
    configured.max_concurrent_turns_per_tenant = 100
    configured.thread_open_notice_after_s = 3.0
    configured.startup_replay_minutes = replay_minutes
    configured.startup_replay_channels_per_guild = 10
    configured.startup_replay_messages_per_channel = 50
    configured.qa_bot_user_ids = []
    configured.turn_card_unrecoverable_after_s = 86400
    settings.discord = configured
    owner = new_owner_key()
    async with sessions.begin() as session:
        await register_process(
            session,
            platform="discord",
            mode="writer" if mode == "writer" else "reader",
            owner_key=owner,
        )
    anthropic, cache, default = AsyncMock(), new_resolver_cache(), DeploymentDefault()
    runtime = discord_runtime(
        settings=settings,
        anthropic=anthropic,
        sessionmaker=sessions,
        resolver_cache=cache,
        turn_deps=make_turn_deps(
            settings, anthropic, sessions, resolver_cache=cache, deployment_default=default
        ),
        owner_key=owner,
        message_mode=mode,
        heartbeat=OwnerHeartbeat(confirmed_at=time.monotonic()),
    )
    bot = make_bot(runtime)
    guild = MagicMock(spec=discord.Guild)
    guild.id, guild.me, guild.name = GUILD, None, "Server"
    channel = MagicMock(spec=discord.TextChannel)
    channel.id, channel.guild, channel.category_id = CHANNEL, guild, None
    channel.send = AsyncMock(side_effect=lambda *_a, **_k: SimpleNamespace(id=snowflake()))
    bot._connection._guilds[GUILD] = guild  # pyright: ignore[reportPrivateUsage]
    faults = Faults(engine)
    room = Room(bot=bot, sessions=sessions, faults=faults, guild=guild, channel=channel)
    room.channels[CHANNEL] = channel
    guild._resolve_channel = room.channels.get

    async def channel_by_id(channel_id: int) -> object:
        if channel_id not in room.channels:
            raise refused(10003, 404)
        return room.channels[channel_id]

    async def orchestrate(
        message: discord.Message, _guild_id: str, _tenant_id: uuid.UUID, **given: Any
    ) -> None:
        turn = Turn(room, message, given)
        room.turns.append(turn)
        await room.script(turn)

    bot._channel_by_id = channel_by_id  # type: ignore[method-assign]
    bot.fetch_channel = channel_by_id  # type: ignore[method-assign,assignment]
    bot._orchestrate = orchestrate  # type: ignore[method-assign]
    messages = bot._messages  # pyright: ignore[reportPrivateUsage]
    messages._channel_of = channel_by_id  # pyright: ignore[reportPrivateUsage]
    try:
        yield room
    finally:
        faults.away = False
        messages.message_pass.freeze()
        left = {*bot._bg_tasks}  # pyright: ignore[reportPrivateUsage]
        if (loop_task := messages._loop_task) is not None:  # pyright: ignore[reportPrivateUsage]
            left.add(loop_task)
        for task in left:
            task.cancel()
        if left:
            async with hang_limit("the bot's tasks"):
                await asyncio.wait(left)
        if messages.queue is not None:
            await messages.queue.close(within_s=1.0)
        await messages.message_pass.close(within_s=2.0)
        faults.close()
