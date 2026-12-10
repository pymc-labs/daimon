"""The copy's directory written from the bot's sets, on the store (`StoreWriter`,
`publish_discord_directory`): whole, with the server's direct chats read on main's login, only
while Server history is on as read inside the write, and never over a newer set. The bot's side is
`packages/adapters/discord/tests/test_directory_store.py`.
"""

from __future__ import annotations

import asyncio
from collections.abc import Callable
from datetime import UTC, datetime, timedelta

import pytest
from daimon.adapters.discord import directory_store
from daimon.adapters.discord.audience_directory import MainPublication
from daimon.adapters.discord.audience_rest import GuildSnapshot
from daimon.adapters.discord.directory_store import StoreWriter
from daimon.core._models import Tenant
from daimon.core.audience import scope
from daimon.core.audience_facts import AudienceChannel, AudienceMember
from daimon.core.channel_visibility import (
    DISCORD_READ_HISTORY,
    DISCORD_VIEW_CHANNEL,
    DiscordOverwrite,
)
from daimon.core.config import Settings
from daimon.core.directory import Outcome, publish_discord_directory
from daimon.core.directory import discord_directory as real_mapping
from daimon.core.ids import TenantId, discord_room, person_identity
from daimon.core.stores.domain import FeatureTarget, TenantRow
from daimon.core.stores.feature_values import clear_feature_value, set_feature_value
from daimon.data.marks import copies_on
from daimon.testing.copy_env import SETTINGS
from daimon.testing.data_world import World
from daimon.testing.factories import make_account, make_dm_conversation
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine, AsyncSession, async_sessionmaker

GUILD = "900"
STARTED = datetime(2026, 12, 5, 9, 0, tzinfo=UTC)
READ = DISCORD_VIEW_CHANNEL | DISCORD_READ_HISTORY
STAFF = AudienceChannel(
    "11",
    0,
    "staff",
    overwrites=(
        DiscordOverwrite(GUILD, 0, 0, READ),
        DiscordOverwrite("2", 1, READ, 0),
    ),  # fmt: skip
)
MEMBERS = (AudienceMember("1", frozenset()), AudienceMember("2", frozenset()))


def snapshot(*channels: AudienceChannel) -> GuildSnapshot:
    return GuildSnapshot(GUILD, "1", {GUILD: READ}, channels, MEMBERS, 1)


def publication(
    world: World, mark: tuple[int, int], snap: GuildSnapshot, started: datetime = STARTED
) -> MainPublication:
    return MainPublication(world.tenant_id, snap, started, mark, 0, True, again=lambda: None)


async def demo_chat(world: World, value: str) -> None:
    await world.as_owner(
        "DELETE FROM feature_values WHERE tenant_id = :t AND key = 'server_history'",
        {"t": world.tenant_id},
    )
    await world.as_owner(
        "INSERT INTO feature_values (tenant_id, tier, key, value, locked, surface) "
        "VALUES (:t, 'workspace', 'server_history', :v, false, 'cli')",
        {"t": world.tenant_id, "v": value},
    )


async def stored(world: World) -> dict[str, dict[str, bool]]:
    """Each room the directory holds, with each person it lists and whether their history
    starts at the read."""
    async with world.engine.begin() as conn:
        await scope(conn, world.tenant_id)
        rooms = await conn.execute(text("SELECT room_key FROM dir_rooms"))
        got: dict[str, dict[str, bool]] = {r: {} for r in rooms.scalars()}
        readers = await conn.execute(
            text("SELECT room_key, identity_key, history_from IS NOT NULL FROM dir_room_readers")
        )
        for room, who, late in readers.tuples():
            got[room][who] = late
    return got


async def recorded(world: World) -> tuple[int, int] | None:
    async with world.engine.begin() as conn:
        await scope(conn, world.tenant_id)
        row = (
            await conn.execute(text("SELECT main_generation, main_changes FROM dir_workspaces"))
        ).first()
    return None if row is None or row[0] is None else (row[0], row[1])


def writer(world: World) -> StoreWriter:
    return StoreWriter(world.engine, async_sessionmaker(world.owner), SETTINGS)


ANN, BO = (person_identity("discord", GUILD, u).key() for u in ("1", "2"))


async def test_a_set_is_written_whole_with_the_servers_direct_chats(world: World) -> None:
    """The bot's set lands as one directory: each room with who reads it, and the direct chat
    ann has with the bot, read on main's login, listing her alone; one with someone who is not
    in the server is not written. The directory records the mark of main's set."""
    await demo_chat(world, "on")
    async with AsyncSession(world.owner) as main, main.begin():
        tenant = TenantRow.model_validate(await main.get(Tenant, world.tenant_id))
        for user, channel in (("1", "50"), ("99", "51")):
            account = await make_account(main, tenant=tenant)
            await make_dm_conversation(
                main, tenant=tenant, account_id=account.id, route_key=channel,
                external_user_id=user, workspace_id=GUILD,
            )  # fmt: skip
    got = await writer(world).write(
        publication(world, (4, 1), snapshot(AudienceChannel("10", 0, "general"), STAFF))
    )
    assert got == "written"
    assert await stored(world) == {
        discord_room(GUILD, "10"): {},
        discord_room(GUILD, "11"): {BO: False},
        discord_room(GUILD, "50"): {ANN: False},
    }
    assert await recorded(world) == (4, 1)


async def test_a_set_published_while_off_is_neither_mapped_nor_written(
    world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    """With Server history off, the writer reads the switch before anything else: the set is not
    mapped, and no write starts to be rolled back."""
    await demo_chat(world, "off")
    started: list[str] = []

    def mapping(**kwargs: object) -> object:
        started.append("map")
        return real_mapping(**kwargs)  # type: ignore[arg-type]

    async def write(*args: object, **kwargs: object) -> Outcome:
        started.append("write")
        return await publish_discord_directory(*args, **kwargs)  # type: ignore[arg-type]

    monkeypatch.setattr(directory_store, "discord_directory", mapping)
    monkeypatch.setattr(directory_store, "publish_discord_directory", write)
    got = await writer(world).write(publication(world, (1, 0), snapshot(STAFF)))
    assert (got, started) == ("off", [])


SwitchOff = Callable[[World, pytest.MonkeyPatch], None]


def off_while_mapping(world: World, monkeypatch: pytest.MonkeyPatch) -> None:
    """Server history is switched off while the set is mapped, on the mapping's own thread."""
    loop = asyncio.get_running_loop()

    def mapping(**kwargs: object) -> object:
        asyncio.run_coroutine_threadsafe(demo_chat(world, "off"), loop).result()
        return real_mapping(**kwargs)  # type: ignore[arg-type]

    monkeypatch.setattr(directory_store, "discord_directory", mapping)


def off_while_writing(world: World, monkeypatch: pytest.MonkeyPatch) -> None:
    """Server history is switched off after the write claimed the workspace, before it reads the
    switch."""

    async def switch(conn: AsyncConnection, tenant: object, settings: object) -> bool:
        if conn.in_nested_transaction():  # the write's own read, not the check before mapping
            await demo_chat(world, "off")
        return await copies_on(conn, world.tenant_id, SETTINGS)

    monkeypatch.setattr(directory_store, "copies_on", switch)


@pytest.mark.parametrize("off", [off_while_mapping, off_while_writing], ids=["mapping", "writing"])
async def test_a_set_mapped_while_on_and_written_after_off_is_not_written(
    world: World, monkeypatch: pytest.MonkeyPatch, off: SwitchOff
) -> None:
    """The switch is read inside the write's transaction, after its claim: off by then,
    nothing of the set is written, not even its mark. On again, the next set lands."""
    await demo_chat(world, "on")
    first = snapshot(AudienceChannel("10", 0, "general"))
    assert await writer(world).write(publication(world, (1, 0), first)) == "written"
    with monkeypatch.context() as patch:
        off(world, patch)
        got = await writer(world).write(publication(world, (2, 0), snapshot(STAFF)))
    assert got == "off"
    assert (await stored(world), await recorded(world)) == (
        {discord_room(GUILD, "10"): {}},
        (1, 0),
    )
    await demo_chat(world, "on")
    assert await writer(world).write(publication(world, (3, 0), snapshot(STAFF))) == "written"
    assert await stored(world) == {discord_room(GUILD, "11"): {BO: False}}


async def switched(world: World, key: str, change: str | None, pid: asyncio.Future[int]) -> None:
    """Main's own writer sets the workspace's ``key`` to ``change``, or clears the workspace's
    setting (None) so it inherits the deployment's."""
    async with AsyncSession(world.owner) as main, main.begin():
        pid.set_result(await main.scalar(text("SELECT pg_backend_pid()")))
        target = FeatureTarget("workspace")
        if change is None:
            await clear_feature_value(main, tenant_id=world.tenant_id, target=target, key=key)
        else:
            await set_feature_value(
                main, tenant_id=world.tenant_id, target=target, key=key, value=change,
                set_by=None, surface="cli",
            )  # fmt: skip


async def committed_first(world: World, task: asyncio.Task[None], pid: asyncio.Future[int]) -> bool:
    """Whether ``task`` committed (True) or waited on another's lock (False): at most 200 polls
    of 10 ms."""
    for _ in range(200):
        if task.done():
            return True
        if pid.done():
            async with world.owner.connect() as conn:
                waits = "SELECT cardinality(pg_blocking_pids(:p)) > 0"
                if await conn.scalar(text(waits), {"p": pid.result()}):
                    return False
        await asyncio.sleep(0.01)
    raise AssertionError("the switch-off neither committed nor waited")


@pytest.mark.parametrize(
    ("deployment", "key", "change"),
    [
        (None, "server_history", "off"),
        ("on", "server_history", "off"),
        (None, "server_history", None),
        (None, "audience_hold", "on"),
    ],
    ids=["set off", "absent, set off", "cleared to inherit off", "another feature"],
)
async def test_a_switch_off_after_the_write_read_the_switch_waits_for_the_write(
    world: World,
    monkeypatch: pytest.MonkeyPatch,
    deployment: str | None,
    key: str,
    change: str | None,
) -> None:
    """Main's own writer turns Server history off after the write read it on and before the write
    commits. The switch-off waits for that commit, so the set written stands with the switch
    it read: whether the workspace's own setting is turned off, a missing one is added under
    a deployment that has it on, or the workspace's setting is cleared to inherit off. A write
    of another feature does not wait, and Server history stays on."""
    settings = SETTINGS
    if deployment is None:
        await demo_chat(world, "on")
    else:
        settings = SETTINGS.model_copy(update={"features": {"server_history": deployment}})
    read = directory_store.copies_on
    pid: asyncio.Future[int] = asyncio.get_running_loop().create_future()
    landed: list[tuple[asyncio.Task[None], bool]] = []

    async def then_switch(conn: AsyncConnection, tenant: TenantId, s: Settings) -> bool:
        on = await read(conn, tenant, s)
        if not conn.in_nested_transaction():  # the check before mapping
            return on
        task = asyncio.create_task(switched(world, key, change, pid))
        landed.append((task, await committed_first(world, task, pid)))
        return on

    monkeypatch.setattr(directory_store, "copies_on", then_switch)
    write = StoreWriter(world.engine, async_sessionmaker(world.owner), settings)
    got = await write.write(publication(world, (1, 0), snapshot(STAFF)))
    [(task, first)] = landed
    await task
    switch_off = key == "server_history"
    assert (got, first) == ("written", not switch_off), "the switch committed inside the write"
    async with world.engine.begin() as conn:
        assert await read(conn, world.tenant_id, settings) is not switch_off


async def blocked(engine: AsyncEngine, pid: int) -> None:
    """Until the backend ``pid`` waits on another's lock: at most 200 polls of 10 ms."""
    for _ in range(200):
        async with engine.connect() as conn:
            waiting = await conn.scalar(
                text("SELECT cardinality(pg_blocking_pids(:p)) > 0"), {"p": pid}
            )
        if waiting:
            return
        await asyncio.sleep(0.01)
    raise AssertionError("the older publication never waited")


async def write(
    world: World, conn: AsyncConnection, mark: tuple[int, int], snap: GuildSnapshot
) -> str:
    directory = real_mapping(
        guild_id=GUILD, role_permissions=snap.role_permissions, channels=snap.channels,
        members=snap.members, direct_messages=(), read_at=STARTED,
    )  # fmt: skip

    async def on(c: AsyncConnection) -> bool:
        return True

    return await publish_discord_directory(
        conn, world.tenant_id, directory, main_mark=mark, main_withdrawals=0, copies=on
    )


async def test_an_older_publication_waits_for_a_newer_one_and_writes_nothing(
    world: World,
) -> None:
    """The newer set holds the workspace's claim; the older one waits on it, then finds the
    newer mark stored and writes nothing."""
    newer, older = snapshot(STAFF), snapshot(AudienceChannel("10", 0, "general"))
    async with world.engine.connect() as first, world.engine.connect() as second:
        await first.begin()
        assert await write(world, first, (5, 0), newer) == "written"
        await second.begin()
        pid = await second.scalar(text("SELECT pg_backend_pid()"))
        waiting = asyncio.create_task(write(world, second, (4, 9), older))
        await blocked(world.owner, pid)
        await first.commit()
        assert await waiting == "superseded"
        await second.commit()
    assert (await stored(world), await recorded(world)) == (
        {discord_room(GUILD, "11"): {BO: False}},
        (5, 0),
    )


async def test_a_newer_set_from_a_process_whose_clock_is_behind_is_taken_whole(
    world: World,
) -> None:
    """One process wrote a set at a read it says started later than the next set's, which a
    process whose clock is behind took after bo lost staff and ann gained it: the newer set
    replaces the older whole. No row is kept by a clock."""
    async with world.engine.begin() as conn:
        assert await write(world, conn, (1, 0), snapshot(STAFF)) == "written"
    lost = AudienceChannel(
        "11",
        0,
        "staff",
        overwrites=(
            DiscordOverwrite(GUILD, 0, 0, READ),
            DiscordOverwrite("1", 1, DISCORD_VIEW_CHANNEL, 0),
        ),  # fmt: skip
    )
    behind = STARTED - timedelta(hours=1)
    snap = snapshot(lost)
    await demo_chat(world, "on")
    assert await writer(world).write(publication(world, (2, 0), snap, behind)) == "written"
    assert await stored(world) == {discord_room(GUILD, "11"): {ANN: True}}
