"""A server that is not on the allowed list is never set up and an archived one is never revived."""

from __future__ import annotations

from decimal import Decimal
from unittest.mock import AsyncMock, patch

from daimon.core.config import AllowedWorkspacesSettings
from daimon.core.ma_identity import derive_tenant_uuid
from daimon.core.stores.tenant_ledger import list_for_tenant
from daimon.core.stores.tenants import get_tenant, set_provision_status
from daimon.testing.builders import provision_workspace
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from structlog.testing import capture_logs

from .harness import make_bot
from .test_bot import _make_runtime, _make_sweep_guild, _ready_and_finish
from .test_bot_mention_routing import _make_channel_message

_LISTED = "910000001"
_OTHER = "910000002"


def _bot_listing(sm: async_sessionmaker[AsyncSession], listed: tuple[str, ...] | None):
    runtime = _make_runtime(sm)
    runtime.settings.allowed_workspaces = AllowedWorkspacesSettings(discord=listed)
    runtime.settings.billing.signup_credit = Decimal("10")
    return make_bot(runtime)


def _cache(bot, guild) -> None:
    bot._connection._guilds[guild.id] = guild  # pyright: ignore[reportPrivateUsage]


async def _archived(sm: async_sessionmaker[AsyncSession], guild_id: str):
    provisioned = await provision_workspace(sm, guild_id, signup_credit=Decimal("10"))
    await set_provision_status(sm, tenant_id=provisioned.tenant_id, archive=True)
    return provisioned.tenant_id


async def _row(sm: async_sessionmaker[AsyncSession], guild_id: str):
    async with sm() as session:
        return await get_tenant(
            session, derive_tenant_uuid(platform="discord", workspace_id=guild_id)
        )


async def test_joining_a_server_that_is_not_listed_sets_nothing_up(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    bot = _bot_listing(db_session_factory, (_LISTED,))
    guild = _make_sweep_guild(int(_OTHER))
    _cache(bot, guild)
    with (
        patch.object(bot, "_post_to_guild", new_callable=AsyncMock) as post,
        patch.object(bot, "_seed_tenant_defaults", new_callable=AsyncMock) as seed,
    ):
        await bot.on_guild_join(guild)
    assert await _row(db_session_factory, _OTHER) is None
    post.assert_not_awaited()
    seed.assert_not_called()
    assert guild.system_channel.send.await_count == 0  # pyright: ignore[reportAttributeAccessIssue]


async def test_joining_a_listed_server_sets_it_up(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    bot = _bot_listing(db_session_factory, (_LISTED,))
    guild = _make_sweep_guild(int(_LISTED))
    _cache(bot, guild)
    with (
        patch.object(bot, "_post_welcome", new_callable=AsyncMock) as welcome,
        patch.object(bot, "_seed_tenant_defaults", new_callable=AsyncMock),
        patch.object(bot.tree, "sync", new_callable=AsyncMock),
    ):
        await bot.on_guild_join(guild)
    assert await _row(db_session_factory, _LISTED) is not None
    welcome.assert_awaited_once()


async def test_a_restart_does_not_revive_an_archived_server_that_is_not_listed(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    tenant_id = await _archived(db_session_factory, _OTHER)
    bot = _bot_listing(db_session_factory, (_LISTED,))
    guild = _make_sweep_guild(int(_OTHER))
    _cache(bot, guild)
    with (
        patch.object(bot, "_post_to_guild", new_callable=AsyncMock) as post,
        patch.object(bot, "_seed_tenant_defaults", new_callable=AsyncMock) as seed,
        patch.object(bot.tree, "sync", new_callable=AsyncMock),
    ):
        await _ready_and_finish(bot)
    row = await _row(db_session_factory, _OTHER)
    assert row is not None and row.archived_at is not None
    post.assert_not_awaited()
    seed.assert_not_called()
    async with db_session_factory() as session:
        assert len(await list_for_tenant(session, tenant_id=tenant_id)) == 1  # no second credit


async def test_a_restart_gives_an_unknown_server_that_is_not_listed_nothing(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    bot = _bot_listing(db_session_factory, (_LISTED,))
    guild = _make_sweep_guild(int(_OTHER))
    _cache(bot, guild)
    with (
        patch.object(bot, "_post_to_guild", new_callable=AsyncMock) as post,
        patch.object(bot, "_seed_tenant_defaults", new_callable=AsyncMock),
        patch.object(bot.tree, "sync", new_callable=AsyncMock),
    ):
        await _ready_and_finish(bot)
    assert await _row(db_session_factory, _OTHER) is None
    post.assert_not_awaited()


async def test_a_restart_leaves_a_live_server_that_is_not_listed_working(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    await provision_workspace(db_session_factory, _OTHER)
    bot = _bot_listing(db_session_factory, (_LISTED,))
    guild = _make_sweep_guild(int(_OTHER))
    _cache(bot, guild)
    with (
        patch.object(bot, "_post_to_guild", new_callable=AsyncMock),
        patch.object(bot, "_seed_tenant_defaults", new_callable=AsyncMock),
        patch.object(bot.tree, "sync", new_callable=AsyncMock),
    ):
        await _ready_and_finish(bot)
    row = await _row(db_session_factory, _OTHER)
    assert row is not None and row.archived_at is None


async def test_a_mention_in_an_archived_server_that_is_not_listed_is_silent_and_logged_once(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    await _archived(db_session_factory, _OTHER)
    bot = _bot_listing(db_session_factory, (_LISTED,))
    messages = [_make_channel_message(guild_id=int(_OTHER)) for _ in range(3)]
    _cache(bot, messages[0].guild)
    with (
        patch.object(bot, "_seed_tenant_defaults", new_callable=AsyncMock) as seed,
        capture_logs() as logs,
    ):
        for message in messages:
            await bot.on_message(message)
    row = await _row(db_session_factory, _OTHER)
    assert row is not None and row.archived_at is not None
    seed.assert_not_called()
    for message in messages:
        message.channel.send.assert_not_awaited()  # pyright: ignore[reportAttributeAccessIssue]
    assert [e["event"] for e in logs].count("guild_not_allowed") == 1


async def test_a_mention_in_an_archived_listed_server_revives_it(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    await _archived(db_session_factory, _LISTED)
    bot = _bot_listing(db_session_factory, (_LISTED,))
    message = _make_channel_message(guild_id=int(_LISTED))
    _cache(bot, message.guild)
    with patch.object(bot, "_seed_tenant_defaults", new_callable=AsyncMock):
        await bot.on_message(message)
    row = await _row(db_session_factory, _LISTED)
    assert row is not None and row.archived_at is None


async def test_a_mention_in_a_live_server_that_is_not_listed_is_still_answered(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    provisioned = await provision_workspace(db_session_factory, _OTHER)
    await set_provision_status(
        db_session_factory, tenant_id=provisioned.tenant_id, status="pending"
    )
    bot = _bot_listing(db_session_factory, (_LISTED,))
    message = _make_channel_message(guild_id=int(_OTHER))
    _cache(bot, message.guild)
    await bot.on_message(message)
    message.channel.send.assert_awaited_once()  # pyright: ignore[reportAttributeAccessIssue]


async def test_with_no_list_an_archived_server_is_revived_on_a_mention(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    await _archived(db_session_factory, _OTHER)
    bot = _bot_listing(db_session_factory, None)
    message = _make_channel_message(guild_id=int(_OTHER))
    _cache(bot, message.guild)
    with patch.object(bot, "_seed_tenant_defaults", new_callable=AsyncMock):
        await bot.on_message(message)
    row = await _row(db_session_factory, _OTHER)
    assert row is not None and row.archived_at is None
