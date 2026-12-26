"""One gate at the way in: nothing from a server the allowed list refuses is handled.

The bot finds its own cogs and listeners, so a listener added later is covered, or this
test fails. Every kind goes through the real `dispatch` and the real interaction parser.
"""

from __future__ import annotations

import asyncio
import uuid
from decimal import Decimal
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock

import discord
import pytest
from daimon.adapters.discord.bot import DaimonBot
from daimon.core.config import AllowedWorkspacesSettings
from daimon.core.stores.tenants import set_provision_status
from daimon.testing.builders import provision_workspace
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from .harness import make_bot
from .test_bot import _make_runtime

_REFUSED = 940000011  # archived, not listed
_LIVE = 940000012  # live, not listed: served exactly as before
_LISTED = 940000013
_NEVER_SEEN = 940000014  # no row, not listed
_NOT_REGISTERED = "This server is not registered. Ask an operator to register it."

# Events that are the bot's own lifecycle or carry no server: not a server's to refuse.
_NOT_A_SERVER_EVENT = {
    "ready",
    "connect",
    "disconnect",
    "resumed",
    "error",
    "command_error",
    "drain",
    "guild_join",  # setting a server up is refused inside the provisioning step
    "guild_remove",
    "guild_available",
    "guild_unavailable",
}


def _bot(sm: async_sessionmaker[AsyncSession], listed: tuple[str, ...] | None) -> DaimonBot:
    runtime = _make_runtime(sm)
    runtime.settings.allowed_workspaces = AllowedWorkspacesSettings(discord=listed)
    runtime.settings.billing.signup_credit = Decimal("0")
    return make_bot(runtime)


async def _load_cogs(bot: DaimonBot) -> None:
    await bot._async_setup_hook()  # pyright: ignore[reportPrivateUsage]  # as login does
    await bot.setup_hook()
    for task in list(bot._bg_tasks):  # pyright: ignore[reportPrivateUsage]
        task.cancel()


def _the_events_the_bot_listens_to(bot: DaimonBot) -> set[str]:
    own = {
        name.removeprefix("on_")
        for name in dir(type(bot))
        if name.startswith("on_") and callable(getattr(type(bot), name))
    }
    return (own | {name.removeprefix("on_") for name in bot.extra_events}) - _NOT_A_SERVER_EVENT


def _subject(event: str, guild_id: int) -> tuple[Any, ...]:
    guild = SimpleNamespace(id=guild_id)
    if event.startswith("raw_"):
        return (SimpleNamespace(guild_id=guild_id, message_id=1, data={}),)
    if event in {"reaction_add", "reaction_remove"}:
        return (SimpleNamespace(message=SimpleNamespace(guild=guild)), SimpleNamespace())
    if event == "interaction":
        return (SimpleNamespace(guild_id=guild_id),)
    return (SimpleNamespace(guild=guild, guild_id=guild_id),)


def _spy_on_every_listener(bot: DaimonBot, monkeypatch: pytest.MonkeyPatch) -> list[str]:
    heard: list[str] = []
    for name, listeners in list(bot.extra_events.items()):
        spies = []
        for listener in listeners:

            async def spy(*_a: object, _id: str = f"{listener.__qualname__}", **_k: object) -> None:
                heard.append(_id)

            spies.append(spy)
        bot.extra_events[name] = spies
    for name in dir(type(bot)):
        if name.startswith("on_") and name.removeprefix("on_") not in _NOT_A_SERVER_EVENT:

            async def own(*_a: object, _id: str = f"DaimonBot.{name}", **_k: object) -> None:
                heard.append(_id)

            monkeypatch.setattr(bot, name, own)
    return heard


async def _settle(bot: DaimonBot) -> None:
    if bot._gate_tasks:  # pyright: ignore[reportPrivateUsage]
        await asyncio.gather(*bot._gate_tasks)  # pyright: ignore[reportPrivateUsage]
    for _ in range(10):
        await asyncio.sleep(0)


async def _world(sm: async_sessionmaker[AsyncSession]) -> None:
    refused = await provision_workspace(sm, str(_REFUSED))
    await set_provision_status(sm, tenant_id=refused.tenant_id, archive=True)
    await provision_workspace(sm, str(_LIVE))
    listed = await provision_workspace(sm, str(_LISTED))
    await set_provision_status(sm, tenant_id=listed.tenant_id, archive=True)


async def test_the_bot_finds_listeners_of_every_kind(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    bot = _bot(db_session_factory, (str(_LISTED),))
    await _load_cogs(bot)
    events = _the_events_the_bot_listens_to(bot)
    # A message, a reaction, an interaction, and the bot's own member and channel events.
    assert {"message", "raw_reaction_add", "interaction", "member_join", "thread_create"} <= events
    assert any(c.endswith("Cog") for c in (type(c).__name__ for c in bot.cogs.values()))


async def test_no_listener_hears_a_refused_server_but_a_live_one_is_heard(
    db_session_factory: async_sessionmaker[AsyncSession], monkeypatch: pytest.MonkeyPatch
) -> None:
    await _world(db_session_factory)
    bot = _bot(db_session_factory, (str(_LISTED),))
    await _load_cogs(bot)
    events = sorted(_the_events_the_bot_listens_to(bot))
    heard = _spy_on_every_listener(bot, monkeypatch)
    for guild_id in (_REFUSED, _NEVER_SEEN):
        for event in events:
            bot.dispatch(event, *_subject(event, guild_id))
        await _settle(bot)
        assert heard == [], f"server {guild_id} was heard by {sorted(set(heard))}"
    for event in events:
        bot.dispatch(event, *_subject(event, _LIVE))
        bot.dispatch(event, *_subject(event, _LISTED))
    await _settle(bot)
    # Every kind of listener, in a live server and a listed one, is reached.
    assert len(heard) >= 2 * len(events)


async def test_a_retire_takes_effect_at_the_next_event(
    db_session_factory: async_sessionmaker[AsyncSession], monkeypatch: pytest.MonkeyPatch
) -> None:
    live = await provision_workspace(db_session_factory, str(_LIVE))
    bot = _bot(db_session_factory, (str(_LISTED),))
    await _load_cogs(bot)
    heard = _spy_on_every_listener(bot, monkeypatch)
    bot.dispatch("message", *_subject("message", _LIVE))
    await _settle(bot)
    assert heard
    heard.clear()
    await set_provision_status(db_session_factory, tenant_id=live.tenant_id, archive=True)
    bot.dispatch("message", *_subject("message", _LIVE))
    await _settle(bot)
    assert heard == []


async def test_no_list_means_no_read_and_no_delay(
    db_session_factory: async_sessionmaker[AsyncSession], monkeypatch: pytest.MonkeyPatch
) -> None:
    bot = _bot(db_session_factory, None)
    await _load_cogs(bot)
    heard = _spy_on_every_listener(bot, monkeypatch)
    bot.dispatch("message", *_subject("message", _NEVER_SEEN))
    assert not bot._gate_tasks  # pyright: ignore[reportPrivateUsage]
    await _settle(bot)
    assert heard, "with no list the event is handed to the listeners at once"


async def test_a_failed_read_is_silent_for_an_unlisted_server_and_never_for_a_listed_one(
    db_session_factory: async_sessionmaker[AsyncSession], monkeypatch: pytest.MonkeyPatch
) -> None:
    bot = _bot(db_session_factory, (str(_LISTED),))
    await _load_cogs(bot)
    heard = _spy_on_every_listener(bot, monkeypatch)

    def broken() -> None:
        raise ConnectionError("pool gone")

    bot.runtime = SimpleNamespace(**{**bot.runtime.__dict__, "sessionmaker": broken})  # type: ignore[assignment]
    bot.dispatch("message", *_subject("message", _LIVE))
    await _settle(bot)
    assert heard == []
    bot.dispatch("message", *_subject("message", _LISTED))
    await _settle(bot)
    assert heard


def _interaction_payload(guild_id: int, kind: int, **data: Any) -> dict[str, Any]:
    return {
        "id": "1",
        "application_id": "999",
        "type": kind,
        "token": "t",
        "version": 1,
        "guild_id": str(guild_id),
        "channel_id": "5",
        "data": data,
        "locale": "en-US",
        "app_permissions": "0",
        "authorizing_integration_owners": {},
        "context": 0,
        "attachment_size_limit": 8388608,
        "entitlements": [],
        "member": {
            "user": {"id": "7", "username": "u", "discriminator": "0", "avatar": None},
            "roles": [],
            "permissions": "0",
            "joined_at": "2020-01-01T00:00:00+00:00",
            "deaf": False,
            "mute": False,
            "flags": 0,
        },
    }


_KINDS = {
    "command": (2, {"id": "1", "name": "help", "type": 1}),
    "button on an old card": (3, {"custom_id": "old", "component_type": 2}),
    "new": (2, {"id": "2", "name": "new", "type": 1}),
}


@pytest.mark.parametrize("kind", sorted(_KINDS))
async def test_an_interaction_from_a_refused_server_gets_one_card_and_runs_nothing(
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
    kind: str,
) -> None:
    await _world(db_session_factory)
    bot = _bot(db_session_factory, (str(_LISTED),))
    await _load_cogs(bot)
    sent = AsyncMock()
    monkeypatch.setattr(discord.InteractionResponse, "send_message", sent)
    ran = AsyncMock()
    monkeypatch.setattr(bot.tree, "_from_interaction", ran)
    monkeypatch.setattr(bot._connection._view_store, "dispatch_view", ran)  # pyright: ignore[reportPrivateUsage]
    heard = _spy_on_every_listener(bot, monkeypatch)
    code, data = _KINDS[kind]
    bot._connection.parsers["INTERACTION_CREATE"](  # pyright: ignore[reportPrivateUsage]
        _interaction_payload(_REFUSED, code, **data)
    )
    await _settle(bot)
    ran.assert_not_called()
    assert heard == []
    assert sent.await_count == 1
    from daimon.core.discord_card import component_text

    assert _NOT_REGISTERED in "\n".join(
        component_text(sent.call_args.kwargs["view"].to_components())
    )


async def test_privacy_is_still_answered_in_a_refused_server(
    db_session_factory: async_sessionmaker[AsyncSession], monkeypatch: pytest.MonkeyPatch
) -> None:
    await _world(db_session_factory)
    bot = _bot(db_session_factory, (str(_LISTED),))
    await _load_cogs(bot)
    sent = AsyncMock()
    monkeypatch.setattr(discord.InteractionResponse, "send_message", sent)
    ran = AsyncMock()
    monkeypatch.setattr(bot.tree, "_from_interaction", ran)
    bot._connection.parsers["INTERACTION_CREATE"](  # pyright: ignore[reportPrivateUsage]
        _interaction_payload(_REFUSED, 2, id="3", name="privacy", type=1)
    )
    await _settle(bot)
    ran.assert_called_once()
    sent.assert_not_called()


def _count_reads(bot: DaimonBot, monkeypatch: pytest.MonkeyPatch) -> list[float]:
    from daimon.adapters.discord import bot as bot_module

    reads: list[float] = []
    real = bot_module.get_tenant_liveness

    async def counted(*args: Any, **kwargs: Any) -> Any:
        reads.append(0.0)
        return await real(*args, **kwargs)

    # patch-ok: the real read still runs; the wrapper only counts it.
    monkeypatch.setattr(bot_module, "get_tenant_liveness", counted)
    return reads


async def test_an_event_nobody_listens_to_costs_no_read_and_no_queue_entry(
    db_session_factory: async_sessionmaker[AsyncSession], monkeypatch: pytest.MonkeyPatch
) -> None:
    await _world(db_session_factory)
    bot = _bot(db_session_factory, (str(_LISTED),))
    await _load_cogs(bot)
    reads = _count_reads(bot, monkeypatch)
    for guild_id in (_REFUSED, _LIVE, _NEVER_SEEN):
        for event in ("typing", "raw_typing", "message_delete", "voice_state_update"):
            bot.dispatch(event, *_subject(event, guild_id))
    assert not bot._gate_tasks  # pyright: ignore[reportPrivateUsage]
    await _settle(bot)
    assert reads == []


async def test_a_slow_read_for_a_message_does_not_delay_an_interaction(
    db_session_factory: async_sessionmaker[AsyncSession], monkeypatch: pytest.MonkeyPatch
) -> None:
    await _world(db_session_factory)
    bot = _bot(db_session_factory, (str(_LISTED),))
    await _load_cogs(bot)
    from daimon.adapters.discord import bot as bot_module

    release = asyncio.Event()
    started = asyncio.Event()
    real = bot_module.get_tenant_liveness
    first = True

    async def slow_once(*args: Any, **kwargs: Any) -> Any:
        nonlocal first
        if first:
            first = False
            started.set()
            await release.wait()
        return await real(*args, **kwargs)

    # patch-ok: the real read still runs; only the first one is held back.
    monkeypatch.setattr(bot_module, "get_tenant_liveness", slow_once)
    heard = _spy_on_every_listener(bot, monkeypatch)
    ran = AsyncMock()
    monkeypatch.setattr(bot.tree, "_from_interaction", ran)
    bot.dispatch("message", *_subject("message", _LIVE))
    await asyncio.wait_for(started.wait(), 5)
    bot._connection.parsers["INTERACTION_CREATE"](  # pyright: ignore[reportPrivateUsage]
        _interaction_payload(_LIVE, 2, id="1", name="help", type=1)
    )
    for _ in range(200):
        if ran.await_count or ran.call_count:
            break
        await asyncio.sleep(0.01)
    assert ran.call_count == 1, "the command ran while the message's read was still held"
    assert not [h for h in heard if h.endswith("on_message")], "the message still waits"
    release.set()
    await _settle(bot)
    assert [h for h in heard if h.endswith("on_message")], "then it is delivered"


async def test_startup_replay_skips_a_refused_server_and_still_reads_a_live_one(
    db_session_factory: async_sessionmaker[AsyncSession], monkeypatch: pytest.MonkeyPatch
) -> None:
    from daimon.adapters.discord import bot as bot_module
    from daimon.core.config import DiscordSettings
    from pydantic import SecretStr

    await _world(db_session_factory)
    bot = _bot(db_session_factory, (str(_LISTED),))
    bot.runtime.settings.discord = DiscordSettings(
        bot_token=SecretStr("t"), startup_replay_minutes=5
    )
    for guild_id in (_REFUSED, _NEVER_SEEN, _LIVE):
        bot._connection._guilds[guild_id] = SimpleNamespace(id=guild_id)  # pyright: ignore[reportPrivateUsage]
    scanned: list[str] = []

    async def channels(_session: Any, *, tenant_id: Any, **_k: Any) -> list[Any]:
        scanned.append(str(tenant_id))
        return []

    # patch-ok: records which servers the replay looks at; it returns no history.
    monkeypatch.setattr(bot_module, "replay_channels", channels)
    await bot._replay_missed_messages()  # pyright: ignore[reportPrivateUsage]
    from daimon.core.ma_identity import derive_tenant_uuid

    assert scanned == [str(derive_tenant_uuid(platform="discord", workspace_id=str(_LIVE)))]


async def test_on_ready_saves_channel_names_only_for_served_servers(
    db_session_factory: async_sessionmaker[AsyncSession], monkeypatch: pytest.MonkeyPatch
) -> None:
    from daimon.adapters.discord import bot as bot_module

    await _world(db_session_factory)
    bot = _bot(db_session_factory, (str(_LISTED),))
    saved: list[int] = []
    # patch-ok: records which servers get their channel names saved.
    monkeypatch.setattr(
        bot_module,
        "remember_guild_channels",
        lambda _sm, *, guild_id, channels: saved.append(guild_id),
    )
    for guild_id in (_REFUSED, _NEVER_SEEN, _LIVE):
        bot._connection._guilds[guild_id] = SimpleNamespace(id=guild_id, channels=[])  # pyright: ignore[reportPrivateUsage]
    await bot._remember_served_channels()  # pyright: ignore[reportPrivateUsage]
    assert saved == [_LIVE]


async def test_with_no_list_the_helper_reads_nothing(
    db_session_factory: async_sessionmaker[AsyncSession], monkeypatch: pytest.MonkeyPatch
) -> None:
    bot = _bot(db_session_factory, None)
    reads = _count_reads(bot, monkeypatch)
    assert await bot.serves_now(_NEVER_SEEN)
    assert reads == []


@pytest.mark.parametrize("retired", [False, True], ids=["archived", "retired"])
async def test_the_bot_leaving_an_already_archived_refused_server_keeps_its_clock(
    db_session_factory: async_sessionmaker[AsyncSession], retired: bool
) -> None:
    from daimon.core.stores.tenants import get_tenant

    await _world(db_session_factory)
    from daimon.core.ma_identity import derive_tenant_uuid

    tenant_id = derive_tenant_uuid(platform="discord", workspace_id=str(_REFUSED))
    if retired:
        await _mark_retired(db_session_factory, tenant_id)
    async with db_session_factory() as session:
        before = await get_tenant(session, tenant_id)
    bot = _bot(db_session_factory, (str(_LISTED),))
    bot._member_sync.removed = AsyncMock()  # type: ignore[method-assign]  # pyright: ignore[reportPrivateUsage]
    await bot.on_guild_remove(SimpleNamespace(id=_REFUSED, name="gone"))  # type: ignore[arg-type]
    async with db_session_factory() as session:
        after = await get_tenant(session, tenant_id)
    assert before is not None and after is not None
    assert (after.archived_at, after.retired_at) == (before.archived_at, before.retired_at)


@pytest.mark.parametrize(
    "thread_id", ["123", f"dm:{uuid.uuid4()}", "channel:456"], ids=["thread", "private", "channel"]
)
async def test_a_wake_in_an_archived_server_opens_nothing_and_is_pushed_back(
    db_session_factory: async_sessionmaker[AsyncSession], thread_id: str
) -> None:
    from daimon.core.ma_identity import derive_tenant_uuid

    await _world(db_session_factory)
    bot = _bot(db_session_factory, None)  # no list: an archived server gets no new post either
    bot.get_channel = lambda _id: pytest.fail("the thread must not be opened")  # type: ignore[assignment]
    private = AsyncMock()
    scoped = AsyncMock()
    bot._go_on_in_private = private  # type: ignore[method-assign]  # pyright: ignore[reportPrivateUsage]
    bot._open_scope_timers = scoped  # type: ignore[method-assign]  # pyright: ignore[reportPrivateUsage]
    wake = SimpleNamespace(
        tenant_id=derive_tenant_uuid(platform="discord", workspace_id=str(_REFUSED)),
        thread_id=thread_id,
        parent_channel_id="1",
        requester_account_id=None,
    )
    assert await bot._open_wake_thread(wake) is False  # type: ignore[arg-type]  # pyright: ignore[reportPrivateUsage]
    private.assert_not_called()
    scoped.assert_not_called()


async def _mark_retired(
    sessionmaker: async_sessionmaker[AsyncSession], tenant_id: uuid.UUID
) -> None:
    """Mark an archived workspace retired, as `daimon tenants retire` does when it finishes."""
    async with sessionmaker.begin() as session:
        await session.execute(
            text("UPDATE tenants SET retired_at = now() WHERE id = :id"), {"id": tenant_id}
        )
