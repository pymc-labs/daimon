"""``python -m daimon.adapters.discord`` entrypoint."""

from __future__ import annotations

import asyncio
import contextlib
import os
import signal
from datetime import UTC, datetime
from typing import cast

import structlog
from daimon.adapters.discord.bot import DaimonBot
from daimon.adapters.discord.confirm_click import start_confirm_click_server
from daimon.adapters.discord.runtime import build_runtime
from daimon.core.config import load_settings
from daimon.core.door_registration import door_declaration_digests
from daimon.core.health import start_liveness_responder
from daimon.core.logging_setup import configure_logging, mark_shutting_down
from daimon.core.observability import init_sentry
from daimon.core.process_owner import HardExit
from daimon.core.runtime_health import runtime_health
from daimon.core.stores import audience_facts as audience_store
from daimon.core.stores import workspace_members as members_store
from daimon.core.stores.worker_ownership import OWNER_HARD_EXIT_S
from sentry_sdk.integrations.asyncio import AsyncioIntegration
from sqlalchemy.ext.asyncio import AsyncEngine

import discord

log = structlog.get_logger()

# Closing the gateway takes well under a second; past this the lease is left to
# drop with the owner connection, and the successor waits on liveness instead.
GATEWAY_CLOSE_WAIT_S = 30


async def drain_on_owner_loss(bot: DaimonBot, hard_exit: HardExit) -> None:
    await bot.runtime.ownership_lost.wait()
    hard_exit.begin(OWNER_HARD_EXIT_S)  # the message pass can notice a loss before the guard
    try:
        await bot._drain_and_close()  # pyright: ignore[reportPrivateUsage]  # entrypoint owns shutdown
    finally:
        # Cancellation cleanup can leave a task running after close(). The
        # heartbeat grace includes this hard exit deadline.
        hard_exit.now()


async def connect_gateway(bot: DaimonBot, token: str) -> None:
    """Connect to the gateway, and connect again without the Server Members intent when
    the application has not enabled it.

    Member lists then stay unloaded, so web access falls back to what each sign-in
    proves, as it does before a list first loads. Lists loaded while the intent was on
    are cleared and the room facts become unknown, since no event would keep them current.
    A missing Message Content intent is still fatal: the bot cannot read mentions without it.
    """
    try:
        await bot.start(token)
    except discord.PrivilegedIntentsRequired:
        if not bot.intents.members:
            raise
        log.warning("discord.members_intent_missing")
        intents = bot.intents
        intents.members = False
        async with bot.runtime.sessionmaker.begin() as session:
            await members_store.clear_platform_lists(session, platform="discord")
            # Without the member events no room fact stays current.
            await audience_store.mark_all_unknown(session, now=datetime.now(UTC))
        # discord.py has no setter, and a new client would lose this one's wiring.
        bot._connection._intents = intents  # pyright: ignore[reportPrivateUsage]
        await bot.connect()


async def start_when_leased(
    bot: DaimonBot, token: str, *, stop: asyncio.Event, started: asyncio.Event
) -> None:
    """Connect to the gateway only once this process holds the gateway lease.

    A second process on the same database is fully warm but idle here; the first
    one releases the lease after closing its gateway.
    `stop` ends the wait without touching the lease; `started` is set the moment
    the gateway connection begins, so a later stop must drain instead.
    """
    lease = bot.runtime.gateway_lease
    if lease is not None:
        acquire = asyncio.create_task(
            lease.acquire(bot.runtime.ownership_lost), name="discord.gateway_lease"
        )
        stopper = asyncio.create_task(stop.wait(), name="discord.gateway_wait_stop")
        try:
            await asyncio.wait({acquire, stopper}, return_when=asyncio.FIRST_COMPLETED)
        finally:
            stopper.cancel()
            if not acquire.done():
                acquire.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await acquire
        if acquire.cancelled():
            return
        acquire.result()
        if stop.is_set():
            await lease.release()
            return
    if stop.is_set():
        return
    started.set()
    try:
        await connect_gateway(bot, token)
    finally:
        # First of all: after an error no signal came, and the cleanup that follows waits.
        bot.stop_intake()
        # Here rather than in the drain task: bot.start returns once close()
        # is done, and the runtime then tears down the owner connection the
        # lease lives on. Released only after a clean close, so a successor
        # connects after this process has left the gateway; on ownership loss
        # the successor must wait for this process to stop being alive.
        if lease is not None and bot.is_closed() and await _gateway_closed(bot):
            await lease.release()


def stop_on_signal(bot: DaimonBot, stop: asyncio.Event, started: asyncio.Event) -> None:
    """Nothing new begins after this step, whenever the drain's own task first runs."""
    mark_shutting_down()
    stop.set()
    bot.stop_intake()
    # Before the gateway connection there is nothing to drain.
    if started.is_set():
        asyncio.create_task(bot._drain_and_close())  # pyright: ignore[reportPrivateUsage]  # entrypoint owns the bot lifecycle


async def _gateway_closed(bot: DaimonBot) -> bool:
    """Whether the close that `is_closed()` reports has finished, and cleanly.

    `is_closed()` turns true when closing starts, and `start()` can return while
    the drain task is still inside `close()`. `close()` is idempotent and waits
    for that close to finish (or re-raises its failure).
    """
    try:
        async with asyncio.timeout(GATEWAY_CLOSE_WAIT_S):
            await bot.close()
    except Exception as err:  # includes TimeoutError
        log.warning("discord.gateway_close_unconfirmed", error_type=type(err).__name__)
        return False
    return not bot.runtime.ownership_lost.is_set()


async def idle(hard_exit: HardExit, health_port: int = 8081) -> None:
    """Stay up without a bot, answering the health check, until stopped. An exit, even a
    clean one, is restarted for ever by the compose file, which always starts this service."""
    stopped = asyncio.Event()
    # Left first: the port waits for a health check that is still open, without a limit.
    async with await start_liveness_responder(health_port), hard_exit.leaving():
        # As a container's first process it ignores a SIGTERM it does not handle.
        with contextlib.suppress(NotImplementedError):
            asyncio.get_running_loop().add_signal_handler(signal.SIGTERM, stopped.set)
        await stopped.wait()


async def main(*, hard_exit: HardExit | None = None) -> None:
    """Serve until told to stop. `hard_exit` ends the process when a stop hangs."""
    hard_exit = hard_exit or HardExit()
    settings = load_settings()
    if settings.discord is None:
        log.info("discord adapter disabled", reason="no bot token")
        await idle(hard_exit)
        return
    # Configure the JSON log chain BEFORE the first log line so it takes effect.
    # This entrypoint owns the call site.
    configure_logging(settings.log.level, process="discord")
    log.info("door.declaration", receivers=door_declaration_digests(settings.mcp_identity))
    init_sentry(
        dsn=settings.sentry.dsn.get_secret_value() if settings.sentry.dsn else None,
        environment=settings.sentry.environment,
        process="discord",
        release=None,
        traces_sample_rate=settings.sentry.traces_sample_rate,
        integrations=[AsyncioIntegration()],
    )
    if settings.direct_message_policies:
        log.warning(
            "dm.env_policies_set",
            hint="stored access now decides; run `daimon dm import-policies` to move these",
        )
    async with hard_exit.leaving(), build_runtime(settings, hard_exit=hard_exit) as runtime:
        intents = discord.Intents.default()
        intents.message_content = True
        # Privileged: the member lists web access follows (member_sync). Dropped at
        # connect when the application has not enabled it (connect_gateway).
        intents.members = True
        bot = DaimonBot(runtime=runtime, intents=intents)
        bot.wake_poller_enabled = True
        loop = asyncio.get_running_loop()
        stop, started = asyncio.Event(), asyncio.Event()

        def on_signal() -> None:
            hard_exit.begin()
            stop_on_signal(bot, stop, started)

        for sig in (signal.SIGINT, signal.SIGTERM):
            with contextlib.suppress(NotImplementedError):
                loop.add_signal_handler(sig, on_signal)
        # OB-3 liveness responder on the loop asyncio.run() created (co-location is
        # the property that a hung loop fails the probe and Fly restarts us).
        health_server = await start_liveness_responder(settings.discord.health_port)
        # Staging test infrastructure; None unless switched on on a staging host.
        confirm_click_server = await start_confirm_click_server(bot, settings)
        log.info("starting_discord_bot")
        owner_drain = asyncio.create_task(
            drain_on_owner_loss(bot, hard_exit), name="discord.owner_loss_drain"
        )
        try:
            async with runtime_health(
                "discord",
                cast(AsyncEngine, runtime.sessionmaker.kw["bind"]),
                settings.observability.health_interval_s,
                lambda: (bot.turn_queue.in_flight(), bot.turn_queue.in_flight_max()),
            ):
                await start_when_leased(
                    bot,
                    settings.discord.bot_token.get_secret_value(),
                    stop=stop,
                    started=started,
                )
        finally:
            hard_exit.begin()  # an error came without a signal, and the steps below can hang
            owner_drain.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await owner_drain
            # An error can end the gateway without closing the client, and the runtime closes
            # the database next.
            await bot.close_record()
            health_server.close()
            await health_server.wait_closed()
            if confirm_click_server is not None:
                confirm_click_server.close()
                await confirm_click_server.wait_closed()


def run() -> None:
    asyncio.run(main(hard_exit=HardExit(os._exit)))


if __name__ == "__main__":
    run()
