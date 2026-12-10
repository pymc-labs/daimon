"""The copy worker against the stand-in, for the booted demo and the tests: a made-up
credential, never the deployment's.

The worker sends every request to Discord's fixed address (`DISCORD_API`); no setting changes
it. This launcher gives the worker a transport that sends each request to the stand-in
instead, with `STANDIN_TOKEN`. It never loads the deployment's settings, so a configured bot
token is never read, and its transport refuses, before anything leaves, a request for any host
but Discord's or one carrying any other credential.

    python -m daimon.testing.discord_standin.launcher <store url> <stand-in url> [--once]
        [--every SECONDS] [--lease SECONDS]
    python -m daimon.testing.discord_standin.launcher <store url> <stand-in url>
        --start GUILD [--exclude ROOM ...]

Without `--once` the worker runs as the service does (`daimon.data.service.run_service`): it
reports a heartbeat, idles `--every` seconds when nothing is due, and on SIGINT or SIGTERM
stops as the service stops, giving its lease back. `--once` is a single pass: runs until
nothing is due, each run's end printed.

`--lease` shortens the lease each run takes and renews, so a worker killed mid-room frees its
source within seconds instead of the product's ten minutes. `--start` does what `daimon
sources start --guild GUILD` does, through the same transport, and prints its lines: it reads
the server's rooms and enqueues its copy, which the worker then makes. The command itself
cannot reach the stand-in, since it sends to Discord's address with the deployment's token.
"""

from __future__ import annotations

import argparse
import asyncio
import signal
from collections.abc import Mapping
from datetime import timedelta
from typing import Final, Literal

import httpx
from daimon.core.config import Settings
from daimon.core.errors import DaimonError
from daimon.core.logging_setup import configure_logging
from daimon.core.ma_identity import discord_workspace
from daimon.core.platform_groups import DISCORD_API
from daimon.data.copy import LEASE, ProviderKind, Runner, Store, Worker
from daimon.data.runners import RUNNERS
from daimon.data.service import run_service
from daimon.data.sources.commands import Place, start
from pydantic import SecretStr
from sqlalchemy.ext.asyncio import AsyncEngine, create_async_engine

#: The launcher's only credential: made up, and known to be.
STANDIN_TOKEN: Final = "standin-made-up-credential"
DISCORD_HOST: Final = httpx.URL(DISCORD_API).host


class NotForStandIn(DaimonError):
    """A request the launcher will not send: not for Discord, or with another credential."""

    code: Literal["not_for_standin"] = "not_for_standin"


class ToStandIn(httpx.AsyncBaseTransport):
    """What the worker addressed to Discord, sent to the stand-in at `base` instead."""

    def __init__(self, base: str, inner: httpx.AsyncBaseTransport | None = None) -> None:
        self.base: httpx.URL = httpx.URL(base)
        self.inner: httpx.AsyncBaseTransport = inner or httpx.AsyncHTTPTransport()

    async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
        if request.url.host != DISCORD_HOST:
            raise NotForStandIn("not a request for Discord")
        if request.headers.get("Authorization") != f"Bot {STANDIN_TOKEN}":
            raise NotForStandIn("only the launcher's made-up credential goes to the stand-in")
        request.url = request.url.copy_with(
            scheme=self.base.scheme, host=self.base.host, port=self.base.port
        )
        request.headers["Host"] = request.url.netloc.decode()
        return await self.inner.handle_async_request(request)

    async def aclose(self) -> None:
        await self.inner.aclose()


def standin_settings(store_url: str) -> Settings:
    """Made-up settings, never the environment's: the store, the made-up credential as the
    bot's token, and Server history on for the deployment (a workspace's own row still decides for
    it)."""
    return Settings.model_validate(
        {
            "database": {"url": store_url},
            "data_store": {"url": store_url},
            "discord": {"bot_token": STANDIN_TOKEN},
            "features": {"server_history": "on", "addon_tools": "on"},
        }
    )


def standin_worker(
    engine: AsyncEngine,
    standin: str,
    *,
    settings: Settings | None = None,
    inner: httpx.AsyncBaseTransport | None = None,
    runners: Mapping[ProviderKind, Runner] = RUNNERS,
    lease_for: timedelta = LEASE,
) -> Worker:
    """The worker over the stand-in at `standin`, with the made-up credential, taking and
    renewing each lease for `lease_for`."""
    store = Store(engine, settings or standin_settings(str(engine.url)), lease_for=lease_for)
    transport = ToStandIn(standin, inner)
    return Worker(store, SecretStr(STANDIN_TOKEN), transport=transport, runners=runners, idle=0.0)


async def serve(
    store_url: str, standin: str, *, every: float, once: bool, lease_for: timedelta = LEASE
) -> None:
    """Run the worker until nothing is due (`once`), or as the service, idling `every` seconds,
    until SIGINT or SIGTERM."""
    engine = create_async_engine(store_url)
    settings = standin_settings(store_url)
    worker = standin_worker(engine, standin, settings=settings, lease_for=lease_for)
    worker.idle = every
    try:
        if once:
            while (end := await worker.once()) != "idle":
                print(end, flush=True)
            print(end, flush=True)
            return
        configure_logging("INFO")
        stop = asyncio.Event()
        for sig in (signal.SIGINT, signal.SIGTERM):
            asyncio.get_running_loop().add_signal_handler(sig, stop.set)
        await run_service(engine, worker, stop)
    finally:
        await engine.dispose()


async def start_copy(store_url: str, standin: str, guild: str, exclude: list[str]) -> list[str]:
    """`daimon sources start --guild <guild>`'s lines, its requests sent to the stand-in."""
    engine = create_async_engine(store_url)
    try:
        place = Place(discord_workspace(guild), guild)
        settings = standin_settings(store_url)
        return await start(settings, place, engine, exclude, transport=ToStandIn(standin))
    finally:
        await engine.dispose()


class _Args(argparse.Namespace):
    """Parsed arguments: annotations only, so argparse fills in every default."""

    store_url: str
    standin: str
    every: float
    once: bool
    lease: float
    start: str | None
    exclude: list[str]


def main() -> None:
    parser = argparse.ArgumentParser(prog="python -m daimon.testing.discord_standin.launcher")
    parser.add_argument("store_url", help="the data store, as the store's login")
    parser.add_argument("standin", help="the stand-in's address, such as http://127.0.0.1:8765")
    parser.add_argument("--every", type=float, default=5.0, help="seconds between idle passes")
    parser.add_argument("--once", action="store_true", help="stop when nothing is due")
    parser.add_argument(
        "--lease", type=float, default=LEASE.total_seconds(), help="seconds a run's lease lasts"
    )
    parser.add_argument("--start", metavar="GUILD", help="start the server's copy, then exit")
    parser.add_argument("--exclude", action="append", default=[], help="a room to leave out")
    args = parser.parse_args(namespace=_Args())
    if args.start is not None:
        for line in asyncio.run(start_copy(args.store_url, args.standin, args.start, args.exclude)):
            print(line)
        return
    lease_for = timedelta(seconds=args.lease)
    asyncio.run(
        serve(args.store_url, args.standin, every=args.every, once=args.once, lease_for=lease_for)
    )


if __name__ == "__main__":
    main()
