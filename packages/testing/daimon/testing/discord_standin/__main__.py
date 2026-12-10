"""Serve the stand-in: `python -m daimon.testing.discord_standin <port> [--host HOST]
[--guild ID] [--end ISO] [--days N] [--per-day N] [--rooms ID,ID]`.

It listens on 127.0.0.1 unless `--host` names another address, as a container's own does
so the worker's container reaches it; publish its port on 127.0.0.1 only."""

from __future__ import annotations

import argparse
from datetime import datetime

import uvicorn
from daimon.testing.discord_standin import GUILD, WorldServer, make_app


class _Args(argparse.Namespace):
    """Parsed arguments: annotations only, so argparse fills in every default."""

    port: int
    host: str
    guild: str
    end: str
    days: int
    per_day: int
    rooms: str


def main() -> None:
    parser = argparse.ArgumentParser(prog="python -m daimon.testing.discord_standin")
    parser.add_argument("port", type=int)
    parser.add_argument("--host", default="127.0.0.1", help="the address to listen on")
    parser.add_argument("--guild", default=GUILD, help="the server's id")
    parser.add_argument("--end", default="2026-12-01T00:00:00+00:00", help="the last message's day")
    parser.add_argument("--days", type=int, default=30)
    parser.add_argument("--per-day", type=int, default=20)
    parser.add_argument("--rooms", default="", help="only these channel ids (default: all)")
    args = parser.parse_args(namespace=_Args())
    server = WorldServer(
        days=args.days,
        per_day=args.per_day,
        end=datetime.fromisoformat(args.end),
        rooms=args.rooms.split(",") if args.rooms else None,
        guild=args.guild,
    )
    # A request still held when it stops waits no more than a second.
    uvicorn.run(
        make_app(server),
        host=args.host,
        port=args.port,
        log_level="warning",
        timeout_graceful_shutdown=1,
    )


if __name__ == "__main__":
    main()
