"""Serve the stand-in: `python -m daimon.testing.discord_standin <port> [--end ISO] [--days N]
[--per-day N] [--rooms ID,ID]`, on 127.0.0.1 only."""

from __future__ import annotations

import argparse
from datetime import datetime

import uvicorn
from daimon.testing.discord_standin import WorldServer, make_app


class _Args(argparse.Namespace):
    port: int = 0
    end: str = ""
    days: int = 0
    per_day: int = 0
    rooms: str = ""


def main() -> None:
    parser = argparse.ArgumentParser(prog="python -m daimon.testing.discord_standin")
    parser.add_argument("port", type=int)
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
    )
    uvicorn.run(make_app(server), host="127.0.0.1", port=args.port, log_level="warning")


if __name__ == "__main__":
    main()
