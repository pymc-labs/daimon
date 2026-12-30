"""The facts a notice gives: which server, which thing, when and why, one a line.

A notice that reaches a person outside the place it is about (a direct message, an inbox)
says where it comes from, since they may be in several servers.
"""

from __future__ import annotations

from datetime import UTC, datetime

from daimon.core.stores.domain import ChatPlatform

__all__ = ["brief", "fact_lines", "moment", "small_line", "thing_in", "with_server"]


def fact_lines(*facts: tuple[str, str | None]) -> str:
    """`Server: Acme`, one fact a line; a fact nobody knows is left out."""
    return "\n".join(f"{name}: {value}" for name, value in facts if value)


def with_server(text: str, server: str | None) -> str:
    """`text`, then the server it is about; just `text` when that is not known."""
    where = fact_lines(("Server", server))
    return f"{text}\n\n{where}" if where else text


def brief(text: str, limit: int = 60) -> str:
    """`text` on one line, cut at a word and ended with `…` when it is longer than `limit`.

    For a thing that has no name of its own (a watch, a timer), named by what it is for.
    """
    words = " ".join(text.split())
    if len(words) <= limit:
        return words
    return words[: limit - 1].rsplit(" ", 1)[0] + "…"


def thing_in(thing: str, server: str | None) -> str:
    """`Morning report in Acme`; just the thing when the server is not known."""
    return f"{thing} in {server}" if server else thing


def small_line(thing: str, server: str | None) -> str:
    """The Discord small line above what an agent wrote: `-# Morning report in Acme`."""
    return f"-# {thing_in(thing, server)}"


def moment(at: datetime, platform: ChatPlatform) -> str:
    """The exact time. Discord and Slack show their markup in the reader's own time zone;
    Teams reads UTC."""
    stamp = int(at.timestamp())
    utc = f"{at.astimezone(UTC):%Y-%m-%d %H:%M} UTC"
    if platform == "discord":
        return f"<t:{stamp}:f>"
    if platform == "slack":
        return f"<!date^{stamp}^{{date_short_pretty}} at {{time}}|{utc}>"
    return utc
