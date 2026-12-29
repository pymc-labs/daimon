"""The facts a notice gives: which server, which thing, when and why, one a line.

A notice that reaches a person outside the place it is about (a direct message, an inbox)
says where it comes from, since they may be in several servers.
"""

from __future__ import annotations

from datetime import UTC, datetime

from daimon.core.stores.domain import ChatPlatform

__all__ = ["fact_lines", "moment"]


def fact_lines(*facts: tuple[str, str | None]) -> str:
    """`Server: Acme`, one fact a line; a fact nobody knows is left out."""
    return "\n".join(f"{name}: {value}" for name, value in facts if value)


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
