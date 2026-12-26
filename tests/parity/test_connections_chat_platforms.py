"""Executable record: Connections is on every chat platform.

The feature and every chat tool of it are served on Discord, Slack and Teams, each with its own
cards, and no web route of it names a platform it is not on.
"""

from __future__ import annotations

import importlib.util
from pathlib import Path

from daimon.core.capability_tools import CAPABILITY_TOOLS
from daimon.core.features.registry import FEATURES
from daimon.core.features.tool_gate import CONNECTION_KEYS
from daimon.core.stores.domain import CHAT_PLATFORMS

from .test_web_chat_parity import (
    _load,  # pyright: ignore[reportPrivateUsage]
    _tools,  # pyright: ignore[reportPrivateUsage]
)


def test_the_feature_and_every_chat_tool_of_it_cover_every_chat_platform() -> None:
    for key in CONNECTION_KEYS:
        assert FEATURES[key].platforms == {*CHAT_PLATFORMS, "web"}, "and the web app's chat"
    served = _tools()
    for name in sorted(CAPABILITY_TOOLS["connections"]):
        assert served[name] == set(CHAT_PLATFORMS), f"{name} is served on {sorted(served[name])}"


def test_no_web_route_of_it_names_a_platform_it_is_not_on() -> None:
    rows = {
        route: row
        for route, row in _load()["routes"].items()
        if row.get("tool") in CAPABILITY_TOOLS["connections"]
    }
    assert rows, "the web routes of Connections map to its chat tools"
    for route, row in rows.items():
        assert "not_on" not in row, route


#: The module of each port that starts its delivery poller.
_POLLERS = {"discord": "bot", "slack": "app", "teams": "http_service"}


def _source(module: str) -> str:
    spec = importlib.util.find_spec(module)
    assert spec is not None and spec.origin is not None, f"{module} exists"
    return Path(spec.origin).read_text()


def test_every_chat_platform_has_the_cards_of_it() -> None:
    """The request card, the card a task asks its owner with, and the notice that it lost the
    connection go out through the one round of the core and are pressed through each port's own
    cards."""
    for platform in CHAT_PLATFORMS:
        sends = _source(f"daimon.adapters.{platform}.{_POLLERS[platform]}")
        assert "connection_chat_cards.follower(" in sends, f"{platform} sends them"
        takes = _source(f"daimon.adapters.{platform}.connection_cards")
        assert "chat_cards.press" in takes, f"{platform} takes the press"
