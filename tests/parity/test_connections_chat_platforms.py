"""Executable record: Connections is on every chat platform, and Teams has no cards yet.

The feature and every chat tool of it are served on Discord, Slack and Teams, and no web route
of it names a platform it is not on. Teams has the tools, but not yet the request card, the key
form or the member sync: that gap is recorded here, to be deleted with the port.
"""

from __future__ import annotations

import importlib.util

from daimon.core.capability_tools import CAPABILITY_TOOLS
from daimon.core.features.registry import FEATURES
from daimon.core.stores.domain import CHAT_PLATFORMS

from .test_web_chat_parity import (
    _load,  # pyright: ignore[reportPrivateUsage]
    _tools,  # pyright: ignore[reportPrivateUsage]
)

#: The modules a platform has when it has a port of Connections.
_PORT = {
    "discord": "daimon.adapters.discord.connection_cards",
    "slack": "daimon.adapters.slack.connection_cards",
}


def test_the_feature_and_every_chat_tool_of_it_cover_every_chat_platform() -> None:
    assert FEATURES["connections"].platforms == frozenset(CHAT_PLATFORMS)
    assert FEATURES["agent_connections"].platforms == frozenset(CHAT_PLATFORMS)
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


def test_teams_has_no_cards_of_it_yet() -> None:
    ported = {p for p, module in _PORT.items() if importlib.util.find_spec(module) is not None}
    assert ported == set(_PORT), "Discord and Slack each have their cards"
    assert importlib.util.find_spec("daimon.adapters.teams.connection_cards") is None
