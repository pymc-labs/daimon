"""Executable record: Connections works on Discord only.

A share names a person by their Discord user id, a request reaches admins as a card in a
Discord private message, and the forms for a key and a sign-in are Discord's. Slack and
Teams have no port of these, so the feature and every chat tool of it are Discord's alone,
and each web route of it says so in `web_chat_parity.json`. If another platform gains
Connections, update this record rather than delete it.
"""

from __future__ import annotations

from daimon.core.capability_tools import CAPABILITY_TOOLS
from daimon.core.features.registry import FEATURES

from .test_web_chat_parity import (
    _load,  # pyright: ignore[reportPrivateUsage]
    _tools,  # pyright: ignore[reportPrivateUsage]
)


def test_the_feature_and_every_chat_tool_of_it_are_discords_alone() -> None:
    assert FEATURES["connections"].platforms == frozenset({"discord"})
    served = _tools()
    for name in sorted(CAPABILITY_TOOLS["connections"]):
        assert served[name] == {"discord"}, f"{name} is served on {sorted(served[name])}"


def test_every_web_route_of_it_names_the_platforms_it_is_not_on() -> None:
    rows = {
        route: row
        for route, row in _load()["routes"].items()
        if row.get("tool") in CAPABILITY_TOOLS["connections"]
    }
    assert rows, "the web routes of Connections map to its chat tools"
    for route, row in rows.items():
        assert set(row.get("not_on", {})) == {"slack", "teams"}, route
