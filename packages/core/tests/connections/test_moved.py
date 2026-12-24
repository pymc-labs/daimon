"""What an agent's definition said of each tool of a server, read once for whoever needs it."""

from __future__ import annotations

from typing import Any

import pytest
from daimon.core.connections.moved import Level, Said, said, terms
from daimon.core.stores.connections import asks_for

RUN: dict[str, Any] = {"enabled": True, "permission_policy": {"type": "always_allow"}}
ASK: dict[str, Any] = {"enabled": True, "permission_policy": {"type": "always_ask"}}
OFF: dict[str, Any] = {**RUN, "enabled": False}


@pytest.mark.parametrize(
    ("default", "tool", "level", "others"),
    [(RUN, ASK, "ask", "run"), (ASK, RUN, "run", "ask"), (RUN, OFF, "off", "run")],
)
def test_a_tool_has_its_own_level_and_the_rest_the_servers(
    default: dict[str, Any], tool: dict[str, Any], level: Level, others: Level
) -> None:
    what = said({"toolsets": [{"default_config": default, "configs": [{"name": "t", **tool}]}]})
    assert (what.level("t"), what.level("any other")) == (level, others), "one level per tool"

    changes, asks = terms(what, late=False, asked=True)
    assert changes == "allowed", "whoever could use it still can"
    assert [asks_for(asks, name) for name in ("t", "any other")] == [
        level == "ask",
        others == "ask",
    ], "what asked a person before still does"
    assert terms(what, late=True, asked=False) == ("ask", ()), "a server nobody reviewed"


@pytest.mark.parametrize("toolsets", [[], [{}, {}]])
def test_a_server_whose_tools_the_provider_left_out_has_none_on(toolsets: list[object]) -> None:
    assert said({"toolsets": toolsets}) == Said({}, "off"), "as the provider reads it"
