"""What an agent's definition and rules said of each tool of a server becomes its level."""

from __future__ import annotations

from collections.abc import Sequence
from typing import Any

import pytest
from daimon.core.connections.moved import Safety, Said, level, said, same_terms
from daimon.core.stores.connection_moves import MoveRow
from daimon.core.stores.connections import Level
from daimon.core.tool_safety import ResolvedAgentToolRule, ToolSafetyPolicy
from daimon.testing.shared_connections import moved_row

RUN: dict[str, Any] = {"enabled": True, "permission_policy": {"type": "always_allow"}}
ASK: dict[str, Any] = {"enabled": True, "permission_policy": {"type": "always_ask"}}
OFF: dict[str, Any] = {**RUN, "enabled": False}


def _row(
    default: dict[str, Any] = RUN, tools: dict[str, dict[str, Any]] | None = None, **safety: Any
) -> MoveRow:
    configs = [{"name": name, **config} for name, config in (tools or {}).items()]
    safety = {"policy": ToolSafetyPolicy(enabled=True)} | safety
    entry = {"toolsets": [{"default_config": default, "configs": configs}]}
    return moved_row(entry=entry, safety=Safety(**safety).model_dump(mode="json"))


@pytest.mark.parametrize("toolsets", [[], [{}, {}]])
def test_a_server_whose_tools_the_provider_left_out_has_none_on(toolsets: list[object]) -> None:
    assert said({"toolsets": toolsets}) == Said({}, "off"), "as the provider reads it"


def _rule(kind: Any) -> ResolvedAgentToolRule:
    return ResolvedAgentToolRule(rule=kind, scope="chat")


@pytest.mark.parametrize(
    ("rows", "tool", "expected"),
    [
        ([_row(tools={"get_page": OFF})], "get_page", "none"),
        ([_row(ASK, {"get_page": RUN}, asked=True)], "get_page", "full"),
        ([_row(ASK, asked=True)], "get_page", "ask"),
        ([_row(ASK)], "get_page", "full"),  # Daimon's own rules answered it on Claude
        ([_row()], "get_page", "full"),
        ([_row()], "delete_page", "ask"),
        ([_row(policy=ToolSafetyPolicy())], "delete_page", "full"),
        (
            [_row(policy=ToolSafetyPolicy(enabled=True, denied=("docs/get_page",)))],
            "get_page",
            "ask",
        ),
        ([_row(rules={"get_page": _rule("deny")})], "get_page", "none"),
        ([_row(rules={"*": _rule("ask")})], "get_page", "ask"),
        ([_row(OFF), _row()], "get_page", "full"),
        ([_row(OFF), _row(OFF)], "get_page", "none"),
        ([_row(ASK, asked=True), _row()], "get_page", "ask"),
    ],
)
def test_a_tool_does_no_more_than_it_did(
    rows: Sequence[MoveRow], tool: str, expected: Level
) -> None:
    assert level(rows, tool, None) == expected


@pytest.mark.parametrize("named", ["docs/create_page", "docs", "*"])
def test_a_write_the_operator_lets_runs_do_still_asks_in_chat(named: str) -> None:
    """In a run nobody watches the operator's list lets it go on (`agent_safety.runs_alone`)."""
    policy = ToolSafetyPolicy(enabled=True, unattended_writes=(named,))
    assert level([_row(policy=policy)], "create_page", None) == "ask"


def test_two_agents_share_a_connection_only_where_every_tool_is_the_same() -> None:
    assert same_terms(_row(), _row(tools={"get_page": RUN}))
    assert not same_terms(_row(), _row(tools={"get_page": OFF}))
    assert not same_terms(_row(), _row(rules={"*": _rule("ask")}))
