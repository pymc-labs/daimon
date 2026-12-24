"""A Daimon action is classed, checked and named through the one registry."""

from __future__ import annotations

from types import MappingProxyType
from typing import Any

import pytest
from daimon.core import daimon_actions
from daimon.core.daimon_actions import DAIMON_ACTIONS_SERVER, DaimonAction
from daimon.core.defaults.mcp_merge import get_reserved_mcp_rejection
from daimon.core.tool_safety import (
    OPEN_TOOL_SAFETY,
    classify_tool,
    get_mcp_server_name_rejection,
)
from daimon.core.workflows.spec import ActionNode, ForEachNode, Spec
from daimon.core.workflows.taint import tool_facts, tool_label, untrusted_output
from daimon.core.workflows.unattended import may_run_again
from daimon.core.workflows.validate import validate_spec


@pytest.fixture(autouse=True)
def _registry(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(
        daimon_actions,
        "DAIMON_ACTIONS",
        MappingProxyType(
            {
                "probe": DaimonAction("write", "Probe", repeatable=True),
                "peek": DaimonAction("read", "Peek"),
                "count": DaimonAction("read", "Count", trusted_output=True),
            }
        ),
    )


def test_an_action_says_what_it_does_and_an_unknown_one_writes() -> None:
    def kind(name: str) -> str:
        return classify_tool(OPEN_TOOL_SAFETY, server_name=DAIMON_ACTIONS_SERVER, tool_name=name)

    assert (kind("probe"), kind("peek"), kind("get_anything")) == ("write", "read", "write")
    assert tool_facts(OPEN_TOOL_SAFETY, f"{DAIMON_ACTIONS_SERVER}/peek").untrusted
    assert not tool_facts(OPEN_TOOL_SAFETY, f"{DAIMON_ACTIONS_SERVER}/count").untrusted
    count = ActionNode(kind="action", tool=f"{DAIMON_ACTIONS_SERVER}/count", args={})
    peek = ActionNode(kind="action", tool=f"{DAIMON_ACTIONS_SERVER}/peek", args={})
    assert not untrusted_output(count) and untrusted_output(peek), "an Action step reads the flag"
    each = ForEachNode(kind="for_each", items="{{ inputs.rows }}", do=peek)
    trusted_each = ForEachNode(kind="for_each", items="{{ inputs.rows }}", do=count)
    assert untrusted_output(each), "a For each of an outside-content Action is outside content"
    assert not untrusted_output(trusted_each), "a For each reads its Action's flag"
    assert tool_label(f"{DAIMON_ACTIONS_SERVER}/probe") == "Probe", "its title, not its id"
    probe = ActionNode(kind="action", tool=f"{DAIMON_ACTIONS_SERVER}/probe", args={})
    plain = ActionNode(kind="action", tool="notion/create_page", args={})
    assert may_run_again(OPEN_TOOL_SAFETY, probe) and not may_run_again(OPEN_TOOL_SAFETY, plain)
    marked = ActionNode(
        kind="action", tool=f"{DAIMON_ACTIONS_SERVER}/nope", args={}, idempotent=True
    )
    assert not may_run_again(OPEN_TOOL_SAFETY, marked), "the author cannot make it repeatable"


def test_no_connection_may_take_the_reserved_name() -> None:
    assert get_mcp_server_name_rejection(DAIMON_ACTIONS_SERVER)
    taken = get_reserved_mcp_rejection(
        server_name=DAIMON_ACTIONS_SERVER, url="https://x.example/mcp", public_url=None
    )
    assert taken is None, "a connection that already took the name can still be removed"
    assert get_mcp_server_name_rejection("daimon-actions-extra") is None


def _codes(node: dict[str, Any]) -> set[str]:
    spec = {
        "schema": "daimon.workflow/v1",
        "name": "T",
        "start": "a",
        "nodes": {"a": {"kind": "action", "next": "f"} | node, "f": {"kind": "finish"}},
    }
    return {issue.code for issue in validate_spec(Spec.model_validate(spec)).errors}


def test_publish_checks_an_action_against_the_registry_not_an_agent() -> None:
    assert not _codes({"tool": f"{DAIMON_ACTIONS_SERVER}/probe", "args": {}})
    assert "unknown_tool" in _codes({"tool": f"{DAIMON_ACTIONS_SERVER}/nope", "args": {}})
    assert "action_args" in _codes({"tool": f"{DAIMON_ACTIONS_SERVER}/probe", "args": {"x": "1"}})
    marked = {"tool": f"{DAIMON_ACTIONS_SERVER}/probe", "args": {}, "idempotent": True}
    assert "action_idempotent" in _codes(marked)
    scoped = {"tool": f"{DAIMON_ACTIONS_SERVER}/probe", "args": {},
              "writes_to": [{"tool": f"{DAIMON_ACTIONS_SERVER}/probe", "where": {"x": {"in": ["1"]}}}]}  # fmt: skip
    assert "action_scope" in _codes(scoped)
    each = {
        "schema": "daimon.workflow/v1", "name": "T", "start": "e",
        "nodes": {"e": {"kind": "for_each", "items": "${{ inputs.xs }}", "next": "f",
                        "do": {"kind": "action", "tool": f"{DAIMON_ACTIONS_SERVER}/probe", "args": {}}},
                  "f": {"kind": "finish"}},
    }  # fmt: skip
    codes = {issue.code for issue in validate_spec(Spec.model_validate(each)).errors}
    assert "action_per_item" in codes, codes


def test_a_poll_cannot_name_a_daimon_action() -> None:
    spec = {
        "schema": "daimon.workflow/v1",
        "name": "T",
        "start": "f",
        "triggers": [
            {"id": "p", "kind": "poll", "agent": "helper", "tool": f"{DAIMON_ACTIONS_SERVER}/peek",
             "every": "1h", "key": ".id"}
        ],
        "nodes": {"f": {"kind": "finish"}},
    }  # fmt: skip
    codes = {issue.code for issue in validate_spec(Spec.model_validate(spec)).errors}
    assert "poll_tool" in codes, codes
