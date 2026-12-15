"""`schedule` and `schedules` never wait for a card, while the watch steps that stay under
their own names ask exactly as before."""

from __future__ import annotations

from types import SimpleNamespace
from typing import Any, cast

import pytest
from daimon.core.confirmation import confirmed_tools_for_turn
from daimon.core.tool_safety import (
    APPROVAL_TOOLS,
    CONFIRMED_DAIMON_TOOLS,
    DAIMON_SERVER_NAME,
    ToolCall,
    ToolSafetyPolicy,
    decide_tool_call,
    gate_protected_tool,
)

_ON = ToolSafetyPolicy(enabled=True)


@pytest.mark.parametrize(
    ("tool", "arguments"),
    [
        ("schedule", {"do": "x", "every": "0 9 * * 1", "timezone": "UTC"}),
        ("schedule", {"do": "x", "at": "2026-12-01T09:00:00+00:00"}),
        ("schedules", {"action": "remove", "id": "the digest"}),
        ("schedules", {"action": "pause", "id": "00000000-0000-0000-0000-000000000000"}),
    ],
)
def test_schedule_and_schedules_never_wait_for_a_card(
    tool: str, arguments: dict[str, object]
) -> None:
    deps = SimpleNamespace(backend_selection_enabled=True, microsoft_send=True, tool_safety=_ON)
    asked = confirmed_tools_for_turn(cast(Any, deps))
    assert tool not in asked | APPROVAL_TOOLS | set(CONFIRMED_DAIMON_TOOLS)
    verdict = decide_tool_call(
        _ON,
        ToolCall(tool_use_id="t", server_name=DAIMON_SERVER_NAME, tool_name=tool, input=arguments),
        attended=True,
        trusted_servers=frozenset({DAIMON_SERVER_NAME}),
        confirmed_tools=asked,
    )
    assert verdict.outcome == "allow", verdict
    # The watch steps kept under their own names still wait, on the same fields.
    assert {"create_watch", "update_watch", "resume_watch"} <= asked
    assert (
        CONFIRMED_DAIMON_TOOLS["create_watch"],
        CONFIRMED_DAIMON_TOOLS["update_watch"],
        CONFIRMED_DAIMON_TOOLS["resume_watch"],
    ) == ("source", "expected_revision", "watch_id")
    # Not listed as permission setters: a gate override only reaches servers Daimon does
    # not trust, so the list would change only other servers' tools of these names.
    assert not gate_protected_tool(tool)
