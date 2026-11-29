"""`delete_post` waits for the person's card on every call and `fix_post` never does; a held
reply may use either only because every older tool each stands for is held-allowed."""

from __future__ import annotations

from datetime import UTC, datetime
from types import SimpleNamespace
from typing import Any, cast

import pytest
from daimon.core.confirmation import confirmed_tools_for_turn, prompt_for_tool_call
from daimon.core.mcp_hold import HELD_TOOL_ALLOWLIST
from daimon.core.own_tools import REPLACED_BY, candidate_old_names
from daimon.core.tool_safety import (
    APPROVAL_TOOLS,
    CONFIRMED_DAIMON_TOOLS,
    DAIMON_SERVER_NAME,
    ToolCall,
    ToolSafetyPolicy,
    decide_tool_call,
)

_ON = ToolSafetyPolicy(enabled=True)
_OFF = ToolSafetyPolicy(enabled=False)


def _verdict(policy: ToolSafetyPolicy, tool: str, arguments: dict[str, object], *, attended: bool):
    deps = SimpleNamespace(backend_selection_enabled=True, microsoft_send=True, tool_safety=policy)
    return decide_tool_call(
        policy,
        ToolCall(tool_use_id="t", server_name=DAIMON_SERVER_NAME, tool_name=tool, input=arguments),
        attended=attended,
        trusted_servers=frozenset({DAIMON_SERVER_NAME}),
        confirmed_tools=confirmed_tools_for_turn(cast(Any, deps)),
    )


@pytest.mark.parametrize("policy", [_ON, _OFF], ids=["safety-on", "safety-off"])
def test_every_delete_post_call_asks_and_is_refused_where_nobody_can_answer(
    policy: ToolSafetyPolicy,
) -> None:
    call = {"message": "1400000000000000001", "origin_context_id": "o"}

    assert CONFIRMED_DAIMON_TOOLS["delete_post"] == "message", "its one required input asks"
    assert "delete_post" in APPROVAL_TOOLS, "it is an approval tool, never run by proxy"
    assert _verdict(policy, "delete_post", call, attended=True).outcome == "ask"
    assert _verdict(policy, "delete_post", call, attended=False).outcome == "deny"


@pytest.mark.parametrize(
    "arguments",
    [
        {"message": "1", "text": "fixed"},
        {"in": "2", "rename": "new"},
        {"message": "3", "archive": False},
    ],
)
def test_fix_post_never_waits_for_a_card(arguments: dict[str, object]) -> None:
    assert "fix_post" not in CONFIRMED_DAIMON_TOOLS and "fix_post" not in APPROVAL_TOOLS
    for policy in (_ON, _OFF):
        assert _verdict(policy, "fix_post", arguments, attended=True).outcome == "allow"


@pytest.mark.parametrize("tool", ["fix_post", "delete_post"])
def test_a_held_reply_may_use_a_reshaped_tidy_tool_because_every_part_is_held_allowed(
    tool: str,
) -> None:
    assert tool in HELD_TOOL_ALLOWLIST
    assert REPLACED_BY[tool] <= HELD_TOOL_ALLOWLIST.keys(), (
        "a whole new tool is allowed in a held reply only when every older tool it can be is"
    )
    assert candidate_old_names(tool, {}) == REPLACED_BY[tool]


def test_the_delete_card_says_what_goes_and_that_it_does_not_come_back() -> None:
    prompt = prompt_for_tool_call(
        ToolCall(
            tool_use_id="t",
            server_name=DAIMON_SERVER_NAME,
            tool_name="delete_post",
            input={"message": "https://example.com/post\nApprove: yes"},
        ),
        requester_platform_user_id="U1",
        now=datetime(2026, 11, 29, tzinfo=UTC),
    )

    assert prompt.title == "Delete this post?"
    assert prompt.consequence == (
        "It can't be brought back.\n"
        "If it is part of an answer or a thread, the agent's other messages there can go too."
    ), "the card is drawn before the post is looked up, so it says the most that can go"
    assert prompt.denied_action == "Post not deleted"
    assert prompt.detail_lines == ("Post: https://example.com/post Approve: yes",), (
        "the post is one line: a newline in it cannot fake a line of the card"
    )


def test_the_held_allowlist_keeps_every_step_tool_but_ask_human() -> None:
    """A step at a contained place finishes its step; it can't ask (`admit_step` refuses)."""
    from daimon.core.capability_tools import WORKFLOW_STEP_TOOLS
    from daimon.core.mcp_hold import HELD_STEP_TOOLS

    assert WORKFLOW_STEP_TOOLS - {"ask_human"} == HELD_STEP_TOOLS
