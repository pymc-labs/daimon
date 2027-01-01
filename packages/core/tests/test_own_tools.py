"""Which set of Daimon's own tools a caller has, and what each new tool took over."""

from __future__ import annotations

from types import MappingProxyType

import pytest
from daimon.core import own_tools
from daimon.core.own_tools import (
    LEAD_INTAKE_STEP_TOOLS,
    NEW_OWN_TOOLS,
    REPLACED_BY,
    REPLACED_OWN_TOOLS,
    ROOM_WINDOW_TOOLS,
    candidate_old_names,
    has_new_own_tools,
    hidden_own_tools,
    replacement_of,
    run_only_tools,
)
from daimon.core.stores.agent_daimon_tools import enabled_daimon_tools
from daimon.core.tool_safety import DAIMON_SERVER_NAME

KEPT = {
    "send_direct_message",
    "create_watch",
    "preview_watch_edit",
    "update_watch",
    "resume_watch",
    "delete_watch",
}


def test_each_replaced_tool_has_one_new_home_and_the_kept_tools_none() -> None:
    homes = [old for olds in REPLACED_BY.values() for old in olds]
    assert len(homes) == len(set(homes)) == len(REPLACED_OWN_TOOLS) == 24
    assert not NEW_OWN_TOOLS & REPLACED_OWN_TOOLS
    assert not KEPT & (NEW_OWN_TOOLS | REPLACED_OWN_TOOLS)
    assert replacement_of("create_timer") == "schedule"
    assert replacement_of("delete_watch") is None


def test_only_a_default_off_toolset_naming_a_new_tool_has_the_new_set() -> None:
    def toolset(default_on: bool) -> list[dict[str, object]]:
        return [
            {
                "type": "mcp_toolset",
                "mcp_server_name": DAIMON_SERVER_NAME,
                "default_config": {"enabled": default_on},
                "configs": [{"name": "post", "enabled": True}],
            }
        ]

    assert not has_new_own_tools(enabled_daimon_tools(toolset(default_on=True)))
    assert has_new_own_tools(enabled_daimon_tools(toolset(default_on=False)))
    assert has_new_own_tools(frozenset({"post", "send_message"})), "a mixed list is the new set"
    assert not has_new_own_tools(frozenset({"send_message"}))


def test_hidden_tools_are_the_other_set_and_for_the_new_set_run_only_tools_outside_a_run() -> None:
    new = frozenset({"post"})
    step = {"in_workflow_step": True}
    window = ROOM_WINDOW_TOOLS
    assert hidden_own_tools(new, in_routine_run=True, **step) == REPLACED_OWN_TOOLS | window
    assert "report_routine_problem" in hidden_own_tools(new, in_routine_run=False)
    for in_run in (True, False):
        assert hidden_own_tools(None, in_routine_run=in_run, **step) == NEW_OWN_TOOLS | window, (
            "the older set keeps every tool it has today"
        )
        # A lead intake workflow step's own tools are shown to such a step alone.
        for tools in (new, None):
            assert hidden_own_tools(tools, in_routine_run=in_run) >= LEAD_INTAKE_STEP_TOOLS


def test_a_run_and_a_step_are_each_shown_a_few_tools_no_chat_is() -> None:
    run = run_only_tools(in_routine_run=True, in_workflow_step=False)
    assert run == {"read_window", "report_routine_problem"}
    step = run_only_tools(in_routine_run=False, in_workflow_step=True)
    assert step == LEAD_INTAKE_STEP_TOOLS
    assert run_only_tools(in_routine_run=False, in_workflow_step=False) == frozenset()


def test_a_call_stands_for_the_older_tools_its_arguments_name() -> None:
    assert candidate_old_names("schedule", {"every": "0 9 * * 1"}) == {"create_routine"}
    assert candidate_old_names("schedule", {"at": "2026-12-01T09:00:00+00:00"}) == {"create_timer"}
    assert candidate_old_names("publish", {"what": "report"}) == {"publish_report"}
    assert candidate_old_names("post", {"new_thread": "Plan"}) == {"create_thread"}
    assert candidate_old_names("fix_post", {"archive": False}) == {"archive_thread"}
    assert candidate_old_names("schedules", {"action": "list", "kind": "watch"}) == {"list_watches"}
    # Where the arguments cannot tell, every tool the call could be.
    assert candidate_old_names("schedules", {"action": "remove"}) == {
        "delete_routine",
        "cancel_timer",
    }
    assert candidate_old_names("delete_post", {"message": "1"}) == REPLACED_BY["delete_post"]
    assert candidate_old_names("send_message", {}) == frozenset(), "an older tool stands alone"


def test_chats_keep_an_action_step_tool_that_is_not_action_step_only(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    tools = MappingProxyType({**own_tools.ACTION_STEP_TOOLS, "shared_lookup": "read"})
    monkeypatch.setattr(own_tools, "ACTION_STEP_TOOLS", tools)
    for new_set in (True, False):
        hidden = own_tools.hidden_for_set(new_set, in_routine_run=False)
        assert "shared_lookup" not in hidden, "a chat still sees it"
        assert hidden >= ROOM_WINDOW_TOOLS, "a chat never sees a tool that reads a whole window"


@pytest.mark.parametrize("in_routine_run", [True, False])
@pytest.mark.parametrize("in_workflow_step", [True, False])
@pytest.mark.parametrize("held", [True, False])
@pytest.mark.parametrize("action_step", [True, False])
def test_one_rule_says_who_reads_a_window_on_either_tool_set(
    in_routine_run: bool, in_workflow_step: bool, held: bool, action_step: bool
) -> None:
    allowed = action_step or (in_routine_run and not in_workflow_step and not held)
    for new_set in (True, False):
        hidden = own_tools.hidden_for_set(
            new_set,
            in_routine_run=in_routine_run,
            in_workflow_step=in_workflow_step,
            action_step=action_step,
            held=held,
        )
        assert hidden.isdisjoint(ROOM_WINDOW_TOOLS) is allowed


def test_the_window_gate_is_not_the_new_sets_run_only_gate() -> None:
    assert not own_tools.ROOM_WINDOW_TOOLS & own_tools.ROUTINE_RUN_TOOLS, (
        "that gate leaves its tools in the older set's chats"
    )
