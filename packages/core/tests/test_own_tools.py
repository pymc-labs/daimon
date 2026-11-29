"""Which set of Daimon's own tools a caller has, and what each new tool took over."""

from __future__ import annotations

from daimon.core.own_tools import (
    NEW_OWN_TOOLS,
    REPLACED_BY,
    REPLACED_OWN_TOOLS,
    has_new_own_tools,
    hidden_own_tools,
    replacement_of,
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
    assert hidden_own_tools(new, in_routine_run=True) == REPLACED_OWN_TOOLS
    assert "report_routine_problem" in hidden_own_tools(new, in_routine_run=False)
    for in_run in (True, False):
        assert hidden_own_tools(None, in_routine_run=in_run) == NEW_OWN_TOOLS, (
            "the older set keeps every tool it has today"
        )
