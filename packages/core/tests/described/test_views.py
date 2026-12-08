"""Each list computed from the table equals today's list, frozen at the base."""

from collections.abc import Mapping

import pytest
from daimon.core import tool_safety
from daimon.core.described import views

from . import frozen_lists as frozen

SAME_NAME = (
    "CARDED_TOOLS",
    "CONFIRMED_DAIMON_TOOLS",
    "WATCH_CONFIRMED_TOOLS",
    "WATCH_APPROVAL_TOOLS",
    "COMPUTE_APPROVAL_TOOLS",
    "APPROVAL_SKIPPABLE_TOOLS",
    "REACH_APPROVAL_TOOLS",
    "DELETE_APPROVAL_TOOLS",
    "PUBLISH_TOOLS",
    "APPROVAL_TOOLS",
    "PERMISSION_SETTER_TOOLS",
    "PROVIDER_MOVE_TOOLS",
    "REPLACED_BY",
    "NEW_OWN_TOOLS",
    "REPLACED_OWN_TOOLS",
    "ROUTINE_RUN_TOOLS",
    "LEAD_INTAKE_STEP_TOOLS",
    "PUBLISHED_PARTS",
    "WORKFLOW_AUTHORING_TOOLS",
    "WORKFLOW_STEP_TOOLS",
    "FEATURE_TOOLS",
)


def _plain(value: object) -> object:
    return dict(value) if isinstance(value, Mapping) else value


@pytest.mark.parametrize("name", SAME_NAME)
def test_each_view_equals_todays_list(name: str) -> None:
    assert _plain(getattr(views, name)) == getattr(frozen, name)


def test_the_computed_card_sets_equal_todays() -> None:
    assert views.confirmation_gated_tools() == frozen.CONFIRMATION_GATED_TOOLS
    assert views.always_confirmed_tools() == frozen.ALWAYS_CONFIRMED_TOOLS
    assert tool_safety._always_confirmed_tools() == frozen.ALWAYS_CONFIRMED_TOOLS  # pyright: ignore[reportPrivateUsage]
    assert views.backend_switch_tools(enabled=True) == frozen.BACKEND_SWITCH_TOOLS
    assert views.backend_switch_tools(enabled=False) == frozenset()
    for tool_safety_on, tools in frozen.MICROSOFT_SEND_TOOLS.items():
        assert views.microsoft_send_tools(enabled=True, tool_safety_on=tool_safety_on) == tools
        assert (
            views.microsoft_send_tools(enabled=False, tool_safety_on=tool_safety_on) == frozenset()
        )


def test_the_feature_lists_split_as_today() -> None:
    by_feature = dict(views.FEATURE_TOOLS)
    assert by_feature["web_awareness"] == frozen.WEB_APP_TOOLS
    assert by_feature["self_knowledge"] == frozen.SELF_KNOWLEDGE_TOOLS
    assert by_feature["repo_memory"] == frozen.REPO_MEMORY_TOOLS
    assert {key: by_feature[key] for key in frozen.CAPABILITY_KEYS} == frozen.CAPABILITY_TOOLS


def test_the_sweeps_exemptions_name_the_same_tools_for_the_same_reason() -> None:
    assert set(views.SEALED_EXEMPT) == set(frozen.EXEMPT)
    assert set(frozen.HUB_EXEMPT) == views.HUB_EXEMPT
    sentences: dict[str, set[str]] = {}
    for name, code in views.SEALED_EXEMPT.items():
        sentences.setdefault(code, set()).add(frozen.EXEMPT[name])
    assert all(len(found) == 1 for found in sentences.values()), "one code, one sentence"
    assert len(sentences) == len(set(frozen.EXEMPT.values())), "one sentence, one code"
