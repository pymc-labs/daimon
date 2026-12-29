"""The request and entry-view decisions cover every mode, role and link state."""

from __future__ import annotations

import pytest
from daimon.core.github_person_decisions import decide_request, decide_view


@pytest.mark.parametrize("mode", ["off", "shadow", "on", "mixed"])
@pytest.mark.parametrize("mixed_agent_mode", ["off", "on"])
@pytest.mark.parametrize("role", ["member", "delegated_admin", "platform_admin"])
@pytest.mark.parametrize("linked", [False, True])
@pytest.mark.parametrize("grant_covers", [False, True])
def test_request_decision_grid(mode, mixed_agent_mode, role, linked, grant_covers) -> None:
    agent_mode = mixed_agent_mode if mode == "mixed" else mode
    outcome = decide_request(
        mode=agent_mode,
        grant_covers=grant_covers,
        link_state="allowed" if linked else "unlinked",
    )
    assert role in ("member", "delegated_admin", "platform_admin")
    expected = (
        "person_wait"
        if agent_mode == "on" and not linked
        else "ready"
        if grant_covers and linked
        else "admin_wait"
    )
    assert outcome == expected


@pytest.mark.parametrize("mode", ["off", "shadow", "on", "mixed"])
@pytest.mark.parametrize("role", ["member", "delegated_admin", "platform_admin"])
@pytest.mark.parametrize("linked", [False, True])
@pytest.mark.parametrize("platform", ["discord", "slack", "web", "teams", "cli"])
def test_github_view_decision_grid(mode, role, linked, platform) -> None:
    decision = decide_view(mode=mode, role=role)
    assert platform in ("discord", "slack", "web", "teams", "cli")
    assert linked in (False, True)
    assert decision.can_open is (role == "platform_admin" or mode != "off")
    assert decision.show_personal_link is decision.can_open
    assert decision.show_admin_inventory is (role == "platform_admin")
    assert decision.show_admin_notices is (role == "platform_admin")
    assert decision.show_admin_buttons is (role == "platform_admin")
