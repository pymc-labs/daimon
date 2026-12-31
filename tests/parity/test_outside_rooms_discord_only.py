"""Executable record: the room rule for GitHub and the room cue are Discord's.

"Rooms with outside people" (`audience_hold`) and its stored room facts exist for Discord
servers only. Slack and Teams hold a turn for a person from another organisation, or in a
shared channel (`daimon.core.turn_hold`), and keep the agent's GitHub there: an agency may
want its client to work on a repo in a shared channel, which is a product choice for the
Daimon owners. So their turns read no room rule and their controls carry no room cue.

Web chat follows the workspace's Discord server, with the linked Discord member as its
person, and agent chat the channel its key was minted in.

If Slack or Teams gains a room rule, update this record rather than delete it.
"""

from __future__ import annotations

import uuid

import pytest
from daimon.core.features.registry import FEATURES
from daimon.core.outside_access import KEEP_GITHUB
from daimon.core.turn.admission import (
    _turn_person,  # pyright: ignore[reportPrivateUsage]
)
from daimon.core.turn_hold import RequesterOrg


def test_rooms_with_outside_people_is_a_discord_setting() -> None:
    assert FEATURES["audience_hold"].platforms == frozenset({"discord"})


@pytest.mark.parametrize("platform", ["slack", "teams"])
async def test_slack_and_teams_turns_read_no_room_rule(platform: str) -> None:
    """No mode, no person: the rule's answer is "keep", and no cue is rendered."""
    mode, person, roles = await _turn_person(
        None,  # type: ignore[arg-type]  # read nothing
        None,  # type: ignore[arg-type]
        tenant_id=uuid.uuid4(),
        platform=platform,
        principal_platform=None,
        external_user_id="U1",
        requester_org=RequesterOrg.OTHER,
        foreign=True,
        mode="on",
        event_role_ids=None,
    )
    assert (mode, person, roles) == ("off", None, None)
    assert KEEP_GITHUB.mode == "off"


def test_routines_and_workflow_steps_carry_no_room_cue() -> None:
    """A routine or workflow step runs from its own prompt (`context_prompt`), with no turn
    controls to carry the cue: its room is fixed when it is set up, and its GitHub answer
    is read when a fire is placed (`daimon.core.routine_hold.routine_place`). If headless
    turns gain controls, give them the cue and update this record."""
    import ast
    from pathlib import Path

    import daimon.core.headless_runner as headless

    tree = ast.parse(Path(headless.__file__).read_text())
    called = {
        getattr(node.func, "id", getattr(node.func, "attr", ""))
        for node in ast.walk(tree)
        if isinstance(node, ast.Call)
    }
    assert "render_turn_origin" not in called
    assert "context_prompt" in called
