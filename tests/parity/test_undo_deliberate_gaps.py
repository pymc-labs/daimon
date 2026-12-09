"""Executable record of one deliberate difference between paths: how a person learns the
result of an Undo on a published notebook that the host has not answered yet.

Discord and Slack have a thread that outlives the call, so the claim keeps where to tell the
person, and when the host answers later the one settlement routine queues one wake there and
the agent says the result (`take_down.settle_and_deliver`). Teams cancels such a wake before it
runs (its follow-up refuses `job_finished`), and the web app, MCP clients and the CLI have no
such place: a wake is addressed by a chat platform, and the web app's notices go to an open
browser and are kept nowhere. Giving them one needs new storage, which is out of scope. So on
those paths the call waits to its deadline (`IN_CALL`) and ends with the unresolved sentence,
whose next step needs no Daimon. Sending again goes on in the background on every path. A
signed-in coding client's case runs end to end in
`test_on_the_real_host_the_scheduler_finishes_an_undo_and_tells_the_chat`.
"""

from __future__ import annotations

import uuid
from types import SimpleNamespace
from typing import Any, Literal, get_args

import pytest
from daimon.adapters.teams.app import TeamsApp
from daimon.core.ids import Platform
from daimon.core.notebooks import take_down
from daimon.core.turn.errors import AdmissionDenied

#: Each platform a person can ask from, how they learn a late result, and why.
ENDING: dict[str, tuple[Literal["wake", "in_call"], str]] = {
    "discord": ("wake", "a thread outlives the call"),
    "slack": ("wake", "a thread outlives the call"),
    "teams": ("in_call", "Teams' follow-up cancels a job_finished wake before it runs"),
    "web": ("in_call", "a wake is addressed by a chat platform; web notices are not kept"),
    "cli": ("in_call", "a terminal session has no place that outlives the call"),
}


def test_every_platform_has_an_ending_and_a_place_is_only_where_a_wake_runs() -> None:
    assert set(ENDING) == set(get_args(Platform)), "a new platform needs a stated ending"
    wake = {name for name, (how, _) in ENDING.items() if how == "wake"}
    place = take_down.Place.model_fields["platform"].annotation
    assert set(get_args(place)) == wake, "a place is a thread whose wake runs, and nothing else"


async def test_teams_cancels_the_wake_that_would_tell_the_result() -> None:
    """Why Teams has no place: its own follow-up refuses the reason the result's wake has."""
    app: Any = SimpleNamespace()
    row: Any = SimpleNamespace(reason="job_finished")
    with pytest.raises(AdmissionDenied):
        await TeamsApp._run_continuation(app, row, "seed", uuid.uuid4(), None)  # pyright: ignore[reportPrivateUsage]


def test_the_in_call_words_promise_retries_and_give_a_step_without_daimon() -> None:
    words = take_down.UNRESOLVED
    assert "I'll keep trying" in words and "Open the link" in words
    assert "ask an admin or an owner" in words and "in the chat" not in words
    assert "in the chat where you asked" in take_down.UNRESOLVED_IN_CHAT
    assert 20.0 < take_down.IN_CALL < take_down.LEASE.total_seconds(), (
        "longer than the host's own start-up limit, and inside the claim's lease"
    )
