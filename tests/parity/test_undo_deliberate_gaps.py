"""Executable record of one deliberate difference between paths: how a person learns the
result of an Undo on a published notebook that the host has not answered yet.

Discord, Slack and Teams have a thread that outlives the call, so the claim keeps where to
tell the person, and when the host answers later the one settlement routine queues one wake
there and the agent says the result (`take_down.settle_and_deliver`). The web app, MCP
clients and the CLI have no such place: a wake is addressed by a chat platform, and the web
app's notices go to an open browser and are kept nowhere. Giving them one needs new storage,
which is out of scope. So on those paths the call waits to its deadline (`IN_CALL`) and ends
with the unresolved sentence, whose next step needs no Daimon. Sending again goes on in the
background on every path.

No database: this is a scope check.
"""

from __future__ import annotations

from typing import Literal, get_args

from daimon.core.ids import ChatPlatform, Platform
from daimon.core.notebooks import take_down

#: Each platform a person can ask from, how they learn a late result, and why.
ENDING: dict[str, tuple[Literal["wake", "in_call"], str]] = {
    "discord": ("wake", "a thread outlives the call"),
    "slack": ("wake", "a thread outlives the call"),
    "teams": ("wake", "a thread outlives the call"),
    "web": ("in_call", "a wake is addressed by a chat platform; web notices are not kept"),
    "cli": ("in_call", "a terminal session has no place that outlives the call"),
}


def test_every_platform_has_an_ending_and_the_wake_ones_are_exactly_the_chat_apps() -> None:
    assert set(ENDING) == set(get_args(Platform)), "a new platform needs a stated ending"
    wake = {name for name, (how, _) in ENDING.items() if how == "wake"}
    assert wake == set(get_args(ChatPlatform))
    place = take_down.Place.model_fields["platform"].annotation
    assert set(get_args(place)) == wake, "a place is a chat thread and nothing else"


def test_an_mcp_client_has_no_platform_and_so_the_in_call_ending() -> None:
    """A coding client's call names no chat turn, so it never has a place (`maker_of`)."""
    assert "mcp" not in get_args(Platform)


def test_the_in_call_ending_keeps_trying_and_gives_a_step_without_daimon() -> None:
    words = take_down.UNRESOLVED
    assert "I'll keep trying" in words and "Open the link" in words
    assert "ask an admin or an owner" in words and "in the chat" not in words
    assert "in the chat where you asked" in take_down.UNRESOLVED_IN_CHAT
    assert 20.0 < take_down.IN_CALL < take_down.LEASE.total_seconds(), (
        "longer than the host's own start-up limit, and inside the claim's lease"
    )
