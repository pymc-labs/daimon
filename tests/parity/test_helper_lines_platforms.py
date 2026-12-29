"""Executable record: a turn's helpers are one section of the card on Discord, Slack, Teams and the web.

Every card takes its helper lines from `format_helper_lines`, and the web app the same rows
from `shown_helpers`, so they read alike and only the markup differs. A name and a title are
other people's words and are escaped as a plan step is. What no card shows is in `GAPS`.
"""

from __future__ import annotations

from typing import Any, Literal

import pytest
from daimon.adapters.discord import embed as discord_embed
from daimon.adapters.slack import blockkit
from daimon.adapters.teams import card as teams_card
from daimon.adapters.web.stream_events import ReplyView, events_between, view_of
from daimon.core.tool_safety import DAIMON_SERVER_NAME
from daimon.core.turn.outcomes import HelperLine, TurnObservation
from daimon.core.turn.state import ToolUseBlock, TurnState
from sqlalchemy.ext.asyncio import async_sessionmaker

#: Turns that draw no helper section, and why: nothing to draw it on, or nothing to name.
GAPS = {
    "MCP agent chat, CLI and routines": "they draw no progress card",
    "Claude's own subagents": "they are not helpers: they are no ask of ours and have no title",
    "self-hosted workers": "`delegate` runs them with no title and writes no helper line",
}

_HELPERS = (
    HelperLine("Astra", "second opinion on pricing", "done"),
    HelperLine("DeepSeek", "second opinion on pricing", "running"),
    HelperLine("Data agent", "last month's numbers", "queued"),
)
_LINES = [
    "☑️ Astra: second opinion on pricing",
    "⏳ DeepSeek: second opinion on pricing",
    "☐ Data agent: last month's numbers",
]


def _call(
    name: str,
    arguments: dict[str, object] | None = None,
    status: Literal["pending", "complete"] = "pending",
) -> ToolUseBlock:
    return ToolUseBlock(
        kind="tool_use",
        id=f"tu_{name}",
        type="agent.mcp_tool_use",
        name=name,
        input=arguments or {},
        mcp_server_name=DAIMON_SERVER_NAME,
        status=status,
    )


def _turn(*calls: str) -> TurnState:
    """An agent that asked and now waits: no provider event follows these calls."""
    return TurnState(content=[_call(name) for name in calls])


def _discord(turn: TurnState, section: str) -> list[str]:
    state = discord_embed.update_activity(discord_embed.EmbedState(started_at=100.0), turn)
    data = discord_embed.to_embed_data(state, now=165.0)
    lines = {"Plan": data.plan, "Helpers": data.helpers}[section]
    return [line.removeprefix("-# ") for line in (lines or "").splitlines()]


def _slack(turn: TurnState, section: str) -> list[str]:
    state = blockkit.update_activity(blockkit.State(started_at=100.0), turn)
    for block in blockkit.to_blocks(state, now=165.0):
        text: str = block["elements"][0]["text"] if block["type"] == "context" else ""
        if text.startswith(f"*{section}*"):
            return list(text.splitlines()[1:])
    return []


def _teams(turn: TurnState, section: str) -> list[str]:
    state = teams_card.on_activity(teams_card.CardState(started_at=100.0), turn)
    activity = teams_card.status_card(state, now=165.0, cancel_key="k")
    body: list[dict[str, Any]] = activity.model_dump(by_alias=True)["attachments"][0]["content"][
        "body"
    ]
    texts = [block["text"] for block in body if block["type"] == "TextBlock"]
    return list(texts[texts.index(section) + 1].split("\n\n")) if section in texts else []


_CARDS = {"discord": _discord, "slack": _slack, "teams": _teams}


def _observing(helpers: tuple[HelperLine, ...], *, progress_plans: bool = False) -> TurnObservation:
    observation = TurnObservation(
        async_sessionmaker(), None, "discord", progress_plans=progress_plans
    )
    observation.helpers = helpers
    return observation


def test_every_card_draws_the_same_helper_lines_and_not_the_asking_calls() -> None:
    turn = _turn("ask_helper", "wait_for_helpers", "list_helpers")
    with _observing(_HELPERS).activate():
        drawn = {name: draw(turn, "Helpers") for name, draw in _CARDS.items()}
        rows = events_between(ReplyView(), view_of(turn.content, durations_ms={}, helpers=_HELPERS))
    assert drawn == dict.fromkeys(drawn, _LINES), "each card shows one line per helper"
    web = next(event for event in rows if event["type"] == "helpers")
    assert [f"{h['name']}: {h['title']}" for h in web["helpers"]] == [
        line.split(" ", 1)[1] for line in _LINES
    ], "the web app lists the same words"
    assert not any(event["type"] == "step" for event in rows), "no step for the asking calls"


def test_a_turn_without_helpers_draws_no_section_and_keeps_its_tool_lines() -> None:
    turn = _turn("ask_helper")
    with _observing(()).activate():
        for name, draw in _CARDS.items():
            assert draw(turn, "Helpers") == [], f"{name} draws no Helpers section"
        events = events_between(ReplyView(), view_of(turn.content, durations_ms={}))
    assert [e["type"] for e in events] == ["step"], "the web app draws the step as before"


@pytest.mark.parametrize("words", ["*b* <@1> @everyone :t:", "[a](http://x) _x_ ~y `c`"])
def test_a_helper_is_escaped_as_a_plan_step_is(words: str) -> None:
    plan = _call("update_plan", {"steps": [{"step": words, "status": "in_progress"}]}, "complete")
    turn = TurnState(content=[plan])
    with _observing((HelperLine(words, None, "running"),), progress_plans=True).activate():
        for name, draw in _CARDS.items():
            assert draw(turn, "Helpers") == draw(turn, "Plan") != [], (
                f"{name} escapes a helper's name as it does a plan step"
            )
