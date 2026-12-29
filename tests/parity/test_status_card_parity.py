"""Executable record: Discord, Slack and Teams draw the same in-progress status card.

All three fold the turn state through `daimon.core.turn.status_lines`, so the
headline, tool lines, draft, elapsed time and model are the same words and only the markup
differs:
Teams draws the tool lines as a monospace block and the draft as subtle text,
since an Adaptive Card TextBlock renders no code fence or quote. Under the
headline every card reads the latest draft lines, then the plan, then the helpers, then the
tool lines (`CARD_SECTIONS`). Last comes the time, then the model, beside Stop. No card has a
bar color.
"""

from __future__ import annotations

import dataclasses
import re
from typing import Any

from daimon.adapters.discord import embed as discord_embed
from daimon.adapters.slack import blockkit
from daimon.adapters.teams import card as teams_card
from daimon.adapters.web.stream_events import view_of
from daimon.core.tool_safety import DAIMON_SERVER_NAME
from daimon.core.turn.outcomes import HelperLine, TurnObservation
from daimon.core.turn.state import ContentBlock, TextBlock, ToolUseBlock, TurnState
from sqlalchemy.ext.asyncio import async_sessionmaker

_CONTENT: list[ContentBlock] = [
    TextBlock(kind="text", text="Checking."),
    ToolUseBlock(
        kind="tool_use",
        id="tu_1",
        type="agent.tool_use",
        name="read",
        input={},
        status="complete",
    ),
    ToolUseBlock(
        kind="tool_use",
        id="tu_2",
        type="agent.mcp_tool_use",
        name="search_issues",
        input={},
        mcp_server_name="tracker",
    ),
]
_TURN = TurnState(content=_CONTENT, finished_tool_ids=("tu_1",))
_DRAFT = "Looking through the open issues now"
_PLAN_CALL = ToolUseBlock(
    kind="tool_use",
    id="tu_plan",
    type="agent.mcp_tool_use",
    name="update_plan",
    input={"steps": [{"step": "Read the issues", "status": "in_progress"}]},
    mcp_server_name=DAIMON_SERVER_NAME,
    status="complete",
)


def _discord_lines(turn: TurnState = _TURN, model: str = "") -> list[str]:
    state = discord_embed.update(
        discord_embed.EmbedState(started_at=100.0, model_label=model),
        discord_embed.EmbedEvent(kind="message", label=_DRAFT),
    )
    state = discord_embed.update_activity(state, turn)
    data = discord_embed.to_embed_data(state, now=165.0)
    return [
        data.title,
        *(line.removeprefix("> ") for line in data.description.splitlines()),
        *(
            line
            for name, value in discord_embed.embed_fields(data)
            for line in (name, *_as_read(value))
        ),
        *(data.footer or "").splitlines(),
    ]


def _as_read(text: str) -> list[str]:
    """Discord's small grey rows as a person reads them: no row mark, no backslashes."""
    rows = [row.removeprefix("-# ") for row in text.splitlines()]
    return [re.sub(r"\\(?=[^\w\s])", "", row) for row in rows]


def _slack_lines(turn: TurnState = _TURN, model: str = "") -> list[str]:
    state = blockkit.update(
        blockkit.State(started_at=100.0, model_label=model),
        blockkit.EmbedEvent(kind="message", label=_DRAFT),
    )
    state = blockkit.update_activity(state, turn)
    blocks = blockkit.to_blocks(state, now=165.0)
    lines: list[str] = []
    for block in blocks:
        if block["type"] == "section":
            text = block["text"]["text"].strip("*")
            lines.extend(line.removeprefix("> ") for line in text.splitlines())
        elif block["type"] == "context":
            text = block["elements"][0]["text"]
            if text.startswith(("*Plan*", "*Helpers*", "*Details*")):
                lines.extend(text.replace("*", "").splitlines())
            else:
                lines.append(text)
    return lines


def _teams_lines(turn: TurnState = _TURN, model: str = "") -> list[str]:
    state = teams_card.on_message(teams_card.CardState(started_at=100.0, model_label=model), _DRAFT)
    state = teams_card.on_activity(state, turn)
    activity = teams_card.status_card(state, now=165.0, cancel_key="k")
    body: list[dict[str, Any]] = activity.model_dump(by_alias=True)["attachments"][0]["content"][
        "body"
    ]
    flat = [
        item
        for block in body
        for item in (
            [i for column in block["columns"] for i in column["items"]]
            if block["type"] == "ColumnSet"
            else [block]
        )
    ]
    blocks = [block["text"] for block in flat if block["type"] == "TextBlock"]
    return [line.replace("**", "") for text in blocks for line in text.split("\n\n")]


def test_teams_shows_the_same_status_words_as_slack() -> None:
    assert _teams_lines() == _slack_lines(), "the Teams card must say what the Slack card says"


def test_every_card_ends_with_the_time_then_the_model_beside_stop() -> None:
    cards = {
        "discord": _discord_lines(model="Opus 5.5"),
        "slack": _slack_lines(model="Opus 5.5"),
        "teams": _teams_lines(model="Opus 5.5"),
    }
    assert all(lines[-2:] == ["1m 5s", "Opus 5.5"] for lines in cards.values()), cards


def test_discord_and_slack_show_the_same_status_words() -> None:
    assert _discord_lines() == _slack_lines(), (
        "the two cards must say the same thing about the same turn, markup aside"
    )


def test_every_card_reads_the_updates_then_the_plan_then_the_tool_lines() -> None:
    """The order comes from core, so no card can lift the plan above the latest updates."""
    turn = TurnState(content=[*_CONTENT, _PLAN_CALL], finished_tool_ids=("tu_1",))
    observation = TurnObservation(async_sessionmaker(), None, "discord", progress_plans=True)
    with observation.activate():
        cards = {"discord": _discord_lines(turn), "slack": _slack_lines(turn)}
        cards["teams"] = _teams_lines(turn)
    expected = [
        "Working on it…",
        _DRAFT,
        "Plan",
        "⏳ Read the issues",
        "Details",
        "☑️ Read a file",
        "🔍 Search issues (tracker)",
        "1m 5s",
    ]
    assert cards == dict.fromkeys(cards, expected), "headline, updates, plan, then tool lines"


def test_every_card_reads_the_helpers_between_the_plan_and_the_tool_lines() -> None:
    asked = ToolUseBlock(
        kind="tool_use",
        id="tu_ask",
        type="agent.mcp_tool_use",
        name="ask_helper",
        input={},
        mcp_server_name=DAIMON_SERVER_NAME,
        status="complete",
    )
    turn = TurnState(content=[*_CONTENT, _PLAN_CALL, asked], finished_tool_ids=("tu_1", "tu_ask"))
    observation = TurnObservation(async_sessionmaker(), None, "discord", progress_plans=True)
    observation.helpers = (HelperLine("Astra", "second opinion on pricing", "running"),)
    with observation.activate():
        cards = {"discord": _discord_lines(turn), "slack": _slack_lines(turn)}
        cards["teams"] = _teams_lines(turn)
    expected = [
        "Working on it…",
        _DRAFT,
        "Plan",
        "⏳ Read the issues",
        "Helpers",
        "⏳ Astra: second opinion on pricing",
        "Details",
        "☑️ Read a file",
        "🔍 Search issues (tracker)",
        "1m 5s",
    ]
    assert cards == dict.fromkeys(cards, expected), "the asking call leaves the tool lines"


def test_every_card_names_a_tool_by_its_title_and_no_title_is_markup() -> None:
    """One attached server's tool, one of Daimon's own, and one whose server nobody titled."""
    hostile = "**Find** [x](https://e.example) <@1> `y`\n# now"
    calls = [
        ToolUseBlock(
            kind="tool_use",
            id=f"tu_{name}",
            type="agent.mcp_tool_use",
            name=name,
            input={},
            mcp_server_name=server,
            status="complete",
        )
        for name, server in (
            ("records_find", "library"),
            ("records_rank", "library"),
            ("read_thread", "daimon-mcp"),
            ("search_issues", "tracker"),
        )
    ]
    observation = TurnObservation(
        async_sessionmaker(),
        None,
        "discord",
        tool_titles={"library": {"records_find": "Find a book", "records_rank": hostile}},
    )
    turn = TurnState(content=[*calls], finished_tool_ids=tuple(call.id for call in calls))
    with observation.activate():
        cards = {
            "discord": _discord_lines(turn)[-5:-1],
            "slack": _slack_lines(turn)[-5:-1],
            "teams": _teams_lines(turn)[-5:-1],
        }
        web_steps = view_of(turn.content, durations_ms={}).steps
    for app, lines in cards.items():
        assert [lines[0], *lines[2:]] == [
            "☑️ Find a book",
            "☑️ Read a thread",
            "☑️ Search issues (tracker)",
        ], app
    assert cards["discord"][1] == "☑️ **Find** [x](https://e.example) <@1> 'y' # now", (
        "backslashes aside, Discord shows the title as it was written"
    )
    plain = "☑️ ∗∗Find∗∗ [x] (https://e.example) <@1> 'y' # now"
    assert cards["teams"][1] == plain.replace("<", "‹").replace(">", "›")
    assert cards["slack"][1] == plain.replace("<", "&lt;").replace(">", "&gt;")
    assert [(step.label, step.detail) for step in (web_steps[0], *web_steps[2:])] == [
        ("Find a book", None),
        ("Read a thread", None),
        ("Search issues", "tracker"),
    ]


def test_no_platform_has_a_bar_color() -> None:
    data = discord_embed.to_embed_data(
        discord_embed.update_activity(discord_embed.EmbedState(), _TURN)
    )
    names = {field.name for field in dataclasses.fields(data)}
    assert not names & {"color", "colour"}, "the Discord card is message text, with no bar"
    blocks = blockkit.to_blocks(blockkit.update_activity(blockkit.State(), _TURN), now=None)
    assert all("color" not in block for block in blocks), "Block Kit has no bar color"
