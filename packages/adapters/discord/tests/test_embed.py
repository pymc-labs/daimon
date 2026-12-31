"""Tests for the turn card's pure state machine and its message text."""

from __future__ import annotations

import dataclasses
from typing import Literal

import pytest
from daimon.adapters.discord.embed import (
    ANSWER_CHUNK_LIMIT,
    CONTENT_LIMIT,
    SUMMARY_LINE_MAX,
    CardLineLook,
    EmbedEvent,
    EmbedState,
    TurnPhase,
    card_content,
    card_lines,
    embed_fields,
    is_working_content,
    is_working_headline,
    status_text,
    summary_line,
    to_embed_data,
    update,
    update_activity,
    with_summary,
    without_summary_line,
)
from daimon.core.turn.state import ToolUseBlock, TurnState


def _make_state(
    phase: TurnPhase = TurnPhase.THINKING,
    agent_name: str = "test-agent",
    started_at: float = 0.0,
    cost_str: str | None = None,
) -> EmbedState:
    return EmbedState(
        phase=phase,
        agent_name=agent_name,
        started_at=started_at,
        cost_str=cost_str,
    )


def _call(name: str, status: Literal["pending", "complete", "failed"] = "pending") -> ToolUseBlock:
    return ToolUseBlock(
        kind="tool_use", id=f"tu_{name}", type="agent.tool_use", name=name, input={}, status=status
    )


def test_max_length_error_notice_keeps_the_summary_line() -> None:
    tail = "\n\n-# Ref TEST"
    notice = "x" * (950 - len(tail)) + tail
    assert len(notice) == 950
    state = dataclasses.replace(
        _make_state(phase=TurnPhase.ERROR, cost_str="$0.05"),
        notice=notice,
        balance_str="$9.95",
    )
    content = card_content(to_embed_data(state, now=12.0))

    assert content == (
        f"**Something went wrong.**\n{notice}\n"
        "-# test-agent\u2003\u200312s\u2003\u2003$0.05 used\u2003\u2003$9.95"
    ), "bold title, the notice, then the small summary line"
    assert len(content) <= CONTENT_LIMIT


def test_empty_notice_next_step_keeps_retry_text_and_metrics() -> None:
    state = dataclasses.replace(
        _make_state(phase=TurnPhase.ERROR, cost_str="$0.05"),
        notice="Ask an admin to add credit.\n\n-# Ref TEST",
        balance_str="$9.95",
    )
    content = card_content(to_embed_data(state, now=12.0))

    body, summary = content.rsplit("\n", 1)
    assert body == "**Something went wrong.**\nAsk an admin to add credit.\n\n-# Ref TEST"
    assert summary.startswith("-# ") and "$0.05 used" in summary and summary.endswith("$9.95")


def test_a_long_agent_name_gives_way_so_the_summary_fits_under_a_full_chunk() -> None:
    state = dataclasses.replace(
        _make_state(phase=TurnPhase.DONE, agent_name="a_" * 1020, cost_str="$0.042"),
        balance_str="$41.20 left",
    )
    summary = summary_line(to_embed_data(state, now=12.0))

    assert summary is not None and len(summary) <= SUMMARY_LINE_MAX
    assert summary.endswith("…\u2003\u200312s\u2003\u2003$0.042 used\u2003\u2003$41.20 left")
    assert "\\…" not in summary, "a cut never leaves an escape hanging"
    assert len(with_summary("x" * ANSWER_CHUNK_LIMIT, summary)) <= CONTENT_LIMIT, (
        "a full answer chunk still has room for the summary line"
    )


def test_an_agent_name_cannot_break_the_summary_markdown() -> None:
    state = _make_state(phase=TurnPhase.DONE, agent_name="**Ada_bot**\n# big", started_at=0.0)
    summary = summary_line(to_embed_data(state, now=3.0))
    assert summary == "-# \\*\\*Ada\\_bot\\*\\* \\# big\u2003\u20033s", "escaped, on one line"


class TestUpdate:
    def test_message_event_sets_draft_without_touching_phase(self) -> None:
        state = _make_state(phase=TurnPhase.TOOL_RUNNING)
        result = update(state, EmbedEvent(kind="message", label="I'll look that up for you"))
        assert result.text_preview == "I'll look that up for you", "message text becomes the draft"
        assert result.phase == TurnPhase.TOOL_RUNNING, "the phase comes from the turn state only"

    def test_message_event_with_empty_label_keeps_previous_draft(self) -> None:
        with_draft = update(_make_state(), EmbedEvent(kind="message", label="earlier reasoning"))
        result = update(with_draft, EmbedEvent(kind="message", label=""))
        assert result.text_preview == "earlier reasoning", "empty message must not clear the draft"

    def test_message_event_clips_draft_at_120_chars(self) -> None:
        result = update(_make_state(), EmbedEvent(kind="message", label="x" * 400))
        assert result.text_preview is not None
        assert len(result.text_preview) == 121, "120 chars + ellipsis"
        assert result.text_preview.endswith("…")

    def test_done_event_transitions_to_done(self) -> None:
        result = update(_make_state(), EmbedEvent(kind="done"))
        assert result.phase == TurnPhase.DONE, "done moves the card to its terminal phase"

    def test_error_event_records_reason(self) -> None:
        result = update(_make_state(), EmbedEvent(kind="error", label="upstream timeout"))
        assert result.phase == TurnPhase.ERROR, "error moves the card to its terminal phase"
        assert result.error_reason == "upstream timeout", "the label is the footer's reason"


class TestUpdateActivity:
    def test_running_call_reads_as_working(self) -> None:
        result = update_activity(
            _make_state(), TurnState(content=[_call("bash", "complete"), _call("read")])
        )
        assert result.phase == TurnPhase.TOOL_RUNNING, "a pending call means the turn is working"
        assert result.tool_lines == ("☑️ Ran a command", "🔍 Reading a file"), (
            "tool lines come from the turn state"
        )

    def test_no_running_call_reads_as_thinking(self) -> None:
        state = _make_state(phase=TurnPhase.TOOL_RUNNING)
        result = update_activity(state, TurnState(content=[_call("bash", "complete")]))
        assert result.phase == TurnPhase.THINKING, "once every call finished the turn is thinking"

    def test_terminal_state_is_left_alone(self) -> None:
        done = _make_state(phase=TurnPhase.DONE)
        assert update_activity(done, TurnState(content=[_call("bash")])) is done, (
            "a late render must not reopen a finished card"
        )


class TestToEmbedData:
    def test_the_working_card_is_text_headline_drafts_blocks_footer(self) -> None:
        state = dataclasses.replace(
            _make_state(phase=TurnPhase.TOOL_RUNNING, started_at=100.0),
            earlier_drafts=("Reading the logs",),
            text_preview="Checking *the* logs",
            plan_lines=("☑️ Read",),
            tool_lines=("🔍 Reading a file",),
            model_label="Opus 5.5",
        )
        content = card_content(to_embed_data(state, now=165.0))
        assert content == (
            "**Working on it…**\n"
            "> Reading the logs\n"
            "> Checking \\*the\\* logs\n"
            "**Plan**\n-# ☑️ Read\n"
            "**Details**\n-# 🔍 Reading a file"
        ), "the embed's parts, in order, as message text"
        assert is_working_content(content)
        status = status_text(to_embed_data(state, now=165.0))
        assert status == "-# 1m 5s\n-# Opus 5.5", "the time and the model go beside Stop"
        assert is_working_content(status or ""), "a reader never takes them for an answer"

    def test_a_finished_card_is_its_body_over_the_summary(self) -> None:
        state = _make_state(phase=TurnPhase.DONE, agent_name="Atlas")
        data = to_embed_data(state, now=3.0)
        assert card_content(data) == "-# Atlas\u2003\u20033s", "the answer goes above it"
        done = dataclasses.replace(data, description="Done.")
        assert card_content(done) == "Done.\n-# Atlas\u2003\u20033s", "a tool-only finish"
        assert card_content(dataclasses.replace(done, footer=None)) == "Done."
        assert not is_working_content(card_content(done))

    def test_in_progress_is_one_description_with_headline_tools_and_draft(self) -> None:
        state = dataclasses.replace(
            _make_state(phase=TurnPhase.TOOL_RUNNING, started_at=100.0),
            tool_lines=("☑️ Ran a command", "🔍 Reading a file"),
            text_preview="Checking *the* logs",
        )
        data = to_embed_data(state, now=165.0)
        assert data.title == "Working on it…"
        assert data.description == "> Checking \\*the\\* logs"
        assert data.details == "-# ☑️ Ran a command\n-# 🔍 Reading a file"

    def test_in_progress_quotes_the_last_three_draft_lines_oldest_first(self) -> None:
        state = _make_state(phase=TurnPhase.THINKING)
        for line in ("one", "two", "three", "four"):
            state = update(state, EmbedEvent(kind="message", label=line))
        assert to_embed_data(state, now=1.0).description == "> two\n> three\n> four"

    def test_a_worst_case_card_fits_a_message_keeping_headline_and_footer(self) -> None:
        state = _make_state(phase=TurnPhase.THINKING, started_at=100.0)
        for _ in range(3):
            state = update(state, EmbedEvent(kind="message", label="*" * 400))
            state = update(state, EmbedEvent(kind="message", label="`" * 400))
        state = dataclasses.replace(
            state,
            model_label="m" * 200,
            plan_lines=("☑️ " + "x" * 60,) * 6,
            tool_lines=("🔍 " + "y" * 90,) * 6,
        )
        data = to_embed_data(state, now=101.0)
        content = card_content(data)
        status = status_text(data) or ""
        assert len(with_summary(content, status)) <= CONTENT_LIMIT, (
            "Discord refuses a message over 2,000 characters"
        )
        assert content.startswith("**Working on it…**") and status.startswith("-# 1s")
        assert is_working_content(content) and is_working_content(status)

    def test_the_drafts_lead_then_the_plan_and_details_as_small_grey_lines(self) -> None:
        state = dataclasses.replace(
            update(_make_state(phase=TurnPhase.THINKING), EmbedEvent(kind="message", label="one")),
            plan_lines=("☑️ 2 done", "⏳ Fit *model*", "☐ Report", "+1 more"),
            tool_lines=("🔍 Reading a file",),
        )
        data = to_embed_data(state, now=1.0)
        assert data.description == "> one", "the description holds only the latest updates"
        assert embed_fields(data) == [
            ("Plan", "-# ☑️ 2 done\n-# ⏳ Fit \\*model\\*\n-# ☐ Report\n-# \\+1 more"),
            ("Details", "-# 🔍 Reading a file"),
        ], "the plan comes before Details, each line small and grey like the tool lines"

    def test_the_helpers_sit_between_the_plan_and_details_and_the_card_stays_working(self) -> None:
        state = dataclasses.replace(
            _make_state(),
            plan_lines=("⏳ Fit",),
            helper_lines=("☑️ Astra: pricing", "⏳ **Evil** <@1>", "+2 more"),
            tool_lines=("🔍 Reading a file",),
        )
        data = to_embed_data(state, now=1.0)
        assert [name for name, _ in embed_fields(data)] == ["Plan", "Helpers", "Details"]
        assert dict(embed_fields(data))["Helpers"] == (
            "-# ☑️ Astra: pricing\n-# ⏳ \\*\\*Evil\\*\\* \\<@1\\>\n-# \\+2 more"
        )
        assert is_working_content(card_content(data)), "a restart still finds the card to finish"

    def test_a_worst_case_plan_fits_an_embed_field(self) -> None:
        state = _make_state(phase=TurnPhase.THINKING)
        state = dataclasses.replace(state, plan_lines=("☑️ " + "`" * 60 + "…",) * 6)
        plan = to_embed_data(state, now=1.0).plan
        assert plan is not None and len(plan) <= 1024, "Discord caps a field value at 1,024"
        assert plan.count("\\`") == plan.count("`") == 360, "every backtick is escaped"

    @pytest.mark.parametrize(
        ("line", "drawn"),
        [
            ("🔍 Search *issue* <#123>", r"🔍 Search \*issue\* \<\#123\>"),
            ("🔍 [x](https://e.example)", r"🔍 \[x\]\(https\://e.example\)"),
            ("⏳ Check :warning: at 10:30", r"⏳ Check \:warning: at 10:30"),
            ("🔍 __a__ ~~b~~ ||c|| `d`", r"🔍 \_\_a\_\_ \~\~b\~\~ \|\|c\|\| \`d\`"),
            ("🔍 <@1> <@&2> <:x:3> @here", "🔍 \\<@1\\> \\<@&2\\> \\<\\:x:3\\> @\u200bhere"),
            ("1. one", r"1\. one"),
            ("- one", r"\- one"),
            ("# one", r"\# one"),
            ("+3 earlier", r"\+3 earlier"),
        ],
    )
    def test_no_name_can_become_markup_a_mention_or_a_link(self, line: str, drawn: str) -> None:
        state = dataclasses.replace(
            _make_state(phase=TurnPhase.TOOL_RUNNING), tool_lines=(line,), plan_lines=(line,)
        )
        data = to_embed_data(state)
        assert data.details == data.plan == f"-# {drawn}"

    def test_the_longest_plan_and_tool_lines_all_fit_under_the_headline(self) -> None:
        """Six and six at the longest length core gives, and at worst every character escaped."""
        plan = tuple("☑️ " + "p" * 60 + "…" for _ in range(6))
        tools = tuple("⏳ " + "t" * 47 + "… (" + "s" * 20 + ")" for _ in range(6))
        state = dataclasses.replace(
            _make_state(phase=TurnPhase.TOOL_RUNNING, started_at=100.0),
            model_label="m" * 200,
            plan_lines=plan,
            tool_lines=tools,
        )
        content = card_content(to_embed_data(state, now=3700.0))
        assert len(content) <= CONTENT_LIMIT
        assert content.count("\n-# ☑️") == content.count("\n-# ⏳") == 6, "no line gave way"
        assert "`" not in content, "no code styling"
        assert is_working_content(content)

        worst = dataclasses.replace(
            state,
            plan_lines=tuple("☑️ " + "*" * 60 + "…" for _ in range(6)),
            tool_lines=tuple("⏳ " + "*" * 47 + "… (" + "s" * 20 + ")" for _ in range(6)),
        )
        content = card_content(to_embed_data(worst, now=3700.0))
        assert len(content) <= CONTENT_LIMIT
        assert content.count("\n-# ☑️") == content.count("\n-# ⏳") == 6, "still none gave way"

    @pytest.mark.parametrize(
        ("look", "drawn"),
        [
            ("small", "-# ☑️ Read \\*a\\* file\n-# ☐ Next"),
            ("plain", "☑️ Read \\*a\\* file\n☐ Next"),
            ("block", "```\n☑️ Read *a* file\n☐ Next\n```"),
        ],
    )
    def test_each_look_draws_the_same_lines_and_reads_as_a_working_card(
        self, look: CardLineLook, drawn: str
    ) -> None:
        assert card_lines(("☑️ Read *a* file", "☐ Next"), look=look) == drawn
        assert is_working_content(f"**Working on it…**\n**Plan**\n{drawn}\n-# 5s")

    def test_a_card_drawn_in_code_before_this_look_is_still_a_working_card(self) -> None:
        """Cards already posted when a new version starts must still be found and closed."""
        assert is_working_content("**Working on it…**\n**Details**\n`🔍 Reading a file`\n-# 5s")

    def test_a_tool_line_that_ends_like_a_time_is_not_the_summary_line(self) -> None:
        state = dataclasses.replace(
            _make_state(phase=TurnPhase.TOOL_RUNNING), tool_lines=("⏳ Wait 5s",)
        )
        content = card_content(to_embed_data(state))
        assert without_summary_line(content) == content

    def test_footer_none_on_non_terminal(self) -> None:
        state = _make_state(phase=TurnPhase.THINKING)
        data = to_embed_data(state, now=100.0)
        assert data.footer is None

    def test_footer_set_on_done(self) -> None:
        state = _make_state(phase=TurnPhase.DONE, agent_name="my-agent", started_at=100.0)
        data = to_embed_data(state, now=105.0)
        assert data.footer == "my-agent\u2003\u20035s"

    def test_footer_set_on_error(self) -> None:
        state = _make_state(phase=TurnPhase.ERROR, agent_name="my-agent", started_at=0.0)
        data = to_embed_data(state, now=12.0)
        assert data.footer == "my-agent\u2003\u200312s"

    def test_footer_format_with_cost(self) -> None:
        state = dataclasses.replace(
            _make_state(
                phase=TurnPhase.DONE,
                agent_name="Atlas",
                started_at=0.0,
                cost_str="$0.04",
            ),
            balance_str="$12.50 left",
        )
        data = to_embed_data(state, now=12.0)
        assert data.footer == "Atlas\u2003\u200312s\u2003\u2003$0.04 used\u2003\u2003$12.50 left", (
            "one line, fields set apart by em spaces, no dot and no tokens"
        )
        assert data.details is None, "no Details field on a finished card"

    def test_hidden_footer_leaves_done_bare_and_error_its_notice(self) -> None:
        done = dataclasses.replace(
            _make_state(phase=TurnPhase.DONE, agent_name="Atlas", cost_str="$0.04"),
            balance_str="$12.50 left",
            footer_hidden=True,
        )
        assert to_embed_data(done, now=12.0).footer is None, "an admin hid the footer"

        error = dataclasses.replace(
            _make_state(phase=TurnPhase.ERROR, agent_name="Atlas"), footer_hidden=True
        )
        data = to_embed_data(error, now=12.0)
        assert data.footer is None
        assert data.title == "Something went wrong.", "the failure itself is still said"

    def test_footer_omits_cost_when_unpriced(self) -> None:
        state = _make_state(
            phase=TurnPhase.DONE,
            agent_name="Atlas",
            started_at=0.0,
            cost_str=None,
        )
        data = to_embed_data(state, now=12.0)
        assert data.footer == "Atlas\u2003\u200312s", "an unpriced turn drops the cost and its gap"

    def test_done_collapses_to_footer_only_no_checkmark(self) -> None:
        done = to_embed_data(
            _make_state(phase=TurnPhase.DONE, agent_name="Atlas", started_at=0.0), now=3.0
        )
        assert done.title == "", "done collapses to one line — no title"
        assert done.description == "", "done collapses — the activity trail drops away"
        assert done.footer is not None and "✅" not in done.footer, (
            "the one-line summary lives in the footer; success path has no checkmark"
        )
        assert done.footer == "Atlas\u2003\u20033s"
        assert done.details is None

    def test_error_collapses_to_footer_with_cross_and_reason(self) -> None:
        error = to_embed_data(_make_state(phase=TurnPhase.ERROR), now=3.0)
        assert error.title == "Something went wrong."
        assert error.description == "@mention Daimon to try again."
        assert error.footer == "test-agent\u2003\u20033s"
        assert error.details is None

    def test_error_footer_renders_reason_and_summary(self) -> None:
        state = _make_state(
            phase=TurnPhase.ERROR,
            agent_name="Atlas",
            started_at=0.0,
            cost_str=None,
        )
        data = to_embed_data(dataclasses.replace(state, error_reason="rate limited"), now=3.0)
        assert data.footer == "Atlas\u2003\u20033s"
        assert data.title == "Something went wrong."

    def test_update_carries_cost_forward(self) -> None:
        state = _make_state(phase=TurnPhase.THINKING, cost_str="$0.04")
        next_state = update(state, EmbedEvent(kind="done"))
        assert next_state.cost_str == "$0.04", "update carries cost_str forward"

    def test_terminal_phases_have_no_title(self) -> None:
        done = to_embed_data(_make_state(phase=TurnPhase.DONE))
        assert done.title == "", "done collapses to footer-only — no title"

        error = to_embed_data(_make_state(phase=TurnPhase.ERROR))
        assert error.title == "Something went wrong."


class TestHeadline:
    def test_in_progress_with_now_leads_with_state_and_elapsed(self) -> None:
        data = to_embed_data(_make_state(started_at=100.0), now=142.0)
        assert data.title == "Working on it…", "the headline leads the card"

    def test_headline_runs_to_hours(self) -> None:
        state = _make_state(phase=TurnPhase.TOOL_RUNNING, started_at=1.0)
        data = to_embed_data(state, now=1.0 + 2 * 3600 + 3 * 60)
        assert data.title == "Working on it…"

    def test_in_progress_without_now_has_no_elapsed(self) -> None:
        data = to_embed_data(_make_state(started_at=100.0))
        assert data.title == "Working on it…"


def test_card_timer_says_thinking_or_working_and_the_time_and_model_stay_beside_stop() -> None:
    """`card_timer` on: Thinking or Working; off: Working on it. The status row is the same."""
    state = dataclasses.replace(_make_state(started_at=100.0), timed=True, model_label="Opus 5.5")
    data = to_embed_data(state, now=112.0)
    assert data.title == "Thinking…", "no tool runs yet"
    assert data.footer == "12s\nOpus 5.5", "the time is not in the headline"
    running = dataclasses.replace(state, phase=TurnPhase.TOOL_RUNNING, waiting=False)
    assert to_embed_data(running, now=165.0).title == "Working…"
    waiting = dataclasses.replace(state, waiting=True)
    assert to_embed_data(waiting, now=112.0).title == "Waiting for the AI service…"
    plain = dataclasses.replace(state, timed=False)
    assert to_embed_data(plain, now=112.0).footer == data.footer, "off keeps the time and model"


def test_the_previous_releases_working_card_is_still_a_working_card() -> None:
    """Cards posted before a deploy carry the time in the headline and `/model to change`."""
    old = "**Thinking**\u2003\u200312s\n> a draft\n-# Opus 5.5\u2003\u2003/model to change"
    assert is_working_content(old), "the headline with the time, the old footer line"
    assert is_working_headline("**Working**\u2003\u20031m 5s")
    assert is_working_headline("**Waiting for the AI service**\u2003\u20033s")
    assert is_working_headline("**Thinking…**") and is_working_headline("**Working on it…**")
    assert not is_working_content("-# 12s"), "a lone time is a finished card's summary"
