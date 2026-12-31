"""Pure Block Kit state machine for Slack turn UX.

Ports the Discord ``embed.py`` state machine to Slack Block Kit, dropping the
color-based signaling.

Converts EmbedEvents and the turn's content into State and Block Kit dicts
with zero I/O dependencies. No ``slack_sdk`` or ``anthropic`` imports. The
in-progress card's words come from ``daimon.core.turn.status_lines``, shared
with Discord; ``escape_mrkdwn`` is imported from the sibling ``mrkdwn`` module
(same adapter package boundary; not a cross-adapter import).

Phase reference:
  THINKING     → *Working on it…*  (*Thinking…* with `card_timer`)
  TOOL_RUNNING → *Working on it…*  (a tool call is running; *Working…* with `card_timer`)
  DONE         → collapsed summary (terminal)
  ERROR        → ❌ collapsed summary (terminal)

Status surface shape (non-terminal):
  section  — *Working on it…*  (headline)
  section  — > {escaped draft lines}, the last few  (when any; expand=True)
  context  — *Plan* and the plan, one line each  (when progress plans are on)
  context  — *Details* and the tool lines, likewise  (when the turn has made tool calls)
  section  — the time and the model, with the Cancel button beside them as its accessory
             (action_id="cancel_turn"; style="danger")

Terminal collapse (DONE/ERROR):
  section  — outcome and retry step when needed
  context  — Details: time, cost, tokens, balance

A turn card is blocks only: chat.update keeps a message's old attachments when
it sends none, so a coloured bar cannot be swapped in and out as the card
changes. An error there is marked by a leading cross instead. A notice posted on
its own, which nothing edits afterwards, is a red-barred attachment
(``notice_attachments``).
Preview text entity-escaped via escape_mrkdwn (& first, then < >).
Terminal metrics stay visible in Details.
"""

from __future__ import annotations

from collections.abc import Callable
from typing import Any

from daimon.core.slack_mrkdwn import escape_mrkdwn
from daimon.core.turn.card_state import (
    CardEvent as _CardEvent,
)
from daimon.core.turn.card_state import (
    CardState as State,
)
from daimon.core.turn.card_state import (
    TurnPhase as TurnPhase,
)
from daimon.core.turn.card_state import (
    update as update,
)
from daimon.core.turn.card_state import (
    update_activity as update_activity,
)
from daimon.core.turn.notices import TerminationNotice, fit_notice
from daimon.core.turn.status_lines import (
    SECTION_LABELS,
    CardSection,
    LabelledSection,
    draft_log,
    format_headline,
    format_status,
    format_summary,
    in_card_order,
    literal_text,
)

EmbedEvent = _CardEvent

# Slack rejects a section block whose text exceeds 3,000 characters.
NOTICE_MAX_CHARS = 2900

# ---------------------------------------------------------------------------
# Constants
# ---------------------------------------------------------------------------

_EMOJI_CROSS = "❌"  # ❌

# Discord's error red, so the bar matches on every platform.
ERROR_COLOR = "#ED4245"
# Discord's blurple: the bar of a notice that is information, not a failure.
NEUTRAL_COLOR = "#5865F2"

_TERMINAL_PHASES = frozenset({TurnPhase.DONE, TurnPhase.ERROR})

# Copy is byte-identical to the Discord adapter's orphan-retirement embed: the
# two adapters must say the same thing about the same event.
INTERRUPTED_NOTICE: str = (
    "Daimon restarted before this request finished.\n"
    "@mention Daimon with your request to try again."
)

# ---------------------------------------------------------------------------
# Pure functions
# ---------------------------------------------------------------------------


def error_title_block(title: str) -> dict[str, Any]:
    """The bold, cross-led first line of an error card; ``title`` is plain text."""
    return _error_title(escape_mrkdwn(title))


def _error_title(title: str) -> dict[str, Any]:
    return {"type": "section", "text": {"type": "mrkdwn", "text": f"{_EMOJI_CROSS} *{title}*"}}


def error_blocks(title: str, next_step: str) -> list[dict[str, Any]]:
    """An error card for a turn that stopped without a summary: title, then what to do."""
    return [
        error_title_block(title),
        {"type": "section", "text": {"type": "mrkdwn", "text": escape_mrkdwn(next_step)}},
    ]


def error_blocks_from_text(text: str) -> list[dict[str, Any]]:
    """An error card for a notice written as a title line, then the next step.

    ``text`` is mrkdwn, as a plain post's ``text`` is: mentions stay live.
    """
    title, _, next_step = text.strip().partition("\n")
    if not next_step.strip():
        return [_error_title(title)]
    return [
        _error_title(title),
        {"type": "section", "text": {"type": "mrkdwn", "text": next_step.strip()}},
    ]


def notice_attachments(
    text: str, *, neutral: bool = False, blocks: list[dict[str, Any]] | None = None
) -> list[dict[str, Any]]:
    """A red-barred (``neutral``: blurple) attachment carrying one system notice,
    so it never reads as the agent's words.

    For a message posted on its own and never edited: the top-level ``text`` is
    left out (Slack would print it above the bar), and the attachment's
    ``fallback`` stands in for it in notifications. ``blocks`` replace the one
    section, for a notice that carries buttons. ``text`` is mrkdwn, as a plain
    post's ``text`` is: mentions and channel links stay live.
    """
    body = text[:NOTICE_MAX_CHARS]
    return [
        {
            "color": NEUTRAL_COLOR if neutral else ERROR_COLOR,
            "fallback": text,
            "blocks": blocks or [{"type": "section", "text": {"type": "mrkdwn", "text": body}}],
        }
    ]


def notice_fields(
    text: str, *, neutral: bool = False, blocks: list[dict[str, Any]] | None = None
) -> dict[str, Any]:
    """`chat.postMessage`/`postEphemeral` fields for a system notice on its own."""
    return {"attachments": notice_attachments(text, neutral=neutral, blocks=blocks)}


def notice_update_fields(
    text: str, *, neutral: bool = False, blocks: list[dict[str, Any]] | None = None
) -> dict[str, Any]:
    """`chat.update` fields that turn a status card into a system notice."""
    return {"text": "", "blocks": [], **notice_fields(text, neutral=neutral, blocks=blocks)}


def to_fallback_text(state: State) -> str:
    """The running card's headline in plain words, e.g. ``Working on it…``.

    Slack shows it in notifications and to screen readers instead of the blocks.
    """
    return _headline(state, bold=lambda word: word)


def _headline(state: State, *, bold: Callable[[str], str]) -> str:
    return format_headline(
        is_working=state.phase is TurnPhase.TOOL_RUNNING, bold=bold, timed=state.timed
    )


# Slack refuses a section whose text is longer than this.
_SECTION_TEXT_MAX_CHARS = 3000


def _card_lines(lines: tuple[str, ...]) -> str:
    """Each line as text with no live markup, one per line; the context block draws it small."""
    return "\n".join(escape_mrkdwn(literal_text(line)) for line in lines)


def _draft_quote(lines: tuple[str, ...]) -> str:
    """The draft lines as one quoted mrkdwn text of at most `_SECTION_TEXT_MAX_CHARS`.

    Escaping grows a line (``&`` becomes ``&amp;``), so the size is judged after
    it. Over the limit, the oldest lines go first; a last line that is still too
    long is cut so that its escaped form fits.
    """
    quoted = [f"> {escape_mrkdwn(line)}" for line in lines]
    while len(quoted) > 1 and len("\n".join(quoted)) > _SECTION_TEXT_MAX_CHARS:
        quoted.pop(0)
    text = "\n".join(quoted)
    if len(text) <= _SECTION_TEXT_MAX_CHARS:
        return text
    kept: list[str] = []
    room = _SECTION_TEXT_MAX_CHARS - len("> …")
    for char in lines[-1]:
        room -= len(escape_mrkdwn(char))
        if room < 0:
            break
        kept.append(char)
    return f"> {escape_mrkdwn(''.join(kept))}…"


def to_blocks(
    state: State,
    *,
    now: float | None,
    cancel_key: str | None = None,
    answer_visible: bool = False,
) -> list[dict[str, Any]]:
    """Render State into a list of Slack Block Kit block dicts.

    Args:
        state: Current turn State.
        now: Current monotonic time from the caller (``time.monotonic()``).
             Pass ``None`` to omit the elapsed line.
        cancel_key: Optional per-turn routing key for the live Cancel button.

    Returns:
        A list of raw block dicts safe to pass directly to Slack's ``blocks=``
        parameter. No ``slack_sdk.models.blocks`` types — pure dicts (Pitfall 5).

    Non-terminal (THINKING / TOOL_RUNNING):
        - section  : ``*Working on it…*``
        - section  : > {escaped draft lines}, the last three, oldest first  (when any; expand=True)
        - context  : *Plan* and the plan, one line each  (when progress plans are on)
        - context  : *Details* and the tool lines, likewise  (when there are any)
        - section  : the time and the model, one line each, with the Cancel button as its
                     accessory  (action_id="cancel_turn", style="danger"); with neither
                     known, the button alone in an actions block

    Terminal (DONE / ERROR):
        - context  : one line with name, time, cost and money left
                     ERROR adds a separate notice section when available
                     With the footer hidden (``footer_hidden``) DONE is a "Done."
                     section and ERROR its notice, with no summary line
        No actions block (cancel button removed on terminal).
    """
    if state.phase in _TERMINAL_PHASES:
        # Terminal collapse: outcome above, the numbers on one quiet line.
        elapsed = now - state.started_at if now is not None else 0
        summary = format_summary(
            agent_name=None if state.header_customized else state.agent_name,
            elapsed_seconds=elapsed,
            cost=state.cost_str,
            left=state.balance_str,
        )
        blocks: list[dict[str, Any]] = []
        if state.phase is TurnPhase.ERROR:
            if answer_visible:
                # Under an answer: a rule sets Daimon's error apart from the agent's words.
                blocks.append({"type": "divider"})
            blocks.append(error_title_block(state.notice_title or "Something went wrong."))
            if state.notice:
                parts = state.notice.split("\n\n")
                blocks.append(
                    {
                        "type": "section",
                        "text": {"type": "mrkdwn", "text": parts[0]},
                    }
                )
                blocks.extend(
                    {"type": "context", "elements": [{"type": "mrkdwn", "text": part}]}
                    for part in parts[1:]
                    if part
                )
            else:
                blocks.append(
                    {
                        "type": "section",
                        "text": {"type": "mrkdwn", "text": "@mention Daimon to try again."},
                    }
                )
        elif state.footer_hidden or (not answer_visible and state.text_preview is None):
            # With no footer the card still needs a body to replace its progress.
            blocks.append({"type": "section", "text": {"type": "mrkdwn", "text": "Done."}})
        if state.footer_hidden:
            return blocks
        if blocks:
            blocks.append({"type": "divider"})
        blocks.append({"type": "context", "elements": [{"type": "mrkdwn", "text": summary}]})
        return blocks

    # Non-terminal: the headline, then its sections in `CARD_SECTIONS` order.
    headline = _headline(state, bold=lambda word: f"*{word}*")
    blocks: list[dict[str, Any]] = [
        {"type": "section", "text": {"type": "mrkdwn", "text": headline}},
    ]
    sections: dict[CardSection, dict[str, Any]] = {}
    if draft_lines := draft_log(state.earlier_drafts, state.text_preview):
        # expand=True keeps Slack from folding the draft log behind "see more".
        sections["updates"] = {
            "type": "section",
            "expand": True,
            "text": {"type": "mrkdwn", "text": _draft_quote(draft_lines)},
        }
    # The plan, the helpers and the tool lines are drawn alike. Verbatim, so Slack turns no address
    # and no channel name in them into a link.
    labelled: dict[LabelledSection, tuple[str, ...]] = {
        "plan": state.plan_lines,
        "helpers": state.helper_lines,
        "tools": state.tool_lines,
    }
    for name, lines in labelled.items():
        if lines:
            text = f"*{SECTION_LABELS[name]}*\n{_card_lines(lines)}"
            element = {"type": "mrkdwn", "text": text, "verbatim": True}
            sections[name] = {"type": "context", "elements": [element]}
    blocks.extend(in_card_order(sections))

    # Cancel button — present only while the turn is running (non-terminal).
    # A per-turn value lets the listener route clicks before Slack returns the
    # message ts from chat.postMessage.
    cancel_button: dict[str, Any] = {
        "type": "button",
        "action_id": "cancel_turn",
        "text": {"type": "plain_text", "text": "Stop"},
        "style": "danger",
    }
    if cancel_key is not None:
        cancel_button["value"] = cancel_key
    blocks.append({"type": "divider"})
    elapsed = now - state.started_at if now is not None and state.started_at else None
    status = format_status(elapsed_seconds=elapsed, model=state.model_label)
    if status:
        text = "\n".join(escape_mrkdwn(literal_text(line)) for line in status)
        blocks.append(
            {
                "type": "section",
                "text": {"type": "mrkdwn", "text": text},
                "accessory": cancel_button,
            }
        )
    else:  # A section needs text.
        blocks.append({"type": "actions", "elements": [cancel_button]})

    return blocks


def to_interrupted_blocks() -> list[dict[str, Any]]:
    """Render the frozen status card a boot sweep leaves behind.

    Deliberately NOT ``to_blocks(State(phase=TurnPhase.ERROR, ...))``: a fresh
    boot process has the DB row and nothing else -- no agent name, no usage,
    no monotonic start -- so the terminal collapse would render an empty
        agent field and misleading zero usage for a turn that may have
    run 40 minutes.

    Takes no arguments and emits no ``actions`` block, so the Cancel button is
    gone by construction -- there is no live turn left to cancel.
    """
    title, next_step = INTERRUPTED_NOTICE.split("\n", 1)
    return [
        {"type": "section", "text": {"type": "mrkdwn", "text": title}},
        {"type": "section", "text": {"type": "mrkdwn", "text": next_step}},
    ]


def format_termination_notice(notice: TerminationNotice) -> str:
    """Draw the core notice below the ERROR card's title as mrkdwn."""
    lines = [escape_mrkdwn(notice.next_step)]
    work = notice.work_line(lambda name: f"`{escape_mrkdwn(name.replace('`', ''))}`")
    if work is not None:
        lines.append(work)
    tail = notice.ref_line
    return fit_notice(lines, tail=tail, limit=NOTICE_MAX_CHARS)
