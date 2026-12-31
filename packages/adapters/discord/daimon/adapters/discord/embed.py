"""Pure state machine and text layout for Discord's turn card.

Converts EmbedEvents and the turn's content into EmbedState and EmbedData with
zero I/O dependencies, and lays EmbedData out as the card's message text. The
in-progress card's words come from `daimon.core.turn.status_lines`, shared
with Slack; this module adds the Discord markup. No discord or anthropic
imports.

The card's text is one block within Discord's 2,000 characters: a bold
headline, the quoted draft lines and the Plan and Details blocks in small grey
lines (`card_lines`). A Components V2 card with no stripe shows it, and beside
Stop its status, the time and the model in small `-# ` rows (`status_text`,
`card.LiveCardView`). The answer is plain message text, so its links keep their
previews; it carries one small line for the time and money as its last line
(`summary_line`), which is why answers split at `ANSWER_CHUNK_LIMIT`.
"""

from __future__ import annotations

import itertools
import re
from collections.abc import Callable
from dataclasses import dataclass
from typing import Final, Literal

from daimon.core.turn.card_state import (
    CardEvent as _CardEvent,
)
from daimon.core.turn.card_state import (
    CardState as EmbedState,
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
    LINE_STARTS,
    SECTION_LABELS,
    SUMMARY_GAP,
    draft_log,
    format_headline,
    format_status,
    format_summary,
    in_card_order,
)

EmbedEvent = _CardEvent

# ---------------------------------------------------------------------------
# Output shape
# ---------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class EmbedData:
    """The card's parts, ready to lay out as message text. No discord.py types.

    ``title`` is the headline as plain words; ``headline`` is the same line in
    Discord markup, as the card shows it. ``footer`` is the small last line, already
    escaped for markdown; in progress it is the status, one line for the time and
    one for the model.
    """

    phase: TurnPhase
    title: str
    description: str
    footer: str | None
    plan: str | None = None
    helpers: str | None = None
    details: str | None = None
    headline: str = ""


# ---------------------------------------------------------------------------
# Constants
# ---------------------------------------------------------------------------

_TERMINAL_PHASES = frozenset({TurnPhase.DONE, TurnPhase.ERROR})

#: Discord caps a message's text at 2,000 characters.
CONTENT_LIMIT: Final = 2000
#: The summary line (`-# ` and the footer) never runs longer than this.
SUMMARY_LINE_MAX: Final = 99
#: An answer chunk leaves room for a line break and the summary line under it.
ANSWER_CHUNK_LIMIT: Final = CONTENT_LIMIT - 1 - SUMMARY_LINE_MAX

_NOTICE_MAX_CHARS = 950
_TITLE_MAX_CHARS = 256
_SUBTEXT = "-# "
# The footer's words, after the subtext marker, so the line stays within its maximum.
_FOOTER_MAX_CHARS = SUMMARY_LINE_MAX - len(_SUBTEXT)

# ---------------------------------------------------------------------------
# Pure functions
# ---------------------------------------------------------------------------


def escape_markdown(text: str) -> str:
    """Escape Discord markdown so truncated preview text renders literally
    (a clipped draft can otherwise leave unclosed code fences / bold markers)."""
    for char in r"\`*_~|>[]()#":
        text = text.replace(char, f"\\{char}")
    return text


def _one_line(text: str) -> str:
    """``text`` on one line: a line break would end the small footer line early."""
    return text.replace("\r", " ").replace("\n", " ")


def _clip(text: str, limit: int) -> str:
    """``text`` within ``limit``; a cut never leaves an escape hanging before the ellipsis."""
    if len(text) <= limit:
        return text
    return text[: max(0, limit - 1)].rstrip("\\") + "…"


def _bold(word: str) -> str:
    return f"**{word}**"


# Discord also treats mentions, custom emoji, timestamps, addresses and list marks as markup.
_ADDRESS_OR_EMOJI = re.compile(r":(?=//|[A-Za-z0-9+-]*[A-Za-z][A-Za-z0-9+-]*:)")
_LIST_MARK = re.compile(r"\A(\d*)([-+.])")
_MASS_MENTION = re.compile(r"@(?=everyone|here)")


def _escape_line(line: str) -> str:
    """One card line that Discord draws exactly as written, whoever wrote it."""
    line = _ADDRESS_OR_EMOJI.sub(r"\\:", escape_markdown(line).replace("<", "\\<"))
    # A backslash stops the drawing of a mass mention but not the ping, so split the word.
    return _LIST_MARK.sub(r"\1\\\2", _MASS_MENTION.sub("@\u200b", line))


CardLineLook = Literal["small", "plain", "block"]


def card_lines(lines: tuple[str, ...], *, look: CardLineLook = "small") -> str | None:
    """The plan or the tool lines as one text, a row each; None when there are none.

    The one place their look is chosen: ``small`` grey rows, ``plain`` text, or one code
    ``block``. Discord reads ``-# `` at the start of a row only, so each row has its own.
    """
    if not lines:
        return None
    if look == "block":
        return "\n".join(("```", *(line.replace("`", "'") for line in lines), "```"))
    mark = _SUBTEXT if look == "small" else ""
    return "\n".join(f"{mark}{_escape_line(line)}" for line in lines)


def to_embed_data(state: EmbedState, *, now: float | None = None) -> EmbedData:
    """Render EmbedState into an EmbedData output shape.

    now: current monotonic time (pass time.monotonic() from caller).
    Terminal phases put name, time, cost and money left on one footer line.
    """
    if state.phase in _TERMINAL_PHASES:
        # Terminal turns drop the activity trail; the footer carries the
        # numbers on one quiet line.
        elapsed = now - state.started_at if now is not None else 0
        numbers = format_summary(
            agent_name=None, elapsed_seconds=elapsed, cost=state.cost_str, left=state.balance_str
        )
        # The name gives way so the numbers always fit the footer line.
        room = _FOOTER_MAX_CHARS - len(numbers) - len(SUMMARY_GAP)
        name = _clip(escape_markdown(_one_line(state.agent_name)), room) if room > 1 else ""
        footer = format_summary(
            agent_name=name or None,
            elapsed_seconds=elapsed,
            cost=state.cost_str,
            left=state.balance_str,
        )
        description = ""
        title = ""
        if state.phase is TurnPhase.ERROR:
            title = _clip(
                escape_markdown(_one_line(state.notice_title or "Something went wrong.")),
                _TITLE_MAX_CHARS,
            )
            description = state.notice or "@mention Daimon to try again."
        return EmbedData(
            phase=state.phase,
            title=title,
            description=description,
            footer=None if state.footer_hidden else _clip(_one_line(footer), _FOOTER_MAX_CHARS),
        )

    # In progress: the latest draft lines under the headline, then the plan, the helpers
    # and the tool lines (`embed_fields`), drawn alike by `card_lines`.
    elapsed_seconds = now - state.started_at if now is not None and state.started_at else None

    def headline(bold: Callable[[str], str]) -> str:
        return format_headline(
            is_working=state.phase is TurnPhase.TOOL_RUNNING,
            bold=bold,
            waiting=state.waiting,
            timed=state.timed,
        )

    draft_lines = draft_log(state.earlier_drafts, state.text_preview)
    status = format_status(elapsed_seconds=elapsed_seconds, model=_one_line(state.model_label))
    footer = "\n".join(_clip(escape_markdown(line), _FOOTER_MAX_CHARS) for line in status)
    return EmbedData(
        phase=state.phase,
        title=headline(lambda word: word),
        headline=headline(_bold),
        description="\n".join(f"> {escape_markdown(line)}" for line in draft_lines),
        footer=footer or None,
        plan=card_lines(state.plan_lines),
        helpers=card_lines(state.helper_lines),
        details=card_lines(state.tool_lines),
    )


def embed_fields(data: EmbedData) -> list[tuple[str, str]]:
    """The Plan, Helpers and Details blocks as ``(name, value)``, in `CARD_SECTIONS` order.

    Each stays short: at most ``MAX_PLAN_LINES``, ``MAX_HELPER_LINES`` or ``MAX_TOOL_LINES`` lines.
    """
    return in_card_order(
        {
            "plan": (SECTION_LABELS["plan"], data.plan) if data.plan is not None else None,
            "helpers": (SECTION_LABELS["helpers"], data.helpers)
            if data.helpers is not None
            else None,
            "tools": (SECTION_LABELS["tools"], data.details) if data.details is not None else None,
        }
    )


def summary_line(data: EmbedData) -> str | None:
    """The small last line with the time and money, or None when there is none to show."""
    return f"{_SUBTEXT}{data.footer}" if data.footer else None


def status_text(data: EmbedData) -> str | None:
    """The working card's time and model, a small `-# ` row each, or None when neither is known."""
    return (
        "\n".join(f"{_SUBTEXT}{line}" for line in data.footer.split("\n")) if data.footer else None
    )


def with_summary(text: str, summary: str | None) -> str:
    """``text`` with ``summary`` as its last line; an answer chunk leaves room for it."""
    return "\n".join(part for part in (text, summary) if part)


_DURATION = r"\d+s|\d+m \d+s|\d+h \d+m"
_GAP = re.escape(SUMMARY_GAP)
# A finished card's or answer's summary line: an optional name, the time, then the money.
_SUMMARY_LINE = re.compile(
    rf"\n?{re.escape(_SUBTEXT)}(?:[^\n]*{_GAP})?(?:{_DURATION})(?:{_GAP}[^\n]*)?\Z"
)


def without_summary_line(text: str) -> str:
    """``text`` without the summary line a finished answer or card ends with.

    The line is for the person reading the thread; an agent reading the thread
    back sees the answer as it was written.
    """
    return _SUMMARY_LINE.sub("", text)


def card_content(data: EmbedData) -> str:
    """The whole card as message text, within `CONTENT_LIMIT`.

    In progress: the bold headline, the quoted draft lines and the Plan, Helpers and
    Details blocks, without the status (`status_text`), which the card shows
    beside Stop. The headline never gives way; the oldest draft lines do first,
    then the last lines of the blocks. Finished: the error's bold title and
    notice, or the body (``Done.``, or nothing), over the summary line.
    """
    foot = summary_line(data)
    if data.phase is TurnPhase.ERROR:
        return with_summary(f"{_bold(data.title)}\n{data.description}", foot)
    if data.phase is TurnPhase.DONE:
        return with_summary(data.description, foot)
    drafts = data.description.splitlines()
    blocks = [
        line for name, value in embed_fields(data) for line in (_bold(name), *value.split("\n"))
    ]

    def render() -> str:
        return "\n".join([data.headline, *drafts, *blocks])

    while len(render()) > CONTENT_LIMIT and drafts:
        drafts.pop(0)
    while len(render()) > CONTENT_LIMIT and blocks:
        blocks.pop()
    return render()


def _headline_pattern(bold: Callable[[str], str]) -> re.Pattern[str]:
    """Every headline `format_headline` draws with ``bold``, and the release before's.

    That release wrote the word without an ellipsis, then the time after the gap.
    """
    shapes = {
        re.escape(format_headline(is_working=is_working, bold=bold, waiting=waiting, timed=timed))
        for is_working, waiting, timed in itertools.product((False, True), repeat=3)
    }
    for word in ("Thinking", "Working", "Waiting for the AI service"):
        shapes.add(f"{re.escape(bold(word))}(?:{_GAP}(?:{_DURATION}))?")
    return re.compile("|".join(sorted(shapes)))


# The status row posted apart from the card: the time, then the model.
_STATUS = re.compile(rf"{re.escape(_SUBTEXT)}(?:{_DURATION})\n{re.escape(_SUBTEXT)}[^\n]+")
_HEADLINE = _headline_pattern(_bold)
_PLAIN_HEADLINE = _headline_pattern(lambda word: word)
_SECTION_HEADS = frozenset(_bold(label) for label in SECTION_LABELS.values())


def is_working_headline(text: str, *, markup: bool = True) -> bool:
    """Whether ``text`` is an in-progress card's headline; ``markup=False`` for plain words."""
    return (_HEADLINE if markup else _PLAIN_HEADLINE).fullmatch(text) is not None


def is_working_content(text: str) -> bool:
    """Whether ``text`` is an in-progress card (`card_content`) or its status row
    (`status_text`), never a finished answer.

    The first line is a working headline and every other line is one the
    in-progress card draws: a quoted draft, a block's name, a plan or tool
    line in any look (`card_lines`; one in inline code is from a release before it),
    or a small `-# ` line (the status, and a release before's footer). A ``-# name``
    byline above the headline (`fallback_name_prefix`, when the agent's webhook
    can't be used) is allowed.
    """
    if _STATUS.fullmatch(text):
        return True
    lines = text.split("\n")
    if len(lines) > 1 and lines[0].startswith(_SUBTEXT) and is_working_headline(lines[1]):
        lines = lines[1:]
    first, *rest = lines
    return is_working_headline(first) and all(
        not line
        or line.startswith(("> ", _SUBTEXT, *LINE_STARTS, "\\+"))
        or line in _SECTION_HEADS
        or (len(line) >= 2 and line[0] == line[-1] == "`")
        for line in rest
    )


def format_termination_notice(notice: TerminationNotice) -> str:
    """Draw the core notice below the ERROR card's title, in Discord markdown."""
    lines = [escape_markdown(notice.next_step)]
    if (work := notice.work_line()) is not None:
        lines.append(f"-# {escape_markdown(work)}")
    tail = f"-# {notice.ref_line}" if notice.ref_line else None
    return fit_notice(lines, tail=tail, limit=_NOTICE_MAX_CHARS)
