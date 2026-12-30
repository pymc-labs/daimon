"""Words for the in-progress turn card, shared by the chat adapters.

Discord, Slack and Teams all draw a headline, the last few draft lines, the
progress plan and a block of tool lines from the same `TurnState`, in the
order `CARD_SECTIONS` gives; this module owns the words and that order so the
cards cannot drift, and each adapter adds only its own markup.

A tool line names the tool: by its title where Daimon knows one (its own tools and an
attached server's reviewed ones, `_named`), else by its code name spelled out with the
server name when enabled. The icon alone says whether it runs, finished or failed.
Its arguments stay off the card, because they can hold anything a model or a person
typed, keys included. One exception is a call to a connection, which names the
connection and its tool. The other is a short
allowlist of the sandbox's own built-in tools, each showing one field
that says where it looked and cannot carry a secret on its own: the search
query, the web page's host name, the file's base name (`_DETAILS`).
"""

from __future__ import annotations

import re
from collections import Counter
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from pathlib import PurePosixPath
from typing import Literal, cast
from urllib.parse import urlsplit

from daimon.core.stores.domain import HelperAskStatus
from daimon.core.tool_safety import DAIMON_SERVER_NAME, PROXY_TOOL_NAME
from daimon.core.tool_titles import DAIMON_TOOL_TITLES, one_line, reviewed_tool_title
from daimon.core.turn.outcomes import (
    HelperLine,
    current_outcome,
    server_tool_title,
    tool_server_names_shown,
)
from daimon.core.turn.state import ContentBlock, ToolUseBlock, called_tool, daimon_tool_input
from mux.profiles import get_profile

MAX_TOOL_LINES = 6
DRAFT_LOG_LINES = 3
# Three draft lines share the card, so each is cut short.
DRAFT_LINE_MAX_CHARS = 120
MAX_PLAN_LINES = 6
PLAN_TOOL = "update_plan"
MAX_HELPER_LINES = 6
# The tools that ask, wait for, stop and list helpers: the Helpers section says it all.
HELPER_TOOLS: frozenset[str] = frozenset(
    {"ask_helper", "wait_for_helpers", "stop_helper", "list_helpers"}
)
_HELPER_NAME_MAX_CHARS = 24
_LABEL_MAX_CHARS = 48
_DETAIL_MAX_CHARS = 40
_PLAN_STEP_MAX_CHARS = 60
# Em spaces: chat clients collapse runs of plain spaces but keep these.
SUMMARY_GAP = "\u2003\u2003"

# ☑️ and ⏳ rather than ✔️ and 🖋️: those two are dark glyphs that all but
# vanish on a dark theme.
_DONE_ICON = "☑️"
_FAILED_ICON = "🚫"
# A stopped helper was asked to end: calmer than a failed one.
_STOPPED_ICON = "⏹️"
_WRITE_ICON = "⏳"
_LIST_ICON = "📜"
_LOOKUP_ICON = "🔍"

PlanStatus = Literal["pending", "in_progress", "completed"]
# The card's own icons: done as a finished tool, in progress as a running one, and an
# empty box for a step still to come, so every step starts with one in any font.
_PENDING_ICON = "☐"
_PLAN_ICONS: Mapping[PlanStatus, str] = {
    "completed": f"{_DONE_ICON} ",
    "in_progress": f"{_WRITE_ICON} ",
    "pending": f"{_PENDING_ICON} ",
}
_HELPER_ICONS: Mapping[HelperAskStatus, str] = {
    "queued": _PENDING_ICON,
    "running": _WRITE_ICON,
    "done": _DONE_ICON,
    "failed": _FAILED_ICON,
    "stopped": _STOPPED_ICON,
}
# What stays in view when there are too many helpers: running first, then queued.
_HELPER_KEEP_ORDER: Mapping[HelperAskStatus, int] = {"running": 0, "queued": 1}
#: How a plan or tool line starts: an icon, or the count of the lines folded away.
LINE_STARTS: tuple[str, ...] = (
    _DONE_ICON,
    _FAILED_ICON,
    _STOPPED_ICON,
    _WRITE_ICON,
    _LIST_ICON,
    _LOOKUP_ICON,
    _PENDING_ICON,
    "+",
)


CardSection = Literal["updates", "plan", "helpers", "tools"]
# Under the headline, top down: the agent's latest updates (the draft lines)
# first, as what a person reads for, then the plan, the helpers, then the tool lines.
CARD_SECTIONS: tuple[CardSection, ...] = ("updates", "plan", "helpers", "tools")
# The plan, the helpers and the tool lines are drawn alike: a small header, then one line each.
LabelledSection = Literal["plan", "helpers", "tools"]
SECTION_LABELS: Mapping[LabelledSection, str] = {
    "plan": "Plan",
    "helpers": "Helpers",
    "tools": "Details",
}


def in_card_order[T](sections: Mapping[CardSection, T | None]) -> list[T]:
    """An adapter's drawn sections in `CARD_SECTIONS` order; a missing or None one drops out."""
    return [part for name in CARD_SECTIONS if (part := sections.get(name)) is not None]


@dataclass(frozen=True, slots=True)
class _Narration:
    icon: str
    running: str
    finished: str


# The sandbox toolset's built-in tools, by the lowercase name Managed Agents reports.
_BUILT_IN: Mapping[str, _Narration] = {
    "bash": _Narration(_WRITE_ICON, "Running a command", "Ran a command"),
    "read": _Narration(_LOOKUP_ICON, "Reading a file", "Read a file"),
    "write": _Narration(_WRITE_ICON, "Writing a file", "Wrote a file"),
    "edit": _Narration(_WRITE_ICON, "Editing a file", "Edited a file"),
    "glob": _Narration(_LIST_ICON, "Listing files", "Listed files"),
    "grep": _Narration(_LOOKUP_ICON, "Searching files", "Searched files"),
    "web_fetch": _Narration(_LOOKUP_ICON, "Fetching a web page", "Fetched a web page"),
    "web_search": _Narration(_LOOKUP_ICON, "Searching the web", "Searched the web"),
}
# Any other tool's icon, by the first of these verbs in its name; else it writes.
_VERB_ICONS: Mapping[str, str] = {
    "discover": _LIST_ICON,
    "list": _LIST_ICON,
    "search": _LOOKUP_ICON,
    "get": _LOOKUP_ICON,
    "query": _LOOKUP_ICON,
    "read": _LOOKUP_ICON,
    "fetch": _LOOKUP_ICON,
    "view": _LOOKUP_ICON,
}
_WORD_BREAK = re.compile(r"[\s_.-]+|(?<=[a-z0-9])(?=[A-Z])")
_HOST_NAME = re.compile(r"[a-z0-9.-]{1,253}")


def _query_detail(value: object) -> str | None:
    return value if isinstance(value, str) else None


def _host_detail(value: object) -> str | None:
    """The host alone: a URL's path, query and user info can carry a token."""
    if not isinstance(value, str):
        return None
    try:
        host = urlsplit(value.strip()).hostname
    except ValueError:
        return None
    return host if host is not None and _HOST_NAME.fullmatch(host) else None


def _base_name_detail(value: object) -> str | None:
    """The base name alone: the directories above it say nothing the person needs."""
    if not isinstance(value, str):
        return None
    return PurePosixPath(value.replace("\\", "/")).name or None


# Built-in tools whose line may show one field of their input, and how to read it.
_DETAILS: Mapping[str, tuple[tuple[str, ...], Callable[[object], str | None]]] = {
    "web_search": (("query",), _query_detail),
    "web_fetch": (("url",), _host_detail),
    "read": (("file_path", "path"), _base_name_detail),
    "write": (("file_path", "path"), _base_name_detail),
    "edit": (("file_path", "path"), _base_name_detail),
}


def format_duration(seconds: float) -> str:
    """``12s``, ``1m 5s`` or ``2h 3m``; negative durations clamp to zero."""
    total = max(0, int(seconds))
    if total < 60:
        return f"{total}s"
    minutes, secs = divmod(total, 60)
    if minutes < 60:
        return f"{minutes}m {secs}s"
    hours, minutes = divmod(minutes, 60)
    return f"{hours}h {minutes}m"


def backend_footer_text() -> str | None:
    """The current admitted backend, with no default or provider text reflection."""
    observation = current_outcome.get()
    if observation is None or observation.backend_profile is None:
        return None
    return get_profile(observation.backend_profile).provider


def format_summary(
    *, agent_name: str | None, elapsed_seconds: float, cost: str | None, left: str | None
) -> str:
    """The finished card's one line: ``Ada  12s  $0.042 used  $41.20 left``.

    Fields are set apart by space alone, never a dot or a bar; a missing one
    drops out with its gap.
    """
    fields = [
        agent_name or None,
        format_duration(elapsed_seconds),
        cost
        if cost in ("Cost unknown", "Cost partial")
        else f"{cost} used"
        if cost is not None
        else None,
        left,
        backend_footer_text(),
    ]
    return SUMMARY_GAP.join(field for field in fields if field)


def format_headline(
    *, is_working: bool, bold: Callable[[str], str], waiting: bool = False, timed: bool = False
) -> str:
    """One short working label; the time and the model sit by Stop (`format_status`).

    With ``timed`` (`card_timer`) the label says Working while a tool runs, else
    Thinking.
    """
    if not timed:
        return bold("Waiting for the AI service…" if waiting else "Working on it…")
    word = "Waiting for the AI service" if waiting else "Working" if is_working else "Thinking"
    return bold(f"{word}…")


def format_status(*, elapsed_seconds: float | None, model: str) -> tuple[str, ...]:
    """The lines beside Stop: the time so far, then the model; an unknown one drops out."""
    elapsed = format_duration(elapsed_seconds) if elapsed_seconds is not None else ""
    return tuple(line for line in (elapsed, model) if line)


def format_draft(text: str) -> str:
    """The draft on one line, cut at ``DRAFT_LINE_MAX_CHARS``, so one quote marker covers it."""
    return _one_line(text, DRAFT_LINE_MAX_CHARS)


def roll_draft(earlier: Sequence[str], latest: str | None, new: str) -> tuple[tuple[str, ...], str]:
    """Add ``new`` to the draft log: ``(earlier lines, latest line)``.

    The log keeps the last ``DRAFT_LOG_LINES`` lines, so at most that many
    including ``new``; a line equal to the latest one is not added twice.
    """
    if new == latest:
        return tuple(earlier), new
    lines = (*earlier, latest) if latest else tuple(earlier)
    return lines[-(DRAFT_LOG_LINES - 1) :], new


def draft_log(earlier: Sequence[str], latest: str | None) -> tuple[str, ...]:
    """The lines a card shows first under its headline, oldest first."""
    return (*earlier, latest) if latest else tuple(earlier)


def has_running_tool(content: Sequence[ContentBlock]) -> bool:
    """Whether any tool call in the turn is still waiting on its result."""
    return any(isinstance(block, ToolUseBlock) and block.status == "pending" for block in content)


def format_tool_lines(
    content: Sequence[ContentBlock],
    *,
    finished_ids: Sequence[str] = (),
    plan_shown: bool = False,
    helpers_shown: bool = False,
) -> tuple[str, ...]:
    """Finished calls, then running ones, within MAX_TOOL_LINES; running ones win.

    Finished calls read in the order they finished, per ``finished_ids``; any
    it does not list come first, in call order. Older calls fold into one
    ``+N earlier`` line on top. Lines are plain text for the adapter to escape;
    they carry no backtick, which not every client can escape. With ``plan_shown``, plan updates
    are drawn as the plan (`format_plan_lines`), so they get no line here;
    with ``helpers_shown``, so do the helper tools (`is_helper_call`).
    """
    calls = [
        block
        for block in content
        if isinstance(block, ToolUseBlock)
        and not (plan_shown and _is_plan_call(block))
        and not (helpers_shown and is_helper_call(block))
    ]
    running = [call for call in calls if call.status == "pending"][-MAX_TOOL_LINES:]
    budget = MAX_TOOL_LINES - len(running)
    finish_order = {tool_id: i for i, tool_id in enumerate(finished_ids)}
    finished = sorted(
        (call for call in calls if call.status != "pending"),
        key=lambda call: finish_order.get(call.id, -1),
    )
    finished = finished[-budget:] if budget else []
    hidden = len(calls) - len(running) - len(finished)
    lines = [f"+{hidden} earlier"] if hidden else []
    lines += [_tool_line(call) for call in (*finished, *running)]
    return tuple(line.replace("`", "'") for line in lines)


def _tool_line(call: ToolUseBlock) -> str:
    is_finished = call.status != "pending"
    narration = _BUILT_IN.get(call.name) if call.type == "agent.tool_use" else None
    if narration is not None:
        icon = narration.icon
        label = narration.finished if is_finished else narration.running
        if (detail := _built_in_detail(call)) is not None:
            label = f"{label}: {detail}"
    else:
        icon, label, server = _named(call)
        if server:
            label = f"{label} ({server})"
    if is_finished:
        icon = _FAILED_ICON if call.status == "failed" else _DONE_ICON
    return f"{icon} {label}"


def tool_label(call: ToolUseBlock) -> tuple[str, str | None]:
    """A call's label and its detail, without icons, for a surface that draws its own."""
    narration = _BUILT_IN.get(call.name) if call.type == "agent.tool_use" else None
    if narration is not None:
        label = narration.finished if call.status != "pending" else narration.running
        return label, _built_in_detail(call)
    _, label, server = _named(call)
    return label, server


def _named(call: ToolUseBlock) -> tuple[str, str, str | None]:
    """A call's icon, its title or code name spelled out, and any server shown with it.

    A title from outside is other people's words: here it becomes one short line of
    printable characters, and each adapter escapes its own markup. Daimon's search proxy
    shows the tool it runs, only ever in Daimon's own words for it.
    """
    name = call.name
    ran, server = called_tool(call)
    if server != call.mcp_server_name:  # a connection's tool, by the names the agent gave
        name = one_line(ran)
        title = one_line(server_tool_title((server or "").strip().casefold(), ran) or "")
        server = _one_line(server or "", _DETAIL_MAX_CHARS)
    else:
        inner: object = call.input.get("name")
        if (
            server == DAIMON_SERVER_NAME
            and name == PROXY_TOOL_NAME
            and isinstance(inner, str)
            and inner in DAIMON_TOOL_TITLES
        ):
            name = inner
        title = reviewed_tool_title(server, name)
    icon, spelled_out = _humanize(name)
    if title:
        return icon, _clip(title), None
    return icon, _clip(spelled_out), server if server and tool_server_names_shown() else None


def _humanize(name: str) -> tuple[str, str]:
    """``search_issues`` -> the lookup icon and ``Search issues``."""
    words = [word for word in _WORD_BREAK.split(name) if word] or [name]
    icon = next(
        (_VERB_ICONS[word.lower()] for word in words if word.lower() in _VERB_ICONS), _WRITE_ICON
    )
    # Lowercase a camelCase word's capital, but leave acronyms such as SQL alone.
    words = [word.lower() if word.istitle() else word for word in words]
    words[0] = words[0][:1].upper() + words[0][1:]
    return icon, " ".join(words)


def _clip(text: str) -> str:
    return text if len(text) <= _LABEL_MAX_CHARS else text[: _LABEL_MAX_CHARS - 1] + "…"


def _one_line(text: str, limit: int) -> str:
    """Printable characters on one line, cut at ``limit`` with an ellipsis."""
    flat = one_line(text)
    return flat[:limit] + "…" if len(flat) > limit else flat


# Emphasis marks at a word's edge (an underscore inside a name marks nothing), and what
# they are drawn as; a Markdown link; an emoji's name.
_EMPHASIS = re.compile(r"[*~]|(?<![^\W_])_|_(?![^\W_])")
_LOOKS_LIKE = str.maketrans({"*": "∗", "~": "∼", "_": "ˍ"})
_EMOJI_NAME = re.compile(r":([A-Za-z0-9_+-]*[A-Za-z][A-Za-z0-9_+-]*):")


def literal_text(line: str) -> str:
    """``line`` with no markup left in it, for a client that offers no escape character.

    Slack's text and a Teams card both format ``*``, ``_`` and ``~`` and neither documents
    a way to escape them, so each mark becomes a character that looks like it.
    """
    line = _EMPHASIS.sub(lambda mark: mark.group().translate(_LOOKS_LIKE), line)
    return _EMOJI_NAME.sub(r"∶\1∶", line).replace("](", "] (").replace("`", "'")


def _built_in_detail(call: ToolUseBlock) -> str | None:
    """The one allowlisted field of a built-in call, on one short line, or None."""
    entry = _DETAILS.get(call.name)
    if entry is None:
        return None
    keys, read = entry
    value = next((call.input[key] for key in keys if key in call.input), None)
    detail = read(value)
    if detail is None:
        return None
    return _one_line(detail, _DETAIL_MAX_CHARS) or None


@dataclass(frozen=True, slots=True)
class PlanStep:
    step: str
    status: PlanStatus


def _is_plan_call(block: ToolUseBlock) -> bool:
    return daimon_tool_input(block, PLAN_TOOL) is not None


def is_helper_call(block: ToolUseBlock) -> bool:
    """Whether the call is a `HELPER_TOOLS` one, direct or through Daimon's proxy, failed or
    not, or the self-hosted agent's own `delegate`."""
    if block.type == "agent.tool_use" and block.name == "delegate":
        return True
    if block.mcp_server_name != DAIMON_SERVER_NAME:
        return False
    return (
        block.input.get("name") if block.name == PROXY_TOOL_NAME else block.name
    ) in HELPER_TOOLS


def plan_steps(content: Sequence[ContentBlock]) -> tuple[PlanStep, ...]:
    """The steps of the turn's latest plan update; a malformed step is left out."""
    for block in reversed(content):
        if not isinstance(block, ToolUseBlock):
            continue
        arguments = daimon_tool_input(block, PLAN_TOOL)
        if arguments is None:
            continue
        raw: object = arguments.get("steps")
        if not isinstance(raw, list):
            return ()
        steps: list[PlanStep] = []
        for item in raw:  # pyright: ignore[reportUnknownVariableType]  # model-written JSON
            if not isinstance(item, dict):
                continue
            entry = cast("dict[str, object]", item)
            text, status = entry.get("step"), entry.get("status")
            if isinstance(text, str) and text.strip() and status in _PLAN_ICONS:
                steps.append(PlanStep(text, cast("PlanStatus", status)))
        return tuple(steps)
    return ()


def format_plan_lines(content: Sequence[ContentBlock]) -> tuple[str, ...]:
    """The latest plan as a checklist within MAX_PLAN_LINES, oldest step first.

    Finished steps at the top fold into one ``N done`` line first, so the step
    in progress stays in view; a plan still too long ends in ``+N more``. Lines
    are plain text without a backtick, like the tool lines.
    """
    steps = list(plan_steps(content))
    folded = 0
    while len(steps) + (1 if folded else 0) > MAX_PLAN_LINES and steps[0].status == "completed":
        steps.pop(0)
        folded += 1
    lines = [f"{_DONE_ICON} {folded} done"] if folded else []
    lines += [
        f"{_PLAN_ICONS[step.status]}{_one_line(step.step, _PLAN_STEP_MAX_CHARS)}" for step in steps
    ]
    if len(lines) > MAX_PLAN_LINES:
        hidden = len(lines) - (MAX_PLAN_LINES - 1)
        lines = [*lines[: MAX_PLAN_LINES - 1], f"+{hidden} more"]
    return tuple(line.replace("`", "'") for line in lines)


def labelled_helpers(helpers: Sequence[HelperLine]) -> tuple[HelperLine, ...]:
    """The helpers as every card words them, first asked first.

    A name and a title are other people's words: each becomes one short line of printable
    characters, and each adapter escapes its own markup. Lines that would read the same get
    a number in the order asked (``Copy 1``, ``Copy 2``), which never changes while the turn
    runs.
    """
    clean = [
        HelperLine(
            _one_line(helper.name, _HELPER_NAME_MAX_CHARS),
            _one_line(helper.title or "", _PLAN_STEP_MAX_CHARS) or None,
            helper.status,
        )
        for helper in helpers
    ]
    same = Counter((helper.name, helper.title) for helper in clean)
    seen: Counter[tuple[str, str | None]] = Counter()
    labelled: list[HelperLine] = []
    for helper in clean:
        key = (helper.name, helper.title)
        seen[key] += 1
        name = f"{helper.name} {seen[key]}" if same[key] > 1 else helper.name
        labelled.append(HelperLine(name, helper.title, helper.status))
    return tuple(labelled)


def shown_helpers(helpers: Sequence[HelperLine]) -> tuple[tuple[HelperLine, ...], int]:
    """The helpers a card draws (`labelled_helpers`), and how many more there are.

    At most ``MAX_HELPER_LINES``, the last of them the count of the rest, so running
    helpers stay in view, then queued ones.
    """
    clean = labelled_helpers(helpers)
    if len(clean) <= MAX_HELPER_LINES:
        return clean, 0
    room = MAX_HELPER_LINES - 1
    ranked = sorted(
        range(len(clean)), key=lambda i: (_HELPER_KEEP_ORDER.get(clean[i].status, 2), i)
    )
    return tuple(clean[i] for i in sorted(ranked[:room])), len(clean) - room


def format_helper_lines(helpers: Sequence[HelperLine]) -> tuple[str, ...]:
    """``☑️ Astra: second opinion on pricing``, a line each, ended by ``+N more`` when cut.

    Lines are plain text without a backtick, like the plan lines.
    """
    shown, hidden = shown_helpers(helpers)
    lines = [
        f"{_HELPER_ICONS[helper.status]} {helper.name}{': ' + helper.title if helper.title else ''}"
        for helper in shown
    ]
    if hidden:
        lines.append(f"+{hidden} more")
    return tuple(line.replace("`", "'") for line in lines)


def turn_helpers() -> tuple[HelperLine, ...]:
    """The helpers the turn's agent asked, then the copies its provider runs."""
    observation = current_outcome.get()
    if observation is None:
        return ()
    return (*observation.helpers, *observation.workers.values())


def worker_of_call(tool_use_id: str) -> HelperLine | None:
    """The copy that made a tool call, as its own line on the card reads; None for the agent's
    own call."""
    observation = current_outcome.get()
    if observation is None:
        return None
    lines = labelled_helpers(turn_helpers())[len(observation.helpers) :]
    by_thread = dict(zip(observation.workers, lines, strict=True))
    return by_thread.get(observation.worker_calls.get(tool_use_id, ""))
