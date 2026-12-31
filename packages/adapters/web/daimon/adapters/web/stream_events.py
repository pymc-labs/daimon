"""A turn's state as the web chat shows it, and the events that move one view to the next.

Pure: the lifecycle keeps the clock and the previous view.
"""

from __future__ import annotations

from collections.abc import Collection, Mapping, Sequence
from dataclasses import dataclass
from typing import Literal

from daimon.adapters.web.stream import Event
from daimon.core.stores.domain import WebStep
from daimon.core.turn.outcomes import HelperLine
from daimon.core.turn.reply_links import display_reply_links
from daimon.core.turn.state import ContentBlock, ToolUseBlock, extract_final_response
from daimon.core.turn.status_lines import is_helper_call, shown_helpers, tool_label


@dataclass(frozen=True)
class ReplyView:
    text: str = ""
    steps: tuple[WebStep, ...] = ()
    helpers: tuple[HelperLine, ...] = ()
    """The helpers the running turn's agent asked, as the card draws them; never saved."""
    more_helpers: int = 0
    """How many helpers more than ``helpers`` the agent asked."""


_STATUS: dict[str, Literal["running", "done", "error"]] = {
    "pending": "running",
    "complete": "done",
    "failed": "error",
}


def step_of(call: ToolUseBlock, ms: int | None) -> WebStep:
    label, detail = tool_label(call)
    status = _STATUS[call.status]
    return WebStep(
        id=call.id,
        label=label,
        detail=detail,
        status=status,
        ms=None if status == "running" else ms,
        tool=call.name,
    )


def view_of(
    content: Sequence[ContentBlock],
    *,
    durations_ms: Mapping[str, int],
    hidden: Collection[str] = (),
    shown_text: str = "",
    helpers: Sequence[HelperLine] = (),
) -> ReplyView:
    """The reply in `content`. `hidden` are steps an earlier segment showed finished;
    `shown_text` is the earlier answer before display formatting, when no tool call
    separates it from the current answer. With `helpers`, the helper tools get no step."""
    shown, more = shown_helpers(helpers)
    text = extract_final_response(list(content))
    if shown_text and text.startswith(shown_text):
        text = text[len(shown_text) :].lstrip()
    steps = tuple(
        step_of(block, durations_ms.get(block.id))
        for block in content
        if isinstance(block, ToolUseBlock)
        and block.id not in hidden
        and not (shown and is_helper_call(block))
    )
    return ReplyView(text=display_reply_links(text), steps=steps, helpers=shown, more_helpers=more)


def _helpers_event(view: ReplyView) -> Event:
    return {
        "type": "helpers",
        "helpers": [{"name": h.name, "title": h.title, "status": h.status} for h in view.helpers],
        "more": view.more_helpers,
    }


def events_between(prev: ReplyView, curr: ReplyView) -> list[Event]:
    """New or changed steps, steps gone, the helpers, then the text.

    The text is appended as a `delta`, else rewritten whole. A step is gone when the
    helpers appear after its call: the browser drops it.
    """
    before = {step.id: step for step in prev.steps}
    kept = {step.id for step in curr.steps}
    events: list[Event] = [
        {"type": "step", "step": step.model_dump(exclude_none=True)}
        for step in curr.steps
        if before.get(step.id) != step
    ]
    if gone := [step_id for step_id in before if step_id not in kept]:
        events.append({"type": "drop", "ids": gone})
    if (prev.helpers, prev.more_helpers) != (curr.helpers, curr.more_helpers):
        events.append(_helpers_event(curr))
    if curr.text != prev.text:
        if curr.text.startswith(prev.text):
            events.append({"type": "delta", "text": curr.text[len(prev.text) :]})
        else:
            events.append({"type": "text", "text": curr.text})
    return events


def snapshot_events(view: ReplyView) -> list[Event]:
    """The whole view as events, for a reader who missed the ones that built it."""
    steps = [{"type": "step", "step": step.model_dump(exclude_none=True)} for step in view.steps]
    helpers = [_helpers_event(view)] if view.helpers else []
    return [*steps, *helpers, {"type": "text", "text": view.text}]
