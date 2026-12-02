"""Answer serialization for the resumed turn and for rendered screens.

`format_answer_block` and `summarize_answers` deliberately disagree on
escaping and on values-vs-labels, because they serve different readers.

`format_answer_block` is what the resumed turn's user message carries. The
agent that authored the `WizardSpec` already knows the question text and the
option labels — restating them as prose would make the agent re-derive
information it already has. So this emits raw, unescaped option *values*
(the machine identifiers the agent itself assigned), one JSON array per step
key inside a fenced code block. JSON-encoding each step's value list is what
makes a value containing a colon, a newline or a bracket unambiguous to
parse back out — the agent does not have to guess where one answer ends and
the next begins.

`summarize_answers` is what a human reads on the review and submitted
screens. It substitutes each recorded value back to its option's label
(falling back to the raw value for user-typed custom text, which has no
label), and every substituted string passes through
`escape_discord_markup` — display text a user only partially controls
(their own typed answers) must never be interpreted as markdown or as a
mass-mention by Discord's renderer.
"""

from __future__ import annotations

import json

from daimon.core.outbound.mentions import escape_discord_markup
from daimon.core.wizard.spec import WizardSpec
from daimon.core.wizard.state import WizardState

_UNANSWERED_DISPLAY = "—"  # em dash

# A summary is rendered into one TextDisplay, which Discord caps at 4000
# characters. A 20-step form with long typed answers can exceed that, and an
# oversized body makes the review AND the post-submit collapse re-render fail
# — the latter on a form whose submission has already been claimed. Truncate
# with headroom instead.
MAX_SUMMARY_CHARS = 3800
_TRUNCATION_MARKER = "\n… (answers truncated for display)"


def _label_for_value(spec_step_options: list[tuple[str, str]], value: str) -> str:
    for option_value, option_label in spec_step_options:
        if option_value == value:
            return option_label
    return value


def summarize_answers(spec: WizardSpec, state: WizardState) -> str:
    """Return a human-readable, escaped, one-line-per-step summary, truncated
    to `MAX_SUMMARY_CHARS`.

    Truncation is display-only: the full answers still reach the agent
    through `format_answer_block`, which carries no ceiling because it is
    message text, not a component.
    """
    lines: list[str] = []
    for step in spec.steps:
        recorded = state.answers.get(step.key)
        if not recorded:
            lines.append(f"**{step.question}**: {_UNANSWERED_DISPLAY}")
            continue
        option_pairs = [(option.value, option.label) for option in step.options]
        display_values = [
            escape_discord_markup(_label_for_value(option_pairs, value)) for value in recorded
        ]
        lines.append(f"**{step.question}**: {', '.join(display_values)}")
    summary = "\n".join(lines)
    if len(summary) <= MAX_SUMMARY_CHARS:
        return summary
    # rstrip("\\") so the cut cannot end on a lone backslash that would then
    # escape the marker's own newline.
    head = summary[: MAX_SUMMARY_CHARS - len(_TRUNCATION_MARKER)].rstrip("\\")
    return f"{head}{_TRUNCATION_MARKER}"


def format_answer_block(spec: WizardSpec, state: WizardState) -> str:
    """Return the fenced answer block the resumed turn's user message carries."""
    header = f"Wizard answers ({spec.prompt}):"
    body_lines = [
        f"{step.key}: {json.dumps(state.answers.get(step.key, []))}" for step in spec.steps
    ]
    body = "\n".join(body_lines)
    return f"{header}\n```\n{body}\n```"
