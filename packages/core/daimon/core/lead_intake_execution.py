"""The tools of lead intake's two agent steps, and the item its research step takes."""

from typing import Final, cast
from uuid import UUID

#: The two tools of a step that decides one lead intake mail, by `server/tool` key.
READ_SOURCE_TOOL: Final = "daimon-mcp/lead_intake_read_source"
DECIDE_TOOL: Final = "daimon-mcp/lead_intake_decide"
#: All such a step may call: its own mail, and its decision, which finishes it.
DECIDE_STEP_TOOLS: Final = frozenset({READ_SOURCE_TOOL, DECIDE_TOOL})
#: The one library skill it loads, always: what counts as a lead and what a decision holds.
DECIDE_STEP_SKILLS: Final = frozenset({"lead-intake"})
#: The tools of a step that looks up one lead's company on the web, by `server/tool` key.
RESEARCH_SUBJECT_TOOL: Final = "daimon-mcp/lead_intake_research_subject"
SET_RESEARCH_TOOL: Final = "daimon-mcp/lead_intake_set_research"
RESEARCH_STEP_TOOLS: Final = frozenset({RESEARCH_SUBJECT_TOOL, SET_RESEARCH_TOOL})


def research_item(item: object) -> UUID | None:
    """The lead a research step's item names when it names nothing else: exactly
    `{"lead": id}`. Any other field could carry text to a step that has the web."""
    if not isinstance(item, dict):
        return None
    fields = cast(dict[str, object], item)
    if set(fields) != {"lead"}:
        return None
    raw = fields["lead"]
    try:
        return UUID(raw) if isinstance(raw, str) else None
    except ValueError:
        return None
