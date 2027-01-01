"""Executable record: where a private job on hosted Gemini differs from one on Claude.

Both are fired on the rows of `private_job_grid`. What a row does not mark is the same there.
"""

from __future__ import annotations

from daimon.core.capability_tools import SKILL_LOADER_TOOLS
from daimon.testing.private_job_grid import SKILL_ROWS, TOOL_ROWS

DIFFERENCES = {
    "pinned-to-a-deleted-version": (
        "Claude says that a version is gone only when it refuses the session, so that run fails "
        "with no word of the skill. Gemini is never asked about a skill, so Daimon looks each version "
        "up before the run, which goes without the skill and is told so."
    ),
    "50-and-a-guide": (
        "A contained run tells its agent which skills found no attached place. No routine on Claude "
        "is told: only a chat's turn carries that notice there."
    ),
    "50-dynamic-without-the-loader": "As 50-and-a-guide.",
    "named-and-denied": (
        "Claude's session lists the tool and each call of it is refused. A contained run is "
        "given only what its rules let through when it starts."
    ),
    "asks-first-and-denied": "As named-and-denied.",
    "every-tool": (
        "Claude's session lists `memory_view` and `use_tool`, and each call of them is refused: nobody "
        "is in the conversation, and the job has no connection. A contained run is shown neither."
    ),
    "every-tool-asks-first": "As every-tool.",
    "every-tool-window-off": "As every-tool.",
    "every-tool-thread-off": "As every-tool.",
    "isolated": (
        "Claude's session lists `get_long_job`, and each call is refused, as an isolated agent has "
        "only its connection tools. A contained run is not given it. `use_tool` is as every-tool."
    ),
    "isolated-turned-one-off": "As isolated.",
}

LOADER = (
    "A contained run with a skill has both loader tools, whatever its agent names: nothing else "
    "gives it a skill. Claude attaches the skills, and lists the loader only if the agent offers it."
)


def test_every_difference_has_its_reason() -> None:
    marked = {name for name, row in SKILL_ROWS.items() if row.deleted or row.left_out}
    marked |= {name for name, row in TOOL_ROWS.items() if row.denied or row.used - row.given}
    assert marked == set(DIFFERENCES)
    more = {name: row.given - row.used for name, row in TOOL_ROWS.items()}
    assert {tool for tools in more.values() for tool in tools} == SKILL_LOADER_TOOLS, LOADER
