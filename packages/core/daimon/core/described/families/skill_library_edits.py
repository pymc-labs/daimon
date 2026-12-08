"""The tools `daimon.adapters.mcp.tools.skill_library_edits` registers."""

from typing import Final

from daimon.core.described.facts import Today
from daimon.core.described.shape import Described
from daimon.core.extend import NOT_UNDOABLE, OpDecl, ToolDecl

NAMES: Final[frozenset[str]] = frozenset(
    {
        "restore_library_skill_version",
        "save_library_skill_files",
    }
)
"""Every tool of this family, as the built servers register them."""


DESCRIPTIONS: Final[tuple[Described, ...]] = (
    # `skill_library_files.restore_library_version`: publishes an older version's files as
    # the skill's next version (`publish_skill_version`); agents on its latest version run it.
    Described(
        tool=ToolDecl(
            "restore_library_skill_version",
            "Bring back an older version of a library skill as its newest version.",
            OpDecl(
                "configure", "restore_library_skill_version", NOT_UNDOABLE, destination="target"
            ),
        ),
        family="skill_library_edits",
        today=Today(confirming="skill_id", card="carded", sealed_exempt="new"),
    ),
    # `skill_library_files.save_library_files`: publishes the files as the skill's next
    # version (`publish_skill_version`); agents on its latest version run it.
    Described(
        tool=ToolDecl(
            "save_library_skill_files",
            "Save edited files as the next version of a library skill.",
            OpDecl("configure", "save_library_skill_files", NOT_UNDOABLE, destination="target"),
        ),
        family="skill_library_edits",
        today=Today(sealed_exempt="new"),
    ),
)
"""One description per name in `NAMES`, written from a read of the tool's code."""
