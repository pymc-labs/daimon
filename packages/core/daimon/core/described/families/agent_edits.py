"""The tools `daimon.adapters.mcp.tools.agent_edits` registers."""

from typing import Final

from daimon.core.described.facts import Today
from daimon.core.described.shape import Described
from daimon.core.extend import NOT_UNDOABLE, OpDecl, ToolDecl

NAMES: Final[frozenset[str]] = frozenset(
    {
        "resync_agent_skills",
        "revert_agent",
        "save_agent_skill_files",
        "set_agent_helpers",
        "set_agent_owners",
    }
)
"""Every tool of this family, as the built servers register them."""

DESCRIPTIONS: Final[tuple[Described, ...]] = (
    Described(
        tool=ToolDecl(
            "resync_agent_skills",
            "Fetch the latest version of an agent's skills from the repositories they came from.",
            OpDecl(
                "configure",
                "resync_agent_skills",
                NOT_UNDOABLE,
                destination="target",
                opens_access=True,
            ),
        ),
        family="agent_edits",
    ),
    Described(
        tool=ToolDecl(
            "revert_agent",
            "Put an agent's setup back to an earlier saved version.",
            OpDecl(
                "configure", "revert_agent", NOT_UNDOABLE, destination="target", opens_access=True
            ),
        ),
        family="agent_edits",
        today=Today(confirming="agent_id", card="carded"),
    ),
    Described(
        tool=ToolDecl(
            "save_agent_skill_files",
            "Save edited files as a new version of one of an agent's skills.",
            OpDecl(
                "configure",
                "save_agent_skill_files",
                NOT_UNDOABLE,
                destination="target",
                opens_access=True,
            ),
        ),
        family="agent_edits",
    ),
    Described(
        tool=ToolDecl(
            "set_agent_helpers",
            "Choose which other agents an agent may ask for help.",
            OpDecl(
                "configure",
                "set_agent_helpers",
                NOT_UNDOABLE,
                destination="target",
                opens_access=True,
            ),
        ),
        family="agent_edits",
        today=Today(confirming="agent_id", card="carded"),
    ),
    Described(
        tool=ToolDecl(
            "set_agent_owners",
            "Choose who owns an agent and may change it without an admin.",
            OpDecl(
                "configure",
                "set_agent_owners",
                NOT_UNDOABLE,
                destination="target",
                opens_access=True,
            ),
        ),
        family="agent_edits",
        today=Today(confirming="agent_id", card="carded"),
    ),
)
"""One description per name in `NAMES`, written from a read of the tool's code."""
