"""The tools `daimon.adapters.mcp.tools.skills` registers."""

from typing import Final

from daimon.core.described.facts import Today
from daimon.core.described.shape import Described
from daimon.core.extend import NOT_UNDOABLE, OpDecl, ToolDecl

NAMES: Final[frozenset[str]] = frozenset(
    {
        "delete_skill",
        "get_skill",
        "list_skills",
        "sync_skills",
    }
)
"""Every tool of this family, as the built servers register them."""


DESCRIPTIONS: Final[tuple[Described, ...]] = (
    # `_delete_impl`: `delete_skill_unless_attached(detach=False)` deletes the library skill
    # and every version, and refuses while any agent or channel still uses it.
    Described(
        tool=ToolDecl(
            "delete_skill",
            "Delete a skill from the shared skill library once no agent or channel uses it.",
            OpDecl("write", "delete_skill", NOT_UNDOABLE, destination="target"),
        ),
        family="skills",
        today=Today(sealed_exempt="new"),
    ),
    # `_get_impl`: finds the skill and counts its versions.
    Described(
        tool=ToolDecl(
            "get_skill",
            "Look up one skill in the library and how many versions it has.",
            OpDecl("read", "get_skill"),
        ),
        family="skills",
        today=Today(sealed_exempt="reads"),
    ),
    # `_list_impl`: lists the library's skills the caller may see.
    Described(
        tool=ToolDecl(
            "list_skills",
            "List the skills in the library that you can see.",
            OpDecl("read", "list_skills"),
        ),
        family="skills",
        today=Today(sealed_exempt="reads"),
    ),
    # `_sync_impl`: `run_skill_sync` creates or updates library skills (agents on a skill's
    # latest version take the update), and with `agent_name` `_attach_synced_skills` adds
    # them to that agent through `update_agent`. A private repo with no grant posts the
    # Connect GitHub button (`_github_connect_impl`).
    Described(
        tool=ToolDecl(
            "sync_skills",
            "Bring skills from a GitHub repository into the shared library, and add them "
            "to an agent if asked.",
            OpDecl(
                "configure", "sync_skills", NOT_UNDOABLE, destination="anyone", opens_access=True
            ),
        ),
        family="skills",
    ),
)
"""One description per name in `NAMES`, written from a read of the tool's code."""
