"""The tools `daimon.adapters.mcp.tools.server_skills` registers."""

from typing import Final

from daimon.core.described.facts import Today
from daimon.core.described.shape import Args, Described, Part
from daimon.core.extend import NOT_UNDOABLE, OpDecl, ToolDecl

NAMES: Final[frozenset[str]] = frozenset(
    {
        "add_server_skill",
        "apply_server_skill_update",
        "approve_server_skill_update",
        "check_server_skill",
        "fork_server_skill",
        "set_server_skill_follow",
    }
)
"""Every tool of this family, as the built servers register them."""


# `_add_impl` with no `skill` lists what the server offers (`list_server_skills`).
_LIST: Final = OpDecl("read", "add_server_skill_list")
# With it, `mirror.add_server_skill` creates a library skill and its mirror; no agent has it.
_ADD: Final = OpDecl("write", "add_server_skill_add", NOT_UNDOABLE, destination="target")


def pick(args: Args) -> str:
    """`add` when the call names a skill, as `_add_impl` reads it."""
    return "add" if args.get("skill") is not None else "list"


DESCRIPTIONS: Final[tuple[Described, ...]] = (
    Described(
        tool=ToolDecl(
            "add_server_skill",
            "List the skills the connected data server offers, or add one to the library.",
            _ADD,
        ),
        family="server_skills",
        today=Today(confirming="skill", card="skill_add", sealed_exempt="new"),
        parts=(Part("list", _LIST), Part("add", _ADD)),
        pick=pick,
        samples=({}, {"skill": "skill://reports/weekly"}),
    ),
    # `follows.apply_held_update`: moves the agent onto the update the sync held back.
    Described(
        tool=ToolDecl(
            "apply_server_skill_update",
            "Give an agent the server skill update that was held back for it.",
            OpDecl("configure", "apply_server_skill_update", NOT_UNDOABLE, destination="target"),
        ),
        family="server_skills",
    ),
    # `sync.approve_update` -> `check_mirror(approve=digest)`: accepts the update and
    # `_deploy` publishes it and repins every agent that follows the skill.
    Described(
        tool=ToolDecl(
            "approve_server_skill_update",
            "Approve a waiting update to a server skill, so the agents that follow it get it.",
            OpDecl("configure", "approve_server_skill_update", NOT_UNDOABLE, destination="target"),
        ),
        family="server_skills",
        today=Today(confirming="skill_id", card="carded", sealed_exempt="new"),
    ),
    # `sync.check_mirror`: holds an update that needs review, and accepts one that does not,
    # when `_deploy` publishes it and repins every agent that follows the skill.
    Described(
        tool=ToolDecl(
            "check_server_skill",
            "Check a server skill for an update now, taking it at once when it needs no review.",
            OpDecl("configure", "check_server_skill", NOT_UNDOABLE, destination="target"),
        ),
        family="server_skills",
        today=Today(sealed_exempt="new"),
    ),
    # `skill_library_files.fork_library_skill`: a new library skill no agent has yet.
    Described(
        tool=ToolDecl(
            "fork_server_skill",
            "Copy a server skill into an editable library skill that takes no more updates.",
            OpDecl("write", "fork_server_skill", NOT_UNDOABLE, destination="target"),
        ),
        family="server_skills",
        today=Today(sealed_exempt="new"),
    ),
    # `follows.set_agent_follow` saves the agent's choice; `sync.follow_now` repins it.
    Described(
        tool=ToolDecl(
            "set_server_skill_follow",
            "Choose whether an agent takes a server skill's new versions as they come.",
            OpDecl("configure", "set_server_skill_follow", NOT_UNDOABLE, destination="target"),
        ),
        family="server_skills",
    ),
)
"""One description per name in `NAMES`, written from a read of the tool's code."""
