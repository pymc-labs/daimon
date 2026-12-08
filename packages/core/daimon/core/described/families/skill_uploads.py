"""The tools `daimon.adapters.mcp.tools.skill_uploads` registers."""

from typing import Final

from daimon.core.described.facts import Today
from daimon.core.described.shape import Args, Described, Part
from daimon.core.extend import NOT_UNDOABLE, OpDecl, ToolDecl

NAMES: Final[frozenset[str]] = frozenset(
    {
        "add_skill",
    }
)
"""Every tool of this family, as the built servers register them."""

# `_add_skill_impl` with no `content_hash` returns the preview and attaches nothing, but it
# replaces the stored pending approval (`pending_skill_adds`), which decides what a later
# yes approves, and a failed fetch can post a request to connect GitHub.
_PREVIEW: Final = OpDecl("write", "add_skill_preview", NOT_UNDOABLE, destination="target")
# With it, `add_agent_skill` (or `add_host_agent_skill`) uploads the skill and attaches it
# to the one agent: a change to that agent.
_ADD: Final = OpDecl(
    "configure", "add_skill_add", NOT_UNDOABLE, destination="target", opens_access=True
)


def pick(args: Args) -> str:
    """`add` when the call carries the preview's hash, as `_add_skill_impl` reads it."""
    return "add" if args.get("content_hash") is not None else "preview"


DESCRIPTIONS: Final[tuple[Described, ...]] = (
    Described(
        tool=ToolDecl(
            "add_skill",
            "Show a skill, then add it to one agent once the person confirms.",
            _ADD,
        ),
        family="skill_uploads",
        today=Today(confirming="content_hash", card="skill_add"),
        parts=(Part("preview", _PREVIEW), Part("add", _ADD)),
        pick=pick,
        samples=(
            {},
            {"agent_name": "analyst", "skill_md": "---\nname: eda\n---"},
            {"agent_name": "analyst", "skill_md": "---\nname: eda\n---", "content_hash": "c0ffee"},
        ),
    ),
)
"""One description per name in `NAMES`, written from a read of the tool's code."""
