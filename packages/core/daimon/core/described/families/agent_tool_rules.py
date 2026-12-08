"""The tools `daimon.adapters.mcp.tools.agent_tool_rules` registers."""

from typing import Final

from daimon.core.described.facts import Today
from daimon.core.described.shape import Args, Described, Part
from daimon.core.extend import NOT_UNDOABLE, OpDecl, ToolDecl

NAMES: Final[frozenset[str]] = frozenset(
    {
        "clear_agent_tool_rule",
        "list_agent_tool_rules",
        "set_agent_tool_rule",
    }
)
"""Every tool of this family, as the built servers register them."""

_OPENS = OpDecl(
    "configure", "set_agent_tool_rule_opens", NOT_UNDOABLE, destination="target", opens_access=True
)


def _pick_tool_rule(args: Args) -> str:
    """`rule` deny only ever narrows. Allow opens; ask opens over an earlier deny, which
    the arguments cannot show, so it is read as opening too."""
    return "narrows" if args.get("rule") == "deny" else "opens"


DESCRIPTIONS: Final[tuple[Described, ...]] = (
    Described(
        tool=ToolDecl(
            "clear_agent_tool_rule",
            "Remove one of an agent's rules for a tool, so the usual checks apply again.",
            OpDecl(
                "configure",
                "clear_agent_tool_rule",
                NOT_UNDOABLE,
                destination="target",
                opens_access=True,
            ),
        ),
        family="agent_tool_rules",
        today=Today(setter=True),
    ),
    Described(
        tool=ToolDecl(
            "list_agent_tool_rules",
            "List the rules that say which of an agent's tools it may use.",
            OpDecl("read", "list_agent_tool_rules"),
        ),
        family="agent_tool_rules",
        today=Today(sealed_exempt="reads"),
    ),
    Described(
        tool=ToolDecl(
            "set_agent_tool_rule",
            "Allow, block or require approval for one of an agent's tools.",
            _OPENS,
        ),
        family="agent_tool_rules",
        today=Today(setter=True),
        parts=(
            Part(
                "narrows",
                OpDecl(
                    "configure", "set_agent_tool_rule_narrows", NOT_UNDOABLE, destination="target"
                ),
            ),
            Part("opens", _OPENS),
        ),
        pick=_pick_tool_rule,
        samples=({"rule": "deny"}, {"rule": "allow"}, {"rule": "ask"}, {}),
    ),
)
"""One description per name in `NAMES`, written from a read of the tool's code."""
