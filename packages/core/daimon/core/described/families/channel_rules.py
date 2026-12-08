"""The tools `daimon.adapters.mcp.tools.channel_rules` registers."""

from typing import Final

from daimon.core.described.facts import Today
from daimon.core.described.shape import Args, Described, Part
from daimon.core.extend import NOT_UNDOABLE, OpDecl, ToolDecl

NAMES: Final[frozenset[str]] = frozenset(
    {
        "set_agent_rule",
        "set_channel_rule",
    }
)
"""Every tool of this family, as the built servers register them."""

_AGENT_RULE_OPENS = OpDecl(
    "configure", "set_agent_rule_opens", NOT_UNDOABLE, destination="target", opens_access=True
)
_CHANNEL_RULE_OPENS = OpDecl(
    "configure", "set_channel_rule_opens", NOT_UNDOABLE, destination="target", opens_access=True
)


def _pick_agent_rule(args: Args) -> str:
    """`runs_in` as an empty list runs the agent nowhere, which only narrows. Null runs it
    wherever it is set to answer, and a list of channels widens it when it names one the
    earlier rule did not (`_widens`), which the arguments cannot show: both open."""
    runs_in = args.get("runs_in")
    return "narrows" if isinstance(runs_in, list) and not runs_in else "opens"


def _pick_channel_rule(args: Args) -> str:
    """Only the narrowest values narrow whatever came before: readers `own`, writers
    `none`, no agents released and no agent copied in. Readers `any` or `inside`, writers
    `any` or `own` (each wider than the narrowest), released agents, and `copy_from` (which
    makes a new agent and sets it to answer here) can open the channel."""
    if args.get("release_agents") or args.get("copy_from"):
        return "opens"
    if args.get("readers") not in (None, "own") or args.get("writers") not in (None, "none"):
        return "opens"
    if args.get("readers") is None and args.get("writers") is None:
        return "opens"  # refused by the tool; nothing tells what it would change
    return "narrows"


DESCRIPTIONS: Final[tuple[Described, ...]] = (
    Described(
        tool=ToolDecl(
            "set_agent_rule",
            "Choose the channels an agent may answer in.",
            _AGENT_RULE_OPENS,
        ),
        family="channel_rules",
        today=Today(setter=True),
        parts=(
            Part(
                "narrows",
                OpDecl("configure", "set_agent_rule_narrows", NOT_UNDOABLE, destination="target"),
            ),
            Part("opens", _AGENT_RULE_OPENS),
        ),
        pick=_pick_agent_rule,
        samples=({"runs_in": []}, {"runs_in": None}, {"runs_in": ["C1"]}, {}),
    ),
    Described(
        tool=ToolDecl(
            "set_channel_rule",
            "Choose which agents may read a channel, and whether Daimon may answer or post there.",
            _CHANNEL_RULE_OPENS,
        ),
        family="channel_rules",
        today=Today(setter=True),
        parts=(
            Part(
                "narrows",
                OpDecl("configure", "set_channel_rule_narrows", NOT_UNDOABLE, destination="target"),
            ),
            Part("opens", _CHANNEL_RULE_OPENS),
        ),
        pick=_pick_channel_rule,
        samples=(
            {"readers": "own", "writers": "none"},
            {"readers": "own"},
            {"writers": "none", "copy_from": "Researcher"},
            {"readers": "any"},
            {"readers": "inside"},
            {"readers": "own", "writers": "own"},
            {"release_agents": True},
            {"readers": "own", "release_agents": True},
            {},
        ),
    ),
)
"""One description per name in `NAMES`, written from a read of the tool's code."""
