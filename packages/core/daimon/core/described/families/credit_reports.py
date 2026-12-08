"""The tools `daimon.adapters.mcp.tools.credit_reports` registers."""

from typing import Final

from daimon.core.described.facts import Today
from daimon.core.described.shape import Described
from daimon.core.extend import OpDecl, ToolDecl

NAMES: Final[frozenset[str]] = frozenset(
    {
        "get_credits_overview",
        "get_credits_spend",
        "get_feedback_summary",
        "get_my_credits",
    }
)
"""Every tool of this family, as the built servers register them."""


DESCRIPTIONS: Final[tuple[Described, ...]] = (
    Described(
        tool=ToolDecl(
            "get_credits_overview",
            "Show the team's credit balance, recent spending and credit history.",
            OpDecl("read", "get_credits_overview"),
        ),
        family="credit_reports",
        today=Today(sealed_exempt="reads"),
    ),
    Described(
        tool=ToolDecl(
            "get_credits_spend",
            "Show the team's spending by person, agent or channel.",
            OpDecl("read", "get_credits_spend"),
        ),
        family="credit_reports",
        today=Today(sealed_exempt="reads"),
    ),
    Described(
        tool=ToolDecl(
            "get_feedback_summary",
            "Show how people rated each agent's answers, as counts.",
            OpDecl("read", "get_feedback_summary"),
        ),
        family="credit_reports",
        today=Today(sealed_exempt="reads"),
    ),
    Described(
        tool=ToolDecl(
            "get_my_credits",
            "Show how much you have spent, by agent, and your latest requests.",
            OpDecl("read", "get_my_credits"),
        ),
        family="credit_reports",
        today=Today(sealed_exempt="reads"),
    ),
)
"""One description per name in `NAMES`, written from a read of the tool's code."""
