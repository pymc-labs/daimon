"""The tools `daimon.adapters.mcp.tools.self_knowledge` registers."""

from typing import Final

from daimon.core.described.facts import Today
from daimon.core.described.shape import Described
from daimon.core.extend import OpDecl, ToolDecl

NAMES: Final[frozenset[str]] = frozenset(
    {
        "read_daimon_docs",
        "read_daimon_source",
        "search_daimon_docs",
        "search_daimon_source",
    }
)
"""Every tool of this family, as the built servers register them."""


DESCRIPTIONS: Final[tuple[Described, ...]] = (
    Described(
        tool=ToolDecl(
            "read_daimon_docs",
            "Read Daimon's own documentation for the running release.",
            OpDecl("read", "read_daimon_docs"),
        ),
        family="self_knowledge",
        today=Today(sealed_exempt="reads"),
        feature="self_knowledge",
    ),
    Described(
        tool=ToolDecl(
            "read_daimon_source",
            "Read Daimon's own source code for the running release.",
            OpDecl("read", "read_daimon_source"),
        ),
        family="self_knowledge",
        today=Today(sealed_exempt="reads"),
        feature="self_knowledge",
    ),
    Described(
        tool=ToolDecl(
            "search_daimon_docs",
            "Search Daimon's own documentation for some text.",
            OpDecl("read", "search_daimon_docs"),
        ),
        family="self_knowledge",
        today=Today(sealed_exempt="reads"),
        feature="self_knowledge",
    ),
    Described(
        tool=ToolDecl(
            "search_daimon_source",
            "Search Daimon's own source code for some text.",
            OpDecl("read", "search_daimon_source"),
        ),
        family="self_knowledge",
        today=Today(sealed_exempt="reads"),
        feature="self_knowledge",
    ),
)
"""One description per name in `NAMES`, written from a read of the tool's code."""
