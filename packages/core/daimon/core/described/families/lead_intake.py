"""The tools `daimon.adapters.mcp.tools.lead_intake` registers."""

from typing import Final

from daimon.core.described.shape import Described

NAMES: Final[frozenset[str]] = frozenset(
    {
        "lead_intake_decide",
        "lead_intake_get",
        "lead_intake_health",
        "lead_intake_list",
        "lead_intake_read_source",
        "lead_intake_research_subject",
        "lead_intake_resolve",
        "lead_intake_resume",
        "lead_intake_set_research",
        "lead_intake_submit",
    }
)
"""Every tool of this family, as the built servers register them."""

DESCRIPTIONS: Final[tuple[Described, ...]] = ()
"""One description per name in `NAMES`, written from a read of the tool's code."""

DONE: Final[bool] = False
"""True once every name in `NAMES` is described."""
