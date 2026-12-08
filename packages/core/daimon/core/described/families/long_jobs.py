"""The tools `daimon.adapters.mcp.tools.long_jobs` registers."""

from typing import Final

from daimon.core.described.facts import Today
from daimon.core.described.shape import Described
from daimon.core.extend import NOT_UNDOABLE, OpDecl, ToolDecl

NAMES: Final[frozenset[str]] = frozenset(
    {
        "cancel_long_job",
        "get_long_job",
        "list_long_jobs",
        "start_long_job",
    }
)
"""Every tool of this family, as the built servers register them."""


DESCRIPTIONS: Final[tuple[Described, ...]] = (
    # `store.request_cancel`: the scheduler interrupts and archives the job.
    Described(
        tool=ToolDecl(
            "cancel_long_job",
            "Stop a long job.",
            OpDecl("write", "cancel_long_job", NOT_UNDOABLE, destination="target"),
        ),
        family="long_jobs",
        today=Today(sealed_exempt="scheduled"),
        feature="long_jobs",
    ),
    Described(
        tool=ToolDecl(
            "get_long_job",
            "Show one long job.",
            OpDecl("read", "get_long_job"),
        ),
        family="long_jobs",
        today=Today(sealed_exempt="reads"),
        feature="long_jobs",
    ),
    Described(
        tool=ToolDecl(
            "list_long_jobs",
            "List your long jobs, or every one for an admin.",
            OpDecl("read", "list_long_jobs"),
        ),
        family="long_jobs",
        today=Today(sealed_exempt="reads"),
        feature="long_jobs",
    ),
    # `store.register`: queues the approved command for a fresh worker, billed to the owner;
    # its end wakes the thread to report.
    Described(
        tool=ToolDecl(
            "start_long_job",
            "Run an approved command as a long job on a machine of its own, and report back "
            "when it ends.",
            OpDecl("write", "start_long_job", NOT_UNDOABLE, destination="target"),
        ),
        family="long_jobs",
        today=Today(confirming="command", card="watch", sealed_exempt="scheduled"),
        feature="long_jobs",
    ),
)
"""One description per name in `NAMES`, written from a read of the tool's code."""
