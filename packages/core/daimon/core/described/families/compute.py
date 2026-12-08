"""The tools `daimon.adapters.mcp.tools.compute` registers."""

from typing import Final

from daimon.core.described.shape import Described

NAMES: Final[frozenset[str]] = frozenset(
    {
        "compute_extend_session",
        "compute_get_session_status",
        "compute_launch_session",
        "compute_list_files",
        "compute_list_sessions",
        "compute_list_templates",
        "compute_read_file",
        "compute_run_bash",
        "compute_stop_session",
        "compute_task_result",
        "compute_task_status",
        "compute_write_file",
    }
)
"""Every tool of this family, as the built servers register them."""

DESCRIPTIONS: Final[tuple[Described, ...]] = ()
"""One description per name in `NAMES`, written from a read of the tool's code."""

DONE: Final[bool] = False
"""True once every name in `NAMES` is described."""
