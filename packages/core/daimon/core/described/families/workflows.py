"""The tools `daimon.adapters.mcp.tools.workflows` registers."""

from typing import Final

from daimon.core.described.shape import Described

NAMES: Final[frozenset[str]] = frozenset(
    {
        "cancel_workflow_run",
        "clear_workflow_state",
        "create_workflow",
        "edit_workflow_draft",
        "fork_workflow_run",
        "get_workflow",
        "get_workflow_run",
        "list_workflow_runs",
        "list_workflows",
        "publish_workflow",
        "retry_workflow_run",
        "run_workflow",
        "set_workflow_paused",
        "validate_workflow",
    }
)
"""Every tool of this family, as the built servers register them."""

DESCRIPTIONS: Final[tuple[Described, ...]] = ()
"""One description per name in `NAMES`, written from a read of the tool's code."""

DONE: Final[bool] = False
"""True once every name in `NAMES` is described."""
