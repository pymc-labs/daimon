"""The tools `daimon.adapters.mcp.tools.workflow_step` registers."""

from typing import Final

from daimon.core.described.facts import Today
from daimon.core.described.shape import Described
from daimon.core.extend import NOT_UNDOABLE, OpDecl, ToolDecl

NAMES: Final[frozenset[str]] = frozenset(
    {
        "ask_human",
        "complete_step",
        "fail_step",
        "finish_early",
        "step_context",
    }
)
"""Every tool of this family, as the built servers register them."""

_STEP: Final = Today(sealed_exempt=("step"))


def _described(name: str, summary: str, op: OpDecl) -> Described:
    return Described(
        tool=ToolDecl(name, summary, op),
        family="workflow_step",
        today=_STEP,
        feature="workflows",
        workflow="step",
    )


DESCRIPTIONS: Final[tuple[Described, ...]] = (
    # `waits.ask`: opens a question wait addressed to who started the run, else the
    # workflow's owner, delivered by DM or where the step says.
    _described(
        "ask_human",
        "Ask a person a question from a workflow step and wait for the answer.",
        OpDecl("send", "ask_human", NOT_UNDOABLE, destination="target"),
    ),
    # `step_tools.complete`: records the step's output, summary and route.
    _described(
        "complete_step",
        "Finish a workflow step with its result.",
        OpDecl("write", "complete_step", NOT_UNDOABLE, destination="target"),
    ),
    # `step_tools.fail`: ends the step as failed.
    _described(
        "fail_step",
        "End a workflow step as failed, with the reason.",
        OpDecl("write", "fail_step", NOT_UNDOABLE, destination="target"),
    ),
    # `step_tools.finish_early`: ends the whole run as done and skips its other steps.
    _described(
        "finish_early",
        "End a whole workflow run early because there is nothing to do.",
        OpDecl("write", "finish_early", NOT_UNDOABLE, destination="target"),
    ),
    # `step_tools.context_text`: the step's brief and earlier outputs.
    _described(
        "step_context",
        "Read a workflow step's brief and the results of the steps before it.",
        OpDecl("read", "step_context"),
    ),
)
"""One description per name in `NAMES`, written from a read of the tool's code."""
