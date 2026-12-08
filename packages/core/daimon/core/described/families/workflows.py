"""The tools `daimon.adapters.mcp.tools.workflows` registers."""

from typing import Final

from daimon.core.described.facts import Today
from daimon.core.described.shape import Described
from daimon.core.extend import NOT_UNDOABLE, OpDecl, ToolDecl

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

_READ: Final = Today(sealed_exempt="reads")
_CHANGE: Final = Today(sealed_exempt="workflow")


def _described(name: str, summary: str, op: OpDecl, today: Today) -> Described:
    return Described(
        tool=ToolDecl(name, summary, op),
        family="workflows",
        today=today,
        feature="workflows",
        workflow="authoring",
    )


def _write(name: str) -> OpDecl:
    return OpDecl("write", name, NOT_UNDOABLE, destination="target")


DESCRIPTIONS: Final[tuple[Described, ...]] = (
    # `service.cancel`: stops the run.
    _described(
        "cancel_workflow_run",
        "Stop a workflow run that has not ended.",
        _write("cancel_workflow_run"),
        _CHANGE,
    ),
    # `service.clear_state`: deletes what the workflow's runs saved between runs.
    _described(
        "clear_workflow_state",
        "Clear what a workflow's runs saved between runs.",
        _write("clear_workflow_state"),
        _CHANGE,
    ),
    # `service.create`: a new draft owned by the caller, private unless imported settings
    # share it; nothing runs.
    _described(
        "create_workflow",
        "Create a workflow as a draft; nothing runs yet.",
        _write("create_workflow"),
        _CHANGE,
    ),
    # `service.save_draft`: the draft only; the live version is untouched.
    _described(
        "edit_workflow_draft",
        "Change a workflow's draft without making it live.",
        _write("edit_workflow_draft"),
        _CHANGE,
    ),
    # `service.rerun`: starts a new run, reusing an earlier run's step results.
    _described(
        "fork_workflow_run",
        "Start a workflow again from an earlier run, from the beginning or from one step.",
        _write("fork_workflow_run"),
        _CHANGE,
    ),
    _described(
        "get_workflow",
        "Read a workflow, its draft and the problems in it.",
        OpDecl("read", "get_workflow"),
        _READ,
    ),
    _described(
        "get_workflow_run",
        "Read one workflow run and how each of its steps went.",
        OpDecl("read", "get_workflow_run"),
        _READ,
    ),
    _described(
        "list_workflow_runs",
        "List recent workflow runs.",
        OpDecl("read", "list_workflow_runs"),
        _READ,
    ),
    _described(
        "list_workflows",
        "List the workflows you can see.",
        OpDecl("read", "list_workflows"),
        _READ,
    ),
    # `service.publish` outside a chat (in one, it posts the draft card and the press
    # publishes): the draft becomes the live version and its triggers start runs. An admin
    # publishing approves the version's new grants with it: writes for unattended steps,
    # built-in tools, network, an unverified webhook trigger.
    _described(
        "publish_workflow",
        "Make a workflow's draft its next live version.",
        OpDecl(
            "configure", "publish_workflow", NOT_UNDOABLE, destination="target", opens_access=True
        ),
        _CHANGE,
    ),
    # `service.redrive`: carries a stopped run on from where it stopped.
    _described(
        "retry_workflow_run",
        "Retry a failed or stopped workflow run from where it stopped.",
        _write("retry_workflow_run"),
        _CHANGE,
    ),
    # `service.start`: a live run (outside a chat; in one, a card waits for the press) or a
    # test run of the draft.
    _described(
        "run_workflow",
        "Run a workflow once, or try out its draft.",
        _write("run_workflow"),
        _CHANGE,
    ),
    # `service.patch(paused=...)`: triggers stop or start again. Letting it run again lets
    # whatever starts it, an outside webhook included, start runs that were refused.
    _described(
        "set_workflow_paused",
        "Pause a live workflow so nothing starts it, or let it run again.",
        OpDecl(
            "write", "set_workflow_paused", NOT_UNDOABLE, destination="target", opens_access=True
        ),
        _CHANGE,
    ),
    # `_validate_workflow_impl`: checks the draft; in a chat, with no spec given, it also
    # posts the draft card in the thread (`_post_draft`).
    _described(
        "validate_workflow",
        "Check a workflow's draft for problems and show it in the conversation.",
        OpDecl("send", "validate_workflow", NOT_UNDOABLE, destination="target"),
        _READ,
    ),
)
"""One description per name in `NAMES`, written from a read of the tool's code."""
