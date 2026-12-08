"""The tools `daimon.adapters.mcp.tools.compute` registers."""

from typing import Final

from daimon.core.described.facts import Today
from daimon.core.described.shape import Described
from daimon.core.extend import NOT_UNDOABLE, OpDecl, ToolDecl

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

_READ: Final = Today(sealed_exempt="reads")


def _described(name: str, summary: str, op: OpDecl, today: Today) -> Described:
    return Described(
        tool=ToolDecl(name, summary, op), family="compute", today=today, feature="compute"
    )


def _write(name: str) -> OpDecl:
    return OpDecl("write", name, NOT_UNDOABLE, destination="target")


DESCRIPTIONS: Final[tuple[Described, ...]] = (
    # `service.extend`: sets the machine's expiry further out.
    _described(
        "compute_extend_session",
        "Keep a cloud computer running for longer.",
        _write("compute_extend_session"),
        Today(confirming="hours", card="watch", skip="compute_approval", sealed_exempt="live"),
    ),
    _described(
        "compute_get_session_status",
        "Check a cloud computer's state, size and end time.",
        OpDecl("write", "compute_get_session_status", NOT_UNDOABLE, destination="target"),
        _READ,
    ),
    # `service.launch`: a new machine at the compute provider, owned and paid for by the person.
    _described(
        "compute_launch_session",
        "Start your own temporary cloud computer.",
        _write("compute_launch_session"),
        Today(confirming="template", card="watch", skip="compute_approval", sealed_exempt="live"),
    ),
    # `service.call(list_files)`, one of `READ_OPERATIONS`.
    _described(
        "compute_list_files",
        "List the files on a cloud computer.",
        OpDecl("write", "compute_list_files", NOT_UNDOABLE, destination="target"),
        _READ,
    ),
    _described(
        "compute_list_sessions",
        "List your running cloud computers.",
        OpDecl("read", "compute_list_sessions"),
        _READ,
    ),
    _described(
        "compute_list_templates",
        "List the kinds of cloud computer you can start.",
        OpDecl("read", "compute_list_templates"),
        _READ,
    ),
    # `service.call(read_file)`, one of `READ_OPERATIONS`.
    _described(
        "compute_read_file",
        "Read a file on a cloud computer.",
        OpDecl("write", "compute_read_file", NOT_UNDOABLE, destination="target"),
        _READ,
    ),
    # `service.run`: runs the command on the person's machine.
    _described(
        "compute_run_bash",
        "Run a command on a cloud computer.",
        _write("compute_run_bash"),
        Today(sealed_exempt="live"),
    ),
    # `service.stop`: deletes the machine and its files.
    _described(
        "compute_stop_session",
        "Stop a cloud computer and delete its files.",
        _write("compute_stop_session"),
        Today(sealed_exempt="live"),
    ),
    # `service.task_result`, then `mark_seen`: bookkeeping no person reads.
    _described(
        "compute_task_result",
        "Read the output of a command that ran in the background on a cloud computer.",
        OpDecl("write", "compute_task_result", NOT_UNDOABLE, destination="target"),
        _READ,
    ),
    _described(
        "compute_task_status",
        "Check on a command running in the background on a cloud computer.",
        OpDecl("write", "compute_task_status", NOT_UNDOABLE, destination="target"),
        _READ,
    ),
    # `service.call(write_file)`.
    _described(
        "compute_write_file",
        "Write a file on a cloud computer.",
        _write("compute_write_file"),
        Today(sealed_exempt="live"),
    ),
)
"""One description per name in `NAMES`, written from a read of the tool's code."""
