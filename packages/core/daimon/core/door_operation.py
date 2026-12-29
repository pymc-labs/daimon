"""The read operation public Daimon signs for a data-server call."""

from __future__ import annotations

from typing import TYPE_CHECKING

from daimon_door import Operation, OwnerRead, Read

if TYPE_CHECKING:
    from daimon.core.caller_proof import CallerProof

DRIVE_SEARCH_TOOL = "google_workspace_read"


def private_read_operation(
    proof: CallerProof, tool: str, *, routine_claim: bool
) -> Read | OwnerRead:
    """Only a proven private routine's Drive search reads as its owner."""
    if (
        routine_claim
        and tool == DRIVE_SEARCH_TOOL
        and proof.caller_kind == "routine"
        and proof.person is not None
        and proof.place == "private"
        and proof.call_place.private_run
    ):
        return OwnerRead()
    return Read()


def is_read_operation(operation: Operation) -> bool:
    return isinstance(operation, Read | OwnerRead)


def is_signed_read(operation: Operation, tool: str) -> bool:
    return isinstance(operation, Read) or (
        isinstance(operation, OwnerRead) and tool == DRIVE_SEARCH_TOOL
    )
