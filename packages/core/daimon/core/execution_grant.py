"""Run grants: which routine fire or workflow run this work belongs to, issued by the host
and carried only in signed chat credentials. `stores.execution_grants` keeps the rows."""

from collections.abc import Mapping
from contextvars import ContextVar
from typing import NamedTuple
from uuid import UUID, uuid5


class WorkflowExecution(NamedTuple):
    """A workflow run's step grant. A routine fire's is a plain
    `(routine_id, execution_id)`; this names the run instead of a routine."""

    run_id: UUID
    execution_id: UUID


def lane_grant(run_id: UUID, lane: str) -> UUID:
    """The execution grant of one lane of a run: a credential bound to it serves the agent
    step running in that lane (one at a time), whichever runs beside it."""
    return uuid5(run_id, f"workflow_execution:{lane}")


current_execution: ContextVar[tuple[UUID, UUID] | None] = ContextVar(
    "current_execution", default=None
)
current_routine_start_private: ContextVar[bool | None] = ContextVar(
    "routine_start_private", default=None
)


def routine_start_private(execution: tuple[UUID, UUID] | None) -> bool | None:
    """The scheduler's starting kind, only for this exact routine fire."""
    return (
        current_routine_start_private.get()
        if execution is not None and execution == current_routine_fire()
        else None
    )


def current_routine_fire() -> tuple[UUID, UUID] | None:
    """The `(routine_id, execution_id)` of the routine fire this work runs in; None outside
    one and in a workflow's step. A session credential minted here is signed with it."""
    execution = current_execution.get()
    return None if isinstance(execution, WorkflowExecution) else execution


#: Vault metadata of a credential's grant: its holder (a routine or a workflow run) and id.
_ROUTINE_KEY, _RUN_KEY, _GRANT_KEY = (
    "daimon_routine_id",
    "daimon_workflow_run_id",
    "daimon_routine_execution",
)
ROUTINE_START_KIND_METADATA_KEY = "daimon_routine_started_private"
EXECUTION_METADATA_KEYS = frozenset(
    {_ROUTINE_KEY, _RUN_KEY, _GRANT_KEY, ROUTINE_START_KIND_METADATA_KEY}
)


def execution_metadata(
    execution: tuple[UUID, UUID], *, started_private: bool | None = None
) -> dict[str, str]:
    holder = _RUN_KEY if isinstance(execution, WorkflowExecution) else _ROUTINE_KEY
    metadata = {holder: str(execution[0]), _GRANT_KEY: str(execution[1])}
    if not isinstance(execution, WorkflowExecution):
        kind = started_private
        if kind is not None:
            metadata[ROUTINE_START_KIND_METADATA_KEY] = "private" if kind else "shared"
    return metadata


def routine_start_kind_from_metadata(metadata: Mapping[str, str]) -> bool | None:
    """The routine's recorded starting kind; absent on older vault credentials."""
    kind = metadata.get(ROUTINE_START_KIND_METADATA_KEY)
    if kind is None:
        return None
    if kind == "private":
        return True
    if kind == "shared":
        return False
    raise ValueError("invalid routine start kind metadata")


def execution_from_metadata(metadata: Mapping[str, str]) -> tuple[UUID, UUID] | None:
    """The grant `execution_metadata` recorded, or None when there is none."""
    grant = metadata.get(_GRANT_KEY)
    if not grant:
        return None
    if run := metadata.get(_RUN_KEY):
        return WorkflowExecution(UUID(run), UUID(grant))
    return UUID(metadata[_ROUTINE_KEY]), UUID(grant)
