"""Host-issued routine provenance, propagated only into signed chat credentials."""

from collections.abc import Mapping
from contextvars import ContextVar
from typing import Final, NamedTuple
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


current_intake_execution: ContextVar[tuple[UUID, UUID] | None] = ContextVar(
    "lead_intake_execution", default=None
)

#: Vault metadata of a credential's grant: its holder (a routine or a workflow run) and id.
_ROUTINE_KEY, _RUN_KEY, _GRANT_KEY = (
    "daimon_routine_id",
    "daimon_workflow_run_id",
    "daimon_routine_execution",
)
EXECUTION_METADATA_KEYS = frozenset({_ROUTINE_KEY, _RUN_KEY, _GRANT_KEY})


def execution_metadata(execution: tuple[UUID, UUID]) -> dict[str, str]:
    holder = _RUN_KEY if isinstance(execution, WorkflowExecution) else _ROUTINE_KEY
    return {holder: str(execution[0]), _GRANT_KEY: str(execution[1])}


def execution_from_metadata(metadata: Mapping[str, str]) -> tuple[UUID, UUID] | None:
    """The grant `execution_metadata` recorded, or None when there is none."""
    grant = metadata.get(_GRANT_KEY)
    if not grant:
        return None
    if run := metadata.get(_RUN_KEY):
        return WorkflowExecution(UUID(run), UUID(grant))
    return UUID(metadata[_ROUTINE_KEY]), UUID(grant)


#: The two tools of a step that decides one lead intake mail, by `server/tool` key.
READ_SOURCE_TOOL: Final = "daimon-mcp/lead_intake_read_source"
DECIDE_TOOL: Final = "daimon-mcp/lead_intake_decide"
#: All such a step may call: its own mail, and its decision, which finishes it.
DECIDE_STEP_TOOLS: Final = frozenset({READ_SOURCE_TOOL, DECIDE_TOOL})
#: The built-ins it may use: web research for the dossier's few lines on the sender and
#: their company, as the routine did. The step holds nothing but its own mail, so a page it
#: fetches can learn nothing else from it.
DECIDE_STEP_BUILTINS: Final = frozenset({"web_search", "web_fetch"})
#: The one library skill it may load: what counts as a lead and what a decision holds.
DECIDE_STEP_SKILLS: Final = frozenset({"lead-intake"})
#: Daimon's own tools whose result is outside content (mail), for the Rule of Two.
OUTSIDE_CONTENT_TOOLS: Final = frozenset({READ_SOURCE_TOOL})
#: Why a decide step's other calls and own-words finishes are refused.
DECIDE_ONLY: Final = (
    "This step only reads its mail, searches the web, and finishes with lead_intake_decide."
)


def is_decide_step(node: object) -> bool:
    """A step that decides one mail: it lists the decide tool. The server holds it to
    `DECIDE_STEP_TOOLS`, `DECIDE_STEP_BUILTINS` and `DECIDE_STEP_SKILLS`, a fresh session,
    no memory,
    and a decision as its only end, so one mail's text reaches nothing but that mail's
    decision."""
    tools = getattr(node, "tools", None)
    return isinstance(tools, list) and DECIDE_TOOL in tools
