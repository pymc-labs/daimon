"""Host-issued routine provenance, propagated only into signed chat credentials."""

from collections.abc import Mapping
from contextvars import ContextVar
from typing import Final, NamedTuple, cast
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
    execution = current_intake_execution.get()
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
        kind = routine_start_private(execution) if started_private is None else started_private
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


#: The two tools of a step that decides one lead intake mail, by `server/tool` key.
READ_SOURCE_TOOL: Final = "daimon-mcp/lead_intake_read_source"
DECIDE_TOOL: Final = "daimon-mcp/lead_intake_decide"
#: All such a step may call: its own mail, and its decision, which finishes it.
DECIDE_STEP_TOOLS: Final = frozenset({READ_SOURCE_TOOL, DECIDE_TOOL})
#: The one library skill it loads, always: what counts as a lead and what a decision holds.
DECIDE_STEP_SKILLS: Final = frozenset({"lead-intake"})
#: Daimon's own tools whose result is outside content (mail), for the Rule of Two.
OUTSIDE_CONTENT_TOOLS: Final = frozenset({READ_SOURCE_TOOL})
#: Why a decide step's other calls and own-words finishes are refused.
DECIDE_ONLY: Final = "This step only reads its mail and finishes with lead_intake_decide."


#: The tools of a step that looks up one lead's company on the web, by `server/tool` key.
RESEARCH_SUBJECT_TOOL: Final = "daimon-mcp/lead_intake_research_subject"
SET_RESEARCH_TOOL: Final = "daimon-mcp/lead_intake_set_research"
RESEARCH_STEP_TOOLS: Final = frozenset({RESEARCH_SUBJECT_TOOL, SET_RESEARCH_TOOL})
#: Its built-ins: the web, which is all it searches. It never holds any mail text.
RESEARCH_STEP_BUILTINS: Final = frozenset({"web_search", "web_fetch"})
#: Why a research step's other calls and own-words finishes are refused.
RESEARCH_ONLY: Final = (
    "This step only looks up its lead's company on the web and finishes with"
    " lead_intake_set_research."
)


#: Why a research step whose item names more than its lead never starts.
RESEARCH_ITEM_REFUSED: Final = (
    "A step that researches a lead takes only that lead: its item names nothing else."
)


def research_item(item: object) -> UUID | None:
    """The lead a research step's item names when it names nothing else: exactly
    `{"lead": id}`. Any other field could carry text to a step that has the web."""
    if not isinstance(item, dict):
        return None
    fields = cast(dict[str, object], item)
    if set(fields) != {"lead"}:
        return None
    raw = fields["lead"]
    try:
        return UUID(raw) if isinstance(raw, str) else None
    except ValueError:
        return None


def is_research_step(node: object) -> bool:
    """A step that looks up one lead's company: it lists the research subject tool. The
    server holds it to `RESEARCH_STEP_TOOLS` and `RESEARCH_STEP_BUILTINS`, a fresh session
    over one lead, and stored research as its only end; it sees a domain, never the mail."""
    tools = getattr(node, "tools", None)
    return isinstance(tools, list) and RESEARCH_SUBJECT_TOOL in tools


def is_decide_step(node: object) -> bool:
    """A step that decides one mail: it lists the decide tool. The server holds it to
    `DECIDE_STEP_TOOLS` and `DECIDE_STEP_SKILLS`, a fresh session, no built-ins (the web
    would let a mail's text leave), no memory,
    and a decision as its only end, so one mail's text reaches nothing but that mail's
    decision."""
    tools = getattr(node, "tools", None)
    return isinstance(tools, list) and DECIDE_TOOL in tools
