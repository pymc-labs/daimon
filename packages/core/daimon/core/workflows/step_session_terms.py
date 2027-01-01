"""The session authority carried by one workflow agent step.

Only ``for_step`` issues a restricted value. A session creator must require that
value before it can create a mail-deciding conversation.
"""

from __future__ import annotations

import uuid
from collections.abc import Collection
from typing import Final
from weakref import WeakSet

from daimon.core.execution_grant import WorkflowExecution
from daimon.core.tool_safety import DAIMON_SERVER_NAME
from daimon.core.workflows.spec import AgentNode, held_tools, is_content_free


class StepSessionTerms:
    __slots__ = ("_execution", "_step_id", "_tools", "__weakref__")
    _execution: WorkflowExecution
    _step_id: uuid.UUID
    _tools: frozenset[str]

    def __new__(cls) -> StepSessionTerms:
        raise TypeError("step session terms are issued by for_step")

    def __setattr__(self, _name: str, _value: object) -> None:
        raise TypeError("issued step session terms cannot change")

    @classmethod
    def _issue(
        cls, tools: frozenset[str], run_id: uuid.UUID, step_id: uuid.UUID, execution_id: uuid.UUID
    ) -> StepSessionTerms:
        terms = object.__new__(cls)
        object.__setattr__(terms, "_execution", WorkflowExecution(run_id, execution_id))
        object.__setattr__(terms, "_step_id", step_id)
        object.__setattr__(terms, "_tools", tools)
        return terms

    @property
    def execution(self) -> WorkflowExecution:
        return self._execution

    @property
    def step_id(self) -> uuid.UUID:
        return self._step_id

    @property
    def server(self) -> str:
        return DAIMON_SERVER_NAME

    @property
    def tools(self) -> frozenset[str]:
        return self._tools

    @property
    def tool_names(self) -> frozenset[str]:
        return frozenset(name.split("/", 1)[1] for name in self._tools)

    @property
    def skills(self) -> tuple[()]:
        """The deciding session mounts no skill, even when its agent has one."""
        return ()

    @property
    def builtins(self) -> frozenset[str]:
        """The deciding session has no provider or harness built-in tool."""
        return frozenset()

    @property
    def content_free(self) -> bool:
        return True


TOOLS_REFUSED: Final = "a closed step's terms need tools its profile allows"
_ISSUED: Final[WeakSet[StepSessionTerms]] = WeakSet()


def for_step(
    node: object,
    company: Collection[str] = (),
    *,
    run_id: uuid.UUID,
    step_id: uuid.UUID,
    execution_id: uuid.UUID,
) -> StepSessionTerms | None:
    """Terms for a `closed` step alone: every other step, a `lookup` one included, keeps each
    path's current session assembly unchanged. Raises for a `closed` step whose tools do not
    fit the profile: None would give it an ordinary session. `company` are the tools it may use
    of its company server (`unattended.company_tools`)."""
    if not isinstance(node, AgentNode) or not is_content_free(node):
        return None
    if not (tools := held_tools(node, company)):
        raise ValueError(TOOLS_REFUSED)
    terms = StepSessionTerms._issue(tools, run_id, step_id, execution_id)  # pyright: ignore[reportPrivateUsage]
    _ISSUED.add(terms)
    return terms


def require_issued(
    terms: StepSessionTerms | None, *, run_id: uuid.UUID | None, step_id: uuid.UUID | None
) -> StepSessionTerms:
    """Refuse a creator that did not receive this step's issued terms."""
    if (
        terms is None
        or terms not in _ISSUED
        or terms.execution.run_id != run_id
        or terms.step_id != step_id
    ):
        raise ValueError("mail decision session requires issued step terms")
    return terms
