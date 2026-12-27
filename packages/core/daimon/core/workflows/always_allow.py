"""Always allow: whoever published a step adds a tool it asked for to its approved tools."""

from __future__ import annotations

import copy
import uuid
from collections.abc import Sequence
from datetime import UTC, datetime
from typing import Any

import structlog
from anthropic import AsyncAnthropic
from daimon.core.config import Settings
from daimon.core.stores import workflows
from daimon.core.workflows import service
from daimon.core.workflows.access import who_of
from daimon.core.workflows.catalog import tenant_agents, tenant_environments, tenant_skills
from daimon.core.workflows.runs import Sessions, StepWork

log = structlog.get_logger(__name__)


class StepChanged(LookupError):
    """The step is not the one that asked, or can't have a tool allowed by itself."""


def _step(spec: dict[str, Any], node_id: str) -> dict[str, Any]:
    nodes: dict[str, Any] = spec.get("nodes") or {}
    outer: dict[str, Any] = nodes.get(node_id) or {}
    node: dict[str, Any] = outer.get("do") or {} if outer.get("kind") == "for_each" else outer
    if node.get("kind") != "agent":
        raise StepChanged(node_id)
    return node


def with_tools(spec: dict[str, Any], node_id: str, tools: Sequence[str]) -> dict[str, Any]:
    """`spec` with `tools` approved for one step: listed, and their changes allowed."""
    changed = copy.deepcopy(spec)
    node = _step(changed, node_id)
    if isinstance(node.get("tools"), list):
        node["tools"] = list(dict.fromkeys([*node["tools"], *tools]))
    writes: Any = node.get("writes")
    if writes != "allow":
        # A word stands for every other tool; `propose` and `policy` have none in a rule.
        if writes in ("propose", "policy"):
            raise StepChanged(node_id)
        rules: dict[str, str] = {"*": writes} if isinstance(writes, str) else writes or {}
        node["writes"] = {**rules, **{tool: "allow" for tool in tools}}
    return changed


async def always_allow(
    sm: Sessions,
    settings: Settings,
    client: AsyncAnthropic,
    work: StepWork,
    tools: Sequence[str],
    account: uuid.UUID,
) -> str:
    """Publish the live version with `tools` approved for the run's step, as `account`, and add
    them to the draft; no other draft edit goes live. The run's call is allowed either way:
    this says, for its card, whether later runs are too."""
    run, node_id = work.run, work.step.node_id
    names = ", ".join(tools)
    async with sm() as session:
        who = await who_of(session, run.tenant_id, account)
        ran = await workflows.get_version(
            session, tenant_id=run.tenant_id, workflow_id=run.workflow_id, number=run.version
        )
    once = f"Allowed {names} for this run only"
    if who is None or ran is None:
        return f"{once}: the workflow couldn't be changed."
    asked = _step(ran.spec, node_id)

    try:
        done = _step(with_tools(ran.spec, node_id, tools), node_id)
    except StepChanged:
        return f"{once}: this step's changes follow one rule for every tool."

    def change(spec: dict[str, Any], live: bool) -> dict[str, Any]:
        if live and _step(spec, node_id) not in (asked, done):
            raise StepChanged(node_id)
        return with_tools(spec, node_id, tools)

    env = service.Env(
        sm=sm,
        settings=settings,
        who=who,
        now=datetime.now(UTC),
        agents=tenant_agents(client, run.tenant_id, sm),
        skills=tenant_skills(client, run.tenant_id),
        environments=tenant_environments(client, run.tenant_id, sm),
    )
    title = work.node.title or node_id
    note = f"Always allow {names} in {title}, asked for by run {run.number}"
    try:
        await service.publish(env, run.workflow_id, note, source="chat", change=change)
    except (StepChanged, service.Stale):
        return f"{once}: the step changed since this run started."
    except service.WorkflowError as err:
        log.info("workflow_always_allow.refused", run_id=str(run.id), error=type(err).__name__)
        return f"{once}: {err}"
    return f"Always allowed: {names}. A new version of the workflow is live."
