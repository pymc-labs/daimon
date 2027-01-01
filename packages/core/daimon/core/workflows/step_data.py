"""The workflow step a data server call comes from, and whether it may make a change.

A lane's grant outlives its steps, so a credential proves nothing by itself: the step running
in the lane now is read again for every call. An Action's one-call credential names its step.
"""

from __future__ import annotations

import uuid
from collections.abc import Mapping
from dataclasses import dataclass, field, replace
from datetime import datetime

from daimon.core.config import Settings
from daimon.core.discord_admission import LiveGuild
from daimon.core.fire.subject import Subject
from daimon.core.mcp_auth import SessionCredential
from daimon.core.provider_routine import workflow_scope_thread
from daimon.core.routine_provider import live_turn_ends
from daimon.core.stores import workflow_runs, workflows
from daimon.core.stores.execution_grants import workflow_execution_expiry
from daimon.core.stores.identity import find_platform_principal, platform_external_ids
from daimon.core.stores.tenants import get_tenant
from daimon.core.stores.workflow_runs import RunRow
from daimon.core.stores.workflows import WorkflowRow
from daimon.core.turn.unattended_capabilities import ServerTool
from daimon.core.workflows.access import who_of
from daimon.core.workflows.action_step import created_so_far, exposed, step_scopes, waived
from daimon.core.workflows.agent_step import tools_of
from daimon.core.workflows.lanes import agent_of
from daimon.core.workflows.place import bound_step
from daimon.core.workflows.preflight import Cleared, check
from daimon.core.workflows.runs import (
    Sessions,
    StepChange,
    StepWork,
    key_of,
    lane_of,
    running_action_work,
    running_agent_work,
)
from daimon.core.workflows.spec import ActionNode, AgentNode
from daimon.core.workflows.taint import data_tools, reads_company_data
from daimon.core.workflows.unattended import Call, decide_unattended_call, write_rule
from daimon.core.workflows.waits import Yeses, yeses
from daimon_door import strict_json
from mux.profiles.anthropic import MANAGED_AGENTS
from pydantic import JsonValue
from sqlalchemy.ext.asyncio import AsyncSession


@dataclass(frozen=True)
class RunningStep:
    """One attempt of the step its credential names: an agent step running in its lane, or an
    Action that reads company data, which has no session."""

    work: StepWork
    node: AgentNode | ActionNode
    attempt_id: uuid.UUID
    session_id: str | None
    subject: Subject
    expires_at: datetime
    #: Who wrote its instructions: who published the version, or last saved the draft a test
    #: run tests. Their account and member id, None when gone or unknown.
    author: uuid.UUID | None = None
    author_id: str | None = None
    #: What its publisher allowed while it ran.
    yeses: Yeses = field(default_factory=lambda: Yeses({}, {}))

    @property
    def test(self) -> bool:
        return self.work.run.mode != "live"

    @property
    def identity(self) -> tuple[object, ...]:
        """What must not change between deciding a call and sending it."""
        run = self.work.run
        author = self.author, self.author_id
        return self.attempt_id, self.session_id, run.mode, run.version, self.subject, *author

    def change(self, tool: str, digest: str) -> StepChange:
        run, step = self.work.run, self.work.step
        return StepChange(run.id, step.id, key_of(step), self.attempt_id, tool, digest)

    def lists(self, server: str, tool: str, arguments: Mapping[str, JsonValue]) -> bool:
        """Whether this is the Action's own tool, or the agent step's own `tools` list it, and
        it was published with it, or its publisher allowed this call while it ran."""
        if isinstance(self.node, ActionNode):
            own = self.node.tool == f"{server}/{tool}"
            return own and published_with(self.work, server, tool)
        if self.yeses.of(f"{server}/{tool}", arguments) is not None:
            return True
        listed = tools_of(self.node).tool_allowlist or frozenset()
        return ServerTool(server, tool) in listed and published_with(self.work, server, tool)


def published_with(work: StepWork, server: str, tool: str) -> bool:
    """Whether the version's agent had this tool when it was published, so its checks saw it.
    A test run keeps no such list, and only reads."""
    if work.run.mode != "live":
        return True
    node = work.node
    agent = agent_of(work.spec, node) if isinstance(node, AgentNode | ActionNode) else None
    agents = work.catalog.agents if work.catalog is not None else {}
    return f"{server}/{tool}" in agents.get(agent or "", frozenset())


async def running_step(
    db: AsyncSession, settings: Settings, credential: SessionCredential
) -> RunningStep | None:
    """None when the credential names no step running now, under an active grant for an agent
    step, its person is suspended, or its workflow is paused or gone (`bound_step`)."""
    if credential.workflow_execution is None:
        return None
    tenant_id, (run_id, execution_id) = credential.tenant_id, credential.workflow_execution
    if await who_of(db, tenant_id, credential.account_id) is None:  # Suspended since it began.
        return None
    if credential.action_step:
        return await _running_action(db, settings, credential, run_id, execution_id)
    expires_at = await workflow_execution_expiry(db, tenant_id, run_id, execution_id)
    bound = await bound_step(db, tenant_id=tenant_id, run_id=run_id, execution_id=execution_id)
    found = await running_agent_work(
        db, settings, tenant_id=tenant_id, run_id=run_id, execution_id=execution_id
    )
    if expires_at is None or bound is None or found is None:
        return None
    work, attempt_id = found
    attempt = await workflow_runs.get_attempt(db, attempt_id)
    if attempt is None or attempt.session_id is None or not isinstance(work.node, AgentNode):
        return None
    if credential.provider != MANAGED_AGENTS.provider:
        scope_id = workflow_scope_thread(work.run.id, lane_of(work))
        ends_at = await live_turn_ends(db, credential, bound.subject, scope_id=scope_id)
        if ends_at is None:
            return None
        expires_at = min(expires_at, ends_at)
    author, author_id = await _author(db, tenant_id, work.run, bound.workflow)
    return RunningStep(
        work,
        work.node,
        attempt_id,
        attempt.session_id,
        bound.subject,
        expires_at,
        author,
        author_id,
        await yeses(db, work.step.id),
    )


async def _running_action(
    db: AsyncSession,
    settings: Settings,
    credential: SessionCredential,
    run_id: uuid.UUID,
    step_id: uuid.UUID,
) -> RunningStep | None:
    """The running Action a one-call credential was made for, if it reads company data."""
    tenant_id = credential.tenant_id
    bound = await bound_step(
        db, tenant_id=tenant_id, run_id=run_id, execution_id=step_id, action=True
    )
    found = await running_action_work(
        db, settings, tenant_id=tenant_id, run_id=run_id, step_id=step_id
    )
    if bound is None or found is None:
        return None
    work, attempt_id = found
    node = work.node
    if not isinstance(node, ActionNode) or not reads_company_data(node, work.catalog):
        return None
    author, author_id = await _author(db, tenant_id, work.run, bound.workflow)
    ends = credential.expires_at
    return RunningStep(work, node, attempt_id, None, bound.subject, ends, author, author_id)


async def _author(
    db: AsyncSession, tenant_id: uuid.UUID, run: RunRow, workflow: WorkflowRow
) -> tuple[uuid.UUID | None, str | None]:
    """Nobody for a test run whose draft has changed since: who wrote what it runs is lost."""
    tested = (run.test_options or {}).get("spec") if run.mode == "test" else None
    if tested is not None and tested == workflow.draft_spec:
        account = workflow.draft_updated_by_account_id
    else:
        version = await workflows.get_version(
            db, tenant_id=tenant_id, workflow_id=workflow.id, number=run.version
        )
        account = None
        if version is not None and tested in (None, version.spec):
            account = version.maker_account_id
    tenant = await get_tenant(db, tenant_id)
    if account is None or tenant is None:
        return account, None
    platform = tenant.platform
    ids = await platform_external_ids(
        db, tenant_id=tenant_id, platform=platform, account_ids=[account]
    )
    member = await find_platform_principal(
        db, tenant_id=tenant_id, platform=platform, external_id=ids.get(account, "")
    )
    if member is None or member.foreign_home_id is not None:
        return account, None
    return account, member.external_id


def at_live_place(subject: Subject, live: LiveGuild) -> Subject:
    """The step's place as Discord has it: `workflow_subject` takes an id it can't place for
    a thread under home."""
    found = next((c for c in live.raw.channels if c.id == subject.destination_id), None)
    if found is None:
        return subject
    if found.type in (10, 11):
        return replace(subject, destination_kind="thread", channel_id=found.parent_id)
    return replace(subject, destination_kind="channel", channel_id=found.id)


async def step_may_write(
    sessions: Sessions,
    settings: Settings,
    step: RunningStep,
    *,
    server: str,
    tool: str,
    arguments: str,
    now: datetime,
) -> bool:
    """Whether publishing the step approved this exact call (`writes: allow`, within its
    `writes_to` if that names the tool), or its publisher did while it ran, `arguments` being
    the text that is signed. The tool must be a write as its server declares it, denied under
    none of its names, whatever the operator's `effects` call it, and a test run changes
    nothing."""
    key = f"{server}/{tool}"
    node = step.node
    if not isinstance(node, AgentNode) or step.test:
        return False
    if data_tools(step.work.catalog).get(key) != "write":
        return False
    place, args = step.work.place, strict_json(arguments)
    if place is None or not isinstance(args, dict):
        return False
    node_id = step.work.step.node_id
    cleared = await check(sessions, settings, place, now=now, node_id=node_id, spend=False)
    if not isinstance(cleared, Cleared):
        return False
    work = step.work
    if step.yeses.of(key, args) is not None:
        return True
    policy = settings.tool_safety
    policy = policy.model_copy(update={"effects": {**policy.effects, key: "write"}})
    call = Call(
        server,
        tool,
        "allow" if write_rule(node.writes, key) == "allow" else "refuse",
        exposed=exposed(work),
        waived=waived(work) is not None,
        args=args,
        scopes=await step_scopes(sessions, settings, work, node),
        created=await created_so_far(sessions, work.run.id),
        limited=key in {s.tool for s in node.writes_to or []},
    )
    return decide_unattended_call(policy, call).verdict == "allow"
