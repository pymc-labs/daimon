"""The agent step a data server call comes from, and whether it may make a change.

A lane's grant outlives its steps, so a credential proves nothing by itself: the step running
in the lane now is read again for every call.
"""

from __future__ import annotations

import uuid
from dataclasses import dataclass, replace
from datetime import datetime

from daimon.core.config import DoorServer, Settings
from daimon.core.discord_admission import LiveGuild
from daimon.core.door_registration import DoorRegistration
from daimon.core.door_selection import (
    declared_door_choice,
    declared_policy,
    operator_permits_door_read,
    run_write_permitted,
)
from daimon.core.fire.subject import Subject
from daimon.core.mcp_auth import SessionCredential
from daimon.core.provider_routine import workflow_scope_thread
from daimon.core.routine_provider import place_provider
from daimon.core.stores import workflow_runs, workflows
from daimon.core.stores.identity import find_platform_principal, platform_external_ids
from daimon.core.stores.lead_intake import workflow_execution_expiry
from daimon.core.stores.tenants import get_tenant
from daimon.core.stores.turn_origins import read_execution_origin
from daimon.core.stores.workflow_runs import RunRow
from daimon.core.stores.workflows import WorkflowRow
from daimon.core.turn.unattended_capabilities import ServerTool
from daimon.core.workflows.action_step import created_so_far, step_scopes
from daimon.core.workflows.agent_step import lane_writes, tools_of
from daimon.core.workflows.lanes import agent_of
from daimon.core.workflows.place import bound_step
from daimon.core.workflows.preflight import Cleared, check
from daimon.core.workflows.runs import (
    Sessions,
    StepChange,
    StepWork,
    key_of,
    lane_of,
    running_agent_work,
)
from daimon.core.workflows.spec import AgentNode
from daimon.core.workflows.unattended import Call, decide_unattended_call
from daimon_door import strict_json
from mux.profiles.anthropic import MANAGED_AGENTS
from sqlalchemy.ext.asyncio import AsyncSession


@dataclass(frozen=True)
class RunningStep:
    """One attempt of an agent step, running in the lane its credential names."""

    work: StepWork
    node: AgentNode
    attempt_id: uuid.UUID
    session_id: str
    subject: Subject
    expires_at: datetime
    #: Who wrote its instructions: who published the version, or last saved the draft a test
    #: run tests. Their account and member id, None when gone or unknown.
    author: uuid.UUID | None = None
    author_id: str | None = None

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

    def lists(self, server: str, tool: str) -> bool:
        """Whether the step's own `tools` leave it this one, and it was published with it."""
        listed = tools_of(self.node).tool_allowlist
        return (listed is None or ServerTool(server, tool) in listed) and published_with(
            self.work, server, tool
        )


def published_with(work: StepWork, server: str, tool: str) -> bool:
    """Whether the version's agent had this tool when it was published, so its checks saw it.
    A test run keeps no such list, and only reads."""
    if work.run.mode != "live":
        return True
    agent = agent_of(work.spec, work.node) if isinstance(work.node, AgentNode) else None
    agents = work.catalog.agents if work.catalog is not None else {}
    return f"{server}/{tool}" in agents.get(agent or "", frozenset())


def uses_data_servers(settings: Settings, work: StepWork) -> bool:
    """Whether the step's session is worth offering a data server at all."""
    return any(
        published_with(work, server.name, tool)
        for server in settings.mcp_identity.doors
        for tool, _ in server.door.tools
    )


async def running_step(
    db: AsyncSession, settings: Settings, credential: SessionCredential
) -> RunningStep | None:
    """None when the credential names no step running now under an active grant, or its
    workflow no longer publishes that version (`bound_step`)."""
    if credential.workflow_execution is None:
        return None
    tenant_id, (run_id, execution_id) = credential.tenant_id, credential.workflow_execution
    expires_at = await workflow_execution_expiry(db, tenant_id, run_id, execution_id)
    bound = await bound_step(db, tenant_id=tenant_id, run_id=run_id, execution_id=execution_id)
    found = await running_agent_work(
        db, settings, tenant_id=tenant_id, run_id=run_id, execution_id=execution_id
    )
    if expires_at is None or bound is None or found is None:
        return None
    work, attempt_id = found
    attempt = await workflow_runs.get_attempt(db, attempt_id)
    if (
        attempt is None
        or attempt.session_id is None
        or not isinstance(work.node, AgentNode)
        or bound.at is None
    ):
        return None
    if credential.provider != MANAGED_AGENTS.provider:
        ends_at = await _live_turn_ends(
            db, credential, bound.subject, work=work, started_at=attempt.started_at
        )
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
    )


async def _live_turn_ends(
    db: AsyncSession,
    credential: SessionCredential,
    subject: Subject,
    *,
    work: StepWork,
    started_at: datetime,
) -> datetime | None:
    """When the turn on OpenAI or Gemini behind the credential ends, None unless it is this
    attempt's own live turn in the step's lane, with read-only memory, and the step still
    runs on that provider. A turn a lost worker left is older than the next attempt."""
    origin = await read_execution_origin(
        db,
        tenant_id=credential.tenant_id,
        account_id=credential.account_id,
        grant=credential.grant,
        lock="none",
    )
    if (
        isinstance(origin, str)
        or origin.attended
        or origin.helper_of is not None
        or origin.memory_read_only is not True
        or origin.thread_id != workflow_scope_thread(work.run.id, lane_of(work))
        or origin.created_at < started_at
    ):
        return None
    facts = replace(
        subject, agent_id=origin.responder_ma_agent_id, agent_name=origin.responder_name
    )
    provider = await place_provider(
        db, facts, platform=origin.platform, home=subject.home_channel_id
    )
    return origin.expires_at if provider == credential.provider else None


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
            account = version.published_by_account_id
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


async def listed_step_tools(
    sessions: Sessions,
    settings: Settings,
    credential: SessionCredential,
    registration: DoorRegistration,
    declaration: DoorServer,
) -> tuple[str, ...]:
    """What a data server lists to a step's session: its reads, and the writes the lane's
    steps are scoped to (`lane_writes`). Each call is decided on its own."""
    assert credential.workflow_execution is not None
    run_id, execution_id = credential.workflow_execution
    async with sessions() as db:
        found = await running_agent_work(
            db,
            settings,
            tenant_id=credential.tenant_id,
            run_id=run_id,
            execution_id=execution_id,
        )
    if found is None:
        return ()
    choice = declared_door_choice(registration, declaration, granted=lane_writes(found[0]))
    policy, server = settings.tool_safety, declaration.name
    reads = (
        tool
        for tool in choice.reads
        if operator_permits_door_read(policy, server=server, tool=tool, arguments=None)
    )
    writes = (t for t in choice.writes if run_write_permitted(policy, server=server, tool=t))
    return tuple(t for t in (*reads, *writes) if published_with(found[0], server, t))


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
    """Whether the step's published `writes_to` allows this exact call, `arguments` being the
    text that is signed. Its `writes` never does: only a scope says what may change unasked."""
    place, args = step.work.place, strict_json(arguments)
    if place is None or not isinstance(args, dict):
        return False
    node_id = step.work.step.node_id
    cleared = await check(sessions, settings, place, now=now, node_id=node_id, spend=False)
    if not isinstance(cleared, Cleared):
        return False
    call = Call(
        server,
        tool,
        "refuse",
        test=step.test,
        args=args,
        scopes=await step_scopes(sessions, settings, step.work, step.node),
        created=await created_so_far(sessions, step.work.run.id),
    )
    return decide_unattended_call(declared_policy(settings), call).verdict == "allow"
