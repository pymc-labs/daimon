"""A workflow and its runs on the test database, for executor, loop and tool tests."""

from __future__ import annotations

import uuid
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any

from anthropic.types.beta import BetaManagedAgentsAgent
from daimon.core._models import (
    PlatformPrincipal,
    Tenant,
    Workflow,
    WorkflowDelivery,
    WorkflowRun,
    WorkflowVersion,
)
from daimon.core.config import AnthropicSettings, DatabaseSettings, DiscordSettings, Settings
from daimon.core.stores import message_choices, workflow_runs, workflows
from daimon.core.stores import workflow_publish_requests as publish_requests
from daimon.core.stores.accounts import set_role
from daimon.core.stores.direct_messages import set_dm_enabled
from daimon.core.stores.domain import Platform, Role, TenantRow
from daimon.core.stores.tenants import get_tenant
from daimon.core.stores.workflow_run_events import list_events
from daimon.core.workflows import engine, runs, service
from daimon.core.workflows.access import Who
from daimon.core.workflows.catalog import AgentLister
from daimon.core.workflows.ledger import verify
from daimon.core.workflows.preflight import Refusal
from daimon.core.workflows.runs import Start, StepWork
from daimon.core.workflows.spec import parse_spec
from daimon.core.workflows.taint import catalog_of
from daimon.core.workflows.validate import grant_pins, validate_spec
from daimon.testing.factories import make_account, make_tenant
from daimon.testing.ma_models import ma_agent
from pydantic import PostgresDsn, SecretStr
from sqlalchemy import select, update
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

NOW = datetime(2026, 11, 20, 12, tzinfo=UTC)


def ma_agents_with(
    tools: dict[str, list[str]], tenant_id: uuid.UUID | str | None = None
) -> list[BetaManagedAgentsAgent]:
    """One agent per key, each with these `server/tool` MCP tools; `tenant_id` tags them for
    a platform listing."""
    allow = {"enabled": True, "permission_policy": {"type": "always_allow"}}
    off = {**allow, "enabled": False}  # exactly these tools, no `server/*`
    return [
        ma_agent(
            id=f"agent_{key}",
            name=key,
            tenant_id=tenant_id,
            tools=[
                {
                    "type": "mcp_toolset",
                    "mcp_server_name": server,
                    "default_config": off,
                    "configs": [
                        {"name": t.split("/", 1)[1], **allow}
                        for t in ids
                        if t.startswith(f"{server}/")
                    ],
                }
                for server in dict.fromkeys(t.split("/", 1)[0] for t in ids)
            ],
        )
        for key, ids in tools.items()
    ]


def agents_with(tools: dict[str, list[str]]) -> AgentLister:
    """An `Env.agents` listing one agent per key, each with these `server/tool` MCP tools."""
    listed = ma_agents_with(tools)

    async def agents() -> Sequence[BetaManagedAgentsAgent]:
        return listed

    return agents


Sessions = async_sessionmaker[AsyncSession]


def make_settings(**workflows_settings: Any) -> Settings:  # noqa: ANN401 - WorkflowSettings fields
    return Settings.model_validate(
        {
            "database": DatabaseSettings(url=PostgresDsn("postgresql+asyncpg://u:p@localhost/d")),
            "anthropic": AnthropicSettings(api_key=SecretStr("test")),
            "discord": DiscordSettings(bot_token=SecretStr("test")),
            "features": {"workflows": "on", "workflow_polls": "on"},
            "workflows": workflows_settings,
        }
    )


@dataclass
class World:
    sm: Sessions
    settings: Settings
    tenant_id: uuid.UUID
    owner: uuid.UUID
    workflow_id: uuid.UUID

    def start(self, **kw: Any) -> Start:  # noqa: ANN401 - forwards Start fields
        kw.setdefault("run_as_account_id", self.owner)
        kw.setdefault("triggered_by", {"kind": "person"})
        return Start(self.workflow_id, **kw)

    async def run_by(self, account_id: uuid.UUID, **kw: Any) -> workflow_runs.RunRow:  # noqa: ANN401 - Start fields
        """A run `account_id` starts by hand."""
        started = {"kind": "person", "account_id": str(account_id)}
        return await self.run(run_as_account_id=account_id, triggered_by=started, **kw)

    async def share(self) -> None:
        """Let everyone in the workspace see the workflow and its runs."""
        async with self.sm.begin() as s:
            await s.execute(
                update(Workflow).where(Workflow.id == self.workflow_id).values(visibility="shared")
            )

    async def add_editor(self, account_id: uuid.UUID) -> None:
        """Share the workflow with `account_id` as an editor."""
        await self.share()
        async with self.sm.begin() as s:
            await workflows.set_access(
                s,
                tenant_id=self.tenant_id,
                workflow_id=self.workflow_id,
                role="editor",
                granted_by=self.owner,
                account_id=account_id,
            )

    async def made_by(self, account_id: uuid.UUID | None) -> None:
        """Make `account_id`, an editor, the one whose publish made the live steps."""
        async with self.sm.begin() as s:
            await s.execute(
                update(WorkflowVersion)
                .where(WorkflowVersion.workflow_id == self.workflow_id)
                .values(maker_account_id=account_id)
            )
        if account_id not in (None, self.owner):
            await self.add_editor(account_id)

    async def run(self, **kw: Any) -> workflow_runs.RunRow:  # noqa: ANN401 - Start fields
        run = await runs.start_run(
            self.sm, self.settings, tenant_id=self.tenant_id, start=self.start(**kw), now=NOW
        )
        assert not isinstance(run, Refusal), f"the run starts: {run}"
        return run

    async def run_with_files(
        self,
        files: Sequence[dict[str, Any]],
        **kw: Any,  # noqa: ANN401 - Start fields
    ) -> workflow_runs.RunRow:
        """Run a flow whose agent step `a` makes `files`: the ones a later Finish may attach."""
        run = await self.run(**kw)
        await self.execute(await self.claim(run.id, "a"), engine.Succeeded(files=tuple(files)))
        return await self.get(run.id)

    async def delivery_notes(self, kind: str = "finish") -> list[str | None]:
        """The note each settled post of `kind` carries, oldest first."""
        async with self.sm() as s:
            found = await s.scalars(
                select(WorkflowDelivery.note)
                .where(
                    WorkflowDelivery.workflow_id == self.workflow_id, WorkflowDelivery.kind == kind
                )
                .order_by(WorkflowDelivery.created_at)
            )
            return list(found)

    async def warnings(self) -> list[dict[str, Any]]:
        """The data of every `step.warning` on this workflow's runs, oldest first."""
        async with self.sm() as s:
            ids = await s.scalars(
                select(WorkflowRun.id).where(WorkflowRun.workflow_id == self.workflow_id)
            )
            return [
                dict(e.data)
                for run_id in ids.all()
                for e in await list_events(s, run_id, types=["step.warning"])
            ]

    async def get(self, run_id: uuid.UUID) -> workflow_runs.RunRow:
        async with self.sm() as s:
            run = await workflow_runs.get_run(s, run_id)
        assert run is not None
        return run

    async def steps(self, run_id: uuid.UUID) -> dict[str, workflow_runs.StepRow]:
        async with self.sm() as s:
            return {
                engine.step_key(r.node_id, r.visit): r
                for r in await workflow_runs.list_steps(s, run_id)
            }

    async def items(self, run_id: uuid.UUID) -> dict[str, workflow_runs.StepRow]:
        """For each items by key, `each[0]` and on."""
        async with self.sm() as s:
            return {runs.key_of(r): r for r in await workflow_runs.list_items(s, run_id=run_id)}

    async def claim(self, run_id: uuid.UUID, key: str, now: datetime = NOW) -> runs.Claimed:
        step = ((await self.steps(run_id)) | (await self.items(run_id)))[key]
        claimed = await runs.claim(
            self.sm, step_id=step.id, owner="w1", lease=timedelta(minutes=5), now=now
        )
        assert claimed is not None, f"{key} is claimed"
        return claimed

    async def execute(
        self, claimed: runs.Claimed, *outcomes: engine.Outcome, now: datetime = NOW
    ) -> None:
        """Run the claimed step with a fake executor that answers `outcomes` in turn."""
        queue = list(outcomes)

        async def fake(work: StepWork) -> engine.Outcome:
            assert work.attempt == claimed.attempt, "the executor sees its attempt"
            return queue.pop(0)

        fakes: dict[str, runs.StepExecutor] = dict.fromkeys(
            ("agent", "action", "approval", "code"), fake
        )
        await runs.execute(self.sm, self.settings, fakes, claimed, clock=lambda: now)

    async def park(self, run_id: uuid.UUID, key: str, now: datetime = NOW) -> uuid.UUID:
        """Run an approval step with the real executor; returns the wait it opened."""
        # Imported here: the waits module pulls in the whole run engine.
        from daimon.core.stores import workflow_waits
        from daimon.core.workflows.waits import ApprovalExecutor

        claimed = await self.claim(run_id, key, now)
        executors: dict[str, runs.StepExecutor] = {
            "approval": ApprovalExecutor(self.sm, clock=lambda: now)
        }
        await runs.execute(self.sm, self.settings, executors, claimed, clock=lambda: now)
        step = claimed.step
        async with self.sm() as s:
            return (await workflow_waits.waits_of_step(s, step.id))[-1].id

    async def add_workflow(self, nodes: dict[str, Any], start: str) -> uuid.UUID:
        """Another published workflow of the owner's, with a call trigger."""
        spec = _spec(nodes, start) | {"triggers": [{"id": "call", "kind": "call"}]}
        async with self.sm.begin() as s:
            return await _publish(s, self.tenant_id, self.owner, spec, None)

    async def grant_all(self) -> list[str]:
        """Record, as the owner, every grant the live version needs; their kinds."""
        async with self.sm.begin() as s:
            workflow = await workflows.get_workflow(
                s, tenant_id=self.tenant_id, workflow_id=self.workflow_id
            )
            assert workflow is not None and workflow.live_version is not None
            live = await workflows.get_version(
                s,
                tenant_id=self.tenant_id,
                workflow_id=self.workflow_id,
                number=workflow.live_version,
            )
            assert live is not None
            spec = parse_spec(live.spec)
            catalog = catalog_of(self.settings.tool_safety, live.agent_tools or {})
            needed = validate_spec(spec, catalog).grants
            rows = [
                {
                    "kind": g.kind,
                    "node_id": g.node,
                    "pins": grant_pins(spec, g.node, g.pin),
                }
                for g in needed
            ]
            await publish_requests.add_grants(
                s,
                tenant_id=self.tenant_id,
                workflow_id=self.workflow_id,
                version=live.number,
                grants=rows,
                approved_by=self.owner,
                now=NOW,
            )
        return [g.kind for g in needed]

    async def verified(self, run_id: uuid.UUID) -> list[str]:
        async with self.sm() as s:
            events = await list_events(s, run_id)
        run = await self.get(run_id)
        result = verify(run_id, events)
        assert result.ok and result.head == run.head_hash, f"the ledger verifies: {result}"
        return [e.type for e in events]


async def make_world(
    db_session: AsyncSession,
    nodes: dict[str, Any],
    start: str,
    *,
    platform: Platform = "discord",
    home: str | None = None,
    workspace_id: str | None = None,
    spec_fields: dict[str, Any] | None = None,
    tenant: TenantRow | None = None,
    **settings: Any,  # noqa: ANN401 - WorkflowSettings fields
) -> World:
    """A published workflow of a new owner's, in `tenant` or a new one."""
    tenant = tenant or await make_tenant(db_session, platform=platform, workspace_id=workspace_id)
    owner = await make_account(db_session, tenant=tenant)
    await db_session.execute(
        update(Tenant).where(Tenant.id == tenant.id).values(funding_mode="operator_funded")
    )
    spec = _spec(nodes, start) | ({"home": {"channel": home}} if home else {})
    spec |= spec_fields or {}
    flow_id = await _publish(db_session, tenant.id, owner.id, spec, home)
    await db_session.commit()
    sm = async_sessionmaker(bind=db_session.bind, expire_on_commit=False)
    return World(sm, make_settings(**settings), tenant.id, owner.id, flow_id)


async def make_publish_request(
    db_session: AsyncSession,
    *,
    platform: Platform,
    workspace_id: str,
    member_user: str,
    admin_user: str,
) -> tuple[World, publish_requests.PublishRequestRow]:
    """A request filed by `member_user`'s agent to publish an unsigned webhook, waiting on
    them or `admin_user`, an admin picked for such requests, both linked on `platform` in a
    workspace that allows private messages."""
    hook = {"triggers": [{"id": "hook", "kind": "webhook"}]}
    world = await make_world(
        db_session, {"f": {"kind": "finish"}}, "f", platform=platform,
        workspace_id=workspace_id, spec_fields=hook,
    )  # fmt: skip
    tenant = await get_tenant(db_session, world.tenant_id)
    admin = await make_account(db_session, tenant=tenant)
    await set_role(db_session, admin.id, Role.ADMIN)
    for user, account in ((member_user, world.owner), (admin_user, admin.id)):
        principal = PlatformPrincipal(
            tenant_id=world.tenant_id, platform=platform, external_id=user, account_id=account
        )
        db_session.add(principal)
    await set_dm_enabled(db_session, tenant_id=world.tenant_id, enabled=True)
    await message_choices.change(
        db_session, tenant_id=world.tenant_id, account_id=admin.id, kind="publish", picked=True
    )
    await db_session.commit()
    key = Who(world.tenant_id, world.owner, external=True)
    env = service.Env(world.sm, world.settings, key, NOW)
    await service.request_publish(env, world.workflow_id, "")
    async with world.sm() as session:
        request = await publish_requests.pending_request(
            session, tenant_id=world.tenant_id, workflow_id=world.workflow_id
        )
    assert request is not None, "the agent's publish waits on a person"
    return world, request


def _spec(nodes: dict[str, Any], start: str) -> dict[str, Any]:
    return {"schema": "daimon.workflow/v1", "name": "T", "start": start, "nodes": nodes}


async def _publish(
    session: AsyncSession,
    tenant_id: uuid.UUID,
    owner: uuid.UUID,
    spec: dict[str, Any],
    home: str | None,
) -> uuid.UUID:
    flow = await workflows.create_workflow(
        session,
        tenant_id=tenant_id,
        owner_account_id=owner,
        name=spec["name"],
        spec=spec,
        home_channel_id=home,
    )
    await workflows.publish_version(
        session,
        tenant_id=tenant_id,
        workflow_id=flow.id,
        spec=spec,
        spec_hash="h",
        source="web",
        published_by=owner,
    )
    return flow.id
