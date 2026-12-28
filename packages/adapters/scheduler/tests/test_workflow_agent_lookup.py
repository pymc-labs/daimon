"""A step's agent lookup heals only the default agent, named or not, never a renamed-away seeded
one, an Action step looks up the workflow's default agent, and a name a Daimon record holds
means the record, seeded first on an install with no Anthropic key."""

from __future__ import annotations

import uuid
from collections.abc import Awaitable, Callable
from types import SimpleNamespace

import httpx
import pytest
from daimon.adapters.scheduler.workflows import HeadlessLaneTurn, lane_turn
from daimon.core.anthropic_guard import ANTHROPIC_UNCONFIGURED_PLACEHOLDER
from daimon.core.defaults.metadata import MA_METADATA_KEY_MANAGED
from daimon.core.defaults.owned import owned_scope
from daimon.core.ma_resolver import new_resolver_cache
from daimon.core.scope import DeploymentDefault
from daimon.core.stores.selfhosted_resources import SelfHostedAgents, SelfHostedEnvironments
from daimon.core.workflows.code_step import CodeWorkerFailed
from daimon.core.workflows.spec import parse_spec
from daimon.testing.factories import make_tenant, make_tenant_config
from daimon.testing.ma_models import ma_agent, ma_environment
from daimon.testing.workflows import make_settings
from mux.contracts.extensions import ExtensionConfig
from mux.contracts.ids import ModelRef
from mux.contracts.resources import Agent, AgentSpec, Environment, EnvironmentSpec
from mux.testing.drivers.anthropic.ma import MARouter, build_fake_anthropic, list_response
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker


async def make_records(
    sm: async_sessionmaker[AsyncSession], tenant_id: uuid.UUID, agent: str, environment: str
) -> tuple[Agent, Environment]:
    scope = owned_scope(tenant_id, None)
    model = ModelRef(provider="selfhosted", id="m")
    made = await SelfHostedAgents(sm).create(scope, AgentSpec(name=agent, model=model), key="a")
    native = {"harness_url": "https://harness.example/", "auth_ref": "HARNESS_TOKEN"}
    config = ExtensionConfig(namespace="selfhosted.environment", version=1, value=native)
    spec = EnvironmentSpec(name=environment, execution="self_hosted", native_config=config)
    return made, await SelfHostedEnvironments(sm).create(scope, spec, key="e")


@pytest.mark.parametrize(("agent", "healed"), [("aria", False), (None, True), ("default", True)])
async def test_agent_id_when_agent_is_missing_then_applies_defaults_only_for_the_default_agent(
    agent: str | None, healed: bool, monkeypatch: pytest.MonkeyPatch
) -> None:
    applied: list[str] = []

    async def reconcile(*_a: object, **_kw: object) -> None:
        applied.append("reconcile")

    async def resolve_agent(
        *_a: object, apply_callable: Callable[[], Awaitable[object]], **_kw: object
    ) -> str:
        await apply_callable()  # a total miss in the resolver
        return "agent_1"

    monkeypatch.setattr(lane_turn, "reconcile_tenant_defaults", reconcile)
    monkeypatch.setattr(lane_turn, "resolve_agent", resolve_agent)
    turn = HeadlessLaneTurn(
        SimpleNamespace(),  # type: ignore[arg-type]
        SimpleNamespace(),  # type: ignore[arg-type]
        make_settings(),
        SimpleNamespace(agent_name="Default"),  # type: ignore[arg-type]
        {},  # type: ignore[arg-type]
    )

    await turn.agent_id(uuid.uuid4(), agent)

    assert bool(applied) is healed, f"agent {agent!r}: defaults applied={applied}"


async def test_an_action_step_runs_on_the_workflows_default_agent(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    spec = parse_spec(
        {
            "schema": "daimon.workflow/v1",
            "name": "act",
            "defaults": {"agent": "mailer"},
            "start": "act",
            "nodes": {"act": {"kind": "action", "tool": "mail/list_threads"}},
        }
    )
    looked_up: list[str | None] = []

    async def agent_id(_self: object, _tenant: uuid.UUID, agent: str | None) -> str:
        looked_up.append(agent)
        raise LookupError  # stop before the environment lookup

    monkeypatch.setattr(HeadlessLaneTurn, "agent_id", agent_id)
    turn = HeadlessLaneTurn(
        SimpleNamespace(),  # type: ignore[arg-type]
        SimpleNamespace(),  # type: ignore[arg-type]
        make_settings(),
        SimpleNamespace(agent_name="Default"),  # type: ignore[arg-type]
        {},  # type: ignore[arg-type]
    )
    work = SimpleNamespace(
        node=spec.nodes["act"], run=SimpleNamespace(tenant_id=uuid.uuid4()), spec=spec, place=None
    )

    with pytest.raises(LookupError):
        await turn.targets(work)  # type: ignore[arg-type]

    assert looked_up == ["mailer"], f"the Action's agent: {looked_up}"


async def test_a_step_finds_the_daimon_records_its_names_hold_without_managed_agents(
    db_session: AsyncSession,
) -> None:
    tenant = await make_tenant(db_session)
    await make_tenant_config(db_session, tenant=tenant, environment_name="box")
    await db_session.commit()
    sm = async_sessionmaker(bind=db_session.bind, expire_on_commit=False)
    agent, environment = await make_records(sm, tenant.id, "aria", "box")
    spec = parse_spec(
        {
            "schema": "daimon.workflow/v1",
            "name": "own",
            "start": "a",
            "nodes": {"a": {"kind": "agent", "agent": "aria", "instructions": "go"}},
        }
    )
    turn = HeadlessLaneTurn(
        SimpleNamespace(),  # type: ignore[arg-type] -- any Managed Agents call fails
        sm,
        make_settings(),
        DeploymentDefault(),
        new_resolver_cache(),
    )
    work = SimpleNamespace(
        node=spec.nodes["a"], run=SimpleNamespace(tenant_id=tenant.id), spec=spec, place=None
    )

    targets = await turn.targets(work)  # type: ignore[arg-type]

    assert targets == (agent.ref.id, environment.ref.id), "the step runs the team's own records"


async def test_a_step_before_any_chat_on_an_install_with_no_anthropic_key_seeds_its_records(
    db_session: AsyncSession, monkeypatch: pytest.MonkeyPatch
) -> None:
    tenant = await make_tenant(db_session)
    await db_session.commit()
    sm = async_sessionmaker(bind=db_session.bind, expire_on_commit=False)
    seeded: list[tuple[Agent, Environment]] = []

    async def reconcile(*_a: object, **_kw: object) -> None:
        if not seeded:  # the defaults apply makes the team's records, as on first use
            seeded.append(await make_records(sm, tenant.id, "default", "default"))

    def anthropic(request: httpx.Request) -> httpx.Response:
        raise AssertionError(f"no Anthropic call without a key: {request.url}")

    client = build_fake_anthropic(anthropic)
    client.api_key = ANTHROPIC_UNCONFIGURED_PLACEHOLDER
    monkeypatch.setattr(lane_turn, "reconcile_tenant_defaults", reconcile)
    spec = parse_spec(
        {
            "schema": "daimon.workflow/v1",
            "name": "first",
            "start": "a",
            "nodes": {"a": {"kind": "agent", "instructions": "go"}},
        }
    )
    turn = HeadlessLaneTurn(
        client,
        sm,
        make_settings(),
        DeploymentDefault(),
        new_resolver_cache(),
    )
    work = SimpleNamespace(
        node=spec.nodes["a"], run=SimpleNamespace(tenant_id=tenant.id), spec=spec, place=None
    )

    targets = await turn.targets(work)  # type: ignore[arg-type]

    agent, environment = seeded[0]
    assert targets == (agent.ref.id, environment.ref.id), "the step runs the seeded records"


@pytest.mark.parametrize("agents", [("agent_own", "agent_seeded"), ("agent_own",), ()])
async def test_a_code_step_runs_on_a_claude_agent_where_the_teams_default_is_a_daimon_record(
    db_session: AsyncSession, agents: tuple[str, ...]
) -> None:
    tenant = await make_tenant(db_session)
    await db_session.commit()
    sm = async_sessionmaker(bind=db_session.bind, expire_on_commit=False)
    await make_records(sm, tenant.id, "default", "default")
    router = MARouter()
    listed = [
        ma_agent(
            id=each,
            name=each,
            tenant_id=tenant.id,
            metadata={MA_METADATA_KEY_MANAGED: "true"} if each == "agent_seeded" else {},
        ).model_dump(mode="json")
        for each in agents
    ]
    environment = ma_environment(id="env_1", name="default", tenant_id=tenant.id)
    router.add("GET", r"/v1/agents", lambda _r, _m: list_response(listed))
    router.add(
        "GET",
        r"/v1/environments",
        lambda _r, _m: list_response([environment.model_dump(mode="json")]),
    )
    spec = parse_spec(
        {
            "schema": "daimon.workflow/v1",
            "name": "code",
            "start": "c",
            "nodes": {"c": {"kind": "code", "source": "print(1)"}},
        }
    )
    turn = HeadlessLaneTurn(
        build_fake_anthropic(router.dispatch),
        sm,
        make_settings(),
        DeploymentDefault(),
        new_resolver_cache(),
    )
    work = SimpleNamespace(
        node=spec.nodes["c"], run=SimpleNamespace(tenant_id=tenant.id), spec=spec, place=None
    )

    if not agents:
        with pytest.raises(CodeWorkerFailed, match="needs an agent on Claude"):
            await turn.targets(work)  # type: ignore[arg-type]
        return
    assert await turn.targets(work) == (agents[-1], "env_1")  # type: ignore[arg-type]
