"""Approval retirement through the agent lifecycle entrances."""

from dataclasses import replace

import httpx
import pytest
from daimon.core import agent_lifecycle
from daimon.core.access_policy import AgentRule, TenantAccessPolicy
from daimon.core.agent_editing import AgentActor, AgentEditDeps, discard_created
from daimon.core.agent_rename import rename_user_agent
from daimon.core.authz import Subject
from daimon.core.channel_copies import archive_channel_copy
from daimon.core.defaults.metadata import MA_METADATA_KEY_CHANNEL_COPY, MA_METADATA_KEY_MANAGED
from daimon.core.defaults.reconcile_agents import reconcile_agent
from daimon.core.defaults.sweep import sweep_removed_agents
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.scope import ChannelScopeRef, DeploymentDefault
from daimon.core.specs import AgentSpec
from daimon.core.stores import access_policy
from daimon.core.stores import write_proofs as proofs
from daimon.core.stores.scoped_config_read import get_scope
from daimon.core.stores.scoped_config_write import set_fields
from daimon.core.stores.selfhosted_resources import SelfHostedAgents
from daimon.testing.ma_models import ma_agent
from mux.contracts.ids import Scope
from mux.contracts.resources import AgentSpec as OwnedAgentSpec
from mux.contracts.resources import ModelRef
from mux.profiles.selfhosted import LOOP
from mux.testing.drivers.anthropic.ma import MARouter, build_fake_anthropic, list_response

from .write_proof_support import Case, settlement
from .write_proof_support import case as case


@pytest.mark.parametrize(
    "route", ["defaults", "duplicate", "seeded_rename", "channel_copy", "discard"]
)
async def test_archive_retires_unused_approvals_by_agent_id(case: Case, route: str) -> None:
    agent_id = "ag_retire"
    name = "target"
    case = replace(
        case,
        subject=replace(
            case.subject,
            agent_id=derive_agent_uuid(
                tenant_id=case.tenant,
                ma_agent_id=agent_id,
            ),
        ),
    )
    pending = await case.issue_row("pending")
    await case.answered("dispatch")
    claimed = await case.claimed()
    approved = await case.answered("approved", created=4)
    other = case.another_run()
    other = replace(
        other,
        subject=replace(
            other.subject,
            agent_id=derive_agent_uuid(
                tenant_id=case.tenant,
                ma_agent_id="ag_keep",
            ),
        ),
    )
    replacement = await other.answered()

    metadata = (
        {MA_METADATA_KEY_CHANNEL_COPY: "room"}
        if route == "channel_copy"
        else {MA_METADATA_KEY_MANAGED: "true"}
    )
    retiring = ma_agent(
        id=agent_id,
        name=name,
        tenant_id=case.tenant,
        metadata=metadata,
        created_at="2026-01-01T00:00:00Z",
    ).model_dump(mode="json")
    keep = ma_agent(
        id="ag_keep",
        name=name if route == "duplicate" else "keep",
        tenant_id=case.tenant,
        created_at="2026-01-02T00:00:00Z",
    ).model_dump(mode="json")
    router = MARouter()
    router.add(
        "GET",
        r"/v1/agents",
        lambda _r, _m: list_response([retiring, keep] if route != "channel_copy" else [retiring]),
    )
    archive_ids: list[str] = []

    def archive(_request: httpx.Request, _match: object) -> httpx.Response:
        archive_ids.append(agent_id)
        return httpx.Response(200, json=retiring)

    router.add("POST", r"/v1/agents/ag_retire/archive", archive)
    for agent in (retiring, keep):
        router.add(
            "GET",
            rf"/v1/agents/{agent['id']}$",
            lambda _r, _m, agent=agent: httpx.Response(200, json=agent),
        )
        router.add(
            "POST",
            rf"/v1/agents/{agent['id']}$",
            lambda _r, _m, agent=agent: httpx.Response(200, json=agent | {"version": 2}),
        )
    if route in {"duplicate", "seeded_rename"}:
        rule_key = "keep" if route == "seeded_rename" else name
        async with case.factory.begin() as session:
            await access_policy.set_access_policy(
                session,
                tenant_id=case.tenant,
                policy=TenantAccessPolicy(agent_rules={rule_key: AgentRule(runs_in=("room",))}),
            )

    async with build_fake_anthropic(router.dispatch) as client:
        match route:
            case "defaults":
                await sweep_removed_agents(
                    client,
                    present_names={"keep"},
                    tenant_id=case.tenant,
                    dry_run=False,
                    sessions=case.factory,
                )
            case "duplicate":
                await reconcile_agent(
                    client,
                    AgentSpec(name=name, model="claude-sonnet-4-6"),
                    tenant_id=case.tenant,
                    dry_run=False,
                    door_names=frozenset(),
                    sessions=case.factory,
                )
            case "seeded_rename":
                await rename_user_agent(
                    client,
                    case.factory,
                    tenant_id=case.tenant,
                    old="keep",
                    new=name,
                    replace_seeded=True,
                )
            case "discard":
                assert await discard_created(
                    AgentEditDeps(client, case.factory, None, frozenset()),
                    AgentActor(case.tenant, case.subject.account_id, Subject(is_admin=True), "web"),
                    agent_id,
                )
            case "channel_copy":
                await archive_channel_copy(
                    client,
                    case.factory,
                    tenant_id=case.tenant,
                    name=name,
                    closing_channel_id="room",
                    subject=Subject(is_admin=True),
                    default=DeploymentDefault(),
                )

    if route in {"duplicate", "seeded_rename"}:
        async with case.factory() as session:
            policy = await access_policy.load_access_policy(session, tenant_id=case.tenant)
        assert policy.agent_rules == {name: AgentRule(runs_in=("room",))}

    assert archive_ids == [agent_id]
    states = await case.rows()
    assert states[claimed.id] == claimed
    assert (await other.rows())[replacement.id] == replacement
    assert (states[pending.id].status, states[approved.id].status) == ("retired", "retired")
    assert states[pending.id].finished_at is not None
    assert states[approved.id].answered_at == approved.answered_at
    finished = await case.commit(settlement(claimed, proofs.Success("result")), seconds=7)
    assert finished.outcome == proofs.Outcome.SETTLED
    assert finished.row is not None and finished.row.status == "done"


async def test_archive_surfaces_exhausted_policy_fences_and_clears_references(
    case: Case,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    agent = ma_agent(id="ag_retire", name="target", tenant_id=case.tenant)
    case = replace(
        case,
        subject=replace(
            case.subject,
            agent_id=derive_agent_uuid(
                tenant_id=case.tenant,
                ma_agent_id=agent.id,
            ),
        ),
    )
    approved = await case.answered()
    scope = ChannelScopeRef(tenant_id=case.tenant, channel_id="room")
    async with case.factory.begin() as session:
        await set_fields(session, scope=scope, tenant_id=case.tenant, agent_name="target")

    failure = None
    async with case.factory.begin() as holder:
        await access_policy.lock_policy_writes_exclusive(holder, tenant_id=case.tenant)
        monkeypatch.setattr(access_policy, "POLICY_WRITE_TIMEOUT_S", 0.02)
        try:
            await agent_lifecycle.forget_archived_agent(
                case.factory,
                tenant_id=case.tenant,
                name="target",
                agent=agent,
            )
        except access_policy.PolicyBusyError as error:
            failure = error
    async with case.factory() as session:
        assert await get_scope(session, scope=scope) is None
    # If retirement failed, the caller must learn that a later arrival can still consume.
    assert (await case.claimed()).id == approved.id
    assert isinstance(failure, access_policy.PolicyBusyError)


async def test_owned_agent_delete_retires_unused_approvals(case: Case) -> None:
    agents = SelfHostedAgents(case.factory)
    scope = Scope(
        tenant_id=str(case.tenant),
        account_id=str(case.subject.account_id),
        principal_id="requester",
        authorization_id="test",
    )
    agent = await agents.create(
        scope,
        OwnedAgentSpec(name="owned", model=ModelRef(provider=LOOP.provider, id="gpt-6-luna")),
        key="create",
    )
    case = replace(
        case,
        subject=replace(
            case.subject,
            agent_id=derive_agent_uuid(
                tenant_id=case.tenant,
                ma_agent_id=agent.ref.id,
            ),
        ),
    )
    pending = await case.issue_row("pending")
    await case.answered("dispatch")
    claimed = await case.claimed()
    approved = await case.answered("approved", created=4)

    deleted = await agents.delete(scope, agent.ref, key="delete")

    assert deleted.deleted == (agent.ref,)
    assert await agents.delete(scope, agent.ref, key="delete") == deleted
    states = await case.rows()
    assert states[claimed.id] == claimed
    assert (states[pending.id].status, states[approved.id].status) == ("retired", "retired")
