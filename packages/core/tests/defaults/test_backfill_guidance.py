"""Boot backfill uses real MA SDK requests against the shared HTTP fake."""

from __future__ import annotations

import json
import uuid
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import httpx
import pytest
from daimon.core.agent_guidance import (
    CREDENTIAL_GUIDANCE_BLOCK,
    SAFETY_BLOCK,
    apply_credential_guidance,
)
from daimon.core.defaults.backfill_guidance import backfill_credential_guidance
from daimon.testing.ma_models import ma_agent
from mux.testing.drivers.anthropic.ma import (
    MARouter,
    build_fake_anthropic,
    json_body,
    list_response,
)
from mux.testing.drivers.anthropic.ma_transport import ScriptedReply, ScriptedTransport
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from structlog.testing import capture_logs

TENANT = uuid.UUID("11111111-1111-1111-1111-111111111111")
OLD = "<!-- daimon:credential-guidance v1 -->\nOld GitHub token advice\n<!-- /daimon:credential-guidance -->\n\nMy own instructions"


def _agent(id: str, system: str, **kwargs: Any) -> dict[str, Any]:
    return ma_agent(id=id, name=id, tenant_id=TENANT, system=system, **kwargs).model_dump(
        mode="json"
    )


async def test_backfill_updates_only_system_and_is_idempotent() -> None:
    agents = [
        _agent("old", OLD, metadata={"daimon_spec_hash": "old-hash"}),
        _agent("missing", "My own instructions"),
        _agent("isolated", OLD, metadata={"daimon_isolated": "true"}),
        _agent("seeded", OLD, metadata={"daimon_managed": "true"}),
        ma_agent(
            id="seeded_legacy",
            name="daimon",
            tenant_id=TENANT,
            system=OLD,
            metadata={"daimon_account": str(TENANT)},
        ).model_dump(mode="json"),
        _agent("archived", OLD, archived_at=datetime(2026, 1, 2, tzinfo=UTC)),
    ]
    writes: list[tuple[str, dict[str, Any]]] = []
    router = MARouter()

    def listing(_req: httpx.Request, _match: object) -> httpx.Response:
        return list_response([agent for agent in agents if agent["archived_at"] is None])

    def update(req: httpx.Request, match: Any) -> httpx.Response:
        body = json_body(req)
        agent_id = match.group(1)
        writes.append((agent_id, body))
        agent = next(a for a in agents if a["id"] == agent_id)
        assert body == {"version": agent["version"], "system": body["system"]}
        agent["system"] = body["system"]
        agent["version"] += 1
        return httpx.Response(200, json=agent)

    router.add("GET", r"/v1/agents", listing)
    router.add("POST", r"/v1/agents/([^/]+)", update)
    client = build_fake_anthropic(router.dispatch)
    await backfill_credential_guidance(
        client,
        tenant_id=TENANT,
        seeded_agent_ids={"seeded"},
        seeded_agent_names={"seeded", "daimon"},
        seeded_account_id=TENANT,
    )
    assert [id for id, _ in writes] == ["old", "missing", "isolated"]
    assert agents[0]["system"] == apply_credential_guidance(OLD)
    assert agents[1]["system"] == (
        f"{SAFETY_BLOCK}\n\nMy own instructions\n\n{CREDENTIAL_GUIDANCE_BLOCK}"
    )
    assert agents[0]["metadata"]["daimon_spec_hash"] == "old-hash"
    assert agents[2]["system"] == apply_credential_guidance(OLD, isolated=True), (
        "an isolated agent swaps the old guidance for the safety block alone"
    )
    assert "credential-guidance" not in agents[2]["system"], "no guidance for an isolated agent"
    assert all(agent["system"] == OLD for agent in agents[3:]), "seeded agents stay as written"

    await backfill_credential_guidance(
        client,
        tenant_id=TENANT,
        seeded_agent_ids={"seeded"},
        seeded_agent_names={"seeded", "daimon"},
        seeded_account_id=TENANT,
    )
    assert len(writes) == 3, "a second pass writes nothing"


async def test_backfill_continues_after_ma_failure() -> None:
    agents = [_agent("fails", OLD), _agent("works", OLD)]
    writes: list[str] = []
    router = MARouter()
    router.add("GET", r"/v1/agents", lambda _r, _m: list_response(agents))

    def update(req: httpx.Request, match: Any) -> httpx.Response:
        agent_id = match.group(1)
        writes.append(agent_id)
        if agent_id == "fails":
            return httpx.Response(
                409,
                json={
                    "type": "error",
                    "error": {
                        "type": "invalid_request_error",
                        "message": "Concurrent modification detected",
                    },
                },
            )
        agent = next(a for a in agents if a["id"] == agent_id)
        agent["system"] = json_body(req)["system"]
        return httpx.Response(200, json=agent)

    router.add("POST", r"/v1/agents/([^/]+)", update)
    await backfill_credential_guidance(
        build_fake_anthropic(router.dispatch),
        tenant_id=TENANT,
        seeded_agent_ids=set(),
        seeded_agent_names=set(),
        seeded_account_id=None,
    )
    assert writes[-1] == "works"
    assert all(agent_id == "fails" for agent_id in writes[:-1])
    assert agents[1]["system"] == apply_credential_guidance(OLD)


@pytest.mark.parametrize("status,partial", [(200, False), (409, False), (500, False), (200, True)])
async def test_backfill_port_preserves_actual_sdk_requests_and_conflict_attempts(
    status: int, partial: bool, tmp_path: Path
) -> None:
    owned = _agent("owned", OLD)
    foreign = ma_agent(id="foreign", name="foreign", tenant_id=uuid.uuid4(), system=OLD).model_dump(
        mode="json"
    )
    system = apply_credential_guidance(OLD)
    expected = {"version": owned["version"], "system": system}
    reply = (
        httpx.Response(
            200,
            json=(
                {"id": None, "metadata": None}
                if partial
                else {**owned, "system": system, "version": owned["version"] + 1}
            ),
        )
        if status == 200
        else httpx.Response(
            status,
            json={
                "type": "error",
                "error": {
                    "type": "invalid_request_error",
                    "message": "Concurrent modification detected",
                },
            },
        )
    )
    baseline = ScriptedTransport()
    migrated = ScriptedTransport()
    for trace in (baseline, migrated):
        trace.queue(
            ScriptedReply("GET", "/v1/agents", list_response([foreign, owned])),
            ScriptedReply(
                "POST", "/v1/agents/owned", reply, request_json=expected, check_json=True
            ),
        )
    async with baseline.client() as client:
        # Main #718's native request sequence, including its tenant-filtered read.
        agents = [
            agent
            async for agent in client.beta.agents.list(include_archived=False, limit=100)
            if agent.metadata.get("daimon_tenant") == str(TENANT)
        ]
        assert len(agents) == 1
        try:
            await client.beta.agents.update(agents[0].id, version=agents[0].version, system=system)
        except Exception:
            if status == 200:
                raise
    with capture_logs() as logs:
        async with migrated.client() as client:
            await backfill_credential_guidance(
                client,
                tenant_id=TENANT,
                seeded_agent_ids=set(),
                seeded_agent_names=set(),
                seeded_account_id=None,
            )
    summaries = [row for row in logs if row["event"] == "agents.guidance_backfill_done"]
    assert len(summaries) == 1
    assert summaries[0]["updated"] == (1 if status == 200 else 0)
    assert summaries[0]["failed"] == (0 if status == 200 else 1)
    baseline.assert_consumed()
    migrated.assert_consumed()
    assert migrated.requests == baseline.requests
    assert len(migrated.requests) == 2
    assert migrated.requests[-1].body == baseline.requests[-1].body
    assert migrated.requests[-1].json() == expected
    (tmp_path / f"guidance-port-{status}-{partial}-bytes.json").write_text(
        json.dumps(
            {
                "status": status,
                "partial_reply": partial,
                "byte_identical": True,
                "requests": [
                    {
                        "method": r.method,
                        "path": r.path,
                        "query": r.query,
                        "body_hex": r.body.hex(),
                        "protocol_headers": r.protocol_headers,
                    }
                    for r in migrated.requests
                ],
            },
            indent=2,
        )
        + "\n"
    )


@pytest.mark.parametrize("violation", ["foreign-scope", "unbound-resource"])
async def test_guidance_update_refuses_unbound_resource_before_io(violation: str) -> None:
    from daimon.core.mux_backend import resource_scope
    from mux.contracts.ids import Revision
    from mux.contracts.resources import AgentPatch
    from mux.drivers.anthropic.resources._authorization import ResourceAuthorization
    from mux.drivers.anthropic.resources.agents import update_agent_ignored
    from mux.errors import ScopeViolation

    admitted = resource_scope(tenant_id=str(TENANT))
    requested = (
        resource_scope(tenant_id=str(uuid.uuid4())) if violation == "foreign-scope" else admitted
    )
    authorization = ResourceAuthorization(
        admitted, frozenset({("agent", "other" if violation == "unbound-resource" else "owned")})
    )
    trace = ScriptedTransport()
    async with trace.client() as client:
        with pytest.raises(ScopeViolation):
            await update_agent_ignored(
                client,
                requested,
                "owned",
                AgentPatch(system="guidance"),
                expected=Revision(local=1, native="1"),
                authorization=authorization,
            )
    trace.assert_consumed()
    assert not trace.requests


async def test_boot_refresh_upgrades_only_the_legacy_memory_prompt() -> None:
    expected = f"{SAFETY_BLOCK}\n\nMy own instructions\n\n{CREDENTIAL_GUIDANCE_BLOCK}"
    legacy = expected.replace(
        "Your keys and mounted files (/mnt/session/uploads)",
        "Your memory store\n(/mnt/memory) and your keys and mounted files (/mnt/session/uploads)",
    )
    agents = [
        _agent("legacy", legacy, version=7),
        _agent("current", expected, version=7),
    ]
    router = MARouter()
    router.add("GET", r"/v1/agents", lambda _req, _match: list_response(agents))
    writes: list[str] = []

    def update(req: httpx.Request, match: Any) -> httpx.Response:
        agent_id = match.group(1)
        agent = next(agent for agent in agents if agent["id"] == agent_id)
        body = json_body(req)
        assert body["version"] == 7
        writes.append(agent_id)
        agent.update(system=body["system"], version=8)
        return httpx.Response(200, json=agent)

    router.add("POST", r"/v1/agents/([^/]+)", update)
    await backfill_credential_guidance(
        build_fake_anthropic(router.dispatch),
        tenant_id=TENANT,
        seeded_agent_ids=set(),
        seeded_agent_names=set(),
        seeded_account_id=None,
    )
    assert writes == ["legacy"]
    assert [(agent["version"], agent["system"]) for agent in agents] == [
        (8, expected),
        (7, expected),
    ]


async def test_seeded_reconcile_updates_only_the_legacy_prompt_and_reuses_the_current_session(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    from anthropic.types.beta import BetaManagedAgentsAgent
    from daimon.core.defaults.reconcile_agents import reconcile_agent
    from daimon.core.defaults.report import Action
    from daimon.core.specs import AgentSpec
    from daimon.core.turn.prepare import PreparedTurn
    from daimon.testing.factories import make_account, make_tenant

    from ..test_session_preparation import (
        _admission,  # pyright: ignore[reportPrivateUsage]
        _deps,  # pyright: ignore[reportPrivateUsage]
        _prepare,  # pyright: ignore[reportPrivateUsage]
        _register,  # pyright: ignore[reportPrivateUsage]
        _Transport,  # pyright: ignore[reportPrivateUsage]
    )

    tenant = await make_tenant(db_session)
    legacy_tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    await db_session.commit()
    body = "Keep my instructions."
    current = f"{SAFETY_BLOCK}\n\n{body}\n\n{CREDENTIAL_GUIDANCE_BLOCK}"
    legacy = current.replace(
        "Your keys and mounted files",
        "Your memory store\n(/mnt/memory) and your keys and mounted files",
    )
    transport = _Transport()
    deps = _deps(db_session_factory, transport)
    tools: list[Any] = [
        {
            "type": "agent_toolset_20260401",
            "configs": [],
            "default_config": {"enabled": True, "permission_policy": {"type": "always_allow"}},
        }
    ]
    agents = [
        ma_agent(
            id=f"ag_{name}",
            name="default",
            tenant_id=workspace,
            model="claude-sonnet-4-6",
            system=system,
            version=7,
            tools=tools,
            metadata={"daimon_managed": "true", "daimon_spec_hash": fingerprint},
        )
        # Stored spec fingerprints from the previous release, with memory off and on.
        for name, workspace, system, fingerprint in (
            ("current", tenant.id, current, "656ceaa010d55bc9"),
            ("legacy", legacy_tenant.id, legacy, "c771dea3502fcd92"),
        )
    ]
    for agent in agents:
        _register(transport.state, agent)
    first = await _prepare(
        deps, _admission(account=account, agent=agents[0]), tenant=tenant, account=account
    )
    assert isinstance(first, PreparedTurn)

    for workspace, action in (
        (tenant.id, Action.SKIPPED),
        (legacy_tenant.id, Action.UPDATED),
        (legacy_tenant.id, Action.SKIPPED),
    ):
        outcome = await reconcile_agent(
            deps.anthropic,
            AgentSpec(name="default", model="claude-sonnet-4-6", system=body, tools=tools),
            tenant_id=workspace,
            dry_run=False,
            managed=True,
            settings=None,
            sessions=db_session_factory,
        )
        assert outcome.action is action

    assert transport.paths("POST", "/v1/agents/") == ["/v1/agents/ag_legacy"]
    preserved, refreshed = [
        BetaManagedAgentsAgent.model_validate(transport.state.ma.agents[agent.id])
        for agent in agents
    ]
    assert (preserved.version, refreshed.version) == (7, 8)
    assert preserved.system == refreshed.system == current
    next_turn = await _prepare(
        deps, _admission(account=account, agent=preserved), tenant=tenant, account=account
    )
    assert isinstance(next_turn, PreparedTurn)
    assert next_turn.reused is True
    assert next_turn.ma_session_id == first.ma_session_id
    assert transport.creates == 1
