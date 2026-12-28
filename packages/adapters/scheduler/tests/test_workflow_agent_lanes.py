"""Agent steps run through the loops and the scheduler's lane turn, with fake MA sessions."""

from __future__ import annotations

import json
import re
import uuid
from collections.abc import Awaitable, Callable
from datetime import datetime, timedelta
from decimal import Decimal
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock

import httpx
import jwt as pyjwt
import pytest
from anthropic.types.beta.sessions.beta_managed_agents_span_model_request_end_event import (
    BetaManagedAgentsSpanModelRequestEndEvent,
)
from cryptography.fernet import Fernet
from daimon.adapters.scheduler.workflows import (
    HeadlessLaneTurn,
    WorkflowEngine,
    lane_turn,
    run_once,
)
from daimon.core.config import CryptoSettings, McpSettings
from daimon.core.headless_runner import StepTurn, run_turn
from daimon.core.ma_resolver import new_resolver_cache
from daimon.core.stores import accounts, spend_allowances, tenants
from daimon.core.turn_origin import current_origin_id
from daimon.core.workflows import step_tools
from daimon.core.workflows.agent_step import AgentStepExecutor
from daimon.testing.factories import make_account, make_platform_principal
from daimon.testing.ma_models import ma_agent, ma_environment
from daimon.testing.mcp_sign_ins import SIGN_IN_URL, SignInVaults
from daimon.testing.workflows import NOW, World, make_world
from mux.testing.drivers.anthropic.ma import MARouter, build_fake_anthropic, sse_response
from mux.testing.drivers.anthropic.ma_models import ma_model_usage, ma_session
from pydantic import HttpUrl, SecretStr
from sqlalchemy.ext.asyncio import AsyncSession

Act = Callable[[AsyncSession, step_tools.Grant, datetime], Awaitable[str]]


def complete(**output: Any) -> Act:
    return lambda s, g, now: step_tools.complete(
        s, g, output=output or None, summary="done", route=None, reason=None, now=now
    )


def early(s: AsyncSession, g: step_tools.Grant, now: datetime) -> Awaitable[str]:
    return step_tools.finish_early(s, g, summary="nothing new", now=now)


async def run_lanes(
    world: World, monkeypatch: pytest.MonkeyPatch, acts: list[Act], tokens: int = 1000
) -> tuple[uuid.UUID, list[str | None]]:
    """Run to the end; each fake session bills one model call, then does its step's act."""
    ticks = iter(range(1000))

    def clock() -> datetime:
        return NOW + timedelta(seconds=next(ticks))

    sessions: list[str | None] = []

    async def fake_run_turn(*, step: StepTurn, session_id: str | None, **kw: Any) -> str:
        assert kw["account_id"] == world.owner, "the turn runs as the run-as person"
        assert kw["tool_safety"].unattended_writes == (), "writes default to refuse"
        sessions.append(session_id)
        sid = session_id or f"ses_{len(sessions)}"
        await step.on_session(sid)
        record = kw["usage_record_factory"](sid, "claude-opus-4-7")
        await record(
            event=BetaManagedAgentsSpanModelRequestEndEvent(
                id=f"evt_{len(sessions)}",
                is_error=False,
                model_request_start_id="start",
                model_usage=ma_model_usage(input_tokens=tokens, output_tokens=100),
                processed_at=clock(),
                type="span.model_request_end",
            )
        )
        found = re.search(r'step="([0-9a-f-]{36})"', kw["trigger_message"])
        assert found, "the brief names the step"
        async with world.sm.begin() as s:
            g = await step_tools.grant(
                s,
                attempt_id=uuid.UUID(found.group(1)),
                account_id=world.owner,
                tenant_id=world.tenant_id,
                lock=True,
            )
            await acts.pop(0)(s, g, clock())
        return "ok"

    async def resolved(*_a: Any, **_kw: Any) -> Any:
        return SimpleNamespace(environment_name=None)

    monkeypatch.setattr(lane_turn, "run_turn", fake_run_turn)
    monkeypatch.setattr(lane_turn, "resolve_agent", AsyncMock(return_value="agent_1"))
    monkeypatch.setattr(lane_turn, "resolve_environment", AsyncMock(return_value="env_1"))
    monkeypatch.setattr(lane_turn, "resolve", resolved)
    listing = SimpleNamespace(list_outputs=AsyncMock(return_value=[]), skipped_output_entries=())
    monkeypatch.setattr(lane_turn, "AnthropicOutputRuntime", lambda *_a, **_kw: listing)
    turn = HeadlessLaneTurn(
        SimpleNamespace(),  # type: ignore[arg-type]
        world.sm,
        world.settings,
        SimpleNamespace(agent_name=None),  # type: ignore[arg-type]
        new_resolver_cache(),
    )
    executor = AgentStepExecutor(world.sm, world.settings, turn, clock=clock)
    engine = WorkflowEngine(world.sm, world.settings, {"agent": executor}, owner="w1", clock=clock)
    run = await world.run()
    for _ in range(10):
        await run_once(engine)
        if (await world.get(run.id)).status != "running":
            break
    return run.id, sessions


async def _linked(db_session: AsyncSession, world: World) -> None:
    """The run-as person linked here: a step runs only as someone it can check."""
    tenant = await tenants.get_tenant(db_session, world.tenant_id)
    owner = await accounts.get_account(db_session, world.owner)
    assert tenant is not None and owner is not None
    await make_platform_principal(
        db_session, platform=tenant.platform, external_id="U1", tenant=tenant, account=owner
    )


async def test_agent_then_finish_runs_metered_through_the_loops(
    db_session: AsyncSession, monkeypatch: pytest.MonkeyPatch
) -> None:
    world = await make_world(
        db_session,
        {
            "a": {
                "kind": "agent",
                "instructions": "Say hi",
                "output": {"greeting": {"type": "string"}},
                "next": "f",
            },
            "f": {"kind": "finish", "output": "${{ steps.a.output }}"},
        },
        "a",
    )
    await _linked(db_session, world)
    run_id, _ = await run_lanes(world, monkeypatch, [complete(greeting="hi")])
    done, step = await world.get(run_id), (await world.steps(run_id))["a"]
    assert (done.status, step.output) == ("succeeded", {"greeting": "hi"}), f"{done}"
    assert step.cost_usd == done.cost_usd > 0, "the session's cost is on step and run"
    await world.verified(run_id)


DIGEST: dict[str, Any] = {
    "collect": {
        "kind": "agent",
        "instructions": "List the risky deals",
        "output": {"risky": {"type": "integer"}},
        "can_finish_early": True,
        "next": "check",
    },
    "check": {
        "kind": "branch",
        "cases": [{"when": "${{ steps.collect.output.risky > 0 }}", "to": "write"}],
        "else": "quiet",
    },
    "write": {
        "kind": "agent",
        "instructions": "Write the digest",
        "output": {"digest": {"type": "string"}},
        "next": "done",
    },
    "done": {"kind": "finish", "output": "${{ steps.write.output }}"},
    "quiet": {"kind": "finish"},
}


@pytest.mark.parametrize(
    ("acts", "outcome", "sessions"),
    [
        ([complete(risky=1), complete(digest="Acme")], "completed", [None, "ses_1"]),
        ([complete(risky=0)], "nothing_to_do", [None]),
        ([early], "nothing_to_do", [None]),
    ],
    ids=["digest", "quiet", "early"],
)
async def test_the_digest_continues_its_lane_or_ends_with_nothing_to_do(
    db_session: AsyncSession,
    monkeypatch: pytest.MonkeyPatch,
    acts: list[Act],
    outcome: str,
    sessions: list[str | None],
) -> None:
    world = await make_world(db_session, DIGEST, "collect")
    await _linked(db_session, world)
    run_id, seen = await run_lanes(world, monkeypatch, list(acts))
    done, steps = await world.get(run_id), await world.steps(run_id)
    assert (done.status, done.outcome, seen) == ("succeeded", outcome, sessions), f"{done}"
    agent_costs = [s.cost_usd for s in steps.values() if s.lane and s.status == "succeeded"]
    assert all(c > 0 for c in agent_costs) and done.cost_usd == sum(agent_costs), f"{steps}"
    await world.verified(run_id)


async def test_step_spend_counts_against_the_run_as_persons_allowance_and_gates_them(
    db_session: AsyncSession, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Step usage is the run-as person's, as for any turn of theirs: their allowance counts
    it, and once it is used up their next step waits blocked on it."""
    world = await make_world(db_session, DIGEST, "collect")
    await _linked(db_session, world)
    await spend_allowances.create_allowance(
        db_session,
        tenant_id=world.tenant_id,
        subject_kind="person",
        subject_id="U1",
        agent_id=None,
        amount_usd=Decimal("0.01"),
        window="total",
        starts_at=NOW - timedelta(days=1),
    )
    await db_session.commit()
    run_id, seen = await run_lanes(
        world, monkeypatch, [complete(risky=1), complete(digest="x")], 10_000
    )
    used = await spend_allowances.used_since(
        db_session,
        tenant_id=world.tenant_id,
        platform_user_ids={"U1"},
        agent_id=None,
        since=NOW - timedelta(days=1),
        markup=world.settings.billing.markup,
    )
    done, steps = await world.get(run_id), await world.steps(run_id)
    assert used == done.cost_usd > 0, "the first step's spend counts against their allowance"
    assert (seen, steps["write"].waiting_reason) == ([None], "blocked"), "the next step waits"


async def test_a_steps_session_signs_in_as_the_person_the_run_runs_as(
    db_session: AsyncSession, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The real lane turn opens the step's session for the run-as person, not the workflow's
    owner: its Daimon credential names them, its sign-ins vault is theirs, and the step tools
    accept that credential's person (`complete_step` acts as its caller)."""
    url = "https://mcp.example.com/mcp"
    world = await make_world(
        db_session,
        {
            "a": {"kind": "agent", "instructions": "Say hi", "output": {"hi": {"type": "string"}},
                  "next": "f"},
            "f": {"kind": "finish"},
        },
        "a",
    )  # fmt: skip
    tenant = await tenants.get_tenant(db_session, world.tenant_id)
    assert tenant is not None
    person = await make_account(db_session, tenant=tenant)
    await make_platform_principal(
        db_session, platform=tenant.platform, external_id="U2", tenant=tenant, account=person
    )
    await db_session.commit()
    vaults: dict[str, str] = {}
    credentials: list[tuple[str, dict[str, Any]]] = []
    agent = ma_agent(
        id="agent_1", name="default", model="claude-opus-4-7", created_at=NOW,
        mcp_servers=[{"type": "url", "name": "daimon-mcp", "url": url}],
        tools=[{"type": "mcp_toolset", "mcp_server_name": "daimon-mcp", "configs": [],
                "default_config": {"enabled": True, "permission_policy": {"type": "always_ask"}}}],
    )  # fmt: skip
    session = ma_session(id="ses_1", agent=agent, environment_id="env_1").model_dump(mode="json")

    def vault(request: httpx.Request, _m: Any) -> httpx.Response:
        name = json.loads(request.content)["display_name"]
        vaults[vault_id := f"vlt_{len(vaults)}"] = name
        return httpx.Response(200, json={"id": vault_id, "type": "vault", "display_name": name,
                                         "metadata": None, "archived_at": None,
                                         "created_at": NOW.isoformat()})  # fmt: skip

    def credential(request: httpx.Request, match: Any) -> httpx.Response:
        body = json.loads(request.content)
        credentials.append((match.group(1), body))
        return httpx.Response(200, json={"id": "vcrd_1", "type": "vault_credential",
                                         "vault_id": match.group(1), "metadata": {},
                                         "created_at": NOW.isoformat(),
                                         "updated_at": NOW.isoformat(), "auth": {
                                             "type": "static_bearer",
                                             "mcp_server_url": body["auth"]["mcp_server_url"]}})  # fmt: skip

    router = MARouter()
    router.add_agent(agent)
    router.add_environment(ma_environment(id="env_1", name="env", created_at=NOW.isoformat()))
    empty = httpx.Response(200, json={"data": [], "has_more": False})
    router.add("GET", r"/v1/vaults", lambda _r, _m: empty)
    router.add("POST", r"/v1/vaults$", vault)
    router.add("GET", r"/v1/vaults/[^/]+/credentials", lambda _r, _m: empty)
    router.add("POST", r"/v1/vaults/([^/]+)/credentials", credential)
    router.add("POST", r"/v1/sessions$", lambda _r, _m: httpx.Response(200, json=session))
    router.add("GET", r"/v1/sessions/[^/]+$", lambda _r, _m: httpx.Response(200, json=session))
    router.add("POST", r"/v1/sessions/[^/]+$", lambda _r, _m: httpx.Response(200, json=session))
    router.add("GET", r"/v1/sessions/[^/]+/events/stream", lambda _r, _m: sse_response([
        {"id": "evt_1", "type": "agent.message", "processed_at": NOW.isoformat(),
         "content": [{"type": "text", "text": "ok"}]},
        {"id": "evt_2", "type": "session.status_idle", "processed_at": NOW.isoformat(),
         "stop_reason": {"type": "end_turn"}},
    ]))  # fmt: skip

    def send(_request: httpx.Request, _match: re.Match[str]) -> httpx.Response:
        assert current_origin_id.get() is None, "the managed workflow lane has no platform origin"
        return httpx.Response(200, json={})

    router.add("POST", r"/v1/sessions/[^/]+/events", send)

    secret = "x" * 32

    async def turn_then_complete(**kw: Any) -> str:
        """The real turn; then the session completes its step with its own credential."""
        text = await run_turn(**kw)
        own = [b for _v, b in credentials if b["auth"]["mcp_server_url"].startswith(url + "?")]
        assert len(own) == 1, f"one session credential for daimon-mcp: {credentials}"
        claims = pyjwt.decode(own[0]["auth"]["token"], secret, algorithms=["HS256"],
                              options={"verify_exp": False})  # fmt: skip
        assert claims["sub"] == str(person.id) != str(world.owner), "it names the run-as person"
        assert claims["workflow_run_id"] == str(run.id), "and the run it serves"
        found = re.search(r'step="([0-9a-f-]{36})"', kw["trigger_message"])
        assert found, "the brief names the step"
        async with world.sm.begin() as s:
            g = await step_tools.grant(
                s, attempt_id=uuid.UUID(found.group(1)), account_id=uuid.UUID(claims["sub"]),
                tenant_id=world.tenant_id, lock=True,
            )  # fmt: skip
            await complete(hi="hi")(s, g, clock())
        return text

    monkeypatch.setattr(lane_turn, "run_turn", turn_then_complete)
    monkeypatch.setattr(lane_turn, "resolve_agent", AsyncMock(return_value="agent_1"))
    monkeypatch.setattr(lane_turn, "resolve_environment", AsyncMock(return_value="env_1"))
    monkeypatch.setattr(
        lane_turn, "resolve", AsyncMock(return_value=SimpleNamespace(environment_name=None))
    )
    settings = world.settings.model_copy(
        update={"mcp": McpSettings(jwt_secret=SecretStr(secret), public_url=HttpUrl(url))}
    )
    turn = HeadlessLaneTurn(
        build_fake_anthropic(router.dispatch),
        world.sm,
        settings,
        SimpleNamespace(agent_name=None),  # type: ignore[arg-type]
        new_resolver_cache(),
    )
    ticks = iter(range(1000))

    def clock() -> datetime:
        return NOW + timedelta(seconds=next(ticks))

    executor = AgentStepExecutor(world.sm, settings, turn, clock=clock)
    engine = WorkflowEngine(world.sm, settings, {"agent": executor}, owner="w1", clock=clock)
    await world.made_by(person.id)
    run = await world.run()
    for _ in range(5):
        await run_once(engine)
    done, step = await world.get(run.id), (await world.steps(run.id))["a"]
    assert (done.status, step.output) == ("succeeded", {"hi": "hi"}), f"{done} {step}"
    signins = [n for v, n in vaults.items() if any(cv == v for cv, _ in credentials)]
    assert any(str(person.id) in n for n in signins), f"their sign-ins vault: {vaults}"
    assert not any(str(world.owner) in n for n in vaults.values()), "never the owner's"


@pytest.mark.parametrize(
    ("refusal", "status"), [(429, "succeeded"), (503, "succeeded"), (None, "succeeded"),
                            (403, "failed")],
    ids=["busy", "down", "timeout", "refused for good"],
)  # fmt: skip
async def test_a_continued_step_retries_a_brief_vault_failure_and_stops_at_a_refusal(
    db_session: AsyncSession, monkeypatch: pytest.MonkeyPatch, refusal: int | None, status: str
) -> None:
    """The vault is brought up to date before the step's message, so a blip there costs one
    attempt and no message. A refusal ends the step: a removed token could still be in it."""
    world = await make_world(
        db_session,
        {
            "a": {"kind": "agent", "instructions": "First", "output": {"n": {"type": "string"}},
                  "next": "b"},
            "b": {"kind": "agent", "instructions": "Second", "output": {"n": {"type": "string"}},
                  "next": "f"},
            "f": {"kind": "finish"},
        },
        "a",
    )  # fmt: skip
    await _linked(db_session, world)
    await db_session.commit()
    agent = ma_agent(
        id="agent_1", name="default", created_at=NOW,
        mcp_servers=[{"type": "url", "name": "docs", "url": SIGN_IN_URL}],
    )  # fmt: skip
    vaults, sent, opened = SignInVaults(), list[str](), list[str]()
    vaults.refusal, router = refusal, vaults.router
    router.add_agent(agent)
    router.add_environment(ma_environment(id="env_1", name="env", created_at=NOW.isoformat()))

    def session(request: httpx.Request, _m: re.Match[str]) -> httpx.Response:
        if request.url.path == "/v1/sessions":
            opened.append(f"ses_{len(opened) + 1}")
        found = ma_session(
            id=opened[-1], agent=agent, environment_id="env_1", vault_ids=list(vaults.vaults)
        )
        return httpx.Response(200, json=found.model_dump(mode="json"))

    def send(request: httpx.Request, _m: re.Match[str]) -> httpx.Response:
        sent.append(request.content.decode())
        return httpx.Response(200, json={})

    router.add("POST", r"/v1/sessions", session)
    router.add("GET", r"/v1/sessions/[^/]+", session)
    router.add("POST", r"/v1/sessions/[^/]+", session)
    router.add("POST", r"/v1/sessions/[^/]+/events", send)
    router.add("GET", r"/v1/sessions/[^/]+/events/stream", lambda _r, _m: sse_response([
        {"id": "evt_1", "type": "session.status_idle", "processed_at": NOW.isoformat(),
         "stop_reason": {"type": "end_turn"}},
    ]))  # fmt: skip
    ticks = iter(range(0, 10_000, 5))

    def clock() -> datetime:
        return NOW + timedelta(seconds=next(ticks))

    continued: list[str | None] = []

    async def turn_then_complete(**kw: Any) -> str:
        """The real turn; vault calls fail while the second step first continues the session."""
        continued.append(kw["session_id"])
        vaults.refusing = kw["session_id"] is not None
        try:
            text = await run_turn(**kw)
        finally:
            vaults.refusing = False
        found = re.search(r'step="([0-9a-f-]{36})"', kw["trigger_message"])
        assert found, "the brief names the step"
        async with world.sm.begin() as s:
            g = await step_tools.grant(
                s, attempt_id=uuid.UUID(found.group(1)), account_id=world.owner,
                tenant_id=world.tenant_id, lock=True,
            )  # fmt: skip
            await complete(n="x")(s, g, clock())
        return text

    monkeypatch.setattr(lane_turn, "run_turn", turn_then_complete)
    monkeypatch.setattr(lane_turn, "resolve_agent", AsyncMock(return_value="agent_1"))
    monkeypatch.setattr(lane_turn, "resolve_environment", AsyncMock(return_value="env_1"))
    monkeypatch.setattr(
        lane_turn, "resolve", AsyncMock(return_value=SimpleNamespace(environment_name=None))
    )
    listing = SimpleNamespace(list_outputs=AsyncMock(return_value=[]), skipped_output_entries=())
    monkeypatch.setattr(lane_turn, "AnthropicOutputRuntime", lambda *_a, **_kw: listing)
    settings = world.settings.model_copy(
        update={
            "mcp": McpSettings(
                jwt_secret=SecretStr("x" * 32), public_url=HttpUrl("https://daimon.example/mcp")
            ),
            "crypto": CryptoSettings(keys=[SecretStr(Fernet.generate_key().decode())]),
        }
    )
    turn = HeadlessLaneTurn(
        vaults.client(),
        world.sm,
        settings,
        SimpleNamespace(agent_name=None),  # type: ignore[arg-type]
        new_resolver_cache(),
    )
    executor = AgentStepExecutor(world.sm, settings, turn, clock=clock)
    engine = WorkflowEngine(world.sm, settings, {"agent": executor}, owner="w1", clock=clock)
    run = await world.run()
    for _ in range(30):
        await run_once(engine)
        if (await world.get(run.id)).status != "running":
            break
    done, steps = await world.get(run.id), await world.steps(run.id)
    assert done.status == status, f"{done} {steps}"
    seconds = [body for body in sent if "Second" in body]
    if status == "succeeded":
        assert continued == [None, "ses_1", None], "the second try starts afresh, as for any blip"
        assert len(seconds) == 1, "the second step's message went once"
    else:
        assert (continued, seconds) == ([None, "ses_1"], []), "no message with the token in reach"
