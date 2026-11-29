"""`publish_checks`: the one list of problems validate, the draft view, Ask Daimon, publish,
a request and its decision show (D1), one case per rule a run's preflight applies."""

from __future__ import annotations

import ast
import uuid
from collections.abc import AsyncIterator, Collection, Sequence
from contextlib import asynccontextmanager
from dataclasses import replace
from pathlib import Path
from typing import Any

import pytest
from anthropic.types.beta import BetaManagedAgentsAgent
from daimon.core import mcp_tool_call
from daimon.core._models import Tenant
from daimon.core.access_policy import ChannelRule, TenantAccessPolicy
from daimon.core.authz import Subject
from daimon.core.channel_backend import channel_ref, set_channel_backend
from daimon.core.config import Settings
from daimon.core.errors import UserFacingError
from daimon.core.stores import accounts, agent_tool_rules, identity, platform_names, tenants
from daimon.core.stores import workflows as workflows_store
from daimon.core.stores.access_policy import set_access_policy
from daimon.core.tool_safety import ToolSafetyPolicy
from daimon.core.workflows import preflight, runs, service, tool_client, views
from daimon.core.workflows.access import Who
from daimon.core.workflows.catalog import AgentLister
from daimon.core.workflows.preflight import GATE_REASONS, Refusal
from daimon.core.workflows.service import Env
from daimon.testing.factories import make_platform_principal
from daimon.testing.ma_models import ma_agent
from daimon.testing.workflows import NOW, World, agents_with, make_world
from mux.contracts.config import BackendConfig
from mux.profiles import selectable_models
from sqlalchemy import update
from sqlalchemy.ext.asyncio import AsyncSession

STEP = {"kind": "agent", "agent": "helper", "instructions": "Do", "next": "f"}
FLOW = {"a": STEP, "f": {"kind": "finish"}}
CODE = {"c": {"kind": "code", "source": "print(1)", "next": "f"}, "f": {"kind": "finish"}}
OPENAI = BackendConfig(backend="openai", profile="openai.persistent_workspace", model="gpt-5")
GEMINI = BackendConfig(
    backend="gemini", profile="gemini.inline_reuse", model=selectable_models("gemini")[0]
)
SELFHOSTED = BackendConfig(backend="selfhosted", profile="selfhosted.loop", model="gpt-6-luna")
KEYS = ("DAIMON_CHANNEL_OPENAI_KEY", "DAIMON_CHANNEL_GEMINI_KEY")
CRM = [{"type": "url", "name": "crm", "url": "https://crm.example.com/mcp"}]


def _lister(**fields: Any) -> AgentLister:
    async def agents() -> Sequence[BetaManagedAgentsAgent]:
        return [ma_agent(**fields)]

    return agents


def _off(feature: str) -> dict[str, Any]:
    return {"features": {"workflows": "on", feature: "off"}}


#: reason: the spec's nodes, triggers and the setup that makes publish show it.
CASES: dict[str, dict[str, Any]] = {
    "workflows_off": {"settings": {"features": {"workflows": "off"}}},
    "code_off": {"nodes": CODE, "settings": _off("workflow_code")},
    "polls_off": {
        "triggers": [
            {
                "id": "p",
                "kind": "poll",
                "agent": "helper",
                "tool": "x/y",
                "every": "5m",
                "key": ".id",
            }
        ],
        "settings": _off("workflow_polls"),
    },
    "mentions_off": {
        "triggers": [{"id": "m", "kind": "mention", "channels": ["111"]}],
        "settings": _off("workflow_mentions"),
    },
    "webhooks_off": {
        "triggers": [{"id": "h", "kind": "webhook"}],
        "settings": _off("workflow_webhooks"),
    },
    "scoped_writes_off": {
        "nodes": {"a": {**STEP, "writes_to": [{"tool": "crm/create"}]}, "f": {"kind": "finish"}},
        "settings": _off("workflow_scoped_writes"),
    },
    "code_unavailable": {"nodes": CODE, "no_anthropic": True},
    "routines_unsupported": {"backend": SELFHOSTED},
    "model_unavailable": {"nodes": {**FLOW, "a": {**STEP, "model": "claude-nope-9"}}},
    "memory_unavailable": {
        "nodes": {**FLOW, "a": {**STEP, "memory": "personal"}},
        "backend": GEMINI,
        "keys": True,
    },
    "backend_unsupported": {"backend": OPENAI, "keys": True},
    "provider_not_configured": {"backend": GEMINI},
    "step_model": {
        "nodes": {**FLOW, "a": {**STEP, "model": selectable_models("gemini")[1]}},
        "backend": GEMINI,
        "keys": True,
    },
    "destination_unavailable": {
        "nodes": {**FLOW, "f": {"kind": "finish", "deliver": {"to": "999"}}},
        "gone": True,
    },
    "destination_unseen": {
        "nodes": {**FLOW, "f": {"kind": "finish", "deliver": {"to": "999"}}},
        "linked": True,
    },
    "tools_lost": {
        "backend": GEMINI,
        "keys": True,
        "agents": _lister(id="agent_helper", name="helper", mcp_servers=CRM),
    },
    "origin_provider": {
        "nodes": {**FLOW, "a": {**STEP, "at": "origin"}},
        "triggers": [{"id": "m", "kind": "mention", "channels": ["222"]}],
        "elsewhere": GEMINI,
        "keys": True,
    },
    "private_channel": {"platform": "teams", "sealed": True},
    "run_as_not_allowed": {"stranger": True},
    "run_as_unlinked": {"triggers": [{"id": "s", "kind": "schedule", "cron": "0 9 * * *"}]},
    "approver_unavailable": {
        "nodes": {
            "ok": {"kind": "approval", "approvers": [f"person:{uuid.uuid4()}"], "next": "f"},
            "f": {"kind": "finish"},
        },
        "start": "ok",
    },
    "no_secret": {"triggers": [{"id": "h", "kind": "webhook", "verify": "bearer"}]},
    "unknown_environment": {
        "nodes": {**CODE, "c": {**CODE["c"], "environment": "nope"}},
        "environments": ["prod"],
    },
    "balance_depleted": {"gate": "balance_depleted"},
}
#: Reasons only a run meets: its own budget, a member read that failed just now, a grant
#: publish records itself, a workflow gone mid-run.
RUNTIME_ONLY = GATE_REASONS | {
    "over_budget",
    "member_read_unverified",
    "grant_needs_review",
    "not_found",
}


async def _codes(
    db_session: AsyncSession, monkeypatch: pytest.MonkeyPatch, case: dict[str, Any]
) -> tuple[list[str], list[str]]:
    for key in KEYS:
        if case.get("keys"):
            monkeypatch.setenv(key, "set")
        else:
            monkeypatch.delenv(key, raising=False)
    nodes: dict[str, Any] = case.get("nodes", FLOW)
    fields = {"triggers": case["triggers"]} if "triggers" in case else {}
    world = await make_world(
        db_session,
        nodes,
        str(case.get("start", next(iter(nodes)))),
        home="111",
        platform=case.get("platform", "discord"),
        spec_fields=fields,
    )
    world.settings = world.settings.model_copy(update=case.get("settings", {}))
    if case.get("no_anthropic"):
        anthropic = world.settings.anthropic.model_copy(update={"api_key": None})
        world.settings = world.settings.model_copy(update={"anthropic": anthropic})
    for channel, backend in (("111", case.get("backend")), ("222", case.get("elsewhere"))):
        if backend is not None:
            ref = channel_ref(world.tenant_id, case.get("platform", "discord"), channel)
            await set_channel_backend(db_session, ref, backend)
    if case.get("sealed"):
        rules = {"111": ChannelRule(readers="inside")}
        policy = TenantAccessPolicy(channel_rules=rules)
        await set_access_policy(db_session, tenant_id=world.tenant_id, policy=policy)
    if case.get("linked"):
        tenant = await tenants.get_tenant(db_session, world.tenant_id)
        owner = await accounts.get_account(db_session, world.owner)
        assert tenant is not None and owner is not None
        await make_platform_principal(
            db_session, platform="discord", external_id="U1", tenant=tenant, account=owner
        )
    names = {"111": "home", "222": "elsewhere"}
    platform = case.get("platform", "discord")
    await platform_names.upsert_channel_names(
        db_session, tenant_id=world.tenant_id, platform=platform, names=names
    )
    await db_session.commit()
    if (gate := case.get("gate")) is not None:

        async def blocked(*_: object, **__: object) -> str:
            return gate

        monkeypatch.setattr(preflight, "spend_gate", blocked)
    who = Who(world.tenant_id, uuid.uuid4() if case.get("stranger") else world.owner, admin=True)
    env = Env(world.sm, world.settings, who, NOW, case.get("agents", agents_with({"helper": []})))
    if (names := case.get("environments")) is not None:

        async def environments() -> Collection[str]:
            return names

        env = replace(env, environments=environments)
    if case.get("gone"):

        async def gone(kind: object, place: str) -> object:
            raise UserFacingError(f"daimon cannot see {place}")

        env = replace(env, destinations=gone)
    draft = await service.get_draft(env, world.workflow_id)
    checked = await service.validate(env, world.workflow_id, draft.spec)
    return [p.code for p in checked.errors], [p.code for p in checked.warnings]


@pytest.mark.parametrize("reason", list(CASES))
async def test_publish_shows_each_rule_a_run_applies(
    db_session: AsyncSession, monkeypatch: pytest.MonkeyPatch, reason: str
) -> None:
    errors, warnings = await _codes(db_session, monkeypatch, CASES[reason])
    assert reason in errors + warnings, f"{reason}: {errors} {warnings}"


def test_every_preflight_refusal_has_a_publish_case() -> None:
    """Parity: each reason preflight refuses with is one publish shows, or only a run meets."""
    tree = ast.parse(Path(preflight.__file__).read_text())
    reasons = {
        node.args[0].value
        for node in ast.walk(tree)
        if isinstance(node, ast.Call)
        and getattr(node.func, "id", None) == "Refusal"
        and node.args
        and isinstance(node.args[0], ast.Constant)
    }
    reasons |= {
        node.value
        for node in ast.walk(tree)
        if isinstance(node, ast.Constant)
        and isinstance(node.value, str)
        and node.value.endswith("_off")
    }
    assert reasons - set(CASES) - RUNTIME_ONLY == set(), "add a case for each new refusal"


def test_every_entry_shows_publish_checks() -> None:
    """D1: only `publish_checks` validates or probes in service.py; all six entries call it."""
    tree = ast.parse(Path(service.__file__).read_text())
    checks = {"validate_document", "validate_spec", "provider_refusals", "private_reach"}
    calls: dict[str, set[str]] = {}
    for fn in tree.body:
        if isinstance(fn, ast.AsyncFunctionDef | ast.FunctionDef):
            calls[fn.name] = {
                getattr(c.func, "id", getattr(c.func, "attr", ""))
                for c in ast.walk(fn)
                if isinstance(c, ast.Call)
            }
    stray = {name for name, called in calls.items() if called & checks} - {"publish_checks"}
    assert stray == set(), f"call publish_checks instead: {stray}"
    entries = ["validate", "_draft", "context", "publish", "request_publish"]
    missing = [e for e in [*entries, "decide_publish_request"] if "publish_checks" not in calls[e]]
    assert missing == [], f"entries that skip publish_checks: {missing}"


async def test_grants_compare_with_the_home_run_budget(db_session: AsyncSession) -> None:
    """M02: a spec budget over the home default is a grant publish records."""
    world = await make_world(db_session, FLOW, "a", spec_fields={"limits": {"budget_usd": 20}})
    env = _env(world)
    draft = await service.get_draft(env, world.workflow_id)
    grants = (await service.validate(env, world.workflow_id, draft.spec)).grants
    assert [g.kind for g in grants] == ["budget_over_default"], f"{grants}"
    refused = await runs.start_run(
        world.sm, world.settings, tenant_id=world.tenant_id, start=world.start(), now=NOW
    )
    assert isinstance(refused, Refusal) and refused.reason == "grant_needs_review", refused
    assert refused.message.startswith("A run budget of $20 a run needs approval"), "M13 words"


async def test_a_called_workflow_is_checked_as_its_call_starts_it(
    db_session: AsyncSession,
) -> None:
    """M14: a child with no call trigger is not callable; one that is runs its own preflight."""
    world = await make_world(db_session, FLOW, "a")
    child = await _child(world, db_session, CODE, "c", triggers=[{"id": "go", "kind": "call"}])
    bare = await _child(world, db_session, FLOW, "a", triggers=None)
    nodes = {
        "x": {"kind": "workflow", "workflow": str(bare), "next": "y"},
        "y": {"kind": "workflow", "workflow": str(child), "next": "f"},
        "f": {"kind": "finish"},
    }
    spec = {"schema": "daimon.workflow/v1", "name": "T", "start": "x", "nodes": nodes}
    env = _env(world, settings=world.settings.model_copy(update=_off("workflow_code")))
    errors = (await service.validate(env, world.workflow_id, spec)).errors
    found = {(p.node, p.code) for p in errors}
    assert {("x", "not_callable"), ("y", "code_off")} <= found, f"{errors}"


async def test_tool_rules_are_read_at_each_mention_channel(db_session: AsyncSession) -> None:
    """M08: a rule set for a channel a mention starts the run in warns at publish."""
    crm = "https://crm.example.com/mcp"
    on = {"enabled": True, "permission_policy": {"type": "always_allow"}}
    toolset = {"type": "mcp_toolset", "mcp_server_name": "crm", "default_config": on}
    servers = [{"type": "url", "name": "crm", "url": crm}]
    agent = ma_agent(
        id="agent_crm", name="crm", tools=[{**toolset, "configs": []}], mcp_servers=servers
    )

    async def agents() -> Sequence[BetaManagedAgentsAgent]:
        return [agent]

    step = {"kind": "agent", "agent": "crm", "instructions": "x", "tools": ["crm/search"]}
    mention = {"triggers": [{"id": "m", "kind": "mention", "channels": ["C9"]}]}
    world = await make_world(
        db_session, {"a": {**step, "next": "f"}, "f": {"kind": "finish"}}, "a", spec_fields=mention
    )
    async with world.sm.begin() as s:
        await agent_tool_rules.set_rule(
            s,
            tenant_id=world.tenant_id,
            agent_id="agent_crm",
            agent_name="crm",
            tool_key="crm/search",
            channel_id="C9",
            server_url=crm,
            rule="deny",
            set_by="admin",
            actor=Subject(is_admin=True),
        )
    policy = ToolSafetyPolicy(enabled=True, agent_rules=True)
    env = _env(world, agents, world.settings.model_copy(update={"tool_safety": policy}))
    draft = await service.get_draft(env, world.workflow_id)
    warnings = (await service.validate(env, world.workflow_id, draft.spec)).warnings
    assert [w.code for w in warnings if w.node == "a"] == ["agent_rule"], f"{warnings}"


async def test_a_cli_publisher_reads_as_the_cli_operator(db_session: AsyncSession) -> None:
    """M20: an account the CLI made has no web person; it is the CLI's operator."""
    world = await make_world(db_session, FLOW, "a")
    principal = await identity.get_or_create_cli_principal(
        db_session, tenant_id=world.tenant_id, os_user="ops"
    )
    gone = uuid.uuid4()
    people = await views.people_of(db_session, world.tenant_id, [principal.account_id, gone])
    named = views.person(people, principal.account_id).name
    assert (named, views.person(people, gone).name) == (views.CLI_OPERATOR, views.GONE_PERSON)


async def test_a_call_chain_is_checked_down_to_the_called_specs(db_session: AsyncSession) -> None:
    """M14: publish reads the called specs, so a call back to this workflow is a loop."""
    world = await make_world(db_session, FLOW, "a")
    back = {"x": {"kind": "workflow", "workflow": str(world.workflow_id), "next": "f"}}
    child = await _child(world, db_session, {**back, "f": {"kind": "finish"}}, "x", triggers=None)
    nodes = {
        "y": {"kind": "workflow", "workflow": str(child), "next": "f"},
        "f": {"kind": "finish"},
    }
    spec = {"schema": "daimon.workflow/v1", "name": "T", "start": "y", "nodes": nodes}
    errors = (await service.validate(_env(world), world.workflow_id, spec)).errors
    assert "call_cycle" in {p.code for p in errors}, f"{errors}"


async def test_a_step_is_admitted_at_its_place_as_the_publisher(db_session: AsyncSession) -> None:
    """M06: a refusal the run's admission makes (here, Daimon removed) shows on the step."""
    world = await make_world(db_session, FLOW, "a", home="111")
    tenant = await tenants.get_tenant(db_session, world.tenant_id)
    owner = await accounts.get_account(db_session, world.owner)
    assert tenant is not None and owner is not None
    await make_platform_principal(
        db_session, platform="discord", external_id="U1", tenant=tenant, account=owner
    )
    await db_session.execute(update(Tenant).where(Tenant.id == tenant.id).values(archived_at=NOW))
    await db_session.commit()
    env = _env(world)
    draft = await service.get_draft(env, world.workflow_id)
    errors = (await service.validate(env, world.workflow_id, draft.spec)).errors
    assert ("a", "tenant_archived") in {(p.node, p.code) for p in errors}, f"{errors}"


async def test_an_action_is_checked_against_its_server_listing(
    db_session: AsyncSession, monkeypatch: pytest.MonkeyPatch
) -> None:
    """M09: publish lists the server with the agent's credential: a tool it no longer offers
    and arguments its schema refuses are errors; a refused credential needs a sign-in."""
    listing = [{"name": "search", "inputSchema": {"type": "object", "required": ["q"]}}]
    refuse = False

    class Listed:
        async def list_tools(self) -> list[dict[str, Any]]:
            return listing

    @asynccontextmanager
    async def session(url: str, token: str | None) -> AsyncIterator[Listed]:
        if refuse:
            raise mcp_tool_call.McpCallError("refused", status=401)
        yield Listed()

    async def no_token(*_: object) -> None:
        return None

    on = {"enabled": True, "permission_policy": {"type": "always_allow"}}
    toolset: dict[str, Any] = {
        "type": "mcp_toolset",
        "mcp_server_name": "crm",
        "default_config": on,
        "configs": [],
    }
    monkeypatch.setattr(mcp_tool_call, "mcp_tool_session", session)
    monkeypatch.setattr(tool_client, "agent_token", no_token)
    nodes = {
        "s": {"kind": "action", "tool": "crm/search", "next": "c"},
        "c": {"kind": "action", "tool": "crm/create", "next": "f"},
        "f": {"kind": "finish"},
    }
    world = await make_world(db_session, nodes, "s", spec_fields={"defaults": {"agent": "crm"}})
    env = _env(world, _lister(id="agent_crm", name="crm", tools=[toolset], mcp_servers=CRM))
    draft = await service.get_draft(env, world.workflow_id)
    checked = await service.validate(env, world.workflow_id, draft.spec)
    found = {(p.node, p.code) for p in checked.errors}
    assert {("s", "bad_args"), ("c", "tool_not_live")} <= found, f"{checked.errors}"
    refuse = True
    checked = await service.validate(env, world.workflow_id, draft.spec)
    assert ("s", "no_sign_in") in {(p.node, p.code) for p in checked.warnings}, checked


def _env(world: World, agents: AgentLister | None = None, settings: Settings | None = None) -> Env:
    who = Who(world.tenant_id, world.owner, admin=True)
    lister = agents or agents_with({"helper": []})
    return Env(world.sm, settings or world.settings, who, NOW, lister)


async def _child(
    world: World,
    session: AsyncSession,
    nodes: dict[str, Any],
    start: str,
    *,
    triggers: list[dict[str, Any]] | None,
) -> uuid.UUID:
    spec: dict[str, Any] = {"schema": "daimon.workflow/v1", "name": "C", "start": start}
    spec |= {"nodes": nodes, "home": {"channel": "111"}}
    spec |= {"triggers": triggers} if triggers else {}
    flow = await workflows_store.create_workflow(
        session,
        tenant_id=world.tenant_id,
        owner_account_id=world.owner,
        name="C",
        spec=spec,
        home_channel_id="111",
    )
    await workflows_store.publish_version(
        session,
        tenant_id=world.tenant_id,
        workflow_id=flow.id,
        spec=spec,
        spec_hash="c",
        source="web",
        published_by=world.owner,
    )
    await session.commit()
    return flow.id


def test_lost_tools_names_the_daimon_tools_that_ask_first_off_anthropic() -> None:
    """L16: a template lane has no card for a tool that asks first, so the step goes without."""
    from daimon.core.tool_safety import DAIMON_SERVER_NAME
    from daimon.core.turn.template_mcp import lost_tools

    def rule(name: str, policy: str) -> dict[str, Any]:
        return {"name": name, "enabled": True, "permission_policy": {"type": policy}}

    toolset = {
        "type": "mcp_toolset",
        "mcp_server_name": DAIMON_SERVER_NAME,
        "configs": [rule("send_mail", "always_ask"), rule("search", "always_allow")],
        "default_config": {"enabled": True, "permission_policy": {"type": "always_allow"}},
    }
    agent = BetaManagedAgentsAgent.model_validate(
        ma_agent().model_dump(mode="json") | {"tools": [toolset]}
    )
    assert "send_mail" in lost_tools(agent, "gemini"), "it asks, so the lane drops it"
    assert "search" not in lost_tools(agent, "gemini"), "it runs without asking"
    assert lost_tools(agent, "anthropic") == (), "Anthropic shows the card"
