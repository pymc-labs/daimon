"""`publish_checks`: the one list of problems validate, the draft view, Ask Daimon, publish,
a request and its decision show (D1), one case per rule a run's preflight applies."""

from __future__ import annotations

import ast
import asyncio
import uuid
from collections.abc import AsyncIterator, Collection, Sequence
from contextlib import asynccontextmanager
from dataclasses import replace
from pathlib import Path
from typing import Any

import pytest
from anthropic.types.beta import BetaManagedAgentsAgent
from daimon.core import mcp_tool_call
from daimon.core._models import Tenant, Workflow, WorkflowTrigger
from daimon.core.access_policy import ChannelRule, TenantAccessPolicy
from daimon.core.authz import Subject
from daimon.core.channel_backend import channel_ref, set_channel_backend
from daimon.core.config import Settings
from daimon.core.errors import UserFacingError
from daimon.core.models_catalog import priced_claude_ids
from daimon.core.pricing import SNAPSHOT_SUFFIX
from daimon.core.stores import (
    accounts,
    agent_backends,
    agent_tool_rules,
    identity,
    platform_names,
    shared_channels,
    tenants,
    workflow_runs,
    workflow_triggers,
)
from daimon.core.stores import workflow_publish_requests as publish_requests
from daimon.core.stores import workflows as workflows_store
from daimon.core.stores.access_policy import set_access_policy
from daimon.core.tool_safety import ToolSafetyPolicy
from daimon.core.workflows import (
    chat_cards,
    convert,
    preflight,
    runs,
    service,
    tool_client,
    views,
)
from daimon.core.workflows.access import Who
from daimon.core.workflows.catalog import AgentLister
from daimon.core.workflows.preflight import GATE_REASONS, Refusal
from daimon.core.workflows.service import Env
from daimon.core.workflows.spec import parse_spec, same_steps
from daimon.testing.factories import make_account, make_platform_principal, make_web_person
from daimon.testing.ma_models import ma_agent
from daimon.testing.workflows import NOW, World, agents_with, make_world
from mux.contracts.config import BackendConfig
from mux.profiles import selectable_models
from pydantic import SecretStr
from sqlalchemy import update
from sqlalchemy.ext.asyncio import AsyncSession
from structlog.testing import capture_logs

STEP = {"kind": "agent", "agent": "helper", "instructions": "Do", "next": "f"}
FLOW = {"a": STEP, "f": {"kind": "finish"}}
FLOW_SPEC = {"schema": "daimon.workflow/v1", "name": "T", "start": "a", "nodes": FLOW}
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


def _lead_step(profile: str, tools: list[str], *, declared: bool) -> dict[str, Any]:
    step = {
        "kind": "agent",
        "agent": "helper",
        "instructions": "Do",
        "tools": [f"daimon-mcp/lead_intake_{tool}" for tool in tools],
        "session": "fresh",
        "untrusted_waiver": "Each item alone.",
        **({"contained": {"profile": profile}} if declared else {}),
    }
    each = {"kind": "for_each", "items": "${{ [1] }}", "do": step, "next": "f"}
    return {"a": each, "f": {"kind": "finish"}}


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
    "messages_off": {
        "triggers": [{"id": "m", "kind": "message", "channels": ["111"]}],
        "settings": _off("workflow_messages"),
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
    "model_unavailable": {"nodes": {**FLOW, "a": {**STEP, "model": "claude-nope-9"}}},
    "backend_unsupported": {"backend": OPENAI, "keys": True},
    "lookup_path_unsupported": {
        "nodes": _lead_step("lookup", ["research_subject", "set_research"], declared=True),
        "backend": GEMINI,
    },
    "provider_not_configured": {"backend": GEMINI},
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
    if case.get("stranger"):
        await world.made_by(None)  # nobody's access to keep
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


@pytest.mark.parametrize("declared", [True, False], ids=["declared", "old-shape"])
@pytest.mark.parametrize(
    ("backend", "lookup", "closed"),
    [
        (OPENAI, "backend_unsupported", "content_free_path_unsupported"),
        (GEMINI, None, None),
        (SELFHOSTED, None, None),
    ],
    ids=["openai", "gemini", "selfhosted"],
)
async def test_each_other_provider_refuses_a_declared_lookup_and_takes_the_old_one_as_before(
    db_session: AsyncSession,
    monkeypatch: pytest.MonkeyPatch,
    backend: BackendConfig,
    lookup: str | None,
    closed: str | None,
    declared: bool,
) -> None:
    """Publish's preflight, the rule a run applies. A declared lookup runs on none of them; an
    old one meets only OpenAI's always-on shell, as the research step did. A closed step on
    Gemini or a self-hosted harness is refused by its turn, not here (test_agent_place)."""
    if declared:
        lookup = "lookup_path_unsupported"
    expected = [
        ("lookup", ["research_subject", "set_research"], lookup),
        ("closed", ["read_source", "decide"], closed),
    ]
    for profile, tools, refusal in expected:
        case = {
            "nodes": _lead_step(profile, tools, declared=declared),
            "backend": backend,
            "keys": True,
            "linked": True,
            "agents": agents_with(
                {"helper": [f"daimon-mcp/lead_intake_{t}" for _, ts, _ in expected for t in ts]}
            ),
        }
        errors, _ = await _codes(db_session, monkeypatch, case)
        found = {c for c in errors if c.endswith("_unsupported")}
        assert found == ({refusal} if refusal else set()), (profile, errors)


async def test_a_message_trigger_needs_a_publisher_with_an_account_on_the_chat_platform(
    db_session: AsyncSession, monkeypatch: pytest.MonkeyPatch
) -> None:
    """It fires only where its publisher can read, so without one it would never fire."""
    seen = {"triggers": [{"id": "m", "kind": "message", "channels": ["111"]}]}
    errors, _ = await _codes(db_session, monkeypatch, seen)
    assert "run_as_unlinked" in errors, errors


async def test_a_step_on_a_selfhosted_place_publishes_as_on_other_providers(
    db_session: AsyncSession, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A self-hosted harness runs agent steps; its shell needs no grant (the host denies
    built-ins a step was not granted), and its open models leave the lane's to decide."""
    nodes = {**FLOW, "a": {**STEP, "model": "gpt-6-luna"}}
    errors, warnings = await _codes(
        db_session, monkeypatch, {"nodes": nodes, "backend": SELFHOSTED, "linked": True}
    )
    assert errors == [], errors
    assert "provider_not_configured" in warnings, "no harness setup: the run would refuse"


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


def _calls(module: Any) -> dict[str, set[str]]:
    """Each top-level function of `module` and the names it calls."""
    tree = ast.parse(Path(module.__file__).read_text())
    return {
        fn.name: {
            getattr(c.func, "id", getattr(c.func, "attr", ""))
            for c in ast.walk(fn)
            if isinstance(c, ast.Call)
        }
        for fn in tree.body
        if isinstance(fn, ast.AsyncFunctionDef | ast.FunctionDef)
    }


def _reaches(calls: dict[str, set[str]], name: str, seen: frozenset[str] = frozenset()) -> bool:
    called = calls.get(name, set())
    return "publish_checks" in called or any(
        _reaches(calls, c, seen | {name}) for c in called - seen if c in calls
    )


@pytest.mark.parametrize(
    ("module", "entries", "static"),
    [
        (
            service,
            [
                "validate",
                "_draft",
                "context",
                "publish",
                "request_publish",
                "decide_publish_request",
            ],
            {"publish_checks"},
        ),
        # `_plan` revalidates the move statically under the routine's lock (X14).
        (convert, ["preview", "from_routine"], {"_plan"}),
        (chat_cards, [], set[str]()),
    ],
)
def test_every_entry_shows_publish_checks(
    module: Any, entries: list[str], static: set[str]
) -> None:
    """D1: only `publish_checks` validates or probes; every entry that shows or publishes
    a version reaches it."""
    checks = {"validate_document", "validate_spec", "provider_refusals", "private_reach"}
    calls = _calls(module)
    stray = {name for name, called in calls.items() if called & checks} - static
    assert stray == set(), f"call publish_checks instead: {stray}"
    missing = [e for e in entries if not _reaches(calls, e)]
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
    assert refused.message.startswith("A run budget of $20.00 a run needs approval"), "M13 words"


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


async def test_a_person_with_no_web_sign_in_reads_by_cli_or_chat(db_session: AsyncSession) -> None:
    """M20: a CLI account is its operator; a chat-only member is named as their chat names them."""
    world = await make_world(db_session, FLOW, "a")
    principal = await identity.get_or_create_cli_principal(
        db_session, tenant_id=world.tenant_id, os_user="ops"
    )
    tenant = await tenants.get_tenant(db_session, world.tenant_id)
    chat = await make_account(db_session, tenant=tenant)
    await make_platform_principal(
        db_session, platform="discord", external_id="d1", tenant=tenant, account=chat
    )
    known = {"d1": platform_names.KnownName(display_name="Maya")}
    await platform_names.upsert_user_names(
        db_session, tenant_id=world.tenant_id, platform="discord", names=known
    )
    gone = uuid.uuid4()
    ids = [principal.account_id, chat.id, gone]
    people = await views.people_of(db_session, world.tenant_id, ids)
    named = [views.person(people, a).name for a in ids]
    assert named == [views.CLI_OPERATOR, "Maya", views.GONE_PERSON], "chat-only reads its chat name"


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
    assert all("routine" not in p.message for p in errors), "X19: workflow words"


async def test_a_step_that_asks_in_a_held_channel_is_told_to_turn_off_its_questions(
    db_session: AsyncSession,
) -> None:
    """Its publisher can fix this alone, so the words don't send them to an admin."""
    nodes = {**FLOW, "a": {**STEP, "can_ask": True, "at": "home"}}
    world = await make_world(db_session, nodes, "a", home="C111", platform="slack")
    tenant = await tenants.get_tenant(db_session, world.tenant_id)
    owner = await accounts.get_account(db_session, world.owner)
    assert tenant is not None and owner is not None
    await make_platform_principal(
        db_session, platform="slack", external_id="U1", tenant=tenant, account=owner
    )
    await shared_channels.mark_channel_shared(
        db_session, tenant_id=tenant.id, platform="slack", channel_id="C111", source="platform"
    )
    await db_session.commit()
    env = _env(world)
    draft = await service.get_draft(env, world.workflow_id)
    errors = (await service.validate(env, world.workflow_id, draft.spec)).errors
    assert [p.message for p in errors if p.code == "ask_held"] == [
        "Step a: it can ask people questions, but its channel is limited to itself. "
        "Turn off its questions, or move it to another channel."
    ], errors


async def test_a_rule_on_the_publishers_reach_refuses_however_a_run_starts(
    db_session: AsyncSession, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Every run acts as whoever published it, one started by hand too."""
    manual = CASES["private_channel"]
    scheduled = manual | {"triggers": [{"id": "s", "kind": "schedule", "cron": "0 9 * * *"}]}
    for case in (manual, scheduled):
        errors, _ = await _codes(db_session, monkeypatch, case)
        assert "private_channel" in errors, errors


@pytest.mark.parametrize("reason", ["provider_not_configured", "code_unavailable"])
async def test_the_scheduler_keys_are_warnings(
    db_session: AsyncSession, monkeypatch: pytest.MonkeyPatch, reason: str
) -> None:
    """X09: keys are the scheduler's, not this process's: the run refuses, publish warns."""
    errors, warnings = await _codes(db_session, monkeypatch, CASES[reason])
    assert reason in warnings and reason not in errors, (errors, warnings)


async def test_a_step_on_another_provider_reads_personal_memory_as_on_anthropic(
    db_session: AsyncSession, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Its memory tools read it as a Claude step's mount does (`open_host_memory`)."""
    case = {"nodes": {**FLOW, "a": {**STEP, "memory": "personal"}}, "backend": GEMINI}
    errors, warnings = await _codes(db_session, monkeypatch, case | {"keys": True})
    assert not [c for c in errors + warnings if "memory" in c], (errors, warnings)


async def test_a_dated_model_snapshot_is_a_model_anthropic_runs(
    db_session: AsyncSession, monkeypatch: pytest.MonkeyPatch
) -> None:
    """X13: `<model>-YYYYMMDD` names a snapshot of a model Anthropic runs."""
    base = next(m for m in sorted(priced_claude_ids()) if not SNAPSHOT_SUFFIX.search(m))
    case = {"nodes": {**FLOW, "a": {**STEP, "model": f"{base}-20250514"}}}
    errors, warnings = await _codes(db_session, monkeypatch, case)
    assert "model_unavailable" not in errors + warnings, errors


async def test_an_approver_who_answers_in_the_web_inbox_is_reachable(
    db_session: AsyncSession,
) -> None:
    """X15: a web member with no chat account still answers in the web inbox."""
    world = await make_world(db_session, FLOW, "a", home="111")
    tenant = await tenants.get_tenant(db_session, world.tenant_id)
    member = await make_account(db_session, tenant=tenant)
    await make_web_person(db_session, tenant=tenant, account=member)
    await db_session.commit()
    nodes = {
        "ok": {"kind": "approval", "approvers": [f"person:{member.id}"], "next": "f"},
        "f": {"kind": "finish"},
    }
    spec = {"schema": "daimon.workflow/v1", "name": "T", "start": "ok", "nodes": nodes}
    checked = await service.validate(_env(world), world.workflow_id, spec)
    assert "approver_unavailable" not in [p.code for p in checked.errors], checked.errors


async def test_an_approver_named_by_chat_user_id_is_reachable_only_when_linked(
    db_session: AsyncSession,
) -> None:
    """`person:discord:<id>` names the account linked to that id; one linked to no one is not."""
    world = await make_world(db_session, FLOW, "a", home="111")
    tenant = await tenants.get_tenant(db_session, world.tenant_id)
    await make_platform_principal(db_session, platform="discord", external_id="42", tenant=tenant)
    await db_session.commit()

    async def codes(approver: str, *, item: bool = False) -> list[str]:
        ask = {"kind": "approval", "approvers": [approver]}
        each = {"kind": "for_each", "items": "${{ [1] }}", "do": ask}
        nodes = {"ok": (each if item else ask) | {"next": "f"}, "f": {"kind": "finish"}}
        spec = {"schema": "daimon.workflow/v1", "name": "T", "start": "ok", "nodes": nodes}
        return [
            p.code for p in (await service.validate(_env(world), world.workflow_id, spec)).errors
        ]

    assert "approver_unavailable" not in await codes("person:discord:42"), "linked: reachable"
    assert "approver_unavailable" in await codes("person:discord:43"), "linked to no one"
    assert "approver_unavailable" in await codes("person:discord:43", item=True), "an item's too"
    templated = await codes("person:discord:${{item}}", item=True)
    assert "approver_unavailable" not in templated, "known only when the item runs"


async def test_the_draft_view_asks_no_platform_and_one_check_lists_agents_once(
    db_session: AsyncSession,
) -> None:
    """X17: `probe=False` asks the surface nothing; each check lists the agents once."""
    world = await make_world(db_session, FLOW, "a", home="111")
    listed: list[int] = []
    agents = agents_with({"helper": []})

    async def counted() -> Sequence[BetaManagedAgentsAgent]:
        listed.append(1)
        return await agents()

    async def no_call(kind: object, place: str) -> object:
        raise AssertionError(f"the draft view asked about {place}")

    env = replace(_env(world, agents=counted), destinations=no_call)
    await service.get_draft(env, world.workflow_id)
    assert len(listed) == 1, listed
    listed.clear()
    await service.validate(replace(env, destinations=None), world.workflow_id, FLOW_SPEC)
    assert len(listed) == 1, listed


async def test_validate_probes_only_for_an_editor(db_session: AsyncSession) -> None:
    """R9: a viewer's validate makes no platform or tool call; an editor's does."""
    world = await make_world(db_session, FLOW, "a", home="111")
    tenant = await tenants.get_tenant(db_session, world.tenant_id)
    owner_row = await accounts.get_account(db_session, world.owner)
    assert tenant is not None and owner_row is not None
    await make_platform_principal(
        db_session, platform="discord", external_id="U1", tenant=tenant, account=owner_row
    )
    viewer = await make_account(db_session, tenant=tenant)
    shared = update(Workflow).where(Workflow.id == world.workflow_id)
    await db_session.execute(shared.values(visibility="shared"))  # every member views it
    await db_session.commit()
    asked: list[str] = []

    async def probe(kind: object, place: str) -> object:
        asked.append(place)
        return None

    owner = replace(_env(world), destinations=probe)
    spec = (await service.get_draft(owner, world.workflow_id)).spec
    await service.validate(owner, world.workflow_id, spec)
    assert asked, "an editor's validate probes"
    asked.clear()
    member = replace(owner, who=Who(world.tenant_id, viewer.id, admin=False))
    await service.validate(member, world.workflow_id, spec)
    assert asked == [], "a viewer's does not"


async def test_publish_probes_before_the_lock_and_rechecks_the_same_draft(
    db_session: AsyncSession,
) -> None:
    """X18: the surface is asked with no row lock held; a draft that changes meanwhile is
    stale, not published unchecked."""
    world = await make_world(db_session, FLOW, "a", home="111")
    tenant = await tenants.get_tenant(db_session, world.tenant_id)
    owner = await accounts.get_account(db_session, world.owner)
    assert tenant is not None and owner is not None
    await make_platform_principal(
        db_session, platform="discord", external_id="U1", tenant=tenant, account=owner
    )
    await db_session.commit()
    free: list[bool] = []

    async def probe(kind: object, place: str) -> object:
        async with world.sm.begin() as session:
            row = await workflows_store.get_workflow(
                session, tenant_id=world.tenant_id, workflow_id=world.workflow_id, lock=True
            )
            assert row is not None
            free.append(True)
            await workflows_store.save_draft(
                session,
                tenant_id=world.tenant_id,
                workflow_id=world.workflow_id,
                base_revision=row.draft_revision,
                spec=row.draft_spec,
                account_id=world.owner,
            )
        return None

    env = replace(_env(world), destinations=probe)
    with pytest.raises(service.Stale):
        await asyncio.wait_for(service.publish(env, world.workflow_id, "n"), timeout=30)
    assert free == [True], "the probe ran while publish held the row"


async def test_publishing_an_unchanged_draft_again_keeps_the_live_version(
    db_session: AsyncSession,
) -> None:
    """R2: a double press or a retry returns the live version, so no copy is added and runs
    on it keep their step credentials."""
    world, env = await _republish_world(db_session)
    first = await service.publish(env, world.workflow_id, "n")
    again = await service.publish(env, world.workflow_id, "n")
    assert again.live_version == first.live_version, (first.live_version, again.live_version)
    numbers = [v.number for v in await service.versions(env, world.workflow_id)]
    assert max(numbers) == first.live_version == len(numbers), f"no new version: {numbers}"


async def _republish_world(db_session: AsyncSession) -> tuple[World, Env]:
    """A world whose draft has a poll and a schedule, published once."""
    poll = {
        "id": "rows",
        "kind": "poll",
        "agent": "helper",
        "tool": "notes/list_rows",
        "every": "5m",
        "items": ".results",
        "key": ".id",
    }
    schedule = {"id": "daily", "kind": "schedule", "cron": "0 9 * * *"}
    world = await make_world(db_session, FLOW, "a", home="111")
    tenant = await tenants.get_tenant(db_session, world.tenant_id)
    owner = await accounts.get_account(db_session, world.owner)
    assert tenant is not None and owner is not None
    await make_platform_principal(
        db_session, platform="discord", external_id="U1", tenant=tenant, account=owner
    )
    spec = FLOW_SPEC | {"triggers": [poll, schedule]}
    await db_session.execute(
        update(Workflow).where(Workflow.id == world.workflow_id).values(draft_spec=spec)
    )
    await db_session.commit()
    env = _env(world, agents_with({"helper": ["notes/list_rows"]}))
    await service.publish(env, world.workflow_id, "n")
    return world, env


async def _triggers(world: World) -> dict[str, Any]:
    async with world.sm() as s:
        rows = await workflow_triggers.list_triggers(s, workflow_id=world.workflow_id)
    return {r.trigger_key: r for r in rows}


async def test_republishing_an_unchanged_draft_wakes_a_paused_poll_and_reseeds_a_schedule(
    db_session: AsyncSession,
) -> None:
    """D1: no new version, but the publish still does what it did for the triggers."""
    world, env = await _republish_world(db_session)
    async with world.sm.begin() as s:
        await s.execute(
            update(WorkflowTrigger)
            .where(WorkflowTrigger.trigger_key == "rows")
            .values(enabled=False, state={"paused": "source_changed", "digest": "d"})
        )
        await s.execute(
            update(WorkflowTrigger)
            .where(WorkflowTrigger.trigger_key == "daily")
            .values(next_fire_at=None)
        )
    first = (await service.get(env, world.workflow_id)).live_version
    before = await _triggers(world)
    assert not before["rows"].enabled and before["daily"].next_fire_at is None, before
    live = (await service.publish(env, world.workflow_id, "again")).live_version
    assert live == first, "no new version"
    after = await _triggers(world)
    assert after["rows"].enabled, "the paused poll is woken"
    assert "paused" not in after["rows"].state, after["rows"].state
    assert after["daily"].next_fire_at is not None, "the schedule is reseeded"


async def _editor(db_session: AsyncSession, world: World, env: Env) -> Env:
    """`env` as another linked person with the editor role."""
    tenant = await tenants.get_tenant(db_session, world.tenant_id)
    assert tenant is not None
    other = await make_account(db_session, tenant=tenant)
    await make_platform_principal(
        db_session, platform="discord", external_id="U2", tenant=tenant, account=other
    )
    await workflows_store.update_settings(
        db_session, tenant_id=tenant.id, workflow_id=world.workflow_id, visibility="shared"
    )
    await workflows_store.set_access(
        db_session, tenant_id=tenant.id, workflow_id=world.workflow_id, role="editor",
        granted_by=world.owner, account_id=other.id,
    )  # fmt: skip
    await db_session.commit()
    return replace(env, who=Who(world.tenant_id, other.id))


async def _publish_change(env: Env, world: World, change: dict[str, Any]) -> tuple[Any, list[Any]]:
    """Publish the live spec with `change`: its version row and live grants."""
    draft = await service.get_draft(env, world.workflow_id)
    spec = draft.spec | change
    await service.save_draft(env, world.workflow_id, base_revision=draft.revision, spec=spec)
    number = (await service.publish(env, world.workflow_id, "n")).live_version
    assert number is not None
    async with world.sm() as s:
        row = await workflows_store.get_version(
            s, tenant_id=world.tenant_id, workflow_id=world.workflow_id, number=number
        )
        grants = await workflow_runs.live_grants(s, workflow_id=world.workflow_id, version=number)
    return row, grants


SEND = {"kind": "action", "tool": "gmail/send_message", "args": {"to": "${{ inputs.to }}"}}
#: A write of the maker's, steered by data an editor may change.
SENDS: dict[str, Any] = {
    "start": "a",
    "nodes": {"a": {**SEND, "next": "f"}, "f": {"kind": "finish"}},
    "inputs": {"type": "object", "properties": {"to": {"type": "string", "default": "a@x.com"}}},
    "triggers": [{"id": "daily", "kind": "schedule", "cron": "0 9 * * *", "with": {"to": "b"}}],
}


async def test_an_editor_changing_only_data_keeps_the_publisher_and_their_approvals(
    db_session: AsyncSession,
) -> None:
    world, env = await _republish_world(db_session)
    env = replace(env, agents=agents_with({"helper": ["gmail/send_message"]}))
    editor = await _editor(db_session, world, env)
    first, given = await _publish_change(env, world, SENDS)
    approved = {("unattended_write", world.owner), ("untrusted_waiver", world.owner)}
    assert {(g.kind, g.approved_by_account_id) for g in given} == approved, given
    daily = {"id": "daily", "kind": "schedule", "cron": "0 7 * * 1", "with": {"to": "c"}}
    row, kept = await _publish_change(editor, world, {"triggers": [daily]})
    assert row.number == first.number + 1
    assert (row.published_by_account_id, row.maker_account_id) == (
        editor.who.account_id, world.owner,
    ), "who edited, and whose access it runs with"  # fmt: skip
    assert {(g.kind, g.approved_by_account_id) for g in kept} == approved, kept


@pytest.mark.parametrize(
    "change",
    [
        {"nodes": {"a": {**SEND, "args": {"to": "me@x.com"}, "next": "f"}, "f": FLOW["f"]}},
        {"triggers": [*SENDS["triggers"], {"id": "go", "kind": "manual"}]},
    ],
    ids=["step", "trigger"],
)
async def test_an_editor_changing_a_step_runs_it_as_themself_with_their_own_approvals(
    db_session: AsyncSession, change: dict[str, Any]
) -> None:
    """Nobody's change to a step may run with another person's access."""
    world, env = await _republish_world(db_session)
    env = replace(env, agents=agents_with({"helper": ["gmail/send_message"]}))
    editor = await _editor(db_session, world, env)
    await _publish_change(env, world, SENDS)
    row, grants = await _publish_change(editor, world, change)
    me = editor.who.account_id
    assert (row.published_by_account_id, row.maker_account_id) == (me, me)
    assert {g.approved_by_account_id for g in grants} == {me}, grants
    assert "unattended_write" in {g.kind for g in grants}, grants


async def test_a_publish_over_a_version_missing_an_approval_takes_it_over(
    db_session: AsyncSession,
) -> None:
    """An unchanged publish by another editor leaves the live version, unless it lacks an
    approval: then they give it, and it runs as them."""
    world, env = await _republish_world(db_session)
    env = replace(env, agents=agents_with({"helper": ["gmail/send_message"]}))
    editor = await _editor(db_session, world, env)
    first, (grant, *_) = await _publish_change(env, world, SENDS)
    same, _ = await _publish_change(editor, world, {})
    assert (same.number, same.maker_account_id) == (first.number, world.owner)
    async with world.sm.begin() as s:
        await workflow_runs.revoke_grant(s, grant.id, "test")
    taken, grants = await _publish_change(editor, world, {})
    assert (taken.number, taken.maker_account_id) == (first.number + 1, editor.who.account_id)
    assert {g.approved_by_account_id for g in grants} == {editor.who.account_id}


def test_only_a_schedules_data_and_input_defaults_are_not_a_step_change() -> None:
    base = FLOW_SPEC | SENDS
    daily = SENDS["triggers"][0]
    prop = {"type": "string", "default": "a@x.com"}

    def same(**change: Any) -> bool:
        return same_steps(parse_spec(base), parse_spec(base | change))

    def inputs(**change: Any) -> dict[str, Any]:
        return {"type": "object", "properties": {"to": prop | change}}

    assert same(triggers=[daily | {"with": {"to": [1]}, "cron": "1 * * * *", "timezone": "UTC"}])
    assert same(inputs=inputs(default="z@x.com"))
    for change in (
        {"triggers": [daily | {"catch_up": "skip"}]},
        {"triggers": [daily | {"id": "other"}]},
        {"triggers": [{"id": "daily", "kind": "webhook"}]},
        {"triggers": []},
        {"inputs": inputs(description="x")},
        {"inputs": inputs() | {"required": ["to"]}},
        {"name": "Other"},
        {"limits": {"budget_usd": 9}},
        {"defaults": {"agent": "other"}},
        {"nodes": {**SENDS["nodes"], "f": {"kind": "finish", "title": "x"}}},
    ):
        assert not same(**change), change


async def test_changed_tools_still_publish_a_new_version(db_session: AsyncSession) -> None:
    """D1: only a repeat of the same spec and the same pinned tools is a no-op."""
    world, env = await _republish_world(db_session)
    wider = replace(env, agents=agents_with({"helper": ["notes/list_rows", "notes/add"]}))
    first = (await service.get(env, world.workflow_id)).live_version
    again = await service.publish(wider, world.workflow_id, "n")
    assert again.live_version == (first or 0) + 1, (first, again.live_version)


async def test_a_called_workflow_the_publisher_cannot_see_is_not_read(
    db_session: AsyncSession,
) -> None:
    """X21: publish reads no field of a private child, nor names it."""
    world = await make_world(db_session, FLOW, "a", home="111")
    tenant = await tenants.get_tenant(db_session, world.tenant_id)
    other = await make_account(db_session, tenant=tenant)
    spec: dict[str, Any] = {"schema": "daimon.workflow/v1", "name": "Secret", "start": "a"}
    spec |= {"nodes": FLOW, "triggers": [{"id": "go", "kind": "call"}]}
    child = await workflows_store.create_workflow(
        db_session, tenant_id=world.tenant_id, owner_account_id=other.id, name="Secret", spec=spec
    )
    await db_session.commit()
    nodes = {"x": {"kind": "workflow", "workflow": str(child.id), "next": "f"}, "f": FLOW["f"]}
    parent = {"schema": "daimon.workflow/v1", "name": "T", "start": "x", "nodes": nodes}
    who = Who(world.tenant_id, world.owner, admin=False)
    env = Env(world.sm, world.settings, who, NOW, agents_with({"helper": []}))
    checked = await service.validate(env, world.workflow_id, parent)
    problems = [*checked.errors, *checked.warnings]
    assert ("x", "run_as_not_allowed") in {(p.node, p.code) for p in problems}, problems
    assert all("Secret" not in p.message for p in problems), problems


async def test_a_place_reads_its_spec_home_not_the_stored_column(db_session: AsyncSession) -> None:
    """X04: a test or in-flight run's spec moved home; its checks read that home."""
    world = await make_world(db_session, FLOW, "a", home="111")
    async with world.sm() as session:
        flow = await workflows_store.get_workflow(
            session, tenant_id=world.tenant_id, workflow_id=world.workflow_id
        )
    assert flow is not None and flow.home_channel_id == "111"
    spec = parse_spec(flow.draft_spec | {"home": {"channel": "222"}})
    place = preflight.Place(world.tenant_id, flow, spec, 1, "test", world.owner)
    assert place.workflow.home_channel_id == "222"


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


async def test_a_sealed_or_own_tool_spec_publishes_only_where_it_can_run(
    db_session: AsyncSession,
) -> None:
    window = {"channels": ["111"], "since": "2026-01-01T00:00:00Z", "until": "2026-01-02T00:00:00Z"}
    read = {"kind": "action", "tool": "daimon-mcp/read_window", "args": window, "next": "done"}
    nodes = {"a": read, "done": {"kind": "finish"}}
    sealed = {"sealed": True, "visibility": "private"}
    world = await make_world(db_session, nodes, "a", home="111", spec_fields=sealed)

    async def codes(env: Env) -> list[str]:
        draft = await service.get_draft(env, world.workflow_id)
        return [p.code for p in (await service.validate(env, world.workflow_id, draft.spec)).errors]

    owner = _env(world)
    assert "own_tools_unserved" in await codes(owner), "no own server, no own-tool step"
    mcp = world.settings.mcp.model_copy(
        update={"public_url": "https://daimon.example.com/mcp", "jwt_secret": SecretStr("k" * 32)}
    )
    served = replace(owner, settings=world.settings.model_copy(update={"mcp": mcp}))
    assert not {"own_tools_unserved", "sealed"} & set(await codes(served))
    private = mcp.model_copy(update={"public_url": "https://10.0.0.5/mcp"})
    unserved = replace(owner, settings=world.settings.model_copy(update={"mcp": private}))
    assert "own_tools_unserved" in await codes(unserved), "a private address is not served"
    admin = replace(served, who=Who(world.tenant_id, uuid.uuid4(), admin=True))
    assert "sealed" in await codes(admin), "a sealed workflow runs as its owner, so they publish"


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


def test_what_a_step_goes_without_is_worded_for_one_or_several() -> None:
    one = service.lost_message("write", "Google", ["crm"])
    assert one.endswith("goes without crm. Move the step to a channel on Anthropic to keep it.")
    many = service.lost_message("write", "Google", ["crm", "its skills"])
    assert many.endswith(
        "without crm, its skills. Move the step to a channel on Anthropic to keep them."
    )


async def test_a_limit_over_the_deployment_cap_warns(db_session: AsyncSession) -> None:
    """C6: publish holds a spec's limits to the deployment's caps, as each run does."""
    world = await make_world(db_session, FLOW, "a", home="111")
    held = world.settings.workflows.model_copy(update={"max_steps": 10})
    settings = world.settings.model_copy(update={"workflows": held})
    spec = FLOW_SPEC | {"limits": {"max_steps": 20}}
    checked = await service.validate(_env(world, settings=settings), world.workflow_id, spec)
    assert "over_cap" in [p.code for p in checked.warnings], checked.warnings


async def test_a_for_each_waiver_published_before_grants_keeps_running(
    db_session: AsyncSession,
) -> None:
    """X10: a version that never held an outside-input grant was published before one was
    asked, so it runs; one whose grant was revoked does not."""
    do = {"kind": "agent", "agent": "helper", "instructions": "Do", "untrusted_waiver": "ok"}
    nodes = {
        "each": {"kind": "for_each", "items": "${{ inputs.rows }}", "do": do, "next": "f"},
        "f": {"kind": "finish"},
    }
    inputs = {"type": "object", "properties": {"rows": {"type": "array"}}}
    world = await make_world(db_session, nodes, "each", spec_fields={"inputs": inputs})

    async def missing() -> str | None:
        async with world.sm() as session:
            flow = await workflows_store.get_workflow(
                session, tenant_id=world.tenant_id, workflow_id=world.workflow_id
            )
            assert flow is not None and flow.live_version is not None
            spec = parse_spec(flow.draft_spec)
            return await preflight.missing_grant(
                session, flow, flow.live_version, spec, 5.0, world.settings.tool_safety
            )

    with capture_logs() as logs:
        assert await missing() is None, "published before the grant was asked"
    assert any(e.get("rule") == "waiver_before_grants" for e in logs), logs
    assert await world.grant_all() == ["untrusted_waiver"]
    async with world.sm.begin() as session:
        held = await workflow_runs.live_grants(session, workflow_id=world.workflow_id, version=1)
        await workflow_runs.revoke_grant(session, held[0].id, "test")
    assert await missing() == "each", "a revoked grant is not grandfathered"


async def test_a_request_filed_under_another_waiver_pin_is_refused_as_stale(
    db_session: AsyncSession,
) -> None:
    """An approval publishes exactly what the request named: a request whose workflow waiver
    covered other writers than the spec does today is refused, not granted a pin that never
    holds."""
    send = {
        "kind": "agent",
        "agent": "helper",
        "instructions": "Reply",
        "inputs": {"to": "${{ inputs.to }}"},
        "writes": {"gmail/send_message": "allow"},
    }
    nodes = {"send": {**send, "next": "f"}, "f": {"kind": "finish"}}
    inputs = {"type": "object", "properties": {"to": {"type": "string"}}, "required": ["to"]}
    fields = {"untrusted_waiver": "Replies only to who wrote in.", "inputs": inputs}
    world = await make_world(db_session, nodes, "send", spec_fields=fields)
    env = _env(world, agents_with({"helper": ["gmail/send_message"]}))
    draft = await service.get_draft(env, world.workflow_id)
    grants = [g.model_dump() for g in draft.validation.grants]
    assert any(g["kind"] == "untrusted_waiver" and g["pin"] for g in grants), grants
    stale = [g | {"pin": "other"} if g["pin"] else g for g in grants]
    async with world.sm.begin() as session:
        request = await publish_requests.open_request(
            session,
            tenant_id=world.tenant_id,
            workflow_id=world.workflow_id,
            revision=1,
            spec=draft.spec,
            note="",
            grants=stale,
            requested_by=world.owner,
        )
    with pytest.raises(service.Refused, match="changed since it was asked"):
        await service.decide_publish_request(env, request.id, approve=True, comment=None)


async def test_a_step_picks_any_model_its_agents_own_lane_offers(
    db_session: AsyncSession, monkeypatch: pytest.MonkeyPatch
) -> None:
    """With no channel revision the lane runs the agent's own preference; a step on it may
    pick another model that provider offers, as the run takes it, and none it doesn't."""
    for key in KEYS:
        monkeypatch.setenv(key, "set")
    gemini = selectable_models("gemini")
    world, _ = await _republish_world(db_session)
    await agent_backends.put_revision(
        db_session, tenant_id=world.tenant_id, agent_id=uuid.uuid4(), local=1, backend="gemini",
        digest="d", previous_local=None, agent_name="helper", preview_digest="p", model=gemini[0],
    )  # fmt: skip
    await db_session.commit()
    spec = FLOW_SPEC | {"nodes": {**FLOW, "a": {**STEP, "model": gemini[1]}}}
    errors = (await service.validate(_env(world), world.workflow_id, spec)).errors
    assert errors == [], errors
    unoffered = FLOW_SPEC | {"nodes": {**FLOW, "a": {**STEP, "model": "gemini-0-none"}}}
    errors = (await service.validate(_env(world), world.workflow_id, unoffered)).errors
    assert {(p.node, p.code) for p in errors} == {("a", "model_unavailable")}, errors
