"""Self-hosted runtime preflight: the setup row and offered model, refused before any I/O."""

import uuid
from types import SimpleNamespace

import pytest
from daimon.core.stores.domain import SelfHostedSetupRow
from daimon.core.turn.errors import AdmissionDenied
from daimon.core.turn.selfhosted_deployment import build_selfhosted_runtime
from mux.errors import ScopeViolation

from .test_selfhosted_host import REVISION, SCOPE

SETUP = SelfHostedSetupRow(
    tenant_id=uuid.UUID(SCOPE.tenant_id),
    environment_id="sh_env_test",
    agent_id="sh_agent_test",
    harness_origin="https://harness",
    auth_ref="DAIMON_SELFHOSTED__HARNESS_TOKEN_TEST",
    default_model="gpt-6-luna",
)


def facts(**turn):
    class NoDependencies:
        def __getattr__(self, name):
            raise AssertionError("preflight must refuse before touching runtime dependencies")

    return SimpleNamespace(
        admission=SimpleNamespace(
            backend_revision=REVISION,
            backend_revision_origin="channel",
            shared_owner=None,
            agent=SimpleNamespace(id="sh_agent_test"),
            environment=SimpleNamespace(id="sh_env_test"),
            selfhosted_harness_id="sh_agent_test",
        ),
        scope=SCOPE,
        platform="slack",
        thread_id="thread",
        target_spec=None,
        selfhosted=SimpleNamespace(
            **({"setup": SETUP, "model": SimpleNamespace(id=REVISION.model)} | turn)
        ),
        deps=NoDependencies(),
    )


@pytest.fixture
def reached(monkeypatch):
    """Preflight passed: the runtime goes on to read deployment settings."""

    class Reached(Exception):
        pass

    def stop():
        raise Reached

    monkeypatch.setattr("daimon.core.config.load_settings", stop)
    return Reached


@pytest.mark.parametrize("case", ["unprepared", "other_model", "foreign_setup"])
def test_a_turn_without_its_own_offered_model_refuses_before_io(case):
    request = facts()
    if case == "unprepared":
        request.selfhosted = None
    elif case == "other_model":
        request.selfhosted.model = SimpleNamespace(id="another-model")
    else:
        request.selfhosted.setup = SETUP.model_copy(update={"tenant_id": uuid.uuid4()})
    with pytest.raises(AdmissionDenied, match="backend_unsupported"):
        build_selfhosted_runtime(request)


@pytest.mark.parametrize("agent", ["sh_agent_other", "dm_agent_other", "agent_claude"])
def test_a_channel_pin_serves_every_other_agents_own_spec(reached, agent):
    """Any agent but the harness's runs its own source on a channel's pin, in any environment."""
    request = facts()
    request.admission.agent = SimpleNamespace(id=agent)
    request.admission.environment = SimpleNamespace(id="sh_env_other")
    request.target_spec = object()
    with pytest.raises(reached):
        build_selfhosted_runtime(request)


def test_a_channel_pin_on_another_agent_needs_its_spec():
    request = facts()
    request.admission.agent = SimpleNamespace(id="sh_agent_other")
    with pytest.raises(AdmissionDenied, match="backend_unsupported"):
        build_selfhosted_runtime(request)


def test_a_channel_turn_runs_only_the_setups_harness_agent():
    """The setup changed under the turn: its harness agent is another one now."""
    request = facts()
    request.admission.selfhosted_harness_id = "sh_agent_old"
    request.admission.agent = SimpleNamespace(id="sh_agent_old")
    with pytest.raises(ScopeViolation):
        build_selfhosted_runtime(request)


def test_a_channel_turn_runs_only_the_setups_environment():
    request = facts()
    request.admission.environment = SimpleNamespace(id="sh_environment_other")
    with pytest.raises(ScopeViolation):
        build_selfhosted_runtime(request)


def test_a_channel_turn_on_its_setup_passes_preflight(reached):
    with pytest.raises(reached):
        build_selfhosted_runtime(facts())


def test_an_agent_turn_needs_its_own_spec():
    request = facts()
    request.admission.backend_revision_origin = "agent"
    with pytest.raises(AdmissionDenied, match="backend_unsupported"):
        build_selfhosted_runtime(request)


@pytest.mark.parametrize("shared", [False, True], ids=["caller", "shared"])
def test_an_agent_turn_serves_its_spec_without_a_runtime_row(reached, shared):
    """As OpenAI's, an agent's own copy also runs in a shared thread, as its owner."""
    request = facts()
    request.admission.backend_revision_origin = "agent"
    request.admission.agent = SimpleNamespace(id="agent_source")
    request.admission.shared_owner = uuid.uuid4() if shared else None
    request.target_spec = object()
    with pytest.raises(reached):
        build_selfhosted_runtime(request)


def test_host_policy_keeps_stricter_agent_and_operator_rules():
    from daimon.core.tool_safety import ToolSafetyPolicy
    from daimon.core.turn.selfhosted_deployment import host_tool_policy, merge_tool_policy

    host = host_tool_policy(
        ToolSafetyPolicy(enabled=True, denied=("reports/delete_report",)),
        ("reports",),
        asks_before_publishing=False,
        rule_tools=frozenset(),
    )
    merged = merge_tool_policy(
        {"reports/delete_report": "auto", "reports/read_report": "deny"}, host
    )
    assert merged["reports/delete_report"] == "deny"
    assert merged["reports/read_report"] == "deny"
    assert merged["reports/*"] == "ask"
    assert merged["daimon-mcp/add_skill"] == "ask"
    assert (
        merge_tool_policy({"reports/write": "auto"}, {"reports/*": "deny"})["reports/write"]
        == "deny"
    )


def test_a_signed_servers_calls_are_asked_by_daimons_card_alone():
    from daimon.core.turn.selfhosted_deployment import merge_tool_policy

    merged = merge_tool_policy(
        {"records/drop": "deny", "records/write": "ask"},
        {"records/*": "ask", "reports/*": "ask"},
        carded={"records"},
    )
    assert merged == {
        "records/drop": "deny",
        "records/write": "auto",
        "records/*": "auto",
        "reports/*": "ask",
    }


def test_host_policy_asks_publishing_and_rule_tools():
    from daimon.core.tool_safety import PUBLISH_TOOLS, ToolSafetyPolicy
    from daimon.core.turn.selfhosted_deployment import host_tool_policy

    host = host_tool_policy(
        ToolSafetyPolicy(enabled=False),
        (),
        asks_before_publishing=True,
        rule_tools=frozenset({"memory_write"}),
    )
    asked = {"artifact_publish", "call_tool", "memory_write", *PUBLISH_TOOLS}
    assert {name: host["daimon-mcp/" + name] for name in asked} == dict.fromkeys(asked, "ask")


@pytest.mark.parametrize("server", ["reports", "daimon-mcp"])
def test_with_tool_safety_off_no_agent_rule_asks_so_the_harness_asks_what_claude_does(
    server: str,
):
    """Agent rules apply only with tool safety on, on every backend: an `ask` rule decides
    nothing with it off, so the harness policy cannot drop one. What still asks, confirmed
    and publish tools, pauses in the harness too."""
    from daimon.core.tool_safety import (
        CONFIRMED_DAIMON_TOOLS,
        PUBLISH_TOOLS,
        ResolvedAgentToolRule,
        ToolCall,
        ToolSafetyPolicy,
        decide_tool_call,
    )
    from daimon.core.turn.selfhosted_deployment import host_tool_policy

    off = ToolSafetyPolicy(enabled=False, agent_rules=True)
    call = ToolCall(tool_use_id="t", server_name=server, tool_name="memory_write")
    verdict = decide_tool_call(
        off,
        call,
        attended=True,
        trusted_servers=frozenset({"daimon-mcp"}),
        agent_rule=ResolvedAgentToolRule(rule="ask"),
    )
    assert (verdict.outcome, verdict.reason) == ("allow", "disabled")
    host = host_tool_policy(off, ("reports",), asks_before_publishing=True, rule_tools=frozenset())
    assert {key for key, value in host.items() if value == "ask"} == {
        "daimon-mcp/" + name
        for name in ("artifact_publish", "call_tool", *CONFIRMED_DAIMON_TOOLS, *PUBLISH_TOOLS)
    }


@pytest.mark.parametrize("kind", ["plain", "isolated agent", "bundle"])
async def test_a_bundle_conversations_turn_gets_no_other_skill_helper_or_mcp_credential(
    monkeypatch, tmp_path, kind
):
    """Its target is already isolated (`prepare_source`); the runtime adds no platform,
    feature or place skill, no helper workers and no MCP credential. An isolated agent's
    conversation started without a bundle gets them all, as a plain one does, but its
    credential is marked for the few tools it has."""
    from dataclasses import replace
    from datetime import UTC, date, datetime, timedelta
    from decimal import Decimal

    from daimon.core.config import McpSettings, Settings
    from daimon.core.features.snapshot import FeaturePlace, FeatureSnapshot
    from daimon.core.pricing import ProviderPrice
    from daimon.core.selfhosted_models import OfferedModel, SelfhostedTurnSetup
    from daimon.core.stores import selfhosted_resources
    from daimon.core.stores.domain import ChannelSkillRow
    from daimon.core.turn import selfhosted_tools
    from daimon.core.turn.persistence import current_persistence
    from daimon.core.turn.prepare import ProviderPreparationRequest
    from daimon.core.turn.selfhosted_tools import TurnTools
    from daimon.testing.turn_fakes import deps_for
    from mux.contracts.extensions import ExtensionConfig
    from mux.contracts.ids import ModelRef, Revision
    from mux.contracts.resources import Agent, AgentSpec, Environment, EnvironmentSpec
    from mux.state.memory import MemoryStateStore
    from pydantic import SecretStr

    from .conformance_support import ACCOUNT, TENANT, admission
    from .test_selfhosted_host import agent_chat_request

    now = datetime.now(UTC)
    spec = AgentSpec(name="test", model=ModelRef(provider="selfhosted", id="gpt-6-luna"))
    harness = ExtensionConfig(
        namespace="selfhosted.environment",
        version=1,
        value={"harness_url": "https://harness", "auth_ref": SETUP.auth_ref},
    )

    class Records:
        def __init__(self, _sessionmaker):
            pass

        async def retrieve(self, _scope, ref):
            common = dict(ref=ref, revision=Revision(local=1), created_at=now)
            if ref.kind == "agent":
                return Agent(**common, spec=spec)
            return Environment(**common, spec=EnvironmentSpec(name="test", native_config=harness))

    built, minted, sent = [], [], []
    offline = Settings(database={"url": "postgresql+asyncpg://offline/none"}, _env_file=None)

    def build_turn_tools(**kwargs):
        built.append(kwargs)
        return TurnTools(mcp_servers=(), skills=())

    async def bundles(*_args, **_kwargs):
        return {}

    async def channel_skills(*_args, **_kwargs):
        return [
            ChannelSkillRow(
                tenant_id=TENANT, platform="slack", channel_id="C1", skill_id="channel-note",
                version="v1", name="channel-note", owner_agent_name=None,
                added_by_account_id=None, added_at=now,
            )
        ]  # fmt: skip

    async def mint(*_args, **kwargs):
        minted.append(kwargs["isolated"])
        raise LookupError("minted")

    async def admit_usage(**_kwargs):
        return None

    async def replay_cursor(*_args, **_kwargs):
        return 0

    class Harness:
        def __init__(self, *_args, **_kwargs):
            pass

        async def request(self, method, path, **kwargs):
            sent.append(kwargs["mcp_authorization"])
            return {}

    for target, name, value in (
        (selfhosted_resources, "SelfHostedAgents", Records),
        (selfhosted_resources, "SelfHostedEnvironments", Records),
        (selfhosted_tools, "build_turn_tools", build_turn_tools),
        (selfhosted_tools, "load_turn_skill_bundles", bundles),
        (selfhosted_tools, "mint_turn_mcp_authorization", mint),
        ("daimon.core.stores.channel_skills", "list_channel_skills", channel_skills),
        ("daimon.core.selfhosted_usage", "admit_selfhosted_usage", admit_usage),
        ("daimon.core.stores.selfhosted_usage", "replay_cursor", replay_cursor),
        ("daimon.core.helpers", "copies_as_workers", lambda _admission: True),
        ("daimon.core.turn.selfhosted_deployment", "DirectTransport", Harness),
        ("daimon.core.config", "load_settings", lambda: offline),
    ):
        if isinstance(target, str):
            monkeypatch.setattr(f"{target}.{name}", value)
        else:
            monkeypatch.setattr(target, name, value)
    monkeypatch.setenv(SETUP.auth_ref, "offline")
    asked, metadata = agent_chat_request(kind)
    isolated = kind == "bundle"
    agent = admission().agent
    admitted = replace(
        admission(),
        backend_revision=REVISION,
        backend_revision_origin="agent",
        request=asked,
        agent=agent.model_copy(update={"metadata": {**(agent.metadata or {}), **metadata}}),
        features=FeatureSnapshot(FeaturePlace(TENANT, "slack"), 1, {}),
    )
    (tmp_path / "skills").mkdir()
    (tmp_path / "skills" / "retired.txt").write_text("gone\n")
    deps = replace(
        deps_for(None, None),
        defaults_root=tmp_path,
        mcp=McpSettings(public_url="https://mcp.example/mcp", jwt_secret=SecretStr("s" * 32)),
        state_store=MemoryStateStore(),
    )
    price = ProviderPrice(
        provider="selfhosted", model="gpt-6-luna", checked_on=date(2026, 1, 1),
        input=Decimal(1), output=Decimal(1), cache_read=Decimal(0),
    )  # fmt: skip
    model = OfferedModel(
        id="gpt-6-luna", name="Luna", provider="test", context_window=None,
        max_output_tokens=None, input=frozenset({"text"}), supports=frozenset({"tools"}),
        price=price, request_usd=Decimal(0), price_source="reported", fetched_at=now,
    )  # fmt: skip
    request = ProviderPreparationRequest(
        deps, admitted, SCOPE, TENANT, "slack", "caller", "thread", ACCOUNT, True, None, None,
        now + timedelta(seconds=60), lambda: datetime.now(UTC),
        target_spec=spec, selfhosted=SelfhostedTurnSetup(setup=SETUP, model=model),
    )  # fmt: skip
    runtime = build_selfhosted_runtime(request)
    await runtime.session_plan(request)

    [tools] = built
    assert tools["retired_skills"] == {"gone"}, "the defaults tree says what it retired"
    others = tools["platform_skills"], tools["channel_skills"]
    assert (others == ((), [])) is isolated, "no platform, feature or place skill"
    assert runtime.workers is None, "an agent's chat turn is no person's reply: no workers"

    class Active:
        binding = type("Binding", (), {"id": "binding"})

        def check_session(self, *_args):
            pass

    token = current_persistence.set(Active())
    try:
        transport = runtime.transport_factory(REVISION, SCOPE)
        call = transport.request(
            "POST", "/v0/turns", session_id="s", after_seq=0, body={"turn_id": "t"}
        )
        if isolated:
            await call
        else:
            with pytest.raises(LookupError):
                await call
    finally:
        current_persistence.reset(token)
    assert (minted, sent) == (([], [None]) if isolated else ([kind != "plain"], [])), (
        "no MCP credential for a bundle, and an isolated agent's says that it is one"
    )
