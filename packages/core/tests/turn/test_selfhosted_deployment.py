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


@pytest.mark.parametrize("resource", ["agent", "environment"])
def test_a_channel_turn_runs_only_the_setups_agent_and_environment(resource):
    request = facts()
    setattr(request.admission, resource, SimpleNamespace(id=f"sh_{resource}_other"))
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


def test_host_policy_asks_publishing_and_rule_tools():
    from daimon.core.tool_safety import PUBLISH_TOOLS, ToolSafetyPolicy
    from daimon.core.turn.selfhosted_deployment import host_tool_policy

    host = host_tool_policy(
        ToolSafetyPolicy(enabled=False),
        (),
        asks_before_publishing=True,
        rule_tools=frozenset({"memory_write"}),
    )
    asked = {"call_tool", "memory_write", *PUBLISH_TOOLS}
    assert {name: host["daimon-mcp/" + name] for name in asked} == dict.fromkeys(asked, "ask")


@pytest.mark.parametrize("server", ["reports", "daimon-mcp"])
def test_with_tool_safety_off_no_rule_or_override_asks_so_the_harness_asks_what_claude_does(
    server: str,
):
    """Rules and approval overrides apply only with tool safety on, on every backend: an
    `ask` rule decides nothing with it off, so the harness policy cannot drop one. What
    still asks, confirmed and publish tools, pauses in the harness too."""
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
        "daimon-mcp/" + name for name in ("call_tool", *CONFIRMED_DAIMON_TOOLS, *PUBLISH_TOOLS)
    }
