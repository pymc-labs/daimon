"""Actual configuration edges refuse reserved references before credential/client I/O."""

from __future__ import annotations

import json
import os
import traceback
import uuid
from pathlib import Path
from unittest.mock import Mock

import pytest
from daimon.core.config import Settings, load_settings, load_turn_settings
from daimon.core.host_calls import gate_path
from daimon.core.mcp_server_url import GITHUB_COPILOT_MCP_URL, github_router_url
from daimon.core.provider_routine import routine_scope_thread
from daimon.core.turn.gemini_deployment import GeminiPlan
from daimon.core.turn.openai_deployment import OpenAIDeployment
from daimon.core.turn.runtime_manifest import (
    ApiKeyEnvironment,
    ProviderRuntimeConfigurationError,
    validate_configured_runtime_manifest,
)
from mux.profiles import PROFILES
from pydantic import TypeAdapter, ValidationError


def _settings(**fields: object) -> Settings:
    return Settings(
        database={"url": "postgresql+asyncpg://offline/unused"}, _env_file=None, **fields
    )


PREFIXES = ("OPENAI_", "ANTHROPIC_", "GOOGLE_", "GEMINI_")


def settings_env(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("DAIMON_DATABASE__URL", "postgresql+asyncpg://offline/unused")
    monkeypatch.setenv("DAIMON_ANTHROPIC__API_KEY", "offline-settings-required-value")
    monkeypatch.setenv("DAIMON_TURN__CHANNEL_BACKENDS", "true")


@pytest.mark.parametrize("loader", [load_settings, load_turn_settings])
@pytest.mark.parametrize("prefix", PREFIXES)
@pytest.mark.parametrize("case", ["upper", "lower", "mixed"])
def test_actual_settings_load_refuses_reserved_reference_without_secret_lookup(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, loader, prefix: str, case: str
) -> None:
    settings_env(monkeypatch)
    prefix = prefix if case == "upper" else prefix.lower() if case == "lower" else prefix.title()
    reference = prefix + "CHANNEL_KEY"
    path = tmp_path / "manifest.json"
    # This checks reference policy only. Provider plan/scope validation stays at admission.
    path.write_text(json.dumps([{"api_key_env": reference}]))
    monkeypatch.setenv("DAIMON_TURN__PROVIDER_RUNTIME_FILE", str(path))
    original = os.environ.get

    def get(name, default=None):
        if name == reference:
            raise AssertionError("configuration read a credential value")
        return original(name, default)

    monkeypatch.setattr(os.environ, "get", get)
    with pytest.raises(ProviderRuntimeConfigurationError) as refused:
        loader(_env_file=None)
    assert refused.value.reason == "reserved_key_reference"
    assert "DAIMON_CHANNEL_OPENAI_KEY" in str(refused.value)
    assert reference not in str(refused.value)


def plan(provider: str, key: str, tmp_path: Path) -> dict[str, object]:
    common: dict[str, object] = {
        "profile": "openai.persistent_workspace" if provider == "openai" else "gemini.inline_reuse",
        "tenant_id": "tenant",
        "platform": "slack",
        "channel_id": "channel",
        "account_id": "account",
        "config_digest": "digest",
        "project": "project",
        "api_key_env": key,
    }
    if provider == "openai":
        return {**common, "agent_id": "agent", "environment_id": "environment"}
    return {
        **common,
        "records_path": tmp_path / "records.sqlite",
        "holds_path": tmp_path / "holds.sqlite",
        "hold_usd": "0.01",
        "cap_usd": "0.05",
        "agent_name": "explicit-agent",
        "tools": [],
        "environment": {"name": "explicit-inline"},
    }


@pytest.mark.parametrize("provider", ["openai", "gemini"])
@pytest.mark.parametrize("prefix", PREFIXES)
def test_actual_provider_manifest_model_refuses_every_reserved_namespace(
    provider: str, prefix: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(os.environ, "get", Mock(side_effect=AssertionError("credential discovery")))
    model = OpenAIDeployment if provider == "openai" else GeminiPlan
    with pytest.raises(ProviderRuntimeConfigurationError) as refused:
        model.model_validate(plan(provider, prefix + "CUSTOM_KEY", tmp_path))
    assert refused.value.reason == "reserved_key_reference"
    assert not list(tmp_path.iterdir())


@pytest.mark.parametrize("provider", ["openai", "gemini"])
@pytest.mark.parametrize("key", ["DAIMON_CHANNEL_OPENAI_KEY", "DAIMON_CHANNEL_GEMINI_KEY"])
def test_host_scoped_references_validate_without_key_or_persistence(
    provider: str, key: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(os.environ, "get", Mock(side_effect=AssertionError("credential discovery")))
    model = OpenAIDeployment if provider == "openai" else GeminiPlan
    assert model.model_validate(plan(provider, key, tmp_path)).api_key_env == key
    assert not list(tmp_path.iterdir())


@pytest.mark.parametrize("loader", [load_settings, load_turn_settings])
def test_disabled_backends_do_not_discover_or_read_a_manifest(
    loader, monkeypatch: pytest.MonkeyPatch
) -> None:
    settings_env(monkeypatch)
    monkeypatch.setenv("DAIMON_TURN__CHANNEL_BACKENDS", "false")
    original = os.environ.get

    def get(name, default=None):
        if name == "DAIMON_TURN__PROVIDER_RUNTIME_FILE":
            raise AssertionError("inactive settings inspected runtime configuration")
        return original(name, default)

    monkeypatch.setattr(os.environ, "get", get)
    monkeypatch.setattr(Path, "open", Mock(side_effect=AssertionError("inactive manifest read")))
    settings = loader(_env_file=None)
    turn = settings.turn if loader is load_settings else settings
    assert turn.channel_backends is False


@pytest.mark.parametrize("loader", [load_settings, load_turn_settings])
def test_explicit_manifest_checks_every_row_without_looking_up_valid_keys(
    loader, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    settings_env(monkeypatch)
    path = tmp_path / "manifest.json"
    rows = [{"api_key_env": "DAIMON_CHANNEL_OPENAI_KEY"}, {"api_key_env": "GEMINI_LATE_KEY"}]
    path.write_text(json.dumps(rows))
    monkeypatch.setenv("DAIMON_TURN__PROVIDER_RUNTIME_FILE", str(path))
    with pytest.raises(ProviderRuntimeConfigurationError, match="reserved provider prefix"):
        loader(_env_file=None)
    path.write_text(json.dumps(rows[:1]))
    loader(_env_file=None)  # Neither reference needs a value during configuration.


@pytest.mark.parametrize("problem", ["missing", "malformed", "shape", "oversize"])
def test_explicit_manifest_error_is_typed_static_and_does_not_reflect_content(
    problem: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    path = tmp_path / "PRIVATE_OPERATOR_PATH.json"
    if problem == "malformed":
        path.write_text("PRIVATE_MANIFEST_CONTENT")
    elif problem == "shape":
        path.write_text('{"secret": "PRIVATE_MANIFEST_CONTENT"}')
    elif problem == "oversize":
        path.write_bytes(b" " * 1_048_577)
    monkeypatch.setenv("DAIMON_TURN__PROVIDER_RUNTIME_FILE", str(path))
    with pytest.raises(ProviderRuntimeConfigurationError) as refused:
        validate_configured_runtime_manifest()
    assert refused.value.reason == "invalid_manifest"
    rendered = "".join(traceback.format_exception(refused.value))
    assert "PRIVATE_OPERATOR_PATH" not in rendered
    assert "PRIVATE_MANIFEST_CONTENT" not in rendered


def test_absent_manifest_retains_deferred_selection_refusal(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delenv("DAIMON_TURN__PROVIDER_RUNTIME_FILE", raising=False)
    monkeypatch.setattr(Path, "open", Mock(side_effect=AssertionError("manifest discovery")))
    validate_configured_runtime_manifest()


@pytest.mark.parametrize("key", ["", "not an env name", "1KEY", "KEY=value"])
def test_existing_environment_identifier_validation_remains(key: str) -> None:
    with pytest.raises(ValidationError):
        TypeAdapter(ApiKeyEnvironment).validate_python(key)


async def test_a_counterpart_that_wont_prepare_names_its_real_error(monkeypatch):
    """Smoke a1d991fb: Gemini copies and a Flash worker were refused at
    read_preparation_counterpart's catch-all with nothing logged."""
    from types import SimpleNamespace

    from daimon.core.turn import runtime_manifest
    from daimon.core.turn.errors import AdmissionDenied
    from structlog.testing import capture_logs

    async def broken(_request):
        raise RuntimeError("catalogue read failed")

    monkeypatch.setattr(runtime_manifest, "prepare_source", broken)
    request = SimpleNamespace(
        admission=SimpleNamespace(backend_revision=SimpleNamespace(profile="gemini.inline_reuse")),
    )
    with capture_logs() as logs, pytest.raises(AdmissionDenied) as refused:
        await runtime_manifest.read_preparation_counterpart(request)  # type: ignore[arg-type]
    assert refused.value.reason == "backend_unsupported"
    # Not proven missing setup: never "isn't set up here yet".
    assert refused.value.cause == "preparation_failed"
    (named,) = [e for e in logs if e["event"] == "turn.preparation_counterpart_error"]
    assert named["profile"] == "gemini.inline_reuse" and named["transient"] is False
    (cause,) = named["causes"]
    assert cause["type"] == "RuntimeError"
    assert cause["frame"].startswith("daimon.core.turn.runtime_manifest:")
    # Fixed labels only: the exception's own text never reaches the log.
    assert "catalogue read failed" not in json.dumps(logs)


@pytest.mark.parametrize(
    "profile",
    sorted(p.profile_id for p in PROFILES.values() if gate_path(p.provider) != "native"),
)
def test_every_non_ma_profile_mounts_connectors_never_a_loss(profile: str) -> None:
    """Every OpenAI, Gemini and self-hosted profile relays each connector on Daimon's credential."""
    from daimon.core.connector_relay import harness_connectors
    from daimon.core.turn.runtime_manifest import relayed_connectors
    from daimon.core.turn.selfhosted_tools import DAIMON_MCP_AUTH_ENV, build_turn_tools
    from mux.contracts.ids import ModelRef
    from mux.contracts.resources import AgentSpec, MCPConnection, ToolSpec

    names = ("github", "linear", "notion")
    source = AgentSpec(
        name="source",
        model=ModelRef(provider="anthropic", id="m"),
        mcp_servers=tuple(MCPConnection(name=n, url=f"https://{n}.invalid/mcp") for n in names),
        tools=tuple(ToolSpec(name=n, kind="mcp_toolset") for n in names),
    )
    daimon = MCPConnection(name="daimon-mcp", url="https://d.invalid/mcp", credential_ref="turn")
    provider = PROFILES[profile].provider
    if gate_path(provider) == "in_process":
        tools = build_turn_tools(
            daimon_mcp_url=daimon.url,
            tenant_id=uuid.uuid4(),
            platform="discord",
            channel_id="c",
            agent_names=("source",),
            skill_bundles={},
            mcp_servers=source.mcp_servers or (),
            mcp_credential_bindings=(),
            single_tenant=False,
            mcp_allowed_http_hosts=(),
            agent_skills=(),
            platform_skills=(),
            channel_skills=(),
            relayed=harness_connectors(source),
        )
        mounted = [
            (s.name, s.url, s.headers_env.get("Authorization"))
            for s in tools.mcp_servers
            if s.name != daimon.name
        ]
        assert mounted == [
            (n, f"https://d.invalid/mcp/connectors/{n}", DAIMON_MCP_AUTH_ENV) for n in names
        ], "the harness mounts each connector through the relay"
        return
    relayed = relayed_connectors(
        source, daimon, provider=provider, relay_on=True, public_url=daimon.url
    )
    assert [(s.name, s.url, s.credential_ref) for s in relayed] == [
        (n, f"https://d.invalid/mcp/connectors/{n}", "turn") for n in names
    ], "each connector mounts through the relay"
    off = relayed_connectors(
        source, daimon, provider=provider, relay_on=False, public_url=daimon.url
    )
    assert off == (), "with the relay off nothing mounts"


@pytest.mark.parametrize(
    ("kind", "mounted"),
    [
        (None, [("records", "https://d.invalid/mcp/connectors/records", {})]),
        (
            "watch_report",
            [("records", "https://d.invalid/mcp/connectors/records", {"allowed_tools": ["read"]})],
        ),
        ("private_job", []),
    ],
)
def test_a_contained_private_job_mounts_no_server_of_its_agents_own(
    kind: str | None, mounted: list[object]
) -> None:
    """Its calls there are refused, so it is given no address for one."""
    from daimon.core.contained_run import ContainedRun
    from daimon.core.turn.runtime_manifest import relayed_connectors
    from mux.contracts.ids import ModelRef
    from mux.contracts.resources import AgentSpec, MCPConnection, ToolSpec

    url, relayed = "https://records.invalid/mcp", "https://d.invalid/mcp/connectors/records"
    source = AgentSpec(
        name="source",
        model=ModelRef(provider="openai", id="m"),
        mcp_servers=(MCPConnection(name="records", url=url),),
        tools=(ToolSpec(name="records", kind="mcp_toolset", permission="auto"),),
    )
    daimon = MCPConnection(name="daimon-mcp", url="https://d.invalid/mcp", credential_ref="turn")
    contained = None if kind is None else ContainedRun(
        kind, frozenset(), frozenset(), (), (("records", relayed),),
        (("records", frozenset({"read"})),), definition_urls=(("records", url),),
    )  # fmt: skip
    servers = relayed_connectors(
        source, daimon, provider="openai", relay_on=True, public_url=daimon.url,
        contained=contained, dialled={"records"},
    )  # fmt: skip
    assert [(s.name, s.url, s.tool_policy) for s in servers] == mounted


@pytest.mark.parametrize(
    "url,agents,app,thread,mounts",
    [
        ("https://d.invalid/mcp-identity/records", ["source"], False, "9001", True),
        ("https://d.invalid/mcp-identity/records", [str(uuid.UUID(int=7))], False, "9001", True),
        ("https://d.invalid/mcp-identity/records", ["source"], False, "dm:1", False),
        ("https://d.invalid/mcp-identity/records", ["other"], False, "9001", False),
        ("https://d.invalid/mcp-identity/records", [], False, "9001", False),
        ("https://d.invalid/mcp-identity/gone", ["source"], False, "9001", False),
        (GITHUB_COPILOT_MCP_URL, ["source"], False, "9001", True),
        (GITHUB_COPILOT_MCP_URL, ["source"], True, "9001", False),
        (github_router_url("https://d.invalid/mcp"), ["source"], False, "9001", False),
        (github_router_url("https://d.invalid/mcp"), ["source"], True, "9001", False),
    ],
)
async def test_a_contained_watch_mounts_only_an_address_that_can_answer(
    url: str, agents: list[str], app: bool, thread: str, mounts: bool
) -> None:
    """The live decision asks the same question of the agent's definition as it is then."""
    from typing import Any, cast

    from daimon.core.contained_run import ContainedRun
    from daimon.core.signed_server_access import dialled_servers
    from daimon.core.turn.runtime_manifest import relayed_connectors
    from mux.contracts.ids import ModelRef
    from mux.contracts.resources import AgentSpec, MCPConnection, ToolSpec

    relayed = "https://d.invalid/mcp/connectors/records"
    source = AgentSpec(
        name="source",
        model=ModelRef(provider="openai", id="m"),
        mcp_servers=(MCPConnection(name="records", url=url),),
        tools=(ToolSpec(name="records", kind="mcp_toolset", permission="auto"),),
    )
    server = {
        "name": "records", "url": "https://records.invalid/mcp", "issuer": "example",
        "audience": "records", "agents": agents,
    }  # fmt: skip
    settings = _settings(
        mcp_identity={"servers": [server]},
        github_app={"app_id": "1", "private_key": "key"} if app else {},
    )
    daimon = MCPConnection(name="daimon-mcp", url="https://d.invalid/mcp", credential_ref="turn")
    contained = ContainedRun(
        "watch_report", frozenset(), frozenset(), (), (("records", relayed),),
        (("records", frozenset({"read"})),), definition_urls=(("records", url),),
    )  # fmt: skip
    dialled = await dialled_servers(
        cast(Any, None), None, settings, source, tenant_id=uuid.UUID(int=1),
        workspace="discord:1", agent_id=uuid.UUID(int=7), agent_name="source", thread_id=thread,
        public_url=daimon.url,
    )  # fmt: skip
    servers = relayed_connectors(
        source, daimon, provider="openai", relay_on=True, public_url=daimon.url,
        contained=contained, dialled=dialled,
    )  # fmt: skip
    assert [s.url for s in servers] == ([relayed] if mounts else [])


@pytest.mark.parametrize(
    ("provider", "switch", "asks"),
    [
        ("selfhosted", "off", True),
        ("selfhosted", "on", True),
        ("openai", "on", True),
        ("openai", "off", False),
    ],
)
def test_a_self_hosted_agent_asks_before_a_gated_call_whatever_the_switch_says(
    provider: str, switch: str, asks: bool
) -> None:
    from types import SimpleNamespace
    from typing import Any, cast

    from daimon.core.config import Settings
    from daimon.core.turn.runtime_manifest import asks_before_gated_calls

    settings = Settings(
        database={"url": "postgresql+asyncpg://offline/unused"},
        features={"host_call_gate": switch},
        _env_file=None,
    )
    request = cast(Any, SimpleNamespace(answers_on=None, platform="slack"))

    assert asks_before_gated_calls(provider, settings, request) is asks


@pytest.mark.parametrize(
    ("thread_id", "changes", "eligible"),
    [
        ("room", {"hold": object()}, False),
        ("room", {"shared_owner": uuid.UUID(int=1)}, False),
        ("room", {"shared_channel": True}, False),
        ("room", {"source_shared": True}, False),
        ("room", {"source_sealed": True}, False),
        ("room", {"origin_seal_ids": {"sealed"}}, False),
        ("room", {"relay_scoped": True}, False),
        (routine_scope_thread(uuid.UUID(int=1)), {}, False),
        ("dm:owner", {}, True),
        ("dm:owner", {"dm_routine_relay": object()}, True),
    ],
)
def test_hosted_receiver_places_keep_a_stable_list(thread_id, changes, eligible):
    from types import SimpleNamespace

    from daimon.core.turn.runtime_manifest import _hosted_receiver_place

    admission = SimpleNamespace(
        **(
            {
                "hold": None,
                "shared_owner": None,
                "shared_channel": False,
                "source_shared": False,
                "source_sealed": False,
                "origin_seal_ids": frozenset(),
                "relay_scoped": False,
            }
            | changes
        )
    )
    request = SimpleNamespace(platform="discord", thread_id=thread_id, admission=admission)
    assert _hosted_receiver_place(request) is eligible
