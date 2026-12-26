"""Actual configuration edges refuse reserved references before credential/client I/O."""

from __future__ import annotations

import json
import os
import traceback
import uuid
from pathlib import Path
from unittest.mock import Mock

import pytest
from daimon.core.config import load_settings, load_turn_settings
from daimon.core.host_calls import gate_path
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


def test_openai_reserves_room_for_the_receiver_before_connectors() -> None:
    from daimon.core.turn.runtime_manifest import relayed_connectors
    from mux.contracts.ids import ModelRef
    from mux.contracts.resources import AgentSpec, MCPConnection, ToolSpec
    from mux.drivers.openai.mcp_auth import shared_intent

    names = tuple(prefix + "x" * 12 for prefix in "abcdef")
    source = AgentSpec(
        name="source",
        model=ModelRef(provider="anthropic", id="m"),
        mcp_servers=tuple(MCPConnection(name=n, url=f"https://{n}.invalid/mcp") for n in names),
        tools=tuple(ToolSpec(name=n, kind="mcp_toolset") for n in names),
    )
    root = MCPConnection(
        name="daimon-mcp", url="https://d.invalid/mcp", credential_ref="caller-mcp:" + "x" * 111
    )
    ordinary = relayed_connectors(
        source, root, provider="openai", relay_on=True, public_url=root.url
    )
    assert tuple(c.name for c in ordinary) == names

    relayed = relayed_connectors(
        source,
        root,
        provider="openai",
        relay_on=True,
        public_url=root.url,
        receivers=("data-receiver",),
    )
    assert tuple(c.name for c in relayed) == ("data-receiver", *names[:-1])
    assert relayed[0].url == f"{root.url}/connectors/data-receiver"
    assert relayed[0].credential_ref == root.credential_ref
    intent = shared_intent((root, *relayed))
    overflow = shared_intent((root, *relayed, ordinary[-1]))
    assert intent is not None and len(intent) == 512
    assert overflow is not None and len(overflow) > 512
    assert (
        relayed_connectors(
            source,
            root,
            provider="openai",
            relay_on=False,
            public_url=root.url,
            receivers=("data-receiver",),
        )
        == ()
    )


@pytest.mark.parametrize(
    ("provider", "receivers", "expected", "reports"),
    [
        ("gemini", ("pymc-data",), ("pymc_data",), ["pymc-data"]),
        ("openai", ("pymc_data",), ("pymc_data",), ["pymc_data"]),
        ("openai", ("pymc-data",), ("pymc-data", "pymc_data"), []),
        # Declared by the agent, but no toolset lists it: neither one is mounted.
        ("openai", ("unlisted",), ("pymc_data",), ["unlisted"]),
        # Gemini cannot tell these two apart, so neither is guessed.
        ("gemini", ("1-data", "mcp-1-data"), ("pymc_data",), ["1-data", "mcp-1-data"]),
        ("openai", ("data", "data"), ("data", "pymc_data"), []),
        ("gemini", ("data", "data"), ("data", "pymc_data"), []),
    ],
)
def test_a_receiver_name_conflict_keeps_the_agents_connector(
    provider: str, receivers: tuple[str, ...], expected: tuple[str, ...], reports: list[str]
) -> None:
    from daimon.core.turn.runtime_manifest import relayed_connectors
    from mux.contracts.ids import ModelRef
    from mux.contracts.resources import AgentSpec, MCPConnection, ToolSpec

    source = AgentSpec(
        name="source",
        model=ModelRef(provider="anthropic", id="m"),
        mcp_servers=(
            MCPConnection(name="pymc_data", url="https://own.invalid/mcp"),
            MCPConnection(name="unlisted", url="https://unlisted.invalid/mcp"),
        ),
        tools=(ToolSpec(name="pymc_data", kind="mcp_toolset"),),
    )
    root = MCPConnection(name="daimon-mcp", url="https://d.invalid/mcp", credential_ref="turn")
    conflicts: list[str] = []
    relayed = relayed_connectors(
        source,
        root,
        provider=provider,
        relay_on=True,
        public_url=root.url,
        receivers=receivers,
        on_name_conflict=conflicts.append,
    )
    assert tuple(c.name for c in relayed) == expected
    assert relayed[-1].url == f"{root.url}/connectors/pymc_data"
    assert conflicts == reports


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
        (routine_scope_thread(uuid.UUID(int=1)), {"unattended_room": True}, True),
        (routine_scope_thread(uuid.UUID(int=1)), {}, False),
        ("room", {"unattended_room": True, "hold": object()}, False),
        ("room", {"unattended_room": True, "origin_seal_ids": {"sealed"}}, True),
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
                "unattended_room": False,
            }
            | changes
        )
    )
    request = SimpleNamespace(platform="discord", thread_id=thread_id, admission=admission)
    assert _hosted_receiver_place(request) is eligible
