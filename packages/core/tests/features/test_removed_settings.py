"""An upgrade that still sets a removed variable starts with a warning; anything else unknown fails."""

from __future__ import annotations

import json
from collections.abc import Mapping, Sequence
from pathlib import Path

import pytest
from daimon.core.config import FeatureEnvSettings, Settings, load_settings
from daimon.core.defaults.loader import load_agent_specs
from daimon.core.features.registry import FEATURES
from daimon.core.features.removed import REMOVED_FEATURE_KEYS
from daimon.core.features.service import read_features
from daimon.core.features.snapshot import CACHE, FeaturePlace, resolve_features
from daimon.core.specs import AgentSpec
from daimon.core.stores.domain import FeatureTarget
from daimon.core.stores.feature_values import set_feature_value
from daimon.testing.factories import make_tenant
from pydantic import ValidationError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from structlog.testing import capture_logs


@pytest.fixture(autouse=True)
def _base_env(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("DAIMON_DATABASE__URL", "postgresql+asyncpg://u:p@h:5432/d")
    monkeypatch.setenv("DAIMON_ANTHROPIC__API_KEY", "sk-test")


def _variables_warned(logs: Sequence[Mapping[str, object]]) -> list[object]:
    return [
        entry["variable"] for entry in logs if entry["event"] == "settings.removed_variable_ignored"
    ]


def test_removed_keys_are_not_registered_features() -> None:
    """The removed list never overlaps the registry, or a live feature would be ignored."""
    assert not REMOVED_FEATURE_KEYS & set(FEATURES), "a removed key is still a feature"


@pytest.mark.parametrize("key", sorted(REMOVED_FEATURE_KEYS))
def test_removed_feature_variable_starts_with_a_warning_naming_it(
    key: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv(f"DAIMON_FEATURES__{key.upper()}", "on")
    with capture_logs() as logs:
        settings = load_settings(_env_file=None)
    assert key not in settings.features, "a removed key must not reach the deployment tier"
    assert _variables_warned(logs) == [f"DAIMON_FEATURES__{key.upper()}"], logs


def test_removed_feature_variable_is_tolerated_by_the_feature_writer_settings(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("DAIMON_FEATURES__STATUS_LOG", "on:locked")
    monkeypatch.setenv("DAIMON_FEATURES__PROGRESS_PLANS", "on")
    with capture_logs() as logs:
        found = FeatureEnvSettings(_env_file=None)  # pyright: ignore[reportCallIssue]
    assert found.features == {"progress_plans": "on"}, "only the registered key stays"
    assert _variables_warned(logs) == ["DAIMON_FEATURES__STATUS_LOG"], logs


def test_removed_approvals_switch_starts_with_a_warning_naming_it(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("DAIMON_TOOL_SAFETY__ALLOW_GATE_OVERRIDES", "true")
    monkeypatch.setenv("DAIMON_TOOL_SAFETY__TRUSTED_ANNOTATIONS", '["linear"]')
    with capture_logs() as logs:
        settings = load_settings(_env_file=None)
    assert settings.tool_safety.trusted_annotations == ("linear",), "other fields still apply"
    assert _variables_warned(logs) == ["DAIMON_TOOL_SAFETY__ALLOW_GATE_OVERRIDES"], logs


_BLOCK_REQUIRED = {
    "DAIMON_DISCORD": {"DAIMON_DISCORD__BOT_TOKEN": "t"},
    "DAIMON_ARTIFACTS": {
        "DAIMON_ARTIFACTS__ENDPOINT_URL": "https://s3.example.com",
        "DAIMON_ARTIFACTS__BUCKET": "b",
        "DAIMON_ARTIFACTS__ACCESS_KEY_ID": "k",
        "DAIMON_ARTIFACTS__SECRET_ACCESS_KEY": "s",
    },
}


@pytest.mark.parametrize(
    "variable",
    [
        "DAIMON_TURN__STATUS_LOG",
        "DAIMON_TURN__NATIVE_FOOTER_COST",
        "DAIMON_DISCORD__WRITERS_NONE_NOTICE",
        "DAIMON_DISCORD__UNMENTIONED_REPLY_HINT",
        "DAIMON_DISCORD__TENANT_CAP_WAITING_CARD",
        "DAIMON_ARTIFACTS__EMBED_IMAGES",
    ],
)
def test_removed_field_of_a_lenient_block_starts_with_a_warning_naming_it(
    variable: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """These blocks ignore unknown fields, so without the list the variable would vanish silently."""
    for name, value in _BLOCK_REQUIRED.get(variable.split("__")[0], {}).items():
        monkeypatch.setenv(name, value)
    monkeypatch.setenv(variable, "true")
    with capture_logs() as logs:
        load_settings(_env_file=None)
    assert variable in _variables_warned(logs), logs


@pytest.mark.parametrize(
    ("variable", "value", "warned"),
    [
        ("DAIMON_SELFHOSTED__ADMISSION_ENABLED", "true", "DAIMON_SELFHOSTED__ADMISSION_ENABLED"),
        (
            "DAIMON_SELFHOSTED__HARNESS_AUTH_BINDINGS",
            "[]",
            "DAIMON_SELFHOSTED__HARNESS_AUTH_BINDINGS",
        ),
        ("DAIMON_BILLING__SELFHOSTED__DEPLOYMENTS", '{"d": "m"}', "DAIMON_BILLING__SELFHOSTED"),
        ("DAIMON_BILLING__SELFHOSTED__MODELS", '{"m": []}', "DAIMON_BILLING__SELFHOSTED"),
        ("DAIMON_BILLING__SELFHOSTED__ADMISSION_CLOCK_SKEW_S", "5", "DAIMON_BILLING__SELFHOSTED"),
    ],
)
def test_removed_selfhosted_setting_warns_and_names_the_harness_address(
    variable: str, value: str, warned: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Self-hosted turns read the harness's address and its own model list, never these."""
    monkeypatch.setenv(variable, value)
    with capture_logs() as logs:
        load_settings(_env_file=None)
    (entry,) = [e for e in logs if e["event"] == "settings.removed_variable_ignored"]
    assert entry["variable"] == warned, logs
    assert "DAIMON_SELFHOSTED__HARNESS_URL" in str(entry["hint"])


# What the release with the history store accepted and this one does not read, each with the
# parts of its made-up value that must never reach a log line or an error. Named here, not
# taken from the removed lists, so dropping one from those lists fails a case.
_HISTORY_STORE_VARIABLES: dict[str, tuple[str, tuple[str, ...]]] = {
    "DAIMON_FEATURES__HISTORY_SEARCH": ("shadow:locked", ("shadow", "locked")),
    "DAIMON_FEATURES__BUILTIN_INTEGRATIONS": ("shadow", ("shadow",)),
    "DAIMON_HISTORY_SYNC__DATABASE_URL": (
        "postgresql://copier-u7:pw-q9z3x@store-host-k4:5432/copies-db-m2",
        ("copier-u7", "pw-q9z3x", "store-host-k4", "copies-db-m2"),
    ),
    "DAIMON_HISTORY_SYNC__PASS_INTERVAL_S": ("613.25", ("613.25",)),
    "DAIMON_HISTORY_SYNC__ROOM_PAGES_PER_PASS": ("4271", ("4271",)),
    "DAIMON_HISTORY_SYNC__WORKSPACE_PAGES_PER_PASS": ("5389", ("5389",)),
    "DAIMON_HISTORY_SYNC__HEALTH_PORT": ("8977", ("8977",)),
}


@pytest.mark.parametrize("source", ["environment", "env file"])
@pytest.mark.parametrize("variable", sorted(_HISTORY_STORE_VARIABLES))
def test_a_history_store_variable_starts_with_a_warning_naming_it_never_its_value(
    variable: str, source: str, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    value, parts = _HISTORY_STORE_VARIABLES[variable]
    env_file = tmp_path / ".env"
    env_file.write_text(f"{variable}={value}\n" if source == "env file" else "")
    if source == "environment":
        monkeypatch.setenv(variable, value)
    failed: Exception | None = None
    with capture_logs() as logs:
        try:
            settings = load_settings(_env_file=str(env_file))
        except Exception as err:  # its text is checked, then it fails the test
            failed, settings = err, None
    said = repr(logs) + ("" if failed is None else f"{failed!s} {failed!r}")
    assert not [part for part in parts if part in said], "a part of the value was logged"
    assert failed is None and settings is not None, failed
    assert not {"history_search", "builtin_integrations"} & set(settings.features)
    assert _variables_warned(logs) == [variable], logs


async def test_a_stored_value_of_a_removed_switch_changes_nothing(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    """A workspace's or room's saved value for a removed switch stays in its row but is
    never read: the features resolve and list as if it were not there."""
    tenant = await make_tenant(db_session)
    place = FeaturePlace(tenant.id, "discord", channel_id="C1")
    settings = load_settings(_env_file=None)
    CACHE.clear()
    before = await resolve_features(db_session_factory, settings, place)
    for key in ("history_search", "builtin_integrations"):
        for target in (FeatureTarget("workspace"), FeatureTarget("channel", channel_id="C1")):
            await set_feature_value(
                db_session,
                tenant_id=tenant.id,
                target=target,
                key=key,
                value="on",
                locked=True,
                set_by=None,
                surface="web",
            )
    await db_session.commit()
    CACHE.clear()

    after = await resolve_features(db_session_factory, settings, place)

    assert after.features == before.features
    listed = {view.spec.key for view in await read_features(db_session_factory, settings, place)}
    assert not REMOVED_FEATURE_KEYS & listed


# The per-server claim settings a deploy file may still carry. Named here, not taken from the
# removed list, so dropping one from it fails a case.
_OLD_SERVER_KEYS = ("routine_claims", "wake_claims", "dm_routine_claims", "agent_chat_claims")
_SIGNED = {
    "name": "tools",
    "url": "https://tools.example.com/mcp",
    "issuer": "i",
    "audience": "https://tools.example.com",
}
_BEARER = {
    "name": "internal",
    "url": "https://internal.example.com/mcp",
    "auth": "bearer",
    "workspaces": ["discord:1"],
    "agents": ["Helper"],
    "requester_meta": True,
}
_HINT = (
    "These keys have no effect: every signed server gets these claims. "
    "Delete them; Daimon 0.5.0 refuses them."
)


def _servers_warned(logs: Sequence[Mapping[str, object]]) -> list[Mapping[str, object]]:
    return [entry for entry in logs if entry["event"] == "settings.removed_variable_ignored"]


def _load_servers(
    monkeypatch: pytest.MonkeyPatch, servers: list[dict[str, object]]
) -> tuple[Settings, list[Mapping[str, object]]]:
    monkeypatch.setenv("DAIMON_MCP_IDENTITY__SERVERS", json.dumps(servers))
    if any(server.get("auth") == "bearer" for server in servers):
        monkeypatch.setenv("DAIMON_MCP_IDENTITY__BEARERS", json.dumps({"internal": "k-1"}))
    with capture_logs() as logs:
        settings = load_settings(_env_file=None)
    return settings, _servers_warned(logs)


@pytest.mark.parametrize("value", [True, False])
@pytest.mark.parametrize("key", _OLD_SERVER_KEYS)
@pytest.mark.parametrize("server", [_SIGNED, _BEARER], ids=["signed", "bearer"])
def test_legacy_claim_keys_are_accepted_ignored_and_not_serialized(
    server: dict[str, object], key: str, value: bool, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A deploy file that still sets a former claim setting loads with one warning naming
    the server and the key, and lists the same server as one without it: true and false
    sign alike, and the key is in no settings output."""
    clean, quiet = _load_servers(monkeypatch, [server])
    old, warned = _load_servers(monkeypatch, [{**server, key: value}])
    assert old.mcp_identity == clean.mcp_identity and quiet == [], "the same servers"
    assert warned == [
        {
            "event": "settings.removed_variable_ignored",
            "log_level": "warning",
            "variable": "DAIMON_MCP_IDENTITY__SERVERS",
            "fields": {server["name"]: [key]},
            "hint": _HINT,
        }
    ], "one warning per load, with no value in it"
    assert key not in old.mcp_identity.model_dump_json(), "never written back"
    assert key not in json.dumps(type(old.mcp_identity).model_json_schema()), "nor documented"


def test_legacy_claim_keys_on_several_servers_warn_once(monkeypatch: pytest.MonkeyPatch) -> None:
    """Every old key of every entry is named in the one warning, by server."""
    _, warned = _load_servers(
        monkeypatch,
        [{**_SIGNED, **dict.fromkeys(_OLD_SERVER_KEYS, True)}, {**_BEARER, "wake_claims": 0}],
    )
    assert [entry["fields"] for entry in warned] == [
        {"tools": sorted(_OLD_SERVER_KEYS), "internal": ["wake_claims"]}
    ]


def test_the_agents_of_a_connection_are_kept_for_the_move_and_warned_about(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    entry = {**_SIGNED, "workspaces": ["discord:1"], "agents": ["Helper"]}
    settings, warned = _load_servers(monkeypatch, [{**entry, "connection": True}])
    assert settings.mcp_identity.servers[0].agents == ("Helper",)
    assert [each["fields"] for each in warned] == [{"tools": ["agents"]}]
    assert _load_servers(monkeypatch, [entry])[1] == [], "it still counts for a relayed server"


def test_last_claim_enabled_server_can_be_removed_without_losing_identity(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Removing the last entry that still turns the old settings on leaves the plain signed
    server as it was, and every deployment-wide choice that follows signing: opening the
    owner's DM, binding a run's destination and fire, and an agent chat's grant and driver.
    The relay's side is `test_signed_identity_is_independent_of_other_server_entries`."""
    plain: dict[str, object] = {**_SIGNED}
    old: dict[str, object] = {
        **_SIGNED,
        "name": "records",
        "url": "https://records.example.com/mcp",
        **dict.fromkeys(_OLD_SERVER_KEYS, True),
    }
    before, _ = _load_servers(monkeypatch, [old, plain])
    after, warned = _load_servers(monkeypatch, [plain])

    def choices(settings: Settings) -> tuple[bool, bool, bool]:
        identity = settings.mcp_identity
        return (
            identity.needs_signing_key,
            identity.names_agent_chat_requester,
            identity.names_requester,
        )

    assert list(after.mcp_identity.servers) == list(before.mcp_identity.servers)[1:]
    assert (choices(before), choices(after), warned) == ((True, True, False),) * 2 + ([],)


@pytest.mark.parametrize("key", ["web_claims", "watch_claims", "Routine_Claims", "routine_claim"])
def test_unknown_server_fields_are_still_refused(key: str, monkeypatch: pytest.MonkeyPatch) -> None:
    """Only the four former keys are let through; any other unknown key stops startup."""
    monkeypatch.setenv("DAIMON_MCP_IDENTITY__SERVERS", json.dumps([{**_SIGNED, key: True}]))
    with pytest.raises(ValidationError, match="extra_forbidden"):
        load_settings(_env_file=None)


def test_agent_spec_drops_a_removed_feature_with_a_warning() -> None:
    with capture_logs() as logs:
        spec = AgentSpec.model_validate(
            {
                "name": "a",
                "model": "claude-sonnet-4-6",
                "features": {"status_log": "off", "progress_plans": "on"},
            }
        )
    assert spec.features == {"progress_plans": "on"}, "only the registered key stays"
    assert _variables_warned(logs) == ["features.status_log"], logs


def test_seeded_agent_yaml_with_a_removed_feature_still_loads(tmp_path: Path) -> None:
    (tmp_path / "a.yaml").write_text(
        "name: a\nmodel: claude-sonnet-4-6\nfeatures:\n  daimon_tools: off\n"
    )
    with capture_logs() as logs:
        (spec,) = load_agent_specs(tmp_path)
    assert spec.features == {}, "the removed key is dropped"
    assert _variables_warned(logs) == ["features.daimon_tools"], logs


def test_agent_spec_with_an_unknown_feature_still_fails() -> None:
    with pytest.raises(ValidationError, match="cannot be set on an agent"):
        AgentSpec.model_validate(
            {"name": "a", "model": "claude-sonnet-4-6", "features": {"not_a_feature": "on"}}
        )


@pytest.mark.parametrize("value", ["on", "off"])
def test_unknown_feature_still_fails(monkeypatch: pytest.MonkeyPatch, value: str) -> None:
    """An older release meets a newer key so: its rollback needs the key gone, not `off`."""
    monkeypatch.setenv("DAIMON_FEATURES__NOT_A_FEATURE", value)
    with pytest.raises(ValidationError, match="unknown feature"):
        load_settings(_env_file=None)


def test_unknown_tool_safety_field_still_fails(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("DAIMON_TOOL_SAFETY__NOT_A_FIELD", "true")
    with pytest.raises(ValidationError, match="extra_forbidden"):
        load_settings(_env_file=None)
