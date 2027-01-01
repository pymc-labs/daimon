from __future__ import annotations

import base64
import json
from decimal import Decimal
from itertools import product
from pathlib import Path
from urllib.parse import urlsplit
from uuid import UUID

import pytest
from cryptography.fernet import Fernet
from daimon.core.config import (
    ANTHROPIC_UNCONFIGURED_PLACEHOLDER,
    AnthropicSettings,
    ArtifactsSettings,
    DatabaseSettings,
    DiscordSettings,
    DoorServer,
    GeminiSettings,
    HubSettings,
    McpIdentitySettings,
    McpOAuthClientSettings,
    McpOAuthSettings,
    McpSettings,
    Settings,
    SignedIdentityServer,
    SlackSettings,
    TeamsSettings,
    load_settings,
)
from pydantic import HttpUrl, PostgresDsn, SecretStr, ValidationError


@pytest.mark.parametrize(
    ("value", "expected"),
    [(None, None), ("", None), ("  ", None), ("proj_new", "proj_new")],
    ids=["unset", "empty", "blank", "set"],
)
def test_the_openai_project_reads_its_variable_and_blank_is_unset(
    monkeypatch: pytest.MonkeyPatch, value: str | None, expected: str | None
) -> None:
    monkeypatch.setenv("DAIMON_DATABASE__URL", "postgresql+asyncpg://u:p@h:5432/d")
    if value is None:
        monkeypatch.delenv("DAIMON_CHANNEL_OPENAI_PROJECT", raising=False)
    else:
        monkeypatch.setenv("DAIMON_CHANNEL_OPENAI_PROJECT", value)
    assert load_settings(_env_file=None).channel_openai_project == expected, (
        "a blank value, as compose passes an unset variable, behaves as unset"
    )


def test_privacy_delete_flag_defaults_on_and_reads_nested_env(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("DAIMON_DATABASE__URL", "postgresql+asyncpg://u:p@h:5432/d")
    monkeypatch.setenv("DAIMON_ANTHROPIC__API_KEY", "sk-test")
    monkeypatch.delenv("DAIMON_PRIVACY__DELETE_ENABLED", raising=False)
    assert load_settings(_env_file=None).privacy.delete_enabled is True
    monkeypatch.setenv("DAIMON_PRIVACY__DELETE_ENABLED", "false")
    assert load_settings(_env_file=None).privacy.delete_enabled is False


def test_tool_safety_trusted_annotations_defaults_empty_and_reads_a_json_list(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("DAIMON_DATABASE__URL", "postgresql+asyncpg://u:p@h:5432/d")
    monkeypatch.setenv("DAIMON_ANTHROPIC__API_KEY", "sk-test")
    monkeypatch.delenv("DAIMON_TOOL_SAFETY__TRUSTED_ANNOTATIONS", raising=False)
    assert load_settings(_env_file=None).tool_safety.trusted_annotations == ()
    monkeypatch.setenv("DAIMON_TOOL_SAFETY__TRUSTED_ANNOTATIONS", '["bridge", "linear"]')
    assert load_settings(_env_file=None).tool_safety.trusted_annotations == ("bridge", "linear")


def test_private_channel_messages_is_on_by_default_and_needs_a_teams_public_url(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from daimon.core.features.registry import FEATURES
    from daimon.core.features.snapshot import deployment_on

    monkeypatch.setenv("DAIMON_DATABASE__URL", "postgresql+asyncpg://u:p@h:5432/d")
    monkeypatch.setenv("DAIMON_ANTHROPIC__API_KEY", "sk-test")
    for name in ("CLIENT_ID", "CLIENT_SECRET", "TENANT_ID"):
        monkeypatch.setenv(f"DAIMON_TEAMS__{name}", "11111111-1111-1111-1111-111111111111")
    monkeypatch.delenv("DAIMON_TEAMS__PUBLIC_URL", raising=False)
    spec = FEATURES["private_channel_messages"]
    assert spec.default == "on"
    no_url = load_settings(_env_file=None)
    assert not deployment_on(no_url, "private_channel_messages", "teams"), "set up first"
    monkeypatch.setenv("DAIMON_TEAMS__PUBLIC_URL", "https://bot.example")
    with_url = load_settings(_env_file=None)
    assert deployment_on(with_url, "private_channel_messages", "teams")


def test_discord_stale_card_age_exceeds_turn_ceiling_and_attempts_are_bounded() -> None:
    from daimon.core.turn.ceiling import LONGEST_TURN_CEILING_S

    floor = int(LONGEST_TURN_CEILING_S) + 900
    defaults = DiscordSettings(bot_token=SecretStr("test"))
    assert defaults.startup_replay_minutes == 0, "no replay by default"
    assert defaults.turn_card_unrecoverable_after_s == 86400, "a day by default"
    assert defaults.turn_card_unrecoverable_after_attempts == 3, "three passes by default"
    with pytest.raises(ValidationError):
        DiscordSettings(bot_token=SecretStr("test"), turn_card_unrecoverable_after_s=floor - 1)
    with pytest.raises(ValidationError):
        DiscordSettings(bot_token=SecretStr("test"), turn_card_unrecoverable_after_attempts=1)
    settings = DiscordSettings(bot_token=SecretStr("test"), turn_card_unrecoverable_after_s=floor)
    assert settings.turn_card_unrecoverable_after_s == floor, (
        "the longest turn time limit plus 15 minutes is allowed"
    )


def test_agent_identity_switch_is_off_by_default_and_reads_nested_env(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("DAIMON_DATABASE__URL", "postgresql+asyncpg://u:p@h:5432/d")
    monkeypatch.setenv("DAIMON_ANTHROPIC__API_KEY", "sk-test")
    monkeypatch.delenv("DAIMON_AGENT_IDENTITY__ENABLED", raising=False)
    assert not load_settings(_env_file=None).agent_identity.enabled
    monkeypatch.setenv("DAIMON_AGENT_IDENTITY__ENABLED", "true")
    assert load_settings(_env_file=None).agent_identity.enabled


def test_agent_identity_workspace_exclusions_read_json_env(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("DAIMON_DATABASE__URL", "postgresql+asyncpg://u:p@h:5432/d")
    monkeypatch.setenv("DAIMON_ANTHROPIC__API_KEY", "sk-test")
    monkeypatch.delenv("DAIMON_AGENT_IDENTITY__EXCLUDED_DISCORD_GUILD_IDS", raising=False)
    monkeypatch.delenv("DAIMON_AGENT_IDENTITY__EXCLUDED_SLACK_TEAM_IDS", raising=False)
    default = load_settings(_env_file=None).agent_identity
    assert default.excluded_discord_guild_ids == []
    assert default.excluded_slack_team_ids == []
    monkeypatch.setenv("DAIMON_AGENT_IDENTITY__EXCLUDED_DISCORD_GUILD_IDS", '[123, " 456 "]')
    monkeypatch.setenv("DAIMON_AGENT_IDENTITY__EXCLUDED_SLACK_TEAM_IDS", '[" T123 "]')
    configured = load_settings(_env_file=None).agent_identity
    assert configured.excluded_discord_guild_ids == ["123", "456"]
    assert configured.excluded_slack_team_ids == ["T123"]


def test_load_settings_parses_nested_delimiter_when_env_provided(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv(
        "DAIMON_DATABASE__URL",
        "postgresql+asyncpg://u:p@h:5432/d",
    )
    monkeypatch.setenv("DAIMON_ANTHROPIC__API_KEY", "sk-test")
    monkeypatch.setenv("DAIMON_CLI__LOCAL_USER", "alice")
    monkeypatch.setenv("DAIMON_LOG__LEVEL", "DEBUG")

    settings = load_settings(_env_file=None)

    assert str(settings.database.url) == "postgresql+asyncpg://u:p@h:5432/d"
    assert settings.anthropic.api_key.get_secret_value() == "sk-test"
    assert settings.cli.local_user == "alice"
    assert settings.log.level == "DEBUG"


def test_settings_load_with_no_anthropic_key_for_an_openai_only_deployment(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("DAIMON_DATABASE__URL", "postgresql+asyncpg://u:p@h:5432/d")
    monkeypatch.delenv("DAIMON_ANTHROPIC__API_KEY", raising=False)

    settings = load_settings(_env_file=None)

    assert settings.anthropic.api_key is None
    assert settings.anthropic.resolved_api_key() == ANTHROPIC_UNCONFIGURED_PLACEHOLDER


def test_resolved_api_key_prefers_a_configured_real_key() -> None:
    configured = AnthropicSettings(api_key=SecretStr("sk-real"))
    assert configured.resolved_api_key() == "sk-real"


def test_database_pool_settings_parse_from_env(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("DAIMON_DATABASE__URL", "postgresql+asyncpg://u:p@h:5432/d")
    monkeypatch.setenv("DAIMON_ANTHROPIC__API_KEY", "sk-test")
    monkeypatch.setenv("DAIMON_DATABASE__POOL_SIZE", "20")
    monkeypatch.setenv("DAIMON_DATABASE__MAX_OVERFLOW", "10")
    monkeypatch.setenv("DAIMON_DATABASE__POOL_TIMEOUT", "12.5")

    database = load_settings(_env_file=None).database

    assert (database.pool_size, database.max_overflow, database.pool_timeout) == (20, 10, 12.5)


def test_ops_webhook_is_optional_and_reads_nested_env(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("DAIMON_DATABASE__URL", "postgresql+asyncpg://u:p@h:5432/d")
    monkeypatch.setenv("DAIMON_ANTHROPIC__API_KEY", "sk-test")
    monkeypatch.delenv("DAIMON_OPS__ALERT_WEBHOOK_URL", raising=False)
    assert load_settings(_env_file=None).ops.alert_webhook_url is None

    monkeypatch.setenv("DAIMON_OPS__ALERT_WEBHOOK_URL", "https://discord.com/api/webhooks/test")
    webhook = load_settings(_env_file=None).ops.alert_webhook_url
    assert webhook is not None
    assert webhook.get_secret_value() == "https://discord.com/api/webhooks/test"


def test_load_settings_defaults_cli_local_user_to_env_user_when_unset(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("USER", "bob")
    monkeypatch.delenv("DAIMON_CLI__LOCAL_USER", raising=False)
    monkeypatch.setenv(
        "DAIMON_DATABASE__URL",
        "postgresql+asyncpg://u:p@h:5432/d",
    )
    monkeypatch.setenv("DAIMON_ANTHROPIC__API_KEY", "sk-test")

    settings = load_settings(_env_file=None)

    assert settings.cli.local_user == "bob"


def test_load_settings_raises_when_required_fields_missing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    for key in (
        "DAIMON_DATABASE__URL",
        "DAIMON_ANTHROPIC__API_KEY",
    ):
        monkeypatch.delenv(key, raising=False)

    with pytest.raises(ValidationError):
        load_settings(_env_file=None)


def test_load_settings_accepts_explicit_overrides_when_passed() -> None:
    settings = Settings.model_validate(
        {
            "database": {"url": "postgresql+asyncpg://u:p@h:5432/d"},
            "anthropic": {"api_key": "sk-test"},
            "cli": {"local_user": "carol"},
        }
    )
    assert settings.cli.local_user == "carol"


def test_artifacts_settings_are_off_when_unset(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("DAIMON_DATABASE__URL", "postgresql+asyncpg://u:p@h/d")
    monkeypatch.setenv("DAIMON_ANTHROPIC__API_KEY", "sk-test")

    assert load_settings(_env_file=None).artifacts is None


def test_artifacts_settings_parse_nested_env_with_defaults(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("DAIMON_DATABASE__URL", "postgresql+asyncpg://u:p@h/d")
    monkeypatch.setenv("DAIMON_ANTHROPIC__API_KEY", "sk-test")
    monkeypatch.setenv("DAIMON_ARTIFACTS__ENDPOINT_URL", "https://bucket.example.test")
    monkeypatch.setenv("DAIMON_ARTIFACTS__BUCKET", "private-artifacts")
    monkeypatch.setenv("DAIMON_ARTIFACTS__ACCESS_KEY_ID", "access-key")
    monkeypatch.setenv("DAIMON_ARTIFACTS__SECRET_ACCESS_KEY", "secret-key")
    monkeypatch.setenv("DAIMON_ARTIFACTS__REGION", "auto")

    artifacts = load_settings(_env_file=None).artifacts

    assert isinstance(artifacts, ArtifactsSettings)
    assert artifacts.bucket == "private-artifacts"
    assert artifacts.region == "auto"
    assert artifacts.url_ttl_seconds == 600


@pytest.mark.parametrize("ttl", [0, 86_401])
def test_artifacts_url_ttl_rejects_values_outside_bounds(ttl: int) -> None:
    with pytest.raises(ValidationError):
        ArtifactsSettings(
            endpoint_url="https://bucket.example.test",
            bucket="private-artifacts",
            access_key_id="access-key",
            secret_access_key="secret-key",
            url_ttl_seconds=ttl,
        )


def test_mcp_settings_both_unset_by_default(monkeypatch: pytest.MonkeyPatch) -> None:
    """Minimal deployments keep working with MCP subtree fully unset."""
    monkeypatch.setenv("DAIMON_DATABASE__URL", "postgresql+asyncpg://u:p@h/d")
    monkeypatch.setenv("DAIMON_ANTHROPIC__API_KEY", "sk-test")
    settings = load_settings(_env_file=None)
    assert settings.mcp.jwt_secret is None, "jwt_secret optional when unset"
    assert settings.mcp.public_url is None, "public_url optional when unset"


def test_mcp_settings_parsed_from_nested_env(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("DAIMON_DATABASE__URL", "postgresql+asyncpg://u:p@h/d")
    monkeypatch.setenv("DAIMON_ANTHROPIC__API_KEY", "sk-test")
    monkeypatch.setenv("DAIMON_MCP__JWT_SECRET", "a" * 32)
    monkeypatch.setenv("DAIMON_MCP__PUBLIC_URL", "https://mcp.example.com/mcp")
    settings = load_settings(_env_file=None)
    assert settings.mcp.jwt_secret is not None
    assert settings.mcp.jwt_secret.get_secret_value() == "a" * 32
    assert str(settings.mcp.public_url) == "https://mcp.example.com/mcp"


def test_mcp_oauth_clients_are_empty_unless_configured(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("DAIMON_DATABASE__URL", "postgresql+asyncpg://u:p@h/d")
    monkeypatch.setenv("DAIMON_ANTHROPIC__API_KEY", "sk-test")
    monkeypatch.delenv("DAIMON_MCP_OAUTH__CLIENTS", raising=False)
    assert load_settings(_env_file=None).mcp_oauth.clients == [], (
        "with no client configured every sign-in registers dynamically"
    )


def test_mcp_oauth_clients_parse_from_a_top_level_json_env(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("DAIMON_DATABASE__URL", "postgresql+asyncpg://u:p@h/d")
    monkeypatch.setenv("DAIMON_ANTHROPIC__API_KEY", "sk-test")
    monkeypatch.setenv(
        "DAIMON_MCP_OAUTH__CLIENTS",
        '[{"authorization_server_host": "Login.Example.com.", '
        '"mcp_servers": ["HTTPS://MCP.Example.com:443/Mcp/"], "client_id": "cid", '
        '"client_secret": "sec", "token_endpoint": "https://login.example.com/t1/token", '
        '"scope": "  mcp.read   mcp.write ", "send_resource": false}]',
    )
    (client,) = load_settings(_env_file=None).mcp_oauth.clients
    assert client.authorization_server_host == "login.example.com", "the host is normalised"
    assert client.mcp_servers == ["https://mcp.example.com/Mcp"], (
        "server URLs are stored in the canonical form sign-ins are compared in"
    )
    assert client.client_secret.get_secret_value() == "sec", "the secret is read as given"
    assert client.token_endpoint_auth_method == "client_secret_post", "post is the default"
    assert client.token_endpoint == "https://login.example.com/t1/token", "override kept"
    assert client.scope == "mcp.read mcp.write", "scope whitespace is collapsed"
    assert client.authorization_endpoint is None and client.send_resource is False, (
        "unset override stays unset, send_resource is read as given"
    )


@pytest.mark.parametrize(
    ("entry", "message"),
    [
        ({"authorization_server_host": "https://login.example.com"}, "bare host name"),
        ({"authorization_server_host": "login.example.com:8443"}, "bare host name"),
        ({"mcp_servers": []}, "at least 1 item"),
        ({"mcp_servers": ["http://mcp.example.com/mcp"]}, "must be https"),
        ({"mcp_servers": ["https://10.0.0.1/mcp"]}, "non-public address"),
        ({"authorization_endpoint": "http://login.example.com/authorize"}, "must be https"),
        ({"token_endpoint": "https://10.0.0.1/token"}, "non-public address"),
        ({"client_secret": None}, "client_secret"),
        ({"token_endpoint_auth_method": "none"}, "token_endpoint_auth_method"),
        ({"scope": "   "}, "at least one scope"),
    ],
)
def test_mcp_oauth_client_rejects_an_unusable_entry(entry: dict[str, object], message: str) -> None:
    base: dict[str, object] = {
        "authorization_server_host": "login.example.com",
        "mcp_servers": ["https://mcp.example.com/mcp"],
        "client_id": "cid",
        "client_secret": "sec",
    }
    with pytest.raises(ValidationError, match=message):
        McpOAuthClientSettings.model_validate(base | entry)


def test_mcp_oauth_client_requires_an_mcp_server_allowlist() -> None:
    with pytest.raises(ValidationError, match="mcp_servers"):
        McpOAuthClientSettings.model_validate(
            {"authorization_server_host": "login.example.com", "client_id": "cid"}
            | {"client_secret": "sec"}
        )


def test_mcp_oauth_settings_refuse_one_server_under_two_clients() -> None:
    entry: dict[str, object] = {
        "authorization_server_host": "login.example.com",
        "mcp_servers": ["https://mcp.example.com/mcp"],
        "client_id": "cid",
        "client_secret": "sec",
    }
    other = entry | {"client_id": "other", "mcp_servers": ["https://MCP.example.com/mcp/"]}
    with pytest.raises(ValidationError, match="https://mcp.example.com/mcp is listed under more"):
        McpOAuthSettings.model_validate({"clients": [entry, other]})


@pytest.mark.parametrize("raw", ["", "   ", "[]"], ids=["empty", "blank", "empty-list"])
def test_mcp_oauth_clients_treat_a_blank_env_as_none(
    monkeypatch: pytest.MonkeyPatch, raw: str
) -> None:
    monkeypatch.setenv("DAIMON_DATABASE__URL", "postgresql+asyncpg://u:p@h/d")
    monkeypatch.setenv("DAIMON_ANTHROPIC__API_KEY", "sk-test")
    monkeypatch.setenv("DAIMON_MCP_OAUTH__CLIENTS", raw)
    assert load_settings(_env_file=None).mcp_oauth.clients == [], (
        "a compose file passing the variable through empty must not stop the deployment"
    )


def test_mcp_oauth_clients_name_the_variable_on_bad_json_without_echoing_it(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("DAIMON_DATABASE__URL", "postgresql+asyncpg://u:p@h/d")
    monkeypatch.setenv("DAIMON_ANTHROPIC__API_KEY", "sk-test")
    monkeypatch.setenv("DAIMON_MCP_OAUTH__CLIENTS", '[{"client_secret": "s3cr3t-value"')
    with pytest.raises(ValidationError) as caught:
        load_settings(_env_file=None)
    message = str(caught.value)
    assert "DAIMON_MCP_OAUTH__CLIENTS is not valid JSON" in message, message
    assert "s3cr3t-value" not in message, "the error must not quote the secret"


def test_mcp_app_root_url_strips_mcp_suffix() -> None:
    """app_root_url drops the /mcp protocol segment so app-root routes
    (/oauth/*, /cli/*, /healthz) resolve — public_url points at /mcp."""
    settings = McpSettings(public_url=HttpUrl("https://mcp.example.com/mcp"))
    assert settings.app_root_url == "https://mcp.example.com", (
        "app_root_url must strip the trailing /mcp so /oauth/github/start is reachable"
    )


def test_mcp_app_root_url_noop_without_mcp_suffix() -> None:
    """When public_url has no /mcp path, app_root_url is the host unchanged."""
    settings = McpSettings(public_url=HttpUrl("https://mcp.example.com"))
    assert settings.app_root_url == "https://mcp.example.com", (
        "no /mcp suffix to strip — must return the base unchanged"
    )


def test_mcp_app_root_url_none_when_public_url_unset() -> None:
    """No public_url → no fabricated base."""
    assert McpSettings().app_root_url is None, "app_root_url is None when public_url unset"


def test_gemini_settings_unset_by_default(monkeypatch: pytest.MonkeyPatch) -> None:
    """GeminiSettings.api_key is None when env unset."""
    monkeypatch.delenv("DAIMON_GEMINI__API_KEY", raising=False)
    monkeypatch.setenv("DAIMON_DATABASE__URL", "postgresql+asyncpg://u:p@h/d")
    monkeypatch.setenv("DAIMON_ANTHROPIC__API_KEY", "sk-test")
    settings = load_settings(_env_file=None)
    assert settings.gemini.api_key is None, "gemini.api_key optional when unset"
    assert settings.gemini.pending_delete_retention_days == 60


def test_pending_delete_retention_setting_has_a_provider_safe_floor(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("DAIMON_DATABASE__URL", "postgresql+asyncpg://u:p@h/d")
    monkeypatch.setenv("DAIMON_ANTHROPIC__API_KEY", "sk-test")
    monkeypatch.setenv("DAIMON_GEMINI__PENDING_DELETE_RETENTION_DAYS", "61")
    assert load_settings(_env_file=None).gemini.pending_delete_retention_days == 61
    with pytest.raises(ValidationError):
        GeminiSettings(pending_delete_retention_days=54)


def test_gemini_settings_parsed_from_env(monkeypatch: pytest.MonkeyPatch) -> None:
    """DAIMON_GEMINI__API_KEY populates settings.gemini.api_key."""
    monkeypatch.setenv("DAIMON_DATABASE__URL", "postgresql+asyncpg://u:p@h/d")
    monkeypatch.setenv("DAIMON_ANTHROPIC__API_KEY", "sk-test")
    monkeypatch.setenv("DAIMON_GEMINI__API_KEY", "gem-test-key")
    settings = load_settings(_env_file=None)
    assert settings.gemini.api_key is not None
    assert settings.gemini.api_key.get_secret_value() == "gem-test-key"


def test_mcp_file_store_dir_overrides_from_env(monkeypatch: pytest.MonkeyPatch) -> None:
    """DAIMON_MCP__FILE_STORE_DIR overrides the default tempdir path."""
    monkeypatch.setenv("DAIMON_DATABASE__URL", "postgresql+asyncpg://u:p@h/d")
    monkeypatch.setenv("DAIMON_ANTHROPIC__API_KEY", "sk-test")
    monkeypatch.setenv("DAIMON_MCP__FILE_STORE_DIR", "/var/lib/daimon/mcp-files")
    settings = load_settings(_env_file=None)
    assert settings.mcp.file_store_dir == Path("/var/lib/daimon/mcp-files")


def test_defaults_root_default_is_relative_defaults_dir(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Single source of truth for defaults/ path lives on Settings."""
    monkeypatch.delenv("DAIMON_DEFAULTS_ROOT", raising=False)
    monkeypatch.setenv("DAIMON_DATABASE__URL", "postgresql+asyncpg://u:p@h/d")
    monkeypatch.setenv("DAIMON_ANTHROPIC__API_KEY", "sk-test")
    settings = load_settings(_env_file=None)
    assert settings.defaults_root == Path("defaults"), (
        "default defaults_root should be Path('defaults') relative to cwd"
    )


def test_notebook_settings_max_attachment_bytes_default(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """NotebookSettings.max_attachment_bytes defaults to 10 MiB."""
    monkeypatch.delenv("DAIMON_NOTEBOOK__MAX_ATTACHMENT_BYTES", raising=False)
    monkeypatch.setenv("DAIMON_DATABASE__URL", "postgresql+asyncpg://u:p@h/d")
    monkeypatch.setenv("DAIMON_ANTHROPIC__API_KEY", "sk-test")
    settings = load_settings(_env_file=None)
    assert settings.notebook.max_attachment_bytes == 10 * 1024 * 1024, (
        "default per-attachment cap should be 10 MiB"
    )


def test_load_settings_max_attachment_bytes_env_override(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """DAIMON_NOTEBOOK__MAX_ATTACHMENT_BYTES overrides the default."""
    monkeypatch.setenv("DAIMON_DATABASE__URL", "postgresql+asyncpg://u:p@h/d")
    monkeypatch.setenv("DAIMON_ANTHROPIC__API_KEY", "sk-test")
    monkeypatch.setenv("DAIMON_NOTEBOOK__MAX_ATTACHMENT_BYTES", "1234")
    settings = load_settings(_env_file=None)
    assert settings.notebook.max_attachment_bytes == 1234, "env var must override the default cap"


def test_defaults_root_overrides_from_env(monkeypatch: pytest.MonkeyPatch) -> None:
    """DAIMON_DEFAULTS_ROOT overrides the field (top-level Settings, no nested delim)."""
    monkeypatch.setenv("DAIMON_DATABASE__URL", "postgresql+asyncpg://u:p@h/d")
    monkeypatch.setenv("DAIMON_ANTHROPIC__API_KEY", "sk-test")
    monkeypatch.setenv("DAIMON_DEFAULTS_ROOT", "/custom/path")
    settings = load_settings(_env_file=None)
    assert settings.defaults_root == Path("/custom/path"), (
        "DAIMON_DEFAULTS_ROOT must override defaults_root"
    )


# --- BillingSettings tests (TOPUP-01) ---


def test_billing_defaults_when_no_env_set(monkeypatch: pytest.MonkeyPatch) -> None:
    """billing.markup and billing.signup_credit default correctly when unset."""
    monkeypatch.setenv("DAIMON_DATABASE__URL", "postgresql+asyncpg://u:p@h/d")
    monkeypatch.setenv("DAIMON_ANTHROPIC__API_KEY", "sk-test")
    monkeypatch.delenv("DAIMON_BILLING__MARKUP", raising=False)
    monkeypatch.delenv("DAIMON_BILLING__SIGNUP_CREDIT", raising=False)
    settings = load_settings(_env_file=None)
    assert settings.billing.markup == Decimal("1.0"), (
        "default markup must be Decimal('1.0') (pass-through)"
    )
    assert settings.billing.signup_credit == Decimal("10.00"), (
        "default signup_credit must be >0 (Decimal('10.00')) so one-click works on trial "
        "credit before payment; operators set 0 for pay-first"
    )


def test_billing_markup_parsed_from_env_as_decimal(monkeypatch: pytest.MonkeyPatch) -> None:
    """DAIMON_BILLING__MARKUP is parsed as Decimal, not float."""
    monkeypatch.setenv("DAIMON_DATABASE__URL", "postgresql+asyncpg://u:p@h/d")
    monkeypatch.setenv("DAIMON_ANTHROPIC__API_KEY", "sk-test")
    monkeypatch.setenv("DAIMON_BILLING__MARKUP", "1.25")
    settings = load_settings(_env_file=None)
    assert settings.billing.markup == Decimal("1.25"), (
        "DAIMON_BILLING__MARKUP=1.25 must parse to Decimal('1.25')"
    )
    assert isinstance(settings.billing.markup, Decimal), (
        "billing.markup must be a Decimal instance, not float"
    )


def test_billing_signup_credit_parsed_from_env_as_decimal(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """DAIMON_BILLING__SIGNUP_CREDIT is parsed as Decimal."""
    monkeypatch.setenv("DAIMON_DATABASE__URL", "postgresql+asyncpg://u:p@h/d")
    monkeypatch.setenv("DAIMON_ANTHROPIC__API_KEY", "sk-test")
    monkeypatch.setenv("DAIMON_BILLING__SIGNUP_CREDIT", "5.00")
    settings = load_settings(_env_file=None)
    assert settings.billing.signup_credit == Decimal("5.00"), (
        "DAIMON_BILLING__SIGNUP_CREDIT=5.00 must parse to Decimal('5.00')"
    )
    assert isinstance(settings.billing.signup_credit, Decimal), (
        "billing.signup_credit must be a Decimal instance, not float"
    )


def test_notebook_settings_max_source_bytes_defaults_to_one_mib() -> None:
    from daimon.core.config import NotebookSettings

    s = NotebookSettings()
    assert s.max_source_bytes == 1_048_576, (
        "default source budget is 1 MiB, mirroring the host ceiling"
    )


def test_discord_health_port_defaults_to_8081(monkeypatch: pytest.MonkeyPatch) -> None:
    """Discord liveness port defaults to 8081 (distinct from mcp 8080 / scheduler 8082)."""
    monkeypatch.setenv("DAIMON_DATABASE__URL", "postgresql+asyncpg://u:p@h/d")
    monkeypatch.setenv("DAIMON_ANTHROPIC__API_KEY", "sk-test")
    monkeypatch.setenv("DAIMON_DISCORD__BOT_TOKEN", "discord-token")
    settings = load_settings(_env_file=None)
    assert settings.discord is not None, "discord subtree present when bot_token is set"
    assert settings.discord.health_port == 8081, "health_port defaults to 8081"


def test_discord_ignores_the_removed_per_caller_thread_sessions_setting(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Deployments that still set the removed variable keep booting."""
    monkeypatch.setenv("DAIMON_DATABASE__URL", "postgresql+asyncpg://u:p@h/d")
    monkeypatch.setenv("DAIMON_ANTHROPIC__API_KEY", "sk-test")
    monkeypatch.setenv("DAIMON_DISCORD__BOT_TOKEN", "discord-token")
    monkeypatch.setenv("DAIMON_DISCORD__PER_CALLER_THREAD_SESSIONS", "false")
    settings = load_settings(_env_file=None)
    assert settings.discord is not None, "a leftover removed setting must not break loading"
    assert not hasattr(settings.discord, "per_caller_thread_sessions"), (
        "the removed setting must not come back as a field"
    )


def test_discord_health_port_parsed_from_nested_env(monkeypatch: pytest.MonkeyPatch) -> None:
    """DAIMON_DISCORD__HEALTH_PORT overrides the liveness port."""
    monkeypatch.setenv("DAIMON_DATABASE__URL", "postgresql+asyncpg://u:p@h/d")
    monkeypatch.setenv("DAIMON_ANTHROPIC__API_KEY", "sk-test")
    monkeypatch.setenv("DAIMON_DISCORD__BOT_TOKEN", "discord-token")
    monkeypatch.setenv("DAIMON_DISCORD__HEALTH_PORT", "9091")
    settings = load_settings(_env_file=None)
    assert settings.discord is not None, "discord subtree present when bot_token is set"
    assert settings.discord.health_port == 9091, (
        "health_port parses from DAIMON_DISCORD__HEALTH_PORT"
    )


# --- GithubSettings tarball size caps ---


def test_github_settings_max_tarball_bytes_defaults_to_50_mib() -> None:
    from daimon.core.config import GithubSettings

    settings = GithubSettings()
    assert settings.max_tarball_bytes == 50 * 1024 * 1024, (
        "default raw tarball cap should be 50 MiB"
    )


def test_github_settings_max_tarball_decompressed_bytes_defaults_to_200_mib() -> None:
    from daimon.core.config import GithubSettings

    settings = GithubSettings()
    assert settings.max_tarball_decompressed_bytes == 200 * 1024 * 1024, (
        "default decompressed tarball cap should be 200 MiB"
    )


def test_github_settings_max_tarball_bytes_env_override_to_zero_disables(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """DAIMON_GITHUB__MAX_TARBALL_BYTES=0 must load as 0 (disables the guard)."""
    monkeypatch.setenv("DAIMON_DATABASE__URL", "postgresql+asyncpg://u:p@h/d")
    monkeypatch.setenv("DAIMON_ANTHROPIC__API_KEY", "sk-test")
    monkeypatch.setenv("DAIMON_GITHUB__MAX_TARBALL_BYTES", "0")
    settings = load_settings(_env_file=None)
    assert settings.github.max_tarball_bytes == 0, (
        "env var 0 must load as max_tarball_bytes == 0 (disables the cap)"
    )


# --- GithubSettings private_key base64-tolerant loading ---

_FAKE_PEM = "-----BEGIN RSA PRIVATE KEY-----\nMIIabc\nlmnop\n-----END RSA PRIVATE KEY-----\n"


def test_github_private_key_raw_pem_passes_through() -> None:
    """A raw multi-line PEM is stored unchanged (Fly / Cloud Run delivery)."""
    from daimon.core.config import GithubAppSettings

    settings = GithubAppSettings(private_key=_FAKE_PEM)
    assert settings.private_key is not None, "key should be set"
    assert settings.private_key.get_secret_value() == _FAKE_PEM, (
        "raw PEM must be stored byte-for-byte, unchanged"
    )


def test_github_private_key_base64_decodes_to_pem() -> None:
    """A base64-encoded PEM (single-line, env_file-safe) decodes back to the PEM."""
    import base64

    from daimon.core.config import GithubAppSettings

    encoded = base64.b64encode(_FAKE_PEM.encode()).decode()
    assert "-----BEGIN" not in encoded, "base64 must not contain PEM delimiters"
    settings = GithubAppSettings(private_key=encoded)
    assert settings.private_key is not None, "key should be set"
    assert settings.private_key.get_secret_value() == _FAKE_PEM, (
        "a base64-encoded PEM must decode to the original PEM"
    )


def test_github_private_key_none_stays_none() -> None:
    """Unset key remains None (deployments without a GitHub App)."""
    from daimon.core.config import GithubAppSettings

    settings = GithubAppSettings()
    assert settings.private_key is None, "unset private key must remain None"


# --- GithubSettings app_slug validation ---


def test_github_app_slug_defaults_to_none() -> None:
    """Unset app_slug remains None (deployment with no GitHub App install link)."""
    from daimon.core.config import GithubAppSettings

    settings = GithubAppSettings()
    assert settings.app_slug is None, "unset app_slug must remain None"


def test_github_app_slug_accepts_valid_slug() -> None:
    """A slug of letters, digits and hyphens is accepted unchanged."""
    from daimon.core.config import GithubAppSettings

    settings = GithubAppSettings(app_slug="acme-daimon-42")
    assert settings.app_slug == "acme-daimon-42", "valid slug must be stored unchanged"


def test_github_app_slug_rejects_empty_string() -> None:
    """An empty app_slug is rejected rather than silently accepted."""
    from daimon.core.config import GithubAppSettings

    with pytest.raises(ValidationError):
        GithubAppSettings(app_slug="")


def test_github_app_slug_rejects_slash() -> None:
    """A slug containing '/' is rejected (a URL fragment, not a slug)."""
    from daimon.core.config import GithubAppSettings

    with pytest.raises(ValidationError):
        GithubAppSettings(app_slug="acme/daimon")


def test_github_app_slug_rejects_dot() -> None:
    """A slug containing '.' is rejected."""
    from daimon.core.config import GithubAppSettings

    with pytest.raises(ValidationError):
        GithubAppSettings(app_slug="acme.daimon")


def test_github_app_slug_rejects_at_sign() -> None:
    """A slug containing '@' is rejected."""
    from daimon.core.config import GithubAppSettings

    with pytest.raises(ValidationError):
        GithubAppSettings(app_slug="acme@daimon")


def test_github_app_slug_rejects_leading_hyphen() -> None:
    """A slug with a leading hyphen is rejected."""
    from daimon.core.config import GithubAppSettings

    with pytest.raises(ValidationError):
        GithubAppSettings(app_slug="-acme-daimon")


def test_github_app_slug_rejects_over_length_cap() -> None:
    """A slug over the length cap is rejected."""
    from daimon.core.config import GithubAppSettings

    with pytest.raises(ValidationError):
        GithubAppSettings(app_slug="a" * 101)


# --- SlackSettings tests ---


def test_slack_settings_none_when_unset(monkeypatch: pytest.MonkeyPatch) -> None:
    """Non-Slack deployments boot unchanged — slack block is None with no DAIMON_SLACK__* vars."""
    monkeypatch.setenv("DAIMON_DATABASE__URL", "postgresql+asyncpg://u:p@h/d")
    monkeypatch.setenv("DAIMON_ANTHROPIC__API_KEY", "sk-test")
    monkeypatch.delenv("DAIMON_SLACK__SIGNING_SECRET", raising=False)
    monkeypatch.delenv("DAIMON_SLACK__APP_TOKEN", raising=False)
    monkeypatch.delenv("DAIMON_SLACK__CLIENT_ID", raising=False)
    monkeypatch.delenv("DAIMON_SLACK__CLIENT_SECRET", raising=False)
    settings = load_settings(_env_file=None)
    assert settings.slack is None, "slack block must be None with no DAIMON_SLACK__* vars"


def test_slack_settings_parsed_from_nested_env(monkeypatch: pytest.MonkeyPatch) -> None:
    """DAIMON_SLACK__* vars construct settings.slack with the right field values."""
    monkeypatch.setenv("DAIMON_DATABASE__URL", "postgresql+asyncpg://u:p@h/d")
    monkeypatch.setenv("DAIMON_ANTHROPIC__API_KEY", "sk-test")
    monkeypatch.setenv("DAIMON_SLACK__SIGNING_SECRET", "s" * 32)
    monkeypatch.setenv("DAIMON_SLACK__APP_TOKEN", "xapp-test")
    settings = load_settings(_env_file=None)
    assert settings.slack is not None, "slack block must be present when DAIMON_SLACK__* are set"
    assert settings.slack.app_token.get_secret_value() == "xapp-test", (
        "app_token must parse from DAIMON_SLACK__APP_TOKEN"
    )


def test_slack_settings_health_port_defaults_to_8083(monkeypatch: pytest.MonkeyPatch) -> None:
    """STURN-01: slack liveness port defaults to 8083 (distinct from mcp 8080 / discord 8081 / scheduler 8082)."""
    monkeypatch.setenv("DAIMON_DATABASE__URL", "postgresql+asyncpg://u:p@h/d")
    monkeypatch.setenv("DAIMON_ANTHROPIC__API_KEY", "sk-test")
    monkeypatch.setenv("DAIMON_SLACK__SIGNING_SECRET", "s" * 32)
    monkeypatch.setenv("DAIMON_SLACK__APP_TOKEN", "xapp-test")
    settings = load_settings(_env_file=None)
    assert settings.slack is not None, "slack block must be present when DAIMON_SLACK__* are set"
    assert settings.slack.health_port == 8083, (
        "health_port must default to 8083 (collision-free: mcp=8080, discord=8081, scheduler=8082)"
    )


# --- privacy_policy_url (CLEAN-05) ---


def test_privacy_policy_url_defaults_to_in_repo_doc_when_unset(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """No override → operator gets the in-repo PRIVACY.md, not a dead domain."""
    monkeypatch.setenv("DAIMON_DATABASE__URL", "postgresql+asyncpg://u:p@h/d")
    monkeypatch.setenv("DAIMON_ANTHROPIC__API_KEY", "sk-test")
    monkeypatch.delenv("DAIMON_PRIVACY_POLICY_URL", raising=False)
    settings = load_settings(_env_file=None)
    assert (
        str(settings.privacy_policy_url)
        == "https://github.com/pymc-labs/daimon/blob/main/PRIVACY.md"
    ), "default privacy_policy_url must point at the in-repo PRIVACY.md"


def test_privacy_policy_url_overrides_from_env(monkeypatch: pytest.MonkeyPatch) -> None:
    """DAIMON_PRIVACY_POLICY_URL lets an operator point at their own policy page."""
    monkeypatch.setenv("DAIMON_DATABASE__URL", "postgresql+asyncpg://u:p@h/d")
    monkeypatch.setenv("DAIMON_ANTHROPIC__API_KEY", "sk-test")
    monkeypatch.setenv("DAIMON_PRIVACY_POLICY_URL", "https://example.com/privacy")
    settings = load_settings(_env_file=None)
    assert str(settings.privacy_policy_url) == "https://example.com/privacy", (
        "DAIMON_PRIVACY_POLICY_URL must override the default privacy_policy_url"
    )


def test_slack_settings_max_concurrent_turns_per_tenant_defaults_to_3(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """STURN-06: per-tenant turn cap defaults to 3, mirroring DiscordSettings."""
    monkeypatch.setenv("DAIMON_DATABASE__URL", "postgresql+asyncpg://u:p@h/d")
    monkeypatch.setenv("DAIMON_ANTHROPIC__API_KEY", "sk-test")
    monkeypatch.setenv("DAIMON_SLACK__SIGNING_SECRET", "s" * 32)
    monkeypatch.setenv("DAIMON_SLACK__APP_TOKEN", "xapp-test")
    settings = load_settings(_env_file=None)
    assert settings.slack is not None, "slack block must be present when DAIMON_SLACK__* are set"
    assert settings.slack.max_concurrent_turns_per_tenant == 3, (
        "max_concurrent_turns_per_tenant must default to 3 (STURN-06 per-tenant cap)"
    )


# --- HubSettings tests ---


def test_hub_settings_default_to_unconfigured() -> None:
    settings = Settings(
        database=DatabaseSettings(url=PostgresDsn("postgresql+asyncpg://u:p@h/d")),
        anthropic=AnthropicSettings(api_key=SecretStr("sk-test")),
    )
    assert settings.hub.slack_configured is False, (
        f"slack hub must be unconfigured by default, got {settings.hub!r}"
    )
    assert settings.hub.discord_configured is False, (
        f"discord hub must be unconfigured by default, got {settings.hub!r}"
    )


def test_hub_settings_platform_configured_requires_both_id_and_secret() -> None:
    hub = HubSettings(discord_client_id="123")
    assert hub.discord_configured is False, "client id alone must not count as configured"
    hub = HubSettings(discord_client_id="123", discord_client_secret=SecretStr("s"))
    assert hub.discord_configured is True, "id plus secret must count as configured"


def test_hub_settings_accepts_a_fernet_shaped_signing_key() -> None:
    key = Fernet.generate_key().decode()
    hub = HubSettings(jwt_signing_key=SecretStr(key))
    assert hub.jwt_signing_key is not None and hub.jwt_signing_key.get_secret_value() == key, (
        f"a Fernet-generated key must be accepted unchanged, got {hub.jwt_signing_key!r}"
    )


def test_hub_settings_rejects_a_passphrase_signing_key() -> None:
    with pytest.raises(ValidationError, match="DAIMON_HUB__JWT_SIGNING_KEY"):
        HubSettings(jwt_signing_key=SecretStr("hunter2"))


def test_hub_settings_rejects_a_signing_key_of_the_wrong_length() -> None:
    short = base64.urlsafe_b64encode(b"\x00" * 16).decode()
    with pytest.raises(ValidationError, match="DAIMON_HUB__JWT_SIGNING_KEY"):
        HubSettings(jwt_signing_key=SecretStr(short))


def test_hub_settings_default_redirect_allowlist() -> None:
    hub = HubSettings()
    assert hub.allowed_client_redirect_uris == [
        "http://localhost:*",
        "http://127.0.0.1:*",
        "https://claude.ai/*",
        "https://claude.com/*",
        "https://chatgpt.com/connector/oauth/*",
        "https://www.cursor.com/agents/mcp/oauth/callback",
        "https://vscode.dev/redirect",
    ], f"got {hub.allowed_client_redirect_uris!r}"
    assert all(
        urlsplit(pattern).path not in {"", "/"}
        for pattern in hub.allowed_client_redirect_uris
        if pattern.startswith("https://")
    )


def test_hub_settings_redirect_allowlist_read_from_env(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("DAIMON_DATABASE__URL", "postgresql+asyncpg://u:p@h/d")
    monkeypatch.setenv("DAIMON_ANTHROPIC__API_KEY", "sk-test")
    monkeypatch.setenv("DAIMON_HUB__ALLOWED_CLIENT_REDIRECT_URIS", '["https://ide.example/*"]')
    settings = load_settings(_env_file=None)
    assert settings.hub.allowed_client_redirect_uris == ["https://ide.example/*"], (
        f"got {settings.hub.allowed_client_redirect_uris!r}"
    )


def test_hub_settings_read_from_nested_env(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("DAIMON_DATABASE__URL", "postgresql+asyncpg://u:p@h/d")
    monkeypatch.setenv("DAIMON_ANTHROPIC__API_KEY", "sk-test")
    monkeypatch.setenv("DAIMON_HUB__SLACK_CLIENT_ID", "slack-id")
    monkeypatch.setenv("DAIMON_HUB__SLACK_CLIENT_SECRET", "slack-secret")
    settings = load_settings(_env_file=None)
    assert settings.hub.slack_client_id == "slack-id", f"got {settings.hub.slack_client_id!r}"
    assert settings.hub.slack_configured is True, "env-provided id+secret must configure slack"


def test_thread_naming_defaults_on_with_bounded_input(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("DAIMON_DATABASE__URL", "postgresql+asyncpg://u:p@h/d")
    monkeypatch.setenv("DAIMON_ANTHROPIC__API_KEY", "sk-test")
    monkeypatch.delenv("DAIMON_THREAD_NAMING__ENABLED", raising=False)
    settings = load_settings(_env_file=None)
    assert settings.thread_naming.enabled is True, "auto thread naming is on by default"
    assert settings.thread_naming.max_input_chars == 2000, (
        "the naming prompt is bounded to 2000 chars of the opening message by default"
    )
    assert settings.thread_naming.timeout_seconds == 5.0, (
        "a mention waits at most 5 s for a title before the thread opens by default"
    )


def test_thread_naming_parsed_from_top_level_nested_env(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("DAIMON_DATABASE__URL", "postgresql+asyncpg://u:p@h/d")
    monkeypatch.setenv("DAIMON_ANTHROPIC__API_KEY", "sk-test")
    monkeypatch.setenv("DAIMON_THREAD_NAMING__ENABLED", "false")
    monkeypatch.setenv("DAIMON_THREAD_NAMING__MAX_INPUT_CHARS", "500")
    monkeypatch.setenv("DAIMON_THREAD_NAMING__TIMEOUT_SECONDS", "2.5")
    settings = load_settings(_env_file=None)
    assert settings.thread_naming.enabled is False, (
        "DAIMON_THREAD_NAMING__ENABLED=false must turn the feature off"
    )
    assert settings.thread_naming.max_input_chars == 500, (
        "DAIMON_THREAD_NAMING__MAX_INPUT_CHARS must override the input bound"
    )
    assert settings.thread_naming.timeout_seconds == 2.5, (
        "DAIMON_THREAD_NAMING__TIMEOUT_SECONDS must override the wait for a title"
    )


def test_slack_display_name_defaults_to_daimon() -> None:
    settings = SlackSettings(signing_secret=SecretStr("test"), app_token=SecretStr("xapp-test"))
    assert settings.bot_display_name == "daimon", "unset display name must preserve existing copy"


@pytest.mark.parametrize(
    "name", ["", "a" * 33, "bot@name", "bot#name", "bot:name", "bot`name", "bot\\name"]
)
def test_slack_display_name_rejects_invalid_names(name: str) -> None:
    with pytest.raises(ValidationError):
        SlackSettings(
            signing_secret=SecretStr("test"),
            app_token=SecretStr("xapp-test"),
            bot_display_name=name,
        )


def test_teams_tenant_id_canonicalizes_uuid_case() -> None:
    """An uppercase Entra portal paste normalizes to the canonical UUID form
    the resolver and provision_tenant both compare against."""
    settings = TeamsSettings(
        client_id=str(UUID(int=1)),
        client_secret=SecretStr("test"),
        tenant_id=str(UUID(int=0xABCDEF)).upper(),
    )
    assert settings.tenant_id == str(UUID(int=0xABCDEF))


def test_teams_tenant_id_rejects_non_uuid() -> None:
    with pytest.raises(ValidationError):
        TeamsSettings(
            client_id=str(UUID(int=1)),
            client_secret=SecretStr("test"),
            tenant_id="not-a-tenant-uuid",
        )


@pytest.mark.parametrize(
    "leftover", ['["00000000-0000-0000-0000-000000000007"]', "alice, not json"]
)
def test_a_leftover_teams_admin_user_ids_is_ignored(
    monkeypatch: pytest.MonkeyPatch, leftover: str
) -> None:
    """The removed admin list may still be set; startup must not fail on it."""
    monkeypatch.setenv("DAIMON_DATABASE__URL", "postgresql+asyncpg://u:p@h:5432/d")
    monkeypatch.setenv("DAIMON_ANTHROPIC__API_KEY", "sk-test")
    monkeypatch.setenv("DAIMON_TEAMS__CLIENT_ID", "id")
    monkeypatch.setenv("DAIMON_TEAMS__CLIENT_SECRET", "s")
    monkeypatch.setenv("DAIMON_TEAMS__TENANT_ID", str(UUID(int=1)))
    monkeypatch.setenv("DAIMON_TEAMS__ADMIN_USER_IDS", leftover)
    teams = load_settings(_env_file=None).teams
    assert teams is not None and teams.tenant_id == str(UUID(int=1)), "Teams still loads"
    assert "admin_user_ids" not in teams.model_dump(), "the old list is no longer read"


def test_completion_policy_validates_and_normalizes_uuid_keys(monkeypatch):
    import uuid

    monkeypatch.setenv("DAIMON_DATABASE__URL", "postgresql+asyncpg://u:p@h:5432/d")
    monkeypatch.setenv("DAIMON_ANTHROPIC__API_KEY", "sk-test")
    tenant = uuid.UUID("aaaaaaaa-0000-0000-0000-000000000001")
    monkeypatch.setenv("DAIMON_COMPLETION_PINGS", '{"AAAAAAAA-0000-0000-0000-000000000001": true}')
    assert load_settings(_env_file=None).completion_pings == {tenant: True}
    monkeypatch.setenv("DAIMON_COMPLETION_PINGS", '{"typo": true}')
    with pytest.raises(ValidationError):
        load_settings(_env_file=None)


def test_table_rendering_map_validates_and_normalizes_uuid_keys(monkeypatch):
    import uuid

    monkeypatch.setenv("DAIMON_DATABASE__URL", "postgresql+asyncpg://u:p@h:5432/d")
    monkeypatch.setenv("DAIMON_ANTHROPIC__API_KEY", "sk-test")
    tenant = uuid.UUID("aaaaaaaa-0000-0000-0000-000000000001")
    monkeypatch.setenv("DAIMON_TABLE_RENDERING", '{"AAAAAAAA-0000-0000-0000-000000000001": true}')
    assert load_settings(_env_file=None).table_rendering == {tenant: True}
    monkeypatch.setenv("DAIMON_TABLE_RENDERING", '{"not-a-uuid": true}')
    with pytest.raises(ValidationError):
        load_settings(_env_file=None)


@pytest.mark.parametrize("days", ["90", "7", "0"])
def test_security_audit_retention_environment(monkeypatch, days):
    monkeypatch.setenv("DAIMON_DATABASE__URL", "postgresql+asyncpg://u:p@h:5432/d")
    monkeypatch.setenv("DAIMON_ANTHROPIC__API_KEY", "sk-test")
    monkeypatch.setenv("DAIMON_SECURITY_AUDIT_RETENTION_DAYS", days)
    retention = load_settings(_env_file=None).retention
    assert retention.security_audit_days == int(days), "the old variable still sets it"


def test_retention_new_variable_wins_over_the_old_one(monkeypatch):
    monkeypatch.setenv("DAIMON_DATABASE__URL", "postgresql+asyncpg://u:p@h:5432/d")
    monkeypatch.setenv("DAIMON_ANTHROPIC__API_KEY", "sk-test")
    monkeypatch.setenv("DAIMON_SECURITY_AUDIT_RETENTION_DAYS", "7")
    monkeypatch.setenv("DAIMON_RETENTION__SECURITY_AUDIT_DAYS", "30")
    retention = load_settings(_env_file=None).retention
    assert retention.security_audit_days == 30, "the nested variable is the source of truth"


def test_security_audit_retention_default_and_negative_rejection(monkeypatch):
    monkeypatch.setenv("DAIMON_DATABASE__URL", "postgresql+asyncpg://u:p@h:5432/d")
    monkeypatch.setenv("DAIMON_ANTHROPIC__API_KEY", "sk-test")
    monkeypatch.delenv("DAIMON_SECURITY_AUDIT_RETENTION_DAYS", raising=False)
    assert load_settings(_env_file=None).retention.security_audit_days == 90, "default"
    monkeypatch.setenv("DAIMON_SECURITY_AUDIT_RETENTION_DAYS", "-1")
    with pytest.raises(ValidationError, match="greater than or equal to 0"):
        load_settings(_env_file=None)


@pytest.mark.parametrize("form", ["bare", "comma", "json", "padded-comma"])
def test_crypto_keys_accept_a_bare_key_a_comma_list_or_a_json_list(
    monkeypatch: pytest.MonkeyPatch, form: str
) -> None:
    """The documented raw `Fernet.generate_key()` value must boot, not raise SettingsError."""
    first, second = Fernet.generate_key().decode(), Fernet.generate_key().decode()
    raw = {
        "bare": first,
        "comma": f"{first},{second}",
        "json": f'["{first}", "{second}"]',
        "padded-comma": f" {first} , {second} ",
    }[form]
    monkeypatch.setenv("DAIMON_DATABASE__URL", "postgresql+asyncpg://u:p@h:5432/d")
    monkeypatch.setenv("DAIMON_ANTHROPIC__API_KEY", "sk-test")
    monkeypatch.setenv("DAIMON_CRYPTO__KEYS", raw)

    keys = [k.get_secret_value() for k in load_settings(_env_file=None).crypto.keys]

    assert keys == ([first] if form == "bare" else [first, second])


def test_crypto_keys_empty_env_means_no_keys(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("DAIMON_DATABASE__URL", "postgresql+asyncpg://u:p@h:5432/d")
    monkeypatch.setenv("DAIMON_ANTHROPIC__API_KEY", "sk-test")
    monkeypatch.setenv("DAIMON_CRYPTO__KEYS", "")

    assert load_settings(_env_file=None).crypto.keys == ()


def test_malformed_crypto_keys_json_never_echoes_key_text(monkeypatch: pytest.MonkeyPatch) -> None:
    """A typo in the JSON form must not print fragments of the keys in the boot error."""
    from daimon.core.config import load_crypto_settings

    first, second = Fernet.generate_key().decode(), Fernet.generate_key().decode()
    monkeypatch.setenv("DAIMON_DATABASE__URL", "postgresql+asyncpg://u:p@h:5432/d")
    monkeypatch.setenv("DAIMON_ANTHROPIC__API_KEY", "sk-test")
    monkeypatch.setenv("DAIMON_CRYPTO__KEYS", f'["{first}", "{second}]')

    for load in (lambda: load_settings(_env_file=None), load_crypto_settings):
        with pytest.raises(Exception) as exc_info:
            load()
        rendered = f"{exc_info.value}\n{exc_info.value!r}"
        for key in (first, second):
            assert key[:12] not in rendered, "a key fragment leaked into the error"
            assert key[-12:] not in rendered, "a key fragment leaked into the error"


def test_slack_settings_history_page_limit_defaults_to_discord_replay_depth(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The requested conversations.replies page size matches Discord's 100-message replay.

    Slack clamps the value per workspace, so a capped install still gets 15; an
    internal-app install gets the same depth a Discord thread does.
    """
    monkeypatch.setenv("DAIMON_DATABASE__URL", "postgresql+asyncpg://u:p@h/d")
    monkeypatch.setenv("DAIMON_ANTHROPIC__API_KEY", "sk-test")
    monkeypatch.setenv("DAIMON_SLACK__SIGNING_SECRET", "s" * 32)
    monkeypatch.setenv("DAIMON_SLACK__APP_TOKEN", "xapp-test")
    settings = load_settings(_env_file=None)
    assert settings.slack is not None, "slack block must be present when DAIMON_SLACK__* are set"
    assert settings.slack.history_page_limit == 100, (
        "history_page_limit must default to 100, the depth Discord replays"
    )


def test_slack_settings_history_page_limit_overrides_from_env(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An operator on an unclamped workspace can raise the page size to Slack's maximum."""
    monkeypatch.setenv("DAIMON_DATABASE__URL", "postgresql+asyncpg://u:p@h/d")
    monkeypatch.setenv("DAIMON_ANTHROPIC__API_KEY", "sk-test")
    monkeypatch.setenv("DAIMON_SLACK__SIGNING_SECRET", "s" * 32)
    monkeypatch.setenv("DAIMON_SLACK__APP_TOKEN", "xapp-test")
    monkeypatch.setenv("DAIMON_SLACK__HISTORY_PAGE_LIMIT", "1000")
    settings = load_settings(_env_file=None)
    assert settings.slack is not None
    assert settings.slack.history_page_limit == 1000, (
        "DAIMON_SLACK__HISTORY_PAGE_LIMIT must override the default page size"
    )


def test_slack_settings_history_page_limit_rejects_zero() -> None:
    """A page size Slack would refuse fails at boot, not on the first mention.

    conversations.replies answers ``invalid_limit`` for 0 and for anything above
    1000, and the listener boundary posts nothing on failure, so an unbounded
    field would turn a typo in .env into a workspace-wide silent bot.
    """
    from daimon.core.config import SlackSettings

    with pytest.raises(ValidationError):
        SlackSettings(signing_secret="s" * 32, app_token="xapp-test", history_page_limit=0)


def test_slack_settings_history_page_limit_rejects_above_slack_maximum() -> None:
    from daimon.core.config import SlackSettings

    with pytest.raises(ValidationError):
        SlackSettings(signing_secret="s" * 32, app_token="xapp-test", history_page_limit=1001)


def test_feedback_to_support_still_parses_a_per_tenant_map(monkeypatch):
    """Deprecated for `support_feedback`, read until `daimon features import-env` stores it."""
    import uuid

    monkeypatch.setenv("DAIMON_DATABASE__URL", "postgresql+asyncpg://u:p@h:5432/d")
    monkeypatch.setenv("DAIMON_ANTHROPIC__API_KEY", "sk-test")
    on = uuid.UUID("aaaaaaaa-0000-0000-0000-000000000001")
    assert load_settings(_env_file=None).support.feedback_to_support == {}
    monkeypatch.setenv(
        "DAIMON_SUPPORT__FEEDBACK_TO_SUPPORT", '{"AAAAAAAA-0000-0000-0000-000000000001": true}'
    )
    assert load_settings(_env_file=None).support.feedback_to_support == {on: True}
    monkeypatch.setenv("DAIMON_SUPPORT__FEEDBACK_TO_SUPPORT", '{"typo": true}')
    with pytest.raises(ValidationError):
        load_settings(_env_file=None)


@pytest.mark.parametrize("configured", [None, "false", "true"])
def test_routine_destination_is_required_only_by_explicit_opt_in(
    monkeypatch: pytest.MonkeyPatch, configured: str | None
) -> None:
    monkeypatch.setenv("DAIMON_DATABASE__URL", "postgresql+asyncpg://unused/db")
    monkeypatch.setenv("DAIMON_ANTHROPIC__API_KEY", "synthetic-test-key")
    monkeypatch.delenv("DAIMON_MCP__REQUIRE_ROUTINE_DESTINATION", raising=False)
    if configured is not None:
        monkeypatch.setenv("DAIMON_MCP__REQUIRE_ROUTINE_DESTINATION", configured)
    assert McpSettings().require_routine_destination is False
    assert load_settings(_env_file=None).mcp.require_routine_destination is (configured == "true")


@pytest.mark.parametrize("configured", [None, "false", "true"])
def test_discord_credential_expiry_requires_explicit_opt_in(monkeypatch, configured) -> None:
    monkeypatch.setenv("DAIMON_DATABASE__URL", "postgresql+asyncpg://unused/db")
    monkeypatch.setenv("DAIMON_ANTHROPIC__API_KEY", "synthetic-test-key")
    monkeypatch.setenv("DAIMON_DISCORD__BOT_TOKEN", "synthetic-bot-token")
    monkeypatch.delenv("DAIMON_DISCORD__CREDENTIAL_FORM_EXPIRY", raising=False)
    if configured is not None:
        monkeypatch.setenv("DAIMON_DISCORD__CREDENTIAL_FORM_EXPIRY", configured)
    assert (
        DiscordSettings(bot_token=SecretStr("synthetic-bot-token")).credential_form_expiry is False
    )
    actual = load_settings(_env_file=None).discord
    assert actual is not None and actual.credential_form_expiry is (configured == "true")


@pytest.mark.parametrize(
    "cutoff", ["1970-01-01T00:00:00Z", "2026-10-15T23:59:59Z", "garbage", "2026-10-16T00:00:00"]
)
def test_mcp_legacy_cutoff_rejects_unsafe_or_naive_dates(cutoff: str) -> None:
    with pytest.raises(ValidationError):
        McpSettings.model_validate({"legacy_token_cutoff": cutoff})


def test_mcp_legacy_window_is_explicit_bounded_and_expired_windows_boot_strict() -> None:
    from datetime import UTC, datetime, timedelta

    assert not McpSettings().allow_legacy_tokens
    with pytest.raises(ValidationError):
        McpSettings(allow_legacy_tokens=True)
    with pytest.raises(ValidationError):
        McpSettings(
            allow_legacy_tokens=True, legacy_token_cutoff=datetime.now(UTC) + timedelta(hours=7)
        )
    assert McpSettings(
        allow_legacy_tokens=True, legacy_token_cutoff=datetime.now(UTC) - timedelta(minutes=1)
    )


def _microsoft_env(monkeypatch: pytest.MonkeyPatch, **values: str) -> None:
    monkeypatch.setenv("DAIMON_DATABASE__URL", "postgresql+asyncpg://u:p@h:5432/d")
    monkeypatch.setenv("DAIMON_ANTHROPIC__API_KEY", "sk-test")
    for name, value in values.items():
        monkeypatch.setenv(f"DAIMON_MICROSOFT_ACCOUNTS__{name}", value)


def test_blank_microsoft_accounts_variables_leave_the_feature_off(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Compose files often pass unset variables through as empty strings."""
    _microsoft_env(monkeypatch, CLIENT_ID="", CLIENT_SECRET="", TENANT_ID="")
    settings = load_settings(_env_file=None)
    assert not settings.microsoft_accounts.configured, "blank values must read as unset"
    assert settings.microsoft_accounts_missing() == (), "an unused feature must not warn"
    assert not settings.microsoft_accounts_enabled, "an unused feature must stay off"


def test_blank_microsoft_authority_falls_back_to_the_default(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _microsoft_env(monkeypatch, AUTHORITY="")
    settings = load_settings(_env_file=None)
    assert str(settings.microsoft_accounts.authority) == "https://login.microsoftonline.com/", (
        "a blank authority must read as unset, not stop the service from starting"
    )


def test_partial_microsoft_accounts_setup_names_what_is_missing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _microsoft_env(monkeypatch, CLIENT_ID="app-1")
    settings = load_settings(_env_file=None)
    assert settings.microsoft_accounts_missing() == (
        "DAIMON_MICROSOFT_ACCOUNTS__CLIENT_SECRET",
        "DAIMON_MICROSOFT_ACCOUNTS__TENANT_ID",
        "DAIMON_CRYPTO__KEYS",
        "DAIMON_MCP__PUBLIC_URL",
    ), "a partial setup must name every missing setting"
    assert not settings.microsoft_accounts_enabled, "a partial setup must leave the feature off"


def test_malformed_microsoft_tenant_id_names_the_variable(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _microsoft_env(monkeypatch, TENANT_ID="contoso.onmicrosoft.com")
    with pytest.raises(ValidationError, match="DAIMON_MICROSOFT_ACCOUNTS__TENANT_ID"):
        load_settings(_env_file=None)


def test_azure_artifacts_parse_without_s3_credentials(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("DAIMON_DATABASE__URL", "postgresql+asyncpg://u:p@h/d")
    monkeypatch.setenv("DAIMON_ARTIFACTS__BACKEND", "azure_blob")
    monkeypatch.setenv("DAIMON_ARTIFACTS__AZURE_CLIENT_ID", "charts-identity")
    monkeypatch.setenv("DAIMON_ARTIFACTS__ENDPOINT_URL", "https://example.blob.core.windows.net")
    monkeypatch.setenv("DAIMON_ARTIFACTS__BUCKET", "charts")
    settings = load_settings(_env_file=None).artifacts
    assert settings is not None
    assert settings.backend == "azure_blob"
    assert settings.azure_client_id == "charts-identity"
    assert settings.azure_connection_string is None
    assert settings.url_ttl_seconds == 600


@pytest.mark.parametrize(
    "endpoint", ["https://example.blob.core.windows.net", "http://127.0.0.1:10001/devstoreaccount1"]
)
def test_azure_connection_string_cannot_target_remote_or_mismatched_endpoint(endpoint: str) -> None:
    with pytest.raises(ValidationError, match="loopback endpoint_url"):
        ArtifactsSettings(
            backend="azure_blob",
            endpoint_url=endpoint,
            bucket="charts",
            azure_connection_string="AccountName=devstoreaccount1;AccountKey=local;BlobEndpoint=http://127.0.0.1:10000/devstoreaccount1",
        )


def test_s3_still_requires_credentials() -> None:
    with pytest.raises(ValidationError, match="require access_key_id"):
        ArtifactsSettings(endpoint_url="https://s3.example.test", bucket="charts")


def test_azure_managed_identity_requires_https() -> None:
    with pytest.raises(ValidationError, match="HTTPS"):
        ArtifactsSettings(
            backend="azure_blob",
            endpoint_url="http://example.blob.core.windows.net",
            bucket="charts",
        )


@pytest.mark.parametrize(
    "extra",
    [
        ";blobendpoint=https://remote.blob.core.windows.net",
        ";BlobSecondaryEndpoint=https://remote.blob.core.windows.net",
        ";UseDevelopmentStorage=true",
    ],
)
def test_azurite_rejects_endpoint_overrides(extra: str) -> None:
    with pytest.raises(ValidationError, match="loopback endpoint_url"):
        ArtifactsSettings(
            backend="azure_blob",
            endpoint_url="http://127.0.0.1:10000/local",
            bucket="charts",
            azure_connection_string="AccountName=local;AccountKey=local;BlobEndpoint=http://127.0.0.1:10000/local"
            + extra,
        )


@pytest.mark.parametrize(
    "credentials",
    [
        {"access_key_id": "old-s3-key"},
        {"secret_access_key": "old-s3-secret"},
    ],
)
def test_azure_artifacts_reject_s3_secrets(credentials: dict[str, str]) -> None:
    with pytest.raises(ValidationError, match="reject S3"):
        ArtifactsSettings(
            backend="azure_blob",
            endpoint_url="https://example.blob.core.windows.net",
            bucket="charts",
            azure_client_id="charts-identity",
            **credentials,
        )


@pytest.mark.parametrize("suffix", ["/charts", "/charts/blob.png", "?sig=canary", "#fragment"])
def test_azure_artifacts_reject_non_account_urls(suffix: str) -> None:
    with pytest.raises(ValidationError, match="account URL"):
        ArtifactsSettings(
            backend="azure_blob",
            endpoint_url="https://example.blob.core.windows.net" + suffix,
            bucket="charts",
            azure_client_id="charts-identity",
        )


def test_azure_artifacts_reject_endpoint_userinfo() -> None:
    with pytest.raises(ValidationError, match="account URL"):
        ArtifactsSettings(
            backend="azure_blob",
            endpoint_url="https://user:password@example.blob.core.windows.net",
            bucket="charts",
            azure_client_id="charts-identity",
        )


def test_azure_artifacts_require_explicit_identity_despite_ambient_principals(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("AZURE_CLIENT_ID", "ambient-principal")
    monkeypatch.setenv("AZURE_CLIENT_SECRET", "ambient-secret")
    with pytest.raises(ValidationError, match="DAIMON_ARTIFACTS__AZURE_CLIENT_ID"):
        ArtifactsSettings(
            backend="azure_blob",
            endpoint_url="https://example.blob.core.windows.net",
            bucket="charts",
        )


def test_terms_url_is_unset_by_default_and_reads_from_env(monkeypatch: pytest.MonkeyPatch) -> None:
    """DAIMON_TERMS_URL turns the Terms link on; without it there is none."""
    monkeypatch.setenv("DAIMON_DATABASE__URL", "postgresql+asyncpg://u:p@h/d")
    monkeypatch.setenv("DAIMON_ANTHROPIC__API_KEY", "sk-test")
    monkeypatch.delenv("DAIMON_TERMS_URL", raising=False)
    assert load_settings(_env_file=None).terms_url is None, "no terms page unless configured"
    monkeypatch.setenv("DAIMON_TERMS_URL", "https://example.com/terms")
    assert str(load_settings(_env_file=None).terms_url) == "https://example.com/terms", (
        "DAIMON_TERMS_URL must set terms_url"
    )


@pytest.mark.parametrize(
    "url", ["http://tools.example.com/mcp", "https://user:pw@tools.example.com/mcp", "tools"]
)
def test_a_bearer_identity_server_must_be_plain_https(url: str) -> None:
    with pytest.raises(ValidationError, match="https URL"):
        SignedIdentityServer(
            name="tools",
            url=url,
            auth="bearer",
            requester_meta=True,
            workspaces=frozenset({"discord:1"}),
            agents=("Agent A",),
        )


def _bearer_server() -> SignedIdentityServer:
    return SignedIdentityServer(
        name="tools",
        url="https://tools.example.com/mcp",
        auth="bearer",
        requester_meta=True,
        workspaces=frozenset({"discord:1"}),
        agents=("Agent A",),
    )


def test_a_bearer_server_without_a_key_still_loads_off_the_mcp_service() -> None:
    settings = McpIdentitySettings(servers=[_bearer_server()])
    assert settings.names_requester
    assert not McpIdentitySettings().names_requester


def test_unscoped_names_holds_only_the_servers_that_opted_out_of_channel_scoping() -> None:
    """`channel_scoped` defaults to True, so only an explicit false lists a server."""
    scoped = _bearer_server()
    open_one = scoped.model_copy(update={"name": "open", "channel_scoped": False})
    settings = McpIdentitySettings(servers=[scoped, open_one])
    assert settings.unscoped_names == frozenset({"open"}), "only the opted-out server"
    assert McpIdentitySettings(servers=[scoped]).unscoped_names == frozenset()


def test_a_key_must_name_a_bearer_server() -> None:
    with pytest.raises(ValidationError, match="only servers whose auth is bearer"):
        McpIdentitySettings(servers=[_bearer_server()], bearers={"other": SecretStr("key")})


@pytest.mark.parametrize(
    ("parent", "nested"),
    [
        ('{"servers":[{"door":null}],"servers":[]}', None),
        ('{"SERVERS":[{"door":null}],"servers":[]}', None),
        ('{"servers":[{"door":null,"door":0}]}', "[]"),
        ('{"servers":[{"door":NaN}]}', "[]"),
        ('{"servers":[{"door":0}],"x":1,"X":1}', "[]"),
        ('{"servers":[{"door":0}],"x":1e400}', "[]"),
        (r'{"servers":[{"door":0}],"x":"\ud800"}', "[]"),
    ],
)
def test_overridden_identity_sources_keep_the_effective_empty_list(
    monkeypatch: pytest.MonkeyPatch, parent: str, nested: str | None
) -> None:
    monkeypatch.setenv("DAIMON_DATABASE__URL", "postgresql+asyncpg://u:p@h:5432/d")
    monkeypatch.setenv("DAIMON_MCP_IDENTITY", parent)
    if nested is None:
        monkeypatch.delenv("DAIMON_MCP_IDENTITY__SERVERS", raising=False)
    else:
        monkeypatch.setenv("DAIMON_MCP_IDENTITY__SERVERS", nested)
    identity = load_settings(_env_file=None).mcp_identity
    assert identity.servers == [], "the effective ordinary list stays empty"
    assert identity.model_dump()["servers"] == [], "the empty list keeps its public rendering"


def _declared_door() -> DoorServer:
    return DoorServer.model_validate({**_door_input(), "agents": ["Orchard"]})


def _door_input() -> dict[str, object]:
    return {
        "name": "orchard-ledger",
        "url": "https://orchard.example/mcp",
        "issuer": "daimon",
        "audience": "orchard-ledger",
        "workspaces": ["discord:1"],
        "door": {"tools": []},
    }


@pytest.mark.parametrize("reverse", [False, True])
@pytest.mark.parametrize("container", ["list", "tuple", "iterator", "typed", "enabled-list"])
def test_declared_door_partitions_with_original_order_and_revalidation(
    reverse: bool, container: str
) -> None:
    ordinary = {
        "name": "billing",
        "url": "https://billing.example/mcp",
        "issuer": "daimon",
        "audience": "https://billing.example",
    }
    if container == "typed":
        plain = SignedIdentityServer.model_validate(ordinary)
        door = _declared_door()
        shaped = [door, plain] if reverse else [plain, door]
    else:
        raw_door = _door_input()
        if container == "enabled-list":
            raw_door["door"] = {
                "tools": [],
                "erasure": True,
                "personal_claims": True,
                "private_answers": True,
            }
        items = [raw_door, ordinary] if reverse else [ordinary, raw_door]
        shaped = (
            items
            if container in ("list", "enabled-list")
            else tuple(items)
            if container == "tuple"
            else iter(items)
        )
    identity = McpIdentitySettings.model_validate({"servers": shaped})
    assert tuple(server.name for server in identity.ordinary_servers) == ("billing",)
    assert identity.door_names == frozenset({"orchard-ledger"})
    assert identity._door_entries[0][0] == (0 if reverse else 1)
    assert McpIdentitySettings.model_validate(identity).door_names == frozenset({"orchard-ledger"})
    assert tuple(entry["name"] for entry in identity.model_dump()["servers"]) == ("billing",)
    if container == "typed":
        assert identity.ordinary_servers[0] is plain
        assert identity.doors == (door,)


@pytest.mark.parametrize(
    ("change", "category"),
    [
        ({"door": None}, "registration"),
        ({"door": {}}, "tools"),
        ({"door": {"tools": [["x"]]}}, "tools"),
        ({"door": {"tools": [["x", 1]]}}, "tools"),
        ({"door": {"tools": [["x", "read"], ["x", "read"]]}}, "tools"),
        ({"door": {"tools": [["x", "write"]], "cannot_undo": ["x", "x"]}}, "cannot_undo"),
        ({"door": {"tools": [["x", "read"]], "cannot_undo": ["x"]}}, "cannot_undo"),
        ({"door": {"tools": [["x", "read"]], "titles": {"y": "Find a book"}}}, "titles"),
        ({"door": {"tools": [["x", "read"]], "titles": {"x": ""}}}, "titles"),
        ({"door": {"tools": [["x", "read"]], "titles": {"x": "y" * 41}}}, "titles"),
        ({"door": {"tools": [["x", "read"]], "titles": {"x": "Find\nit"}}}, "titles"),
        ({"door": {"tools": [["x", "read"]], "titles": {"x": "Find \u202eit"}}}, "titles"),
        ({"door": {"tools": [["x", "read"]], "titles": {"x": "<@1> *now*"}}}, "titles"),
        ({"door": {"tools": [["x", "read"]], "titles": {"x": 1}}}, "titles"),
        ({"door": {"tools": [["x", "read"]], "step_tools": {"y": {"kind": "read"}}}}, "step_tools"),
        ({"door": {"tools": [], "extra": True}}, "tools"),
        ({"door": {"tools": [["x", "read"]], "from_apps": []}}, "from_apps"),
        ({"door": {"tools": [["x", "read"]], "from_apps": {"x": "other"}}}, "from_apps"),
        ({"door": {"tools": [["x", "write"]], "from_apps": {}}}, "from_apps"),
        ({"door": {"tools": [["x", "file_edit"]]}}, "from_apps"),
        ({"name": "daimon-mcp"}, "name"),
        ({"name": "daimon-actions"}, "name"),
        ({"audience": "billing"}, "audience"),
        ({"url": "https://orchard.example/mcp?"}, "URL"),
        ({"url": "https://orchard.example/\u0081"}, "URL"),
        ({"workspaces": ["discord:1", "discord:1"]}, "workspace"),
        ({"workspaces": ["unknown:1"]}, "workspace"),
        ({"issuer": " "}, "audience"),
        ({"auth": "bearer"}, "registration"),
        ({"requester_meta": True}, "registration"),
        ({"agent_chat_requester": True}, "registration"),
        ({"wake_tools": ["x"]}, "registration"),
        ({"connection": True}, "registration"),
        ({"answers_per_person": False}, "registration"),
        ({"routine_claims": True}, "registration"),
        *[
            pytest.param({"door": {"tools": [], field: value}}, field, id=f"{field}-{value!r}")
            for field in ("erasure", "personal_claims", "private_answers")
            for value in (
                None,
                0,
                1,
                0.0,
                1.0,
                "true",
                "false",
                "0",
                "1",
                "",
                [],
                {},
                "private-input-must-not-appear",
            )
        ],
        *[
            pytest.param({field: True}, "registration", id=f"outer-{field}")
            for field in ("erasure", "personal_claims", "private_answers")
        ],
        pytest.param(
            {"door": {"tools": [["summary"]], "personal_claims": 1}},
            "tools",
            id="tools-error-first",
        ),
        pytest.param(
            {"door": {"tools": [], "erasure": 1, "personal_claims": 1, "private_answers": 1}},
            "erasure",
            id="erasure-error-first",
        ),
    ],
)
def test_declared_door_rejects_invalid_input_with_index_and_fixed_category(
    change: dict[str, object], category: str
) -> None:
    raw = {**_door_input(), **change}
    with pytest.raises(ValidationError) as caught:
        McpIdentitySettings.model_validate({"servers": [{"name": "bogus"}, raw]})
    errors = str(caught.value)
    assert "servers.1" in errors
    assert f"invalid door {category}" in errors
    door_errors = [
        issue["msg"]
        for issue in caught.value.errors(include_input=False)
        if issue["loc"] == ("servers", 1)
    ]
    assert door_errors == [f"Value error, invalid door {category}"]
    assert "orchard-ledger" not in errors
    assert "private-input-must-not-appear" not in errors


@pytest.mark.parametrize("collision", ["audience", "name"])
def test_declared_door_refuses_ordinary_collision_in_either_order(collision: str) -> None:
    ordinary = {
        "name": "billing",
        "url": "https://billing.example/mcp",
        "issuer": "daimon",
        "audience": "orchard-ledger",
    }
    door = _door_input()
    pattern = "invalid door audience"
    if collision == "name":
        ordinary.update(name="orchard-ledger", audience="https://billing.example")
        door["door"] = {"tools": [], "personal_claims": True}
        pattern = r"servers\[1\]: invalid door name"
    for items in ([ordinary, door], [door, ordinary]):
        with pytest.raises(ValidationError, match=pattern):
            McpIdentitySettings.model_validate({"servers": items})


def test_door_declaration_log_fields() -> None:
    from daimon.core.door_registration import door_declaration_digests, registration_digest
    from daimon.core.observability import redact_log_event

    identity = McpIdentitySettings.model_validate(
        {
            "servers": [
                _door_input(),
                {
                    "name": "billing",
                    "url": "https://billing.example/mcp",
                    "issuer": "daimon",
                    "audience": "billing",
                },
                _door_input()
                | {
                    "name": "auth-data",
                    "url": "https://auth.example/mcp",
                    "audience": "auth-data",
                },
            ]
        }
    )
    orchard, auth_data = identity.doors

    event = redact_log_event(
        None, "info", {"event": "door.declaration", "receivers": door_declaration_digests(identity)}
    )
    assert event == {
        "event": "door.declaration",
        "receivers": [
            {"name": "auth-data", "digest": registration_digest(auth_data)},
            {"name": "orchard-ledger", "digest": registration_digest(orchard)},
        ],
    }
    assert door_declaration_digests(McpIdentitySettings()) == []


def test_registration_digest_tracks_scope_but_ignores_set_order() -> None:
    from daimon.core.door_registration import DoorRegistration, registration_digest

    tools = [["summary", "read"], ["replace", "write"], ["remove", "needs_a_person"]]
    fields = {
        "name": "records",
        "url": "https://records.example/mcp",
        "issuer": "daimon",
        "audience": "records",
        "workspaces": ["discord:19"],
        "agents": ["item-a", "item-b"],
        "channel_scoped": False,
        "door": {"tools": tools, "cannot_undo": ["replace", "remove"]},
    }
    open_registration = DoorServer.model_validate(fields)
    reordered = DoorServer.model_validate(
        fields
        | {
            "agents": ["item-b", "item-a"],
            "door": {"tools": tools, "cannot_undo": ["remove", "replace"]},
        }
    )
    held = DoorServer.model_validate(fields | {"channel_scoped": True})
    assert registration_digest(open_registration) == "aUFGHfrBc9USYR3cPtZYhqi34UuzbGsl9S34yRcHYoQ"
    assert registration_digest(reordered) == "aUFGHfrBc9USYR3cPtZYhqi34UuzbGsl9S34yRcHYoQ"
    assert registration_digest(held) == "88VZhyvQkKV8H4Uqe3EU2E1y8z3KDplL3kFgHjsTUtY"

    expected = {
        (False, False): "aUFGHfrBc9USYR3cPtZYhqi34UuzbGsl9S34yRcHYoQ",
        (True, False): "DKEa9QBdcKdA8XirW1GGfcjZzJ3dHCH9xUzfMmEI0CM",
        (False, True): "qpwGgI3IXddqEULSABGAXouOhbW2a51qNjiX6v63Cqw",
        (True, True): "nMEzlUn643K6t2zU_KiUoV61uF22uJixFMk39scIxjk",
    }
    public_url = HttpUrl("https://relay.example/mcp")
    original = DoorRegistration.from_declaration(open_registration, public_url)
    assert original is not None
    for erasure, personal, private in product((None, False, True), repeat=3):
        declarations = (erasure, personal, private)
        supplied = {
            field: value
            for field, value in zip(
                ("erasure", "personal_claims", "private_answers"), declarations, strict=True
            )
            if value is not None
        }
        door = DoorServer.model_validate(fields | {"door": fields["door"] | supplied})
        expected_digest = expected[(personal is True, private is True)]
        assert registration_digest(door) == expected_digest, declarations
        registration = DoorRegistration.from_declaration(door, public_url)
        assert registration is not None
        assert registration.digest == expected_digest
        assert registration.name == "records"
        assert registration.local_url == "https://relay.example/mcp-identity/records"
        assert registration.upstream_url == "https://records.example/mcp"
        assert (registration == original) is (personal is not True and private is not True)

    reversed_tools = DoorServer.model_validate(
        fields | {"door": fields["door"] | {"tools": tools[::-1]}}
    )
    assert registration_digest(reversed_tools) == "GNV-lIHTsI9dMbW84CkzODmqPNN0T9pF0c3joIXzkco"


def test_registration_comparison_binds_its_exact_local_and_upstream_urls() -> None:
    from daimon.core.door_registration import DoorRegistration

    door = DoorServer.model_validate(_door_input())
    comparison = DoorRegistration.from_declaration(
        door, HttpUrl("https://relay.example/nested/mcp")
    )
    assert comparison is not None, "a validated deployment URL supplies the local route"
    assert comparison.name == "orchard-ledger", "the declaration supplies the route name"
    assert comparison.local_url == "https://relay.example/nested/mcp-identity/orchard-ledger"
    assert comparison.upstream_url == "https://orchard.example/mcp"
    moved = DoorRegistration.from_declaration(door, HttpUrl("https://other.example/mcp"))
    assert moved is not None and moved.digest == comparison.digest
    assert moved.local_url == "https://other.example/mcp-identity/orchard-ledger"
    assert DoorRegistration.from_declaration(door, None) is None
    assert DoorRegistration.from_declaration(door, HttpUrl("https://relay.example/mcp?q=1")) is None


@pytest.mark.parametrize(
    ("candidate", "receiver_match", "ordinary_match"),
    [
        ("https://bücher.example/mcp", True, False),
        ("https://xn--bcher-kva.example.:443/mcp/?page=2", True, True),
        ("https://xn--bcher-kva.example/a/../%6dcp", True, True),
        ("https://other.example/mcp", False, False),
        ("https://xn--bcher-kva.example:9443/mcp", False, False),
        ("https://xn--bcher-kva.example:0/mcp", False, True),
        ("https://xn--bcher-kva.example/tools", False, False),
        ("https://xn--bcher-kva.example:bad/mcp", None, False),
        ("/mcp", None, False),
    ],
)
def test_only_the_receiver_comparison_uses_the_http_hostname(
    candidate: str, receiver_match: bool | None, ordinary_match: bool
) -> None:
    from daimon.core.mcp_server_url import same_mcp_endpoint, same_receiver_endpoint

    endpoint = "https://xn--bcher-kva.example/mcp"
    assert same_receiver_endpoint(candidate, endpoint) is receiver_match
    assert same_mcp_endpoint(candidate, endpoint) is ordinary_match


def test_declared_door_accepts_a_bare_root_path() -> None:
    identity = McpIdentitySettings.model_validate(
        {"servers": [{**_door_input(), "url": "https://orchard.example/"}]}
    )
    assert identity.doors[0].url == "https://orchard.example/"


def test_an_ordinary_signed_entry_may_share_the_door_address_under_another_name() -> None:
    identity = McpIdentitySettings.model_validate(
        {
            "servers": [
                _door_input(),
                {
                    "name": "billing",
                    "url": "https://orchard.example/mcp",
                    "issuer": "daimon",
                    "audience": "https://orchard.example",
                },
            ]
        }
    )
    assert tuple(server.name for server in identity.ordinary_servers) == ("billing",)
    assert identity.door_names == frozenset({"orchard-ledger"})


@pytest.mark.parametrize(
    ("supplied", "expected", "tools"),
    [
        pytest.param({}, (False, False, False), [], id="omitted"),
        pytest.param(
            {"erasure": False, "personal_claims": False, "private_answers": False},
            (False, False, False),
            [],
            id="all-false",
        ),
        pytest.param({"erasure": True}, (True, False, False), [], id="erasure"),
        pytest.param({"personal_claims": True}, (False, True, False), [], id="personal"),
        pytest.param({"private_answers": True}, (False, False, True), [], id="private"),
        pytest.param(
            {"erasure": True, "personal_claims": True, "private_answers": True},
            (True, True, True),
            [],
            id="all-true",
        ),
        pytest.param(
            {"erasure": True, "personal_claims": True, "private_answers": True},
            (True, True, True),
            [["replace", "write"]],
            id="write-only",
        ),
    ],
)
def test_deployment_json_declares_a_door_without_a_signing_key(
    monkeypatch: pytest.MonkeyPatch,
    supplied: dict[str, bool],
    expected: tuple[bool, bool, bool],
    tools: list[list[str]],
) -> None:
    from daimon.core.door_registration import eligible_door_registrations

    monkeypatch.setenv("DAIMON_DATABASE__URL", "postgresql+asyncpg://u:p@h:5432/d")
    monkeypatch.delenv("DAIMON_MCP__PUBLIC_URL", raising=False)
    monkeypatch.delenv("DAIMON_MCP_IDENTITY__SIGNING_KEY", raising=False)
    raw = _door_input() | {"door": {"tools": tools, **supplied}}
    if tools:
        raw.update(agents=[], channel_scoped=False)
    monkeypatch.setenv("DAIMON_MCP_IDENTITY__SERVERS", json.dumps([raw]))
    settings = load_settings(_env_file=None)
    identity = settings.mcp_identity
    assert settings.mcp.public_url is None
    assert identity.signing_key is None
    assert identity.servers == []
    assert identity.model_dump()["servers"] == []
    assert identity.door_names == frozenset({"orchard-ledger"})
    assert identity.needs_signing_key is False
    (declaration,) = identity.doors
    assert declaration.agents == ()
    if tools:
        assert declaration.channel_scoped is False
        assert declaration.door.tools == (("replace", "write"),)
    else:
        assert declaration.door.tools == ()
    erasure, personal, private = expected
    assert declaration.door.erasure is erasure
    assert declaration.door.personal_claims is personal
    assert declaration.door.private_answers is private
    assert eligible_door_registrations(settings) == ()
    assert declaration.model_dump(mode="json")["door"] == {
        "tools": tools,
        "cannot_undo": [],
        "erasure": erasure,
        "personal_claims": personal,
        "private_answers": private,
    }


def test_deployment_json_rejects_non_boolean_personal_claims(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("DAIMON_DATABASE__URL", "postgresql+asyncpg://u:p@h:5432/d")
    raw = _door_input() | {
        "door": {"tools": [], "personal_claims": "private-input-must-not-appear"}
    }
    monkeypatch.setenv("DAIMON_MCP_IDENTITY__SERVERS", json.dumps([raw]))
    with pytest.raises(ValidationError) as caught:
        load_settings(_env_file=None)
    errors = str(caught.value)
    assert "mcp_identity.servers.0" in errors
    assert "invalid door personal_claims" in errors
    assert "private-input-must-not-appear" not in errors


def test_ordinary_selection_rejects_an_inserted_door_without_private_doors() -> None:
    identity = McpIdentitySettings()
    identity.servers.append(_declared_door())
    with pytest.raises(ValueError, match="invalid identity server selection"):
        _ = identity.ordinary_servers


@pytest.mark.parametrize("kind", ["raw", "reserved-bearer", "reserved-audience"])
def test_ordinary_selection_rejects_corruption_beside_a_declared_door(kind: str) -> None:
    identity = McpIdentitySettings(servers=[_declared_door()])
    if kind == "raw":
        identity.servers.append({"name": "billing"})  # type: ignore[arg-type]
    elif kind == "reserved-bearer":
        identity.servers.append(
            SignedIdentityServer(
                name="orchard-ledger",
                url="https://elsewhere.example/mcp",
                auth="bearer",
                workspaces=frozenset({"discord:1"}),
                agents=("Billing",),
            )
        )
    else:
        identity.servers.append(
            SignedIdentityServer(
                name="billing",
                url="https://elsewhere.example/mcp",
                issuer="daimon",
                audience="orchard-ledger",
            )
        )
    with pytest.raises(ValueError, match="invalid identity server selection"):
        _ = identity.ordinary_servers


def test_ordinary_identity_reassignment_still_works() -> None:
    settings = Settings.model_validate(
        {
            "database": {"url": "postgresql+asyncpg://u:p@h:5432/d"},
            "mcp_identity": {"servers": []},
        }
    )
    ordinary = SignedIdentityServer(
        name="billing", url="https://billing.example/mcp", issuer="daimon", audience="billing"
    )
    settings.mcp_identity = McpIdentitySettings(servers=[ordinary])
    assert settings.mcp_identity.ordinary_servers == (ordinary,)


def test_identity_reassignment_cannot_change_live_door_membership() -> None:
    settings = Settings(
        _env_file=None,
        database=DatabaseSettings(url="postgresql+asyncpg://u:p@h:5432/d"),
        mcp_identity=McpIdentitySettings(servers=[_declared_door()]),
    )
    with pytest.raises(ValueError, match="fresh settings"):
        settings.mcp_identity = McpIdentitySettings()
    with pytest.raises(ValueError, match="fresh settings"):
        del settings.mcp_identity
    assert settings.mcp_identity.door_names == frozenset({"orchard-ledger"})


def test_deleting_empty_identity_preserves_ordinary_assignment_but_cannot_introduce_a_door() -> (
    None
):
    settings = Settings(
        _env_file=None,
        database=DatabaseSettings(url="postgresql+asyncpg://u:p@h:5432/d"),
        mcp_identity=McpIdentitySettings(),
    )
    del settings.mcp_identity
    with pytest.raises(ValueError, match="fresh settings"):
        settings.mcp_identity = McpIdentitySettings(servers=[_declared_door()])
    settings.mcp_identity = McpIdentitySettings()
    assert settings.mcp_identity.door_names == frozenset()


@pytest.mark.parametrize(
    ("case", "expected"),
    [
        ("distinct", ("receiver-a", "receiver-b")),
        ("no-root", ()),
        ("no-agents", ("receiver-a", "receiver-b")),
        ("self", ("receiver-b",)),
        ("management", ("receiver-b",)),
        ("ordinary-upstream", ("receiver-b",)),
        ("ordinary-relay", ("receiver-b",)),
        ("watch", ("receiver-b",)),
        ("oauth", ("receiver-b",)),
        ("receiver-alias", ()),
        ("receiver-empty-agents-alias", ()),
        ("international-host", ()),
        ("declared-permissions", ("receiver-a", "receiver-b")),
        ("declared-permissions-conflict", ("receiver-b",)),
    ],
)
def test_receiver_eligibility_checks_all_registered_endpoints(
    case: str, expected: tuple[str, ...]
) -> None:
    from daimon.core.door_registration import eligible_door_registrations

    first = {
        **_door_input(),
        "name": "receiver-a",
        "audience": "receiver-a",
        "url": "https://first.example/mcp",
        "agents": ["example-agent"],
    }
    second = {
        **first,
        "name": "receiver-b",
        "audience": "receiver-b",
        "url": "https://second.example/mcp",
    }
    ordinary = {
        "name": "ordinary",
        "audience": "ordinary",
        "issuer": "example",
        "url": "https://ordinary.example/mcp",
    }
    config: dict[str, object] = {
        "database": {"url": "postgresql+asyncpg://example.invalid/example"},
        "mcp": {} if case == "no-root" else {"public_url": "https://app.example/mcp"},
        "mcp_identity": {"servers": [first, second, ordinary]},
    }
    match case:
        case "no-agents":
            first["agents"] = []
        case "self":
            first["url"] = "https://app.example/mcp-identity/receiver-a"
        case "management":
            first["url"] = "https://app.example/mcp/"
        case "ordinary-upstream":
            ordinary["url"] = "https://app.example/mcp-identity/receiver-a"
        case "ordinary-relay":
            first["url"] = "https://app.example/mcp-identity/ordinary"
        case "watch":
            config["watches"] = {
                "pollable_tools": [
                    {
                        "server": "https://first.example/mcp?variant=1",
                        "tool": "example_read",
                        "credential": "none",
                        "returns_chat": False,
                        "max_interval_floor_s": 60,
                        "label": "Example",
                    }
                ]
            }
        case "oauth":
            config["mcp_oauth"] = {
                "clients": [
                    {
                        "authorization_server_host": "first.example",
                        "mcp_servers": ["https://first.example/mcp"],
                        "client_id": "example",
                        "client_secret": SecretStr("synthetic"),
                    }
                ]
            }
        case "receiver-alias" | "receiver-empty-agents-alias":
            first["url"] = "https://app.example/mcp-identity/receiver-b/"
            if case == "receiver-empty-agents-alias":
                first["agents"] = []
        case "international-host":
            first["url"] = "https://bücher.example/mcp"
            second["url"] = "https://xn--bcher-kva.example/mcp"
        case "declared-permissions" | "declared-permissions-conflict":
            first["door"] = {
                "tools": [],
                "erasure": True,
                "personal_claims": True,
                "private_answers": True,
            }
            if case == "declared-permissions-conflict":
                ordinary["url"] = first["url"]
        case _:
            pass
    settings = Settings.model_validate(config)
    assert (
        tuple(registration.name for registration in eligible_door_registrations(settings))
        == expected
    )
    assert settings.mcp_identity.door_names == {"receiver-a", "receiver-b"}
    assert tuple(server.name for server in settings.mcp_identity.ordinary_servers) == ("ordinary",)


def _personal_receiver(
    name: str, url: str, *, workspace: str = "discord:19", **overrides: object
) -> dict[str, object]:
    return {
        **_door_input(),
        "name": name,
        "audience": name,
        "url": url,
        "workspaces": [workspace],
        "agents": ["example-agent"],
        "channel_scoped": False,
        "door": {"personal_claims": True, "tools": [["summary", "read"]]},
        **overrides,
    }


def _personal_registration_settings(
    servers: list[dict[str, object]],
    *,
    public_url: str | None = "https://app.example/mcp",
    hub_url: str | None = None,
    hub_configured: bool = True,
    **overrides: object,
) -> Settings:
    hub: dict[str, object] = {"public_url": hub_url}
    if hub_configured:
        hub.update(discord_client_id="example", discord_client_secret="synthetic")
    return Settings.model_validate(
        {
            "database": {"url": "postgresql+asyncpg://example.invalid/example"},
            "mcp": {"public_url": public_url},
            "hub": hub,
            "mcp_identity": {"servers": servers},
            **overrides,
        }
    )


@pytest.mark.parametrize("claims", [True, False])
def test_a_door_with_personal_claims_names_the_agent_chat_requester(claims: bool) -> None:
    door = {"tools": [["summary", "read"]], "personal_claims": claims}
    receiver = _personal_receiver("company", "https://company.example/mcp", door=door)
    identity = _personal_registration_settings([receiver]).mcp_identity
    assert identity.names_agent_chat_requester is claims


@pytest.mark.parametrize(
    ("overrides", "ordinary_names"),
    [
        pytest.param(
            {"door": {"tools": [["summary", "read"]], "private_answers": True}},
            ("receiver-a", "receiver-b"),
            id="omitted-with-private-comparison",
        ),
        pytest.param(
            {"door": {"tools": [["summary", "read"]], "personal_claims": False}},
            ("receiver-a", "receiver-b"),
            id="false",
        ),
        pytest.param({"channel_scoped": True}, ("receiver-a", "receiver-b"), id="scoped"),
        pytest.param(
            {"door": {"tools": [["replace", "write"]], "personal_claims": True}},
            ("receiver-a", "receiver-b"),
            id="write-only",
        ),
        pytest.param(
            {"workspaces": ["discord:019"]}, ("receiver-a", "receiver-b"), id="leading-zero"
        ),
        pytest.param(
            {"workspaces": ["discord:19%2F"]}, ("receiver-a", "receiver-b"), id="encoded-id"
        ),
        pytest.param(
            {"workspaces": ["slack:T19"]}, ("receiver-a", "receiver-b"), id="other-workspace-1"
        ),
        pytest.param(
            {"workspaces": ["teams:T19"]}, ("receiver-a", "receiver-b"), id="other-workspace-2"
        ),
    ],
)
def test_personal_registration_requires_an_explicit_unscoped_read(
    overrides: dict[str, object], ordinary_names: tuple[str, ...]
) -> None:
    from daimon.core.door_registration import eligible_door_registrations, personal_registrations

    settings = _personal_registration_settings(
        [
            _personal_receiver("receiver-a", "https://first.example/mcp") | overrides,
            _personal_receiver("receiver-b", "https://second.example/mcp"),
        ]
    )

    assert tuple(item.name for item in eligible_door_registrations(settings)) == ordinary_names
    assert tuple(item.key_url for item in personal_registrations(settings)) == (
        "https://app.example/personal/discord/mcp-identity/19/receiver-b",
    ), "only the receiver with an explicit unscoped read qualifies for personal access"


def test_a_receiver_that_lists_no_agent_still_takes_personal_reads() -> None:
    """Its connection asks the person's Spaces, the agent's setting and the room instead."""
    from daimon.core.door_registration import personal_registrations

    receiver = _personal_receiver("receiver-a", "https://first.example/mcp") | {"agents": []}
    assert [
        item.registration.name
        for item in personal_registrations(_personal_registration_settings([receiver]))
    ] == ["receiver-a"]


def test_personal_registration_selects_one_exact_workspace_and_server() -> None:
    from daimon.core.door_registration import personal_registration, personal_registrations

    settings = _personal_registration_settings(
        [
            _personal_receiver("records-c", "https://third.example/mcp"),
            _personal_receiver("records-b", "https://second.example/mcp", workspace="discord:21"),
            _personal_receiver("records-a", "https://first.example/mcp"),
        ]
    )

    assert tuple(item.key_url for item in personal_registrations(settings)) == (
        "https://app.example/personal/discord/mcp-identity/19/records-a",
        "https://app.example/personal/discord/mcp-identity/19/records-c",
        "https://app.example/personal/discord/mcp-identity/21/records-b",
    ), "enumeration follows workspace and server order"
    selected = personal_registration(
        settings, platform="discord", workspace_id="19", server="records-a"
    )
    assert selected is not None, "the exact workspace and server select a registration"
    assert selected.platform == "discord"
    assert selected.workspace_id == "19"
    assert selected.registration.name == "records-a"
    assert selected.registration.local_url == "https://app.example/mcp-identity/records-a"
    assert selected.key_url == "https://app.example/personal/discord/mcp-identity/19/records-a"
    assert selected.hub_url == "https://app.example/discord/mcp-identity/19/records-a"
    for platform, workspace, server in (
        ("discord", "21", "records-a"),
        ("discord", "19", "records-b"),
        ("discord", "019", "records-a"),
        ("discord", "19", "Records-a"),
        ("discord", "19", "records"),
        ("Discord", "19", "records-a"),
        ("slack", "19", "records-a"),
    ):
        assert (
            personal_registration(
                settings, platform=platform, workspace_id=workspace, server=server
            )
            is None
        ), (platform, workspace, server)


@pytest.mark.parametrize(
    "destination",
    ["management", "ordinary", "watch", "oauth", "receiver", "empty-agent", "own", "relay", "hub"],
)
def test_personal_addresses_cannot_collide_with_ordinary_connections(
    destination: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    from daimon.core import door_registration
    from daimon.core.mcp_server_url import same_receiver_endpoint

    key_url = "https://app.example/personal/discord/mcp-identity/19/receiver-a"
    first = _personal_receiver("receiver-a", "https://first.example/mcp")
    safe = _personal_receiver("receiver-b", "https://second.example/mcp")
    ordinary = {
        "name": "ordinary",
        "audience": "ordinary",
        "issuer": "example",
        "url": "https://ordinary.example/mcp",
    }
    servers = [first, safe, ordinary]
    ordinary_names = ("receiver-a", "receiver-b")
    overrides: dict[str, object] = {}
    match destination:
        case "management":
            overrides.update(
                public_url="https://app.example/discord/mcp-identity/19/receiver-a",
                hub_url="https://app.example",
            )
        case "ordinary":
            ordinary["url"] = "https://app.example:443/personal/discord/mcp-identity/19/receiver-a"
        case "watch":
            overrides["watches"] = {
                "pollable_tools": [
                    {
                        "server": "https://app.example/personal/discord/mcp-identity/19/%72eceiver-a",
                        "tool": "example_read",
                        "credential": "none",
                        "returns_chat": False,
                        "max_interval_floor_s": 60,
                        "label": "Example",
                    }
                ]
            }
        case "oauth":
            overrides["mcp_oauth"] = {
                "clients": [
                    {
                        "authorization_server_host": "app.example",
                        "mcp_servers": [key_url],
                        "client_id": "example",
                        "client_secret": "synthetic",
                    }
                ]
            }
        case "receiver":
            servers.append(
                _personal_receiver("receiver-c", key_url, door={"tools": [["summary", "read"]]})
            )
            ordinary_names = ("receiver-a", "receiver-b", "receiver-c")
        case "empty-agent":
            door = {"tools": [["summary", "read"]]}
            servers.append(_personal_receiver("receiver-c", key_url, agents=[], door=door))
            ordinary_names = ("receiver-a", "receiver-b", "receiver-c")
        case "own":
            first["url"] = key_url
        case "relay" | "hub":
            compared_address = {
                "relay": "https://app.example/mcp-identity/ordinary",
                "hub": "https://app.example/discord/mcp",
            }[destination]

            def unproved_for_one_address(left: str, right: str) -> bool | None:
                if {left, right} == {key_url, compared_address}:
                    return None
                return same_receiver_endpoint(left, right)

            monkeypatch.setattr(
                door_registration, "same_receiver_endpoint", unproved_for_one_address
            )

    settings = _personal_registration_settings(servers, **overrides)
    assert (
        tuple(item.name for item in door_registration.eligible_door_registrations(settings))
        == ordinary_names
    ), "ordinary receiver eligibility survives a personal address conflict"
    assert tuple(
        item.registration.name for item in door_registration.personal_registrations(settings)
    ) == ("receiver-b",), "the conflicting or unproved address excludes its personal registration"


def test_personal_addresses_cannot_claim_each_other() -> None:
    from daimon.core.door_registration import eligible_door_registrations, personal_registrations

    servers = [
        _personal_receiver("receiver-a", "https://first.example/mcp"),
        _personal_receiver("receiver-b", "https://second.example/mcp"),
    ]
    separate = _personal_registration_settings(
        servers,
        public_url="https://app.example/base/mcp",
        hub_url="https://login.example/base/personal",
    )
    assert tuple((item.key_url, item.hub_url) for item in personal_registrations(separate)) == (
        (
            "https://app.example/base/personal/discord/mcp-identity/19/receiver-a",
            "https://login.example/base/personal/discord/mcp-identity/19/receiver-a",
        ),
        (
            "https://app.example/base/personal/discord/mcp-identity/19/receiver-b",
            "https://login.example/base/personal/discord/mcp-identity/19/receiver-b",
        ),
    ), "the same prefix on different hosts keeps the entrances separate"

    colliding = _personal_registration_settings(
        servers,
        public_url="https://app.example/base/mcp",
        hub_url="https://app.example/base/personal",
    )
    assert tuple(item.name for item in eligible_door_registrations(colliding)) == (
        "receiver-a",
        "receiver-b",
    ), "the ordinary receiver routes still qualify"
    assert personal_registrations(colliding) == (), (
        "both entrances claim the same exact destinations"
    )


@pytest.mark.parametrize(
    ("public_url", "hub_url", "hub_configured", "expected_hub_url"),
    [
        (
            "https://app.example/base/mcp",
            "https://login.example/other",
            True,
            "https://login.example/other/discord/mcp-identity/19/receiver-a",
        ),
        ("https://app.example/base/mcp", "https://login.example/other", False, None),
        (None, "https://login.example/other", True, None),
        ("http://app.example/mcp", "https://login.example/other", True, None),
        ("https://app.example/base/mcp", "http://login.example/other", True, None),
    ],
    ids=[
        "distinct-prefixes",
        "hub-disabled",
        "application-missing",
        "application-invalid",
        "hub-invalid",
    ],
)
def test_personal_registration_preserves_independent_roots(
    public_url: str | None,
    hub_url: str,
    hub_configured: bool,
    expected_hub_url: str | None,
) -> None:
    from daimon.core.door_registration import (
        personal_registration,
        personal_registrations,
    )

    settings = _personal_registration_settings(
        [_personal_receiver("receiver-a", "https://first.example/mcp")],
        public_url=public_url,
        hub_url=hub_url,
        hub_configured=hub_configured,
    )
    registrations = personal_registrations(settings)
    selected = personal_registration(
        settings, platform="discord", workspace_id="19", server="receiver-a"
    )
    if public_url in (None, "http://app.example/mcp"):
        assert registrations == (), "an HTTPS application root is required"
        assert selected is None, "an invalid application root cannot supply an exact registration"
    else:
        assert selected is not None, "the account address is independent of the hub"
        assert registrations == (selected,)
        assert (
            selected.key_url
            == "https://app.example/base/personal/discord/mcp-identity/19/receiver-a"
        )
        assert selected.hub_url == expected_hub_url


@pytest.mark.parametrize(
    "root",
    [
        "http://login.example.test/base",
        "https:///base",
        "https://login.example.test:65536/base",
        "https://user@login.example.test/base",
        "https://login.example.test/base?query",
        "https://login.example.test/base#",
        "https://login.example.test/base//inside",
        "https://login.example.test/base/../inside",
        "https://login.example.test/base/%20",
        "https://login.example.test/base/with space",
    ],
)
def test_personal_root_rejects_unsafe_urls(root: str) -> None:
    from daimon.core.door_registration import personal_root

    with pytest.raises(ValueError, match="^invalid personal resource$"):
        personal_root(root)


_APP_TOOLS = [
    ["report", "read"],
    ["file_outline", "read"],
    ["file_facts", "read"],
    ["file_insert", "file_edit"],
    ["note_add", "write"],
    ["note_share", "needs_a_person"],
]
_APP_MAP = {
    "file_outline": "file",
    "file_facts": "facts",
    "file_insert": "file",
    "note_add": "everyday",
    "note_share": "sensitive",
}


def _app_door(tools: object = _APP_TOOLS, from_apps: object = _APP_MAP) -> DoorServer:
    return DoorServer.model_validate(
        {
            "name": "records",
            "url": "https://records.example/mcp",
            "issuer": "daimon",
            "audience": "records",
            "workspaces": ["discord:19"],
            "agents": ["item-a"],
            "channel_scoped": False,
            "door": {"tools": tools, **({} if from_apps is None else {"from_apps": from_apps})},
        }
    )


def test_an_entry_says_for_every_change_how_it_works_from_an_app() -> None:
    server = _app_door()
    assert server.door.from_apps == _APP_MAP, "one map holds every classification"
    assert DoorServer.model_validate(server.model_dump(mode="json")) == server, "and it survives"
    assert _app_door(from_apps=_APP_MAP | {"note_share": "chat_only"}), "a change may stay in chat"
    old = _app_door([["report", "read"], ["note_add", "write"]], None)
    assert "from_apps" not in old.model_dump(mode="json")["door"], "an old entry keeps its bytes"


@pytest.mark.parametrize(
    ("tool", "use"),
    [
        ("note_add", None),
        ("file_insert", None),
        ("note_add", "file"),
        ("note_share", "facts"),
        ("file_insert", "everyday"),
        ("file_insert", "chat_only"),
        ("report", "everyday"),
        ("file_outline", "chat_only"),
        ("not_declared", "everyday"),
        ("note_add", "unknown"),
    ],
)
def test_an_entry_with_a_wrong_or_missing_classification_never_loads(
    tool: str, use: str | None
) -> None:
    wrong = {name: value for name, value in _APP_MAP.items() if name != tool}
    with pytest.raises(ValidationError):
        _app_door(from_apps=wrong if use is None else wrong | {tool: use})


def test_a_file_edit_needs_the_map() -> None:
    with pytest.raises(ValidationError):
        _app_door([["report", "read"], ["file_insert", "file_edit"]], None)
    with pytest.raises(ValidationError, match="invalid door from_apps"):
        _app_door([["report", "read"], ["note_add", "write"]], {})
    assert "from_apps" not in _app_door([["report", "read"]], {}).model_dump(mode="json")["door"]


def test_reviewed_memory_repositories_default_empty_and_read_a_json_list(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("DAIMON_DATABASE__URL", "postgresql+asyncpg://u:p@h:5432/d")
    monkeypatch.setenv("DAIMON_ANTHROPIC__API_KEY", "sk-test")
    monkeypatch.delenv("DAIMON_REPO_MEMORY__REVIEWED_REPOSITORIES", raising=False)
    assert load_settings(_env_file=None).repo_memory.reviewed_repositories == ()
    monkeypatch.setenv("DAIMON_REPO_MEMORY__REVIEWED_REPOSITORIES", '["acme/notes"]')
    assert load_settings(_env_file=None).repo_memory.reviewed_repositories == ("acme/notes",)


@pytest.mark.parametrize(
    ("given", "kept"),
    [
        ('["acme/notes"]', ("acme/notes",)),
        ('[" Acme/Notes "]', ("Acme/Notes",)),
        ('["a-b/c.d_e-f", "x/y"]', ("a-b/c.d_e-f", "x/y")),
        ('["mona-cat_octo/' + "n" * 100 + '"]', ("mona-cat_octo/" + "n" * 100,)),
        ("[]", ()),
    ],
)
def test_reviewed_memory_repositories_accept_owner_name(
    monkeypatch: pytest.MonkeyPatch, given: str, kept: tuple[str, ...]
) -> None:
    monkeypatch.setenv("DAIMON_DATABASE__URL", "postgresql+asyncpg://u:p@h:5432/d")
    monkeypatch.setenv("DAIMON_ANTHROPIC__API_KEY", "sk-test")
    monkeypatch.setenv("DAIMON_REPO_MEMORY__REVIEWED_REPOSITORIES", given)
    assert load_settings(_env_file=None).repo_memory.reviewed_repositories == kept


@pytest.mark.parametrize(
    "entry",
    [
        "notes",
        "https://github.com/acme/notes",
        "github.com/acme/notes",
        "acme/notes.git",
        "acme/Notes.GIT",
        "acme/",
        "/notes",
        "acme/no tes",
        "acme/notes/",
        "",
        "  ",
        "acme/.",
        "acme/..",
        "-/notes",
        "acme./notes",
        "github.com/acme",
        "acme/" + "n" * 101,
        "a" * 101 + "/notes",
    ],
)
def test_reviewed_memory_repositories_refuse_what_can_never_match(
    monkeypatch: pytest.MonkeyPatch, entry: str
) -> None:
    monkeypatch.setenv("DAIMON_DATABASE__URL", "postgresql+asyncpg://u:p@h:5432/d")
    monkeypatch.setenv("DAIMON_ANTHROPIC__API_KEY", "sk-test")
    monkeypatch.setenv("DAIMON_REPO_MEMORY__REVIEWED_REPOSITORIES", json.dumps([entry]))
    with pytest.raises(ValidationError) as refused:
        load_settings(_env_file=None)
    errors = refused.value.errors()
    assert [error["loc"] for error in errors] == [("repo_memory", "reviewed_repositories")]
    assert "must be written owner/name" in errors[0]["msg"]
