"""Nested `pydantic-settings` for daimon-core. Constructed via `load_settings()`.

Never import a module-level settings singleton — callers construct once at the
edge (CLI entrypoint, test fixture) and inject downstream.
"""

from __future__ import annotations

import base64
import binascii
import ipaddress
import json
import os
import re
import ssl
import unicodedata
import uuid
from collections.abc import Mapping, Sequence
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from typing import TYPE_CHECKING, Annotated, Final, Literal, cast
from urllib.parse import urlsplit
from uuid import UUID

from daimon.core.anthropic_guard import ANTHROPIC_UNCONFIGURED_PLACEHOLDER
from daimon.core.constants import PENDING_DELETE_RETENTION_DAYS_DEFAULT
from daimon.core.features.registry import FEATURES, deployment_key, parse_deployment
from daimon.core.features.removed import (
    without_removed_blocks,
    without_removed_features,
    without_removed_fields,
    without_removed_server_fields,
)
from daimon.core.mcp_server_url import ascii_mcp_url, canonical_mcp_url, valid_door_url
from daimon.core.outbound.reach import DEFAULT_MAX_PEOPLE
from daimon.core.scope_cascade import CascadeMode
from daimon.core.tool_safety import (
    DAIMON_SERVER_NAME,
    PROXY_TOOL_NAME,
    UNLISTED_TOOL,
    ToolSafetyPolicy,
    is_daimon_server,
)
from daimon.core.tool_titles import TITLE_MAX_CHARS
from daimon_door import ToolKind, is_write, may_run_under_sitting, needs_exact_card, validate_tools
from pydantic import (
    AwareDatetime,
    BaseModel,
    BeforeValidator,
    ConfigDict,
    Field,
    HttpUrl,
    JsonValue,
    PostgresDsn,
    PrivateAttr,
    SecretStr,
    StrictBool,
    ValidationError,
    ValidationInfo,
    field_validator,
    model_validator,
)
from pydantic_settings import BaseSettings, NoDecode, SettingsConfigDict

if TYPE_CHECKING:
    from daimon.core.specs import SettingsFeature


class DatabaseSettings(BaseModel):
    url: PostgresDsn = Field(
        description=(
            "Postgres connection string used by the running application "
            "(SQLAlchemy async + asyncpg). Required."
        ),
    )
    test_url: PostgresDsn | None = Field(
        default=None,
        description=(
            "Postgres connection string for the test suite. Points at a "
            "dedicated database (e.g. daimon_test) so test runs never touch "
            "development data. Unset in production."
        ),
    )
    apply_role_timeouts: bool = Field(
        default=False,
        description=(
            "Enable PostgreSQL keepalives to drop dead connections, a 15-minute idle "
            "transaction limit to release abandoned locks, and a 60-second app statement "
            "limit to stop stalled SQL and lock waits."
        ),
    )
    pool_size: int = Field(
        default=5,
        ge=1,
        description=(
            "Persistent Postgres connections per process. Default 5; size against all "
            "application processes and the database connection limit."
        ),
    )
    max_overflow: int = Field(
        default=10,
        ge=0,
        description=(
            "Temporary Postgres connections above pool_size per process. Default 10; "
            "include these in the database connection budget. pool_size + max_overflow "
            "must be at least 4; smaller pools are rejected at engine startup to reserve "
            "independent preparation and mutation capacity with nested query headroom. "
            "Fence contenders release connections and permits between nonblocking "
            "attempts, retrying with 25-75 ms jitter for at most 5 seconds before "
            "retryable session busy."
        ),
    )
    pool_timeout: float = Field(
        default=30.0,
        gt=0,
        description=(
            "Seconds to wait for a free Postgres connection before failing. Default 30 seconds."
        ),
    )
    preparation_concurrency: int | None = Field(
        default=None,
        ge=1,
        description=(
            "Maximum concurrent session preparations holding a Postgres advisory-lock "
            "transaction per process. Unset uses half of pool_size (at least one), "
            "leaving connections for preparation's nested queries and turn outcomes. "
            "Keep this below pool_size so nested queries have headroom. Excess "
            "preparations wait in memory instead of timing out in the DB pool."
        ),
    )


class AnthropicSettings(BaseModel):
    api_key: SecretStr | None = Field(
        default=None,
        description=(
            "Anthropic API key used to authenticate all Managed Agents SDK calls. "
            "Required unless this deployment is OpenAI-only (see docs/providers.md's "
            "'Run on OpenAI'), in which case leave it unset."
        ),
    )
    legacy_api_key: SecretStr | None = Field(
        default=None,
        description=(
            "API key of the Anthropic workspace this deployment used before moving to the "
            "current one. Sessions stay in the workspace that created them, so after a move "
            "the current key cannot find older sessions. When set, this key is used only for "
            "a session or session file the current key cannot find: to read its conversation "
            "for a successor session, settle its usage, and delete it. Unset after the old "
            "sessions are gone."
        ),
    )
    base_url: HttpUrl = Field(
        default=HttpUrl("https://api.anthropic.com"),
        description=(
            "Base URL for the Anthropic API. Override only when routing through "
            "a proxy or a non-default API endpoint."
        ),
    )
    skills_requests_per_minute: int = Field(
        default=80,
        ge=1,
        description=(
            "Maximum Anthropic Skills API requests per minute in this process. "
            "Default 80 leaves headroom below the 100 requests/minute organization limit. "
            "Other deployments in the same organization share that limit."
        ),
    )

    def resolved_api_key(self) -> str:
        """The real key, or a placeholder for an OpenAI-only deployment.

        Never falls back to an ambient `ANTHROPIC_API_KEY`-style env var —
        unset means unset, exactly like every other explicit credential in
        this settings tree.
        """
        return (
            self.api_key.get_secret_value()
            if self.api_key is not None
            else ANTHROPIC_UNCONFIGURED_PLACEHOLDER
        )


class CLISettings(BaseModel):
    local_user: str = Field(
        default_factory=lambda: os.environ.get("USER", "daimon"),
        description=(
            "Display name used to identify the local operator running the CLI. "
            "Defaults to the $USER environment variable, falling back to "
            "'daimon' when unset."
        ),
    )


class LogSettings(BaseModel):
    level: Literal["DEBUG", "INFO", "WARNING", "ERROR"] = Field(
        default="INFO",
        description="Minimum log level emitted by the structured logger.",
    )


class ObservabilitySettings(BaseModel):
    health_interval_s: float = Field(
        default=30,
        ge=0,
        description=(
            "Seconds between runtime.health structured log lines from each long-running process. "
            "Default 30; set DAIMON_OBSERVABILITY__HEALTH_INTERVAL_S=0 to disable."
        ),
    )


class OpsSettings(BaseModel):
    alert_webhook_url: SecretStr | None = Field(
        default=None,
        description=(
            "Discord webhook URL for short operator alerts about new installs, Stripe top-ups, "
            "and Anthropic limits. Unset disables alerts. Keep the URL secret."
        ),
    )


class McpSettings(BaseModel):
    """MCP adapter config.

    Both fields are optional so deployments that don't run the MCP adapter
    keep working. The `create_mcp_app` factory re-validates presence at
    server-boot time (raises `BootstrapError` on miss); `ensure_mcp_vault` at
    session-create time skips silently when `public_url is None`.
    """

    jwt_secret: SecretStr | None = Field(
        default=None,
        description=(
            "Secret used to sign and verify MCP bearer tokens. Required to run the MCP adapter."
        ),
    )
    member_copy_limit: int = Field(
        default=5,
        ge=0,
        description=(
            "How many live copies one member may own of agents they copied while talking to "
            "them (fork_agent without admin). Admins are not limited. 0 turns member copies off."
        ),
    )
    legacy_token_cutoff: AwareDatetime | None = Field(
        default=None,
        description=(
            "UTC deadline for a temporary legacy-token deployment window. Dates before "
            "2026-10-16 or over six hours in the future are refused. At/after the deadline "
            "all unregistered tokens are rejected, regardless of issuance time. Internal "
            "tokens are always rejected without a registry row."
        ),
    )
    allow_legacy_tokens: bool = Field(
        default=False,
        description=(
            "Temporary minters-first deployment compatibility only. Requires a bounded "
            "legacy_token_cutoff; only non-internal legacy tokens qualify and stop working at that "
            "deadline even if the deployment is interrupted. Default false requires "
            "registered tokens immediately."
        ),
    )

    @model_validator(mode="after")
    def bounded_legacy_window(self) -> McpSettings:
        cutoff = self.legacy_token_cutoff
        now = datetime.now(UTC)
        if cutoff is not None and cutoff < datetime(2026, 10, 16, tzinfo=UTC):
            raise ValueError("legacy_token_cutoff must be on or after 2026-10-16 UTC")
        if cutoff is not None and cutoff > now + timedelta(hours=6):
            raise ValueError("legacy_token_cutoff cannot be more than six hours ahead")
        if self.allow_legacy_tokens and cutoff is None:
            raise ValueError("legacy compatibility requires an explicit cutoff")
        return self

    require_routine_destination: bool = Field(
        default=False,
        description=("Deprecated: use DAIMON_FEATURES__REQUIRE_ROUTINE_DESTINATION."),
    )
    public_url: HttpUrl | None = Field(
        default=None,
        description=(
            "Externally reachable base URL of the MCP server (the streamable "
            "endpoint, e.g. https://mcp.example.com/mcp). Required to run the "
            "MCP adapter — used to build OAuth/CLI/health route URLs and "
            "session-create metadata."
        ),
    )
    file_store_dir: Path | None = Field(
        default=None,
        description=(
            "On-disk directory for the media-tool FileStore. When unset, the "
            "server uses tempfile.gettempdir() / 'daimon-mcp-files' resolved "
            "at startup."
        ),
    )
    bundle_max_bytes: int = Field(
        default=25 * 1024 * 1024,
        description=(
            "Per-upload byte cap enforced by the bundle upload route. The "
            "default keeps headroom under a 32 MiB proxy request limit; raise "
            "it if the front end in front of the mcp service allows larger "
            "bodies."
        ),
    )
    bundle_uploads_per_hour: int = Field(
        default=20,
        description=(
            "Per-token cap on bundle upload route calls per rolling hour. "
            "Prevents a compromised or buggy caller from exhausting the "
            "Files API upload path. Set to 0 to disable (not recommended in "
            "production)."
        ),
    )
    skill_downloads_per_hour: int = Field(
        default=60,
        description=(
            "Most skill file downloads (GET /skill-files) one skill of one tenant may "
            "have per rolling hour. Each download reads the skill from the provider and "
            "builds its archive in memory. Set to 0 to disable (not recommended in "
            "production)."
        ),
    )
    coding_claim_attempts: int = Field(
        default=30,
        description=(
            "Most POST /coding-keys/claim calls one client address may make per "
            "window, valid code or not. Set to 0 to disable (not recommended in "
            "production)."
        ),
    )
    coding_claim_window_minutes: int = Field(
        default=10,
        ge=1,
        description="The window, in minutes, `coding_claim_attempts` is counted over.",
    )
    claim_forwarded_entries: int = Field(
        default=2,
        ge=0,
        description=(
            "How many of the rightmost X-Forwarded-For entries the claim route's rate "
            "limit keys on, joined. A proxy appends to the right, so these cannot be "
            "forged into another caller's key. 2 suits a load balancer that appends "
            "`<client>, <balancer>` and also direct calls; 0 ignores the header and "
            "keys on the socket peer. IPv6 addresses count by /64."
        ),
    )
    bundle_ttl_days: int = Field(
        default=90,
        description=(
            "How long an uploaded bundle is retained before deletion. A Claude "
            "agent's object on the Files API is deleted by the scheduler's "
            "pending-file sweeper, not by this process directly — a "
            "deployment running no scheduler will never reclaim these "
            "objects. For an agent on another provider, Daimon keeps the "
            "bundle itself and its retention sweep deletes it."
        ),
    )
    operator_calls_per_minute: int = Field(
        default=60,
        description=(
            "Per-token cap on tool calls an operator token (minted with "
            "`daimon mcp mint-operator-token`) may make per rolling minute, "
            "counted in each MCP process. Set to 0 to disable."
        ),
    )

    @property
    def app_root_url(self) -> str | None:
        """Base URL for the app-root routes (``/oauth/*``, ``/cli/*``,
        ``/healthz``), derived from ``public_url`` by dropping the trailing
        ``/mcp`` protocol segment.

        ``public_url`` points at the MCP streamable endpoint (``…/mcp``), but
        the OAuth/CLI/health routes are ``add_route``'d at the app root next to
        it — so clients building those URLs must not carry the ``/mcp`` suffix.
        Returns ``None`` when ``public_url`` is unset (no fabricated base)."""
        if self.public_url is None:
            return None
        return str(self.public_url).rstrip("/").removesuffix("/mcp").rstrip("/")


class McpOAuthClientSettings(BaseModel):
    """One OAuth client registered by hand, and the MCP servers it may sign in to."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    authorization_server_host: str = Field(min_length=1)
    mcp_servers: list[str] = Field(min_length=1)
    client_id: str = Field(min_length=1)
    client_secret: SecretStr
    token_endpoint_auth_method: Literal["client_secret_basic", "client_secret_post"] = (
        "client_secret_post"
    )
    authorization_endpoint: str | None = None
    token_endpoint: str | None = None
    scope: str | None = None
    send_resource: bool = True

    @field_validator("authorization_server_host")
    @classmethod
    def _bare_host(cls, value: str) -> str:
        host = value.strip().rstrip(".").lower()
        if not host or any(char in host for char in "/:@ "):
            raise ValueError("authorization_server_host must be a bare host name")
        return host

    @field_validator("mcp_servers")
    @classmethod
    def _public_https_servers(cls, value: list[str]) -> list[str]:
        # Imported here: the package pulls in the Anthropic SDK, which a plain
        # settings load should not pay for when no client is configured.
        from daimon.core.mcp_oauth.urls import McpUrlError, assert_public_https_url

        try:
            return [
                canonical_mcp_url(assert_public_https_url(url, what="mcp_servers entry"))
                for url in value
            ]
        except McpUrlError as err:
            raise ValueError(str(err)) from err

    @field_validator("authorization_endpoint", "token_endpoint")
    @classmethod
    def _public_https(cls, value: str | None) -> str | None:
        from daimon.core.mcp_oauth.urls import McpUrlError, assert_public_https_url

        if value is None:
            return None
        try:
            return assert_public_https_url(value, what="endpoint override")
        except McpUrlError as err:
            raise ValueError(str(err)) from err

    @field_validator("scope")
    @classmethod
    def _space_separated(cls, value: str | None) -> str | None:
        if value is None:
            return None
        if not value.split():
            raise ValueError("scope must name at least one scope, or be left out")
        return " ".join(value.split())


class McpOAuthSettings(BaseModel):
    clients: Annotated[list[McpOAuthClientSettings], NoDecode] = Field(
        default_factory=list[McpOAuthClientSettings],
        description=(
            "OAuth clients registered by hand, for authorization servers that offer no "
            "dynamic client registration. A JSON array; each entry has "
            "authorization_server_host (the bare host of the authorization server), "
            "mcp_servers (required: the exact https URLs of the MCP servers this client may "
            "be used for), client_id, client_secret, token_endpoint_auth_method "
            "(client_secret_post by default, or client_secret_basic), optional "
            "authorization_endpoint and token_endpoint overrides (public https), optional "
            "scope (space-separated; replaces the scopes the MCP server publishes) and "
            "send_resource (default true; false leaves the RFC 8707 resource parameter out "
            "of sign-in and refresh). A sign-in uses an entry only when its MCP server is "
            "listed and its authorization server is on that host. Every other sign-in "
            "registers a client dynamically. Either asks for offline_access when the "
            "authorization server offers it. Default: [] (always register)."
        ),
    )

    @field_validator("clients", mode="before")
    @classmethod
    def _parse_json(cls, value: object) -> object:
        # Decoded here, not by the settings source: a blank value (a compose
        # file passing `${DAIMON_MCP_OAUTH__CLIENTS:-}`) must mean "none", and
        # bad JSON must name this variable rather than the whole section.
        if not isinstance(value, str):
            return value
        if not value.strip():
            return []
        try:
            return json.loads(value)
        except json.JSONDecodeError as err:
            # The position only: the decoder's message can quote the value, a secret.
            raise ValueError(
                f"DAIMON_MCP_OAUTH__CLIENTS is not valid JSON "
                f"(line {err.lineno}, column {err.colno})"
            ) from None

    @field_validator("clients")
    @classmethod
    def _one_client_per_server(
        cls, value: list[McpOAuthClientSettings]
    ) -> list[McpOAuthClientSettings]:
        seen: set[str] = set()
        for url in (url for client in value for url in client.mcp_servers):
            if url in seen:
                raise ValueError(f"{url} is listed under more than one client")
            seen.add(url)
        return value


_HUB_SIGNING_KEY_BYTES = 32


class HubSettings(BaseModel):
    """OAuth-login MCP mounts for coding-agent clients.

    A platform's mount appears only when both its client id and secret are
    set; a deployment that sets neither runs exactly as before. The signing
    key is shared by both mounts and must be a base64url 32-byte key, the same
    shape as a Fernet key, so the proxy uses it directly rather than deriving
    one from the client secret (rotating a client secret would otherwise
    invalidate every issued login).
    """

    slack_client_id: str | None = Field(
        default=None,
        description=(
            "Slack OAuth app client ID for the /slack/mcp login mount. Register "
            "<hub origin>/slack/auth/callback as a redirect URL on the Slack app "
            "(see public_url)."
        ),
    )
    slack_client_secret: SecretStr | None = Field(
        default=None,
        description="Slack OAuth app client secret for the /slack/mcp login mount.",
    )
    discord_client_id: str | None = Field(
        default=None,
        description=(
            "Discord OAuth app client ID for the /discord/mcp login mount. "
            "Register <hub origin>/discord/auth/callback as a redirect URI on the "
            "Discord app (see public_url)."
        ),
    )
    discord_client_secret: SecretStr | None = Field(
        default=None,
        description="Discord OAuth app client secret for the /discord/mcp login mount.",
    )
    public_url: HttpUrl | None = Field(
        default=None,
        description=(
            "Origin the login mounts are served from, e.g. https://mcp.example.com. "
            "It becomes the OAuth issuer and callback base, so it must be the "
            "address coding agents connect to. Unset, the mounts use the origin "
            "of DAIMON_MCP__PUBLIC_URL. Set it to give the mounts a public "
            "hostname without moving the agents' /mcp endpoint, whose URL is "
            "stored in every agent's credential vault."
        ),
    )
    allowed_client_redirect_uris: list[str] = Field(
        default=[
            "http://localhost:*",
            "http://127.0.0.1:*",
            "https://claude.ai/*",
            "https://claude.com/*",
            "https://chatgpt.com/connector/oauth/*",
            "https://www.cursor.com/agents/mcp/oauth/callback",
            "https://vscode.dev/redirect",
        ],
        description=(
            "Addresses a hub login may send a person back to. Wildcards are allowed. "
            "An entry with an empty or root path allows every path on that host. "
            "Defaults cover apps on the person's own computer, Claude, ChatGPT, Cursor in a "
            "browser and VS Code. Setting this replaces the whole list."
        ),
    )
    jwt_signing_key: SecretStr | None = Field(
        default=None,
        description=(
            "Base64url 32-byte key that signs hub login tokens. Required when "
            "any hub mount is configured, and rejected at boot unless it "
            "decodes to exactly 32 bytes. Generate with Fernet.generate_key()."
        ),
    )

    @field_validator("jwt_signing_key")
    @classmethod
    def _check_signing_key(cls, value: SecretStr | None) -> SecretStr | None:
        """Reject anything but a 32-byte base64url key.

        FastMCP derives an HS256 secret and warns about short keys only for a
        ``str`` secret; the proxy is handed ``bytes``, which it uses raw. A
        passphrase would therefore be accepted silently as the signing secret.
        """
        if value is None:
            return value
        try:
            decoded = base64.urlsafe_b64decode(value.get_secret_value())
        except (binascii.Error, ValueError):
            decoded = b""
        if len(decoded) != _HUB_SIGNING_KEY_BYTES:
            raise ValueError(
                "DAIMON_HUB__JWT_SIGNING_KEY must be a base64url-encoded "
                f"{_HUB_SIGNING_KEY_BYTES}-byte key; generate one with "
                "python -c 'from cryptography.fernet import Fernet; "
                "print(Fernet.generate_key().decode())'"
            )
        return value

    @property
    def slack_configured(self) -> bool:
        return self.slack_client_id is not None and self.slack_client_secret is not None

    @property
    def discord_configured(self) -> bool:
        return self.discord_client_id is not None and self.discord_client_secret is not None


class ProgressPlansSettings(BaseModel):
    """Progress plans: the agent keeps a short plan the working card draws.

    `mode` is the deployment tier of the same cascade thread participation
    uses (deployment, workspace, channel, thread); the agent's
    `change_setting` tool and `/settings` write the other tiers when a person asks.
    """

    mode: CascadeMode = Field(
        default=CascadeMode.ON,
        description=(
            "Deprecated: use DAIMON_FEATURES__PROGRESS_PLANS. "
            'Deployment default for progress plans on the "Working on it…" card (Discord, '
            "Slack and Teams). On, the agent keeps a short checklist of a longer task's "
            "steps on the card and may add one-line updates on what it found and does "
            "next. off: shown only where a workspace, channel or thread is turned on. "
            "disabled: never shown, and cannot be turned on. on: shown everywhere unless "
            "turned off below."
        ),
    )


class McpContextSettings(BaseModel):
    """Per-turn context: each chat message is first shown to the agent's MCP servers
    that offer a context tool, and what they answer goes in front of it."""

    enabled: bool = Field(
        default=True,
        description=(
            "Before each chat turn, send the person's message to every MCP server the "
            "agent was connected to with a shared token that offers the context tool, "
            "and put each non-empty answer in front of the message as quoted data. A "
            "server without the tool is unaffected: it is looked up once in the "
            "background, never waited on, then left alone for six hours (one whose "
            "lookup fails is tried again after ten minutes, then ever less often). The servers "
            "receive the message text, without mentions, and an opaque id for the "
            "thread (rotating the first crypto key changes it). The call follows the "
            "agent's toolset and tool safety: with tool safety on, mark the tool a read "
            "in DAIMON_TOOL_SAFETY__EFFECTS (`<server>/context`). Unprompted replies, "
            "held turns, channels shared with another organisation and sealed channels "
            "ask nothing."
        ),
    )
    tenants: list[uuid.UUID] = Field(
        default_factory=list[uuid.UUID],
        description=(
            "Limit per-turn context to these tenants, by tenant UUID. Empty: every "
            "tenant. Configure DAIMON_MCP_CONTEXT__TENANTS as a JSON array."
        ),
    )
    tool: str = Field(
        default="context",
        min_length=1,
        description=(
            "Name of the tool to call. A server offers it when the tool's input takes a "
            "string `prompt` and a string `session` (the thread's id) and requires "
            "nothing else."
        ),
    )
    timeout_s: float = Field(
        default=2.0,
        gt=0,
        le=10,
        description=(
            "Seconds a turn waits for each server's answer. A server that fails or is slower "
            "adds nothing, and one that failed is not asked again for a minute. A "
            "server's MCP session is reused for ten minutes, so most turns cost one "
            "request per server that offers the tool."
        ),
    )


class ThreadParticipationSettings(BaseModel):
    """Organic thread participation: replying in a thread unprompted.

    Platform-agnostic settings (the store and tool are keyed by platform);
    the Discord and Teams adapters read them. `mode` is the deployment tier
    of a cascade (deployment, workspace, channel, thread) that the agent's
    `change_setting` tool and `/settings` write the other tiers of. `off` (the
    default) changes nothing for anyone: no classifier runs and every server
    behaves as today until someone asks the agent to follow a thread, or an
    admin turns a channel or the workspace on. `disabled` also refuses those
    requests. `on` follows every thread unless a lower tier says otherwise.
    """

    mode: CascadeMode = Field(
        default=CascadeMode.OFF,
        description=(
            "Deprecated: use DAIMON_FEATURES__PARTICIPATION. "
            "Deployment default for replying in threads unprompted. off: mention-only "
            "until a thread, channel or workspace is turned on. disabled: mention-only "
            "and cannot be turned on. on: follow every thread unless turned off below."
        ),
    )
    quiet_seconds: float = Field(
        default=8.0,
        gt=0,
        description=(
            "How long a followed thread must be quiet after an unprompted message before "
            "the agent decides whether to reply. A burst of messages is judged once, at "
            "the end."
        ),
    )
    max_per_hour: int = Field(
        default=20,
        ge=1,
        description="Backstop: maximum unprompted replies per thread per rolling hour.",
    )
    recent_messages_window: int = Field(
        default=10,
        ge=1,
        le=50,
        description="How many earlier thread messages the classifier sees before deciding.",
    )
    classifier_model: str = Field(
        default="claude-haiku-5-5",
        description=(
            "Model that decides whether a burst of unprompted messages deserves a reply. "
            "One short call per quiet burst; a small, fast model is the point. The call "
            "sets effort low, so pick a model that supports the effort parameter."
        ),
    )


class EnvironmentSettings(BaseModel):
    name: str = Field(
        default="",
        description="Deployment name. Empty selects production Discord command behavior.",
    )
    label: str = Field(
        default="",
        description=(
            "Environment chip text on MCP web pages, such as Staging. Empty falls back to the "
            "deployment name; both empty shows no chip. Does not affect Discord command sync."
        ),
    )


class AllowedWorkspacesSettings(BaseModel):
    """Which workspaces this deployment may set up or bring back, one list per platform.

    A list that is not set allows every workspace of its platform. A list that is set
    allows only its entries to be provisioned or have an archive cleared. A live
    workspace that is not listed keeps working until it is archived.
    """

    discord: Annotated[tuple[str, ...] | None, NoDecode] = Field(
        default=None,
        description=(
            "Discord server ids this deployment may set up or bring back, comma-separated. "
            "Not set: any server. Set: a server that is not listed is never set up, and an "
            "archived one is never brought back. A live server that is not listed keeps working "
            "until the bot leaves it."
        ),
    )
    slack: Annotated[tuple[str, ...] | None, NoDecode] = Field(
        default=None,
        description=(
            "Slack workspace ids (T...) this deployment may set up or bring back, "
            "comma-separated. Not set: any workspace. Set: the install page refuses a "
            "workspace that is not listed, and an archived one is never brought back."
        ),
    )
    teams: Annotated[tuple[str, ...] | None, NoDecode] = Field(
        default=None,
        description=(
            "Entra directory (tenant) ids this deployment may set up or bring back, "
            "comma-separated. Not set: any. Set: an organisation that is not listed is never "
            "set up, and an archived one is never brought back."
        ),
    )

    @field_validator("discord", "slack", "teams", mode="before")
    @classmethod
    def _split(cls, value: object) -> object:
        if value is None or (isinstance(value, str) and not value.strip()):
            return None  # a blank variable is not set, never "allow nobody"
        entries = _split_csv(value)
        if not entries:
            raise ValueError(
                "DAIMON_ALLOWED_WORKSPACES: list at least one id, or unset the variable"
            )
        return entries

    @field_validator("discord")
    @classmethod
    def _check_discord(cls, value: tuple[str, ...] | None) -> tuple[str, ...] | None:
        for entry in value or ():
            if not (
                entry.isascii()
                and entry.isdecimal()
                and str(int(entry)) == entry
                and int(entry) > 0
            ):
                raise ValueError(
                    f"DAIMON_ALLOWED_WORKSPACES__DISCORD: {entry!r} is not a Discord server id"
                )
        return value

    @field_validator("slack")
    @classmethod
    def _check_slack(cls, value: tuple[str, ...] | None) -> tuple[str, ...] | None:
        for entry in value or ():
            if not re.fullmatch(r"[A-Z0-9]+", entry):
                raise ValueError(
                    f"DAIMON_ALLOWED_WORKSPACES__SLACK: {entry!r} is not a Slack workspace id"
                )
        return value

    @field_validator("teams")
    @classmethod
    def _check_teams(cls, value: tuple[str, ...] | None) -> tuple[str, ...] | None:
        if value is None:
            return None
        try:
            return tuple(str(UUID(entry)) for entry in value)
        except ValueError:
            raise ValueError(
                "DAIMON_ALLOWED_WORKSPACES__TEAMS must list Entra directory ids (UUIDs)"
            ) from None


class DiscordSettings(BaseModel):
    """Discord adapter config.

    Optional so non-Discord deployments keep working. The ``__main__.py``
    entrypoint validates presence at boot time.
    """

    bot_token: SecretStr = Field(
        description="Discord bot token. Required to run the Discord adapter.",
    )
    command_guild_ids: list[int] = Field(
        default_factory=list[int],
        description=(
            "Guilds allowed to receive commands and events when the environment name is set. "
            "An empty list disables all guild ingress in non-production. DMs are not filtered "
            "by guild; the bot answers one only for a verified member of one of its tenants."
        ),
    )
    startup_replay_minutes: int = Field(
        default=0,
        ge=0,
        le=60,
        description=(
            "Recent Discord activity window in minutes scanned on startup for "
            "missed mentions and replies. Set 0 to disable catch-up."
        ),
    )
    startup_replay_channels_per_guild: int = Field(
        default=25,
        ge=1,
        le=100,
        description=(
            "Maximum recently active Discord channels and threads scanned per guild on startup."
        ),
    )
    startup_replay_messages_per_channel: int = Field(
        default=100,
        ge=1,
        le=1000,
        description=(
            "Maximum recent Discord messages scanned per channel or thread on startup. "
            "Current message gates and durable admissions prevent duplicate turns."
        ),
    )
    credential_form_expiry: bool = Field(
        default=False,
        description=(
            "Automatically retire expired, unclicked credential cards in place. "
            "Requires the existing single-posting-process wake poller switch. "
            "Default false starts no expiry task and adds no database or Discord calls. "
            "Failed card edits remain pending for retry; "
            "no credentials or waiting work are applied."
        ),
    )
    thread_open_notice_after_s: float = Field(
        default=3.0,
        ge=0,
        description=(
            "Seconds after an admitted opening mention before reacting to it to show that its "
            "Discord thread is still opening. Includes thread naming and Discord rate-limit "
            "waits. Set to 0 to react immediately. The reaction is removed when creation "
            "finishes; a failed creation is answered with a visible error reply."
        ),
    )
    protected_channel_notice_cooldown_min: float = Field(
        default=10.0,
        gt=0,
        description=(
            "Minutes before the same person is told again that Daimon can't reply in a "
            "channel whose Who can post rule is Nobody. Their mention gets a 🔒 reaction and "
            "a direct message naming the rule and who can change it; nothing else is posted "
            "and no turn runs. Kept in memory per person and channel, so a restart allows "
            "one more."
        ),
    )
    max_concurrent_turns_per_tenant: int = Field(
        default=3,
        description=(
            "Maximum number of agent turns a single tenant (Discord guild) may "
            "have in flight at once. Caps one noisy guild from starving others "
            "on the shared Anthropic key."
        ),
    )
    max_concurrent_turns: int | None = Field(
        default=None,
        ge=1,
        description=(
            "Maximum Discord agent turns running across all guilds and DMs in this process. "
            "Unset leaves deployment-wide admission unlimited. Excess turns wait in the "
            "turn queue (see turn_queue); continuation wakes keep their existing admission path."
        ),
    )
    turn_card_unrecoverable_after_s: int = Field(
        default=86400,
        ge=1,
        description=(
            "Minimum age in seconds before Discord can retire a card after definite "
            "recovery failure or repeated failed recovery passes. Must be at least the longest "
            "turn time limit (180 minutes) plus 15 minutes. Recovery runs at startup and "
            "periodically, and deletes a known pending card when the bot has Manage Messages "
            "permission."
        ),
    )
    turn_card_unrecoverable_after_attempts: int = Field(
        default=3,
        ge=2,
        description=(
            "Failed Discord card recovery passes required before an aged intent can "
            "be retired without a definite platform failure. Count persists across restarts."
        ),
    )

    @field_validator("turn_card_unrecoverable_after_s")
    @classmethod
    def _stale_card_age_exceeds_turn_ceiling(cls, age_s: int) -> int:
        # Import after config is initialized: turn.__init__ imports admission,
        # which imports config, so a module-level import would form a cycle.
        from daimon.core.turn.ceiling import LONGEST_TURN_CEILING_S

        # A card's turn may run to the longest time limit; it is not stale before that.
        if age_s < LONGEST_TURN_CEILING_S + 15 * 60:
            raise ValueError(
                "turn card unrecoverable age must be at least the longest turn time limit "
                "plus 15 minutes"
            )
        return age_s

    health_port: int = Field(
        default=8081,
        description=(
            "Port for the Discord process's liveness endpoint. Must not "
            "collide with the mcp process (8080) or the scheduler process "
            "(8082) — all process groups share one host."
        ),
    )
    qa_bot_user_ids: tuple[str, ...] = Field(
        default=(),
        description=(
            "Discord user ids of automated QA bots allowed to start turns by "
            "mention or reply to a recorded agent post. Bot-authored messages "
            "are rejected by default; these are allow-listed so a harness can "
            "drive addressed turns end-to-end without a human. Several are "
            "supported because admin-gated tools "
            "need a caller holding Manage Server while the refusal paths need "
            "one without it. Leave empty outside test deployments -- an "
            "allow-listed bot spends real credit. As a tuple field this must "
            'be set as a JSON array, e.g. \'["123","456"]\'. Daimon\'s own id '
            "is refused at the gate even if listed."
        ),
    )
    bot_display_name: str = Field(
        default="daimon",
        # Constrained because the value flows into user-facing surfaces with
        # hard limits: slash-command descriptions carry fixed copy around the
        # name and must stay under Discord's 100-char cap (hence 32), and the
        # excluded characters are regex-replacement / Discord-markdown /
        # mention metacharacters that would corrupt those render sites.
        min_length=1,
        max_length=32,
        pattern=r"^[^\\`@#:]+$",
        description=(
            "The bot's presented name across user-facing Discord render sites "
            "(@mentions, setup messages, help text, privacy panel copy). Defaults "
            "to 'daimon' so unset deployments render byte-identical output. Set "
            "to a distinct name (e.g. 'daimon-staging') so a non-production "
            "deployment is visibly distinct in-channel."
        ),
    )


class SlackSettings(BaseModel):
    """Slack adapter config.

    Optional so non-Slack deployments boot unchanged — the block is ``None``
    when no ``DAIMON_SLACK__*`` env vars are present. Mirrors ``DiscordSettings``.

    The OAuth/install flow reads these fields: ``client_id`` / ``client_secret``
    for the code-exchange, ``signing_secret`` for request verification,
    ``app_token`` for Socket Mode.
    """

    bot_display_name: str = Field(
        default="daimon",
        # Keep surrounding Block Kit copy within Slack's limits and exclude
        # mention, markdown, and emoji-shortcode metacharacters.
        min_length=1,
        max_length=32,
        pattern=r"^[^\\`@#:]+$",
        description="The bot's presented name in Slack setup, help, and privacy messages.",
    )
    signing_secret: SecretStr = Field(
        description=(
            "Slack request-signing secret used to verify inbound HTTP "
            "requests. Required — keeps the whole Slack block None when no "
            "DAIMON_SLACK__* vars are set."
        ),
    )
    app_token: SecretStr = Field(
        description="Slack app-level token (xapp-...) used to open the Socket Mode connection.",
    )
    client_id: str | None = Field(
        default=None,
        description="Slack OAuth app client ID, used during the 'Add to Slack' install flow.",
    )
    client_secret: SecretStr | None = Field(
        default=None,
        description="Slack OAuth app client secret, used during the 'Add to Slack' install flow.",
    )
    qa_bot_user_ids: tuple[str, ...] = Field(
        default=(),
        description=(
            "Slack user ids of automated QA bots allowed to start turns by "
            "mention. Bot-authored mentions are ignored by default; an "
            "allow-listed bot runs as a plain workspace member, never a Slack "
            "admin, so a harness can drive addressed turns end-to-end without "
            "a human. Leave empty outside test deployments -- an allow-listed "
            "bot spends real credit. As a tuple field this must be set as a "
            'JSON array, e.g. \'["U123","U456"]\'. Daimon\'s own id is '
            "refused even if listed."
        ),
    )
    max_concurrent_turns_per_tenant: int = Field(
        default=3,
        description=(
            "Maximum number of agent turns a single tenant (Slack workspace) "
            "may have in flight at once. Caps one noisy workspace from "
            "starving others on the shared Anthropic key."
        ),
    )
    history_page_limit: int = Field(
        default=100,
        ge=1,
        le=1000,
        description=(
            "Messages requested per conversations.replies call when replaying "
            "thread history. Slack clamps this per workspace: an app "
            "commercially distributed outside the Marketplace gets 15 whatever "
            "it asks for, an internal-app install gets the full page up to "
            "1000, which is also the largest value Slack accepts. The default "
            "matches the 100 messages Discord replays; every replayed message "
            "is first-turn context the model pays for."
        ),
    )
    health_port: int = Field(
        default=8083,
        description=(
            "Port for the Slack process's liveness endpoint. Must not collide "
            "with the mcp process (8080), the discord process (8081), or the "
            "scheduler process (8082) — all process groups share one host."
        ),
    )


class TeamsSettings(BaseModel):
    """Microsoft Teams adapter config.

    Optional so non-Teams deployments boot unchanged — the block is ``None``
    when no ``DAIMON_TEAMS__*`` env vars are present. Mirrors ``SlackSettings``.

    ``client_id`` / ``client_secret`` / ``tenant_id`` are the Entra app
    registration the Bot Framework posts activities to; ``port`` is the HTTP
    ingress the SDK's FastAPI adapter binds (``/api/messages`` plus the
    ``/healthz`` / ``/readyz`` endpoints served by the same listener);
    ``enabled`` gates ``/api/messages`` without taking the process down.
    """

    client_id: str = Field(
        description=(
            "Entra (Azure AD) app registration client ID the Teams bot "
            "authenticates as — also the audience inbound Bot Framework JWTs "
            "are validated against."
        ),
    )
    client_secret: SecretStr = Field(
        description=(
            "Entra app registration client secret, used to mint Bot Framework "
            "tokens for outbound sends."
        ),
    )
    tenant_id: str = Field(
        description=(
            "Entra tenant ID the app registration lives in. A single-tenant "
            "bot only answers activities whose conversation and channel-data "
            "tenant both equal this value."
        ),
    )
    max_concurrent_turns_per_tenant: int = Field(
        default=3,
        description=(
            "Maximum number of agent turns a single Teams tenant may have "
            "in flight at once. Caps one noisy tenant from starving others "
            "on the shared Anthropic key."
        ),
    )
    port: int = Field(
        default=3978,
        description=(
            "Port for the Teams process's HTTP ingress and health endpoints "
            "(/api/messages, /healthz, /readyz). The Bot Framework messaging "
            "endpoint must be configured to reach this listener."
        ),
    )
    enabled: bool = Field(
        default=True,
        description=(
            "When False, /api/messages answers 503 while the health endpoints "
            "stay live — the process keeps running so ingress can be "
            "re-enabled without a redeploy."
        ),
    )
    public_url: HttpUrl | None = Field(
        default=None,
        description=(
            "Externally reachable base URL of the Teams service (the Bot "
            "Framework messaging endpoint without /api/messages). Graph's change "
            "notifications for private and shared channels post to it."
        ),
    )
    admin_team_id: str | None = Field(
        default=None,
        description=(
            "Entra group ID of the team whose owners administer this deployment "
            "from Teams: admins get the admin role in turns, create routines, "
            "replace shared keys, top up and see everyone's usage. Adding an "
            "admin means making them an owner of that team; no redeploy. The "
            "app must be installed in that team. To find the ID, open the "
            "team's ⋯ menu in Teams, choose Get link to team and copy the "
            "groupId parameter. Unset: nobody is an admin."
        ),
    )

    @field_validator("admin_team_id")
    @classmethod
    def _canonicalize_admin_team_id(cls, value: str | None) -> str | None:
        """Compare against the canonical lowercase form Graph and activities use."""
        if value is None or not value.strip():
            return None
        try:
            return str(UUID(value))
        except ValueError:
            raise ValueError(
                "DAIMON_TEAMS__ADMIN_TEAM_ID must be the team's Entra group ID UUID"
            ) from None

    @field_validator("tenant_id")
    @classmethod
    def _canonicalize_tenant_id(cls, value: str) -> str:
        """Normalize to the canonical lowercase UUID form and reject non-UUIDs.

        The resolver canonicalizes activity tenant ids and compares them to
        this value, and ``provision_tenant`` hashes ``workspace_id`` into the
        deterministic tenant uuid — an uppercase portal paste must not yield
        a provisioned row the resolver cannot match.
        """
        try:
            return str(UUID(value))
        except ValueError:
            raise ValueError(
                "DAIMON_TEAMS__TENANT_ID must be the Entra directory tenant's UUID"
            ) from None


_DEFAULT_PORTS = {"http": 80, "https": 443}


def origin_of(url: str) -> str:
    """`scheme://host[:port]` of a URL as a browser writes it: lowercase, default port left out."""
    parts = urlsplit(url)
    host = (parts.hostname or "").lower()
    if ":" in host:
        host = f"[{host}]"
    port = parts.port
    suffix = "" if port is None or port == _DEFAULT_PORTS.get(parts.scheme) else f":{port}"
    return f"{parts.scheme}://{host}{suffix}"


WebProvider = Literal["discord", "slack", "microsoft", "google"]
WebModuleKey = Literal[
    "chat",
    "agents",
    "channels",
    "routines",
    "workflows",
    "artifacts",
    "credits",
    "integrations",
    "admin",
    "evals",
]
_WEB_MODULES: tuple[WebModuleKey, ...] = (
    "chat",
    "agents",
    "channels",
    "routines",
    "workflows",
    "artifacts",
    "credits",
    "integrations",
    "admin",
    "evals",
)


def _split_csv(value: object) -> object:
    """Accept a comma-separated string or a JSON list for a tuple-of-strings variable."""
    if not isinstance(value, str):
        return value
    text = value.strip()
    if text.startswith("["):
        return json.loads(text)
    return tuple(part.strip() for part in text.split(",") if part.strip())


# `https://{id}.pages.example.com`: a host per page; `https://pages.example.com` a shared one.
_CONTENT_URL = re.compile(r"(https?)://(\{id\}\.)?([a-z0-9-]+(?:\.[a-z0-9-]+)*)(:\d{1,5})?/?")
_DOMAIN = re.compile(r"[a-z0-9-]+(\.[a-z0-9-]+)+")
# A CSP source an operator adds: scheme, host (a leading `*.` allowed), optional port; or,
# on an exact host, a path prefix ending in `/` (`https://img.example.com/acct/upload/`).
_ASSET_HOST = re.compile(
    r"https://(\*\.)?[a-z0-9-]+(\.[a-z0-9-]+)+(:\d{1,5})?"
    r"|https://[a-z0-9-]+(\.[a-z0-9-]+)+(:\d{1,5})?(/[A-Za-z0-9._~-]+)+/"
)


def _site_of(host: str) -> str:
    """At least the registrable domain: the last two labels, or the whole host for an IP
    or a single label. Two hosts that differ here are never the same site."""
    try:
        ipaddress.ip_address(host.strip("[]"))
        return host
    except ValueError:
        return ".".join(host.split(".")[-2:])


def _is_loopback_host(host: str | None) -> bool:
    """Whether a URL host is `localhost` or a loopback IP address."""
    if host is None:
        return False
    if host.lower().rstrip(".") == "localhost":
        return True
    try:
        return ipaddress.ip_address(host.strip("[]")).is_loopback
    except ValueError:
        return False


class DataServerNodeSettings(BaseModel):
    """A data server the agent editor manages an agent in, as the signed-in person.

    Every field is optional here because each process parses the web block while
    only the web service gets all of them; the web service refuses to start without
    `identity_server`, `client_id` and `client_secret`.
    """

    model_config = ConfigDict(extra="forbid", frozen=True, hide_input_in_errors=True)

    identity_server: str | None = Field(
        default=None,
        description=(
            "Name of the `DAIMON_MCP_IDENTITY__SERVERS` entry for the server. Its MCP relay "
            "is what a connected agent gets; its audience is the server's base URL, which "
            "serves the API and `/oauth/token`. Required by the web service."
        ),
    )
    label: str = Field(default="Data server", description="Name the agent editor shows.")
    client_id: str | None = Field(
        default=None,
        description="OAuth client the web app exchanges tokens as. Required by the web service.",
    )
    client_secret: SecretStr | None = Field(
        default=None, description="Secret of that client. Required by the web service."
    )
    scope: str = Field(default="openid", description="Scopes asked for in the token exchange.")


class WebNodesSettings(BaseModel):
    """Connection nodes the agent editor offers, one block per kind."""

    model_config = ConfigDict(extra="forbid", frozen=True, hide_input_in_errors=True)

    data_server: DataServerNodeSettings | None = Field(
        default=None,
        description="A data server agents are linked to, which keeps their access.",
    )

    def configured(self) -> dict[str, DataServerNodeSettings]:
        """Each set node by its kind, the field name."""
        return {} if self.data_server is None else {"data_server": self.data_server}


class WebSettings(BaseModel):
    """The web app: its server, chat-platform sign-in and connection nodes.

    Optional so deployments without the web app boot unchanged; the block is
    ``None`` when no ``DAIMON_WEB__*`` variable is set.
    """

    public_url: HttpUrl = Field(
        description=(
            "Address people open the web app at, with no path. Sign-in redirects and the "
            "origin check on writes use it. Must be https unless `dev` is on."
        ),
    )
    port: int = Field(default=8780, description="Port the web process listens on.")
    static_dir: Path | None = Field(
        default=None,
        description=(
            "Folder holding the built web app. Unset: the `static` folder inside the "
            "web adapter package, where the image build puts it."
        ),
    )
    modules: Annotated[tuple[WebModuleKey, ...], NoDecode] = Field(
        default=_WEB_MODULES,
        description=(
            "Sections of the web app that are on, comma-separated: chat, agents, channels, "
            "routines, workflows, artifacts, credits, integrations, admin, evals."
        ),
    )
    nodes: WebNodesSettings = Field(
        default_factory=WebNodesSettings,
        description="Connection nodes offered in the agent editor.",
    )
    google_client_id: str | None = Field(
        default=None,
        description=(
            "Client ID of a Google OAuth client that lets guests sign in with their Google "
            "account. Its redirect URI is `<public url>/auth/google/callback`. Members never "
            "sign in this way. Set it with `google_client_secret`."
        ),
    )
    google_client_secret: SecretStr | None = Field(
        default=None, description="Client secret of that Google OAuth client."
    )
    session_ttl_days: int = Field(
        default=30,
        ge=1,
        description="Days a sign-in lasts, counted from sign-in; visits never extend it.",
    )
    render_interval_s: float = Field(
        default=0.3, gt=0, description="Seconds between updates while an answer streams in."
    )
    max_concurrent_turns_per_tenant: int = Field(
        default=3, ge=1, description="Most web turns one workspace may run at once."
    )
    manual_topup: bool = Field(
        default=False,
        description="Let admins add credit by hand instead of paying, for staging deployments.",
    )
    dev: bool = Field(
        default=False,
        description=(
            "Local development only: serves the fake sign-in and dev routes. "
            "Refused unless the public URL is localhost or a loopback address."
        ),
    )
    artifact_content_url: str | None = Field(
        default=None,
        description=(
            "Where artifact page code runs: a host per page "
            "(`https://{id}.pages.example.com`, a wildcard DNS record and certificate) on a "
            "domain of its own, other than the public URL's. Pages can then keep storage and "
            "embed YouTube and Drive players. Unset: an opaque sandbox."
        ),
    )
    artifact_content_shared_host: bool = Field(
        default=False,
        description=(
            "Let `DAIMON_WEB__ARTIFACT_CONTENT_URL` be one host every page shares "
            "(`https://pages.example.com`), on the public URL's site or another. Needs "
            "`DAIMON_ARTIFACT_PAGES__WORKSPACES` to list workspaces, not `*`: their pages "
            "then share browser storage and can set cookies for the parent domain."
        ),
    )
    artifact_asset_hosts: Annotated[tuple[str, ...], NoDecode] = Field(
        default=(),
        description=(
            "More hosts artifact pages may load scripts, styles, fonts and images from, "
            "comma-separated (`https://cdn.example.com`), or a path of a host, ending in `/`. "
            "List only a source that never fetches other URLs, or pages could send data out "
            "through it: a path is no barrier, since a service can fetch through its URL "
            "options and browsers ignore the path after a redirect. On Cloudinary, turn on "
            "strict transformations and turn off fetched URLs."
        ),
    )
    artifact_site_url: HttpUrl | None = Field(
        default=None,
        description=(
            "Where artifact pages live and are linked (`https://pages.example.com`), a host "
            "that serves pages and nothing else. People without a chat sign-in sign in there "
            "with Google, at `<site>/a/_auth/callback`. A request for `/a/<name>` there "
            "redirects to the page imported from that address, renaming its `key` to `k`. "
            "Members still open pages on the public URL. The web app needs the Google "
            "client with it."
        ),
    )
    artifact_db_pool_size: int = Field(
        default=5,
        ge=4,
        description="Database connections kept for artifact page calls, apart from chat's.",
    )
    forwarded_allow_ips: str | None = Field(
        default=None,
        description=(
            "Proxy addresses whose X-Forwarded-For and X-Forwarded-Proto are trusted, "
            "comma-separated, or `*`. Set it to your reverse proxy so per-address limits "
            "see the client's address. Unset, uvicorn's own `FORWARDED_ALLOW_IPS` applies."
        ),
    )

    _split_lists = field_validator("modules", "artifact_asset_hosts", mode="before")(_split_csv)

    @field_validator(
        "artifact_content_url",
        "artifact_site_url",
        "google_client_id",
        "google_client_secret",
        mode="before",
    )
    @classmethod
    def _blank_is_unset(cls, value: object) -> object:
        raw = value.get_secret_value() if isinstance(value, SecretStr) else value
        return None if isinstance(raw, str) and not raw.strip() else value

    @property
    def google_configured(self) -> bool:
        return bool(self.google_client_id and self.google_client_secret)

    @field_validator("artifact_asset_hosts")
    @classmethod
    def _check_asset_hosts(cls, value: tuple[str, ...]) -> tuple[str, ...]:
        for host in value:
            # Dot segments would climb out of the prefix to the host's proxy path.
            dotted = any(part in (".", "..") for part in host.split("/")[3:])
            if not _ASSET_HOST.fullmatch(host) or dotted:
                raise ValueError(
                    f"DAIMON_WEB__ARTIFACT_ASSET_HOSTS: {host!r} is not an https host such as "
                    "https://cdn.example.com, or a path ending in / such as "
                    "https://img.example.com/account/upload/"
                )
        return value

    @model_validator(mode="after")
    def _check_deployment(self) -> WebSettings:
        if not self.dev and self.public_url.scheme != "https":
            raise ValueError("DAIMON_WEB__PUBLIC_URL must be https unless DAIMON_WEB__DEV is on")
        # The dev sign-in accepts anyone, so it must not be reachable from another host.
        if self.dev and not _is_loopback_host(self.public_url.host):
            raise ValueError(
                "DAIMON_WEB__DEV needs DAIMON_WEB__PUBLIC_URL to be localhost or a loopback address"
            )
        if (self.google_client_id is None) != (self.google_client_secret is None):
            raise ValueError(
                "DAIMON_WEB__GOOGLE_CLIENT_ID and DAIMON_WEB__GOOGLE_CLIENT_SECRET go together"
            )
        if self.artifact_content_url is not None:
            self._check_content_url(self.artifact_content_url)
        if self.artifact_site_url is not None:
            self._check_site_url(self.artifact_site_url)
        return self

    @property
    def pages_url(self) -> str:
        """The origin page links name: the page site, else the public URL."""
        return str(self.artifact_site_url or self.public_url).rstrip("/")

    def _check_site_url(self, url: HttpUrl) -> None:
        """The page site holds its own sign-in and cookie, so it is a host of its own. Its
        Google client is checked where the web app serves it: every process links pages."""
        if url.scheme != "https" and not self.dev:
            raise ValueError("DAIMON_WEB__ARTIFACT_SITE_URL must be https")
        if url.path not in (None, "", "/") or url.query or url.fragment:
            raise ValueError("DAIMON_WEB__ARTIFACT_SITE_URL is an origin, with no path")
        site = (url.host or "").lower()
        found = _CONTENT_URL.fullmatch(self.artifact_content_url or "")
        content = None if found is None else found[3]
        if site == (self.public_url.host or "").lower() or (
            content is not None and (site == content or site.endswith(f".{content}"))
        ):
            raise ValueError(
                "DAIMON_WEB__ARTIFACT_SITE_URL must be another host than the public URL "
                "and the content host"
            )

    def _check_content_url(self, url: str) -> None:
        """Page code on the content host must never share the app's site: same-site
        requests carry the app's cookies and count as the app's own."""
        found = _CONTENT_URL.fullmatch(url)
        shared = found is not None and found[2] is None
        if found is None or (found[1] != "https" and not self.dev):
            raise ValueError("DAIMON_WEB__ARTIFACT_CONTENT_URL must be https://{id}.host")
        if shared and not self.artifact_content_shared_host:
            raise ValueError(
                "DAIMON_WEB__ARTIFACT_CONTENT_URL must be https://{id}.host, one host per page: "
                "a single host shares storage across every page "
                "(DAIMON_WEB__ARTIFACT_CONTENT_SHARED_HOST allows it)"
            )
        public_host = (self.public_url.host or "").lower()
        if shared:
            if found[3] == public_host:
                raise ValueError("DAIMON_WEB__ARTIFACT_CONTENT_URL must be another host")
        elif _site_of(found[3]) == _site_of(public_host):
            raise ValueError(
                "DAIMON_WEB__ARTIFACT_CONTENT_URL must be on another site than "
                "DAIMON_WEB__PUBLIC_URL (another registrable domain)"
            )


def decode_github_app_private_key(value: object) -> object:
    """Accept raw PEM or base64-encoded PEM for both App settings groups."""
    if value is None:
        return value
    raw = value.get_secret_value() if isinstance(value, SecretStr) else value
    if not isinstance(raw, str) or "-----BEGIN" in raw:
        return value
    try:
        decoded = base64.b64decode(raw, validate=True).decode("utf-8")
    except (binascii.Error, ValueError, UnicodeDecodeError):
        return value
    return decoded if "-----BEGIN" in decoded else value


def validate_github_app_slug(value: str | None) -> str | None:
    """Require GitHub's URL slug shape before building an installation link."""
    if value is None:
        return value
    if (
        not value
        or not all(char.isascii() and (char.isalnum() or char == "-") for char in value)
        or value.startswith("-")
        or value.endswith("-")
        or len(value) > 100
    ):
        shown = value if len(value) <= 40 else f"{value[:40]}...(truncated)"
        raise ValueError(
            f"app_slug must be a non-empty string of ASCII letters, digits and "
            f"hyphens, with no leading or trailing hyphen and at most 100 "
            f"characters; got shape of: {shown!r}"
        )
    return value


class GithubSettings(BaseModel):
    """Size limits for GitHub skill imports, and the agent GitHub MCP router switch."""

    mcp_router: bool = Field(
        default=True,
        description=(
            "Route the agent's `github` MCP server through Daimon's `/github/mcp` "
            "route, beside the MCP endpoint, for each new session whose GitHub App grants need "
            "more than one installation token, so every granted repository is "
            "reached with its own installation's token. Sessions that need one "
            "token, and every session created while this is off, call GitHub's "
            "hosted MCP server directly. A session keeps the mode it was created "
            "with: turning this off sends only new sessions direct, and routed "
            "sessions keep working until they close. On by default; set it to false to "
            "send new sessions direct. Needs `DAIMON_MCP__PUBLIC_URL`."
        ),
    )

    max_tarball_bytes: int = Field(
        default=50 * 1024 * 1024,
        description=(
            "Raw (compressed) size cap enforced while streaming a GitHub "
            "tarball download, checked against Content-Length when present "
            "and against the cumulative streamed byte count regardless. 50 "
            "MiB is the operator default. Set to 0 to disable (not "
            "recommended in production)."
        ),
    )
    max_tarball_decompressed_bytes: int = Field(
        default=200 * 1024 * 1024,
        description=(
            "Decompressed (extracted) size cap enforced against the sum of "
            "tar member sizes before extraction, guarding against zip bombs. "
            "200 MiB is the operator default. Set to 0 to disable (not "
            "recommended in production)."
        ),
    )


class GithubAppSettings(BaseModel):
    """Credentials for agent-scoped GitHub App access."""

    app_id: str | None = Field(default=None, description="GitHub App ID for agent-scoped access.")
    app_slug: str | None = Field(
        default=None, description="GitHub App URL slug used for installation links."
    )
    private_key: SecretStr | None = Field(
        default=None, description="GitHub App private key as PEM or base64-encoded PEM."
    )
    webhook_secret: SecretStr | None = Field(
        default=None, description="Secret for verifying this App's webhook signatures."
    )
    client_id: str | None = Field(
        default=None, description="GitHub App client ID for user authorization."
    )
    client_secret: SecretStr | None = Field(
        default=None, description="GitHub App client secret for user authorization."
    )

    @field_validator("private_key", mode="before")
    @classmethod
    def _decode_private_key(cls, value: object) -> object:
        return decode_github_app_private_key(value)

    @field_validator("app_slug")
    @classmethod
    def _validate_slug(cls, value: str | None) -> str | None:
        return validate_github_app_slug(value)


class GithubReviewsSettings(BaseModel):
    """Reviews and questions asked on GitHub with the App's tag (`core.github_reviews`)."""

    workspace_id: uuid.UUID | None = Field(
        default=None,
        description=(
            "Daimon workspace that pays for reviews and questions asked on GitHub. Reviews are "
            "off while this or `owners` is empty. The GitHub App must send comment events."
        ),
    )
    owners: Annotated[tuple[str, ...], NoDecode] = Field(
        default=(),
        description=(
            "GitHub organizations or users, comma-separated, whose repositories may ask Daimon "
            "for a review. Anyone who can push to the repository may ask."
        ),
    )
    excluded_repos: Annotated[tuple[str, ...], NoDecode] = Field(
        default=(),
        description="Repositories (owner/name, comma-separated) where Daimon ignores its tag.",
    )
    max_usd: Decimal = Field(
        default=Decimal("5"),
        gt=0,
        allow_inf_nan=False,
        description="Most one review or question may spend in USD.",
    )
    monthly_usd: Decimal = Field(
        default=Decimal("150"),
        gt=0,
        allow_inf_nan=False,
        description=(
            "Most all GitHub reviews and questions together may spend in one UTC calendar "
            "month, in USD. A new one is refused when it could pass this."
        ),
    )
    max_running: int = Field(
        default=6, gt=0, description="Most GitHub reviews and questions running at once."
    )
    max_minutes: int = Field(
        default=90, gt=0, description="Longest one GitHub review or question may run, in minutes."
    )

    @field_validator("owners", "excluded_repos", mode="before")
    @classmethod
    def _split(cls, value: object) -> object:
        if isinstance(value, str):
            text = value.strip()
            parsed = cast(object, json.loads(text) if text.startswith("[") else text.split(","))
        elif isinstance(value, (list, tuple)):
            parsed = cast(object, value)
        else:
            return value
        if not isinstance(parsed, (list, tuple)):
            return parsed
        names: list[str] = []
        for item in cast(Sequence[object], parsed):
            if not isinstance(item, str):
                return cast(object, value)
            if name := item.strip().lower():
                names.append(name)
        return tuple(names)

    @property
    def on(self) -> bool:
        return self.workspace_id is not None and bool(self.owners)

    def takes(self, repo_full_name: str) -> bool:
        """Whether a repository may ask, by its owner."""
        name = repo_full_name.lower()
        return self.on and name.partition("/")[0] in self.owners and name not in self.excluded_repos


class CryptoSettings(BaseModel):
    """MultiFernet keys for at-rest token encryption.

    A single deployment ships one key; rotation means prepending a new key.
    Each key must be a Fernet.generate_key()-style base64-urlsafe 32-byte
    string. A deployment without keys still boots, but refuses to save agent
    keys unless `allow_plaintext` opts into plaintext storage for local
    development.
    """

    keys: Annotated[tuple[SecretStr, ...], NoDecode] = Field(
        default=(),
        description=(
            "Ordered Fernet keys used to encrypt/decrypt stored credentials: a "
            "single key, a comma-separated list, or a JSON list. Required to save "
            "agent keys: without keys, saving an agent environment value is "
            "refused unless `allow_plaintext` is set. The first key encrypts new "
            "values; older keys remain valid for decrypting existing ciphertext "
            "during rotation. Run `daimon crypto verify` to confirm no plaintext "
            "rows remain."
        ),
    )

    @field_validator("keys", mode="before")
    @classmethod
    def _split_keys(cls, value: object) -> object:
        """Accept a bare key or a comma-separated list as well as a JSON list.

        The environment hands this field a raw string. Fernet keys are
        base64-urlsafe, so they never contain a comma, a quote or a bracket.
        """
        if not isinstance(value, str):
            return value
        text = value.strip()
        if not text:
            return ()
        if text.startswith("["):
            try:
                parsed = json.loads(text)
            except json.JSONDecodeError:
                # Fixed message: the decoder's error quotes the input, i.e. key text.
                raise ValueError(
                    "DAIMON_CRYPTO__KEYS starts with '[' but is not a valid JSON list"
                ) from None
            if not isinstance(parsed, list):
                raise ValueError(
                    "DAIMON_CRYPTO__KEYS must be a key, a comma-separated list or a JSON list"
                )
            items = [str(item).strip() for item in cast("list[object]", parsed)]
            return tuple(item for item in items if item)
        return tuple(part.strip() for part in text.split(",") if part.strip())

    allow_plaintext: bool = Field(
        default=False,
        description=(
            "Store agent environment values (agent keys) in plaintext when no "
            "`keys` are configured. For local development only: with this off "
            "and no keys, every agent key write is refused."
        ),
    )


_ENTRA_AUTHORITY = HttpUrl("https://login.microsoftonline.com")


class MicrosoftAccountsSettings(BaseModel):
    """Per-person Microsoft 365 access on Teams: the Entra app people sign in to.

    Inert until `client_id`, `client_secret` and `tenant_id` are all set.
    """

    client_id: str | None = Field(
        default=None,
        description=(
            "Application (client) ID of the Entra app registration people sign in to "
            "with Connect Microsoft. Its Web redirect URI is "
            "`<public root>/oauth/microsoft/callback`."
        ),
    )
    client_secret: SecretStr | None = Field(
        default=None,
        description="Client secret of that app registration, sent as client_secret_post.",
    )
    tenant_id: str | None = Field(
        default=None,
        description=(
            "Entra tenant ID (a GUID) people sign in to. Only accounts of this tenant whose "
            "object ID matches the Teams user asking can connect."
        ),
    )
    authority: HttpUrl = Field(
        default=_ENTRA_AUTHORITY,
        description="Microsoft identity platform host; change it only for a sovereign cloud.",
    )

    @field_validator("client_id", "client_secret", "tenant_id", "authority", mode="before")
    @classmethod
    def _blank_is_unset(cls, value: object, info: ValidationInfo) -> object:
        # A compose file passing an empty variable through means "not set".
        raw = value.get_secret_value() if isinstance(value, SecretStr) else value
        if not (isinstance(raw, str) and not raw.strip()):
            return value
        return _ENTRA_AUTHORITY if info.field_name == "authority" else None

    @field_validator("tenant_id")
    @classmethod
    def _canonical_tenant(cls, value: str | None) -> str | None:
        if value is None:
            return None
        try:
            return str(uuid.UUID(value))
        except ValueError:
            raise ValueError(
                "DAIMON_MICROSOFT_ACCOUNTS__TENANT_ID must be the Entra directory tenant's UUID"
            ) from None

    @property
    def configured(self) -> bool:
        return bool(self.client_id and self.client_secret and self.tenant_id)

    @property
    def touched(self) -> bool:
        """Whether any of the three is set, so a missing one is worth a warning."""
        return bool(self.client_id or self.client_secret or self.tenant_id)


class CredentialsSettings(BaseModel):
    """Tenant-level credentials for the token broker.

    Optional — Google Workspace requires a matching authorized-user credential
    or a service-account credential with domain-wide delegation.
    """

    google_sa_json: SecretStr | None = Field(
        default=None,
        description=(
            "Full JSON contents of a Google service-account key, used by the "
            "token broker to mint delegated Google Workspace credentials."
        ),
    )

    google_user_json: SecretStr | None = Field(
        default=None,
        description=(
            "Full authorized_user JSON containing client_id, client_secret and "
            "refresh_token. Used only for agents bound to google_user_email, "
            "with the binding's scopes; requires no domain-wide delegation."
        ),
    )
    google_user_email: str | None = Field(
        default=None,
        description=(
            "Google account email belonging to google_user_json (the JSON does "
            "not contain it). Only matching agent bindings, compared without "
            "case sensitivity, may use that credential."
        ),
    )


class McpCredentialBinding(BaseModel):
    """Operator authority for one harness credential, never its secret value."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    name: str = Field(pattern=r"^HARNESS_MCP_CRED_[A-Za-z0-9_]+$")
    origin: str
    tenants: tuple[UUID, ...] | tuple[Literal["*"],]

    @field_validator("origin")
    @classmethod
    def exact_https_origin(cls, value: str) -> str:
        parsed = urlsplit(value)
        if (
            parsed.scheme != "https"
            or not parsed.hostname
            or parsed.username is not None
            or parsed.password is not None
            or parsed.path
            or parsed.query
            or parsed.fragment
            or any(char.isspace() or ord(char) < 32 for char in value)
        ):
            raise ValueError("MCP credential binding requires an exact HTTPS origin")
        port = parsed.port
        host = parsed.hostname.lower()
        if ":" in host:
            host = f"[{host}]"
        return f"https://{host}" + (f":{port}" if port not in (None, 443) else "")

    @field_validator("tenants")
    @classmethod
    def nonempty_tenants(
        cls, value: tuple[UUID, ...] | tuple[Literal["*"],]
    ) -> tuple[UUID, ...] | tuple[Literal["*"],]:
        if not value:
            raise ValueError("MCP credential binding requires at least one tenant")
        return value


class SelfHostedSettings(BaseModel):
    """The deployment's harness, which every team uses unless `daimon selfhosted init` gave it
    its own, and operator settings for self-hosted MCP connections."""

    harness_url: str | None = Field(
        default=None,
        description=(
            "Address of the deployment's self-hosted harness. With "
            "DAIMON_SELFHOSTED__HARNESS_TOKEN_PRIMARY set too, every team can use its models. "
            "DAIMON_FEATURES__SELFHOSTED_HARNESS=off turns them off everywhere."
        ),
    )
    allow_insecure_http: bool = Field(
        default=False,
        description=(
            "Allow a plain http DAIMON_SELFHOSTED__HARNESS_URL on a private network. "
            "Docker Compose sets it for its own harness."
        ),
    )
    default_model: str | None = Field(
        default=None,
        description=(
            "Model a self-hosted agent gets when nobody chose one, as <provider>/<model>. "
            "Unset, Daimon picks one the harness offers."
        ),
    )
    side_call_model: str | None = Field(
        default=None,
        description=(
            "Self-hosted model for thread titles, reply checks and owner notices. "
            "Unset, the default model."
        ),
    )
    infrastructure_usd: Decimal = Field(
        default=Decimal(0),
        ge=0,
        lt=10**6,
        max_digits=12,
        decimal_places=6,
        description="What the harness's own hosting costs per model request, in USD, billed too.",
    )
    reply_limit_usd: Decimal = Field(
        default=Decimal("0.50"),
        gt=0,
        lt=10**7,
        decimal_places=2,
        description="Most one self-hosted reply may spend, in USD.",
    )

    single_tenant: bool = Field(
        default=False,
        description=(
            "Declare this self-hosted installation single-tenant. Required for wildcard "
            "MCP credential bindings; leave false for shared installations."
        ),
    )
    mcp_allowed_http_hosts: tuple[str, ...] = Field(
        default=(),
        description=(
            "Operator-authorized exact hostnames or IP literals for credential-free HTTP MCP "
            "connections to private, link-local or metadata destinations. Empty by default. "
            "Loopback remains allowed; credential-bearing connections still require HTTPS."
        ),
    )

    mcp_credential_bindings: tuple[McpCredentialBinding, ...] = Field(
        default=(),
        description=(
            "JSON list of operator MCP credential bindings: each has name "
            "(HARNESS_MCP_CRED_*), origin (exact HTTPS origin), and tenants (UUID list). "
            "Unbound references, other origins and other tenants are refused. "
            'Use tenants=["*"] only for a single-tenant installation. Configure the '
            "harness HARNESS_MCP_CRED_BINDINGS from the same operator source."
        ),
    )

    @field_validator("harness_url", "default_model", "side_call_model", mode="before")
    @classmethod
    def _blank_is_unset(cls, value: object) -> object:
        """Compose passes a variable nobody set as an empty string."""
        return (value.strip() or None) if isinstance(value, str) else value

    @model_validator(mode="after")
    def _harness_url_is_usable(self) -> SelfHostedSettings:
        from daimon.core.selfhosted_setup import harness_config

        if self.harness_url is not None:
            try:
                harness_config(self)
            except ValidationError:
                raise ValueError(
                    "harness_url must be an https address, or http on a private network with "
                    "allow_insecure_http, without credentials or a query"
                ) from None
        return self

    @field_validator("mcp_credential_bindings")
    @classmethod
    def unique_names(
        cls, value: tuple[McpCredentialBinding, ...]
    ) -> tuple[McpCredentialBinding, ...]:
        if len({binding.name for binding in value}) != len(value):
            raise ValueError("MCP credential binding names must be unique")
        return value

    @model_validator(mode="after")
    def wildcard_requires_single_tenant(self) -> SelfHostedSettings:
        if not self.single_tenant and any(
            binding.tenants == ("*",) for binding in self.mcp_credential_bindings
        ):
            raise ValueError(
                "Wildcard MCP credential bindings require a single-tenant installation"
            )
        return self


class GeminiSettings(BaseModel):
    """Gemini media-tool credentials and stored-conversation retention.

    When the key is unset, the media tools skip registration so the ``mcp`` process
    boots without them.
    """

    api_key: SecretStr | None = Field(
        default=None,
        description=(
            "Gemini API key used by media-generation MCP tools. Tools are unregistered when unset."
        ),
    )
    records_retention_days: int = Field(
        default=30,
        ge=1,
        description=(
            "Days a Gemini conversation may sit idle before the scheduler prunes its stored "
            "history. A thread that comes back after that starts a new conversation."
        ),
    )
    pending_delete_retention_days: int = Field(
        default=PENDING_DELETE_RETENTION_DAYS_DEFAULT,
        ge=55,
        description=(
            "Days to retry deletion of a saved provider object before recording that it was "
            "left to the provider's retention period. Must be at least 55 days."
        ),
    )


class NotebookSettings(BaseModel):
    """Optional notebook-host client config.

    Both fields optional so deployments without a notebook host keep
    working. The MCP tool raises ToolError when host_url is unset.
    """

    host_url: HttpUrl | None = Field(
        default=None,
        description="Base URL of the notebook-host service (e.g. http://notebook-host:8001).",
    )
    admin_secret: SecretStr | None = Field(
        default=None,
        description="Bearer secret used to authenticate admin calls to the notebook-host service.",
    )
    publish_rate_per_hour: int = Field(
        default=30,
        description=(
            "Per-principal cap on publish_notebook calls per rolling hour. "
            "Prevents a compromised or buggy agent from exhausting the "
            "notebook host's process/port pool. Set to 0 to disable (not "
            "recommended in production)."
        ),
    )
    max_attachment_bytes: int = Field(
        default=10 * 1024 * 1024,
        description=(
            "Per-attachment size cap enforced by attach_notebook_data before "
            "uploading to the notebook host. 10 MiB is the operator default. "
            "Set to 0 to disable (the host's own ceiling still applies as "
            "defense-in-depth)."
        ),
    )
    max_source_bytes: int = Field(
        default=1_048_576,
        description=(
            "Per-upload byte budget signed into notebook upload tokens. 1 "
            "MiB mirrors the notebook host's own ceiling, which is enforced "
            "independently as a second layer of defense."
        ),
    )
    allow_editable: bool = Field(
        default=False,
        description=(
            "Let `create_notebook_upload_url(editable=True)` publish the marimo "
            "code editor. Anyone holding an editor link can run arbitrary code "
            "on the notebook host, and any member or prompt-injected agent can "
            "ask for one, so this stays off unless every notebook on the host "
            "belongs to one client. Off: scratch notebooks are always read-only."
        ),
    )


class ReportHostSettings(BaseModel):
    """Optional report-host client config.

    Both fields optional so deployments without a report host keep working.
    The publishing MCP tool raises ToolError when host_url is unset.
    """

    host_url: HttpUrl | None = Field(
        default=None,
        description="Base URL of the report-host service (e.g. http://report-host:8002).",
    )
    admin_secret: SecretStr | None = Field(
        default=None,
        description=(
            "Bearer secret used to authenticate admin calls to the report-host "
            "service. Must be the same value the report host itself is "
            "configured with (its DAIMON_REPORT__ADMIN_SECRETS) — rotating one "
            "without the other breaks publishing."
        ),
    )


class SentrySettings(BaseModel):
    """Sentry observability config.

    All fields optional so deployments without Sentry keep booting. When
    `dsn is None`, Sentry initialization is a no-op.
    """

    dsn: SecretStr | None = Field(
        default=None,
        description="Sentry DSN. When unset, error reporting is disabled entirely.",
    )
    environment: str = Field(
        default="production",
        description=(
            "Environment tag attached to every Sentry event (e.g. 'production', 'staging')."
        ),
    )
    traces_sample_rate: float = Field(
        default=0.0,
        description="Fraction (0.0-1.0) of transactions sampled for Sentry performance tracing.",
    )


class ProviderDailyCeilingSettings(BaseModel):
    """The most every tenant together may spend each UTC day on one model provider.

    Each tenant's own daily model cap bounds one tenant; tenants are free to create,
    so only this bounds the deployment's provider bill. The default, $200, lets ten
    tenants each use up a $20 model cap in a day and holds the worst case near $6,000
    a month per provider. Checked with the daily model cap as each turn starts, from
    today's observed usage at list price, re-read at most once a minute per worker.
    """

    openai: Decimal = Field(
        default=Decimal("200"),
        ge=0,
        description=(
            "Most all tenants together may spend each UTC day on OpenAI, in provider "
            "USD at list price. Once reached, OpenAI turns are refused until midnight "
            "UTC. 0 allows no OpenAI turns."
        ),
    )
    gemini: Decimal = Field(
        default=Decimal("200"),
        ge=0,
        description=(
            "Most all tenants together may spend each UTC day on Gemini, in provider "
            "USD at list price. Once reached, Gemini turns are refused until midnight "
            "UTC. 0 allows no Gemini turns."
        ),
    )
    selfhosted: Decimal = Field(
        default=Decimal("200"),
        ge=0,
        description=(
            "Most all teams together may spend each UTC day on self-hosted models, in "
            "provider USD as each request settled. Once reached, self-hosted turns are "
            "refused until midnight UTC. 0 allows no self-hosted turns."
        ),
    )


class BillingSettings(BaseModel):
    """Money policy: markup multiplier and trial credit seed.

    Distinct from BillingConfig (billing.py) which holds Stripe secrets
    (flat STRIPE_* env vars). BillingSettings is nested DAIMON_BILLING__*
    policy; BillingConfig is Stripe secrets. Keep both separate.
    """

    markup: Decimal = Field(
        default=Decimal("1.0"),
        description=(
            "Multiplier applied to raw provider usage cost (every provider) before "
            "billing the tenant. 1.0 = pass-through."
        ),
    )
    signup_credit: Decimal = Field(
        default=Decimal("10.00"),
        description=(
            "USD credit automatically seeded when a guild/workspace is "
            "provisioned, so a freshly-installed tenant can chat immediately "
            "on trial credit before paying. Set to 0 to require payment "
            "before use."
        ),
    )
    gemini_daily_model_cap_usd: Decimal = Field(
        default=Decimal("20"),
        ge=0,
        description=(
            "Most a tenant may spend each UTC day on any one Gemini model, in provider "
            "USD at list price, counted across every agent turn. A "
            "Gemini agent turn has no token envelope and its usage is debited only "
            "once measured, so this is the guard. Checked as each turn starts, for "
            "its first request's model and any Flash fallback of it, never mid-turn; "
            "a model with no current tariff never runs on any request. It resets at "
            "midnight UTC. 0 allows no Gemini turns."
        ),
    )
    openai_daily_model_cap_usd: Decimal = Field(
        default=Decimal("20"),
        ge=0,
        description=(
            "Most a tenant may spend each UTC day on any one OpenAI model, in provider "
            "USD at list price, counted across every agent turn. "
            "OpenAI sessions carry no native spend limit on this project, so this is "
            "the guard. Checked as each turn starts, never mid-turn; a model "
            "with no current tariff is refused. It resets at midnight UTC. 0 allows no "
            "OpenAI turns."
        ),
    )
    selfhosted_daily_model_cap_usd: Decimal = Field(
        default=Decimal("20"),
        ge=0,
        description=(
            "Most a team may spend each UTC day on any one self-hosted model, in "
            "provider USD at its listed price, counted across every agent turn. Checked as "
            "each turn starts, never mid-turn. It resets at midnight UTC. 0 allows no "
            "self-hosted turns."
        ),
    )


class SupportSettings(BaseModel):
    """Ask a person: the default channel per platform, and each person's default credits.

    Support credits are their own unit, not the USD in `BillingSettings.signup_credit`:
    sharing billing's ledger would let a request eat a tenant's turns and give a paid-up
    tenant unlimited support. A request is charged to the most specific place with a
    support limit, else to the person's default credits.

    Each platform's requests go to its own default channel, or to a channel the
    workspace picked while `support_own_channel` is on. With neither, Ask a person is
    unavailable there: a button that reaches no one is worse than none.
    """

    escalation_channel_id: str | None = Field(
        default=None,
        description=(
            "Default Discord channel id for Ask a person requests from Discord (the "
            "unprefixed name predates per-platform channels). A Teams id (`19:…`) left "
            "here is ignored. A workspace may pick its own channel instead while "
            "support_own_channel is on. Unset, with no own channel, Ask a person is "
            "unavailable on Discord. The bot must be able to post there."
        ),
    )
    slack_escalation_channel_id: str | None = Field(
        default=None,
        description=(
            "Default Slack channel id for Ask a person requests from Slack. A workspace "
            "may pick its own channel instead while support_own_channel is on. Unset, "
            "with no own channel, Ask a person is unavailable on Slack. Requests never "
            "go to another platform's channel. The bot must be a member of the channel."
        ),
    )
    slack_escalation_team_id: str | None = Field(
        default=None,
        description=(
            "Slack workspace id (T…) that owns DAIMON_SUPPORT__SLACK_ESCALATION_CHANNEL_ID, "
            "for a deployment installed in several workspaces: every workspace's "
            "requests are posted with that workspace's bot token. Unset posts with "
            "the requesting workspace's own token, which suits a single-workspace "
            "install. Daimon must be installed in the named workspace."
        ),
    )
    teams_escalation_channel_id: str | None = Field(
        default=None,
        description=(
            "Default Teams channel id (`19:…`) for Ask a person requests from Teams. A "
            "workspace may pick its own channel instead while support_own_channel is on. "
            "Unset, with no own channel, Ask a person is unavailable on Teams. Requests "
            "never go to another platform's channel. The Teams bot must be a member of "
            "the channel's team (and of the channel, if it is private)."
        ),
    )

    def channel_for(self, platform: str) -> str | None:
        """The default request channel on `platform`; another platform's id counts as unset."""
        channel = {
            "discord": self.escalation_channel_id,
            "slack": self.slack_escalation_channel_id,
            "teams": self.teams_escalation_channel_id,
        }.get(platform)
        if not channel or channel.startswith("19:") != (platform == "teams"):
            return None
        return channel

    @field_validator("teams_escalation_channel_id")
    @classmethod
    def _require_teams_channel(cls, value: str | None) -> str | None:
        """Another platform's id would spend Teams credits on posts that always fail."""
        if not value:
            return None
        if not value.startswith("19:"):
            raise ValueError(
                "DAIMON_SUPPORT__TEAMS_ESCALATION_CHANNEL_ID must be a Teams channel id (19:…)"
            )
        return value

    credits_per_user: int = Field(
        default=20,
        ge=0,
        description=(
            "Default support credits each person gets within a workspace, spent where no "
            "support limit applies. A request costs its menu option's price, one credit "
            "on the default menu. Not the USD in DAIMON_BILLING__SIGNUP_CREDIT. 0 leaves "
            "Ask a person to places with a support limit."
        ),
    )
    feedback_to_support: dict[uuid.UUID, bool] = Field(
        default_factory=dict[uuid.UUID, bool],
        description=(
            "Deprecated: the support_feedback feature replaces it, and "
            "`daimon features import-env` stores this map as workspace settings. Per-tenant "
            "switch, keyed by tenant UUID: true also posts every submitted "
            '\N{THUMBS DOWN SIGN} "What went wrong?" form to where Ask a person requests go. '
            "A workspace setting beats it. "
            "Configure DAIMON_SUPPORT__FEEDBACK_TO_SUPPORT as a JSON object."
        ),
    )


class TurnSettings(BaseModel):
    """Neutral turn ports. Backend selection is on by default.

    `channel_backends` and `agent_backends` are emergency stops, not setup:
    a fresh install needs neither. Setting one off stops new turns at
    admission and queued or retried work before it is sent again.
    """

    path: Literal["mux"] = Field(
        default="mux",
        description=(
            "Deprecated, no effect: every turn runs through the neutral Events/Sessions "
            "ports. The legacy value was removed and fails at startup; remove the variable."
        ),
    )

    channel_backends: bool = Field(
        default=True,
        description=(
            "Read each agent's and channel's backend configuration at admission. On by "
            "default: a channel with no backend configuration is unchanged; a "
            "configured one is checked against its profile and refused "
            "(backend_unsupported) if the profile cannot meet it or this release cannot "
            "run it yet. Emergency stop only: false reads no backend configuration and "
            "every turn runs on Anthropic as before."
        ),
    )

    agent_backends: bool = Field(
        default=True,
        description=(
            "Capture complete scoped source and resource intent for an agent-selected "
            "native backend. Unproved obligations are refused; counterpart identity "
            "readback alone never authorizes execution. Requires mux and "
            "channel_backends; on by default. Emergency stop only: false refuses "
            "agent-selected native backends."
        ),
    )

    @field_validator("path", mode="before")
    @classmethod
    def _empty_path_is_the_default(cls, value: object) -> object:
        # An empty value is how compose passes an unset variable: the default, not a stop.
        if value == "legacy":
            raise ValueError("the legacy turn path was removed; unset DAIMON_TURN__PATH")
        return "mux" if value == "" else value


class ThreadNamingSettings(BaseModel):
    """Automatic Discord thread titles, generated by a metered Haiku call.

    A top-level feature block (``DAIMON_THREAD_NAMING__*``), not a
    ``DiscordSettings`` field, per the feature-settings rule. Discord-only in
    effect: Slack threads have no title (``tests/parity/
    test_thread_naming_discord_only.py``).
    """

    enabled: bool = Field(
        default=True,
        description=(
            "Title bot-created Discord threads from the opening message with a short "
            "Haiku-generated name, chosen before the thread is created. The call is "
            "metered to the tenant like any other model call. Set false to title "
            "threads with the opening message itself, cut to 50 characters."
        ),
    )
    max_input_chars: int = Field(
        default=2000,
        gt=0,
        le=20_000,
        description=(
            "Characters of the opening message sent to the naming model; longer "
            "messages are cut here. Bounds the per-thread naming cost."
        ),
    )
    timeout_seconds: float = Field(
        default=5.0,
        gt=0,
        le=60,
        description=(
            "Seconds to wait for the naming model before the thread opens under a "
            "title taken from the opening message. The thread is created only after "
            "this call, so this is the most a mention can wait before anything appears."
        ),
    )


class OutboundSettings(BaseModel):
    """Etiquette for posts the agent makes through tools (``DAIMON_OUTBOUND__*``).

    Rules live in `daimon.core.outbound` and apply only to posts that reach other
    people; the own conversation is unchanged. Unattended turns skip the budget,
    length and caption limits but keep mentions and attribution.
    """

    reach_budget_enabled: bool = Field(
        default=True,
        description=("Deprecated: use DAIMON_FEATURES__REACH_BUDGET."),
    )
    max_threads: int = Field(
        default=2,
        ge=0,
        le=100,
        description=(
            "New threads or forum posts outside the own channel, or tagging someone else, "
            "one interactive turn opens without approval."
        ),
    )
    max_own_threads: int = Field(
        default=5,
        ge=0,
        le=100,
        description=(
            "New threads without tagging anyone that one interactive turn opens in the "
            "own channel without approval."
        ),
    )
    max_places: int = Field(
        default=2,
        ge=0,
        le=100,
        description=(
            "Channels, threads and DM recipients outside the own conversation one "
            "interactive turn posts into without approval."
        ),
    )
    max_people: int = Field(
        default=DEFAULT_MAX_PEOPLE,
        ge=0,
        le=200,
        description=(
            "Distinct people one interactive turn tags in tool posts, the own "
            "conversation included, without approval."
        ),
    )
    max_length: int = Field(
        default=1500,
        ge=0,
        le=40_000,
        description=(
            "Longest tool post, in characters, an interactive turn may send outside its "
            "own conversation. 0 turns the limit off."
        ),
    )
    min_media_caption: int = Field(
        default=60,
        ge=0,
        le=1000,
        description=(
            "Shortest caption, in characters without mentions and links, for a video or "
            "audio file an interactive turn posts outside its own conversation. 0 turns "
            "the rule off."
        ),
    )


class PrivateChannelMessagesSettings(BaseModel):
    """Every message in Teams private and shared channels, through Microsoft Graph.

    Teams sends a bot only the posts there that @mention it. Top-level, not
    under `TeamsSettings`, as every feature setting is; only Teams reads it.
    """

    enabled: bool = Field(
        default=False,
        description=(
            "When True, Daimon subscribes to Microsoft Graph change notifications "
            "for each Teams private or shared channel it is in, where Teams sends "
            "the bot only the posts that @mention it. Replies in followed threads, "
            "replies to Daimon's messages and typed @<bot name> mentions then "
            "work there too, usually within seconds. Needs DAIMON_TEAMS__PUBLIC_URL "
            "(Graph posts to <public_url>/api/graph/notifications and "
            "/api/graph/lifecycle) and the application permission "
            "ChannelMessage.Read.All with tenant admin consent."
        ),
    )


class PrivacySettings(BaseModel):
    delete_enabled: bool = Field(
        default=True,
        description=(
            "Show account deletion in Discord, Slack, and Teams privacy panels and allow "
            "delete confirmations. Set DAIMON_PRIVACY__DELETE_ENABLED=false to pause "
            "deletion during an event; Policy and Export remain available."
        ),
    )


class ArtifactsSettings(BaseModel):
    """Optional private object storage for hosted-client artifacts."""

    backend: Literal["s3", "azure_blob"] = Field(
        default="s3",
        description="Artifact storage backend: s3 (default) or azure_blob.",
    )
    endpoint_url: HttpUrl = Field(
        description=(
            "S3-compatible endpoint or Azure Blob account URL "
            "(https://<account>.blob.core.windows.net); used for uploads and signed GET URLs."
        ),
    )
    bucket: str = Field(
        min_length=1,
        description="Private S3 bucket or Azure Blob container name; provision it before startup.",
    )
    access_key_id: SecretStr = Field(
        default=SecretStr(""), description="S3 access key id; required only for the s3 backend."
    )
    secret_access_key: SecretStr = Field(
        default=SecretStr(""), description="S3 secret access key; required only for the s3 backend."
    )
    azure_connection_string: SecretStr | None = Field(
        default=None,
        description=(
            "Local Azurite connection string only; BlobEndpoint must match the loopback "
            "endpoint_url. Leave unset on Azure; managed identity signs user-delegation SAS "
            "without account keys."
        ),
    )
    azure_client_id: str | None = Field(
        default=None,
        min_length=1,
        description=(
            "User-assigned managed identity client id; required for azure_blob except local "
            "Azurite. ManagedIdentityCredential uses only this identity, with no environment "
            "service-principal or developer-login fallback."
        ),
    )
    region: str = Field(
        default="us-east-1",
        min_length=1,
        description="S3 signing region supplied by the bucket provider.",
    )
    url_ttl_seconds: int = Field(
        default=600,
        gt=0,
        le=86_400,
        description="Lifetime of each presigned artifact GET URL; defaults to ten minutes.",
    )

    @model_validator(mode="after")
    def validate_backend(self) -> ArtifactsSettings:
        if self.backend == "azure_blob":
            if self.access_key_id.get_secret_value() or self.secret_access_key.get_secret_value():
                raise ValueError(
                    "azure_blob artifacts reject S3 access_key_id and secret_access_key"
                )
            if (
                self.endpoint_url.query is not None
                or self.endpoint_url.fragment is not None
                or self.endpoint_url.username is not None
                or self.endpoint_url.password is not None
                or (
                    self.azure_connection_string is None
                    and self.endpoint_url.path not in {None, "/"}
                )
            ):
                raise ValueError(
                    "Azure endpoint_url must be an account URL without path, query or userinfo"
                )
        if self.backend == "s3":
            if (
                not self.access_key_id.get_secret_value()
                or not self.secret_access_key.get_secret_value()
            ):
                raise ValueError("s3 artifacts require access_key_id and secret_access_key")
            if self.azure_connection_string is not None:
                raise ValueError("azure_connection_string requires the azure_blob backend")
        elif self.azure_connection_string is not None:
            parts = {
                key.upper(): value
                for part in self.azure_connection_string.get_secret_value().split(";")
                if "=" in part
                for key, value in [part.split("=", 1)]
            }
            endpoint = parts.get("BLOBENDPOINT", "")
            parsed = urlsplit(endpoint)
            if (
                parsed.hostname not in {"localhost", "127.0.0.1", "::1"}
                or endpoint.rstrip("/") != str(self.endpoint_url).rstrip("/")
                or "BLOBSECONDARYENDPOINT" in parts
                or "USEDEVELOPMENTSTORAGE" in parts
            ):
                raise ValueError("Azurite BlobEndpoint must match the loopback endpoint_url")
        elif self.endpoint_url.scheme != "https":
            raise ValueError("Azure Blob managed identity requires an HTTPS endpoint_url")
        elif not self.azure_client_id:
            raise ValueError("azure_blob artifacts require DAIMON_ARTIFACTS__AZURE_CLIENT_ID")
        return self


class ArtifactPagesSettings(BaseModel):
    """Caps for artifact pages, the pages agents publish. Data caps are per page, times its
    data scale (1-10)."""

    model_config = ConfigDict(frozen=True)

    html_bytes: int = Field(default=2 * 1024 * 1024, ge=1024, description="Largest page HTML.")
    versions_kept: int = Field(default=20, ge=1, description="Versions kept per page.")
    document_bytes: int = Field(default=64 * 1024, ge=1024, description="Largest data document.")
    documents: int = Field(default=5000, ge=1, description="Documents per page at 1x data space.")
    data_bytes: int = Field(
        default=20 * 1024 * 1024, ge=1024, description="Data bytes per page at 1x data space."
    )
    list_documents: int = Field(default=1000, ge=1, description="Documents per list call.")
    list_bytes: int = Field(default=4 * 1024 * 1024, ge=1024, description="Bytes per list call.")
    events: int = Field(default=1000, ge=1, description="Events kept per page at 1x data space.")
    events_bytes: int = Field(
        default=4 * 1024 * 1024, ge=1024, description="Event bytes kept per page at 1x data space."
    )
    event_bytes: int = Field(default=64 * 1024, ge=1024, description="Largest single event.")
    requests_per_minute: int = Field(
        default=600, ge=1, description="Page API calls per page and viewer each minute."
    )
    asks_per_minute: int = Field(
        default=10, ge=1, description="Page asks per page and viewer each minute."
    )
    shares_per_day: int = Field(
        default=20, ge=1, description="New visitors each person may invite by sharing a page."
    )
    workspaces: Annotated[tuple[uuid.UUID, ...] | Literal["*"], NoDecode] = Field(
        default=(),
        description=(
            "The workspaces that have artifacts: tenant UUIDs, comma-separated, or `*` for "
            "every workspace. Elsewhere the feature, its pages, tools and skill do not exist. "
            "Empty: no workspace."
        ),
    )
    org_domains: Annotated[tuple[str, ...], NoDecode] = Field(
        default=(),
        description=(
            "Google Workspace domains of the organization that owns the listed workspaces, "
            "comma-separated (`example.com`). A Google account of one, signing in on the page "
            "site, opens the workspaces' pages as a member does, managing none. Needs "
            "the page site and a list of workspaces, not `*`."
        ),
    )

    _split_lists = field_validator("org_domains", mode="before")(_split_csv)

    @field_validator("workspaces", mode="before")
    @classmethod
    def _split_workspaces(cls, value: object) -> object:
        return "*" if isinstance(value, str) and value.strip() == "*" else _split_csv(value)

    @field_validator("org_domains")
    @classmethod
    def _check_org_domains(cls, value: tuple[str, ...]) -> tuple[str, ...]:
        for domain in value:
            if not _DOMAIN.fullmatch(domain):
                raise ValueError(
                    f"DAIMON_ARTIFACT_PAGES__ORG_DOMAINS: {domain!r} is not a lowercase domain "
                    "such as example.com"
                )
        return value

    @property
    def listed(self) -> tuple[uuid.UUID, ...]:
        """The workspaces named one by one; none for `*`."""
        return () if self.workspaces == "*" else self.workspaces

    def has_workspace(self, tenant_id: uuid.UUID) -> bool:
        """Whether artifacts exist in the workspace (`DAIMON_ARTIFACT_PAGES__WORKSPACES`)."""
        return self.workspaces == "*" or tenant_id in self.workspaces

    def in_org_domain(self, email: str | None) -> bool:
        return (email or "").rpartition("@")[2].lower() in self.org_domains

    def is_org_address(self, tenant_id: uuid.UUID, email: str | None) -> bool:
        """Whether `email` is in an org domain and the workspace is listed by name."""
        return self.in_org_domain(email) and tenant_id in self.listed


class DirectMessagePolicy(BaseModel):
    """Tenant recipient restrictions; platform membership is always required."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    mode: Literal["members", "allowlist", "disabled"] = "members"
    recipient_ids: list[str] = Field(default_factory=list[str])

    def allows(self, recipient_id: str) -> bool:
        return self.mode == "members" or (
            self.mode == "allowlist" and recipient_id in self.recipient_ids
        )


def env_dm_policy(
    policies: Mapping[uuid.UUID, DirectMessagePolicy], tenant_id: uuid.UUID
) -> DirectMessagePolicy:
    """A workspace's deprecated env DM policy; `members` (no limit) when it has none."""
    return policies.get(tenant_id, DirectMessagePolicy())


def env_admits(
    policies: Mapping[uuid.UUID, DirectMessagePolicy], tenant_id: uuid.UUID, user_id: str
) -> bool:
    """Whether `DAIMON_DIRECT_MESSAGE_POLICIES` lets `user_id` have a private message here.

    The one env rule. Every path applies it with the stored access, inbound, agent-sent
    and explain alike, so the stricter wins until the env value is removed.
    """
    return env_dm_policy(policies, tenant_id).allows(user_id)


_CANONICAL_UUID = re.compile(r"[0-9a-fA-F]{8}(?:-[0-9a-fA-F]{4}){3}-[0-9a-fA-F]{12}")
# The whole id a provider gives an agent (`agent_01...`) or Daimon gives one it keeps
# (`sh_agent_` or `dm_agent_`, then a ULID). A name that only starts like one is still a name.
_PROVIDER_AGENT_ID = re.compile(
    r"(?:agent_01[0-9A-Za-z]{18,}|(?:sh|dm)_agent_[0-9A-HJKMNP-TV-Z]{26})"
)


def agent_entry_id(entry: str) -> str | None:
    """The lower-case id an `agents` entry holds, or None when the entry is a name.

    Only the canonical 36-character form is an id; 32 bare digits, braces and `urn:uuid:` stay
    names, as they were before ids were accepted.
    """
    if _CANONICAL_UUID.fullmatch(entry) is None:
        return None
    return str(uuid.UUID(entry))


SignedServerName = Annotated[str, Field(pattern=r"^[a-z0-9][a-z0-9-]{0,62}$")]


class SignedIdentityServer(BaseModel):
    """One remote MCP server reached through the identity relay.

    `auth="signed"` sends a short-lived signed caller identity on every request.
    `auth="bearer"` sends one configured key instead, for a server that attributes
    writes to the requester (`requester_meta`) but trusts the key rather than a
    signature. A bearer key is one shared credential, so such a server must name its
    workspaces and agents.
    """

    model_config = ConfigDict(extra="forbid", frozen=True, hide_input_in_errors=True)

    name: SignedServerName
    url: str
    auth: Literal["signed", "bearer"] = "signed"
    issuer: str = ""
    audience: str = ""
    # Servers are deployment-wide: without a list any workspace's agents may use one.
    workspaces: frozenset[str] | None = None
    ca_certificate: str | None = None
    requester_meta: bool = False
    # Agents that may use the server: each entry is an agent name or an agent id (a name does
    # not follow a rename, an id does). Empty: any agent. The rule is
    # `daimon.core.signed_server_access`.
    agents: tuple[str, ...] = ()
    # True: the server answers with what the channel's readers can read, so an agent
    # using it stays in its channel (`daimon.core.relay_scope`). False: the server checks
    # each call's asker and place itself, so the agent behaves like any other.
    channel_scoped: bool = True
    # Tools whose call, in a person's turn, carries a wake link the server posts to
    # when the work it started ends (`daimon.adapters.mcp.identity_relay._wake_link`).
    wake_tools: frozenset[str] = frozenset()
    # Also name the person on an agent-chat turn they started signed in to the hub, as
    # requester kind `agent_chat`. Off by default: a server that does not know the kind
    # may refuse every call that carries it.
    agent_chat_requester: bool = False
    # True: this server is a connection in each workspace it names
    # (`daimon.core.connections.declared`), its calls signed for the person who asks
    # (`daimon.core.connections.signing`). A signed server only. A door always is one.
    # Left out of a dump while off, so a door's registration digest keeps its bytes.
    connection: bool = Field(default=False, exclude_if=lambda value: value is False)
    # False: the connection answers everyone it is shared with alike.
    answers_per_person: bool = Field(default=True, exclude_if=lambda value: value is True)

    @model_validator(mode="after")
    def _wake_needs_requester(self) -> SignedIdentityServer:
        if self.wake_tools and not self.requester_meta:
            raise ValueError("wake_tools needs requester_meta")
        if self.agent_chat_requester and not self.requester_meta:
            raise ValueError("agent_chat_requester needs requester_meta")
        if self.connection and (self.auth != "signed" or not self.workspaces):
            raise ValueError("connection needs a signed server and its workspaces")
        if not self.answers_per_person and not self.connection:
            raise ValueError("answers_per_person needs connection")
        return self

    @model_validator(mode="after")
    def _auth_fields(self) -> SignedIdentityServer:
        if self.auth == "signed":
            if not self.issuer or not self.audience:
                raise ValueError("a signed server needs an issuer and an audience")
            return self
        if self.issuer or self.audience:
            raise ValueError("a bearer server takes no issuer or audience")
        if not self.workspaces or not self.agents:
            raise ValueError("a bearer server needs workspaces and agents")
        return self

    @field_validator("agents")
    @classmethod
    def _agent_names(cls, value: tuple[str, ...]) -> tuple[str, ...]:
        if any(not name for name in value):
            raise ValueError("agents must be agent names or agent ids, none empty")
        for entry in value:
            if _PROVIDER_AGENT_ID.fullmatch(entry):
                raise ValueError(
                    f"agents entry {entry!r} is a provider agent id. List the agent's name, or "
                    "the id that `daimon mcp signed-pairs` prints under 'id to list' (a UUID); "
                    "a door's list takes names only"
                )
        return value

    def lists_agent(self, *, name: str, agent_id: uuid.UUID | None) -> bool:
        """Whether an entry of `agents` is this agent's name or this agent's id.

        An entry that parses as a uuid is an id and matches only ids (in canonical form, so case
        never matters); any other entry is a name and matches only names, so an agent named like
        a listed id gains nothing. With no `agent_id`, only a name can match.
        """
        wanted = None if agent_id is None else str(agent_id)
        for entry in self.agents:
            entry_id = agent_entry_id(entry)
            if entry_id is None:
                if entry == name:
                    return True
            elif entry_id == wanted:
                return True
        return False

    @field_validator("url")
    @classmethod
    def _https(cls, value: str) -> str:
        parsed = urlsplit(value)
        if parsed.scheme != "https" or not parsed.hostname or parsed.username or parsed.password:
            raise ValueError("a signed-identity server needs an https URL without credentials")
        return value

    @field_validator("ca_certificate")
    @classmethod
    def _valid_ca(cls, value: str | None) -> str | None:
        if value is None:
            return None
        if "PRIVATE KEY" in value:
            raise ValueError("ca_certificate must contain only public certificates")
        try:
            ssl.create_default_context().load_verify_locations(cadata=value)
        except (ssl.SSLError, ValueError) as err:
            raise ValueError("ca_certificate is not a valid PEM certificate") from err
        return value


#: Latin letters only, so declared words cannot reorder, hide or imitate text.
_CARD_WORDS = re.compile(r"[A-Za-z0-9][A-Za-z0-9 ,.'’()/&:–—-]*")
_CARD_KEY = r"[A-Za-z_][A-Za-z0-9_-]*"
#: One numbered list at most, whose items can each hold one more plain list.
_CARD_PATH = re.compile(rf"{_CARD_KEY}(?:\.{_CARD_KEY})*(?:\[\](?:(?:\.{_CARD_KEY})+(?:\[\])?)?)?")
_LOOK_ALIKES = str.maketrans("i10", "llo")
#: The plain letter that each of these looks like. Other letters have it in their Unicode name.
_NAMED_LETTERS = {
    **{"ALPHA": "a", "BETA": "b", "SIX": "b", "ETH": "d", "SCHWA": "e", "KRA": "k", "IOTA": "l"},
    **{"ESH": "l", "CLICK": "l", "ENG": "n", "THORN": "p", "WYNN": "p", "TWO": "s", "FIVE": "s"},
    **{"UPSILON": "u", "VEND": "v", "OMEGA": "w", "CHI": "x", "GAMMA": "y", "EZH": "z"},
}


def _plain_letter(char: str) -> str | None:
    """A Latin letter as the plain letters it reads as: `ł` as `l` and `æ` as `ae`."""
    script, *words = unicodedata.name(char, "?").split()
    if not char.isalpha() or script != "LATIN":
        return None
    plain = (_NAMED_LETTERS.get(word, word if len(word) < 3 else "") for word in words)
    return next(filter(None, plain), char).casefold()


def card_reading(words: str, *, allow_unnamed: bool = False) -> str | None:
    """Fold card words to comparable letters, keeping word boundaries and punctuation.

    Unnamed and punctuation-like letters have no safe reading for plain values.
    Declared wording retains its existing comparisons with allow_unnamed.
    """
    if words.isascii():
        return words.lower().translate(_LOOK_ALIKES)
    # Check before case folding turns long s into s, despite its resemblance to f.
    if not allow_unnamed and any(" LONG S " in f"{unicodedata.name(char, '')} " for char in words):
        return None

    plain: list[str] = []
    for char in words.replace("’", "'").casefold():
        if char.isalpha():
            letter = _plain_letter(char)
            if not allow_unnamed and (
                letter is None
                or not letter.isascii()
                or "CLICK" in unicodedata.name(char, "")
                # A compatibility spelling can expose embedded punctuation, as in ŀ.
                or any(
                    unicodedata.category(part).startswith(("P", "S", "Z", "Lm"))
                    for part in unicodedata.normalize("NFKD", char)
                )
            ):
                return None
            plain.append(letter or char)
        elif not unicodedata.category(char).startswith("M"):
            # Case folding can decompose a letter, such as a dotted capital I.
            plain.append(char)
    return "".join(plain).translate(_LOOK_ALIKES)


def _card_readings(words: str) -> set[str]:
    """The letters a person may read: with `{n}` as `1`, and without any number."""
    forms = (words.replace("{n}", "1"), re.sub(r"\{n\}|\d", "", words))
    return {re.sub(r"[^a-z]", "", card_reading(form, allow_unnamed=True) or "") for form in forms}


type AppUse = Literal["everyday", "sensitive", "file", "facts", "chat_only"]
"""How one tool works from a person's own app: `everyday` and `sensitive` changes are confirmed
there, a `file` tool works on one of the person's own files, `facts` names one file for Daimon
alone, and `chat_only` never runs from an app."""
_APP_USES: Final[Mapping[str, tuple[AppUse, ...]]] = {
    "read": ("file", "facts"),
    "file_edit": ("file",),
    "write": ("everyday", "sensitive", "chat_only"),
    "needs_a_person": ("everyday", "sensitive", "chat_only"),
}


class DoorCard(BaseModel):
    """A receiver's words for one write. The card shows them beside the recorded values.

    `fields` pairs each argument path with its label, in display order. `[]` marks a list,
    and `{n}` in its label becomes the item's number. An empty list has no number.
    """

    model_config = ConfigDict(extra="forbid", frozen=True, hide_input_in_errors=True)

    question: str = Field(max_length=254)
    button: str = Field(max_length=78)
    done: str = Field(max_length=254)
    private: StrictBool
    fields: tuple[tuple[str, str], ...]
    # Left out of the registration digest while unset, so an old entry keeps its exact bytes.
    app_note: str = Field(default="", max_length=120, exclude_if=lambda value: not value)

    @model_validator(mode="after")
    def _unmistakable(self) -> DoorCard:
        if not self.question.endswith("?"):
            raise ValueError("the question must end with ?")
        labels = (label.replace("{n}", "1") for _, label in self.fields)
        note = (self.app_note,) if self.app_note else ()
        for words in (self.question[:-1], self.button, self.done, *note, *labels):
            if not _CARD_WORDS.fullmatch("".join("x" if _plain_letter(c) else c for c in words)):
                raise ValueError(
                    f"{json.dumps(words)} must start with a letter or digit "
                    "and use only Latin letters, digits and plain punctuation"
                )
        if "cancel" in _card_readings(self.button):
            raise ValueError(f'the button "{self.button}" reads like Daimon\'s own Cancel')
        if len(dict(self.fields)) != len(self.fields):
            raise ValueError("each argument path takes one label")
        used = {"", "requester"}
        for path, label in self.fields:
            if not _CARD_PATH.fullmatch(path):
                raise ValueError(
                    f"{json.dumps(path)} must name one argument, inside one numbered list at most"
                )
            if label.count("{n}") != int("[]" in path):
                raise ValueError(
                    f'the label "{label}" needs {{n}} once for a list and never for one value'
                )
            if used & (readings := _card_readings(label)):
                raise ValueError(
                    f'the label "{label}" must differ in its letters '
                    "from every other label and from Requester"
                )
            used |= readings
        return self


class CardRefused(ValueError):
    """Names a write and the rule its card breaks. Cards are reviewed words, not secrets."""


def card_refusal(error: ValidationError) -> str | None:
    """Name the write whose card is refused, and the rule, from a card or the whole settings."""
    issues = error.errors(include_input=False)
    for issue in issues:
        if isinstance(refused := issue.get("ctx", {}).get("error"), CardRefused):
            return str(refused)
    issue = issues[0]
    location = [str(part) for part in issue["loc"]]
    if "cards" not in location[:2]:
        return None
    write, *member = location[location.index("cards") + 1 :] or [""]
    subject = f"The card for {json.dumps(write)} is" if write else "The cards are"
    place = f" at {json.dumps('.'.join(member))}" if member else ""
    return f"{subject} refused{place}: {issue['msg'].removeprefix('Value error, ')}."


#: No `*` or `/`, as a workflow reads `server/*` as every tool, and no space, as Daimon keeps a
#: server's own instructions as the tool "Server instructions".
_STEP_TOOL_NAME: Final = re.compile(r"[A-Za-z0-9_.-]{1,64}")
_STEP_TOOL_NAMES: Final = "step_tools: a name has 1 to 64 letters, digits, `_`, `.` or `-`"


class StepTool(BaseModel):
    """A tool only a workflow's contained step may use. A `write` ends the step: one that ended
    nothing could happen again in the next attempt, unseen. A `read` ends nothing."""

    model_config = ConfigDict(extra="forbid", frozen=True, hide_input_in_errors=True)

    kind: Literal["read", "write"]
    description: str = Field(min_length=1, max_length=1024)
    """What the step's agent reads of the tool. Reviewed here: the server is never asked."""
    input_schema: dict[str, JsonValue]
    """The JSON schema of its arguments, an object's, at most 8 KiB."""

    @field_validator("input_schema")
    @classmethod
    def _bounded_object(cls, schema: dict[str, JsonValue]) -> dict[str, JsonValue]:
        if schema.get("type") != "object" or len(json.dumps(schema)) > 8192:
            raise ValueError("invalid door step_tools")
        return schema


class DoorSettings(BaseModel):
    """A receiver's reviewed declarations. They grant no execution authority."""

    model_config = ConfigDict(extra="forbid", frozen=True, hide_input_in_errors=True)

    tools: tuple[tuple[str, ToolKind], ...]
    cannot_undo: frozenset[str] = frozenset()
    erasure: StrictBool = False
    personal_claims: StrictBool = False
    private_answers: StrictBool = False
    cards: dict[str, DoorCard] = Field(
        default_factory=dict[str, DoorCard], exclude_if=lambda cards: not cards
    )
    # Left out of the registration digest while unset, like the cards.
    from_apps: dict[str, AppUse] = Field(
        default_factory=dict[str, AppUse], exclude_if=lambda tools: not tools
    )
    titles: dict[str, str] = Field(
        default_factory=dict[str, str], exclude_if=lambda titles: not titles
    )
    """What a person reads for a tool while it runs; one left out is named from its code."""
    step_tools: dict[str, StepTool] = Field(
        default_factory=dict[str, StepTool], exclude_if=lambda tools: not tools
    )
    """The tools only a contained step may use. None is in `tools`, so to everything else each is
    an undeclared name. A server with one reads document version 3, which names the step. Left out
    of the registration digest."""

    @field_validator("tools", mode="before")
    @classmethod
    def _declared_tools(cls, raw: object) -> tuple[tuple[str, ToolKind], ...]:
        if type(raw) not in (list, tuple):
            raise ValueError("invalid door tools")
        pairs: list[tuple[str, ToolKind]] = []
        for pair in cast("list[object] | tuple[object, ...]", raw):
            if type(pair) not in (list, tuple):
                raise ValueError("invalid door tools")
            checked_pair = cast("list[object] | tuple[object, ...]", pair)
            if len(checked_pair) != 2:
                raise ValueError("invalid door tools")
            name, kind = checked_pair
            if type(name) is not str or type(kind) is not str:
                raise ValueError("invalid door tools")
            pairs.append((name, cast("ToolKind", kind)))
        try:
            if any(name in (UNLISTED_TOOL, PROXY_TOOL_NAME) for name, _ in pairs):
                raise ValueError
            return tuple(validate_tools(tuple(pairs)).items())
        except ValueError:
            raise ValueError("invalid door tools") from None

    @field_validator("step_tools")
    @classmethod
    def _apart_from_tools(
        cls, steps: dict[str, StepTool], info: ValidationInfo
    ) -> dict[str, StepTool]:
        from daimon.core.door_selection import PERSONAL_GOOGLE_TOOLS  # it reads these settings

        kinds: tuple[tuple[str, ToolKind], ...] = tuple((n, s.kind) for n, s in steps.items())
        try:
            names = validate_tools(kinds).keys()
        except ValueError:
            raise ValueError("invalid door step_tools") from None
        if not all(_STEP_TOOL_NAME.fullmatch(name) for name in names):
            raise ValueError(f"invalid door {_STEP_TOOL_NAMES}")
        # A person's own data is never a step's.
        taken = {UNLISTED_TOOL, PROXY_TOOL_NAME, *PERSONAL_GOOGLE_TOOLS}
        if names & (taken | dict(info.data.get("tools", ())).keys()):
            raise ValueError("invalid door step_tools")
        return steps

    @field_validator("cannot_undo", mode="before")
    @classmethod
    def _declared_warnings(cls, raw: object, info: ValidationInfo) -> frozenset[str]:
        if type(raw) not in (list, tuple, frozenset):
            raise ValueError("invalid door cannot_undo")
        names = cast("list[object] | tuple[object, ...] | frozenset[object]", raw)
        if any(type(name) is not str for name in names):
            raise ValueError("invalid door cannot_undo")
        warnings = cast("list[str] | tuple[str, ...] | frozenset[str]", names)
        declared = dict(cast("tuple[tuple[str, ToolKind], ...]", info.data.get("tools", ())))
        if len(set(warnings)) != len(warnings) or any(
            not needs_exact_card(declared.get(name)) for name in warnings
        ):
            raise ValueError("invalid door cannot_undo")
        return frozenset(warnings)

    @field_validator("cards")
    @classmethod
    def _cards_for_writes(
        cls, cards: dict[str, DoorCard], info: ValidationInfo
    ) -> dict[str, DoorCard]:
        declared = dict(cast("tuple[tuple[str, ToolKind], ...]", info.data.get("tools", ())))
        for name in cards:
            if not needs_exact_card(declared.get(name)):
                raise ValueError(f"{json.dumps(name)} is not a declared write")
        return cards

    @model_validator(mode="after")
    def _whole_map(self) -> DoorSettings:
        """Every change says how it works from a person's own app, or no tool says anything."""
        declared = dict(self.tools)
        changes = {name for name, kind in self.tools if is_write(kind)}
        if (
            "from_apps" in self.model_fields_set
            or any(may_run_under_sitting(kind) for _, kind in self.tools)
        ) and (
            not changes <= self.from_apps.keys()
            or any(
                use not in _APP_USES.get(declared.get(name, ""), ())
                for name, use in self.from_apps.items()
            )
        ):
            raise ValueError("invalid door from_apps")
        return self

    @field_validator("titles")
    @classmethod
    def _titles_for_tools(cls, titles: dict[str, str], info: ValidationInfo) -> dict[str, str]:
        declared = dict(cast("tuple[tuple[str, ToolKind], ...]", info.data.get("tools", ())))
        for name, title in titles.items():
            if (
                name not in declared
                or len(title) > TITLE_MAX_CHARS
                or not _CARD_WORDS.fullmatch("".join("x" if _plain_letter(c) else c for c in title))
            ):
                raise ValueError("invalid door titles")
        return titles

    def public_card(self, tool: str) -> DoorCard | None:
        """The words for a card that anyone in the thread may read."""
        card = self.cards.get(tool)
        return None if card is None or card.private else card

    def card_in(self, tool: str, *, private: bool) -> DoorCard | None:
        """The words this place may show. Only the asker's own chat may show a private card."""
        return self.cards.get(tool) if private else self.public_card(tool)


def valid_door_workspace(value: object) -> bool:
    return (
        type(value) is str
        and re.fullmatch(r"(?:discord|slack|teams):[^\s\x00-\x1f\x7f-\x9f]+", value) is not None
    )


class DoorServer(SignedIdentityServer):
    """A signed receiver reserved by name and excluded from ordinary selection."""

    door: DoorSettings

    @model_validator(mode="before")
    @classmethod
    def _raw_fields(cls, raw: object) -> object:
        if not isinstance(raw, Mapping):
            raise ValueError("invalid door registration")
        fields = cast("Mapping[str, object]", raw)
        for name in ("name", "url", "issuer", "audience"):
            if name in fields and type(fields[name]) is not str:
                raise ValueError("invalid door registration")
        for name in ("channel_scoped", "requester_meta", "agent_chat_requester"):
            if name in fields and type(fields[name]) is not bool:
                raise ValueError("invalid door registration")
        if "agents" in fields and (
            type(fields["agents"]) not in (list, tuple)
            or any(type(name) is not str for name in cast("list[object]", fields["agents"]))
        ):
            raise ValueError("invalid door registration")
        return fields

    @field_validator("workspaces", mode="before")
    @classmethod
    def _one_workspace(cls, raw: object) -> frozenset[str]:
        if type(raw) not in (list, tuple, frozenset):
            raise ValueError("invalid door workspace")
        values = cast("list[object] | tuple[object, ...] | frozenset[object]", raw)
        if len(values) != 1:
            raise ValueError("invalid door workspace")
        (workspace,) = values
        if not valid_door_workspace(workspace):
            raise ValueError("invalid door workspace")
        return frozenset((cast("str", workspace),))

    @model_validator(mode="after")
    def _reserved(self) -> DoorServer:
        if not valid_door_url(self.url):
            raise ValueError("invalid door URL")
        if is_daimon_server(self.name):
            raise ValueError("invalid door name")
        if self.auth != "signed" or not self.issuer.strip() or self.audience != self.name:
            raise ValueError("invalid door audience")
        if self.workspaces is None or len(self.workspaces) != 1:
            raise ValueError("invalid door workspace")
        if self.requester_meta or self.agent_chat_requester or self.wake_tools or self.connection:
            raise ValueError("invalid door registration")
        return self


def _identity_server_item(raw: object) -> object:
    """Select door validation only when the decoded member is present."""
    if not isinstance(raw, Mapping) or "door" not in raw:
        return cast("object", raw)
    try:
        return DoorServer.model_validate(raw)
    except ValidationError as exc:
        if refusal := card_refusal(exc):
            raise CardRefused(refusal) from None
        issue = exc.errors(include_input=False)[0]
        location = issue["loc"]
        message = issue["msg"]
        if location[:2] == ("door", "cannot_undo"):
            category = "cannot_undo"
        elif location[:2] == ("door", "erasure"):
            category = "erasure"
        elif location[:2] == ("door", "personal_claims"):
            category = "personal_claims"
        elif location[:2] == ("door", "private_answers"):
            category = "private_answers"
        elif location[:2] == ("door", "from_apps") or message.endswith("invalid door from_apps"):
            category = "from_apps"
        elif message.endswith(_STEP_TOOL_NAMES):
            category = _STEP_TOOL_NAMES
        elif location[:2] in (("door", "titles"), ("door", "step_tools")):
            category = str(location[1])
        elif location[:1] == ("door",):
            category = "registration" if raw["door"] is None else "tools"
        elif location[:1] == ("workspaces",):
            category = "workspace"
        elif message.startswith("Value error, invalid door "):
            category = message.removeprefix("Value error, invalid door ")
        else:
            category = "registration"
        raise ValueError(f"invalid door {category}") from None


class McpIdentitySettings(BaseModel):
    """A signed receiver can declare three choices inside its `door` object
    in `DAIMON_MCP_IDENTITY__SERVERS`. `erasure` covers account deletion
    requests, `personal_claims` covers reads by an agent that a signed-in
    person asks from a coding tool, and `private_answers` covers comparison with what the asker
    can read privately. Each takes true or false and defaults to false.
    With `erasure` enabled, account deletion records a request for the receiver.
    Removing a linked identity, retiring a workspace or deleting it preserves
    applicable requests until the person's account is deleted.
    The scheduler authorizes delivery separately against the original declaration.
    """

    # The key is a secret: a validation error must not echo it.
    model_config = ConfigDict(hide_input_in_errors=True)
    _door_entries: tuple[tuple[int, DoorServer], ...] = PrivateAttr(default=())

    signing_key: SecretStr | None = Field(
        default=None,
        description=(
            "Ed25519 private key that signs caller identities for the servers in "
            "DAIMON_MCP_IDENTITY__SERVERS: an unencrypted PKCS#8 PEM or a base64url 32-byte "
            "seed. Generate one with `daimon mcp identity-keygen`, which also prints the "
            "public key to register with each server. Read by the mcp service and "
            "by any service that connects to those servers."
        ),
    )
    servers: Annotated[
        list[Annotated[SignedIdentityServer, BeforeValidator(_identity_server_item)]], NoDecode
    ] = Field(
        default_factory=list[SignedIdentityServer],
        description=(
            "Remote MCP servers that opt in to signed identity. A JSON array; each entry has "
            "name (lowercase letters, digits and dashes), url (the server's https MCP "
            "endpoint), issuer (the issuer id the server gave you), audience (the "
            "server's base URL) and optionally workspaces, the only workspaces whose agents "
            'may use it, each "<platform>:<workspace id>" (for example "discord:<guild id>"; '
            "default: every workspace). "
            "Optional ca_certificate is a public PEM CA certificate for a private HTTPS server. "
            "Attach such a server to an agent at "
            "<app root>/mcp-identity/<name> instead of its own URL: Daimon forwards each "
            "request with a short-lived EdDSA token naming the agent, the workspace and, "
            "for a person's turn, who asked, the channel and the message. Daimon names the "
            "asker only while that person's turn is live in the calling session's thread. "
            'A server may instead set auth to "bearer": Daimon then sends the key from '
            "DAIMON_MCP_IDENTITY__BEARERS and no issuer or audience, and workspaces and "
            "agents (agent names or ids that may use it) are required. Set requester_meta to true "
            "for a server that attributes writes to the requester: Daimon removes any "
            "requester fields the caller supplied and stamps each tool call with who it is "
            "for and where: the asker while their turn is live, or the person an unattended "
            "run acts for. "
            "Set agent_chat_requester to true as well for a server that accepts "
            'requester_kind "agent_chat": a turn a person started through the MCP hub, '
            "signed in with their platform login, then names that person with no place. "
            "Turns started with an agent, coding or CLI key name nobody. "
            "A signed server is also told why a call with no new message runs: a routine "
            "run, a queued turn, a watch report, a person's turn still running, or an agent "
            "chat a signed-in person drives. "
            "An agent using a server stays in its channel with no long-term memory, a fresh "
            "session per channel turn and no handoffs, because the server answers with what "
            "the channel's readers can read. Set channel_scoped to false for a server that "
            "checks each call's asker and place itself: its agents then get their normal "
            "sessions and handoffs, so what they read can surface in their other channels. "
            "A requester_meta server may list wake_tools: a person's call to one carries "
            "params._meta.wake_url, a private callback watch link for that conversation; "
            "each POST of the work's outcome to it wakes the conversation once. Each call "
            "gets its own link to one watch per conversation, which lasts a day after the "
            "latest call. Needs the watches feature and DAIMON_WATCHES__CALLBACK_BASE_URL. "
            "Set connection to true on a signed server to make it a connection in each of its "
            "workspaces, which it must then name: admins check its tools and share it, and each "
            "call is signed for the person who asks. Set answers_per_person to false as well if "
            "it answers everyone alike: earlier records and rules then show its tools' names. "
            "The MCP service requires DAIMON_MCP_IDENTITY__SIGNING_KEY when any server is "
            "signed; chat workers use the same server policy without the signing key. "
            "Default: [] (off)."
        ),
    )

    bearers: Annotated[dict[str, SecretStr], NoDecode] = Field(
        default_factory=dict[str, SecretStr],
        description=(
            'Keys for the servers whose auth is "bearer", by server name: a JSON object '
            'such as {"tools": "<key>"}. Kept apart from '
            "DAIMON_MCP_IDENTITY__SERVERS so the key is set as a secret. Daimon sends the "
            "key as the server's bearer in place of the caller's own credential, which "
            "never reaches the server. The MCP service needs them, and there every bearer "
            "server needs one; no other server may have one. A chat worker given one reads "
            "that server's tool hints when DAIMON_TOOL_SAFETY__TRUSTED_ANNOTATIONS names it. "
            "Default: {} (none)."
        ),
    )

    def model_post_init(self, _context: object) -> None:
        """Keep the source positions while removing declarations from ordinary readers."""
        all_servers = tuple(self.servers)
        bearer_names = {server.name for server in all_servers if server.auth == "bearer"}
        if not set(self.bearers) <= bearer_names:
            raise ValueError(
                "DAIMON_MCP_IDENTITY__BEARERS must name only servers whose auth is bearer"
            )
        self._door_entries = tuple(
            (index, server)
            for index, server in enumerate(all_servers)
            if isinstance(server, DoorServer)
        )
        if self._door_entries:
            self.servers = [server for server in all_servers if not isinstance(server, DoorServer)]

    @property
    def doors(self) -> tuple[DoorServer, ...]:
        return tuple(server for _, server in self._door_entries)

    @property
    def tool_titles(self) -> dict[str, dict[str, str]]:
        """Each attached server's reviewed tool titles, by server name."""
        return {server.name: server.door.titles for server in self.doors if server.door.titles}

    @property
    def door_names(self) -> frozenset[str]:
        return frozenset(server.name for server in self.doors)

    @property
    def ordinary_servers(self) -> tuple[SignedIdentityServer, ...]:
        """The validated ordinary entries, checked again after public list mutation."""
        selected = tuple(self.servers)
        if any(
            not isinstance(cast("object", server), SignedIdentityServer)
            or isinstance(server, DoorServer)
            for server in selected
        ):
            raise ValueError("invalid identity server selection")
        reserved = self.door_names
        if reserved and (
            any(
                server.name in reserved or (server.auth == "signed" and server.audience in reserved)
                for server in selected
            )
            or bool(set(self.bearers) & reserved)
        ):
            raise ValueError("invalid identity server selection")
        return selected

    @property
    def unscoped_names(self) -> frozenset[str]:
        """Names of the servers that opted out of channel scoping."""
        return frozenset(s.name for s in self.ordinary_servers if not s.channel_scoped)

    @field_validator("servers", "bearers", mode="before")
    @classmethod
    def _parse_json(cls, value: object, info: ValidationInfo) -> object:
        if isinstance(value, str):
            if not value.strip():
                return [] if info.field_name == "servers" else {}
            try:
                value = json.loads(value)
            except json.JSONDecodeError as err:
                raise ValueError(
                    f"DAIMON_MCP_IDENTITY__{(info.field_name or '').upper()} is not valid JSON "
                    f"(line {err.lineno}, column {err.colno})"
                ) from None
        return without_removed_server_fields(value) if info.field_name == "servers" else value

    @field_validator("servers")
    @classmethod
    def _unique_names(cls, value: list[SignedIdentityServer]) -> list[SignedIdentityServer]:
        doors = {server.name for server in value if isinstance(server, DoorServer)}
        if doors:
            seen: set[str] = set()
            for index, server in enumerate(value):
                if server.name in seen:
                    raise ValueError(f"servers[{index}]: invalid door name")
                seen.add(server.name)
                if (
                    not isinstance(server, DoorServer)
                    and server.auth == "signed"
                    and server.audience in doors
                ):
                    raise ValueError(f"servers[{index}]: invalid door audience")
        if len({server.name for server in value}) != len(value):
            raise ValueError("signed-identity server names must be unique")
        return value

    @field_validator("signing_key")
    @classmethod
    def _readable_key(cls, value: SecretStr | None) -> SecretStr | None:
        from daimon.core.mcp_identity import load_signing_key

        if value is not None:
            load_signing_key(value.get_secret_value())
        return value

    @model_validator(mode="after")
    def _bearers_match_servers(self) -> McpIdentitySettings:
        """A key is usable and names a bearer server; a signed server never has one."""
        bearer_servers = {
            server.name for server in self.ordinary_servers if server.auth == "bearer"
        }
        if not set(self.bearers) <= bearer_servers:
            raise ValueError(
                "DAIMON_MCP_IDENTITY__BEARERS must name only servers whose auth is bearer"
            )
        for key in self.bearers.values():
            value = key.get_secret_value()
            if not value or not value.isascii() or not value.isprintable() or " " in value:
                raise ValueError("a bearer key must be printable ASCII without spaces")
        return self

    @property
    def names_requester(self) -> bool:
        """Whether any server is sent the requester's identity (`requester_meta`)."""
        return any(server.requester_meta for server in self.ordinary_servers)

    @property
    def names_agent_chat_requester(self) -> bool:
        """Whether any server is sent the person behind an agent-chat turn: stamped
        (`agent_chat_requester`), signed (every signed server), or named to a door that
        takes `personal_claims`."""
        return any(
            server.agent_chat_requester or server.auth == "signed"
            for server in self.ordinary_servers
        ) or any(door.door.personal_claims for door in self.doors)

    @property
    def needs_signing_key(self) -> bool:
        """Whether any server is sent a signed identity, which needs `signing_key`."""
        return any(server.auth == "signed" for server in self.ordinary_servers)


class AgentIdentitySettings(BaseModel):
    enabled: bool = Field(
        default=False,
        description=(
            "Enable per-agent display names and avatars on Slack and Discord, agent name "
            "prefixes on Teams, and reply-to-agent routing on Discord. Off by default; "
            "set DAIMON_AGENT_IDENTITY__ENABLED=true after platform setup is ready."
        ),
    )
    excluded_discord_guild_ids: list[str] = Field(
        default_factory=list,
        description=(
            "Discord guild IDs where agent identity stays off when enabled globally. "
            "Set DAIMON_AGENT_IDENTITY__EXCLUDED_DISCORD_GUILD_IDS to a JSON array of IDs. "
            "Default: [] (no guilds excluded)."
        ),
    )
    excluded_slack_team_ids: list[str] = Field(
        default_factory=list,
        description=(
            "Slack workspace team IDs where agent identity stays off when enabled globally. "
            "Set DAIMON_AGENT_IDENTITY__EXCLUDED_SLACK_TEAM_IDS to a JSON array of IDs. "
            "Default: [] (no workspaces excluded)."
        ),
    )

    @field_validator("excluded_discord_guild_ids", "excluded_slack_team_ids", mode="before")
    @classmethod
    def _stringify_workspace_ids(cls, value: object) -> object:
        if isinstance(value, list):
            entries = cast(list[object], value)
            if all(isinstance(item, (str, int)) and not isinstance(item, bool) for item in entries):
                normalized: list[str] = []
                for item in entries:
                    normalized.append(str(item).strip())
                return normalized
            return entries
        return value


class TurnQueueSettings(BaseModel):
    """The queue a turn waits in when the concurrency caps are full (``DAIMON_TURN_QUEUE__*``).

    One in-memory queue per adapter process, served round-robin across tenants
    and FIFO within one. A queued turn shows the ordinary status card; nothing
    tells the person it is queued.
    """

    enabled: bool = Field(
        default=True,
        description=(
            "Queue turns that arrive while the global or the per-tenant concurrency cap "
            "is full, and start them as slots free. Set false to refuse them with the "
            "plain capacity notice instead."
        ),
    )
    max_per_tenant: int = Field(
        default=50,
        ge=0,
        description=(
            "Most turns one tenant (Discord server, Slack workspace, Teams tenant) may "
            "have waiting in one adapter process. A turn beyond it is refused with the "
            "plain capacity notice."
        ),
    )
    max_total: int = Field(
        default=500,
        ge=0,
        description=(
            "Most turns waiting across all tenants in one adapter process. A turn beyond "
            "it is refused with the plain capacity notice."
        ),
    )
    max_wait_s: float = Field(
        default=300.0,
        gt=0,
        description=(
            "Seconds a queued turn may wait for a slot. A safeguard only: the turn then "
            "leaves the queue and its card ends with the ordinary error."
        ),
    )


#: Daimon's own readers, which return chat text, Daimon's own replies included.
#: Only native readers drop Daimon's rows, so these and the operator's
#: `chat_tools` are refused on an MCP server whatever `returns_chat` says: a
#: report must never fire its watch.
CHAT_TOOLS: frozenset[str] = frozenset({"read_channel", "read_thread", "search_messages"})


class PollableTool(BaseModel):
    """One operator-listed tool a watch may poll. The list is the only thing that allows a poll."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    server: str = Field(
        description=(
            '"daimon-mcp" for a native reader, or the https URL of an MCP server. Never a '
            "server name: names are chosen per agent."
        )
    )
    tool: str = Field(pattern=r"^[A-Za-z0-9_.:-]{1,128}$", description="Exact tool name.")
    credential: Literal["agent", "owner", "relay", "none"] = Field(
        description=(
            'The one credential a poll may use; native readers use "none", and "relay" '
            "needs this Daimon's own signed-identity relay URL."
        )
    )
    returns_chat: bool = Field(
        description=(
            "Whether the tool can return chat or archive text Daimon posts. Required; "
            "refused for MCP servers, since only native readers drop Daimon's own rows."
        )
    )
    max_interval_floor_s: int = Field(
        default=300, ge=60, le=86400, description="Shortest poll interval allowed for this tool."
    )
    label: str = Field(default="", max_length=80, description="Shown on the approval card.")

    @field_validator("server")
    @classmethod
    def _canonical_server(cls, value: str) -> str:
        if value == DAIMON_SERVER_NAME:
            return value
        # Punycode, so two spellings of one host are one entry.
        url = ascii_mcp_url(value)
        parts = urlsplit(url)
        if (
            parts.scheme != "https"
            or not parts.hostname
            or not parts.hostname.isascii()
            or parts.username
            or parts.password
        ):
            raise ValueError('server must be "daimon-mcp" or an https URL without credentials')
        return url

    @model_validator(mode="after")
    def _reviewed(self) -> PollableTool:
        # Lazy: the catalogue reads these settings.
        from daimon.core.continuity.poll_tools import POLL_TOOLS

        if self.server == DAIMON_SERVER_NAME:
            if self.tool not in POLL_TOOLS or self.credential != "none":
                raise ValueError(
                    f"daimon-mcp/{self.tool} is not a reviewed native poll tool "
                    "with credential none"
                )
        elif self.returns_chat or self.tool in CHAT_TOOLS:
            raise ValueError(f"{self.tool} returns chat; MCP server tools that do cannot be polled")
        elif self.credential == "relay":
            from daimon.core.mcp_identity import RELAY_PATH

            parts = urlsplit(self.server)
            if parts.query or not re.fullmatch(
                rf"(/[^/]+)*{RELAY_PATH}/[a-z0-9][a-z0-9-]{{0,62}}", parts.path
            ):
                raise ValueError(f'credential "relay" needs a <root>{RELAY_PATH}/<name> URL')
        return self


def _default_pollable_tools() -> list[PollableTool]:
    return [
        PollableTool(
            server="daimon-mcp",
            tool=tool,
            credential="none",
            returns_chat=True,
            max_interval_floor_s=60,
            label=label,
        )
        for tool, label in (("read_thread", "Discord thread"), ("read_channel", "Discord channel"))
    ] + [
        PollableTool(
            server="daimon-mcp",
            tool="artifact_db_query",
            credential="none",
            returns_chat=False,
            max_interval_floor_s=60,
            label="Page data",
        )
    ]


class WatchesSettings(BaseModel):
    @field_validator("executor_secret", mode="before")
    @classmethod
    def empty_executor_secret(cls, value: object) -> object:
        return None if value == "" else value

    executor_secret: SecretStr | None = Field(
        default=None,
        min_length=32,
        max_length=256,
        description=(
            "Private poll executor shared secret, also supplied as "
            "DAIMON_SIDECAR__EXECUTOR_SECRET. Unset disables executor transport. "
            "Never expose the private listener through the public proxy."
        ),
    )
    enabled: bool = Field(
        default=False,
        description=(
            "Enable polling of the listed read tools and watch dispatch. "
            "Page-event watches are not yet delivered. "
            "Keep disabled "
            "until the execution-bound unattended origin grants, non-gateable cleanup "
            "and watch release are reviewed. "
            "The database global gate must also be explicitly enabled by an operator."
        ),
    )
    pollable_tools: Annotated[list[PollableTool], NoDecode] = Field(
        default_factory=_default_pollable_tools,
        description=(
            "JSON list of the tools a watch may poll in this deployment. Only a listed "
            "tool can be polled: a watch on a tool taken off the list pauses at its next "
            'poll and its owner is told. Each entry has server ("daimon-mcp" for a native '
            "reader, otherwise an https MCP server URL, never a server name), tool (exact "
            'name), credential ("none" for native readers; "agent", "owner" or "relay" '
            "for MCP servers), returns_chat (required: true only for native readers, which "
            "drop Daimon's own messages), max_interval_floor_s (shortest interval, at "
            "least 60, default 300) and label (shown on the approval card). Native "
            "entries must be read_thread, read_channel or artifact_db_query (a page's data, "
            "read as the watch owner). Daimon's chat readers and chat_tools "
            "are refused on MCP servers. Credential owner polls with each watch owner's "
            "own read-only key, saved before connections; a new watch reads through the "
            "owner's connection instead. Credential relay "
            "polls a signed-identity relay server (<root>/mcp-identity/<name>) as the "
            "watch owner, marked unattended, at the place the watch reports to. "
            "A server's read-only "
            "annotation never allows a poll; only this "
            "list does, and a server can still write when it says it only reads. A "
            "watch below a raised floor polls at the "
            "floor. Default (also used when the value is empty): read_thread and "
            "read_channel on daimon-mcp, credential none, returns_chat true, floor 60, "
            "and artifact_db_query with returns_chat false. "
            "Set [] to allow no polls."
        ),
    )

    callback_base_url: str | None = Field(
        default=None,
        description=(
            "Public https address of the callback endpoint, with no path, query or "
            "trailing slash (for example https://hooks.example.com). Callback watches "
            "give their owner a secret link under it once; unset refuses new callback "
            "watches and leaves existing ones working. Route "
            "/callbacks/watches/ on the sidecar to it, and keep proxy access logs "
            "off that path, since the secret is part of it."
        ),
    )

    callback_max_body_bytes: int = Field(
        default=4096,
        ge=4096,
        le=524288,
        description=(
            "Largest body, in bytes, that one post to a callback watch link may carry; "
            "a larger post is refused. Default 4096 (4 KiB); up to 524288 (512 KiB). "
            "Raise it for senders that post a whole record, for example 262144 for "
            "256 KiB. The per-watch, per-owner and per-server evidence limits grow "
            "with it, and a wake that would carry more than 512 KiB of evidence drops "
            "its oldest posts. Signed page events keep their own 4 KiB limit."
        ),
    )

    chat_tools: Annotated[list[str], NoDecode] = Field(
        default_factory=list,
        description=(
            "JSON list of tool names on MCP servers that return chat or archive text, "
            "such as a chat archive search. A watch could fire on its own report through "
            "them, so POLLABLE_TOOLS refuses them on any MCP server, whatever returns_chat "
            "says. Daimon's own read_thread, read_channel and search_messages are always "
            "refused there. Default: none."
        ),
    )

    @field_validator("callback_base_url", mode="before")
    @classmethod
    def _callback_base_url(cls, value: object) -> object:
        if value is None or not isinstance(value, str):
            return value
        value = value.strip()
        if not value:
            return None
        parts = urlsplit(value)
        if (
            parts.scheme != "https"
            or not parts.hostname
            or parts.path not in ("", "/")
            or parts.query
            or parts.fragment
            or parts.username
            or parts.password
        ):
            raise ValueError(
                "DAIMON_WATCHES__CALLBACK_BASE_URL must be an https address with no path"
            )
        return f"https://{parts.netloc}"

    @field_validator("pollable_tools", mode="before")
    @classmethod
    def _parse_pollable_tools(cls, value: object) -> object:
        if not isinstance(value, str):
            return value
        if not value.strip():
            # A blanked variable means "use the default", never "allow nothing".
            return _default_pollable_tools()
        try:
            return json.loads(value)
        except json.JSONDecodeError as err:
            raise ValueError(
                f"DAIMON_WATCHES__POLLABLE_TOOLS is not valid JSON "
                f"(line {err.lineno}, column {err.colno})"
            ) from None

    @field_validator("chat_tools", mode="before")
    @classmethod
    def _parse_chat_tools(cls, value: object) -> object:
        if not isinstance(value, str):
            return value
        if not value.strip():
            return []
        try:
            return json.loads(value)
        except json.JSONDecodeError as err:
            raise ValueError(
                f"DAIMON_WATCHES__CHAT_TOOLS is not valid JSON "
                f"(line {err.lineno}, column {err.colno})"
            ) from None

    @field_validator("pollable_tools")
    @classmethod
    def _unique_pollable_tools(cls, value: list[PollableTool]) -> list[PollableTool]:
        seen: set[tuple[str, str]] = set()
        for entry in value:
            if (entry.server, entry.tool) in seen:
                raise ValueError(f"{entry.server}/{entry.tool} is listed more than once")
            seen.add((entry.server, entry.tool))
        return value

    @model_validator(mode="after")
    def _no_chat_tools_on_mcp_servers(self) -> WatchesSettings:
        chat = set(self.chat_tools)
        for entry in self.pollable_tools:
            if entry.server != DAIMON_SERVER_NAME and entry.tool in chat:
                raise ValueError(
                    f"{entry.tool} returns chat; MCP server tools that do cannot be polled"
                )
        return self


class ComputeProfile(BaseModel):
    image: str = Field(
        description="Operator-reviewed thin MCP image reference, preferably a digest."
    )
    regions: list[str] = Field(
        default_factory=lambda: list[str](),
        description="Allowed Google Cloud regions, such as us-central1. At least one.",
    )
    cpus: int = Field(
        default=2,
        gt=0,
        le=16,
        description="Fixed CPU count for this image profile: 1, 2, 4, 6 or 8.",
    )
    memory_mb: int = Field(
        default=4096,
        ge=256,
        le=131072,
        description="Fixed RAM in MB: 512 to 32768, within the range its CPU count permits.",
    )
    description: str = Field(
        default="",
        max_length=1000,
        description=(
            "What this image holds and how to use it, for the agent. Shown when profiles are "
            "listed and when a session starts. Plain text; no secrets."
        ),
    )


_CLOUD_RUN_REGION = re.compile(r"[a-z]+-[a-z]+[0-9]+")
# Cloud Run's memory range in MiB for each CPU count it accepts. The floor is 512 MiB
# because sessions use the second generation environment and instance-based billing.
_CLOUD_RUN_MEMORY_MB: Mapping[int, tuple[int, int]] = {
    1: (512, 4096),
    2: (512, 8192),
    4: (2048, 16384),
    6: (4096, 24576),
    8: (4096, 32768),
}


def _cloud_run_profile_error(name: str, profile: ComputeProfile) -> str | None:
    """Why Cloud Run would refuse this profile, so a launch never finds out first."""
    bad = [region for region in profile.regions if not _CLOUD_RUN_REGION.fullmatch(region)]
    if not profile.regions or bad:
        return (
            f"compute profile {name!r} needs Google Cloud regions such as us-central1; "
            f"got {profile.regions}"
        )
    limits = _CLOUD_RUN_MEMORY_MB.get(profile.cpus)
    if limits is None:
        return (
            f"compute profile {name!r}: Cloud Run allows 1, 2, 4, 6 or 8 CPUs, not {profile.cpus}"
        )
    if not limits[0] <= profile.memory_mb <= limits[1]:
        return (
            f"compute profile {name!r}: Cloud Run allows {limits[0]} to {limits[1]} MB "
            f"with {profile.cpus} CPUs, not {profile.memory_mb}"
        )
    return None


class ComputeSettings(BaseModel):
    enabled: bool = Field(
        default=False,
        description=(
            "Allow attended owners to launch compute sessions. Disabling launch does not "
            "disable cleanup."
        ),
    )
    deployment_id: str = Field(
        default="",
        description=(
            "Stable unique deployment identifier fencing session resources. Required to "
            "use compute."
        ),
    )
    cloud_run_project: str = Field(
        default="",
        description=(
            "Google Cloud project id that holds the session services. Required to use "
            "compute. Daimon signs in with application default credentials."
        ),
    )
    cloud_run_service_account: str = Field(
        default="",
        description=(
            "Email of the service account session containers run as. Give it no roles. "
            "Required to use compute."
        ),
    )
    session_auth_key: SecretStr | None = Field(
        default=None,
        repr=False,
        description=(
            "Stable control-plane HMAC key deriving per-session MCP tokens. Never "
            "mounted on machines."
        ),
    )
    per_person_sessions: int = Field(
        default=2,
        gt=0,
        description=(
            "Maximum active sessions per person within a tenant, including pending deletion."
        ),
    )
    default_idle_ttl_hours: int = Field(
        default=24,
        ge=1,
        le=168,
        description="Default idle lifetime in hours; bounded by max_ttl_hours.",
    )
    max_ttl_hours: int = Field(
        default=168,
        ge=1,
        le=168,
        description=(
            "Maximum launch or extension lifetime in hours. No dollar cap or metering is provided."
        ),
    )
    per_session_tasks: int = Field(
        default=4,
        gt=0,
        le=32,
        description=(
            "Maximum background commands running at once on one session. A background "
            "command may run for at most max_ttl_hours."
        ),
    )
    wake_run_limit: int = Field(
        default=20,
        ge=1,
        le=200,
        description=(
            "How many wake turns in a row may act on one session. The count starts again "
            "when the owner runs a command or writes a file on it; a chat message alone "
            "does not."
        ),
    )
    profiles: dict[str, ComputeProfile] = Field(
        default_factory=dict,
        description=("Operator-managed image profiles. Empty means no images can be launched."),
    )

    @property
    def provider_configured(self) -> bool:
        """Whether the provider has the settings its API calls need."""
        return bool(self.cloud_run_project and self.cloud_run_service_account)

    @model_validator(mode="after")
    def _cloud_run_is_complete(self) -> ComputeSettings:
        """Refuse a half-configured provider, or a profile Cloud Run could not run.

        Nothing is checked until a Cloud Run setting is given: an installation that
        does not use compute, or still carries settings of a removed provider, starts.
        """
        fields = ("cloud_run_project", "cloud_run_service_account")
        given = [field for field in fields if getattr(self, field)]
        missing = [field for field in fields if field not in given]
        if not given:
            return self
        if missing:
            raise ValueError(
                f"DAIMON_COMPUTE__{given[0].upper()} also needs "
                f"DAIMON_COMPUTE__{missing[0].upper()}"
            )
        for name, profile in self.profiles.items():
            if (error := _cloud_run_profile_error(name, profile)) is not None:
                raise ValueError(error)
        return self


class JudgeModelSetting(BaseModel):
    backend: str | None = Field(
        default=None, description="Provider that serves the model. Unset: the default one."
    )
    model: str = Field(description="Model id.")
    effort: Literal["low", "medium", "high", "xhigh", "max"] | None = None


class EvalsSettings(BaseModel):
    signing_key: SecretStr | None = Field(
        default=None,
        description=(
            "Base64 Ed25519 private key (32 raw bytes) that signs exported eval bundles. "
            "Unset: exports are unsigned."
        ),
    )
    trusted_keys: list[str] = Field(
        default_factory=list,
        description=(
            "Base64 Ed25519 public keys trusted to sign eval bundles. Set: import takes only "
            "bundles signed by one of them or by this deployment's signing key."
        ),
    )
    source_label: str = Field(
        default="daimon",
        description="Label this deployment writes as the source of the bundles it exports.",
    )
    max_bundle_mb: int = Field(
        default=128, gt=0, description="Largest eval bundle import or export handles, in MiB."
    )
    simulator_model: str | None = Field(
        default=None,
        description=(
            "Anthropic model that answers eval world calls nobody recorded. Unset: the "
            "side-call model."
        ),
    )
    simulator_effort: Literal["none", "low", "medium", "high"] = Field(
        default="low", description="Effort the eval world simulator runs at."
    )
    world_url: str | None = Field(
        default=None,
        description=(
            "Base URL where eval sandbox gateways reach the eval worker's fake world, e.g. "
            "http://eval-worker:8090. Unset: no sandbox can be enclosed."
        ),
    )
    world_port: int = Field(
        default=8090,
        ge=1,
        le=65535,
        description="Port the eval worker serves its fake world on.",
    )
    world_host: str = Field(
        default="0.0.0.0",
        description=(
            "Address the eval worker serves its fake world on: the interface its sandbox "
            "pods reach. Default: every interface."
        ),
    )
    environment_id: str | None = Field(
        default=None,
        description=(
            "Self-hosted environment eval items run in, made in the provider's console. Items "
            "on it run one at a time, across workers. Unset: live arms cannot run."
        ),
    )
    environment_key: SecretStr | None = Field(
        default=None,
        description=(
            "Environment key the eval sandbox's executor polls that environment with. Unset: "
            "live arms cannot run."
        ),
    )
    sandbox_runtime: Literal["docker", "kubernetes"] | None = Field(
        default=None,
        description="Where eval sandbox pods run: a Docker host or a Kubernetes namespace.",
    )
    docker_host: str = Field(
        default="unix:///var/run/docker.sock",
        description=(
            "Docker Engine for eval sandboxes: a unix socket, or tcp://host:2376 with the TLS "
            "files."
        ),
    )
    docker_network: str | None = Field(
        default=None,
        description=(
            "Docker network for eval pods; it must reach the eval world URL. Unset: the default "
            "bridge."
        ),
    )
    docker_tls_ca: Path | None = Field(
        default=None, description="CA file that signs the remote Docker host's certificate."
    )
    docker_tls_cert: Path | None = Field(
        default=None, description="Client certificate file for the remote Docker host."
    )
    docker_tls_key: Path | None = Field(
        default=None, description="Client key file for the remote Docker host."
    )
    kubernetes_namespace: str = Field(
        default="daimon-evals",
        description=(
            "Namespace for eval sandbox pods, reached with the worker's in-cluster service account."
        ),
    )
    sandbox_image: str | None = Field(
        default=None,
        description=(
            "Eval sandbox image, pinned by digest (registry/daimon-eval-sandbox@sha256:...)."
        ),
    )
    cli_image: str | None = Field(
        default=None,
        description=(
            "Eval sandbox image built with the CLIs (the Dockerfile's `cli` target), pinned by "
            "digest. Unset: CLI arms (Claude Code, Codex CLI) cannot run."
        ),
    )
    ca_key: SecretStr | None = Field(
        default=None,
        description=(
            "PEM RSA private key of the eval CA. Sandbox tools trust it; the gateway mints a "
            "certificate per host with it. Unset: no sandbox can be enclosed."
        ),
    )
    passthrough_hosts: list[str] = Field(
        default_factory=list,
        description=(
            "Extra hosts the eval executor's own user may reach untouched, besides its "
            "provider's control plane. Matched by TLS server name, not Host. Shells the executor "
            "starts run as the agent and reach the fake world; commands it starts without a shell "
            "run as the executor and reach these hosts."
        ),
    )
    harness_config: dict[str, SecretStr] = Field(
        default_factory=dict[str, SecretStr],
        description=(
            "Settings for the self-hosted harness in a harness arm's pod, as a JSON object of "
            "its environment variables: its model endpoint and credentials. Add the endpoint's "
            "host to DAIMON_EVALS__PASSTHROUGH_HOSTS. Default: {} (none)."
        ),
    )
    codex_config: dict[str, SecretStr] = Field(
        default_factory=dict[str, SecretStr],
        description=(
            "Settings for codex exec-server in an OpenAI arm's pod, as a JSON object of its "
            "environment variables: CODEX_REMOTE_URL and CODEX_API_KEY. The URL is readable "
            "inside the pod, so it carries no credential; the key reaches codex on stdin only. "
            "Default: {} (none)."
        ),
    )
    sandbox_rate_usd_per_hour: Decimal = Field(
        default=Decimal("0"),
        ge=0,
        allow_inf_nan=False,
        description="What an hour of one eval sandbox pod costs, billed as is without markup.",
    )
    judge_models: list[JudgeModelSetting] = Field(
        default_factory=list[JudgeModelSetting],
        description=(
            "The judge panel for eval runs that name none: each model scores each item and the "
            "panel votes. Every model needs a known price, and none may share a model or a "
            "provider with an arm it judges. Empty: judging names its models."
        ),
    )
    worker_concurrency: int = Field(
        default=2, ge=1, le=32, description="Eval items one eval worker runs at once."
    )
    cli_config: dict[str, SecretStr] = Field(
        default_factory=dict[str, SecretStr],
        description=(
            "Provider keys for CLI arms, as a JSON object of their environment variables: "
            "ANTHROPIC_API_KEY for Claude Code, CODEX_API_KEY for Codex CLI. The pod's gateway "
            "adds the arm's key to its provider calls; the CLI never holds it. Default: {} (none)."
        ),
    )
    kappa_warn: float = Field(
        default=0.4,
        ge=-1,
        le=1,
        description="A judge whose kappa against human scores is below this is flagged.",
    )


class LongJobsSettings(BaseModel):
    max_deadline_minutes: int = Field(
        default=70,
        gt=0,
        description=(
            "Operator hard ceiling for long-job deadlines in minutes. "
            "Durations above 70 min are not yet validated on MA."
        ),
    )
    max_usd: Decimal = Field(
        default=Decimal("20"),
        gt=0,
        allow_inf_nan=False,
        description=(
            "Operator hard ceiling in USD per long job; tenant and agent policy may only lower it."
        ),
    )
    per_tenant_running: int = Field(
        default=3, gt=0, description="Maximum launching and running long jobs per tenant."
    )
    per_owner_running: int = Field(
        default=2,
        gt=0,
        description="Maximum launching and running long jobs per owner within a tenant.",
    )


class WorkflowsSettings(BaseModel):
    """Operator ceilings for workflows; a workflow's spec and the workspace only lower them."""

    max_concurrent_steps: int = Field(
        default=20, gt=0, description="Most workflow steps running at once on this deployment."
    )
    per_tenant_agent_steps: int = Field(
        default=5, gt=0, description="Most agent steps running at once in one workspace."
    )
    per_owner_agent_steps: int = Field(
        default=3, gt=0, description="Most agent steps running at once for one run-as person."
    )
    max_active_runs: int = Field(
        default=10, gt=0, description="Most runs of one workflow active at once; others queue."
    )
    max_deadline_days: int = Field(
        default=90, gt=0, description="Longest deadline a workflow run may set, in days."
    )
    max_steps: int = Field(default=500, gt=0, description="Most steps one workflow run may take.")
    max_items: int = Field(default=200, gt=0, description="Most items one For each step may take.")
    max_run_budget_usd: Decimal = Field(
        default=Decimal("50"),
        gt=0,
        allow_inf_nan=False,
        description="Most one workflow run may spend in USD, even with an admin's approval.",
    )
    webhook_per_minute: int = Field(
        default=60,
        gt=0,
        description="Webhook calls or chat messages one workflow trigger accepts a minute.",
    )
    webhook_tenant_per_minute: int = Field(
        default=600,
        gt=0,
        description="Webhook calls and chat messages one workspace's workflows accept a minute.",
    )
    webhook_max_body_bytes: int = Field(
        default=1 << 20, gt=0, description="Largest webhook body a workflow trigger accepts."
    )
    payload_retention_days: int = Field(
        default=7, ge=1, description="Days a workflow trigger's received payloads are kept."
    )
    code_io_max_bytes: int = Field(
        default=4 << 20, gt=0, description="Largest inputs or result a workflow code step takes."
    )
    run_output_max_bytes: int = Field(
        default=64 << 20, gt=0, description="Most bytes of step results one workflow run holds."
    )


class MonitoringSettings(BaseModel):
    retention_days: int = Field(
        default=90,
        ge=1,
        description=(
            "Days a monitored question, answer or tool call is kept before the scheduler "
            "deletes it, default 90."
        ),
    )


class OpsEventsSettings(BaseModel):
    retention_days: int = Field(
        default=30,
        ge=1,
        description=(
            "Days a failure or warning shown on the admin Issues page is kept before the "
            "scheduler deletes it, default 30."
        ),
    )


class ProviderLimitsSettings(BaseModel):
    """How many turns one provider key serves at once (`DAIMON_PROVIDER_LIMITS__*`)."""

    key_turns: int = Field(
        default=16,
        gt=0,
        description=(
            "Most turns running at once on one provider API key, across every replica. "
            "A turn past the cap waits, then is refused as busy."
        ),
    )
    tenant_turns: int = Field(
        default=4,
        gt=0,
        description="Most of those turns one workspace may hold on one provider API key.",
    )
    wait_s: float = Field(
        default=20.0,
        ge=0,
        allow_inf_nan=False,
        description="Seconds a turn waits for a free slot before it is refused as busy.",
    )


class SelfKnowledgeSettings(BaseModel):
    """Where the `self_knowledge` tools read this release's docs and source, and the public
    addresses their results name."""

    docs_url: str = Field(
        default="https://pymc-labs.github.io/daimon/",
        description="The public docs site that results name as the place to read more.",
    )
    repo_url: str = Field(
        default="https://github.com/pymc-labs/daimon",
        description="The source repository that results name, to clone for tests and history.",
    )
    docs_root: Path = Field(
        default_factory=lambda: Path("docs"),
        description="The docs/ directory in the image, relative to the working directory.",
    )
    source_root: Path = Field(
        default_factory=lambda: Path("."),
        description=(
            "The directory holding packages/, relative to the working directory. Only "
            "packages/ is read."
        ),
    )


_OWNER_NAME: Final = re.compile(r"[A-Za-z0-9][A-Za-z0-9_-]{0,99}/[A-Za-z0-9_.-]{1,100}")


class RepoMemorySettings(BaseModel):
    enabled: bool = Field(
        default=False,
        description=(
            "Set up native repository memory (its tools and the notes sent with each message) "
            "after a verified import. Once set up, the `repo_memory` feature turns it on or off "
            "(`DAIMON_FEATURES__REPO_MEMORY`)."
        ),
    )
    legacy_mcp_server_names: tuple[str, ...] = Field(
        default=(),
        description=(
            "Legacy MCP server names whose repo_memory_list and repo_memory_view tools "
            "are disabled in sessions when native repository memory is enabled. "
            "Set these before cutover so the agent sees one memory source."
        ),
    )
    reviewed_repositories: tuple[str, ...] = Field(
        default=(),
        description=(
            "GitHub repositories (`owner/name`, any capitals) whose reference notes are "
            "reviewed in Git: saving a `reference` memory for one is refused and the agent is "
            "told to open a pull request. Directives are saved as usual. A JSON array."
        ),
    )

    @field_validator("reviewed_repositories")
    @classmethod
    def _reviewed_names(cls, names: tuple[str, ...]) -> tuple[str, ...]:
        cleaned = tuple(name.strip() for name in names)
        for name in cleaned:
            repository = name.rpartition("/")[2]
            if (
                not _OWNER_NAME.fullmatch(name)
                or repository in (".", "..")
                or repository.casefold().endswith(".git")
            ):
                raise ValueError(
                    "Each reviewed repository must be written owner/name, "
                    "for example acme/notes: no URL, no .git ending."
                )
        return cleaned

    @field_validator("legacy_mcp_server_names")
    @classmethod
    def _legacy_names(cls, names: tuple[str, ...]) -> tuple[str, ...]:
        if "daimon-mcp" in names:
            raise ValueError("The native daimon-mcp server cannot be a legacy memory server.")
        return names

    @property
    def legacy_servers(self) -> tuple[str, ...]:
        """The legacy servers to step aside for, once native memory is set up."""
        return self.legacy_mcp_server_names if self.enabled else ()


def get_repo_memory_settings(settings: object) -> RepoMemorySettings:
    """The repository-memory setup; absent or undeclared settings are not set up.
    Whether it is on is the `repo_memory` feature."""
    value = getattr(settings, "repo_memory", None)
    return value if isinstance(value, RepoMemorySettings) else RepoMemorySettings()


class RetentionSettings(BaseModel):
    """How long the scheduler keeps operational records, in days. 0 keeps them forever.

    Conversation history (thread sessions, private chats, web threads, turn records
    and Daimon's journal copy) is the `conversation_retention` feature instead, so a
    workspace can shorten it. It is on at 1 year; `DAIMON_FEATURES__CONVERSATION_RETENTION=0`
    turns it off.
    """

    security_audit_days: int = Field(
        default=90,
        ge=0,
        description=(
            "Days to keep security audit events, secret share records past their expiry, "
            "the record of messages the agent posted and the record of files it delivered. "
            "An older file version kept for its Get version button stays until the tenant "
            "is deleted. "
            "The scheduler deletes older ones; `daimon audit prune` does the same for one "
            "tenant's audit events. Privacy erasure and tenant deletion still apply when this is 0."
        ),
    )
    admin_history_days: int = Field(
        default=90, ge=0, description="Days to keep the admin page audit and channel changes."
    )
    task_continuations_days: int = Field(
        default=30,
        ge=0,
        description="Days to keep a delivered, skipped or cancelled task continuation.",
    )
    job_output_days: int = Field(
        default=90,
        ge=0,
        description=(
            "Days to keep finished long jobs, and the output tails of finished background "
            "commands and routine runs."
        ),
    )
    access_requests_days: int = Field(
        default=90,
        ge=0,
        description="Days to keep credential and GitHub access requests once resolved or expired.",
    )
    deleted_threads_days: int = Field(
        default=30,
        ge=0,
        description="Days before a web thread the user deleted is removed for good.",
    )
    feedback_days: int = Field(
        default=365, ge=0, description="Days to keep message feedback and support request notes."
    )
    channel_names_days: int = Field(
        default=365,
        ge=0,
        description="Days to keep a channel's last known name after it was last seen.",
    )
    company_data_calls_days: int = Field(
        default=90,
        ge=0,
        description=(
            "Days to keep the record of calls to company-data servers: who called which tool, "
            "where, and how it ended."
        ),
    )
    archived_tenants_days: int = Field(
        default=30,
        ge=0,
        description=(
            "Days after a tenant is archived (its app uninstalled) before it is retired: its "
            "data, provider sessions, memory, vaults, skills, reports and notebooks are "
            "deleted, and only billing records and the balance stay. Reinstalling before "
            "then keeps everything."
        ),
    )


class Settings(BaseSettings):
    def __setattr__(self, name: str, value: object) -> None:
        if name == "mcp_identity" and self.__dict__:
            previous = self.__dict__.get("mcp_identity")
            previous_names = (
                previous.door_names
                if isinstance(previous, McpIdentitySettings)
                else frozenset[str]()
            )
            if previous_names != (
                value.door_names if isinstance(value, McpIdentitySettings) else frozenset()
            ):
                raise ValueError("door membership requires fresh settings")
        super().__setattr__(name, value)

    def __delattr__(self, name: str) -> None:
        if name == "mcp_identity" and self.mcp_identity.door_names:
            raise ValueError("door membership requires fresh settings")
        super().__delattr__(name)

    compute: ComputeSettings = Field(default_factory=ComputeSettings)
    evals: EvalsSettings = Field(default_factory=EvalsSettings)
    long_jobs: LongJobsSettings = Field(default_factory=LongJobsSettings)
    workflows: WorkflowsSettings = Field(
        default_factory=WorkflowsSettings,
        description="Workflow ceilings and webhook limits. See WorkflowsSettings.",
    )
    monitoring: MonitoringSettings = Field(default_factory=MonitoringSettings)
    ops_events: OpsEventsSettings = Field(default_factory=OpsEventsSettings)
    retention: RetentionSettings = Field(default_factory=RetentionSettings)
    security_audit_retention_days: int | None = Field(
        default=None,
        ge=0,
        description=(
            "Deprecated: use `DAIMON_RETENTION__SECURITY_AUDIT_DAYS`. When set, and that "
            "variable is not, it is used as the security audit retention."
        ),
    )
    completion_pings: dict[uuid.UUID, bool] = Field(
        default_factory=dict[uuid.UUID, bool],
        description=(
            "Per-tenant completion notification policy, keyed by tenant UUID. "
            "Discord and Slack acknowledge mentions independently of this setting and clear "
            "the acknowledgment when the turn settles. True adds a success check mark and "
            "posts the final answer as a fresh reply "
            "mentioning only the requester "
            "on Discord and Slack. On Teams it closes the status card and posts the answer "
            "fresh, mentioning the requester in channels (Teams bots cannot react). "
            "Missing/true pings; false preserves in-place delivery. "
            "Configure DAIMON_COMPLETION_PINGS as a JSON object."
        ),
    )
    budget_notices: dict[uuid.UUID, bool] = Field(
        default_factory=dict[uuid.UUID, bool],
        description=(
            "Per-tenant switch for the channel budget notice, keyed by tenant UUID. "
            "When a channel's budget is used up, the server admins "
            "get one DM per budget window on Discord, Slack and Teams. Missing/true sends it; "
            "false turns it off. Configure DAIMON_BUDGET_NOTICES as a JSON object."
        ),
    )
    direct_message_policies: dict[uuid.UUID, DirectMessagePolicy] = Field(
        default_factory=dict[uuid.UUID, DirectMessagePolicy],
        description=(
            "Per-tenant DM recipient policies keyed by tenant UUID (normalized at load; "
            "invalid keys rejected). Default is "
            "members (live membership required). Set mode=disabled to disable DMs, "
            "or mode=allowlist with recipient_ids to restrict delivery to listed "
            "members. Deprecated: checked with per-agent DM access on every path, the "
            "stricter wins; `daimon dm import-policies` copies it into stored access. "
            "Configure DAIMON_DIRECT_MESSAGE_POLICIES as a JSON object."
        ),
    )
    named_hold_retry_seconds: int = Field(
        default=60,
        ge=1,
        description=(
            "Seconds between held-mail delivery attempts. Each claim spends one of five "
            "attempts before any outside call; the count never goes down. Stopping or dying "
            "before the send still uses one. A stopped worker releases its claim for immediate "
            "retry, or stale recovery does if release is lost. Five unconfirmed claims end "
            "refused and listed; a final refusal is listed at once. Held mail stays unread; "
            "the person sees a notice or its failure. "
            "Configure DAIMON_NAMED_HOLD_RETRY_SECONDS."
        ),
    )
    table_rendering: dict[uuid.UUID, bool] = Field(
        default_factory=dict[uuid.UUID, bool],
        description=(
            "Per-tenant table rendering, keyed by tenant UUID. Discord renders final "
            "Markdown tables as PNG unless the tenant is set to false. Slack renders "
            "native tables only when set to true. Set DAIMON_TABLE_RENDERING to a JSON object."
        ),
    )
    database: DatabaseSettings
    anthropic: AnthropicSettings = Field(default_factory=AnthropicSettings)
    privacy_policy_url: HttpUrl = Field(
        default=HttpUrl("https://github.com/pymc-labs/daimon/blob/main/PRIVACY.md"),
        description=(
            "URL of the privacy policy, linked from the browser pages and the privacy "
            "panels' Policy button. "
            "Override via DAIMON_PRIVACY_POLICY_URL if you host your own policy page."
        ),
    )
    terms_url: HttpUrl | None = Field(
        default=None,
        description=(
            "URL of the terms page. Set DAIMON_TERMS_URL to show a Terms link beside "
            "the privacy policy in the browser pages and the privacy panels; unset, no "
            "Terms link appears."
        ),
    )
    privacy: PrivacySettings = Field(default_factory=PrivacySettings)
    cli: CLISettings = Field(default_factory=CLISettings)
    log: LogSettings = Field(default_factory=LogSettings)
    observability: ObservabilitySettings = Field(default_factory=ObservabilitySettings)
    ops: OpsSettings = Field(default_factory=OpsSettings)
    mcp: McpSettings = Field(default_factory=McpSettings)
    mcp_oauth: McpOAuthSettings = Field(default_factory=McpOAuthSettings)
    mcp_identity: McpIdentitySettings = Field(default_factory=McpIdentitySettings)
    hub: HubSettings = Field(default_factory=HubSettings)
    agent_identity: AgentIdentitySettings = Field(default_factory=AgentIdentitySettings)
    environment: EnvironmentSettings = Field(default_factory=EnvironmentSettings)
    allowed_workspaces: AllowedWorkspacesSettings = Field(
        default_factory=AllowedWorkspacesSettings,
        description="Workspaces that may be set up or brought back. See AllowedWorkspacesSettings.",
    )
    discord: DiscordSettings | None = None
    features: dict[str, str] = Field(
        default_factory=dict[str, str],
        description=(
            "Deployment defaults for features, one variable each: "
            "DAIMON_FEATURES__PROGRESS_PLANS=on. A value may end in :locked so no "
            "workspace, agent, channel or thread can change it; disabled is off:locked. "
            "An unknown feature stops startup. The docs site's features page lists them."
        ),
    )
    thread_participation: ThreadParticipationSettings = Field(
        default_factory=ThreadParticipationSettings,
        description="Replying in threads unprompted. See ThreadParticipationSettings.",
    )
    progress_plans: ProgressPlansSettings = Field(
        default_factory=ProgressPlansSettings,
        description="The agent's plan on the working card. See ProgressPlansSettings.",
    )
    mcp_context: McpContextSettings = Field(
        default_factory=McpContextSettings,
        description="Context from connected MCP servers on each chat turn. See McpContextSettings.",
    )
    slack: SlackSettings | None = None
    teams: TeamsSettings | None = None
    web: WebSettings | None = None
    github: GithubSettings = Field(default_factory=GithubSettings)
    github_app: GithubAppSettings = Field(default_factory=GithubAppSettings)
    github_reviews: GithubReviewsSettings = Field(default_factory=GithubReviewsSettings)
    repo_memory: RepoMemorySettings = Field(default_factory=RepoMemorySettings)
    self_knowledge: SelfKnowledgeSettings = Field(default_factory=SelfKnowledgeSettings)
    microsoft_accounts: MicrosoftAccountsSettings = Field(default_factory=MicrosoftAccountsSettings)
    crypto: CryptoSettings = Field(default_factory=CryptoSettings)
    credentials: CredentialsSettings = Field(default_factory=CredentialsSettings)
    selfhosted: SelfHostedSettings = Field(default_factory=SelfHostedSettings)
    gemini: GeminiSettings = Field(default_factory=GeminiSettings)
    channel_openai_project: str | None = Field(
        default=None,
        pattern=r"^\S+$",
        description=(
            "OpenAI project id (proj_...) that DAIMON_CHANNEL_OPENAI_KEY belongs to. When set, "
            "side calls and the GPT turns of workspaces without a runtime-file row name this "
            "project (the OpenAI-Project header), so a key from another project is refused; "
            "those workspaces get their GPT environment in it, and their open GPT threads "
            "continue in a fresh session there. Runtime-file rows keep their own project. "
            "Unset, calls go to the key's default project, as before."
        ),
    )
    notebook: NotebookSettings = Field(default_factory=NotebookSettings)
    report_host: ReportHostSettings = Field(default_factory=ReportHostSettings)
    sentry: SentrySettings = Field(default_factory=SentrySettings)
    billing: BillingSettings = Field(default_factory=BillingSettings)
    provider_daily_ceiling_usd: ProviderDailyCeilingSettings = Field(
        default_factory=ProviderDailyCeilingSettings
    )
    support: SupportSettings = Field(default_factory=SupportSettings)
    turn: TurnSettings = Field(default_factory=TurnSettings)
    provider_limits: ProviderLimitsSettings = Field(default_factory=ProviderLimitsSettings)
    thread_naming: ThreadNamingSettings = Field(default_factory=ThreadNamingSettings)
    outbound: OutboundSettings = Field(default_factory=OutboundSettings)
    turn_queue: TurnQueueSettings = Field(default_factory=TurnQueueSettings)
    watches: WatchesSettings = Field(default_factory=WatchesSettings)
    private_channel_messages: PrivateChannelMessagesSettings = Field(
        default_factory=PrivateChannelMessagesSettings
    )
    tool_safety: ToolSafetyPolicy = Field(
        default_factory=ToolSafetyPolicy,
        description=(
            "Read/write classes and confirmation for attached third-party MCP tools. "
            "See ToolSafetyPolicy."
        ),
    )
    artifacts: ArtifactsSettings | None = Field(
        default=None,
        description=(
            "Optional private S3-compatible or Azure Blob store for signed chart links. "
            "Bounded image embeds still run when this is unset."
        ),
    )
    artifact_pages: ArtifactPagesSettings = Field(default_factory=ArtifactPagesSettings)
    defaults_root: Path = Field(
        default_factory=lambda: Path("defaults"),
        description=(
            "Filesystem path to the seeded defaults/ directory consumed by "
            "daimon.core.defaults.apply.apply_defaults. Default Path('defaults') "
            "is relative to the process cwd — works for in-repo dev (repo "
            "root) and the deployed container layout (working dir contains "
            "defaults/ at root). Single source of truth shared by the "
            "scheduler, Discord/Slack adapters, CLI session bootstrap, and "
            "MCP routine tools. Do NOT add adapter-local defaults_root "
            "fields — they invite drift."
        ),
    )

    def microsoft_accounts_missing(self) -> tuple[str, ...]:
        """Settings Connect Microsoft still needs; empty when it is on or wholly unset.

        A partial setup leaves the feature off with one startup warning rather
        than failing every service, like the other optional integrations.
        """
        ms = self.microsoft_accounts
        if not ms.touched:
            return ()
        wanted = (
            ("DAIMON_MICROSOFT_ACCOUNTS__CLIENT_ID", ms.client_id is not None),
            ("DAIMON_MICROSOFT_ACCOUNTS__CLIENT_SECRET", ms.client_secret is not None),
            ("DAIMON_MICROSOFT_ACCOUNTS__TENANT_ID", ms.tenant_id is not None),
            ("DAIMON_CRYPTO__KEYS", bool(self.crypto.keys)),
            ("DAIMON_MCP__PUBLIC_URL", self.mcp.public_url is not None),
        )
        return tuple(name for name, present in wanted if not present)

    @property
    def configured_features(self) -> frozenset[SettingsFeature]:
        """Optional features set up here; a default skill can require one (`SkillRef.requires`).

        Microsoft accounts count on `configured` alone, as for `microsoft_send`.
        """
        return (
            frozenset({"microsoft_accounts"}) if self.microsoft_accounts.configured else frozenset()
        )

    @property
    def microsoft_accounts_enabled(self) -> bool:
        """Whether the MCP server offers Connect Microsoft and the `microsoft_*` tools.

        Turn processes ask before `microsoft_send` on `configured` alone, so
        they need no crypto keys or public URL to agree.
        """
        return self.microsoft_accounts.touched and not self.microsoft_accounts_missing()

    @field_validator("features")
    @classmethod
    def _features_are_registered(cls, value: dict[str, str]) -> dict[str, str]:
        return _registered_features(value)

    @field_validator("channel_openai_project", mode="before")
    @classmethod
    def _blank_openai_project_is_unset(cls, value: object) -> object:
        # An empty value is how compose passes an unset variable: unset, not a project.
        return None if isinstance(value, str) and not value.strip() else value

    @model_validator(mode="before")
    @classmethod
    def _drop_removed_fields(cls, values: object) -> object:
        """A removed field or block left in the environment is ignored with a warning, not
        fatal."""
        if not isinstance(values, dict):
            return values
        return without_removed_blocks(
            without_removed_fields(cast("dict[str, object]", values)), os.environ
        )

    @model_validator(mode="after")
    def _legacy_audit_retention(self) -> Settings:
        """`DAIMON_SECURITY_AUDIT_RETENTION_DAYS` still sets the audit retention."""
        legacy = self.security_audit_retention_days
        if legacy is not None and "security_audit_days" not in self.retention.model_fields_set:
            self.retention = self.retention.model_copy(update={"security_audit_days": legacy})
        return self

    @model_validator(mode="after")
    def _tool_safety_feature(self) -> Settings:
        """`DAIMON_FEATURES__TOOL_SAFETY` sets the policy every tool-safety reader holds."""
        was_set = "enabled" in self.tool_safety.model_fields_set
        if (raw := self.features.get("tool_safety")) is not None:
            enabled = parse_deployment("tool_safety", raw)[0] == "on"
        elif was_set:
            return self
        else:
            enabled = FEATURES["tool_safety"].default == "on"
        policy = self.tool_safety.model_copy(update={"enabled": enabled})
        if not was_set and raw is None:
            policy.__pydantic_fields_set__.discard("enabled")  # a default, not an operator value
        self.tool_safety = policy
        return self

    @model_validator(mode="after")
    def _artifact_pages_listed(self) -> Settings:
        """A shared content host shares storage and cookies across pages, and an org domain
        makes people members of workspaces: both only for workspaces named one by one."""
        pages = self.artifact_pages
        if self.web is not None and self.web.artifact_content_shared_host and not pages.listed:
            raise ValueError(
                "DAIMON_WEB__ARTIFACT_CONTENT_SHARED_HOST needs "
                "DAIMON_ARTIFACT_PAGES__WORKSPACES to list workspaces, not `*`"
            )
        if pages.org_domains and (
            not pages.listed or self.web is None or self.web.artifact_site_url is None
        ):
            raise ValueError(
                "DAIMON_ARTIFACT_PAGES__ORG_DOMAINS needs DAIMON_WEB__ARTIFACT_SITE_URL and "
                "DAIMON_ARTIFACT_PAGES__WORKSPACES to list workspaces, not `*`"
            )
        return self

    @model_validator(mode="after")
    def _relay_polls_name_this_deployment(self) -> Settings:
        """A relay poll sends Daimon's own credential, so its URL must be this relay's."""
        from daimon.core.mcp_identity import relay_server_name

        public_url = self.mcp.public_url
        for entry in self.watches.pollable_tools:
            if (
                entry.credential == "relay"
                and public_url is not None
                and relay_server_name(entry.server, str(public_url)) is None
            ):
                raise ValueError(
                    "DAIMON_WATCHES__POLLABLE_TOOLS: a relay entry's server must be "
                    "<MCP public URL root>/mcp-identity/<name>"
                )
        return self

    model_config = SettingsConfigDict(
        env_prefix="DAIMON_",
        env_nested_delimiter="__",
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
        # Validation errors must never echo a raw value (crypto keys, API keys).
        hide_input_in_errors=True,
    )


def serves_discord_guild(settings: Settings, guild_id: int) -> bool:
    """Whether this deployment serves the guild. Non-production serves only configured ones."""
    name = settings.environment.name
    if not isinstance(name, str) or not name:  # pyright: ignore[reportUnnecessaryIsInstance]
        return True
    return settings.discord is not None and guild_id in settings.discord.command_guild_ids


def load_settings(*, _env_file: str | None = ".env") -> Settings:
    """Construct a `Settings` from the live process env + optional `.env` file.

    `_env_file` exists to give tests a way to disable `.env` loading
    (`_env_file=None`) so they only see `monkeypatch.setenv` values.
    """
    settings = Settings(_env_file=_env_file)  # pyright: ignore[reportCallIssue]
    if settings.turn.channel_backends:
        from daimon.core.turn.runtime_manifest import validate_configured_runtime_manifest

        validate_configured_runtime_manifest()
    return settings


class AnthropicEnvSettings(BaseSettings):
    """Only `DAIMON_ANTHROPIC__*`, for the provider default handed no `Settings`."""

    anthropic: AnthropicSettings = Field(default_factory=AnthropicSettings)

    model_config = SettingsConfigDict(
        env_prefix="DAIMON_",
        env_nested_delimiter="__",
        env_file=".env",
        extra="ignore",
        hide_input_in_errors=True,
    )


def _registered_features(value: dict[str, str]) -> dict[str, str]:
    features = {deployment_key(key): raw for key, raw in without_removed_features(value).items()}
    for key, raw in features.items():
        parse_deployment(key, raw)
    return features


class FeatureEnvSettings(BaseSettings):
    """Only `DAIMON_FEATURES__*`, for a feature writer handed no `Settings`."""

    features: dict[str, str] = Field(default_factory=dict[str, str])

    @field_validator("features")
    @classmethod
    def _features_are_registered(cls, value: dict[str, str]) -> dict[str, str]:
        return _registered_features(value)

    model_config = SettingsConfigDict(
        env_prefix="DAIMON_",
        env_nested_delimiter="__",
        env_file=".env",
        extra="ignore",
        hide_input_in_errors=True,
    )


class ArtifactPagesEnvSettings(BaseSettings):
    """Only `DAIMON_ARTIFACT_PAGES__*`, for a reader handed no `Settings`."""

    artifact_pages: ArtifactPagesSettings = Field(default_factory=ArtifactPagesSettings)

    model_config = SettingsConfigDict(
        env_prefix="DAIMON_",
        env_nested_delimiter="__",
        env_file=".env",
        extra="ignore",
        hide_input_in_errors=True,
    )


class GithubReviewsEnvSettings(BaseSettings):
    """Only `DAIMON_GITHUB_REVIEWS__*`, for a reader handed no `Settings`."""

    github_reviews: GithubReviewsSettings = Field(default_factory=GithubReviewsSettings)

    model_config = SettingsConfigDict(
        env_prefix="DAIMON_",
        env_nested_delimiter="__",
        env_file=".env",
        extra="ignore",
        hide_input_in_errors=True,
    )


class SelfHostedEnvSettings(BaseSettings):
    """Only `DAIMON_SELFHOSTED__*`: a team's harness is looked up where no `Settings` is, and
    its token is read from the process environment too."""

    selfhosted: SelfHostedSettings = Field(default_factory=SelfHostedSettings)

    model_config = SettingsConfigDict(
        env_prefix="DAIMON_",
        env_nested_delimiter="__",
        env_file=".env",
        extra="ignore",
        hide_input_in_errors=True,
    )


class _DatabaseRoleSettings(BaseModel):
    apply_role_timeouts: bool = False


class _DatabaseRoleSettingsSource(BaseSettings):
    """Database timeout toggle for entry points without full app settings."""

    database: _DatabaseRoleSettings = Field(default_factory=_DatabaseRoleSettings)
    model_config = SettingsConfigDict(
        env_prefix="DAIMON_",
        env_nested_delimiter="__",
        env_file=".env",
        extra="ignore",
        hide_input_in_errors=True,
    )


def load_database_role_timeouts() -> bool:
    return _DatabaseRoleSettingsSource().database.apply_role_timeouts


class _CryptoSettingsSource(BaseSettings):
    """Crypto-only settings for migrations and standalone store sessions."""

    crypto: CryptoSettings = Field(default_factory=CryptoSettings)
    model_config = SettingsConfigDict(
        env_prefix="DAIMON_",
        env_nested_delimiter="__",
        env_file=".env",
        extra="ignore",
        hide_input_in_errors=True,
    )


def load_crypto_settings() -> CryptoSettings:
    """Load keys without requiring unrelated API or database configuration."""
    return _CryptoSettingsSource().crypto


class _TurnSettingsSource(BaseSettings):
    """Turn-only settings for callers that already own their SDK client."""

    turn: TurnSettings = Field(default_factory=TurnSettings)
    model_config = SettingsConfigDict(
        env_prefix="DAIMON_",
        env_nested_delimiter="__",
        env_file=".env",
        extra="ignore",
        hide_input_in_errors=True,
    )


def load_turn_settings(*, _env_file: str | None = ".env") -> TurnSettings:
    """Read the same turn flag without unrelated API/database configuration."""
    turn = _TurnSettingsSource(_env_file=_env_file).turn  # pyright: ignore[reportCallIssue]
    if turn.channel_backends:
        from daimon.core.turn.runtime_manifest import validate_configured_runtime_manifest

        validate_configured_runtime_manifest()
    return turn


class _WatchesSettingsSource(BaseSettings):
    watches: WatchesSettings = Field(default_factory=WatchesSettings)
    model_config = SettingsConfigDict(
        env_prefix="DAIMON_", env_nested_delimiter="__", extra="ignore", hide_input_in_errors=True
    )


def load_watches_settings() -> WatchesSettings:
    """Read the producer gate without loading unrelated credentials or local dotenv files."""
    return _WatchesSettingsSource().watches
