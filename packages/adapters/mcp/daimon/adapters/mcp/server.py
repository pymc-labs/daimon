"""daimon-mcp ASGI factory.

Production deployment:
    uvicorn daimon.adapters.mcp.server:create_mcp_app --factory --port 8765

Factory validates required settings at boot. Tests swap in collaborators
individually via kwargs and the factory skips the env-var validation for
any collaborator the caller supplied.
"""

from __future__ import annotations

# pyright: reportMissingImports=false, reportUnknownVariableType=false, reportUnknownParameterType=false, reportUnknownArgumentType=false
import tempfile
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import asynccontextmanager, nullcontext
from datetime import UTC, datetime, timedelta
from functools import partial
from importlib import import_module
from pathlib import Path
from typing import TYPE_CHECKING
from urllib.parse import parse_qs, urlsplit

import httpx
import structlog
from anthropic import AsyncAnthropic, DefaultAsyncHttpxClient
from daimon.adapters.mcp.auth.verifier import DaimonJWTVerifier, agent_converted_from
from daimon.adapters.mcp.bundles import build_bundles_route
from daimon.adapters.mcp.checkout import billing_cancel, billing_success, build_checkout_route
from daimon.adapters.mcp.coding_key_claim import build_coding_key_claim_route
from daimon.adapters.mcp.eval_mcp import (
    EVAL_MCP_ROUTE,
    EVAL_WORLD_TAG,
    build_eval_mcp_route,
)
from daimon.adapters.mcp.helper_folder_route import build_helper_folder_route
from daimon.adapters.mcp.hub.app import mount_hub_apps
from daimon.adapters.mcp.middleware.call_origin import CallOriginMiddleware
from daimon.adapters.mcp.middleware.capability_gate import CapabilityGateMiddleware
from daimon.adapters.mcp.middleware.content_free_request import ContentFreeRequest
from daimon.adapters.mcp.middleware.content_free_tool_reply import ContentFreeFastMCP
from daimon.adapters.mcp.middleware.door_refusal import DoorRefusalMiddleware
from daimon.adapters.mcp.middleware.eval_world import EvalWorldMiddleware
from daimon.adapters.mcp.middleware.harness_call import HarnessCallMiddleware
from daimon.adapters.mcp.middleware.ma_errors import MaErrorMiddleware
from daimon.adapters.mcp.middleware.mcp_identity import (
    ClaimResolver,
    IdentityMiddleware,
    production_agent_id_resolver,
    production_internal_resolver,
    production_is_admin_resolver,
    production_role_resolver,
    production_subject_resolver,
    production_tenant_resolver,
)
from daimon.adapters.mcp.middleware.protocol_era import HandshakeEraOnlyMiddleware
from daimon.adapters.mcp.middleware.session_header import StripSessionIdMiddleware
from daimon.adapters.mcp.oauth_github import build_oauth_github_routes
from daimon.adapters.mcp.oauth_github_personal import build_personal_link_routes
from daimon.adapters.mcp.oauth_mcp import build_oauth_mcp_routes
from daimon.adapters.mcp.oauth_microsoft import build_oauth_microsoft_routes
from daimon.adapters.mcp.oauth_slack import build_oauth_slack_routes
from daimon.adapters.mcp.runtime import McpRuntime
from daimon.adapters.mcp.search_transform import AgentChatAwareBM25SearchTransform
from daimon.adapters.mcp.skill_files import build_skill_files_route
from daimon.adapters.mcp.slack_http import SlackHttpSession
from daimon.adapters.mcp.staged import mount_staged_routes, register_staged_tools
from daimon.adapters.mcp.tool_titles import ToolTitles
from daimon.adapters.mcp.tools import (
    agent_chat,
    agents,
    compute,
    environments,
    long_jobs,
    routines,
    self_edit,
    sessions,
    skills,
    time,
    vault,
)
from daimon.adapters.mcp.tools import (
    eval_world as eval_world_tools,
)
from daimon.adapters.mcp.tools._call_place import routine_privacy
from daimon.adapters.mcp.tools.admins import register_admin_tools
from daimon.adapters.mcp.tools.agent_coding_keys import register_agent_coding_key_tools
from daimon.adapters.mcp.tools.agent_edits import register_agent_edit_tools
from daimon.adapters.mcp.tools.agent_memory import register_agent_memory_tools
from daimon.adapters.mcp.tools.agent_removal import register_agent_removal_tools
from daimon.adapters.mcp.tools.agent_tool_rules import register_agent_tool_rule_tools
from daimon.adapters.mcp.tools.allowances import register_allowance_tools
from daimon.adapters.mcp.tools.artifacts import register_artifact_tools
from daimon.adapters.mcp.tools.audit_log import register_audit_log_tools
from daimon.adapters.mcp.tools.away import register_away_tools
from daimon.adapters.mcp.tools.channel_budgets import register_channel_budget_tools
from daimon.adapters.mcp.tools.channel_copies import register_channel_copy_tools
from daimon.adapters.mcp.tools.channel_environments import register_channel_environment_tools
from daimon.adapters.mcp.tools.channel_rules import register_channel_rule_tools
from daimon.adapters.mcp.tools.channel_skills import register_channel_skill_tools
from daimon.adapters.mcp.tools.channels import register_channel_tools
from daimon.adapters.mcp.tools.cli_token import register_cli_token_tool
from daimon.adapters.mcp.tools.connection_forms import register_connection_form_tools
from daimon.adapters.mcp.tools.connection_messages import register_connection_message_tools
from daimon.adapters.mcp.tools.connection_use import register_connection_use_tools
from daimon.adapters.mcp.tools.connections import register_connection_chat_tools
from daimon.adapters.mcp.tools.credential_requests import register_credential_request_tools
from daimon.adapters.mcp.tools.credit_reports import register_credit_report_tools
from daimon.adapters.mcp.tools.github_app import register_github_app_tools
from daimon.adapters.mcp.tools.github_connect import register_github_connect_tools
from daimon.adapters.mcp.tools.github_remove_repo import register_github_remove_repo_tools
from daimon.adapters.mcp.tools.github_requests import register_github_request_tools
from daimon.adapters.mcp.tools.github_working_repo import register_github_working_repo_tools
from daimon.adapters.mcp.tools.helpers import register_helper_tools
from daimon.adapters.mcp.tools.here import register_here_tools
from daimon.adapters.mcp.tools.host_web_fetch import register_host_web_fetch_tool
from daimon.adapters.mcp.tools.lead_intake import register_lead_intake_tools
from daimon.adapters.mcp.tools.media import register_media_tools, register_upload_tool
from daimon.adapters.mcp.tools.microsoft._access import MicrosoftGraph
from daimon.adapters.mcp.tools.microsoft.register import register_microsoft_tools
from daimon.adapters.mcp.tools.models import register_model_tools
from daimon.adapters.mcp.tools.monitored_activity import register_monitored_activity_tools
from daimon.adapters.mcp.tools.my_data import register_my_data_tools
from daimon.adapters.mcp.tools.never_tag import register_never_tag_tools
from daimon.adapters.mcp.tools.notebook import register_notebook_tools
from daimon.adapters.mcp.tools.operator_token_renew import register_operator_token_renew_tools
from daimon.adapters.mcp.tools.ops_issues import register_ops_issues_tools
from daimon.adapters.mcp.tools.own_tidy import register_own_tidy_tools
from daimon.adapters.mcp.tools.progress_plans import register_progress_plan_tools
from daimon.adapters.mcp.tools.promo_codes import register_promo_code_tools
from daimon.adapters.mcp.tools.promo_issuing import register_promo_issuing_tools
from daimon.adapters.mcp.tools.propagation import register_propagation_tools
from daimon.adapters.mcp.tools.publish import register_publish_tools
from daimon.adapters.mcp.tools.repo_memory import register_repo_memory_tools
from daimon.adapters.mcp.tools.routine_run import register_routine_run_tool
from daimon.adapters.mcp.tools.schedules import register_schedule_tools
from daimon.adapters.mcp.tools.scope_settings import register_scope_settings_tools
from daimon.adapters.mcp.tools.secret_shares import register_secret_share_tools
from daimon.adapters.mcp.tools.self_knowledge import register_self_knowledge_tools
from daimon.adapters.mcp.tools.server_skills import register_server_skill_tools
from daimon.adapters.mcp.tools.setup_target import register_setup_target_tools
from daimon.adapters.mcp.tools.skill_library_edits import register_skill_library_edit_tools
from daimon.adapters.mcp.tools.skill_loading import register_skill_loading_tools
from daimon.adapters.mcp.tools.skill_uploads import register_skill_upload_tools
from daimon.adapters.mcp.tools.support import register_support_tools
from daimon.adapters.mcp.tools.task_continuity import register_task_continuity_tools
from daimon.adapters.mcp.tools.teams._client import build_teams_client
from daimon.adapters.mcp.tools.tenant_summary import register_tenant_summary_tools
from daimon.adapters.mcp.tools.thread_model import register_thread_model_tools
from daimon.adapters.mcp.tools.thread_overrides import register_thread_override_tools
from daimon.adapters.mcp.tools.tidy import register_tidy_tools
from daimon.adapters.mcp.tools.timers import register_timer_tools
from daimon.adapters.mcp.tools.tool_usage import register_tool_usage
from daimon.adapters.mcp.tools.web_invites import register_web_invite_tools
from daimon.adapters.mcp.tools.web_people import register_web_people_tools
from daimon.adapters.mcp.tools.web_workspace_settings import (
    register_web_workspace_settings_tool,
)
from daimon.adapters.mcp.tools.wizard import register_wizard_tools
from daimon.adapters.mcp.tools.workflow_step import register_workflow_step_tools
from daimon.adapters.mcp.tools.workflows import register_workflow_tools
from daimon.adapters.mcp.uploads import build_helper_files_route, build_upload_route
from daimon.adapters.mcp.web_shell import CSS_SHA256, STATIC_DIR, configure_environment_label
from daimon.adapters.mcp.webhooks import build_github_webhook, build_stripe_webhook
from daimon.core.agent_editing import AgentEditDeps
from daimon.core.artifacts.s3 import build_artifact_store
from daimon.core.billing import BillingConfig, load_billing_config
from daimon.core.company_data_calls import CallLog
from daimon.core.config import Settings, load_settings
from daimon.core.connections import declared
from daimon.core.connections.deps import build as build_connection_deps
from daimon.core.connections.move_sweep import open_data_servers
from daimon.core.constants import MA_MAX_RETRIES
from daimon.core.db import (
    build_engine,
    build_session_factory,
    build_writer_engine,
    ensure_database_migrated,
)
from daimon.core.defaults.loader import parse_deployment_default
from daimon.core.door_registration import door_declaration_digests
from daimon.core.errors import BootstrapError
from daimon.core.evals.world.dispatch import FakeWorld
from daimon.core.evals.world.simulator import ModelSimulator
from daimon.core.github_credentials import build_multifernet
from daimon.core.host_memory import HOST_MEMORY_TAG
from daimon.core.host_web_fetch import HOST_WEB_FETCH_TAG, PINNED_HOST_TOOLS
from daimon.core.logging_setup import configure_logging, mark_shutting_down
from daimon.core.mcp_identity import identity_signer
from daimon.core.mcp_tool_call import pinned_http_client
from daimon.core.notebooks._rate_limit import RateLimiter
from daimon.core.observability import init_sentry
from daimon.core.operator_tokens import scope_tag
from daimon.core.ops_events import drain_ops_events
from daimon.core.runtime_health import current_turn_counts, runtime_health
from daimon.core.skills.rate_limit import SkillsRateLimitedTransport
from daimon.core.stores.agent_avatars import get_avatar_by_token
from daimon.core.tool_titles import DAIMON_TOOL_TITLES
from daimon.core.workflows.agent_step import running_step_tools
from fastmcp import FastMCP
from fastmcp.server.auth.auth import TokenVerifier
from fastmcp.server.transforms import Visibility
from fastmcp.server.transforms.search.base import serialize_tools_for_output_markdown
from google import genai
from key_value.aio.stores.memory import MemoryStore
from sentry_sdk.integrations.starlette import StarletteIntegration
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from starlette.exceptions import HTTPException
from starlette.middleware import Middleware
from starlette.requests import Request
from starlette.responses import FileResponse, PlainTextResponse, Response
from starlette.routing import Route
from starlette.staticfiles import StaticFiles
from starlette.types import Scope

if TYPE_CHECKING:
    from stripe._http_client import HTTPClient as StripeHTTPClient

log = structlog.get_logger(__name__)

_MIN_SECRET_BYTES = 32
# Far above the requests in flight at once; only its own request reads an entry.
_MAX_STATE_ENTRIES = 10_000

log = structlog.get_logger()


def _validate_settings(
    settings: Settings,
    *,
    skip_auth: bool,
) -> None:
    if not skip_auth:
        if settings.mcp.jwt_secret is None:
            raise BootstrapError("DAIMON_MCP__JWT_SECRET is required to run daimon-mcp")
        secret = settings.mcp.jwt_secret.get_secret_value()
        if len(secret.encode()) < _MIN_SECRET_BYTES:
            raise BootstrapError(
                f"DAIMON_MCP__JWT_SECRET must be at least {_MIN_SECRET_BYTES} bytes "
                f"(PyJWT HS256 InsecureKeyLengthWarning threshold)"
            )
    if settings.mcp.public_url is None:
        raise BootstrapError(
            "DAIMON_MCP__PUBLIC_URL is required — use the URL MA will dial, "
            "e.g. https://daimon-mcp.example.com/mcp"
        )
    if settings.mcp_identity.needs_signing_key and settings.mcp_identity.signing_key is None:
        raise BootstrapError(
            "DAIMON_MCP_IDENTITY__SIGNING_KEY is required on the MCP service "
            "when DAIMON_MCP_IDENTITY__SERVERS has a signed server"
        )
    missing = [
        server.name
        for server in settings.mcp_identity.ordinary_servers
        if server.auth == "bearer" and server.name not in settings.mcp_identity.bearers
    ]
    if missing:
        raise BootstrapError(
            f"DAIMON_MCP_IDENTITY__BEARERS needs a key for bearer servers: {', '.join(missing)}"
        )


async def _healthz(_req: Request) -> PlainTextResponse:
    return PlainTextResponse("ok")


def _build_readyz(
    sessionmaker: async_sessionmaker[AsyncSession],
) -> Callable[[Request], Awaitable[PlainTextResponse]]:
    async def readyz(_req: Request) -> PlainTextResponse:
        async with sessionmaker() as s:
            await s.execute(text("SELECT 1"))
        return PlainTextResponse("ready")

    return readyz


def _build_avatar_route(
    sessionmaker: async_sessionmaker[AsyncSession],
) -> Callable[[Request], Awaitable[Response]]:
    async def avatar(req: Request) -> Response:
        token = req.path_params["token"]
        sha12 = req.path_params["sha12"]
        size_arg = req.query_params.get("size")
        if size_arg is not None and size_arg not in ("128", "512"):
            return Response(status_code=400)
        size = int(size_arg) if size_arg is not None else None
        async with sessionmaker() as session:
            png = await get_avatar_by_token(session, token=token, sha12=sha12, size=size)
        if png is None:
            return Response(status_code=404)
        return Response(
            png,
            media_type="image/png",
            headers={"Cache-Control": "public, max-age=31536000, immutable"},
        )

    return avatar


async def _web_face(_req: Request) -> FileResponse:
    """Serve the packaged face, sourced once from assets/daimon-face.png."""
    return FileResponse(
        STATIC_DIR / "daimon-face.png",
        media_type="image/png",
        headers={
            "Cache-Control": "public, max-age=86400",
            "X-Content-Type-Options": "nosniff",
        },
    )


class _WebStaticFiles(StaticFiles):
    """Cache CSS by its content hash; refresh unversioned assets daily."""

    async def get_response(self, path: str, scope: Scope) -> Response:
        try:
            response = await super().get_response(path, scope)
        except HTTPException as exc:
            if exc.status_code != 404:
                raise
            return Response(
                status_code=404,
                headers={"Cache-Control": "no-cache", "X-Content-Type-Options": "nosniff"},
            )
        if response.status_code in (200, 304):
            versions = parse_qs(scope.get("query_string", b""))
            if path == "web.css" and versions.get(b"v") == [CSS_SHA256.encode()]:
                response.headers["Cache-Control"] = "public, max-age=31536000, immutable"
            elif path == "web.css":
                response.headers["Cache-Control"] = "no-cache"
            else:
                response.headers["Cache-Control"] = "public, max-age=86400"
        response.headers["X-Content-Type-Options"] = "nosniff"
        return response


def create_mcp_app(
    *,
    settings: Settings | None = None,
    sessionmaker: async_sessionmaker[AsyncSession] | None = None,
    call_log: CallLog | None = None,
    auth: TokenVerifier | None = None,
    subject_resolver: ClaimResolver | None = None,
    tenant_resolver: ClaimResolver | None = None,
    role_resolver: ClaimResolver | None = None,
    agent_id_resolver: ClaimResolver | None = None,
    is_admin_resolver: ClaimResolver | None = None,
    internal_resolver: ClaimResolver | None = None,
    anthropic: AsyncAnthropic | None = None,
    billing_config: BillingConfig | None = None,
    stripe_http_client: StripeHTTPClient | None = None,
) -> ContentFreeRequest:
    """ASGI app factory.

    Production: all kwargs None → load_settings(), construct DaimonJWTVerifier
    + sessionmaker, install production subject_resolver.
    Tests: supply whichever collaborators they want to override. When injecting
    a request sessionmaker, supply a separate call log to exercise usage writes.

    When `auth` is supplied (tests using StaticTokenVerifier) the JWT_SECRET
    validation is skipped; PUBLIC_URL is still enforced because
    `ensure_mcp_vault` needs it on the session-create side.
    """
    # A switch preview's first use imports the OpenAI SDK: seconds of CPU on the
    # event loop, stalling every request. Paid here, at startup, instead.
    import_module("mux.drivers.openai")
    effective_settings = settings or load_settings()
    # The JSON chain and stdlib redaction before the first log line (uvicorn
    # has configured its loggers by the time it calls this factory); without
    # it structlog's dev renderer prints rich tracebacks with frame locals.
    configure_logging(effective_settings.log.level, process="mcp")
    sentry_dsn = (
        effective_settings.sentry.dsn.get_secret_value() if effective_settings.sentry.dsn else None
    )
    init_sentry(
        dsn=sentry_dsn,
        environment=effective_settings.sentry.environment,
        process="mcp",
        release=None,
        traces_sample_rate=effective_settings.sentry.traces_sample_rate,
        integrations=[StarletteIntegration()],
    )
    _validate_settings(effective_settings, skip_auth=auth is not None)
    log.info(
        "door.declaration", receivers=door_declaration_digests(effective_settings.mcp_identity)
    )
    signer = identity_signer(effective_settings.mcp_identity)
    configure_environment_label(
        name=effective_settings.environment.name, label=effective_settings.environment.label
    )

    effective_sessionmaker = sessionmaker
    engine = None
    if effective_sessionmaker is None:
        engine = build_engine(
            str(effective_settings.database.url),
            pool_size=effective_settings.database.pool_size,
            max_overflow=effective_settings.database.max_overflow,
            pool_timeout=effective_settings.database.pool_timeout,
            role="app",
            apply_role_timeouts=effective_settings.database.apply_role_timeouts,
        )
        effective_sessionmaker = build_session_factory(
            engine,
            crypto_keys=tuple(k.get_secret_value() for k in effective_settings.crypto.keys),
            allow_plaintext=effective_settings.crypto.allow_plaintext,
        )
    # Calls to data servers are recorded over their own connection, after the answer.
    calls_engine = None
    if call_log is None and engine is not None and effective_settings.mcp_identity.doors:
        calls_engine = build_writer_engine(
            str(effective_settings.database.url),
            apply_role_timeouts=effective_settings.database.apply_role_timeouts,
        )
    calls = call_log or CallLog(
        async_sessionmaker(calls_engine, expire_on_commit=False)
        if calls_engine is not None
        else None
    )

    fernet = (
        build_multifernet(tuple(k.get_secret_value() for k in effective_settings.crypto.keys))
        if effective_settings.crypto.keys
        else None
    )
    teams_client = (
        build_teams_client(effective_settings.teams)
        if effective_settings.teams is not None
        else None
    )
    slack_http = SlackHttpSession()
    # Teams members' own Microsoft 365: the Entra app, the crypto keys its
    # refresh tokens are stored under, and the public root its callback uses.
    microsoft = (
        MicrosoftGraph(
            config=effective_settings.microsoft_accounts,
            fernet=fernet,
            session_factory=effective_sessionmaker,
        )
        if effective_settings.microsoft_accounts_enabled and fernet is not None
        else None
    )

    effective_resolver = subject_resolver or production_subject_resolver
    effective_tenant_resolver = tenant_resolver or production_tenant_resolver
    effective_role_resolver = role_resolver or production_role_resolver
    effective_agent_id_resolver = agent_id_resolver or production_agent_id_resolver
    effective_is_admin_resolver = is_admin_resolver or production_is_admin_resolver
    effective_internal_resolver = internal_resolver or production_internal_resolver

    effective_anthropic = anthropic
    if effective_anthropic is None:
        # This client drives real turns (start_turn/continue_turn), so it
        # needs the same retry budget every other adapter runtime passes --
        # the SDK's own default of 2 is not enough to ride out a sustained
        # provider overage (see MA_MAX_RETRIES's docstring).
        effective_anthropic = AsyncAnthropic(
            api_key=effective_settings.anthropic.resolved_api_key(),
            max_retries=MA_MAX_RETRIES,
            http_client=DefaultAsyncHttpxClient(
                transport=SkillsRateLimitedTransport(
                    effective_settings.anthropic.skills_requests_per_minute
                )
            ),
        )

    effective_auth = auth
    if effective_auth is None:
        secret_value = effective_settings.mcp.jwt_secret
        if secret_value is None:
            # _validate_settings enforced this above; assert was stripped by
            # `python -O`. Use an explicit raise so the failure mode is real.
            raise BootstrapError("DAIMON_MCP__JWT_SECRET missing after validation")
        effective_auth = DaimonJWTVerifier(
            settings=effective_settings,
            legacy_token_cutoff=effective_settings.mcp.legacy_token_cutoff,
            allow_legacy_tokens=effective_settings.mcp.allow_legacy_tokens,
            secret=secret_value.get_secret_value().encode(),
            sessionmaker=effective_sessionmaker,
            converted_from=agent_converted_from(effective_anthropic, effective_sessionmaker),
        )

    effective_billing_config = billing_config
    if effective_billing_config is None:
        # Billing is optional — load_billing_config() returns None when STRIPE_* vars are absent.
        # Stripe webhook route is only mounted when billing_config is not None (see below).
        effective_billing_config = load_billing_config()

    identity_middleware = IdentityMiddleware(
        subject_resolver=effective_resolver,
        tenant_resolver=effective_tenant_resolver,
        role_resolver=effective_role_resolver,
        agent_id_resolver=effective_agent_id_resolver,
        is_admin_resolver=effective_is_admin_resolver,
        internal_resolver=effective_internal_resolver,
        sessionmaker=effective_sessionmaker,
        settings=effective_settings,
        operator_rate_limiter=RateLimiter(
            max_requests=effective_settings.mcp.operator_calls_per_minute,
            window=timedelta(minutes=1),
        ),
        tool_safety=effective_settings.tool_safety,
        public_url=(
            str(effective_settings.mcp.public_url)
            if effective_settings.mcp.public_url is not None
            else None
        ),
    )

    identity = effective_settings.mcp_identity
    relay_clients: dict[str, httpx.AsyncClient] = {}
    if ordinary := identity.ordinary_servers:
        from daimon.adapters.mcp.identity_relay import build_relay_clients

        relay_clients = build_relay_clients(ordinary)
    # The GitHub MCP router serves sessions whose App grants need more than one
    # token. It decrypts those tokens, so it needs the App and the crypto keys.
    github_router_client: httpx.AsyncClient | None = None
    if (
        fernet is not None
        and effective_settings.github_app.app_id is not None
        and effective_settings.github_app.private_key is not None
    ):
        from daimon.adapters.mcp.github_router import build_github_router_client

        github_router_client = build_github_router_client()

    @asynccontextmanager
    async def audit_lifespan(_server: FastMCP) -> AsyncIterator[None]:
        if engine is not None:
            await ensure_database_migrated(effective_sessionmaker)
        try:
            async with (
                runtime_health(
                    "mcp",
                    engine,
                    effective_settings.observability.health_interval_s,
                    current_turn_counts,
                )
                if engine is not None
                else nullcontext()
            ):
                await declared.refresh(effective_sessionmaker, effective_settings.mcp_identity)
                if runtime.connections is not None:
                    await open_data_servers(runtime.connections)
                yield
        finally:
            mark_shutting_down()
            try:
                pass
            finally:
                await identity_middleware.drain_audit()
                await drain_ops_events()
                await calls.close()
                if calls_engine is not None:
                    await calls_engine.dispose()
                await slack_http.close()
                for client in relay_clients.values():
                    await client.aclose()
                if github_router_client is not None:
                    await github_router_client.aclose()

    # Session state is keyed per request (StripSessionIdMiddleware, below) and
    # kept a day: bound it. Nothing needs it past the request.
    state = MemoryStore(max_entries_per_collection=_MAX_STATE_ENTRIES)
    mcp = ContentFreeFastMCP(
        name="daimon", auth=effective_auth, lifespan=audit_lifespan, session_state_store=state
    )
    mcp.add_middleware(identity_middleware)
    # Tool-dispatch error boundary: convert upstream anthropic.APIError into a
    # structured ToolError instead of an opaque internal error.
    mcp.add_middleware(MaErrorMiddleware())

    mcp.add_transform(Visibility(False, tags={"admin"}))
    mcp.add_transform(Visibility(False, tags={"agent-chat"}))
    mcp.add_transform(Visibility(False, tags={"discord"}))
    mcp.add_transform(Visibility(False, tags={"slack"}))
    mcp.add_transform(Visibility(False, tags={"teams"}))
    mcp.add_transform(Visibility(False, tags={"web"}))
    # Memory and page fetch for backends without their own: provider turns and harnesses.
    mcp.add_transform(Visibility(False, tags={HOST_MEMORY_TAG}))
    mcp.add_transform(Visibility(False, tags={HOST_WEB_FETCH_TAG}))
    mcp.add_transform(Visibility(False, tags={EVAL_WORLD_TAG}))  # eval callers only
    # Deployment-wide promo issuing: only an operator token holding the scope
    # re-enables these (middleware/mcp_identity.py); admins never see them.
    mcp.add_transform(Visibility(False, tags={scope_tag("promo:create")}))
    # A feed's push: only an operator token holding the scope re-enables it; a chat agent
    # never replaces people's away statuses.
    mcp.add_transform(Visibility(False, tags={scope_tag("away:write")}))
    # A token's own renewal: only an operator token holding the scope re-enables it.
    mcp.add_transform(Visibility(False, tags={scope_tag("token:renew")}))
    mcp.add_transform(
        AgentChatAwareBM25SearchTransform(
            max_results=5,
            always_visible=["get_long_job", *PINNED_HOST_TOOLS],
            search_result_serializer=serialize_tools_for_output_markdown,
            # A step's credential lists what its session enables (`step_daimon_names`).
            running_step=partial(running_step_tools, effective_sessionmaker),
            private_routine=lambda auth: routine_privacy(runtime, auth),
        )
    )
    # Last, so the search tools the transform above adds get theirs too.
    mcp.add_transform(ToolTitles(DAIMON_TOOL_TITLES))

    # The file store is independent of Gemini: it backs upload_file (below)
    # and the three generation tools alike, so it is always constructed.
    # Only the Gemini client is conditional on DAIMON_GEMINI__API_KEY — without
    # it, the three generation tools skip registration and the rest of the mcp
    # surface (including file storage) boots normally.
    gemini_client: genai.Client | None = None
    if effective_settings.gemini.api_key is not None:
        gemini_client = genai.Client(api_key=effective_settings.gemini.api_key.get_secret_value())

    notebook_rate_limiter = RateLimiter(
        max_requests=effective_settings.notebook.publish_rate_per_hour,
    )
    bundle_rate_limiter = RateLimiter(
        max_requests=effective_settings.mcp.bundle_uploads_per_hour,
    )
    skill_files_rate_limiter = RateLimiter(
        max_requests=effective_settings.mcp.skill_downloads_per_hour,
    )
    claim_rate_limiter = RateLimiter(
        max_requests=effective_settings.mcp.coding_claim_attempts,
        window=timedelta(minutes=effective_settings.mcp.coding_claim_window_minutes),
    )

    deployment_default = parse_deployment_default(effective_settings.defaults_root)
    artifact_store = (
        build_artifact_store(effective_settings.artifacts)
        if effective_settings.artifacts is not None
        else None
    )

    eval_settings = effective_settings.evals
    eval_world = FakeWorld(
        effective_sessionmaker,
        ModelSimulator(effective_anthropic, effective_sessionmaker, eval_settings.simulator_model,
                       eval_settings.simulator_effort, effective_settings.billing.markup),
        git_root=Path(tempfile.gettempdir()) / "daimon-eval-git", objects=artifact_store,
    )  # fmt: skip
    sender = None
    if signer is not None and effective_settings.mcp_identity.doors:
        from daimon.adapters.mcp.door_sender import DoorSender

        sender = DoorSender(effective_settings, signer, calls)
    runtime = McpRuntime(
        session_factory=effective_sessionmaker,
        client=effective_anthropic,
        settings=effective_settings,
        deployment_default=deployment_default,
        gemini_client=gemini_client,
        notebook_rate_limiter=notebook_rate_limiter,
        bundle_rate_limiter=bundle_rate_limiter,
        fernet=fernet,
        artifact_store=artifact_store,
        teams_client=teams_client,
        slack_http=slack_http,
        microsoft=microsoft,
        identity_signer=signer,
        eval_world=eval_world,
        connections=build_connection_deps(
            sessions=effective_sessionmaker,
            client=effective_anthropic,
            fernet=fernet,
            settings=effective_settings,
            sender=sender,
        ),
    )
    from daimon.adapters.mcp.middleware.host_call_gate import HostCallGate
    from daimon.adapters.mcp.middleware.isolated_tools import IsolationCheck

    identity_middleware.attach_isolation_check(IsolationCheck(runtime))
    identity_middleware.attach_host_call_gate(
        HostCallGate(runtime, public_url=str(effective_settings.mcp.public_url or ""))
    )
    mcp.add_middleware(CallOriginMiddleware(runtime))  # where the call's turn started
    mcp.add_middleware(HarnessCallMiddleware())  # the harness call it runs
    mcp.add_middleware(CapabilityGateMiddleware(runtime))  # reads the identity
    mcp.add_middleware(EvalWorldMiddleware(eval_world))  # innermost: eval callers never run
    eval_world_tools.register_eval_world_tools(mcp)
    agents.register_agent_tools(mcp, runtime)
    register_agent_removal_tools(mcp, runtime)
    environments.register_environment_tools(mcp, runtime)
    vault.register_vault_tools(mcp, runtime)
    register_credential_request_tools(mcp, runtime)
    register_secret_share_tools(mcp, runtime)
    register_connection_chat_tools(mcp, runtime)
    register_connection_form_tools(mcp, runtime)
    register_connection_message_tools(mcp, runtime)
    register_connection_use_tools(mcp, runtime)
    register_setup_target_tools(mcp, runtime)
    register_task_continuity_tools(mcp, runtime)  # hand off a task / start fresh
    register_helper_tools(mcp, runtime)  # ask helper agents inside this turn
    register_thread_model_tools(mcp, runtime)  # switch this conversation's model
    register_github_app_tools(mcp, runtime)
    register_github_connect_tools(mcp, runtime)
    if microsoft is not None:
        register_microsoft_tools(mcp, runtime)
    elif missing := effective_settings.microsoft_accounts_missing():
        # Partly set up: the feature stays off rather than failing the server.
        log.warning("microsoft_accounts.disabled", missing=list(missing))
    register_github_request_tools(mcp, runtime)
    register_github_working_repo_tools(mcp, runtime)
    register_repo_memory_tools(mcp, runtime)
    register_agent_memory_tools(mcp, runtime)
    register_host_web_fetch_tool(mcp, runtime)
    register_self_knowledge_tools(mcp, runtime)  # this release's docs and source, read-only
    register_skill_loading_tools(mcp, runtime)  # a conversation's Dynamic skills
    register_github_remove_repo_tools(mcp, runtime)
    register_wizard_tools(mcp, runtime)
    skills.register_skill_tools(mcp, runtime)
    register_skill_upload_tools(mcp, runtime)
    sessions.register_sessions_tools(mcp, runtime)
    agent_chat.register_agent_chat_tools(mcp, runtime, billing_config=effective_billing_config)
    time.register_time_tools(mcp, runtime)
    register_model_tools(mcp, runtime)  # list_models: names, ids and list prices
    routines.register_routines_tools(mcp, runtime)
    long_jobs.register_long_job_tools(mcp, runtime)
    compute.register_compute_tools(mcp, runtime)
    register_lead_intake_tools(mcp, runtime)
    from daimon.adapters.mcp.tools.watches import register_watch_tools

    register_watch_tools(mcp, runtime)
    register_timer_tools(mcp, runtime)  # one-shot timers on the wake queue
    register_schedule_tools(mcp, runtime)  # schedule and schedules: routines, reminders, watches
    register_cli_token_tool(mcp, runtime)
    if any((effective_settings.discord, effective_settings.slack, effective_settings.teams)):
        register_channel_tools(mcp, runtime)
        if effective_settings.discord is not None or effective_settings.slack is not None:
            register_tidy_tools(mcp, runtime)  # edit/delete the agent's own posts
            register_own_tidy_tools(mcp, runtime)  # fix_post, delete_post: the same, reshaped
    else:
        log.info("channel tools disabled", reason="no discord, slack or teams settings")
    self_edit.register_self_edit_tools(mcp, runtime)  # agent self-edit tools
    register_notebook_tools(mcp, runtime)  # notebook publish (raises when unconfigured)
    register_publish_tools(mcp, runtime)  # report publish/delete (raises when unconfigured)
    register_artifact_tools(mcp, runtime)  # artifact pages: publish, data, share
    register_propagation_tools(mcp, runtime)  # set/clear agent default
    register_here_tools(mcp, runtime)
    register_admin_tools(mcp, runtime)
    register_promo_code_tools(mcp, runtime)  # redeem a promo code for tenant credit
    register_channel_rule_tools(mcp, runtime)  # who reads and posts in a channel; where agents run
    register_channel_copy_tools(mcp, runtime)  # archive a closing channel's copy
    register_channel_environment_tools(mcp, runtime)  # which environment a channel runs in
    register_progress_plan_tools(mcp, runtime)  # the plan on the progress card, and its switch
    register_workflow_step_tools(mcp, runtime)  # finish a workflow step
    register_workflow_tools(mcp, runtime)  # draft, validate, publish and run workflows
    register_scope_settings_tools(mcp, runtime)  # the Settings group: get_settings, change_setting
    register_agent_coding_key_tools(mcp, runtime)
    register_my_data_tools(mcp, runtime)
    register_routine_run_tool(mcp, runtime)
    register_thread_override_tools(mcp, runtime)
    register_web_invite_tools(mcp, runtime)  # web invites and visitor links, links by DM
    register_web_people_tools(mcp, runtime)  # web people, groups, agent access
    register_web_workspace_settings_tool(mcp, runtime)
    register_allowance_tools(mcp, runtime)
    register_audit_log_tools(mcp, runtime)
    register_monitored_activity_tools(mcp, runtime)
    register_agent_edit_tools(mcp, runtime)  # agent revert, owners, skill files
    register_skill_library_edit_tools(mcp, runtime)  # library skill files and versions
    register_server_skill_tools(mcp, runtime)  # the data server node's skills
    register_credit_report_tools(mcp, runtime)  # own credits, overview, spend, feedback
    register_tool_usage(mcp, runtime)
    register_never_tag_tools(mcp, runtime)  # a person opts out of being tagged
    register_channel_budget_tools(mcp, runtime)  # per-channel spend budgets
    register_support_tools(mcp, runtime)  # support limits for Ask a person
    register_channel_skill_tools(mcp, runtime)  # per-channel extra skills
    register_agent_tool_rule_tools(mcp, runtime)
    register_tenant_summary_tools(mcp, runtime)  # balance + channels in one read
    register_promo_issuing_tools(mcp, runtime)  # operator-token promo issuing
    register_ops_issues_tools(mcp, runtime)  # failures and warnings
    register_away_tools(mcp, runtime)  # a feed's away statuses
    register_operator_token_renew_tools(mcp, runtime)  # an operator token renews itself
    register_staged_tools(mcp, runtime)  # each staged switch's own pack (`staged.PACKS`)

    register_upload_tool(mcp, runtime=runtime)

    if gemini_client is not None:
        register_media_tools(
            mcp,
            gemini_client=gemini_client,
            membership_resolver=runtime.membership_resolver,
            sessionmaker=effective_sessionmaker,
            billing_config=effective_billing_config,
            markup=effective_settings.billing.markup,
        )
        log.info("mcp.generation_tools_registered")
    else:
        log.info("mcp.generation_tools_skipped", reason="DAIMON_GEMINI__API_KEY not set")

    # Stateless, like the hub: a session id in one process's memory stranded
    # clients after a redeploy or on another instance ("session terminated",
    # 404). Nothing needs one: IdentityMiddleware re-derives identity and tool
    # visibility on every request, and no tool streams progress, elicits,
    # samples or subscribes. JSON, as no request streams anything.
    app = mcp.http_app(
        stateless_http=True,
        json_response=True,
        middleware=[
            Middleware(HandshakeEraOnlyMiddleware, path="/mcp"),
            Middleware(StripSessionIdMiddleware),
        ],
    )
    app.state.mcp = mcp
    app.add_route("/web/daimon-face.png", _web_face, methods=["GET", "HEAD"])
    app.mount(
        "/web",
        _WebStaticFiles(directory=STATIC_DIR, packages=[("daimon.core", "fonts")]),
        name="web",
    )
    app.add_route(
        "/uploads/{token}",
        build_upload_route(effective_sessionmaker),
        methods=["PUT"],
    )
    app.add_route(
        "/helper-files/{token}/{name}",
        build_helper_files_route(effective_sessionmaker),
        methods=["GET", "PUT"],
    )
    folder_route = build_helper_folder_route(effective_sessionmaker)
    app.add_route("/helper-folder/{token}", folder_route, methods=["GET", "PUT", "DELETE"])
    app.add_route(
        "/helper-folder/{token}/{path:path}", folder_route, methods=["GET", "PUT", "DELETE"]
    )
    if effective_settings.mcp.jwt_secret is not None:
        app.add_route(
            "/skill-files/{token}",
            build_skill_files_route(
                client=effective_anthropic,
                secret=effective_settings.mcp.jwt_secret.get_secret_value(),
                rate_limiter=skill_files_rate_limiter,
            ),
            methods=["GET"],
        )
    # No token path segment (unlike /uploads/{token}): the bearer IS the
    # credential here, so there is nothing else to put in the path.
    app.add_route(
        "/bundles",
        build_bundles_route(
            anthropic=effective_anthropic,
            session_factory=effective_sessionmaker,
            auth=effective_auth,
            mcp_settings=effective_settings.mcp,
            rate_limiter=bundle_rate_limiter,
        ),
        methods=["PUT"],
    )
    # The code in the form body IS the credential, as with /uploads.
    app.add_route(
        "/coding-keys/claim",
        build_coding_key_claim_route(
            deps=AgentEditDeps(
                client=effective_anthropic,
                session_factory=effective_sessionmaker,
                public_url=(
                    str(effective_settings.mcp.public_url)
                    if effective_settings.mcp.public_url is not None
                    else None
                ),
                settings=effective_settings,
                denied_tools=effective_settings.tool_safety.denied,
                resolver_cache=runtime.resolver_cache,
                deployment_default=deployment_default,
            ),
            jwt_secret=effective_settings.mcp.jwt_secret,
            rate_limiter=claim_rate_limiter,
            forwarded_entries=effective_settings.mcp.claim_forwarded_entries,
        ),
        methods=["POST"],
    )
    app.add_route("/healthz", _healthz, methods=["GET"])
    signed_room = app_read = None
    signed_servers = None
    if relay_clients or identity.doors:
        from daimon.adapters.mcp.identity_relay import (
            RELAY_METHODS,
            RELAY_ROUTE,
            SignedServers,
            build_identity_relay_route,
            known_servers,
        )

        signed_servers = SignedServers(
            servers=known_servers(identity),
            sessionmaker=effective_sessionmaker,
            tokens=signer,
            bearers=identity.bearers,
            anthropic=effective_anthropic,
            clients=relay_clients,
            clock=lambda: datetime.now(UTC),
            public_url=(
                str(effective_settings.mcp.public_url)
                if effective_settings.mcp.public_url is not None
                else None
            ),
        )
        relay_handler = build_identity_relay_route(
            signed_servers, auth=effective_auth, world=eval_world
        )
        relay_route = Route(RELAY_ROUTE, relay_handler, methods=RELAY_METHODS)
        app.router.routes.append(relay_route)
        if identity.doors:
            if signer is not None:
                from daimon.adapters.mcp.company_data_changes import ChangeDesk
                from daimon.adapters.mcp.door_relay import at_its_level, build_door_handler
                from daimon.adapters.mcp.file_access import FileDesk
                from daimon.adapters.mcp.personal_decision import decide_personal
                from daimon.core.connections.calls import refusal
                from daimon.core.discord_admission import DiscordAdmission
                from daimon.core.door_hosted import HostedCredential
                from daimon.core.ma_resolver import find_agent_by_derived_uuid_cached
                from daimon.core.mcp_auth import SessionCredential

                # The session relay and personal tools share one Discord reader.
                discord = DiscordAdmission(effective_settings, effective_sessionmaker)
                assert runtime.connections is not None, "built above"
                allowed = partial(refusal, runtime.connections)

                async def agent_behind(credential: SessionCredential | HostedCredential) -> str:
                    agent = await find_agent_by_derived_uuid_cached(
                        runtime.client,
                        runtime.resolver_cache,
                        tenant_id=credential.tenant_id,
                        agent_id=credential.agent_id,
                        records=runtime.session_factory,
                    )
                    if agent is None:
                        raise LookupError("the agent of this session wasn't found")
                    return agent.id

                signed_room = at_its_level(
                    build_door_handler(
                        settings=effective_settings,
                        discord=discord,
                        signer=signer,
                        client=effective_anthropic,
                        sessions=effective_sessionmaker,
                    ),
                    settings=effective_settings,
                    sessions=effective_sessionmaker,
                    agent_id=agent_behind,
                    refused=partial(allowed, attached=True),
                )
                app.state.decide_personal = partial(
                    decide_personal,
                    effective_sessionmaker,
                    settings=effective_settings,
                    discord=discord,
                    client=effective_anthropic,
                    deployment=deployment_default,
                )
                from daimon.adapters.mcp.tools.agent_company_data import (
                    register_agent_company_data_tools,
                )

                desk = ChangeDesk(
                    effective_sessionmaker,
                    settings=effective_settings,
                    signer=signer,
                    decide=app.state.decide_personal,
                    allowed=allowed,
                )
                app.state.change_desk = desk
                files = FileDesk(
                    effective_sessionmaker,
                    settings=effective_settings,
                    signer=signer,
                    decide=app.state.decide_personal,
                    changes=desk,
                )
                app.state.file_desk = files
                app_read = register_agent_company_data_tools(
                    mcp,
                    runtime,
                    decide=app.state.decide_personal,
                    signer=signer,
                    desk=desk,
                    files=files,
                    calls=calls,
                )
            app.add_middleware(
                DoorRefusalMiddleware,
                routes=(
                    relay_route,
                    Route(RELAY_ROUTE + "/", relay_handler, methods=RELAY_METHODS),
                ),
                doors={door.name: door for door in identity.doors},
            )
    if github_router_client is not None:
        assert fernet is not None
        from daimon.adapters.mcp.github_router import (
            GITHUB_ROUTER_METHODS,
            GITHUB_ROUTER_ROUTE,
            CoreRouterBackend,
            build_github_router_route,
        )

        # The router bearer IS the credential, as with the identity relay.
        app.add_route(
            GITHUB_ROUTER_ROUTE,
            build_github_router_route(
                backend=CoreRouterBackend(
                    sessionmaker=effective_sessionmaker,
                    fernet=fernet,
                    clock=lambda: datetime.now(UTC),
                ),
                sessionmaker=effective_sessionmaker,
                client=github_router_client,
            ),
            methods=GITHUB_ROUTER_METHODS,
        )
    if effective_settings.mcp.public_url is not None:
        from daimon.adapters.mcp.connector_relay import CONNECTOR_ROUTE, build_connector_relay

        # Registered always; the deployment feature is read per request, so off is a 404.
        public_url = str(effective_settings.mcp.public_url)
        relay = build_connector_relay(
            runtime,
            effective_auth,
            public_url,
            signed_door=signed_room,
            signed=signed_servers,
            calls=calls,
        )
        if sender is not None and app_read is not None:
            from daimon.adapters.mcp.door_sender import Routes
            from daimon.adapters.mcp.tools.hub import wait_left

            sender.routes = Routes(
                relay,
                app_read,
                app.state.decide_personal,
                app.state.change_desk,
                app.state.file_desk,
                wait_left,
            )
        # Served where relay_url points: under the public URL's path (/mcp/connectors/...).
        prefix = urlsplit(public_url).path.rstrip("/")
        app.add_route(prefix + CONNECTOR_ROUTE, relay.handle, methods=["GET", "POST", "DELETE"])
    app.add_route(EVAL_MCP_ROUTE, build_eval_mcp_route(eval_world), methods=["GET", "POST"])
    app.add_route("/readyz", _build_readyz(effective_sessionmaker), methods=["GET"])
    mount_staged_routes(app, runtime)  # 404 until the switch is On for the request's workspace
    app.add_route(
        "/avatars/{token}/{sha12}.png",
        _build_avatar_route(effective_sessionmaker),
        methods=["GET"],
    )
    if effective_billing_config is not None:
        app.add_route(
            "/webhooks/stripe",
            build_stripe_webhook(
                sessionmaker=effective_sessionmaker,
                billing_config=effective_billing_config,
                alert_webhook_url=effective_settings.ops.alert_webhook_url,
            ),
            methods=["POST"],
        )
        # Construct StripeClient once, inject into checkout route (no module-level singleton).
        from stripe import StripeClient

        stripe_client = StripeClient(
            effective_billing_config.secret_key.get_secret_value(),
            http_client=stripe_http_client,  # None = default; tests inject a mock
        )
        app.add_route(
            "/billing/checkout",
            build_checkout_route(
                stripe_client=stripe_client,
                billing_config=effective_billing_config,
                auth=effective_auth,
                sessionmaker=effective_sessionmaker,
                settings=effective_settings,
            ),
            methods=["POST"],
        )
        app.add_route("/billing/success", billing_success, methods=["GET"])
        app.add_route("/billing/cancel", billing_cancel, methods=["GET"])

    # Slack install flow — only mounted when Slack OAuth settings and crypto are present.
    if effective_settings.slack is not None and fernet is not None:
        slack_install, slack_callback, slack_connect = build_oauth_slack_routes(
            sessionmaker=effective_sessionmaker,
            settings=effective_settings,
            fernet=fernet,
        )
        app.add_route("/oauth/slack/install", slack_install, methods=["GET"])
        app.add_route("/oauth/slack/callback", slack_callback, methods=["GET"])
        app.add_route("/oauth/slack/connect", slack_connect, methods=["GET"])

        proxy_secret = effective_settings.mcp.jwt_secret
        if proxy_secret is not None:
            from daimon.adapters.mcp.slack_file_proxy import (
                build_slack_file_proxy_route,
                fetch_slack_file,
            )

            _proxy_http = httpx.AsyncClient(timeout=30.0)

            async def _fetch(bot_token: str, file_id: str) -> tuple[bytes, str, str]:
                return await fetch_slack_file(_proxy_http, bot_token=bot_token, file_id=file_id)

            app.add_route(
                "/slack/file/{token}",
                build_slack_file_proxy_route(
                    sessionmaker=effective_sessionmaker,
                    fernet=fernet,
                    secret=proxy_secret.get_secret_value(),
                    fetch_file=_fetch,
                ),
                methods=["GET"],
            )
    else:
        log.info("slack oauth disabled", reason="no slack settings or crypto keys")

    # Per-person MCP OAuth: needs the crypto keys (a confidential client's
    # secret is stored encrypted) and the public URL the callback hangs off.
    if fernet is not None and effective_settings.mcp.app_root_url is not None:
        mcp_oauth_start, mcp_oauth_callback = build_oauth_mcp_routes(
            runtime=runtime,
            fernet=fernet,
            # Discovery, registration and the code exchange reach URLs a remote
            # server names: pinned to a public address, no redirects, no proxies.
            http_client_factory=lambda: pinned_http_client(timeout=20.0),
        )
        app.add_route("/oauth/mcp/start", mcp_oauth_start, methods=["GET", "POST"])
        app.add_route("/oauth/mcp/callback", mcp_oauth_callback, methods=["GET"])
    else:
        log.info("mcp oauth disabled", reason="no crypto keys or public url")

    if microsoft is not None and effective_settings.mcp.app_root_url is not None:
        microsoft_start, microsoft_callback = build_oauth_microsoft_routes(
            graph=microsoft, app_root_url=str(effective_settings.mcp.app_root_url)
        )
        app.add_route("/oauth/microsoft/start", microsoft_start, methods=["GET"])
        app.add_route("/oauth/microsoft/callback", microsoft_callback, methods=["GET"])

    github_connect_cfg = effective_settings.github_app
    if (
        fernet is not None
        and effective_settings.mcp.app_root_url is not None
        and github_connect_cfg.app_id is not None
        and github_connect_cfg.app_slug is not None
        and github_connect_cfg.private_key is not None
        and github_connect_cfg.client_id is not None
        and github_connect_cfg.client_secret is not None
    ):
        github_connect, github_callback, github_setup, github_confirm = build_oauth_github_routes(
            settings=effective_settings,
            sessionmaker=effective_sessionmaker,
            fernet=fernet,
            deployment_default=deployment_default,
            anthropic=effective_anthropic,
        )
        personal_start, personal_platform_callback, personal_github_callback = (
            build_personal_link_routes(
                settings=effective_settings,
                sessionmaker=effective_sessionmaker,
                fernet=fernet,
                runtime=runtime,
            )
        )

        async def combined_github_callback(request: Request) -> Response:
            personal_response = await personal_github_callback(request)
            return (
                personal_response
                if personal_response is not None
                else await github_callback(request)
            )

        app.add_route("/oauth/github/connect/{token}", github_connect, methods=["GET"])
        app.add_route("/oauth/github/callback", combined_github_callback, methods=["GET"])
        app.add_route("/oauth/github/setup", github_setup, methods=["GET"])
        app.add_route("/oauth/github/confirm", github_confirm, methods=["GET", "POST"])
        app.add_route(
            "/oauth/github/link/platform-callback", personal_platform_callback, methods=["GET"]
        )
        app.add_route("/oauth/github/link/{token}", personal_start, methods=["GET"])

    mount_hub_apps(
        app,
        settings=effective_settings,
        runtime=runtime,
        sessionmaker=effective_sessionmaker,
        billing_config=effective_billing_config,
        fernet=fernet,
        desk=getattr(app.state, "change_desk", None),
        files=getattr(app.state, "file_desk", None),
    )

    # GitHub App clone-auth: App-clone boots with only app_id +
    # app_private_key — no webhook required. The /webhooks/github mount is
    # required only by skill-sync's push-driven resync and is gated separately
    # on webhook_secret (fail-fast on partial webhook config, never coupled to
    # App-clone itself).
    github_cfg = effective_settings.github_app
    app_configured = github_cfg.app_id is not None and github_cfg.private_key is not None
    if github_cfg.app_id is not None and github_cfg.private_key is None:
        raise BootstrapError(
            "GitHub App is partially configured: app_id is set but private_key "
            "is missing. Set DAIMON_GITHUB_APP__PRIVATE_KEY, or leave both unset to "
            "disable the GitHub App."
        )
    if github_cfg.webhook_secret is not None:
        if not app_configured:
            raise BootstrapError(
                "DAIMON_GITHUB_APP__WEBHOOK_SECRET is set but the GitHub App is not "
                "configured (app_id + private_key required). Set both, or unset "
                "WEBHOOK_SECRET to disable the skill-sync webhook."
            )
        if fernet is None:
            raise BootstrapError(
                "DAIMON_GITHUB_APP__WEBHOOK_SECRET is set but no crypto keys are set: "
                "push-driven skill sync needs Managed Agents access. "
                "Set DAIMON_CRYPTO__KEYS, or unset WEBHOOK_SECRET to disable "
                "the webhook."
            )
        app.add_route(
            "/webhooks/github",
            build_github_webhook(
                sessionmaker=effective_sessionmaker,
                github_settings=github_cfg,
                reviews=effective_settings.github_reviews,
                settings=effective_settings,
            ),
            methods=["POST"],
        )

    secret_value = effective_settings.mcp.jwt_secret
    return ContentFreeRequest(
        app, secret=secret_value.get_secret_value().encode() if secret_value is not None else None
    )
