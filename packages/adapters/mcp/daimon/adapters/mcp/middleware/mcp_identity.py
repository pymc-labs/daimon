"""FastMCP middleware that hydrates `AuthIdentity` into request state.

Runs only on requests that already passed `DaimonJWTVerifier.verify_token`
(account known). The middleware's job is to:
  1. Ask the injected `subject_resolver` for the caller's `sub` claim.
  2. Ask the injected `tenant_resolver` for the caller's `tenant_id` claim.
  3. Parse both as UUIDs (defensively — the verifier already guaranteed them).
  4. Ask `role_resolver` for the caller's `role` claim (stashed by verifier).
  5. Call `resolve_role` (pure sync) to map claim string to Role enum.
  6. Read platform/external_id/platform_user_id inline from injected claims (no DB call).
  7. Ask `agent_id_resolver` for the optional `agent_id` claim.
  8. Stash an `AuthIdentity` into `ctx.fastmcp_context.set_state("auth", ...)`.
  9. Call `enable_components` for admin sessions so admin-tagged tools are visible,
     An operator token instead sees only the tools tagged with its scopes,
     and its tool calls are rate limited per jti.

The resolvers are injected so tests can supply fixture-reading callables;
production plugs in `get_access_token().claims[...]`.
Tool handlers always read via `await ctx.get_state("auth")`.
"""

from __future__ import annotations

import asyncio
import functools
import re
import uuid
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import replace
from datetime import UTC, datetime
from typing import TYPE_CHECKING, TypedDict, cast
from weakref import WeakSet

import structlog
from daimon.adapters.mcp.auth.resolver import (
    AuthIdentity,
    contained_identity_from_claims,
    resolve_role,
)
from daimon.adapters.mcp.auth.verifier import (
    CHAT_EXECUTION_CLAIM,
    CONTAINED_GRANT_KEY,
    EVAL_ITEM_CLAIM,
    FOREIGN_HOME_CLAIM,
    SCOPES_CLAIM,
    TOKEN_JTI_CLAIM,
    TOKEN_KIND_CLAIM,
    TOKEN_LABEL_CLAIM,
)
from daimon.adapters.mcp.middleware.content_free_request import (
    kept_tool_name,
    own_tool_names,
)
from daimon.adapters.mcp.middleware.held_tools import (
    held_tool_refusal,
    narrow_to_held_tools,
    report_held_refusal,
)
from daimon.adapters.mcp.middleware.isolated_tools import DENIAL_REASON as ISOLATED_DENIAL
from daimon.adapters.mcp.middleware.isolated_tools import REFUSAL as ISOLATED_REFUSAL
from daimon.adapters.mcp.middleware.isolated_tools import UNREAD, isolated_tools, runs_unread
from daimon.adapters.mcp.middleware.own_tool_set import DENIAL_REASON as OWN_TOOL_SET_DENIAL
from daimon.adapters.mcp.middleware.own_tool_set import (
    narrow_to_own_tool_set,
    own_tool_set_refusal,
)
from daimon.adapters.mcp.middleware.tool_rule_backstop import (
    DENIAL_REASON,
    needs_host_gate,
    tool_rule_refusal,
)
from daimon.core.admin_authority import Absence, AuthorityCache, resolve_authority
from daimon.core.anthropic_guard import AnthropicDisabled, without_anthropic
from daimon.core.channel_backend import is_selfhosted_channel
from daimon.core.config import Settings
from daimon.core.contained_run import ContainedGrant, parse_contained_claim
from daimon.core.host_memory import HOST_MEMORY_TAG, HOST_MEMORY_TOOLS
from daimon.core.host_web_fetch import HOST_WEB_FETCH_TAG
from daimon.core.mcp_auth import (
    ACTION_STEP_CLAIM,
    CONTAINED_CLAIM,
    CONTENT_FREE_CLAIM,
    HOST_BUILTINS_CLAIM,
    ISOLATED_CLAIM,
    ROUTINE_STARTED_PRIVATE_CLAIM,
)
from daimon.core.mcp_hold import HOLD_CLAIM, parse_hold_claim
from daimon.core.monitoring import (
    capture_tool_call,
    may_monitor,
)
from daimon.core.notebooks._rate_limit import RateLimiter
from daimon.core.operator_tokens import scope_tag
from daimon.core.own_tools import has_new_own_tools
from daimon.core.security_audit import capture_decision, record_denial
from daimon.core.session_seal import SEAL_CLAIM, parse_seal_claim
from daimon.core.stores.accounts import get_account_with_tenant
from daimon.core.stores.agent_daimon_tools import get_enabled_daimon_tools
from daimon.core.stores.domain import McpTokenKind, Role
from daimon.core.stores.security_audit import SecurityAuditEntry, append_event
from daimon.core.tool_safety import (
    DAIMON_SERVER_NAME,
    OPERATOR_DENIAL_REASON,
    PROXY_TOOL_NAME,
    UNLISTED_TOOL,
    ToolSafetyPolicy,
    operator_denied_key,
    operator_refusal,
)
from daimon.core.turn_hold import TurnHold
from daimon.core.workflows.runs import running_agent_node
from daimon.core.workflows.signed_step import signed_names
from fastmcp.exceptions import AuthorizationError, NotFoundError, ToolError
from fastmcp.server.dependencies import get_access_token
from fastmcp.server.middleware import CallNext, Middleware, MiddlewareContext
from fastmcp.server.transforms.visibility import disable_components, enable_components
from mcp_types import CallToolRequestParams
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncSession, async_sessionmaker

if TYPE_CHECKING:
    from daimon.adapters.mcp.middleware.host_call_gate import HostCallGate
    from daimon.adapters.mcp.middleware.isolated_tools import IsolationCheck

#: Audit reason for a call a held credential made to a tool off the allowlist.
HELD_DENIAL_REASON = "held_tool_not_allowed"

#: Requests whose answer depends on which tools a chat agent may see.
_TOOL_METHODS = frozenset({"tools/list", "tools/call"})

#: Requests whose answer depends on the caller's admin standing.
_AUTHORITY_METHODS = _TOOL_METHODS | {
    "resources/list",
    "resources/templates/list",
    "resources/read",
    "prompts/list",
    "prompts/get",
}

#: Agent-chat tools whose call is the person's question: `agent_chat` keeps it, with
#: its answer, so a monitored agent shows each turn once, not also as a tool call.
MONITORED_QUESTION_TOOLS: frozenset[str] = frozenset({"start_turn", "continue_turn", "ask"})

ClaimResolver = Callable[[MiddlewareContext], Awaitable[str | None]]
SubjectResolver = ClaimResolver


async def production_subject_resolver(context: MiddlewareContext) -> str | None:
    del context
    token = get_access_token()
    if token is None:
        return None
    sub = token.claims.get("sub")
    return sub if isinstance(sub, str) else None


async def production_tenant_resolver(context: MiddlewareContext) -> str | None:
    del context
    token = get_access_token()
    if token is None:
        return None
    tid = token.claims.get("tenant_id")
    return tid if isinstance(tid, str) else None


async def production_role_resolver(context: MiddlewareContext) -> str | None:
    del context
    token = get_access_token()
    if token is None:
        return None
    role = token.claims.get("role")
    return role if isinstance(role, str) else None


async def production_agent_id_resolver(context: MiddlewareContext) -> str | None:
    del context
    token = get_access_token()
    if token is None:
        return None
    agent_id = token.claims.get("agent_id")
    return agent_id if isinstance(agent_id, str) else None


async def production_is_admin_resolver(context: MiddlewareContext) -> str | None:
    del context
    token = get_access_token()
    if token is None:
        return None
    return "true" if token.claims.get("is_admin") is True else None


async def production_internal_resolver(context: MiddlewareContext) -> str | None:
    """Return "true" iff the token carries internal=True (the trusted-token discriminator).

    Historical jti-less internal tokens are refused before this middleware.
    A Discord vault token minted by ``mint_jwt`` never carries this claim. The admin gate
    keys on ``(role == ADMIN) OR (is_admin_claim AND internal_claim)`` so a stale pre-sweep
    Discord vault credential with ``is_admin=True`` and ``role=user`` is denied admin
    elevation, closing the admin escalation independent of the credential sweep.
    """
    del context
    token = get_access_token()
    if token is None:
        return None
    return "true" if token.claims.get("internal") is True else None


_identity_middlewares: WeakSet[IdentityMiddleware] = WeakSet()


async def drain_identity_writers() -> None:
    """Await every live identity middleware's audit and monitoring writers."""
    first_error: Exception | None = None
    for middleware in tuple(_identity_middlewares):
        try:
            await middleware.drain_audit()
        except Exception as exc:
            if first_error is None:
                first_error = exc
    if first_error is not None:
        raise first_error


class IdentityMiddleware(Middleware):
    def __init__(
        self,
        *,
        subject_resolver: ClaimResolver,
        tenant_resolver: ClaimResolver,
        role_resolver: ClaimResolver,
        agent_id_resolver: ClaimResolver,
        is_admin_resolver: ClaimResolver,
        internal_resolver: ClaimResolver,
        sessionmaker: async_sessionmaker[AsyncSession],
        operator_rate_limiter: RateLimiter | None = None,
        tool_safety: ToolSafetyPolicy | None = None,
        public_url: str | None = None,
        settings: Settings | None = None,
        authority_cache: AuthorityCache | None = None,
    ) -> None:
        # Agent-wide `deny` rules on Daimon's own tools are enforced here; see
        # `tool_rule_backstop`. Both unset (the default) leaves that off.
        self._settings = settings
        self._authority_cache = authority_cache or AuthorityCache()
        self._tool_safety = tool_safety
        self._public_url = public_url
        self._sessionmaker = sessionmaker
        self._operator_rate_limiter = operator_rate_limiter
        self._subject_resolver = subject_resolver
        self._tenant_resolver = tenant_resolver
        self._role_resolver = role_resolver
        self._agent_id_resolver = agent_id_resolver
        self._is_admin_resolver = is_admin_resolver
        self._internal_resolver = internal_resolver
        bind = sessionmaker.kw.get("bind")
        # A caller may supply a factory bound to one transaction/connection.
        # Background writes must acquire their own connection, never concurrently
        # use the tool's connection or join its rollback scope.
        self._audit_sessionmaker = (
            async_sessionmaker(bind.engine, expire_on_commit=False)
            if isinstance(bind, AsyncConnection)
            else sessionmaker
        )
        self._audit_tasks: set[asyncio.Task[None]] = set()
        self._audit_timeout = 2.0
        self._audit_max_pending = 128
        self._audit_slots = asyncio.Semaphore(2)
        # Monitoring writes queue apart, so a burst of them never delays the audit.
        self._monitoring_tasks: set[asyncio.Task[None]] = set()
        self._monitoring_slots = asyncio.Semaphore(2)
        self._host_call_gate: HostCallGate | None = None
        self._isolation_check: IsolationCheck | None = None
        _identity_middlewares.add(self)

    async def on_request(self, context: MiddlewareContext, call_next: CallNext) -> object:
        if context.method not in {"tools/call", "tools/list"}:
            return await self._resolve_request(context, call_next)
        # The verifier has already authenticated the tenant claim. Requests with
        # no attributable tenant cannot be placed in another tenant's audit log.
        tenant_id = _uuid_or_none(await self._tenant_resolver(context))
        if tenant_id is None:
            return await self._resolve_request(context, call_next)
        account_id = _uuid_or_none(await self._subject_resolver(context))
        agent_id = _uuid_or_none(await self._agent_id_resolver(context))
        token = get_access_token()
        claims = token.claims if token is not None else {}
        monitored_agent = await self._monitored_agent(
            tenant_id, _person_agent(agent_id, claims) if context.method == "tools/call" else None
        )
        started_at = datetime.now(UTC)
        chat_agent = claims.get("chat_agent_id")
        if agent_id is None and isinstance(chat_agent, str):
            agent_id = _uuid_or_none(chat_agent)
        platform = claims.get("platform")
        user_id = claims.get("platform_user_id")
        token_kind = claims.get(TOKEN_KIND_CLAIM)
        token_jti = claims.get(TOKEN_JTI_CLAIM)
        content_free = claims.get(CONTENT_FREE_CLAIM) is True
        made_up = content_free and context.method == "tools/call"
        # A content-free call's own name only once its step's tools are known.
        tool_name = UNLISTED_TOOL if made_up else _plain_tool_name(context)
        with capture_decision() as decision:
            try:
                if made_up:
                    listed = await self._signed_names(tenant_id, claims)
                    context = _without_made_up_call(context, listed)
                    tool_name = kept_tool_name(
                        _plain_tool_name(context),
                        method=context.method,
                        content_free=True,
                        listed=listed,
                    )
                result = await self._resolve_request(context, call_next)
                if getattr(result, "is_error", False) is True and decision.reason in {
                    "completed",
                    "policy_allow",
                }:
                    decision.reason = "tool_error"
                return result
            except BaseException as exc:
                if isinstance(exc, (AuthorizationError, NotFoundError)):
                    decision.denied = True
                if decision.reason in {"completed", "policy_allow"}:
                    decision.reason = (
                        "authorization_error"
                        if isinstance(exc, (AuthorizationError, NotFoundError))
                        else "tool_error"
                        if isinstance(exc, ToolError)
                        else "cancelled"
                        if isinstance(exc, asyncio.CancelledError)
                        else "request_error"
                    )
                raise
            finally:
                # Snapshot only metadata before leaving the request-local scope.
                # Scheduling does no I/O and never waits for the database.
                self._queue_audit(
                    SecurityAuditEntry(
                        tenant_id=tenant_id,
                        account_id=account_id,
                        agent_id=agent_id,
                        platform=platform if isinstance(platform, str) else None,
                        platform_user_id=user_id if isinstance(user_id, str) else None,
                        tool_name=tool_name,
                        operation=decision.operation,
                        outcome=(
                            "denied"
                            if decision.denied
                            else "error"
                            if decision.reason in {"tool_error", "request_error", "cancelled"}
                            else "allowed"
                        ),
                        reason=decision.reason,
                        token_kind=token_kind if isinstance(token_kind, str) else None,
                        token_jti=(
                            _uuid_or_none(token_jti) if isinstance(token_jti, str) else None
                        ),
                        scope=decision.scope,
                    )
                )
                if monitored_agent is not None and tool_name not in MONITORED_QUESTION_TOOLS:
                    outcome = (
                        "denied"
                        if decision.denied
                        else "cancelled"
                        if decision.reason == "cancelled"
                        else "error"
                        if decision.reason in {"tool_error", "request_error"}
                        else "completed"
                    )
                    self._queue_monitoring(
                        "tool",
                        functools.partial(
                            capture_tool_call,
                            self._audit_sessionmaker,
                            self._settings,
                            tenant_id=tenant_id,
                            agent_id=monitored_agent,
                            account_id=account_id,
                            tool_name=tool_name,
                            outcome=outcome,
                            at=started_at,
                        ),
                    )

    async def _signed_names(
        self, tenant_id: uuid.UUID, claims: Mapping[str, object]
    ) -> frozenset[str]:
        """The company data tools of the closed step this credential runs, none once its claim is
        over: the only names of a made-up call that a record may keep."""
        ids = claims.get("workflow_run_id"), claims.get("execution_id")
        run_id, execution_id = (_uuid_or_none(i) if isinstance(i, str) else None for i in ids)
        if run_id is None or execution_id is None:
            return frozenset()
        async with self._sessionmaker() as session:
            found = await running_agent_node(
                session, tenant_id=tenant_id, run_id=run_id, execution_id=execution_id
            )
        return frozenset() if found is None else signed_names(found[1])

    async def _monitored_agent(
        self, tenant_id: uuid.UUID, agent_id: uuid.UUID | None
    ) -> uuid.UUID | None:
        """`agent_id` while the workspace monitors any agent over MCP (a memo, seldom a
        read); None skips every monitoring step of the call."""
        if agent_id is None:
            return None
        try:
            async with asyncio.timeout(self._audit_timeout):
                on = await may_monitor(
                    self._audit_sessionmaker, self._settings, tenant_id=tenant_id, platform="mcp"
                )
        # Unknown: the steps behind it check the agent itself, each bounded and best effort.
        except Exception:
            structlog.get_logger(__name__).warning(
                "monitoring.capture_failed", kind="tool", exc_info=True
            )
            on = True
        return agent_id if on else None

    def _queue_monitoring(self, kind: str, write: Callable[[], Awaitable[object]]) -> None:
        """Keep a monitored agent's row in the background, bounded on its own slots."""
        if len(self._monitoring_tasks) >= self._audit_max_pending:
            structlog.get_logger(__name__).warning(
                "monitoring.capture_failed", kind=kind, error_type="QueueFull"
            )
            return

        async def bounded() -> None:
            try:
                async with asyncio.timeout(self._audit_timeout), self._monitoring_slots:
                    await write()
            except TimeoutError:
                structlog.get_logger(__name__).warning(
                    "monitoring.capture_failed", kind=kind, error_type="TimeoutError"
                )

        task = asyncio.create_task(bounded(), name=f"monitoring-{kind}-write")
        self._monitoring_tasks.add(task)
        task.add_done_callback(self._monitoring_tasks.discard)

    def _queue_audit(self, event: SecurityAuditEntry) -> None:
        if len(self._audit_tasks) >= self._audit_max_pending:
            structlog.get_logger(__name__).warning(
                "security_audit.write_failed",
                tenant_id=str(event.tenant_id),
                error_type="QueueFull",
            )
            return
        task = asyncio.create_task(self._write_audit(event), name="security-audit-write")
        self._audit_tasks.add(task)
        task.add_done_callback(self._audit_tasks.discard)

    async def _write_audit(self, event: SecurityAuditEntry) -> None:
        try:
            async with (
                asyncio.timeout(self._audit_timeout),
                self._audit_slots,
                self._audit_sessionmaker() as session,
                session.begin(),
            ):
                await append_event(session, **event.model_dump())
        except (Exception, asyncio.CancelledError) as exc:
            structlog.get_logger(__name__).warning(
                "security_audit.write_failed",
                tenant_id=str(event.tenant_id),
                error_type=type(exc).__name__,
            )
            if isinstance(exc, asyncio.CancelledError):
                raise

    async def drain_audit(self) -> None:
        """Wait for tracked, timeout-bounded writes during orderly teardown."""
        loop = asyncio.get_running_loop()
        if pending := tuple(
            task
            for task in (*self._audit_tasks, *self._monitoring_tasks)
            if task.get_loop() is loop
        ):
            await asyncio.gather(*pending, return_exceptions=True)

    async def _resolve_request(
        self,
        context: MiddlewareContext,
        call_next: CallNext,
    ) -> object:
        sub = await self._subject_resolver(context)
        if sub is None:
            raise AuthorizationError("missing sub after verifier")
        try:
            account_id = uuid.UUID(sub)
        except ValueError as e:
            raise AuthorizationError("malformed sub after verifier") from e

        tid = await self._tenant_resolver(context)
        if tid is None:
            raise AuthorizationError("missing tenant_id after verifier")
        try:
            tenant_id = uuid.UUID(tid)
        except ValueError as e:
            raise AuthorizationError("malformed tenant_id after verifier") from e

        fastmcp_ctx = context.fastmcp_context
        if fastmcp_ctx is None:
            raise AuthorizationError("missing fastmcp context on request")

        role_str = await self._role_resolver(context)
        role = resolve_role(role_str)
        # Read platform, external_id, platform_user_id from injected claims (no DB call)
        _token = get_access_token()
        platform = _token.claims.get("platform") if _token else None
        platform = platform if isinstance(platform, str) else None
        external_id = _token.claims.get("external_id") if _token else None
        external_id = external_id if isinstance(external_id, str) else None
        pu_claim = _token.claims.get("platform_user_id") if _token else None
        platform_user_id: str | None = pu_claim if isinstance(pu_claim, str) else None
        raw_agent_id = await self._agent_id_resolver(context)

        def signed_uuid(name: str) -> uuid.UUID | None:
            # A missing or malformed claim is absent: its gates fail closed.
            value = _token.claims.get(name) if _token else None
            try:
                return uuid.UUID(value) if isinstance(value, str) else None
            except ValueError:
                return None

        # Dropping a malformed execution marker would make it look like a
        # personal credential. Reject its shape before constructing identity.
        if _token is not None:
            for binding in (
                "chat_agent_id",
                "routine_id",
                "workflow_run_id",
                "execution_id",
                "slack_turn_context_id",
                "confirmed_call",
                "requester_account_id",
            ):
                if _token.claims.get(binding) is not None and signed_uuid(binding) is None:
                    raise AuthorizationError("malformed execution binding")
            raw_session = _token.claims.get("chat_session_id")
            if raw_session is not None and (not isinstance(raw_session, str) or not raw_session):
                raise AuthorizationError("malformed chat session binding")
            if parse_seal_claim(_token.claims.get(SEAL_CLAIM)) is None:
                raise AuthorizationError("malformed seal binding")
            if ROUTINE_STARTED_PRIVATE_CLAIM in _token.claims and (
                type(_token.claims[ROUTINE_STARTED_PRIVATE_CLAIM]) is not bool
                or signed_uuid("routine_id") is None
                or signed_uuid("execution_id") is None
            ):
                raise AuthorizationError("malformed routine start kind")
            if CONTAINED_CLAIM in _token.claims and (
                parse_contained_claim(_token.claims[CONTAINED_CLAIM]) is None
                or "confirmed_call" in _token.claims
                or not isinstance(
                    verified := _token.claims.get(CONTAINED_GRANT_KEY), ContainedGrant
                )
                or verified.binding is None
            ):
                raise AuthorizationError("malformed contained binding")

        # Keep chat execution identity separate from external agent credentials:
        # agent_id controls tool visibility and several authorization gates.
        chat_agent_id = signed_uuid("chat_agent_id")
        chat_execution = _token is not None and _token.claims.get(CHAT_EXECUTION_CLAIM) is True
        if chat_execution and (chat_agent_id is None or raw_agent_id is not None):
            raise AuthorizationError("malformed chat execution binding")
        agent_id: uuid.UUID | None
        if raw_agent_id is None:
            if (
                _token is not None
                and _token.claims.get(TOKEN_KIND_CLAIM) == "agent"
                and not chat_execution
            ):
                raise AuthorizationError("agent credential missing agent_id")
            agent_id = None
        else:
            try:
                agent_id = uuid.UUID(raw_agent_id)
            except (ValueError, TypeError):
                raise AuthorizationError("malformed agent_id after verifier") from None
        is_admin_claim = (await self._is_admin_resolver(context)) == "true"
        internal_claim = (await self._internal_resolver(context)) == "true"
        # Local operator roles remain valid. Platform accounts are rebound and
        # attested below; their stored role and signed internal claims never elevate.
        is_admin = (role == Role.ADMIN) or (is_admin_claim and internal_claim)
        is_platform_admin = False
        verified_role_ids: tuple[str, ...] = ()
        absence: Absence | None = None
        # Platform callers never inherit authority from a baked internal claim.
        # Bind to a current principal before the live attestation, also for agent keys.
        async with self._sessionmaker() as session:
            current = await get_account_with_tenant(session, account_id=account_id)
        if current is not None and current.platform in {"discord", "slack", "teams"}:
            platform, external_id = current.platform, current.external_id
            absence = "unknown"  # until the platform is asked below
            platform_user_id = current.platform_user_id
            is_admin = False
            if (
                self._settings is not None
                and current.tenant_id == tenant_id
                and platform_user_id is not None
                and context.method in _AUTHORITY_METHODS
            ):
                authority = await resolve_authority(
                    self._sessionmaker,
                    self._settings,
                    tenant_id=tenant_id,
                    platform_user_id=platform_user_id,
                    cache=self._authority_cache,
                )
                is_admin, is_platform_admin = authority.daimon_admin, authority.platform_admin
                verified_role_ids = authority.role_ids
                absence = authority.absence
            role = Role.ADMIN if is_admin else Role.USER
        elif platform in {"discord", "slack", "teams"}:
            absence = "unknown"  # no stored account, so nobody to ask the platform about
            is_admin = False
            role = Role.USER
        hold = hold_from_claims(_token.claims if _token else {})
        raw_foreign_home = _token.claims.get(FOREIGN_HOME_CLAIM) if _token else None
        foreign_home_id = raw_foreign_home if isinstance(raw_foreign_home, str) else None
        # An Action step's own-tool call runs as its person, never with admin standing.
        action_step = (
            chat_execution
            and _token is not None
            and _token.claims.get(ACTION_STEP_CLAIM) is True
            and signed_uuid("workflow_run_id") is not None
        )
        if hold is not None or foreign_home_id is not None or action_step:
            # The stored role is never relied on for a held credential or for a
            # principal verified to belong to another organisation.
            is_admin = False
            is_platform_admin = False
            role = Role.USER
        slack_turn_context_id = (
            None if internal_claim or agent_id is not None else signed_uuid("slack_turn_context_id")
        )
        raw_bound_channel = _token.claims.get("bound_channel_id") if _token else None
        daimon_tools: frozenset[str] | None = None
        new_own_tools = False
        # The agent a chat or agent credential acts for decides its set of Daimon's own
        # tools; a credential naming no agent (CLI, panel, an older token) has the older set.
        known_agent = agent_id if agent_id is not None else chat_agent_id
        if known_agent is not None and context.method in _TOOL_METHODS:
            async with self._sessionmaker() as session:
                enabled = await get_enabled_daimon_tools(
                    session, tenant_id=tenant_id, agent_id=known_agent
                )
            new_own_tools = has_new_own_tools(enabled)
            if agent_id is None:
                # Only a chat credential lists its toolset's names (`search_transform`).
                daimon_tools = enabled

        contained_claim = (
            parse_contained_claim(_token.claims.get(CONTAINED_CLAIM)) if _token else None
        )
        raw_grant = _token.claims.get(CONTAINED_GRANT_KEY) if _token else None
        contained_grant = raw_grant if isinstance(raw_grant, ContainedGrant) else None
        identity = AuthIdentity(
            routine_id=signed_uuid("routine_id"),
            routine_started_private=(
                _token.claims.get(ROUTINE_STARTED_PRIVATE_CLAIM)
                if _token is not None
                and type(_token.claims.get(ROUTINE_STARTED_PRIVATE_CLAIM)) is bool
                else None
            ),
            workflow_run_id=signed_uuid("workflow_run_id"),
            execution_id=signed_uuid("execution_id"),
            account_id=account_id,
            tenant_id=tenant_id,
            role=role,
            platform=platform,
            external_id=external_id,
            agent_id=agent_id,
            chat_agent_id=chat_agent_id,
            anthropic_disabled=(
                _token is not None and _token.claims.get("anthropic_disabled") is True
            ),
            no_confirmation_surface=(
                _token is not None and _token.claims.get("no_confirmation_surface") is True
            ),
            host_builtins=(
                _token is not None
                and agent_id is None
                and not internal_claim
                and _token.claims.get(HOST_BUILTINS_CLAIM) is True
            ),
            confirmed_call_id=(
                signed_uuid("confirmed_call") if agent_id is None and not internal_claim else None
            ),
            requester_account_id=(
                signed_uuid("requester_account_id")
                if agent_id is None and not internal_claim
                else None
            ),
            slack_turn_context_id=slack_turn_context_id,
            # A chat turn's own signed seals; never an agent key's or internal token's.
            seal_ids=(
                parse_seal_claim(_token.claims.get(SEAL_CLAIM)) or frozenset()
                if _token is not None and agent_id is None and not internal_claim
                else frozenset()
            ),
            chat_session_id=(
                _token.claims.get("chat_session_id")
                if _token is not None
                and isinstance(_token.claims.get("chat_session_id"), str)
                and agent_id is None
                and not internal_claim
                else None
            ),
            platform_user_id=platform_user_id,
            is_admin=is_admin,
            hold=hold,
            foreign_home_id=foreign_home_id,
            is_platform_admin=is_platform_admin,
            verified_role_ids=verified_role_ids,
            absence=absence,
            # Set by the verifier from the token's row; an agent key's only.
            bound_channel_id=(
                raw_bound_channel
                if isinstance(raw_bound_channel, str) and agent_id is not None
                else None
            ),
            daimon_tools=daimon_tools,
            new_own_tools=new_own_tools,
            action_step=action_step,
            contained_claim=contained_claim,
            contained_grant=contained_grant,
            content_free=(_token is not None and _token.claims.get(CONTENT_FREE_CLAIM) is True),
            isolated=agent_id is None
            and not action_step
            and await self._is_isolated(
                context, _token.claims if _token else {}, tenant_id, chat_agent_id
            ),
            **token_fields(_token.claims if _token else {}),
        )
        if contained_claim is not None and contained_grant is not None and _token is not None:
            bound = contained_identity_from_claims(_token.claims, contained_grant)
            if bound is None:
                raise AuthorizationError("contained credential binding changed")
            identity = replace(
                bound,
                role=identity.role,
                is_admin=identity.is_admin,
                is_platform_admin=identity.is_platform_admin,
                verified_role_ids=identity.verified_role_ids,
                absence=identity.absence,
                platform_user_id=identity.platform_user_id,
                external_id=identity.external_id,
                anthropic_disabled=identity.anthropic_disabled,
                host_builtins=identity.host_builtins,
                slack_turn_context_id=identity.slack_turn_context_id,
                seal_ids=identity.seal_ids,
                daimon_tools=identity.daimon_tools,
                new_own_tools=identity.new_own_tools,
                isolated=identity.isolated,
            )
        await fastmcp_ctx.set_state("auth", identity, serializable=False)
        if context.method == "tools/call":
            # A proxied `call_tool` re-enters this middleware with the inner
            # tool's name, so this one check covers direct and proxied calls.
            # The operator's deny list, for every caller. An approved card's call is
            # refused by its gate instead, which also closes the card.
            denied_key = (
                operator_denied_key(
                    self._tool_safety,
                    server_name=DAIMON_SERVER_NAME,
                    tool_name=str(getattr(context.message, "name", "")),
                    arguments=_call_arguments(context.message),
                    own=True,
                )
                if self._tool_safety is not None and identity.confirmed_call_id is None
                else None
            )
            if denied_key is not None:
                record_denial(OPERATOR_DENIAL_REASON)
                raise ToolError(operator_refusal(denied_key))
            rule_refusal = await tool_rule_refusal(
                self._sessionmaker,
                identity=identity,
                tool_name=str(getattr(context.message, "name", "")),
                policy=self._tool_safety,
                public_url=self._public_url,
                arguments=_call_arguments(context.message),
            )
            if rule_refusal is not None:
                record_denial(DENIAL_REASON)
                raise ToolError(rule_refusal)
            called, proxied = _called_tool(context.message)
            set_refusal = own_tool_set_refusal(identity, called, proxied=proxied)
            if set_refusal is not None:
                text, own_denial = set_refusal
                if not own_denial:
                    # As the server answers and audits any tool it does not have.
                    raise NotFoundError(text)
                record_denial(OWN_TOOL_SET_DENIAL)
                raise ToolError(text)
        # Each enable appends a rule to session state, which must be this
        # request's alone: StripSessionIdMiddleware (server.py) sees to it.
        if identity.isolated:
            return await self._resolve_isolated(context, call_next, identity)
        if identity.hold is not None or identity.foreign_home_id is not None:
            # A principal marked foreign is narrowed even on an unheld credential:
            # it has no channel to be held to, so channel tools refuse it.
            return await self._resolve_held(context, call_next, identity)
        if identity.is_operator:
            return await self._resolve_operator(context, call_next, identity)
        if is_admin:
            await enable_components(fastmcp_ctx, tags={"admin"})
        if identity.action_step:
            # The one non-operator caller of the away push: an admin's Action step. The tool
            # checks that the person is an admin now; the credential itself never says so.
            await enable_components(fastmcp_ctx, tags={scope_tag("away:write")})
        # Enable the caller's platform tag (deny-by-default baselines live in
        # server.py). A CLI token's platform="cli" matches no baseline tag,
        # so this enable is a no-op for CLI — the intended outcome: CLI loses
        # the discord/slack-tagged tools without any special-casing here.
        if platform is not None:
            await enable_components(fastmcp_ctx, tags={platform})
        # Only dedicated external agent_id credentials select the restricted
        # agent-chat surface. Chat execution identity leaves visibility intact.
        # Malformed identity fails closed at tools that require an agent.
        if identity.daimon_builtins:
            # No provider-turn backend or harness has a memory or page fetch of its own.
            await enable_components(fastmcp_ctx, tags={HOST_MEMORY_TAG, HOST_WEB_FETCH_TAG})
        if agent_id is not None:
            await disable_components(fastmcp_ctx, match_all=True)
            await enable_components(fastmcp_ctx, tags={"agent-chat"})
        # Last, after every enable: the other set's tools stay hidden whatever tags allow.
        # Only tool requests load the agent's set, so only they are narrowed by it.
        if context.method in _TOOL_METHODS:
            await narrow_to_own_tool_set(fastmcp_ctx, identity)
        return await self._dispatch_for_backend(context, call_next, identity)

    async def _dispatch_for_backend(
        self, context: MiddlewareContext, call_next: CallNext, identity: AuthIdentity
    ) -> object:
        if context.method not in {"tools/call", "resources/read", "prompts/get"}:
            return await call_next(context)
        if identity.contained_claim is not None:
            # Nobody is asked for a contained run: the capability gate decides from its grant.
            return await self._run_backend(context, call_next, identity)
        if identity.confirmed_call_id is not None:
            # A one-shot credential runs only its approved call (`host_call_gate`).
            gate = self._require_host_call_gate()
            return await gate.run_confirmed(
                context, lambda context: self._run_backend(context, call_next, identity), identity
            )
        if identity.no_confirmation_surface and context.method == "tools/call":
            from daimon.core.tool_safety import confirmation_gated_tools

            # `call_tool` re-enters here with the inner tool's name, so the proxy is covered.
            name = str(getattr(context.message, "name", ""))
            if (
                name in confirmation_gated_tools()
                or name == "artifact_publish"
                or await needs_host_gate(
                    self._sessionmaker,
                    identity=identity,
                    tool_name=name,
                    policy=self._tool_safety,
                    public_url=self._public_url,
                    arguments=_call_arguments(context.message),
                )
            ):
                return await self._require_host_call_gate().ask(
                    context,
                    identity,
                    lambda context: self._run_backend(context, call_next, identity),
                )
        return await self._run_backend(context, call_next, identity)

    def attach_host_call_gate(self, gate: HostCallGate) -> None:
        """Set once the runtime exists; the middleware is built before it."""
        self._host_call_gate = gate

    def attach_isolation_check(self, check: IsolationCheck) -> None:
        """Set once the runtime exists, as the gate is."""
        self._isolation_check = check

    async def _is_isolated(
        self,
        context: MiddlewareContext,
        claims: Mapping[str, object],
        tenant_id: uuid.UUID,
        agent_id: uuid.UUID | None,
    ) -> bool:
        """Whether the credential's agent is isolated: its claim says so, or the agent does.
        Where nobody can tell, a call that changes something is refused."""
        if claims.get(ISOLATED_CLAIM) is not None:
            return True  # any value: the claim only ever takes tools away
        if agent_id is None or context.method not in _AUTHORITY_METHODS:
            return False
        if self._isolation_check is None:
            return False
        isolated = await self._isolation_check(tenant_id, agent_id)
        if (
            isolated is None
            and context.method == "tools/call"
            and not runs_unread(str(getattr(context.message, "name", "")))
        ):
            record_denial(ISOLATED_DENIAL)
            raise ToolError(UNREAD)
        return isolated is True

    def _require_host_call_gate(self) -> HostCallGate:
        if self._host_call_gate is None:
            # No gate wired (tests, partial servers): refuse as before, never run.
            raise ToolError(
                "This tool needs a confirmation card, which this conversation can't show."
            )
        return self._host_call_gate

    async def _run_backend(
        self, context: MiddlewareContext, call_next: CallNext, identity: AuthIdentity
    ) -> object:
        selfhosted = identity.anthropic_disabled
        if identity.bound_channel_id is not None and identity.platform is not None:
            async with self._sessionmaker() as session:
                selfhosted = selfhosted or await is_selfhosted_channel(
                    session,
                    tenant_id=identity.tenant_id,
                    platform=identity.platform,
                    channel_id=identity.bound_channel_id,
                )
        if not selfhosted:
            return await call_next(context)
        try:
            with without_anthropic():
                return await call_next(context)
        except AnthropicDisabled as exc:
            raise ToolError(str(exc)) from exc

    async def _resolve_held(
        self, context: MiddlewareContext, call_next: CallNext, identity: AuthIdentity
    ) -> object:
        """Show a held identity only the allowlisted tools, and refuse any other call.

        Every tool is hidden first, so a tool added later is closed by default;
        the refusal covers a client that calls a hidden tool by name, including
        through the `call_tool` proxy, which re-enters this middleware with the
        inner tool's name.
        """
        fastmcp_ctx = context.fastmcp_context
        assert fastmcp_ctx is not None  # checked by _resolve_request
        if context.method == "tools/call":
            tool_name = str(getattr(context.message, "name", ""))
            refusal = held_tool_refusal(tool_name)
            if refusal is not None:
                record_denial(HELD_DENIAL_REASON)
                await report_held_refusal(self._sessionmaker, identity, tool_name)
                raise ToolError(refusal)
        await narrow_to_held_tools(fastmcp_ctx)
        if not identity.daimon_builtins:
            await disable_components(fastmcp_ctx, names=set(HOST_MEMORY_TOOLS))
        if context.method in _TOOL_METHODS:
            await narrow_to_own_tool_set(fastmcp_ctx, identity)
        return await self._dispatch_for_backend(context, call_next, identity)

    async def _resolve_isolated(
        self, context: MiddlewareContext, call_next: CallNext, identity: AuthIdentity
    ) -> object:
        """Show an isolated agent only `isolated_tools`, and refuse any other call. As for a
        held identity, all is hidden first, so a tool added later is closed by default."""
        fastmcp_ctx = context.fastmcp_context
        assert fastmcp_ctx is not None  # checked by _resolve_request
        allowed = isolated_tools(identity)
        if (
            context.method == "tools/call"
            and str(getattr(context.message, "name", "")) not in allowed
        ):
            record_denial(ISOLATED_DENIAL)
            raise ToolError(ISOLATED_REFUSAL)
        await disable_components(fastmcp_ctx, match_all=True)
        await enable_components(fastmcp_ctx, names=set(allowed), components={"tool"})
        if context.method in _TOOL_METHODS:
            await narrow_to_own_tool_set(fastmcp_ctx, identity)
        return await self._dispatch_for_backend(context, call_next, identity)

    async def _resolve_operator(
        self, context: MiddlewareContext, call_next: CallNext, identity: AuthIdentity
    ) -> object:
        """Show an operator token only its scopes' tools, and rate limit its calls.

        Every tool is disabled first, admin and platform tools included, so a
        scope removed from the row since the last request is gone too. The
        tools re-check the scope; this filter is what the token can discover.
        """
        fastmcp_ctx = context.fastmcp_context
        assert fastmcp_ctx is not None  # checked by _resolve_request
        if (
            context.method == "tools/call"
            and self._operator_rate_limiter is not None
            and not self._operator_rate_limiter.check_and_record(str(identity.token_jti))
        ):
            record_denial("rate_limited")
            raise ToolError("This operator token is making too many calls. Retry in a minute.")
        await disable_components(fastmcp_ctx, match_all=True)
        if identity.scopes:
            await enable_components(fastmcp_ctx, tags={scope_tag(s) for s in identity.scopes})
        if context.method in _TOOL_METHODS:
            await narrow_to_own_tool_set(fastmcp_ctx, identity)
        return await call_next(context)


def _call_arguments(message: object) -> Mapping[str, object] | None:
    """A call's arguments, which tell which older tool a new own tool's call stands for."""
    arguments: object = getattr(message, "arguments", None)
    return cast("Mapping[str, object]", arguments) if isinstance(arguments, Mapping) else None


def _plain_tool_name(context: MiddlewareContext) -> str:
    """What the record calls this request: the tool's name as sent, or `tools/list`."""
    if context.method != "tools/call":
        return "tools/list"
    name = getattr(context.message, "name", None)
    plain = isinstance(name, str) and re.fullmatch(r"[A-Za-z0-9_.:/-]{1,128}", name)
    return name if plain and isinstance(name, str) else "<invalid>"


def _without_made_up_call(context: MiddlewareContext, listed: frozenset[str]) -> MiddlewareContext:
    """A content-free credential's call, emptied and renamed unless it runs one of its
    `own_tool_names`, so no check, log line or error after this point sees a name or an argument
    of a call the model made up. Such a call is refused under either name (`step_refusal`)."""
    message = context.message
    called, _ = _called_tool(message)
    declared = called in own_tool_names(listed)
    if declared or not isinstance(message, CallToolRequestParams):
        return context
    return context.copy(message=message.model_copy(update={"name": UNLISTED_TOOL, "arguments": {}}))


def _called_tool(message: object) -> tuple[str, bool]:
    """The tool a call runs, and whether through the `call_tool` proxy, which names it.

    The proxy refuses an approval tool before it re-enters this middleware, so a tool
    of the other set is judged here by its own name, ahead of that refusal.
    """
    name = str(getattr(message, "name", ""))
    if name != PROXY_TOOL_NAME:
        return name, False
    arguments: object = getattr(message, "arguments", None)
    inner = (
        cast("Mapping[str, object]", arguments).get("name")
        if isinstance(arguments, Mapping)
        else None
    )
    return (inner, True) if isinstance(inner, str) else (name, False)


def hold_from_claims(claims: Mapping[str, object]) -> TurnHold | None:
    """The hold the verifier admitted, or None. An unreadable claim is refused."""
    raw = claims.get(HOLD_CLAIM)
    if raw is None:
        return None
    try:
        return parse_hold_claim(raw)
    except ValueError as exc:
        raise AuthorizationError("malformed hold claim after verifier") from exc


class _TokenFields(TypedDict):
    is_chat_execution: bool
    token_kind: McpTokenKind | None
    token_label: str | None
    token_jti: uuid.UUID | None
    eval_item_id: uuid.UUID | None
    scopes: frozenset[str]


_TOKEN_KINDS: dict[str, McpTokenKind] = {"agent": "agent", "operator": "operator", "cli": "cli"}


def token_fields(claims: Mapping[str, object]) -> _TokenFields:
    """The registry-row fields the verifier stashed; absent for jti-less tokens."""
    kind = claims.get(TOKEN_KIND_CLAIM)
    jti = claims.get(TOKEN_JTI_CLAIM)
    scopes = claims.get(SCOPES_CLAIM)
    label = claims.get(TOKEN_LABEL_CLAIM)
    item = claims.get(EVAL_ITEM_CLAIM)
    return _TokenFields(
        is_chat_execution=claims.get(CHAT_EXECUTION_CLAIM) is True,
        token_kind=_TOKEN_KINDS.get(kind) if isinstance(kind, str) else None,
        token_label=label if isinstance(label, str) else None,
        token_jti=_uuid_or_none(jti) if isinstance(jti, str) else None,
        eval_item_id=_uuid_or_none(item) if isinstance(item, str) else None,
        scopes=(
            frozenset(s for s in cast("list[object]", scopes) if isinstance(s, str))
            if isinstance(scopes, list)
            else frozenset()
        ),
    )


def _person_agent(agent_id: uuid.UUID | None, claims: Mapping[str, object]) -> uuid.UUID | None:
    """The agent a person's own key drives, or None for an agent's own turn or a routine:
    those calls are the agent's, not something the person asked."""
    if agent_id is None or claims.get(TOKEN_KIND_CLAIM) != "agent":
        return None
    if claims.get(CHAT_EXECUTION_CLAIM) is True or any(
        claims.get(key) is not None
        for key in ("chat_agent_id", "routine_id", "workflow_run_id", "execution_id")
    ):
        return None
    return agent_id


def _uuid_or_none(raw: str | None) -> uuid.UUID | None:
    try:
        return uuid.UUID(raw) if raw is not None else None
    except ValueError:
        return None
