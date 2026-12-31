"""`/connectors/{server_key}`: a provider turn's MCP connectors, called by Daimon.

The provider sends the turn's own Daimon credential; Daimon resolves the key in
that turn's tenant and agent, gates each call (`daimon.core.connector_relay`)
and calls the connector with a token the provider never sees. Only `initialize`,
`tools/list` and `tools/call` are served; nothing is streamed back.
"""

from __future__ import annotations

import asyncio
import json
import time
import uuid
from collections.abc import Awaitable, Callable, Mapping, Sequence
from contextlib import AbstractAsyncContextManager, AbstractContextManager, nullcontext
from contextvars import ContextVar
from dataclasses import dataclass, replace
from datetime import UTC, datetime, timedelta
from functools import partial
from typing import TYPE_CHECKING, Final, Literal, Protocol, cast
from urllib.parse import urlsplit

import httpx
import structlog
from daimon.adapters.mcp.auth.verifier import (
    CHAT_EXECUTION_CLAIM,
    FOREIGN_HOME_CLAIM,
    TOKEN_JTI_CLAIM,
    TOKEN_LABEL_CLAIM,
    DaimonJWTVerifier,
)
from daimon.adapters.mcp.contained_access import (
    ConnectionTarget,
    ContainedDecision,
    DeclaredTarget,
    decision_claims,
)
from daimon.adapters.mcp.door_relay import (
    SessionRequest,
    log_hosted_refusal,
    receiver_tool_error,
    served_receiver,
)
from daimon.adapters.mcp.door_transport import canonical_path, is_error
from daimon.adapters.mcp.eval_mcp import answer_relayed
from daimon.adapters.mcp.identity_relay import (
    REFUSED_TEXT,
    SignedCaller,
    SignedServers,
    read_capped_body,
)
from daimon.adapters.mcp.middleware.host_call_gate import schema_problem
from daimon.adapters.mcp.provider_signing import (
    ProviderDMJob,
    SignedReach,
    SignedRefused,
    classify_provider_dm_job,
    provider_caller,
    signed_server,
)
from daimon.core import host_calls
from daimon.core.caller_proof import (
    REFUSE_NO_ELIGIBLE_SPACE,
    REFUSE_UNSUPPORTED_RUN_PERSONAL_GOOGLE,
    REFUSE_UNVERIFIED_ROUTINE_DESTINATION,
    REFUSE_UNVERIFIED_STEP_PLACE,
    REFUSE_WRITE_NEEDS_PERSON,
)
from daimon.core.company_data_calls import CallLog, OpenCall, called_tool, note, open_call
from daimon.core.config import McpOAuthClientSettings
from daimon.core.connections.agent_use import own_turn
from daimon.core.connections.moved import over_https, still_served
from daimon.core.connector_relay import (
    CACHE_TTL_S,
    RELAY_PATH,
    Connector,
    ToolsCache,
    record_connector_access,
    relay_verdict,
)
from daimon.core.db_transient import is_database_io_failure
from daimon.core.door_hosted import HostedCredential
from daimon.core.door_selection import tool_fit
from daimon.core.door_send import may_send_write
from daimon.core.evals.eval_tenant import EVAL_TENANT_ID, is_eval_tenant
from daimon.core.evals.world.dispatch import FakeWorld
from daimon.core.features.snapshot import deployment_on
from daimon.core.lead_intake_execution import WorkflowExecution
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.ma_resolver import find_agent_by_derived_uuid_cached
from daimon.core.mcp_auth import (
    ACTION_STEP_CLAIM,
    CONTAINED_CLAIM,
    OPENAI_PINNED_MCP_LABEL,
    OPENAI_TEMPLATE_MCP_LABEL,
    ROUTINE_STARTED_PRIVATE_CLAIM,
    TEMPLATE_TURN_PROVIDERS,
    SessionCredential,
)
from daimon.core.mcp_hold import HOLD_CLAIM, held_connectors, parse_hold_claim
from daimon.core.mcp_identity import (
    PRIVATE_DRAFT,
    SESSION_KIND_CLAIM,
    identity_relay_urls,
    parse_session_kind,
)
from daimon.core.mcp_oauth.flow import McpOAuthFlowError
from daimon.core.mcp_server_url import GITHUB_COPILOT_MCP_URL, github_router_url, same_mcp_url
from daimon.core.mcp_tool_call import (
    INTERACTIVE_LIMITS,
    PROTOCOL_VERSION,
    McpCallError,
    McpToolSession,
    mcp_tool_session,
    strict_json,
)
from daimon.core.ops_catalog import OpsCode
from daimon.core.ops_events import OpsEvent, report_ops_event
from daimon.core.pressed_call import ASKED, PressedCall, asked_by
from daimon.core.provider_routine import routine_scope_thread
from daimon.core.session_seal import SEAL_CLAIM, parse_seal_claim
from daimon.core.stores import host_call_cards as cards
from daimon.core.stores.accounts import get_account_with_tenant
from daimon.core.stores.audience_facts import FACTS_WAIT_S
from daimon.core.stores.domain import HostedReceiverOriginRow
from daimon.core.stores.mcp_tokens import revoke_mcp_token
from daimon.core.stores.turn_origins import get_session_origin
from daimon.core.switch_cards import SWITCH_CARD_MAX_S
from daimon.core.tool_safety import ToolCall, operator_denied_key, operator_refusal
from daimon.core.turn.approvals import origin_rule_lookup
from daimon.core.workflows.agent_step import running_step_decider
from daimon_door import is_write, may_run_under_sitting, needs_exact_card
from fastmcp.server.auth.auth import TokenVerifier
from pydantic import JsonValue
from starlette.requests import Request
from starlette.responses import JSONResponse, Response

if TYPE_CHECKING:
    from anthropic.types.beta import BetaManagedAgentsAgent
    from cryptography.fernet import MultiFernet
    from daimon.adapters.mcp.runtime import McpRuntime
    from daimon.core.config import Settings
    from daimon.core.mcp_oauth.connector_tokens import HttpFactory
    from daimon.core.stores.domain import TurnOriginRow
    from daimon.core.stores.host_call_cards import HostCallCardRow
    from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

log = structlog.get_logger(__name__)
_ACTIVE_CONTAINMENT: ContextVar[DeclaredTarget | ConnectionTarget | None] = ContextVar(
    "active_contained_relay_target", default=None
)

CONNECTOR_ROUTE: Final = RELAY_PATH + "/{server_key}"
FEATURE: Final = "mcp_connector_relay"
# The FastMCP bearer challenge OpenAI sees on the main MCP route.
_INVALID_TOKEN_DESCRIPTION: Final = (
    "Authentication failed. The provided bearer token is invalid, expired, or no longer "
    "recognized by the server. To resolve: clear authentication tokens in your MCP client "
    "and reconnect. Your client should automatically re-register and obtain new tokens."
)
RECONNECT_TEXT: Final = "This connector needs signing in again: the person can press Reconnect."
GITHUB_TEXT: Final = "This agent can't reach GitHub here. Ask an admin to check its repositories."
FAILED_TEXT: Final = "The connector didn't answer. Try again later."
# "Try again" makes the step's `retry` apply: an Action only reads, so another try is safe.
_DATA_ERROR_TEXT: Final = (
    "The data server reported an error for this call. Try again. If it keeps failing, check "
    "what the step sends, or ask an admin."
)
HOSTED_UNAVAILABLE_TEXT: Final = "I couldn’t use this data server. Please try again."
UNKNOWN_RESULT_TEXT: Final = "I couldn't confirm whether this finished. Check before asking again."
_OUTCOME_MAX: Final = 2000


@dataclass(slots=True)
class _RelayProgress:
    failure_kind: str = "discovery"
    dispatched: bool = False
    #: This request took its pressed card to run the call (`_run_confirmed`).
    card_taken: bool = False
    lookup: Literal["origin_lookup", "agent_lookup"] | None = None


@dataclass(frozen=True, slots=True)
class RelayTurn:
    """The provider turn a relay request belongs to, read from its verified credential."""

    tenant_id: uuid.UUID
    account_id: uuid.UUID
    agent_id: uuid.UUID
    chat_session_id: str
    platform: str
    external_id: str | None
    """The Discord server, Slack workspace or Teams organisation, for posting there."""
    requester_account_id: uuid.UUID | None
    held: bool
    confirmed_call_id: uuid.UUID | None
    token_jti: uuid.UUID | None
    carded: bool = True
    """A provider turn's credential, whose asks become cards; else a self-hosted harness's,
    which asks the person itself (`host_calls.gate_path`), except at a signed server."""
    expires_at: datetime | None = None
    #: The workflow run whose agent step this turn is (`workflow_execution`), if any.
    workflow_run_id: uuid.UUID | None = None
    #: Its lane's grant (`lane_grant`): which of the run's running steps this turn is.
    execution_id: uuid.UUID | None = None
    #: Set while the person belongs to another organisation, as the verifier reads it live.
    foreign_home_id: str | None = None

    @property
    def requester(self) -> uuid.UUID:
        return self.requester_account_id or self.account_id

    @property
    def shared(self) -> bool:
        """A shared thread's turn (it alone signs a requester): only agent-wide sign-ins apply."""
        return self.requester_account_id is not None


class LoadConnectors(Protocol):
    """The turn's agent's connectors; `agent` is that agent when it was read already."""

    def __call__(
        self, turn: RelayTurn, origin: TurnOriginRow, agent: BetaManagedAgentsAgent | None = None, /
    ) -> Awaitable[Mapping[str, Connector]]: ...


LoadHostedAgent = Callable[
    ["RelayTurn", "TurnOriginRow"],
    Awaitable[tuple[Mapping[str, Connector], "BetaManagedAgentsAgent"] | None],
]
#: The saved agent a turn's credential names; None when it can't be read.
LoadAgent = Callable[["RelayTurn"], Awaitable["BetaManagedAgentsAgent | None"]]
TokenFor = Callable[[RelayTurn, Connector], Awaitable[str | None]]
OpenSession = Callable[[str, str | None], AbstractAsyncContextManager[McpToolSession]]
SignedDoor = Callable[[SessionRequest], Awaitable[Response]]
PostCard = Callable[[RelayTurn, "TurnOriginRow", "HostCallCardRow"], Awaitable[bool]]
Tools = tuple[dict[str, JsonValue], ...]


@dataclass(frozen=True, slots=True)
class _Reach:
    """How one request reaches its connector."""

    #: What a cached tool list is kept for: the sign-in, or with none the agent, or for a
    #: signed server the turn.
    listed_for: str
    open: Callable[[], AbstractAsyncContextManager[McpToolSession]]
    #: Whether Daimon signs for the server, and then the proven turn a card records.
    signed: bool = False
    asked: dict[str, str | None] | None = None


def interactive_session(url: str, token: str | None) -> AbstractAsyncContextManager[McpToolSession]:
    return mcp_tool_session(url, token, limits=INTERACTIVE_LIMITS)


def _uuid(raw: object) -> uuid.UUID | None:
    try:
        return uuid.UUID(raw) if isinstance(raw, str) else None
    except ValueError:
        return None


def _chat_turn(claims: Mapping[str, object], *, action: bool = False) -> RelayTurn | None:
    """The turn that any chat credential names; `relay_turn` and `session_credential` pick.
    `action`: a workflow Action's one-call credential, which has no session."""
    account, tenant = _uuid(claims.get("sub")), _uuid(claims.get("tenant_id"))
    agent, session = _uuid(claims.get("chat_agent_id")), claims.get("chat_session_id")
    platform, exp = claims.get("platform"), claims.get("exp")
    if action:
        session = f"action:{claims.get('execution_id')}" if session is None else None
    if (
        account is None
        or tenant is None
        or agent is None
        or not isinstance(session, str)
        or not session
        or not isinstance(platform, str)
        or claims.get(CHAT_EXECUTION_CLAIM) is not True
        # A malformed binding must not read as "no requester": refuse it, as identity does.
        or any(
            claims.get(name) is not None and _uuid(claims.get(name)) is None
            for name in (
                "requester_account_id",
                "confirmed_call",
                TOKEN_JTI_CLAIM,
                "workflow_run_id",
                "execution_id",
            )
        )
    ):
        return None
    external_id, foreign = claims.get("external_id"), claims.get(FOREIGN_HOME_CLAIM)
    return RelayTurn(
        tenant_id=tenant,
        account_id=account,
        agent_id=agent,
        chat_session_id=session,
        platform=platform,
        external_id=external_id if isinstance(external_id, str) else None,
        requester_account_id=_uuid(claims.get("requester_account_id")),
        held=claims.get(HOLD_CLAIM) is not None,
        confirmed_call_id=_uuid(claims.get("confirmed_call")),
        token_jti=_uuid(claims.get(TOKEN_JTI_CLAIM)),
        carded=claims.get("no_confirmation_surface") is True,
        expires_at=datetime.fromtimestamp(exp, UTC) if isinstance(exp, int) else None,
        workflow_run_id=_uuid(claims.get("workflow_run_id")),
        execution_id=_uuid(claims.get("execution_id")),
        foreign_home_id=foreign if isinstance(foreign, str) else None,
    )


def relay_turn(claims: Mapping[str, object]) -> RelayTurn | None:
    """The turn a provider-turn or self-hosted chat credential names; None for any other."""
    # A provider turn's credential (cards) or a self-hosted harness's (asks itself);
    # Managed Agents call connectors natively. Only a pressed card names a call.
    if claims.get("no_confirmation_surface") is True or (
        claims.get("anthropic_disabled") is True and "confirmed_call" not in claims
    ):
        return _chat_turn(claims)
    return None


def session_credential(claims: Mapping[str, object]) -> SessionCredential | None:
    """The Managed Agents session a chat credential names; None for one `relay_turn` serves."""
    turn, hold = _chat_turn(claims), claims.get(HOLD_CLAIM)
    if (
        turn is None
        or claims.get("no_confirmation_surface") is True
        or claims.get("anthropic_disabled") is True
        or turn.shared
        or turn.confirmed_call_id is not None
        or turn.token_jti is None
        or turn.expires_at is None
    ):
        return None
    asker = claims.get("platform_user_id")
    raw_routine = claims.get("routine_id")
    routine = _uuid(raw_routine)
    raw_started_private = claims.get(ROUTINE_STARTED_PRIVATE_CLAIM)
    if ROUTINE_STARTED_PRIVATE_CLAIM in claims and (
        type(raw_started_private) is not bool or routine is None
    ):
        return None
    if raw_routine is not None and (
        routine is None or turn.execution_id is None or turn.workflow_run_id is not None
    ):
        return None
    if raw_routine is None and (turn.execution_id is None) != (turn.workflow_run_id is None):
        return None
    try:
        return SessionCredential(
            tenant_id=turn.tenant_id,
            account_id=turn.account_id,
            agent_id=turn.agent_id,
            grant=turn.chat_session_id,
            hold=None if hold is None else parse_hold_claim(hold),
            jti=turn.token_jti,
            expires_at=turn.expires_at,
            asker_user_id=asker if isinstance(asker, str) else None,
            session_kind=parse_session_kind(claims.get(SESSION_KIND_CLAIM)),
            routine_execution=(
                (routine, turn.execution_id)
                if routine is not None and turn.execution_id is not None
                else None
            ),
            routine_started_private=raw_started_private
            if type(raw_started_private) is bool
            else None,
            workflow_execution=(
                WorkflowExecution(turn.workflow_run_id, turn.execution_id)
                if turn.workflow_run_id is not None and turn.execution_id is not None
                else None
            ),
        )
    except ValueError:
        return None


def _action_credential(
    claims: Mapping[str, object],
) -> tuple[RelayTurn, SessionCredential] | None:
    """The running Action that a one-call credential (`ACTION_STEP_CLAIM`) names."""
    turn = _chat_turn(claims, action=True)
    if (
        turn is None
        or claims.get(ACTION_STEP_CLAIM) is not True
        or claims.get("routine_id") is not None
        or turn.held
        or turn.shared
        or turn.confirmed_call_id is not None
        or turn.token_jti is None
        or turn.expires_at is None
        or turn.workflow_run_id is None
        or turn.execution_id is None
    ):
        return None
    credential = SessionCredential(
        tenant_id=turn.tenant_id,
        account_id=turn.account_id,
        agent_id=turn.agent_id,
        grant=turn.chat_session_id,
        hold=None,
        jti=turn.token_jti,
        expires_at=turn.expires_at,
        asker_user_id=None,
        workflow_execution=WorkflowExecution(turn.workflow_run_id, turn.execution_id),
        connection=True,
        action_step=True,
    )
    return turn, credential


def _run_credential(
    claims: Mapping[str, object],
    turn: RelayTurn | None,
    scope: str | None,
    *,
    dm_facts: bool = False,
) -> SessionCredential | SignedRefused | None:
    """What a routine's or workflow step's turn on OpenAI or Gemini calls a data server with, as
    a Claude one's session does. Its label, which only an agent template's own turn gets, names
    the provider. None for any other turn, and for a routine outside its own `scope`, as one
    that posts to a DM is; the signed handler proves the run itself."""
    dm_job = classify_provider_dm_job(claims, turn, enabled=dm_facts)
    if isinstance(dm_job, SignedRefused):
        return dm_job
    if dm_job is not None and parse_session_kind(claims.get(SESSION_KIND_CLAIM)) != "private":
        return SignedRefused("caller_not_proven")
    provider = TEMPLATE_TURN_PROVIDERS.get(str(claims.get(TOKEN_LABEL_CLAIM)))
    if (
        turn is None
        or provider is None
        or turn.execution_id is None
        or turn.token_jti is None
        or turn.expires_at is None
    ):
        return SignedRefused("caller_not_proven") if dm_job is not None else None
    routine, run_id = _uuid(claims.get("routine_id")), turn.workflow_run_id
    if (routine is None) == (run_id is None):
        return SignedRefused("caller_not_proven") if dm_job is not None else None
    hosted_dm = isinstance(dm_job, ProviderDMJob)
    if hosted_dm and (routine != dm_job.routine_id or turn.execution_id != dm_job.execution_id):
        return SignedRefused("caller_not_proven")
    seals = parse_seal_claim(claims.get(SEAL_CLAIM))
    if seals is None:
        if dm_job is not None:
            return SignedRefused("caller_not_proven")
        seals = frozenset[str]()  # A credential without DM facts keeps main's outcome.
    if routine is not None and scope != routine_scope_thread(routine) and not hosted_dm:
        return None
    asker = claims.get("platform_user_id")
    return SessionCredential(
        turn.tenant_id,
        turn.account_id,
        turn.agent_id,
        turn.chat_session_id,
        None,
        turn.token_jti,
        turn.expires_at,
        asker if isinstance(asker, str) else None,
        session_kind="private" if hosted_dm else "room",
        routine_execution=None if routine is None else (routine, turn.execution_id),
        workflow_execution=None if run_id is None else WorkflowExecution(run_id, turn.execution_id),
        provider=provider,
        seal_ids=seals,
    )


def _awaits_turn(
    claims: Mapping[str, object], turn: RelayTurn | None, credential: SessionCredential | None
) -> bool:
    return (
        claims.get("no_confirmation_surface") is True
        and turn is None
        and credential is None
        and claims.get(TOKEN_LABEL_CLAIM) in (OPENAI_TEMPLATE_MCP_LABEL, OPENAI_PINNED_MCP_LABEL)
        and _uuid(claims.get("tenant_id")) != EVAL_TENANT_ID
    )


def _reply(request_id: JsonValue, result: Mapping[str, JsonValue]) -> Response:
    return JSONResponse({"jsonrpc": "2.0", "id": request_id, "result": dict(result)})


def _error(request_id: JsonValue, code: int, message: str) -> Response:
    return JSONResponse(
        {"jsonrpc": "2.0", "id": request_id, "error": {"code": code, "message": message}}
    )


def _handshake(request_id: JsonValue, method: str, key: str) -> Response | None:
    """The answer to anything but a list or a call, alike for connectors and receivers."""
    if method == "initialize":
        return _reply(
            request_id,
            {
                "protocolVersion": PROTOCOL_VERSION,
                "capabilities": {"tools": {}},
                "serverInfo": {"name": key, "version": "0"},
            },
        )
    if method == "ping":
        return _reply(request_id, {})
    if method not in ("tools/list", "tools/call"):
        return _error(request_id, -32601, "Method not found")
    return None


def _hosted_result(request_id: JsonValue, method: str, text: str) -> Response:
    if method == "tools/list":
        return _reply(request_id, {"tools": []})
    return receiver_tool_error(request_id, text)


def _hosted_refusal(
    key: str,
    request_id: JsonValue,
    method: str,
    reason: str,
    *,
    text: str = HOSTED_UNAVAILABLE_TEXT,
) -> Response:
    # A fail-closed answer is already a normal MCP result, so the hosted
    # failure wrapper leaves it alone and does not report a connector error.
    log_hosted_refusal(key, method, reason)
    note("refused", reason)
    return _hosted_result(request_id, method, text)


def _rpc_body(response: Response) -> dict[str, JsonValue]:
    try:
        body = strict_json(bytes(response.body).decode("utf-8"))
    except (McpCallError, UnicodeDecodeError):
        return {}
    return body if isinstance(body, dict) else {}


def _tool_text(text: str) -> dict[str, JsonValue]:
    return {"content": [{"type": "text", "text": text}], "isError": True}


async def _read_message(
    request: Request,
) -> tuple[dict[str, JsonValue], bytes] | Response:
    body = await read_capped_body(request)
    if body is None:
        return Response(status_code=413)
    try:
        message = strict_json(body.decode("utf-8"))
    except (McpCallError, UnicodeDecodeError):
        return _error(None, -32700, "Parse error")
    if not isinstance(message, dict) or not isinstance(message.get("method"), str):
        return _error(None, -32600, "Invalid request")
    return message, body


class ConnectorRelay:
    """Serve one deployment's relay route; every dependency that leaves the process is injected."""

    def __init__(
        self,
        *,
        auth: TokenVerifier,
        settings: Settings,
        sessionmaker: async_sessionmaker[AsyncSession],
        public_url: str,
        load_connectors: LoadConnectors,
        token_for: TokenFor,
        post_card: PostCard,
        open_session: OpenSession = interactive_session,
        tools: ToolsCache | None = None,
        clock: Callable[[], datetime] = lambda: datetime.now(UTC),
        monotonic: Callable[[], float] = time.monotonic,
        world: FakeWorld | None = None,
        signed_door: SignedDoor | None = None,
        signed: SignedServers | None = None,
        load_hosted_agent: LoadHostedAgent | None = None,
        load_agent: LoadAgent | None = None,
        calls: CallLog | None = None,
        runtime: McpRuntime | None = None,
    ) -> None:
        self._auth, self._settings, self._sessionmaker = auth, settings, sessionmaker
        self._public_url = public_url
        self._route_prefix = urlsplit(public_url).path.rstrip("/") + RELAY_PATH
        self._load, self._token_for, self._post_card = load_connectors, token_for, post_card
        self._load_hosted_agent, self._load_agent = load_hosted_agent, load_agent
        self._calls = calls
        self._runtime = runtime
        self._open, self._clock, self._monotonic = open_session, clock, monotonic
        self._tools = tools or ToolsCache(clock=monotonic)
        self._world, self._signed_door, self._signed = world, signed_door, signed
        self._connectors: dict[
            tuple[uuid.UUID, uuid.UUID, bool, bool], tuple[float, Mapping[str, Connector]]
        ]
        self._connectors = {}

    async def handle(self, request: Request) -> Response:
        header = request.headers.get("authorization", "")
        key = str(request.path_params["server_key"])
        declared = any(door.name == key for door in self._settings.mcp_identity.doors)
        access = None
        if header.lower().startswith("bearer "):
            token = header[len("bearer ") :]
            if (
                declared
                and isinstance(self._auth, DaimonJWTVerifier)
                and canonical_path(request, f"{self._route_prefix}/{key}")
            ):
                try:
                    access = await self._auth.verify_receiver_token(token, receiver=key)
                except Exception as error:
                    if request.method != "POST" or not is_database_io_failure(error):
                        raise
                    parsed = await _read_message(request)
                    if isinstance(parsed, Response):
                        raise
                    message, _ = parsed
                    method = str(message["method"])
                    answer: Response | None = None
                    if "id" not in message:
                        if method == "notifications/initialized":
                            answer = Response(status_code=202)
                    elif method == "tools/list":
                        answer = _reply(message["id"], {"tools": []})
                    elif method in ("initialize", "ping"):
                        answer = _handshake(message["id"], method, key)
                    if answer is None:
                        raise
                    log.warning(
                        "door.verifier_unavailable",
                        server=key,
                        method=method,
                        error_type=type(error).__name__,
                    )
                    return answer
            else:
                access = await self._auth.verify_token(token)
        claims = access.claims if access is not None else {}
        turn = relay_turn(claims)
        credential = session_credential(claims)
        # Only the verifier can identify a registered provider turn, even when
        # its token is no longer bound to an origin.
        provider_turn = claims.get("no_confirmation_surface") is True
        unbound = turn is None and credential is None
        if unbound and not provider_turn:
            if claims.get("anthropic_disabled") is True:
                return Response(status_code=403)
            if request.method != "POST" or not declared:
                return Response(status_code=401 if access is None else 403)
        if self._switched_off(turn, claims) and (not provider_turn or request.method != "POST"):
            return Response(status_code=404)
        if request.method != "POST":
            return Response(status_code=405)
        parsed = await _read_message(request)
        if isinstance(parsed, Response):
            return parsed
        message, raw_body = parsed
        method = str(message["method"])
        if (
            method == "initialize"
            and "id" in message
            and CONTAINED_CLAIM not in claims
            and _awaits_turn(claims, turn, credential)
        ):
            # OpenAI discovers servers on session creation and retries a refused
            # initialize at turn start, when its vault holds the bound credential.
            log_hosted_refusal(key, method, "turn_unbound")
            return JSONResponse(
                {"error": "invalid_token", "error_description": _INVALID_TOKEN_DESCRIPTION},
                status_code=401,
                headers={
                    "WWW-Authenticate": (
                        'Bearer error="invalid_token", '
                        f'error_description="{_INVALID_TOKEN_DESCRIPTION}"'
                    )
                },
            )
        return await self.answer(key, claims, message, raw_body)

    def _switched_off(self, turn: RelayTurn | None, claims: Mapping[str, object]) -> bool:
        """Whether the relay's feature is off for a turn it serves."""
        if turn is None and claims.get("no_confirmation_surface") is not True:
            return False
        platform = turn.platform if turn is not None else claims.get("platform")
        return not isinstance(platform, str) or not deployment_on(self._settings, FEATURE, platform)

    async def answer(
        self,
        key: str,
        claims: Mapping[str, object],
        message: dict[str, JsonValue],
        raw_body: bytes,
        *,
        connection: bool = False,
        by_rule: bool = False,
        connection_id: uuid.UUID | None = None,
        connection_url: str | None = None,
        decision: ContainedDecision | None = None,
    ) -> Response:
        """Resolve one contained allowance before discovery, OAuth, or an upstream request.
        `decision` is the one already made for the tool call that this request serves."""
        params = message.get("params")
        tool = params.get("name") if isinstance(params, dict) else None
        arguments = params.get("arguments") if isinstance(params, dict) else None
        method = str(message["method"])
        decision = decision or await decision_claims(
            self._runtime,
            claims,
            call=ToolCall(
                tool_use_id="contained",
                server_name=key,
                tool_name=tool,
                input=dict(arguments) if isinstance(arguments, dict) else {},
            )
            if method == "tools/call" and isinstance(tool, str)
            else None,
        )
        target: DeclaredTarget | ConnectionTarget | None = None
        if decision is not None:
            if connection:
                target = next(
                    (
                        entry
                        for entry in decision.connections
                        if entry.reach.connection.signed_server == key
                        and entry.reach.connection.id == connection_id
                        and entry.reach.connection.url == connection_url
                    ),
                    None,
                )
            else:
                target = decision.declared_for(key)
            if target is None:
                if method == "tools/list" and "id" in message:
                    return _reply(message["id"], {"tools": []})
                return _error(message.get("id"), -32001, REFUSED_TEXT)
            if method == "tools/call" and tool not in target.tools:
                return _error(message.get("id"), -32001, REFUSED_TEXT)
        bound = _ACTIVE_CONTAINMENT.set(target)
        try:
            return await self._answer(
                key,
                claims,
                message,
                raw_body,
                connection=connection,
                by_rule=by_rule,
                agent=decision.agent if decision is not None else None,
            )
        finally:
            _ACTIVE_CONTAINMENT.reset(bound)

    def _contained_visible(self, server: str) -> frozenset[str] | None:
        target = _ACTIVE_CONTAINMENT.get()
        if target is None:
            return None
        key = (
            target.connector.key
            if isinstance(target, DeclaredTarget)
            else target.reach.connection.signed_server
        )
        return target.tools if key == server else frozenset()

    def _contained_destination(self, url: str) -> bool:
        target = _ACTIVE_CONTAINMENT.get()
        if target is None:
            return True
        if isinstance(target, DeclaredTarget):
            return target.connector.url == url
        return target.reach.connection.url == url

    def _contained_permits(self, server: str, tool: str | None) -> bool:
        visible = self._contained_visible(server)
        return visible is None or (tool in visible if tool is not None else bool(visible))

    async def _answer(
        self,
        key: str,
        claims: Mapping[str, object],
        message: dict[str, JsonValue],
        raw_body: bytes,
        *,
        connection: bool = False,
        by_rule: bool = False,
        agent: BetaManagedAgentsAgent | None = None,
    ) -> Response:
        """Answer one message of a verified turn. `connection` is a call through the declared
        server's connection, whose own gate has let it through; `by_rule` a change that gate
        lets run without a card; `agent` the saved agent a contained call was decided from."""
        if connection and claims.get(ACTION_STEP_CLAIM) is True:
            return await self._action_answer(key, claims, message, raw_body)
        method = str(message["method"])
        turn, credential = relay_turn(claims), session_credential(claims)
        if connection and credential is not None:
            credential = replace(credential, connection=True, by_rule=by_rule)
        declared = any(door.name == key for door in self._settings.mcp_identity.doors)
        hosted_request = "id" in message and (
            claims.get("no_confirmation_surface") is True
            or (declared and connection and claims.get("anthropic_disabled") is True)
        )
        # Unsupported probes are protocol answers and need no discovery or alert.
        if (
            hosted_request
            and method not in ("initialize", "ping")
            and (unsupported := _handshake(message["id"], method, key)) is not None
        ):
            return unsupported
        progress = _RelayProgress()
        pending = self._handle_message(
            key,
            claims,
            turn,
            credential,
            message,
            raw_body,
            declared,
            self._switched_off(turn, claims),
            progress,
            connection,
            agent,
        )
        who = turn or _chat_turn(claims)
        with self._recorded(key, who, claims, message) if declared else nullcontext():
            response = await (
                self._hosted_answer(key, claims, turn, message, pending, progress)
                if hosted_request
                else pending
            )
            if (call := open_call()) is not None and call.outcome is None:
                note("refused", "not_served")
        return response

    async def _action_answer(
        self,
        key: str,
        claims: Mapping[str, object],
        message: dict[str, JsonValue],
        raw_body: bytes,
    ) -> Response:
        """A workflow Action's read through the declared server's connection, decided, signed and
        recorded as an agent step's is. It has no session to read its agent from, so the
        agent's record is read here."""
        named, request_id = _action_credential(claims), message["id"]
        if named is None:
            return _error(request_id, -32001, REFUSED_TEXT)
        turn, credential = named
        with self._recorded(key, turn, claims, message):
            saved = None if self._load_agent is None else await self._load_agent(turn)
            if saved is None:
                note("failed", "saved_agent_unavailable")
                return receiver_tool_error(request_id, HOSTED_UNAVAILABLE_TEXT)
            response = await self._session_request(
                key, credential, claims, message, raw_body, saved_agent=saved
            )
            call = open_call()
            if call is not None and call.outcome is None:
                note("refused", "not_served")
            theirs = call is None or call.outcome == "tool_error"
            if theirs and is_error(_rpc_body(response)):
                # A run's page shows why it failed, never the server's own words.
                return receiver_tool_error(request_id, _DATA_ERROR_TEXT)
        return response

    def _recorded(
        self,
        key: str,
        who: RelayTurn | None,
        claims: Mapping[str, object],
        message: Mapping[str, JsonValue],
    ) -> AbstractContextManager[object]:
        """Record a tool call to a declared receiver, whatever becomes of it."""
        if (
            self._calls is None
            or who is None
            or message["method"] != "tools/call"
            or "id" not in message
            or is_eval_tenant(who.tenant_id)
        ):
            return nullcontext()
        params = message.get("params")
        server, tool = called_tool(
            self._settings.mcp_identity.doors,
            key,
            params.get("name") if isinstance(params, dict) else None,
        )
        routine, kind = _uuid(claims.get("routine_id")), claims.get(SESSION_KIND_CLAIM)
        return self._calls.call(
            OpenCall(
                tenant_id=who.tenant_id,
                account_id=who.requester,
                agent_id=who.agent_id,
                server=server,
                tool=tool,
                place=kind if kind in ("private", "room") else None,
                entry="routine" if routine else "workflow" if who.workflow_run_id else "chat",
                routine_id=routine,
                platform=who.platform,
            )
        )

    async def _hosted_answer(
        self,
        key: str,
        claims: Mapping[str, object],
        turn: RelayTurn | None,
        message: Mapping[str, JsonValue],
        answer: Awaitable[Response],
        progress: _RelayProgress,
    ) -> Response:
        """Keep verified hosted turns connected when an admitted request fails."""
        request_id, method = message["id"], str(message["method"])
        text = HOSTED_UNAVAILABLE_TEXT
        code: OpsCode = "connector.call_failed"
        try:
            response = await answer
            body = _rpc_body(response)
        except Exception as error:
            reason = type(error).__name__
            if isinstance(error, (McpCallError, McpOAuthFlowError, httpx.HTTPError)):
                reason = error.kind if isinstance(error, McpCallError) else progress.failure_kind
                if progress.failure_kind in ("refresh", "transport"):
                    text = FAILED_TEXT
            if progress.dispatched:
                text = UNKNOWN_RESULT_TEXT
            if progress.lookup is not None:
                if isinstance(error, TimeoutError):
                    reason = f"{progress.lookup}_timeout"
                elif is_database_io_failure(error):
                    reason = f"{progress.lookup}_unavailable"
                else:
                    reason = f"{progress.lookup}_failed"
            log.error(
                "connector_relay.hosted_failure",
                server_key=key,
                method=method,
                error_type=type(error).__name__,
                reason=reason,
            )
        else:
            status = response.status_code
            if (
                status == 200
                and body.get("jsonrpc") == "2.0"
                and "id" in body
                and body["id"] == request_id
                and "result" in body
                and "error" not in body
            ):
                return response
            if "error" in body:
                reason = "rpc_error"
            elif status == 200:
                reason = "invalid_response"
            else:
                reason = f"http_{status}"
            if progress.lookup == "agent_lookup" and status == 503:
                reason = "saved_agent_unavailable"
            if progress.failure_kind == "no_token":
                code, reason = "connector.reconnect_needed", "no_token"
            rpc_error = body.get("error")
            fields = rpc_error if isinstance(rpc_error, dict) else {}
            detail = fields.get("message")
            if isinstance(detail, str) and detail:
                text = detail
            rpc_code = fields.get("code")
            log.error(
                "connector_relay.hosted_failure",
                server_key=key,
                method=method,
                status=status,
                rpc_error_code=rpc_code if isinstance(rpc_code, int) else None,
                reason=reason,
            )
        note("failed", reason)
        if turn is not None:
            self._report(turn, code, key, reason)
        else:
            report_ops_event(
                self._sessionmaker,
                OpsEvent(code, _uuid(claims.get("tenant_id")), reason=reason, subject_key=key),
                logged=False,
            )
        if (handshake := _handshake(request_id, method, key)) is not None:
            return handshake
        return _hosted_result(request_id, method, text)

    async def _handle_message(
        self,
        key: str,
        claims: Mapping[str, object],
        turn: RelayTurn | None,
        credential: SessionCredential | None,
        message: dict[str, JsonValue],
        raw_body: bytes,
        declared: bool,
        relay_off: bool,
        progress: _RelayProgress,
        connection: bool,
        agent: BetaManagedAgentsAgent | None,
    ) -> Response:
        method = str(message["method"])
        request_id = message.get("id")
        provider_turn = claims.get("no_confirmation_surface") is True
        if provider_turn and declared and not connection:
            direct = _run_credential(
                claims,
                turn,
                None,
                dm_facts=deployment_on(self._settings, "provider_dm_signing", turn.platform)
                if turn is not None
                else False,
            )
            if isinstance(direct, SignedRefused) or (
                isinstance(direct, SessionCredential) and direct.session_kind == "private"
            ):
                if "id" not in message:
                    return Response(status_code=403)
                return _hosted_refusal(
                    key,
                    request_id,
                    method,
                    direct.reason if isinstance(direct, SignedRefused) else "connection_required",
                    text=REFUSE_UNVERIFIED_ROUTINE_DESTINATION,
                )
        # A harness has no address of a data server: its turn reads one by connection alone.
        hosted_receiver = declared and (
            provider_turn or (connection and claims.get("anthropic_disabled") is True)
        )
        unbound = turn is None and credential is None
        # Provider reconnects can negotiate MCP without accessing the turn or its tools.
        if provider_turn and _uuid(claims.get("tenant_id")) != EVAL_TENANT_ID:
            if method == "notifications/initialized" and "id" not in message:
                return Response(status_code=202)
            if method in ("initialize", "ping") and "id" in message:
                answer = _handshake(request_id, method, key)
                assert answer is not None
                return answer
        tools_rpc = "id" in message and method in ("tools/list", "tools/call")
        if relay_off or (unbound and provider_turn and not hosted_receiver):
            if relay_off and hosted_receiver and tools_rpc:
                return _hosted_refusal(key, request_id, method, "relay_disabled")
            return Response(status_code=404 if relay_off else 403)
        if unbound and not hosted_receiver:
            if method == "notifications/initialized":
                return Response(status_code=202)
            if method in ("initialize", "ping") and "id" in message:
                answer = _handshake(request_id, method, key)
                assert answer is not None
                return answer
            if method == "tools/list" and "id" in message:
                return _reply(request_id, {"tools": []})
            return Response(status_code=401)
        params = message.get("params")
        params = params if isinstance(params, dict) else {}
        if (hosted_receiver or (credential is not None and declared)) and (
            method == "notifications/initialized"
        ):
            return Response(status_code=202)
        if "id" not in message:
            return Response(status_code=202)  # A notification: nothing upstream needs it.
        if credential is not None:
            return await self._session_request(key, credential, claims, message, raw_body)
        if turn is not None and is_eval_tenant(turn.tenant_id):
            response = await answer_relayed(self._world, claims, key, message)
            if method == "tools/list":
                return self._filter_hosted_list(request_id, response, self._contained_visible(key))
            return response
        if hosted_receiver and (answer := _handshake(request_id, method, key)) is not None:
            return answer
        saved = None
        ready_by = asyncio.get_running_loop().time() + FACTS_WAIT_S
        async with asyncio.timeout_at(ready_by if provider_turn or hosted_receiver else None):
            if hosted_receiver:
                progress.lookup = "origin_lookup"
            origin = (
                await self._origin(turn, include_hosted_receivers=turn.carded and not declared)
                if turn is not None
                else None
            )
            connector = None
            if isinstance(origin, HostedReceiverOriginRow) and key in (
                origin.hosted_receivers or ()
            ):
                return Response(status_code=404)
            if origin is not None and turn is not None:
                target = _ACTIVE_CONTAINMENT.get()
                connectors: Mapping[str, Connector] = {}
                if (
                    hosted_receiver
                    and agent is not None
                    and agent.id == origin.responder_ma_agent_id
                ):
                    saved = agent
                    if isinstance(target, DeclaredTarget):
                        connectors = {key: target.connector}
                elif hosted_receiver and self._load_hosted_agent is not None:
                    progress.lookup = "agent_lookup"
                    loaded = await self._load_hosted_agent(turn, origin)
                    if loaded is None:
                        return Response(status_code=503)
                    connectors, saved = loaded
                elif not isinstance(target, ConnectionTarget):
                    connectors = await self._turn_connectors(turn, origin, agent)
                # Through the connection, a server of the agent's own never takes the call.
                if not connection:
                    connector = connectors.get(key)
                if isinstance(target, DeclaredTarget) and (
                    connector is None or connector.url != target.connector.url
                ):
                    # What an ordinary call of this turn reaches here is all a contained one may.
                    return _error(request_id, -32001, REFUSED_TEXT)
        progress.lookup = None
        if hosted_receiver and connector is None:
            served = served_receiver(self._settings, key)
            asker = claims.get("platform_user_id")
            workspace = frozenset({f"discord:{claims.get('external_id')}"})
            write_call = (
                method == "tools/call" and params.get("name") == PRIVATE_DRAFT
            ) or self._calls_declared_write(key, message, claims)
            run = _run_credential(
                claims,
                turn,
                origin.thread_id if origin is not None else None,
                dm_facts=deployment_on(self._settings, "provider_dm_signing", turn.platform)
                if turn is not None
                else False,
            )
            if isinstance(run, SignedRefused):
                return _hosted_refusal(
                    key,
                    request_id,
                    method,
                    run.reason,
                    text=REFUSE_UNVERIFIED_ROUTINE_DESTINATION,
                )
            run = None if run is None else replace(run, connection=connection)
            # Keep the admission checks in order so the log names the first refusal.
            if turn is None:
                refusal = "turn_unbound"
            else:
                checks = (
                    (turn.platform == "discord", "unsupported_platform"),
                    (not turn.shared, "shared_turn"),
                    (not turn.held, "held_turn"),
                    (run is not None or SEAL_CLAIM not in claims, "sealed_turn"),
                    (turn.token_jti is not None, "credential_unregistered"),
                    (turn.expires_at is not None, "credential_expiry_missing"),
                    (turn.confirmed_call_id is None, "confirmed_call"),
                    (origin is not None, "origin_missing"),
                    (
                        origin is not None and str(origin.id) == turn.chat_session_id,
                        "origin_grant_mismatch",
                    ),
                    (
                        origin is not None and origin.attended == (run is None),
                        "unattended_origin" if run is None else "attended_run",
                    ),
                    (served is not None, "receiver_unavailable"),
                    (
                        served is not None and self._contained_destination(served[1].url),
                        "contained_unavailable",
                    ),
                    (saved is not None, "saved_agent_unavailable"),
                    (
                        served is not None and served[1].workspaces == workspace,
                        "receiver_workspace_mismatch",
                    ),
                    (isinstance(asker, str) and bool(asker.strip()), "asker_missing"),
                    (self._signed_door is not None, "signed_handler_unavailable"),
                    (run is not None or not write_call, "hosted_write"),
                )
                refusal = next((reason for passed, reason in checks if not passed), None)
            if refusal is None:
                assert turn is not None and turn.token_jti is not None
                assert turn.expires_at is not None and isinstance(asker, str)
                assert served is not None and saved is not None and self._signed_door is not None
                if run is not None:
                    return await self._session_request(
                        key, run, claims, message, raw_body, saved_agent=saved
                    )
                named_tool = params.get("name") if method == "tools/call" else None
                visible = self._contained_visible(key) if method == "tools/list" else None
                if (
                    not visible
                    if method == "tools/list" and CONTAINED_CLAIM in claims
                    else not self._contained_permits(
                        key,
                        (named_tool if isinstance(named_tool, str) else "")
                        if method == "tools/call"
                        else None,
                    )
                ):
                    return _hosted_refusal(key, request_id, method, "contained_unavailable")
                hosted = HostedCredential(
                    turn.tenant_id,
                    turn.account_id,
                    turn.agent_id,
                    turn.chat_session_id,
                    turn.token_jti,
                    turn.expires_at,
                    asker,
                    connection,
                )
                response = await self._signed_door(
                    SessionRequest(hosted, *served, message, saved_agent=saved, ready_by=ready_by)
                )
                return self._filter_hosted_list(request_id, response, visible)
            message_text = (
                REFUSE_UNVERIFIED_STEP_PLACE
                if run is not None and run.workflow_execution is not None
                else REFUSE_UNVERIFIED_ROUTINE_DESTINATION
                if run is not None
                else "I can read company data, but I can’t make changes or save Gmail drafts here."
                if write_call
                else REFUSE_NO_ELIGIBLE_SPACE
            )
            return _hosted_refusal(key, request_id, method, refusal, text=message_text)
        if origin is None or connector is None:
            return Response(status_code=403 if origin is None else 404)
        assert turn is not None
        named_tool = params.get("name") if method == "tools/call" else None
        if method != "tools/list" and not self._contained_permits(
            connector.key,
            named_tool if isinstance(named_tool, str) else "" if method == "tools/call" else None,
        ):
            return _error(request_id, -32001, REFUSED_TEXT)
        if (call := open_call()) is not None:
            call.counted = False  # The agent's own connector of the same name takes it.
        if (answer := _handshake(request_id, method, key)) is not None:
            return answer
        signed = bool(identity_relay_urls((connector.url,), public_url=self._public_url))
        if not signed and turn.held and key not in held_connectors((key,)):
            return _error(request_id, -32001, REFUSED_TEXT)
        progress.failure_kind = "refresh"
        without_key = False
        try:
            if signed:
                return await self._signed_request(
                    turn, origin, connector, claims, request_id, method, params, progress
                )
            token = await self._token_for(turn, connector)
            progress.failure_kind = "transport"
            without_key = token is None
            if token is None and await self._needs_sign_in(turn, connector):
                return self._reconnect(turn, connector, request_id, progress)
            listed_for = f"no key, agent {turn.agent_id}" if token is None else token
            reach = _Reach(listed_for, partial(self._open, connector.url, token))
            if method == "tools/list":
                listed = await self._contained_list(
                    claims, connector.key, await self._list(turn, connector, reach)
                )
                return _reply(request_id, {"tools": cast(JsonValue, list(listed))})
            return _reply(
                request_id, await self._call(turn, origin, connector, reach, params, progress)
            )
        except (McpCallError, McpOAuthFlowError, httpx.HTTPError) as error:
            if without_key and isinstance(error, McpCallError) and error.asks_sign_in:
                return self._reconnect(turn, connector, request_id, progress)
            if provider_turn:
                raise
            kind = error.kind if isinstance(error, McpCallError) else progress.failure_kind
            log.warning(
                "connector_relay.call_failed",
                server_key=key,
                kind=kind,
                tenant_id=str(turn.tenant_id),
                account_id=str(turn.requester),
            )
            self._report(turn, "connector.call_failed", key, kind)
            if method == "tools/list":
                return _error(request_id, -32002, FAILED_TEXT)
            text = UNKNOWN_RESULT_TEXT if progress.dispatched else FAILED_TEXT
            return _reply(request_id, _tool_text(text))

    async def _needs_sign_in(self, turn: RelayTurn, connector: Connector) -> bool:
        """Whether Daimon knows that this server takes a sign-in. Any other server without a
        saved key is asked without one, as a Managed Agents session asks it."""
        from daimon.core.mcp_oauth.connector_tokens import server_needs_sign_in

        return is_github_connector(connector.url, self._public_url) or await server_needs_sign_in(
            self._sessionmaker,
            tenant_id=turn.tenant_id,
            agent_id=turn.agent_id,
            server_url=connector.url,
            clients=self._settings.mcp_oauth.clients,
        )

    def _reconnect(
        self,
        turn: RelayTurn,
        connector: Connector,
        request_id: JsonValue,
        progress: _RelayProgress,
    ) -> Response:
        log.info(
            "connector_relay.reconnect_needed",
            server_key=connector.key,
            tenant_id=str(turn.tenant_id),
            account_id=str(turn.requester),
        )
        if turn.carded:
            progress.failure_kind = "no_token"  # `_hosted_answer` reports it.
        else:
            self._report(turn, "connector.reconnect_needed", connector.key, "no_token")
        github = is_github_connector(connector.url, self._public_url)
        return _error(request_id, -32001, GITHUB_TEXT if github else RECONNECT_TEXT)

    async def _signed_request(
        self,
        turn: RelayTurn,
        origin: TurnOriginRow,
        connector: Connector,
        claims: Mapping[str, object],
        request_id: JsonValue,
        method: str,
        params: Mapping[str, JsonValue],
        progress: _RelayProgress,
    ) -> Response:
        """A list or a call at a server Daimon signs for: `SignedServers` decides, as on
        Claude, before anything reaches the server and again for each request that does. The
        connector's own rules, its approval card included, then apply as to any other."""

        name, args = params.get("name"), params.get("arguments", {})

        def pressed() -> PressedCall | None:
            if (
                turn.confirmed_call_id is None
                or method != "tools/call"
                or not isinstance(name, str)
                or not isinstance(args, dict)
            ):
                return None
            person = claims.get("platform_user_id")
            return PressedCall(
                card_id=turn.confirmed_call_id,
                agent_id=turn.agent_id,
                person=person if isinstance(person, str) else None,
                server_key=connector.key,
                tool=name,
                args_digest=self._digest(turn, connector, name, args),
                taken=progress.card_taken,
            )

        async def caller() -> SignedCaller:
            now_running = await self._origin(turn, include_hosted_receivers=False)
            if now_running is None or now_running.id != origin.id:
                raise SignedRefused("turn_over")
            return await provider_caller(
                self._sessionmaker,
                turn,
                now_running,
                claims,
                now=self._clock(),
                dm_facts=deployment_on(self._settings, "provider_dm_signing", turn.platform),
                pressed=pressed(),
            )

        progress.failure_kind = "transport"
        try:
            # First, so that a turn no signed server serves learns nothing of the server.
            await caller()
            server = signed_server(self._signed, connector.url, public_url=self._public_url)
            assert self._signed is not None
            signed = SignedReach(self._signed, server, caller)
            who = await signed.check(method, params)
            # A turn's own list: what the server shows can depend on who asks, and where.
            reach = _Reach(str(origin.id), signed.open, signed=True, asked=asked_by(who))
            if method == "tools/list":
                listed = await self._contained_list(
                    claims, connector.key, await self._list(turn, connector, reach)
                )
                return _reply(request_id, {"tools": cast(JsonValue, list(listed))})
            return _reply(
                request_id, await self._call(turn, origin, connector, reach, params, progress)
            )
        except SignedRefused as refused:
            return _hosted_refusal(
                connector.key, request_id, method, refused.reason, text=refused.text
            )

    def _calls_declared_write(
        self,
        key: str,
        message: Mapping[str, JsonValue],
        claims: Mapping[str, object],
        *,
        room_only: bool = False,
    ) -> bool:
        """Whether this calls a write of a receiver that serves the caller's own workspace."""
        if message["method"] != "tools/call" or not isinstance(
            params := message.get("params"), dict
        ):
            return False
        tool = params.get("name")
        if not isinstance(tool, str):
            return False
        workspace = frozenset({f"{claims.get('platform')}:{claims.get('external_id')}"})
        return any(
            door.name == key
            and door.workspaces == workspace
            # A private chat saves a draft and edits a file the person allowed. Every caller
            # that is no session (`room_only` false) is told to ask in a chat, for an edit too.
            and (
                needs_exact_card(dict(door.door.tools).get(tool)) and tool != PRIVATE_DRAFT
                if room_only
                else is_write(dict(door.door.tools).get(tool))
            )
            for door in self._settings.mcp_identity.doors
        )

    async def _session_request(
        self,
        key: str,
        credential: SessionCredential,
        claims: Mapping[str, object],
        message: dict[str, JsonValue],
        raw_body: bytes,
        *,
        saved_agent: BetaManagedAgentsAgent | None = None,
    ) -> Response:
        """A Managed Agents session's request, or that of an unattended run on another provider or
        of a workflow's Action, whose `saved_agent` the relay read. It calls its connectors
        itself, so the only thing here for it is a declared signed receiver of its own
        workspace. The signed handler reads the agent's connectors afresh for each call, and
        refuses a shared name.

        Connecting is answered whatever the place, turn or declaration, because a refused
        session goes without the tools for that turn.
        """
        request_id, method = message["id"], str(message["method"])
        params = message.get("params")
        named_tool = params.get("name") if isinstance(params, dict) else None
        visible = self._contained_visible(key) if method == "tools/list" else None
        if method != "tools/list" and not self._contained_permits(
            key,
            (named_tool if isinstance(named_tool, str) else "") if method == "tools/call" else None,
        ):
            return _error(request_id, -32001, REFUSED_TEXT)
        if (answer := _handshake(request_id, method, key)) is not None:
            return answer
        served = served_receiver(self._settings, key)
        workspace = f"{claims.get('platform')}:{claims.get('external_id')}"
        if (
            served is not None
            and self._contained_destination(served[1].url)
            and not is_eval_tenant(credential.tenant_id)
        ):
            if served[1].workspaces == frozenset({workspace}):
                params = message.get("params")
                tool = params.get("name") if isinstance(params, dict) else None
                if (
                    self._calls_declared_write(
                        key, message, claims, room_only=not credential.unattended
                    )
                    and (self._signed_door is None or not may_send_write(credential))
                    and not (
                        # The signed handler decides an agent step's own writes.
                        self._signed_door is not None
                        and not credential.action_step
                        and credential.workflow_execution is not None
                        and isinstance(tool, str)
                        and tool_fit(served[1].door, tool, "step") == "runs"
                    )
                ):
                    note("refused", "needs_person")
                    if (
                        credential.unattended
                        and isinstance(tool, str)
                        and may_run_under_sitting(dict(served[1].door.tools).get(tool))
                    ):
                        return receiver_tool_error(
                            request_id, REFUSE_UNSUPPORTED_RUN_PERSONAL_GOOGLE
                        )
                    return receiver_tool_error(request_id, REFUSE_WRITE_NEEDS_PERSON)
                if self._signed_door is not None:
                    response = await self._signed_door(
                        SessionRequest(
                            credential, *served, message, raw_body, saved_agent=saved_agent
                        )
                    )
                    return self._filter_hosted_list(request_id, response, visible)
            if method == "tools/call":
                note("refused", "other_workspace")
                return receiver_tool_error(request_id, REFUSED_TEXT)
        if method == "tools/list":
            return _reply(request_id, {"tools": []})
        return _error(request_id, -32001, REFUSED_TEXT)

    def _report(self, turn: RelayTurn, code: OpsCode, key: str, reason: str) -> None:
        report_ops_event(
            self._sessionmaker,
            OpsEvent(
                code,
                turn.tenant_id,
                reason=reason,
                agent_id=str(turn.agent_id),
                account_id=turn.requester,
                platform=turn.platform,
                session_id=turn.chat_session_id,
                subject_key=key,
            ),
            logged=False,
        )

    async def _origin(
        self, turn: RelayTurn, *, include_hosted_receivers: bool
    ) -> TurnOriginRow | None:
        """The turn's record. A web app turn's says `web`, the credential its person's chat
        app (`_call_place.web_origin`)."""
        async with self._sessionmaker() as session:
            origin = await get_session_origin(
                session,
                tenant_id=turn.tenant_id,
                account_id=turn.requester,
                platform=None,
                chat_session_id=turn.chat_session_id,
                now=self._clock(),
                include_hosted_receivers=include_hosted_receivers,
            )
        if origin is None or (
            derive_agent_uuid(tenant_id=origin.tenant_id, ma_agent_id=origin.responder_ma_agent_id)
            != turn.agent_id
        ):
            return None
        on_web = origin.platform == "web" and not turn.held
        return origin if on_web or origin.platform == turn.platform else None

    async def _turn_connectors(
        self, turn: RelayTurn, origin: TurnOriginRow, agent: BetaManagedAgentsAgent | None
    ) -> Mapping[str, Connector]:
        pressed = turn.confirmed_call_id is not None
        owner = (turn.tenant_id, turn.agent_id, turn.carded, pressed)
        cached = self._connectors.get(owner)
        if agent is not None:
            found = await self._load(turn, origin, agent)
        elif cached is not None and self._monotonic() - cached[0] <= CACHE_TTL_S:
            found = cached[1]
        else:
            found = await self._load(turn, origin)
            self._connectors[owner] = (self._monotonic(), found)
        async with self._sessionmaker() as session:
            return await still_served(
                session,
                found,
                tenant_id=turn.tenant_id,
                agent_id=origin.responder_ma_agent_id,
                since=origin.created_at,
            )

    async def _upstream_tools(self, turn: RelayTurn, connector: Connector, reach: _Reach) -> Tools:
        cached = self._tools.get(turn.tenant_id, turn.requester, connector.url, reach.listed_for)
        if cached is not None:
            return cached
        async with reach.open() as upstream:
            tools = await upstream.list_tools()
        self._tools.put(turn.tenant_id, turn.requester, connector.url, reach.listed_for, tools)
        return tools

    async def _list(self, turn: RelayTurn, connector: Connector, reach: _Reach) -> Tools:
        tools = await self._upstream_tools(turn, connector, reach)
        return tuple(t for t in tools if connector.permission(str(t["name"])) != "disabled")

    async def _contained_list(
        self, claims: Mapping[str, object], server: str, tools: Tools
    ) -> Tools:
        if CONTAINED_CLAIM not in claims:
            return tools
        visible = self._contained_visible(server)
        return tuple(item for item in tools if visible is not None and item.get("name") in visible)

    @staticmethod
    def _filter_hosted_list(
        request_id: JsonValue, response: Response, visible: frozenset[str] | None
    ) -> Response:
        if visible is None:
            return response
        body = _rpc_body(response)
        if "error" in body:
            return response
        result = body.get("result")
        listed = result.get("tools") if isinstance(result, dict) else None
        if not isinstance(listed, list):
            return _error(request_id, -32001, REFUSED_TEXT)
        return _reply(
            request_id,
            {
                "tools": [
                    item
                    for item in listed
                    if isinstance(item, dict) and item.get("name") in visible
                ]
            },
        )

    async def _find(
        self, turn: RelayTurn, connector: Connector, reach: _Reach, name: str
    ) -> dict[str, JsonValue] | None:
        for fresh in (False, True):
            if fresh:
                # An unknown name may be a tool added since the cached list: list once more.
                self._tools.drop(turn.tenant_id, turn.requester, connector.url)
            tools = await self._list(turn, connector, reach)
            found = next((t for t in tools if t.get("name") == name), None)
            if found is not None:
                return found
        return None

    def _digest(self, turn: RelayTurn, connector: Connector, name: str, args: object) -> str:
        return host_calls.canonical_call_digest(
            route=host_calls.ROUTE_CONNECTOR,
            # The relay route and the upstream server both: one press approves one place.
            server=f"{self._public_url.rstrip('/')}{RELAY_PATH}/{connector.key}|{connector.url}",
            tool=name,
            args=cast("Mapping[str, object]", args),
            executing_agent_id=turn.agent_id,
        )

    async def _call(
        self,
        turn: RelayTurn,
        origin: TurnOriginRow,
        connector: Connector,
        reach: _Reach,
        params: Mapping[str, JsonValue],
        progress: _RelayProgress,
    ) -> dict[str, JsonValue]:
        name, args = params.get("name"), params.get("arguments", {})
        if not isinstance(name, str) or not isinstance(args, dict):
            return _tool_text(REFUSED_TEXT)
        tool = await self._find(turn, connector, reach, name)
        if tool is None:
            return _tool_text(REFUSED_TEXT)
        schema = tool.get("inputSchema")
        if isinstance(schema, dict) and (problem := schema_problem(schema, args)) is not None:
            return _tool_text(problem)
        if turn.confirmed_call_id is not None:
            return await self._run_confirmed(turn, connector, reach, name, args, progress)
        call = ToolCall(
            tool_use_id=f"relay-{uuid.uuid4()}",
            server_name=connector.key,
            tool_name=name,
            input=cast("dict[str, object]", args),
        )
        step = (
            await running_step_decider(
                self._sessionmaker,
                self._settings,
                tenant_id=turn.tenant_id,
                run_id=turn.workflow_run_id,
                execution_id=turn.execution_id,
                url=connector.url,
            )
            if turn.workflow_run_id is not None
            else None
        )
        if turn.workflow_run_id is not None and step is None:
            # A step's credential outside its one running step decides nothing: refused.
            return _tool_text(REFUSED_TEXT)
        decision = await relay_verdict(
            self._settings.tool_safety,
            connector,
            call,
            attended=origin.attended,
            step=step,
            rules_for=origin_rule_lookup(
                self._sessionmaker, origin, {connector.key: connector.url}
            ),
        )
        verdict = decision.verdict
        if verdict == "refuse":
            log.info("connector_relay.call_refused", server_key=connector.key, tool=name)
            return _tool_text(decision.text or REFUSED_TEXT)
        if verdict == "ask" and (turn.carded or reach.signed):
            if reach.signed and reach.asked is None:
                # The pressed call could name nobody: refused now, not after the press.
                return _tool_text(REFUSED_TEXT)
            return await self._ask(turn, origin, connector, name, args, asked=reach.asked)
        # Uncarded, the harness asked the person in-process before calling (its tool policy),
        # but not at a signed server (`selfhosted_deployment.merge_tool_policy`).
        # Daimon cannot verify that: it trusts the operator who runs the harness.
        async with reach.open() as upstream:
            progress.dispatched = True
            return await upstream.call_tool_result(name, args)

    async def _ask(
        self,
        turn: RelayTurn,
        origin: TurnOriginRow,
        connector: Connector,
        name: str,
        args: dict[str, JsonValue],
        *,
        asked: dict[str, str | None] | None,
    ) -> dict[str, JsonValue]:
        if not all(
            deployment_on(self._settings, "host_call_gate", platform)
            for platform in (turn.platform, origin.platform)
        ):
            return _tool_text(REFUSED_TEXT)
        async with self._sessionmaker() as session:
            # Only the person who asked presses: read who that is, never a claim.
            person = await get_account_with_tenant(session, account_id=turn.requester)
            own = await own_turn(session, origin, now=self._clock())
        if person is None or person.tenant_id != turn.tenant_id or not person.platform_user_id:
            return _tool_text(REFUSED_TEXT)
        now = self._clock()
        timeout = min(self._settings.tool_safety.confirmation_timeout_s, SWITCH_CARD_MAX_S)
        async with self._sessionmaker.begin() as session:
            created = await cards.create_card(
                session,
                tenant_id=turn.tenant_id,
                origin_id=origin.id,
                requester_account_id=origin.account_id,
                requester_platform_user_id=person.platform_user_id,
                platform=origin.platform,
                channel_id=origin.parent_channel_id,
                thread_id=origin.thread_id,
                executing_agent_id=turn.agent_id,
                executing_ma_agent_id=origin.responder_ma_agent_id,
                agent_name=origin.responder_name,
                tool_name=name,
                args_digest=self._digest(turn, connector, name, args),
                reference={
                    "route": host_calls.ROUTE_CONNECTOR,
                    "server": connector.url,
                    "server_key": connector.key,
                    "args": args,
                    "admin": False,
                    host_calls.OWN_TURN: own,
                    **({ASKED: asked} if asked is not None else {}),
                },
                expires_at=now + timedelta(seconds=timeout),
            )
        asker = "the person who asked"
        if created is None:
            return _tool_text(host_calls.TOO_MANY_TEXT.format(person=asker))
        if created.fresh and not await self._post_card(turn, origin, created.row):
            return _tool_text(host_calls.NOT_RUN_TEXT)
        log.info("connector_relay.call_recorded", card_id=str(created.row.id), tool=name)
        return {"content": [{"type": "text", "text": host_calls.waiting_text(asker)}]}

    async def _run_confirmed(
        self,
        turn: RelayTurn,
        connector: Connector,
        reach: _Reach,
        name: str,
        args: dict[str, JsonValue],
        progress: _RelayProgress,
    ) -> dict[str, JsonValue]:
        now = self._clock()
        assert turn.confirmed_call_id is not None
        async with self._sessionmaker.begin() as session:
            row = await cards.consume(
                session,
                card_id=turn.confirmed_call_id,
                tool_name=name,
                args_digest=self._digest(turn, connector, name, args),
                executing_agent_id=turn.agent_id,
                requester_account_id=turn.account_id,
                now=now,
            )
            if row is not None and turn.token_jti is not None:
                # One call per credential: nothing else may run under it.
                await revoke_mcp_token(session, jti=turn.token_jti, now=now)
        if row is None:
            return _tool_text(REFUSED_TEXT)
        progress.card_taken = True
        policy = self._settings.tool_safety
        denied_key = operator_denied_key(policy, server_name=connector.key, tool_name=name)
        # Another server's entry counts only with tool safety on, as in the decider.
        if policy.enabled and denied_key is not None:
            # Denied since the press: the approval does not outlive the operator's list.
            async with self._sessionmaker.begin() as session:
                await cards.finish(
                    session, card_id=row.id, status="failed", outcome=host_calls.TURNED_OFF_TEXT
                )
            return _tool_text(operator_refusal(denied_key))
        status: cards.Finished = "failed"
        outcome = host_calls.CRASHED_TEXT
        try:
            async with reach.open() as upstream:
                progress.dispatched = True
                result = await upstream.call_tool_result(name, args)
            status = "failed" if result.get("isError") is True else "applied"
            outcome = json.dumps(result.get("content", result), ensure_ascii=False)[:_OUTCOME_MAX]
            return result
        finally:
            # Anything else may have half-run: it is recorded, never retried.
            async with self._sessionmaker.begin() as session:
                await cards.finish(session, card_id=row.id, status=status, outcome=outcome)
            log.info("connector_relay.call_finished", card_id=str(row.id), status=status)


async def relay_token(
    sessionmaker: async_sessionmaker[AsyncSession],
    fernet: MultiFernet,
    turn: RelayTurn,
    connector: Connector,
    *,
    http_factory: HttpFactory | None = None,
    clients: Sequence[McpOAuthClientSettings] | None = None,
) -> str | None:
    """The requester's own token, or on a shared thread only an agent-wide one."""
    from daimon.core.mcp_oauth.connector_tokens import connector_access_token

    # A moved server's sign-ins are at its connections, over https; its key is where it was.
    held = [(each, over_https(connector.url)) for each in connector.moved_to]
    for holder, url in (*held, (turn.agent_id, connector.url)):
        token = await connector_access_token(
            sessionmaker,
            tenant_id=turn.tenant_id,
            agent_id=holder,
            server_url=url,
            requester_account_id=turn.requester,
            hide_personal=turn.shared,
            fernet=fernet,
            http_factory=http_factory,
            clients=clients,
        )
        if token is not None:
            return token
    return None


def is_github_connector(url: str, public_url: str) -> bool:
    """GitHub's hosted MCP server, directly or through Daimon's router."""
    return same_mcp_url(url, GITHUB_COPILOT_MCP_URL) or same_mcp_url(
        url, github_router_url(public_url)
    )


def route_github(connectors: Mapping[str, Connector], public_url: str) -> dict[str, Connector]:
    """Point the `github` connector at Daimon's router, which picks each call's App token."""
    router = github_router_url(public_url)
    return {
        key: replace(c, url=router) if is_github_connector(c.url, public_url) else c
        for key, c in connectors.items()
    }


class TurnRouters:
    """Each relayed turn's GitHub router bearer, opened once per turn credential.

    Only Daimon holds a bearer: the provider or harness sees the relay's tool
    results. The turn's end closes its router (`template_mcp.end_turn_credential`).
    """

    def __init__(self, sessionmaker: async_sessionmaker[AsyncSession], settings: Settings) -> None:
        self._sessionmaker, self._config = sessionmaker, settings.github_app
        self._bearers: dict[uuid.UUID, tuple[datetime, str | None]] = {}
        self._locks: dict[uuid.UUID, asyncio.Lock] = {}

    @property
    def configured(self) -> bool:
        return self._config.app_id is not None and self._config.private_key is not None

    async def bearer(self, turn: RelayTurn, fernet: MultiFernet) -> str | None:
        from daimon.core.github_app_session import GitHubTokenMintUnavailable
        from daimon.core.github_turn_router import TURN_ROUTER_TTL, open_turn_router

        jti, expires_at = turn.token_jti, turn.expires_at
        if jti is None or expires_at is None:
            return None
        now = datetime.now(UTC)
        until = min(expires_at, now + TURN_ROUTER_TTL)
        for key in [k for k, (lapses, _) in self._bearers.items() if lapses <= now]:
            del self._bearers[key]
        for key, lock in list(self._locks.items()):
            if key not in self._bearers and not lock.locked():
                del self._locks[key]
        async with self._locks.setdefault(jti, asyncio.Lock()):
            if jti in self._bearers:
                return self._bearers[jti][1]
            try:
                async with httpx.AsyncClient() as client:
                    bearer = await open_turn_router(
                        self._sessionmaker,
                        client,
                        tenant_id=turn.tenant_id,
                        agent_id=turn.agent_id,
                        account_id=turn.requester,
                        turn_jti=jti,
                        expires_at=until,
                        config=self._config,
                        fernet=fernet,
                    )
            except (GitHubTokenMintUnavailable, ValueError, httpx.HTTPError) as error:
                log.warning("connector_relay.github_unavailable", error_type=type(error).__name__)
                return None  # Retried by the turn's next call.
            self._bearers[jti] = (until, bearer)
            return bearer


async def record_connectors(
    sessionmaker: async_sessionmaker[AsyncSession], turn: RelayTurn, origin: TurnOriginRow
) -> Mapping[str, Connector]:
    """A Daimon-record agent's connectors, when the credential fits where it runs.

    A self-hosted harness asks in-process, so only its uncarded credential is served, or
    a pressed card's (a signed server's write), and only connectors without the operator's
    own harness credential.
    An uncarded credential naming another record is an agent-origin harness turn
    (`mint_turn_mcp_authorization`), which reaches that agent's connectors the same way.
    """
    from daimon.core.connector_relay import connectors_of, harness_connectors
    from daimon.core.mux_backend import resource_scope
    from daimon.core.stores.selfhosted_resources import SelfHostedAgents
    from mux.errors import ProviderError

    scope = resource_scope(tenant_id=str(turn.tenant_id))
    try:
        agent = await SelfHostedAgents(sessionmaker).resolve(scope, origin.responder_ma_agent_id)
    except ProviderError:
        return {}
    in_process = host_calls.gate_path(agent.spec.model.provider) == "in_process"
    if derive_agent_uuid(
        tenant_id=turn.tenant_id, ma_agent_id=agent.ref.id
    ) != turn.agent_id or not (
        record_connector_access(
            agent.spec.model.provider,
            carded=turn.carded,
            confirmed=turn.confirmed_call_id is not None,
        )
    ):
        return {}
    carded = turn.carded and not in_process
    return connectors_of(agent.spec) if carded else harness_connectors(agent.spec)


async def post_connector_card(
    runtime: McpRuntime, turn: RelayTurn, origin: TurnOriginRow, row: HostCallCardRow
) -> bool:
    """Post the Approve card of a connector's call where the turn runs, as its requester."""
    from daimon.adapters.mcp.auth.resolver import AuthIdentity
    from daimon.adapters.mcp.tools._own_card import post_own_card
    from daimon.core.stores.domain import Role

    identity = AuthIdentity(
        account_id=turn.account_id,
        tenant_id=turn.tenant_id,
        role=Role.USER,
        platform=turn.platform,
        external_id=turn.external_id,
        chat_agent_id=turn.agent_id,
        platform_user_id=row.requester_platform_user_id,
        chat_session_id=turn.chat_session_id,
        requester_account_id=turn.requester_account_id,
        no_confirmation_surface=True,
        foreign_home_id=turn.foreign_home_id,
    )
    return await host_calls.post_call_card(
        runtime.session_factory,
        row,
        post=lambda card: post_own_card(runtime, identity, origin=origin, card=card),
    )


def build_connector_relay(
    runtime: McpRuntime,
    auth: TokenVerifier,
    public_url: str,
    *,
    open_session: OpenSession = interactive_session,
    signed_door: SignedDoor | None = None,
    signed: SignedServers | None = None,
    calls: CallLog | None = None,
) -> ConnectorRelay:
    """The relay over this server's runtime: the agent's source spec, R1 tokens, own cards."""
    from daimon.core.agent_record_ports import DAIMON_ID_PREFIXES
    from daimon.core.channel_backend import AgentBackendRefused, load_backend_agent
    from daimon.core.connector_relay import connectors_of, harness_connectors
    from daimon.core.defaults.metadata import MA_METADATA_KEY_NAME

    sessionmaker = runtime.session_factory
    routers = TurnRouters(sessionmaker, runtime.settings)

    async def load_connectors(
        turn: RelayTurn, origin: TurnOriginRow, saved: BetaManagedAgentsAgent | None = None, /
    ) -> Mapping[str, Connector]:
        found = await _load_connectors(turn, origin, saved)
        # With the GitHub App, `github` reaches the agent's repos as on Claude.
        return route_github(found, public_url) if routers.configured else found

    async def _load_connectors(
        turn: RelayTurn, origin: TurnOriginRow, saved: BetaManagedAgentsAgent | None
    ) -> Mapping[str, Connector]:
        if origin.responder_ma_agent_id.startswith(DAIMON_ID_PREFIXES):
            return await record_connectors(sessionmaker, turn, origin)
        # Uncarded and not a record: a Managed Agents agent answering on its own
        # self-hosted pick. Only Daimon reads its configuration; the turn never does.
        name = origin.responder_name
        if saved is not None:
            # The contained decision found it by that name already (`read_agent_source`).
            name = saved.metadata.get(MA_METADATA_KEY_NAME, "")
        try:
            agent = await load_backend_agent(
                runtime.client,
                sessionmaker,
                tenant_id=turn.tenant_id,
                agent_name=name,
                actual_agent=saved,
            )
        except AgentBackendRefused:
            return {}
        spec = agent.source.spec if agent.source is not None else None
        if spec is None or agent.agent_id != turn.agent_id:
            return {}
        return connectors_of(spec) if turn.carded else harness_connectors(spec)

    async def load_hosted_agent(
        turn: RelayTurn, origin: TurnOriginRow
    ) -> tuple[Mapping[str, Connector], BetaManagedAgentsAgent] | None:
        from daimon.core.mux_compat import read_agent_source

        read = await read_agent_source(
            runtime.client,
            origin.responder_ma_agent_id,
            tenant_id=turn.tenant_id,
            records=sessionmaker,
        )
        if read is None:
            return None
        source, saved = read
        found = connectors_of(source.spec)
        return (route_github(found, public_url) if routers.configured else found), saved

    async def load_agent(turn: RelayTurn) -> BetaManagedAgentsAgent | None:
        from anthropic import AnthropicError
        from daimon.core.anthropic_guard import AnthropicDisabled
        from mux.errors import ProviderError

        try:
            async with asyncio.timeout(FACTS_WAIT_S):
                return await find_agent_by_derived_uuid_cached(
                    runtime.client,
                    runtime.resolver_cache,
                    tenant_id=turn.tenant_id,
                    agent_id=turn.agent_id,
                    records=sessionmaker,
                )
        except (AnthropicDisabled, AnthropicError, ProviderError, TimeoutError, ValueError):
            return None

    async def token_for(turn: RelayTurn, connector: Connector) -> str | None:
        if runtime.fernet is None:
            return None
        if connector.url == github_router_url(public_url):
            return await routers.bearer(turn, runtime.fernet)
        return await relay_token(
            sessionmaker,
            runtime.fernet,
            turn,
            connector,
            clients=runtime.settings.mcp_oauth.clients,
        )

    return ConnectorRelay(
        auth=auth,
        settings=runtime.settings,
        sessionmaker=sessionmaker,
        public_url=public_url,
        load_connectors=load_connectors,
        token_for=token_for,
        post_card=partial(post_connector_card, runtime),
        open_session=open_session,
        world=runtime.eval_world,
        signed_door=signed_door,
        signed=signed,
        load_hosted_agent=load_hosted_agent,
        load_agent=load_agent,
        calls=calls,
        runtime=runtime,
    )
