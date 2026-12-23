"""Authorize and return a signed receiver's HTTP response."""

from __future__ import annotations

import asyncio
import json
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from datetime import UTC, datetime
from traceback import walk_tb
from typing import Final, Literal, assert_never, cast
from uuid import UUID

import structlog
from anthropic import AnthropicError, AsyncAnthropic
from anthropic.types.beta import BetaManagedAgentsAgent
from asyncpg import (  # pyright: ignore[reportMissingTypeStubs]
    InterfaceError,
    InternalClientError,
    PostgresError,
)
from daimon.adapters.mcp.door_send import send_approved_write
from daimon.adapters.mcp.door_transport import (
    BufferedDoorReply,
    DoorRequest,
    buffer_door_reply,
    canonical_door_post,
    door_bearer,
    normalize_door_body,
    parse_door_request,
    public_door_answer,
)
from daimon.core.anthropic_guard import AnthropicDisabled, require_anthropic
from daimon.core.caller_proof import REFUSE_DISCORD_ACCESS_UNAVAILABLE
from daimon.core.config import DoorServer, Settings
from daimon.core.db import read_only_snapshot
from daimon.core.db_transient import is_database_io_failure, sqlstate
from daimon.core.discord_admission import DiscordAdmission
from daimon.core.door_decision import (
    ReadDecision,
    ReadRefusalReason,
    ReadRefused,
    confirm_private_read_release,
    decide_read,
)
from daimon.core.door_execution import Sessions
from daimon.core.door_hosted import HostedCredential, decide_hosted_read, listed_hosted_reads
from daimon.core.door_registration import DoorRegistration, eligible_door_registrations
from daimon.core.door_routine import PrivateReadDecision
from daimon.core.door_selection import (
    PRIVATE_DRAFT,
    agent_arrays,
    door_declaration,
    listed_session_tools,
    saved_agent_matches,
)
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.ma_resolver import ResolverCache, find_agent_by_derived_uuid_cached
from daimon.core.mcp_auth import (
    DoorTokenFacts,
    SessionCredential,
    confirm_door_token_in,
    verify_door_mcp_token,
)
from daimon.core.mcp_identity import IdentitySigner
from daimon.core.mcp_rpc import PROTOCOL_VERSION
from daimon.core.stores import UnflushedReadState, mux_state
from daimon.core.stores.selfhosted_resources import SelfHostedAgents
from daimon_door import Document, JsonValue
from mux.errors import ProviderError, ScopeViolation
from pydantic import ValidationError
from sqlalchemy import text
from sqlalchemy.exc import (
    DBAPIError,
    DisconnectionError,
    MultipleResultsFound,
    PendingRollbackError,
    SQLAlchemyError,
    StatementError,
)
from sqlalchemy.exc import TimeoutError as PoolTimeoutError
from starlette.requests import Request
from starlette.responses import JSONResponse, Response

__all__ = ["SessionRequest", "build_door_handler", "receiver_tool_error", "served_receiver"]

log = structlog.get_logger(__name__)

_CONTRADICTORY_DATA = (ValidationError, UnflushedReadState, MultipleResultsFound)
_DRAFT_UNCERTAIN = "Gmail may have saved this draft. Check your Drafts folder before asking again."
#: JSON-RPC: invalid request, method not found, invalid params.
_REFUSED_BEFORE_RUNNING: Final = frozenset({-32600, -32601, -32602})
_DRAFT_STOPPED = "This run was stopped before saving your draft."
_CALL_FAILED = "I couldn’t use this data server. Please try again."
# Only these resolver operations perform local database I/O.
_LOCAL_AGENT_READS = (
    SelfHostedAgents.list.__code__,
    SelfHostedAgents.owns.__code__,
    SelfHostedAgents.retrieve.__code__,
)


def _refuse(
    status: int, reason: str, server: str | None, *, response: Response | None = None
) -> Response:
    write_log = log.info if reason == "no_bearer" else log.warning
    write_log("mcp_identity.relay_refused", status=status, reason=reason, server=server)
    return Response(status_code=status) if response is None else response


def receiver_tool_error(request_id: JsonValue, message: str) -> Response:
    return JSONResponse(
        {
            "jsonrpc": "2.0",
            "id": request_id,
            "result": {"isError": True, "content": [{"type": "text", "text": message}]},
        }
    )


def _read_refusal(
    reason: ReadRefusalReason,
    admitted: DoorRequest,
    server: str,
    *,
    by_session: bool = False,
    detail: str | None = None,
) -> Response:
    match reason:
        case "credential":
            return _refuse(401, reason, server)
        case "cancelled" | "expired" | "unavailable":
            if not by_session:
                return _refuse(503, reason, server)
            message = (
                "This run was stopped before reading company data."
                if reason == "cancelled"
                else _CALL_FAILED
            )
        case "invocation":
            message = "Please mention me once more in this thread so I can check the data."
        case "incapable":
            message = (
                "I can’t use this data server in this conversation. "
                "Please start a new conversation and mention me there."
            )
        case "uncategorized":
            message = (
                "I can only use this data server in a channel with a confirmed category. "
                "Please mention me in an eligible channel."
            )
        case "access" | "changed" | "invalid":
            message = "I can’t use this data server here."
        case _:
            assert_never(reason)

    if "id" not in admitted.body:
        return _refuse(403, reason, server)
    if by_session:
        message = detail or message
        return _refuse(
            200, reason, server, response=receiver_tool_error(admitted.body["id"], message)
        )
    response = JSONResponse(
        {
            "jsonrpc": "2.0",
            "id": admitted.body["id"],
            "error": {"code": -32000, "message": message},
        }
    )
    return _refuse(200, reason, server, response=response)


def _expiry_reason(
    now: float, request_deadline: float, authority_deadline: float | None = None
) -> Literal["request_expired", "expired"] | None:
    if not now < request_deadline:
        return "request_expired"
    if authority_deadline is not None and not now < authority_deadline:
        return "expired"
    return None


async def _verify_discovery(
    sessions: Sessions,
    *,
    settings: Settings,
    registration: DoorRegistration,
    token: str,
    secret: bytes,
) -> DoorTokenFacts | None:
    async with read_only_snapshot(sessions) as db:
        return await verify_door_mcp_token(
            db,
            settings=settings,
            registration=registration,
            token=token,
            secret=secret,
            now=await mux_state.database_clock(db),
        )


def _resolver_database_failure(error: Exception) -> bool:
    local_read = any(
        any(frame.f_code is code for code in _LOCAL_AGENT_READS)
        for frame, _ in walk_tb(error.__traceback__)
    )
    pending: list[BaseException] = [error]
    seen: set[int] = set()
    while pending:
        item = pending.pop()
        if not isinstance(item, Exception) or id(item) in seen:
            return False
        seen.add(id(item))
        if isinstance(item, ExceptionGroup):
            members = cast("ExceptionGroup[Exception]", item).exceptions
            if not members:
                return False
            pending.extend(members)
        elif isinstance(
            item, (DBAPIError, DisconnectionError, PendingRollbackError, PoolTimeoutError)
        ):
            continue
        elif isinstance(item, StatementError):
            original = item.orig
            if not isinstance(original, Exception):
                return False
            if isinstance(original, (ExceptionGroup, SQLAlchemyError)) or sqlstate(item) is None:
                pending.append(cast("Exception", original))
        elif isinstance(item, SQLAlchemyError):
            return False
        elif isinstance(item, (PostgresError, InterfaceError, InternalClientError)):
            continue
        elif sqlstate(item) is None and not (local_read and isinstance(item, OSError)):
            return False
    return True


async def _saved_agent(
    sessions: Sessions,
    *,
    client: AsyncAnthropic,
    resolver: ResolverCache,
    tenant_id: UUID,
    agent_id: UUID,
    agent_name: str | None = None,
) -> BetaManagedAgentsAgent | Literal["access", "unavailable"]:
    """The credential's saved agent, checked.

    Split from `_confirm_discovery`, which needs the agent's name from a receiver token.
    """
    try:
        require_anthropic(client)
        provider = client.with_options(max_retries=0)
        saved = await find_agent_by_derived_uuid_cached(
            provider,
            resolver,
            tenant_id=tenant_id,
            agent_id=agent_id,
            records=sessions,
        )
    except (ScopeViolation, *_CONTRADICTORY_DATA):
        return "access"
    except ProviderError as error:
        return "access" if error.category == "not_found" else "unavailable"
    except (AnthropicDisabled, AnthropicError, TimeoutError):
        return "unavailable"
    except Exception as error:
        if not _resolver_database_failure(error):
            raise
        return "unavailable"

    if saved is None:
        return "access"
    try:
        derived = derive_agent_uuid(tenant_id=tenant_id, ma_agent_id=saved.id)
        if derived != agent_id or not saved_agent_matches(
            saved,
            tenant_id=tenant_id,
            ma_agent_id=saved.id,
            agent_name=saved.name if agent_name is None else agent_name,
        ):
            return "access"
        agent_arrays(saved)
    except (AttributeError, TypeError, ValueError, RecursionError):
        return "access"
    return saved


async def _confirm_discovery(
    sessions: Sessions,
    *,
    settings: Settings,
    client: AsyncAnthropic,
    resolver: ResolverCache,
    facts: DoorTokenFacts,
) -> float | Literal["access", "unavailable"]:
    authority = facts.authority
    saved = await _saved_agent(
        sessions,
        client=client,
        resolver=resolver,
        tenant_id=authority.tenant_id,
        agent_id=authority.agent_id,
        agent_name=authority.relay.agent_name,
    )
    if isinstance(saved, str):
        return saved
    try:
        async with sessions.begin() as db:
            await db.execute(text("SET TRANSACTION ISOLATION LEVEL READ COMMITTED, READ WRITE"))
            deadline = await confirm_door_token_in(db, settings=settings, facts=facts)
    except _CONTRADICTORY_DATA:
        return "access"
    except Exception as error:
        if not is_database_io_failure(error):
            raise
        return "unavailable"
    return "access" if deadline is None else deadline


def _call_inputs(admitted: DoorRequest) -> tuple[str, dict[str, JsonValue]] | None:
    params = admitted.body.get("params")
    if admitted.body.get("method") != "tools/call" or not isinstance(params, dict):
        return None
    name = params.get("name")
    arguments = params.get("arguments")
    if type(name) is not str or not isinstance(arguments, dict):
        return None
    return name, arguments


def _matches_dispatch(admitted: DoorRequest, dispatch: ReadDecision | PrivateReadDecision) -> bool:
    current = _call_inputs(admitted)
    if current is None or current[0] != dispatch.tool:
        return False
    try:
        arguments_json = json.dumps(
            current[1], ensure_ascii=False, allow_nan=False, separators=(",", ":")
        ).encode("utf-8")
    except (TypeError, ValueError, RecursionError):
        return False
    return arguments_json == dispatch.arguments_json


def _correlates(buffered: BufferedDoorReply, dispatch: ReadDecision | PrivateReadDecision) -> bool:
    try:
        return (
            bool(buffered.call_id_digest)
            and buffered.audience is not None
            and buffered.audience.encode("utf-8") == dispatch.document_bytes
        )
    except UnicodeError:
        return False


def served_receiver(settings: Settings, name: str) -> tuple[DoorRegistration, DoorServer] | None:
    """The one eligible receiver of this name, with a read to serve.

    The mount and the connector relay share it; `door_declaration` needs a registration.
    """
    registrations = [entry for entry in eligible_door_registrations(settings) if entry.name == name]
    if len(registrations) != 1:
        return None
    (registration,) = registrations
    declaration = door_declaration(settings, registration)
    if (
        declaration is None
        or declaration.channel_scoped is not False
        or not any(kind == "read" for _, kind in declaration.door.tools)
    ):
        return None
    return registration, declaration


@dataclass(frozen=True, slots=True)
class SessionRequest:
    """A list or a call that the connector relay read for a session's verified credential.

    The mount's handler takes an HTTP request, whose bearer is the receiver's own token.
    """

    credential: SessionCredential | HostedCredential
    registration: DoorRegistration
    declaration: DoorServer
    body: dict[str, JsonValue]
    raw_body: bytes | None = field(default=None, repr=False)
    saved_agent: BetaManagedAgentsAgent | None = field(default=None, repr=False, kw_only=True)
    ready_by: float | None = field(default=None, kw_only=True)

    def admitted(self) -> DoorRequest:
        return DoorRequest(normalize_door_body(self.body), PROTOCOL_VERSION)


def build_door_handler(
    *,
    settings: Settings,
    discord: DiscordAdmission,
    signer: IdentitySigner,
    client: AsyncAnthropic,
    resolver: ResolverCache,
    sessions: Sessions,
    parse_request: Callable[
        [Request, DoorServer], Awaitable[DoorRequest | BufferedDoorReply]
    ] = parse_door_request,
    monotonic: Callable[[], float] = lambda: asyncio.get_running_loop().time(),
    utc_now: Callable[[], datetime] = lambda: datetime.now(UTC),
) -> Callable[[Request | SessionRequest], Awaitable[Response]]:
    async def list_for_session(request: SessionRequest, deadline: float) -> Response:
        """Answer a session's tool list by its place, and with no tools on any failure.

        The mount's discovery answers errors, and it is only ever installed where it may be
        used. This address must not lose a session its connection over a place or a fault.
        """
        credential, declaration = request.credential, request.declaration
        tools: list[JsonValue] = []
        try:
            async with asyncio.timeout_at(deadline):
                if isinstance(credential, HostedCredential):
                    assert request.saved_agent is not None
                    reads = await listed_hosted_reads(
                        sessions,
                        settings=settings,
                        declaration=declaration,
                        registration=request.registration,
                        credential=credential,
                        saved=request.saved_agent,
                    )
                else:
                    reads = await listed_session_tools(
                        sessions,
                        declaration=declaration,
                        credential=credential,
                        registration=request.registration,
                        policy=settings.tool_safety,
                    )
                if reads:
                    assert declaration.workspaces is not None
                    (workspace,) = declaration.workspaces
                    now = utc_now()
                    lifetime = (credential.expires_at - now).total_seconds()
                    if lifetime <= 0:
                        raise ValueError("expired listing credential")
                    admitted = request.admitted()
                    reply = await buffer_door_reply(
                        admitted,
                        declaration,
                        signer,
                        workspace,
                        now,
                        None,
                        sign_by=min(deadline, monotonic() + lifetime),
                        listed_names=reads,
                    )
                    answer = public_door_answer(admitted, reply)
                    if answer is None or "result" not in answer:
                        raise ValueError("no catalogue")
                    listed = cast("dict[str, list[dict[str, JsonValue]]]", answer["result"])
                    tools = [tool for tool in listed["tools"] if tool["name"] in reads]
        except Exception as error:
            log.warning(
                "door.list_unavailable", server=declaration.name, error_type=type(error).__name__
            )
        return JSONResponse(
            {"jsonrpc": "2.0", "id": request.body["id"], "result": {"tools": tools}}
        )

    async def handle_door_request(request: Request | SessionRequest) -> Response:
        request_deadline = monotonic() + 70.0
        by_session = isinstance(request, SessionRequest)
        if by_session and request.body["method"] == "tools/list":
            return await list_for_session(
                request, min(request_deadline, request.ready_by or request_deadline)
            )
        timeout = asyncio.timeout_at(request_deadline)
        server = None
        draft_exchange_started = False

        def mark_write_exchange() -> None:
            nonlocal draft_exchange_started
            draft_exchange_started = True

        def refuse(status: int, reason: str) -> Response:
            if isinstance(request, SessionRequest) and request.body["method"] == "tools/call":
                return _refuse(
                    200,
                    reason,
                    server,
                    response=receiver_tool_error(
                        request.body["id"],
                        _DRAFT_UNCERTAIN if draft_exchange_started else _CALL_FAILED,
                    ),
                )
            return _refuse(status, reason, server)

        try:
            async with timeout:
                if by_session:
                    registration, declaration = request.registration, request.declaration
                else:
                    name: object = request.path_params.get("name")
                    if (
                        not isinstance(name, str)
                        or not name
                        or not canonical_door_post(request, name)
                        or (served := served_receiver(settings, name)) is None
                    ):
                        return refuse(503, "receiver_not_ready")
                    registration, declaration = served
                server = declaration.name

                if (
                    by_session
                    and isinstance(request.credential, SessionCredential)
                    and request.body["method"] == "tools/call"
                ):
                    params = request.body.get("params")
                    tool = params.get("name") if isinstance(params, dict) else None
                    # A Gmail draft needs no card: the read path decides it for a private chat.
                    if (
                        isinstance(tool, str)
                        and tool != PRIVATE_DRAFT
                        and dict(declaration.door.tools).get(tool) in ("write", "needs_a_person")
                    ):
                        # The write transport owns the request deadline and classifies
                        # timeouts after the first send as an unknown outcome.
                        timeout.reschedule(None)
                        request_id = request.body["id"]
                        result = await send_approved_write(
                            sessions,
                            settings=settings,
                            discord=discord,
                            signer=signer,
                            client=client,
                            credential=request.credential,
                            registration=registration,
                            raw_body=request.raw_body,
                            request_id=request_id,
                            tool=tool,
                            utc_now=utc_now,
                            deadline=request_deadline,
                        )
                        return JSONResponse({"jsonrpc": "2.0", "id": request_id, "result": result})

                configured_secret = settings.mcp.jwt_secret
                if configured_secret is None or server not in signer.door_names:
                    return refuse(503, "receiver_not_ready")
                try:
                    secret = configured_secret.get_secret_value().encode("utf-8")
                except UnicodeError:
                    return refuse(503, "receiver_not_ready")
                if len(secret) < 32:
                    return refuse(503, "receiver_not_ready")
                token = request.credential if by_session else door_bearer(request)
                if token is None:
                    return refuse(401, "no_bearer")
                if by_session:
                    try:
                        admitted = request.admitted()
                    except (ValueError, RecursionError):
                        admitted = BufferedDoorReply(400)
                else:
                    admitted = await parse_request(request, declaration)
                if isinstance(admitted, BufferedDoorReply):
                    reason = {400: "malformed_request", 413: "request_too_large"}.get(
                        admitted.status, "receiver_not_ready"
                    )
                    return refuse(admitted.status, reason)

                assert declaration.workspaces is not None
                (workspace,) = declaration.workspaces
                document: Document | None = None
                dispatch = None
                if admitted.body["method"] == "tools/call":
                    call = _call_inputs(admitted)
                    if call is None or not call[0] or call[0] != call[0].strip():
                        return refuse(400, "malformed_request")
                    tool_name, arguments = call
                    if expiry := _expiry_reason(monotonic(), request_deadline):
                        return refuse(503, expiry)
                    try:
                        if isinstance(token, HostedCredential):
                            assert by_session and request.saved_agent is not None
                            dispatch = await decide_hosted_read(
                                sessions,
                                settings=settings,
                                discord=discord,
                                credential=token,
                                registration=registration,
                                declaration=declaration,
                                saved=request.saved_agent,
                                ready_by=request.ready_by,
                                tool_name=tool_name,
                                arguments=arguments,
                            )
                        else:
                            dispatch = await decide_read(
                                sessions,
                                settings=settings,
                                discord=discord,
                                client=client,
                                token=token,
                                registration=registration,
                                tool_name=tool_name,
                                arguments=arguments,
                            )
                    except ReadRefused as refusal:
                        return _read_refusal(
                            refusal.reason,
                            admitted,
                            server,
                            by_session=by_session,
                            detail=(
                                REFUSE_DISCORD_ACCESS_UNAVAILABLE
                                if isinstance(token, HostedCredential)
                                and refusal.reason == "unavailable"
                                else _CALL_FAILED
                                if isinstance(token, HostedCredential)
                                and refusal.reason == "cancelled"
                                else _DRAFT_STOPPED
                                if tool_name == PRIVATE_DRAFT and refusal.reason == "cancelled"
                                else refusal.message
                            ),
                        )
                    document = dispatch.document
                    if not _matches_dispatch(admitted, dispatch):
                        return _read_refusal("access", admitted, server, by_session=by_session)
                    authority_deadline = dispatch.deadline
                else:
                    assert isinstance(token, str)  # A session's list is answered above.
                    try:
                        discovery_facts = await _verify_discovery(
                            sessions,
                            settings=settings,
                            registration=registration,
                            token=token,
                            secret=secret,
                        )
                    except _CONTRADICTORY_DATA:
                        return refuse(503, "unavailable")
                    except Exception as error:
                        if not is_database_io_failure(error):
                            raise
                        return refuse(503, "unavailable")
                    if discovery_facts is None:
                        return refuse(401, "token_rejected")
                    confirmed = await _confirm_discovery(
                        sessions,
                        settings=settings,
                        client=client,
                        resolver=resolver,
                        facts=discovery_facts,
                    )
                    if isinstance(confirmed, str):
                        return _read_refusal(confirmed, admitted, server)
                    authority_deadline = confirmed

                sign_by = min(request_deadline, authority_deadline)
                if expiry := _expiry_reason(monotonic(), request_deadline, authority_deadline):
                    return refuse(503, expiry)
                signed_arguments = (
                    dispatch.signed_arguments if isinstance(dispatch, PrivateReadDecision) else None
                )
                buffered = await buffer_door_reply(
                    admitted,
                    declaration,
                    signer,
                    workspace,
                    utc_now(),
                    document,
                    sign_by=sign_by,
                    signed_arguments=signed_arguments,
                    on_write_exchange=mark_write_exchange,
                )
                try:
                    if buffered.status not in (200, 202, 204):
                        if buffered.status == 403:
                            return _read_refusal("access", admitted, server, by_session=by_session)
                        if buffered.status == 503:
                            expiry = _expiry_reason(
                                monotonic(), request_deadline, authority_deadline
                            )
                            return refuse(503, expiry or "receiver_not_ready")
                        reason = {400: "malformed_request", 413: "request_too_large"}.get(
                            buffered.status, "exchange_failed"
                        )
                        return refuse(buffered.status, reason)

                    call_id_digest = None
                    if dispatch is not None:
                        if not _correlates(buffered, dispatch):
                            return refuse(502, "invalid_response")
                        call_id_digest = buffered.call_id_digest

                    if expiry := _expiry_reason(monotonic(), request_deadline):
                        return refuse(503, expiry)
                    try:
                        answer = public_door_answer(admitted, buffered)
                    except (ValueError, RecursionError):
                        return refuse(502, "invalid_response")
                    try:
                        if by_session and answer is not None and "error" in answer:
                            error = answer["error"]
                            code = error.get("code") if isinstance(error, dict) else None
                            message = error.get("message") if isinstance(error, dict) else None
                            # Only a request refused before it ran is a definite answer. After
                            # any other error the draft may exist.
                            if (
                                not draft_exchange_started
                                or code not in _REFUSED_BEFORE_RUNNING
                                or not isinstance(message, str)
                                or not message.strip()
                            ):
                                return refuse(502, "exchange_failed")
                            response = receiver_tool_error(admitted.body["id"], message)
                        elif answer is None:
                            response = Response(status_code=buffered.status)
                        else:
                            response = JSONResponse(answer, status_code=buffered.status)
                    except (TypeError, ValueError, RecursionError):
                        return refuse(502, "invalid_response")
                    finally:
                        del answer
                finally:
                    del buffered

                if expiry := _expiry_reason(monotonic(), request_deadline):
                    return refuse(503, expiry)
                if (
                    isinstance(dispatch, PrivateReadDecision)
                    and dispatch.confirm_release is not None
                ):
                    try:
                        authority_deadline = await confirm_private_read_release(
                            dispatch.confirm_release, ready_by=sign_by
                        )
                    except ReadRefused as refusal:
                        return _read_refusal(
                            refusal.reason,
                            admitted,
                            server,
                            by_session=by_session,
                            detail=(
                                (
                                    _CALL_FAILED
                                    if isinstance(token, HostedCredential)
                                    else "This run was stopped before I could return the answer."
                                )
                                if refusal.reason == "cancelled"
                                else refusal.message
                            ),
                        )
                    if expiry := _expiry_reason(monotonic(), request_deadline, authority_deadline):
                        return refuse(503, expiry)
                if call_id_digest is not None:
                    log.info(
                        "door.write_released" if draft_exchange_started else "door.read_released",
                        server=server,
                        call_id_digest=call_id_digest,
                    )
                return response
        except TimeoutError:
            if not timeout.expired():
                raise
            return refuse(503, "request_expired")

    return handle_door_request
