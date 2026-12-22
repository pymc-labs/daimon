"""Authorize and return a signed receiver's HTTP response."""

from __future__ import annotations

import asyncio
import json
from collections.abc import Awaitable, Callable
from datetime import UTC, datetime
from traceback import walk_tb
from typing import Literal, assert_never, cast

import structlog
from anthropic import AnthropicError, AsyncAnthropic
from asyncpg import (  # pyright: ignore[reportMissingTypeStubs]
    InterfaceError,
    InternalClientError,
    PostgresError,
)
from daimon.adapters.mcp.door_transport import (
    BufferedDoorReply,
    DoorRequest,
    buffer_door_reply,
    canonical_door_post,
    parse_door_request,
    public_door_answer,
)
from daimon.core.anthropic_guard import AnthropicDisabled, require_anthropic
from daimon.core.config import Settings
from daimon.core.db import read_only_snapshot
from daimon.core.db_transient import is_database_io_failure, sqlstate
from daimon.core.discord_admission import DiscordAdmission
from daimon.core.door_decision import ReadDecision, ReadRefusalReason, ReadRefused, decide_read
from daimon.core.door_execution import Sessions
from daimon.core.door_registration import DoorRegistration, eligible_door_registrations
from daimon.core.door_selection import agent_arrays, door_declaration, saved_agent_matches
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.ma_resolver import ResolverCache, find_agent_by_derived_uuid_cached
from daimon.core.mcp_auth import DoorTokenFacts, confirm_door_token_in, verify_door_mcp_token
from daimon.core.mcp_identity import IdentitySigner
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

__all__ = ["build_door_handler"]

log = structlog.get_logger(__name__)

_CONTRADICTORY_DATA = (ValidationError, UnflushedReadState, MultipleResultsFound)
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


def _read_refusal(reason: ReadRefusalReason, admitted: DoorRequest, server: str) -> Response:
    match reason:
        case "credential":
            return _refuse(401, reason, server)
        case "cancelled" | "expired" | "unavailable":
            return _refuse(503, reason, server)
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
    response = JSONResponse(
        {
            "jsonrpc": "2.0",
            "id": admitted.body["id"],
            "error": {"code": -32000, "message": message},
        }
    )
    return _refuse(200, reason, server, response=response)


def _bearer(request: Request) -> str | None:
    authorization = request.headers.getlist("authorization")
    if len(authorization) != 1:
        return None
    (header,) = authorization
    token = header[7:]
    if (
        header[:7].lower() != "bearer "
        or not token
        or "," in token
        or any(char.isspace() for char in token)
    ):
        return None
    return token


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


async def _confirm_discovery(
    sessions: Sessions,
    *,
    settings: Settings,
    client: AsyncAnthropic,
    resolver: ResolverCache,
    facts: DoorTokenFacts,
    previous_agent: tuple[str, str] | None = None,
) -> tuple[tuple[str, str], float] | Literal["access", "unavailable"]:
    authority = facts.authority
    try:
        require_anthropic(client)
        provider = client.with_options(max_retries=0)
        saved = await find_agent_by_derived_uuid_cached(
            provider,
            resolver,
            tenant_id=authority.tenant_id,
            agent_id=authority.agent_id,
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
        agent = (saved.id, saved.name)
        if (
            not saved_agent_matches(
                saved,
                tenant_id=authority.tenant_id,
                ma_agent_id=agent[0],
                agent_name=authority.relay.agent_name,
            )
            or derive_agent_uuid(tenant_id=authority.tenant_id, ma_agent_id=agent[0])
            != authority.agent_id
            or (previous_agent is not None and agent != previous_agent)
        ):
            return "access"
        agent_arrays(saved)
    except (AttributeError, TypeError, ValueError, RecursionError):
        return "access"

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
    return "access" if deadline is None else (agent, deadline)


def _call_inputs(admitted: DoorRequest) -> tuple[str, dict[str, JsonValue]] | None:
    params = admitted.body.get("params")
    if admitted.body.get("method") != "tools/call" or not isinstance(params, dict):
        return None
    name = params.get("name")
    arguments = params.get("arguments")
    if type(name) is not str or not isinstance(arguments, dict):
        return None
    return name, arguments


def _matches_dispatch(admitted: DoorRequest, dispatch: ReadDecision) -> bool:
    current = _call_inputs(admitted)
    if current is None or current[0] != dispatch.operation.tool:
        return False
    try:
        arguments_json = json.dumps(
            current[1], ensure_ascii=False, allow_nan=False, separators=(",", ":")
        ).encode("utf-8")
    except (TypeError, ValueError, RecursionError):
        return False
    return arguments_json == dispatch.arguments_json


def _correlates(buffered: BufferedDoorReply, dispatch: ReadDecision) -> bool:
    try:
        return (
            bool(buffered.call_id_digest)
            and buffered.audience is not None
            and buffered.audience.encode("utf-8") == dispatch.document_bytes
        )
    except UnicodeError:
        return False


def build_door_handler(
    *,
    settings: Settings,
    discord: DiscordAdmission,
    signer: IdentitySigner,
    client: AsyncAnthropic,
    resolver: ResolverCache,
    sessions: Sessions,
) -> Callable[[Request], Awaitable[Response]]:
    async def handle_door_request(request: Request) -> Response:
        loop = asyncio.get_running_loop()
        request_deadline = loop.time() + 70.0
        timeout = asyncio.timeout_at(request_deadline)
        server = None
        try:
            async with timeout:
                name: object = request.path_params.get("name")
                if not isinstance(name, str) or not name or not canonical_door_post(request, name):
                    return _refuse(503, "receiver_not_ready", server)
                registrations = [
                    entry for entry in eligible_door_registrations(settings) if entry.name == name
                ]
                if len(registrations) != 1:
                    return _refuse(503, "receiver_not_ready", server)
                (registration,) = registrations
                declaration = door_declaration(settings, registration)
                if (
                    declaration is None
                    or declaration.channel_scoped is not False
                    or not any(kind == "read" for _, kind in declaration.door.tools)
                ):
                    return _refuse(503, "receiver_not_ready", server)
                server = declaration.name

                configured_secret = settings.mcp.jwt_secret
                if configured_secret is None or server not in signer.door_names:
                    return _refuse(503, "receiver_not_ready", server)
                try:
                    secret = configured_secret.get_secret_value().encode("utf-8")
                except UnicodeError:
                    return _refuse(503, "receiver_not_ready", server)
                if len(secret) < 32:
                    return _refuse(503, "receiver_not_ready", server)
                token = _bearer(request)
                if token is None:
                    return _refuse(401, "no_bearer", server)
                admitted = await parse_door_request(request, declaration)
                if isinstance(admitted, BufferedDoorReply):
                    reason = {400: "malformed_request", 413: "request_too_large"}.get(
                        admitted.status, "receiver_not_ready"
                    )
                    return _refuse(admitted.status, reason, server)

                assert declaration.workspaces is not None
                (workspace,) = declaration.workspaces
                document: Document | None = None
                dispatch = None
                discovery_facts = None
                first_agent = None
                call = None
                if admitted.body["method"] == "tools/call":
                    call = _call_inputs(admitted)
                    if call is None or not call[0] or call[0] != call[0].strip():
                        return _refuse(400, "malformed_request", server)
                    tool_name, arguments = call
                    if expiry := _expiry_reason(loop.time(), request_deadline):
                        return _refuse(503, expiry, server)
                    try:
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
                        return _read_refusal(refusal.reason, admitted, server)
                    document = dispatch.document
                    if not _matches_dispatch(admitted, dispatch):
                        return _read_refusal("access", admitted, server)
                    authority_deadline = dispatch.deadline
                else:
                    try:
                        discovery_facts = await _verify_discovery(
                            sessions,
                            settings=settings,
                            registration=registration,
                            token=token,
                            secret=secret,
                        )
                    except _CONTRADICTORY_DATA:
                        return _refuse(503, "unavailable", server)
                    except Exception as error:
                        if not is_database_io_failure(error):
                            raise
                        return _refuse(503, "unavailable", server)
                    if discovery_facts is None:
                        return _refuse(401, "token_rejected", server)
                    confirmed = await _confirm_discovery(
                        sessions,
                        settings=settings,
                        client=client,
                        resolver=resolver,
                        facts=discovery_facts,
                    )
                    if isinstance(confirmed, str):
                        return _read_refusal(confirmed, admitted, server)
                    first_agent, authority_deadline = confirmed

                sign_by = min(request_deadline, authority_deadline)
                if expiry := _expiry_reason(loop.time(), request_deadline, authority_deadline):
                    return _refuse(503, expiry, server)
                buffered = await buffer_door_reply(
                    admitted,
                    declaration,
                    signer,
                    workspace,
                    datetime.now(UTC),
                    document,
                    sign_by=sign_by,
                )
                try:
                    if buffered.status not in (200, 202, 204):
                        if buffered.status == 403:
                            return _read_refusal("access", admitted, server)
                        if buffered.status == 503:
                            expiry = _expiry_reason(
                                loop.time(), request_deadline, authority_deadline
                            )
                            return _refuse(503, expiry or "receiver_not_ready", server)
                        reason = {400: "malformed_request", 413: "request_too_large"}.get(
                            buffered.status, "exchange_failed"
                        )
                        return _refuse(buffered.status, reason, server)

                    call_id_digest = None
                    if dispatch is not None:
                        if not _correlates(buffered, dispatch):
                            return _refuse(502, "invalid_response", server)
                        call_id_digest = buffered.call_id_digest

                    if expiry := _expiry_reason(loop.time(), request_deadline):
                        return _refuse(503, expiry, server)
                    if dispatch is not None:
                        assert call is not None
                        tool_name, arguments = call
                        try:
                            release = await decide_read(
                                sessions,
                                settings=settings,
                                discord=discord,
                                client=client,
                                token=token,
                                registration=registration,
                                tool_name=tool_name,
                                arguments=arguments,
                                previous=dispatch,
                            )
                        except ReadRefused as refusal:
                            return _read_refusal(refusal.reason, admitted, server)
                        authority_deadline = release.deadline
                    else:
                        assert discovery_facts is not None and first_agent is not None
                        confirmed = await _confirm_discovery(
                            sessions,
                            settings=settings,
                            client=client,
                            resolver=resolver,
                            facts=discovery_facts,
                            previous_agent=first_agent,
                        )
                        if isinstance(confirmed, str):
                            return _read_refusal(confirmed, admitted, server)
                        _, final_deadline = confirmed
                        authority_deadline = min(authority_deadline, final_deadline)

                    if expiry := _expiry_reason(loop.time(), request_deadline, authority_deadline):
                        return _refuse(503, expiry, server)
                    try:
                        answer = public_door_answer(admitted, buffered)
                    except (ValueError, RecursionError):
                        return _refuse(502, "invalid_response", server)
                    try:
                        if answer is None:
                            response = Response(status_code=buffered.status)
                        else:
                            response = JSONResponse(answer, status_code=buffered.status)
                    except (TypeError, ValueError, RecursionError):
                        return _refuse(502, "invalid_response", server)
                    finally:
                        del answer
                finally:
                    del buffered

                if expiry := _expiry_reason(loop.time(), request_deadline, authority_deadline):
                    return _refuse(503, expiry, server)
                if call_id_digest is not None:
                    log.info("door.read_released", server=server, call_id_digest=call_id_digest)
                return response
        except TimeoutError:
            if not timeout.expired():
                raise
            return _refuse(503, "request_expired", server)

    return handle_door_request
