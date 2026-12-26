"""Authorize and return a signed receiver's HTTP response."""

from __future__ import annotations

import asyncio
import json
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Literal, assert_never, cast

import structlog
from anthropic import AsyncAnthropic
from anthropic.types.beta import BetaManagedAgentsAgent
from daimon.adapters.mcp.door_send import send_approved_write
from daimon.adapters.mcp.door_transport import (
    BufferedDoorReply,
    DoorRequest,
    buffer_door_reply,
    edit_never_ran,
    edit_outcome,
    file_facts,
    is_error,
    normalize_door_body,
    public_door_answer,
    rpc_refusal_message,
)
from daimon.core.caller_proof import (
    REFUSE_DISCORD_ACCESS_UNAVAILABLE,
    REFUSE_NO_ELIGIBLE_SPACE,
    REFUSE_STEP_REPEAT,
    REFUSE_UNVERIFIED_STEP_PLACE,
)
from daimon.core.company_data_calls import note, open_call, server_time
from daimon.core.config import DoorServer, Settings
from daimon.core.connections.agent_use import OFF, UNCHECKED
from daimon.core.connections.model import Person
from daimon.core.connections.people import person_of
from daimon.core.discord_admission import DiscordAdmission
from daimon.core.door_approval import REFUSE_ROOM_MENTION
from daimon.core.door_decision import (
    ReadDecision,
    ReadRefusalReason,
    ReadRefused,
    confirm_private_read_release,
    decide_read,
    read_decision_io,
)
from daimon.core.door_execution import ExecutionRefused, Sessions
from daimon.core.door_hosted import HostedCredential, decide_hosted_read, listed_hosted_reads
from daimon.core.door_registration import DoorRegistration, eligible_door_registrations
from daimon.core.door_routine import PrivateReadDecision
from daimon.core.door_selection import (
    PRIVATE_DRAFT,
    door_declaration,
    listed_session_tools,
)
from daimon.core.door_teams import (
    CONNECTED_TEAMS,
    asks_for_team,
    read_teams,
    teams_facts,
    teams_key,
)
from daimon.core.features.snapshot import FeaturePlace, resolve_features
from daimon.core.features.tool_gate import CONNECTION_KEYS, connections_open
from daimon.core.mcp_auth import (
    SessionCredential,
)
from daimon.core.mcp_identity import IdentitySigner
from daimon.core.mcp_rpc import PROTOCOL_VERSION
from daimon.core.stores import door_offers
from daimon.core.stores.audience_facts import FACTS_WAIT_S
from daimon.core.stores.file_grants import Conversation, forget_offer, save_offer, settle
from daimon.core.stores.thread_sessions import thread_id_for_chat_grant
from daimon.core.workflows.runs import fail_change, send_change
from daimon_door import FileFacts, FileGrantWrite, JsonValue, Placed, needs_exact_card
from starlette.responses import JSONResponse, Response

__all__ = [
    "SessionRequest",
    "at_its_level",
    "build_door_handler",
    "log_hosted_refusal",
    "receiver_tool_error",
    "served_receiver",
]

log = structlog.get_logger(__name__)

_EDIT_UNCERTAIN = "I can't tell whether that edit was made. Check the file."
EDITS_UNAVAILABLE = "Daimon can't edit files right now. Nothing was changed."


def _called(body: dict[str, JsonValue]) -> JsonValue:
    params = body.get("params")
    return params.get("name") if isinstance(params, dict) else None


_DRAFT_UNCERTAIN = "Gmail may have saved this draft. Check your Drafts folder before asking again."
_WRITE_UNCERTAIN = "This change may already have been made. Check before trying again."
_DRAFT_STOPPED = "This run was stopped before saving your draft."
_KEEP_TEAMS_S = 5
_CALL_FAILED = "I couldn’t use this data server. Please try again."


def log_hosted_refusal(server: str, method: str, reason: str) -> None:
    log.info("door.hosted_request_refused", server=server, method=method, reason=reason)


def _refuse(
    status: int,
    reason: str,
    server: str,
    *,
    response: Response | None = None,
    hosted: bool = False,
) -> Response:
    if hosted:
        log_hosted_refusal(server, "tools/call", reason)
    else:
        log.warning("mcp_identity.relay_refused", status=status, reason=reason, server=server)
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
    detail: str | None = None,
    hosted: bool = False,
) -> Response:
    match reason:
        case "cancelled" | "expired" | "unavailable":
            message = (
                "This run was stopped before reading company data."
                if reason == "cancelled"
                else _CALL_FAILED
            )
        case "invocation":
            message = REFUSE_ROOM_MENTION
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
        return _refuse(403, reason, server, hosted=hosted)
    return _refuse(
        200,
        reason,
        server,
        response=receiver_tool_error(admitted.body["id"], detail or message),
        hosted=hosted,
    )


def _note_place(dispatch: ReadDecision | PrivateReadDecision) -> None:
    call, place = open_call(), dispatch.document.place
    if call is not None and isinstance(place, Placed):
        call.place = "private" if place.kind == "private" else "room"
    if call is not None and isinstance(dispatch, PrivateReadDecision) and dispatch.edit is not None:
        call.sitting_id = dispatch.edit.grant_id


def _expiry_reason(
    now: float, request_deadline: float, authority_deadline: float | None = None
) -> Literal["request_expired", "expired"] | None:
    if not now < request_deadline:
        return "request_expired"
    if authority_deadline is not None and not now < authority_deadline:
        return "expired"
    return None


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
    """A list or call admitted by the connector relay for a verified session credential."""

    credential: SessionCredential | HostedCredential
    registration: DoorRegistration
    declaration: DoorServer
    body: dict[str, JsonValue]
    raw_body: bytes | None = field(default=None, repr=False)
    saved_agent: BetaManagedAgentsAgent | None = field(default=None, repr=False, kw_only=True)
    ready_by: float | None = field(default=None, kw_only=True)

    def admitted(self) -> DoorRequest:
        return DoorRequest(normalize_door_body(self.body), PROTOCOL_VERSION)


def at_its_level(
    handler: Callable[[SessionRequest], Awaitable[Response]],
    *,
    settings: Settings,
    sessions: Sessions,
    agent_id: Callable[[SessionCredential | HostedCredential], Awaitable[str]],
    refused: Callable[[Person, str, str], Awaitable[str | None]],
) -> Callable[[SessionRequest], Awaitable[Response]]:
    """`handler`, also for a session that still has the server attached
    (`door_registration`): connections must be on for its agent (`agent_id`), and
    its calls need the same share, Space and level as one through the connection (`refused`)."""

    async def why_not(
        credential: SessionCredential | HostedCredential, server: str, tool: str | None
    ) -> str | None:
        place = FeaturePlace(credential.tenant_id, "discord", agent_id=await agent_id(credential))
        found = await resolve_features(sessions, settings, place, keys=CONNECTION_KEYS)
        if not connections_open(found.features):
            return OFF
        if tool is None:
            return None
        async with sessions() as db:
            person = await person_of(db, credential.tenant_id, credential.account_id)
        return REFUSE_NO_ELIGIBLE_SPACE if person is None else await refused(person, server, tool)

    async def checked(request: SessionRequest) -> Response:
        listing = request.body["method"] == "tools/list"
        called = None if listing else _called(request.body)
        tool = called if isinstance(called, str) else None
        if (listing or tool is not None) and not request.credential.connection:
            try:
                why = await why_not(request.credential, request.declaration.name, tool)
            except Exception as error:
                log.warning("door.level_check_failed", error_type=type(error).__name__)
                why = UNCHECKED
            if why is not None and listing:
                return JSONResponse(
                    {"jsonrpc": "2.0", "id": request.body["id"], "result": {"tools": []}}
                )
            if why is not None:
                note("refused", "tool")
                return receiver_tool_error(request.body["id"], why)
        return await handler(request)

    return checked


def build_door_handler(
    *,
    settings: Settings,
    discord: DiscordAdmission,
    signer: IdentitySigner,
    client: AsyncAnthropic,
    sessions: Sessions,
    monotonic: Callable[[], float] = lambda: asyncio.get_running_loop().time(),
    utc_now: Callable[[], datetime] = lambda: datetime.now(UTC),
) -> Callable[[SessionRequest], Awaitable[Response]]:
    async def keep_teams(
        asked: tuple[Conversation, datetime],
        question: object,
        answer: dict[str, JsonValue] | None,
    ) -> None:
        """Keep the teams for a later approval, with a bounded wait before returning the read."""
        where, asked_at = asked
        assert where.id is not None and where.agent_id is not None, "a session has both"
        result = None if answer is None else answer.get("result")
        if not isinstance(result, dict) or result.get("isError") is True:
            return
        found = read_teams(result.get("structuredContent"), tool=question)
        if found is None:
            log.warning("door.teams_unreadable", server=where.server)
            return
        key = teams_key(
            tenant_id=where.tenant_id,
            account_id=where.account_id,
            conversation=where.id,
            agent_id=where.agent_id,
            server=where.server,
            tool=found.tool,
        )
        try:
            async with asyncio.timeout(_KEEP_TEAMS_S), sessions.begin() as db:
                await door_offers.save(db, key, facts=teams_facts(found), asked_at=asked_at)
        except Exception as error:
            log.warning("door.teams_unsaved", server=where.server, error_type=type(error).__name__)

    async def forget_teams(credential: SessionCredential, server: str, tool: str) -> None:
        """The server refused this change: its team may no longer be connected. Ask again."""
        try:
            async with asyncio.timeout(_KEEP_TEAMS_S), sessions.begin() as db:
                conversation = await thread_id_for_chat_grant(
                    db,
                    tenant_id=credential.tenant_id,
                    account_id=credential.account_id,
                    grant=credential.grant,
                )
                if conversation is not None:
                    await door_offers.forget(
                        db,
                        teams_key(
                            tenant_id=credential.tenant_id,
                            account_id=credential.account_id,
                            conversation=conversation,
                            agent_id=credential.agent_id,
                            server=server,
                            tool=tool,
                        ),
                    )
        except Exception as error:
            log.warning("door.teams_unsaved", server=server, error_type=type(error).__name__)

    async def list_for_session(request: SessionRequest, deadline: float) -> Response:
        """Answer a session's tool list by its place, and with no tools on any failure.

        The mount's discovery answers errors, and it is only ever installed where it may be
        used. This address must not lose a session its connection over a place or a fault.
        """
        credential, declaration = request.credential, request.declaration
        hosted = isinstance(credential, HostedCredential)
        tools: list[JsonValue] = []
        refusal = None
        try:
            async with asyncio.timeout_at(deadline):
                if isinstance(credential, HostedCredential):
                    assert request.saved_agent is not None
                    reads, refusal = await listed_hosted_reads(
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
                        settings=settings,
                        declaration=declaration,
                        credential=credential,
                        registration=request.registration,
                        policy=settings.tool_safety,
                        clock=utc_now,
                    )
                if reads:
                    assert declaration.workspaces is not None
                    (workspace,) = declaration.workspaces
                    now = utc_now()
                    lifetime = (credential.expires_at - now).total_seconds()
                    if lifetime <= 0:
                        refusal = "credential_expired"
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
                        refusal = "receiver_catalogue_unavailable"
                        raise ValueError("no catalogue")
                    listed = cast("dict[str, list[dict[str, JsonValue]]]", answer["result"])
                    tools = [tool for tool in listed["tools"] if tool["name"] in reads]
        except Exception as error:
            if hosted and isinstance(error, ReadRefused | ExecutionRefused):
                log_hosted_refusal(declaration.name, "tools/list", error.reason)
            elif hosted and refusal == "credential_expired":
                log_hosted_refusal(declaration.name, "tools/list", refusal)
            else:
                reason = (
                    "listing_timeout"
                    if isinstance(error, TimeoutError)
                    else (refusal or "listing_unavailable")
                )
                log.warning(
                    "door.list_unavailable",
                    server=declaration.name,
                    error_type=type(error).__name__,
                    **({"reason": reason} if hosted else {}),
                )
        else:
            if hosted and not tools:
                log_hosted_refusal(declaration.name, "tools/list", refusal or "no_matching_tools")
        return JSONResponse(
            {"jsonrpc": "2.0", "id": request.body["id"], "result": {"tools": tools}}
        )

    async def settle_edit(
        dispatch: PrivateReadDecision, reply: BufferedDoorReply | None, sent: bool
    ) -> None:
        ended, operation = edit_outcome(reply, sent=sent), dispatch.document.operation
        assert dispatch.edit is not None
        async with sessions.begin() as db:
            await settle(db, dispatch.edit, ended)
            if (
                sent
                and ended == "failed"
                and dispatch.asked is not None
                and isinstance(operation, FileGrantWrite)
            ):
                # The file may be view-only or in the bin now, so what was said of it is stale.
                await forget_offer(db, dispatch.asked[0], operation.file)

    async def keep_offer(asked: tuple[Conversation, datetime], facts: FileFacts) -> None:
        try:
            async with sessions.begin() as db:
                await save_offer(db, asked[0], facts, asked[1])
        except Exception as error:
            # The read still answers; the next edit asks for it again.
            log.warning("door.offer_unsaved", error_type=type(error).__name__)

    async def handle_door_request(request: SessionRequest) -> Response:
        request_deadline = monotonic() + 70.0
        if request.body["method"] == "tools/list":
            return await list_for_session(
                request, min(request_deadline, request.ready_by or request_deadline)
            )
        timeout = asyncio.timeout_at(request_deadline)
        registration, declaration = request.registration, request.declaration
        server = declaration.name
        hosted = isinstance(request.credential, HostedCredential)
        draft_exchange_started = receiver_refused = False

        def mark_refused() -> None:
            nonlocal receiver_refused
            receiver_refused = True

        def mark_write_exchange() -> None:
            nonlocal draft_exchange_started
            draft_exchange_started = True
            note("unknown", "answer_lost")  # Until an answer says more.

        def note_end(outcome: Literal["refused", "failed"], reason: str) -> None:
            # Once a change has left, no failure can say that it did not happen.
            if draft_exchange_started:
                note("unknown", "answer_lost")
            else:
                note(outcome, reason)

        def refuse(status: int, reason: str) -> Response:
            theirs = reason in ("malformed_request", "request_too_large")
            note_end("refused" if theirs else "failed", reason)
            if request.body["method"] == "tools/call":
                return _refuse(
                    200,
                    reason,
                    server,
                    response=receiver_tool_error(
                        request.body["id"],
                        _CALL_FAILED
                        if not draft_exchange_started
                        else _WRITE_UNCERTAIN
                        if isinstance(request.credential, SessionCredential)
                        and request.credential.unattended
                        else _EDIT_UNCERTAIN
                        if _called(request.body) != PRIVATE_DRAFT
                        else _DRAFT_UNCERTAIN,
                    ),
                    hosted=hosted,
                )
            return _refuse(status, reason, server, hosted=hosted)

        def refuse_read(
            reason: ReadRefusalReason, admitted: DoorRequest, *, detail: str | None = None
        ) -> Response:
            note_end("failed" if reason == "unavailable" else "refused", reason)
            return _read_refusal(reason, admitted, server, detail=detail, hosted=hosted)

        try:
            async with timeout:
                if (
                    isinstance(request.credential, SessionCredential)
                    and request.body["method"] == "tools/call"
                ):
                    params = request.body.get("params")
                    tool = params.get("name") if isinstance(params, dict) else None
                    # A Gmail draft needs no card: the read path decides it for a private chat.
                    # Nobody can answer a card in an unattended run, so it decides those too.
                    if (
                        isinstance(tool, str)
                        and tool != PRIVATE_DRAFT
                        and not request.credential.unattended
                        and needs_exact_card(dict(declaration.door.tools).get(tool))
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
                            on_refusal=mark_refused,
                        )
                        if (
                            receiver_refused
                            and request.credential.session_kind == "private"
                            and asks_for_team(declaration, tool)
                        ):
                            await forget_teams(request.credential, server, tool)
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
                token = request.credential
                try:
                    admitted = request.admitted()
                except (ValueError, RecursionError):
                    admitted = BufferedDoorReply(400)
                if isinstance(admitted, BufferedDoorReply):
                    reason = {400: "malformed_request", 413: "request_too_large"}.get(
                        admitted.status, "receiver_not_ready"
                    )
                    return refuse(admitted.status, reason)

                assert declaration.workspaces is not None
                (workspace,) = declaration.workspaces
                call = _call_inputs(admitted)
                if call is None or not call[0] or call[0] != call[0].strip():
                    return refuse(400, "malformed_request")
                tool_name, arguments = call
                if expiry := _expiry_reason(monotonic(), request_deadline):
                    return refuse(503, expiry)
                try:
                    if isinstance(token, HostedCredential):
                        assert request.saved_agent is not None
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
                            utc_now=utc_now,
                            saved_agent=request.saved_agent,
                        )
                except ReadRefused as refusal:
                    return refuse_read(
                        refusal.reason,
                        admitted,
                        detail=(
                            REFUSE_DISCORD_ACCESS_UNAVAILABLE
                            if isinstance(token, HostedCredential)
                            and refusal.reason == "unavailable"
                            else _DRAFT_STOPPED
                            if tool_name == PRIVATE_DRAFT and refusal.reason == "cancelled"
                            else refusal.message
                        ),
                    )
                edits = isinstance(dispatch, PrivateReadDecision) and dispatch.edit is not None
                change = dispatch.change if isinstance(dispatch, PrivateReadDecision) else None
                change_saved = False
                buffered = None
                correlated = False
                try:
                    document = dispatch.document
                    _note_place(dispatch)
                    if not _matches_dispatch(admitted, dispatch):
                        return refuse_read("access", admitted)
                    authority_deadline = dispatch.deadline
                    sign_by = min(request_deadline, authority_deadline)
                    if expiry := _expiry_reason(monotonic(), request_deadline, authority_deadline):
                        return refuse(503, expiry)
                    signed_arguments = signing_at = None
                    if isinstance(dispatch, PrivateReadDecision):
                        signed_arguments = dispatch.signed_arguments
                        signing_at = dispatch.signing_at
                    if change is not None:
                        # Saved first: an attempt that starts later must know of it.
                        try:
                            async with read_decision_io():
                                stopped = await send_change(sessions, change, now=utc_now())
                        except ReadRefused as refusal:
                            return refuse_read(refusal.reason, admitted)
                        if stopped is not None:
                            detail = (
                                REFUSE_STEP_REPEAT
                                if stopped == "repeat"
                                else REFUSE_UNVERIFIED_STEP_PLACE
                            )
                            return refuse_read("changed", admitted, detail=detail)
                        change_saved = True
                    with server_time():
                        buffered = await buffer_door_reply(
                            admitted,
                            declaration,
                            signer,
                            workspace,
                            signing_at if signing_at is not None else utc_now(),
                            document,
                            sign_by=sign_by,
                            signed_arguments=signed_arguments,
                            on_write_exchange=mark_write_exchange,
                        )
                    correlated = _correlates(buffered, dispatch)
                finally:
                    # Whatever ended this, a recorded edit is settled: "failed" if none was sent.
                    if isinstance(dispatch, PrivateReadDecision) and dispatch.edit is not None:
                        try:
                            await asyncio.shield(
                                settle_edit(
                                    dispatch,
                                    buffered if correlated else None,
                                    draft_exchange_started,
                                )
                            )
                        except Exception as error:
                            # The server's answer still counts. The sweep settles what is left
                            # open as uncertain.
                            log.warning("door.edit_not_settled", error_type=type(error).__name__)
                    answered = buffered if correlated else None
                    if (
                        change is not None
                        and change_saved
                        and edit_outcome(answered, sent=draft_exchange_started, marked=True)
                        == "failed"
                    ):
                        try:
                            await asyncio.shield(fail_change(sessions, change, now=utc_now()))
                        except Exception as error:
                            # It stays saved as sent, so nothing sends it again.
                            log.warning("door.change_not_settled", error_type=type(error).__name__)
                assert buffered is not None
                facts = file_facts(buffered)
                never_ran = edits and edit_never_ran(buffered)
                unsure = (edits or change is not None) and edit_outcome(
                    buffered, sent=True, marked=change is not None
                ) == "uncertain"
                try:
                    if buffered.status not in (200, 202, 204):
                        if buffered.status == 403:
                            return refuse_read("access", admitted)
                        if buffered.status == 503:
                            expiry = _expiry_reason(
                                monotonic(), request_deadline, authority_deadline
                            )
                            return refuse(503, expiry or "receiver_not_ready")
                        reason = {400: "malformed_request", 413: "request_too_large"}.get(
                            buffered.status, "exchange_failed"
                        )
                        return refuse(buffered.status, reason)

                    if not correlated:
                        return refuse(502, "invalid_response")
                    call_id_digest = buffered.call_id_digest

                    if expiry := _expiry_reason(monotonic(), request_deadline):
                        return refuse(503, expiry)
                    try:
                        answer = public_door_answer(admitted, buffered)
                    except (ValueError, RecursionError):
                        return refuse(502, "invalid_response")
                    kept = answer if tool_name == CONNECTED_TEAMS else None
                    said_error = answer is not None and is_error(answer)
                    try:
                        if answer is not None and "error" in answer:
                            message = rpc_refusal_message(answer["error"])
                            # Only a request refused before it ran is a definite answer. After
                            # any other error the draft may exist.
                            if not draft_exchange_started or message is None:
                                return refuse(502, "exchange_failed")
                            response = receiver_tool_error(admitted.body["id"], message)
                        elif answer is None:
                            response = Response(status_code=buffered.status)
                        elif never_ran:
                            response = receiver_tool_error(admitted.body["id"], EDITS_UNAVAILABLE)
                        else:
                            if change is not None and unsure:
                                said = cast("dict[str, list[JsonValue]]", answer["result"])
                                said["content"].append({"type": "text", "text": _WRITE_UNCERTAIN})
                            response = JSONResponse(answer, status_code=buffered.status)
                    except (TypeError, ValueError, RecursionError):
                        return refuse(502, "invalid_response")
                    finally:
                        del answer
                finally:
                    del buffered

                if expiry := _expiry_reason(monotonic(), request_deadline):
                    return refuse(503, expiry)
                if dispatch.confirm_release is not None:
                    try:
                        authority_deadline = await confirm_private_read_release(
                            dispatch.confirm_release,
                            # The reply may take longer than the signing window. A room read
                            # checks its access anew from here; a private one keeps its window.
                            ready_by=min(request_deadline, monotonic() + FACTS_WAIT_S),
                        )
                    except ReadRefused as refusal:
                        return refuse_read(
                            refusal.reason,
                            admitted,
                            detail=(
                                _WRITE_UNCERTAIN
                                if change is not None
                                else "This run was stopped before I could return the answer."
                                if refusal.reason == "cancelled"
                                else refusal.message
                            ),
                        )
                    if expiry := _expiry_reason(monotonic(), request_deadline, authority_deadline):
                        return refuse(503, expiry)
                if isinstance(dispatch, PrivateReadDecision) and dispatch.asked is not None:
                    if tool_name == CONNECTED_TEAMS:
                        # The read has cleared its deadline and release checks. Cache it under
                        # keep_teams' own limit so a slow save cannot replace a completed read.
                        timeout.reschedule(None)
                        await keep_teams(dispatch.asked, arguments.get("tool"), kept)
                    elif facts is not None:
                        await keep_offer(dispatch.asked, facts)
                if never_ran:
                    note("failed", "edits_unavailable")
                elif unsure:
                    note("unknown", "answer_lost")
                else:
                    note("tool_error" if said_error else "answered")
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
