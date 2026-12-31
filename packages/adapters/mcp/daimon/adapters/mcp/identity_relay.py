"""Relay a session's requests to a signed-identity MCP server.

`<app root>/mcp-identity/<name>` accepts a session's own relay credential
(`daimon.core.mcp_vault.create_relay_vault`), signs who is calling
(`daimon.core.mcp_identity`) and forwards the streamable HTTP request to the
configured server with that token as its bearer. The response, an SSE stream
included, is passed back unchanged. A person's call to one of a server's `wake_tools`
also carries a callback watch link (`_wake_link`) the server posts to when the work ends.

Managed Agents connects to a new session's MCP servers and lists their tools as soon as the
session is created, then keeps that list. The turn's own rows are written only after that:
the session's `thread_sessions` row once the session exists, and the turn's hold on the
session's grant once it holds its lease. So a turn session's handshake and tool listing to a
signed server wait for them (`TurnWait`), and are never signed, or answered, as nobody's.
Any other request is relayed at once, so a late call never takes a later turn's claims.
"""

from __future__ import annotations

import asyncio
import json
import ssl
import uuid
from collections.abc import Awaitable, Callable, Iterable, Mapping
from dataclasses import dataclass, replace
from datetime import datetime, timedelta
from typing import cast

import httpx
import structlog
from anthropic import AsyncAnthropic
from daimon.adapters.mcp.auth.verifier import (
    FOREIGN_HOME_CLAIM,
    TOKEN_KIND_CLAIM,
    verify_unmarked,
)
from daimon.adapters.mcp.eval_mcp import answer_relayed
from daimon.adapters.mcp.tools.watches import callback_watch_terms
from daimon.core.access_policy import DM_SCOPE_PREFIX
from daimon.core.audience_gate import read_audience_mode
from daimon.core.caller import (
    Attributed,
    AuthenticatedSource,
    EvidenceReader,
    MissingStart,
    Pending,
    ReadFailed,
    Refused,
    Revoked,
    SessionTurn,
    Verified,
    WatchPoll,
    WorkflowStep,
    plain_claims,
    requester,
    session_turn,
    turn_of,
    verify,
)
from daimon.core.channel_audience import settled_audience
from daimon.core.config import (
    DoorServer,
    McpIdentitySettings,
    SignedIdentityServer,
    load_watches_settings,
)
from daimon.core.continuity.continuation import ContinuationRequest
from daimon.core.defaults.builtin_agent import find_agent_or_builtin
from daimon.core.defaults.metadata import MA_METADATA_KEY_MANAGED
from daimon.core.evals.eval_tenant import is_eval_tenant
from daimon.core.evals.world.dispatch import FakeWorld
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.mcp_hold import HOLD_CLAIM, parse_hold_claim
from daimon.core.mcp_identity import (
    DM_ROUTINE_DESTINATION,
    RELAY_CLAIM,
    RELAY_PATH,
    IdentitySigner,
    RelayBinding,
    RequesterBodyError,
    ReservedAudience,
    called_tool,
    parse_relay_claim,
    read_request_body,
    relay_url,
    routine_conversation,
    stamp_parsed,
)
from daimon.core.mcp_tool_call import PROTOCOL_VERSION
from daimon.core.ops_catalog import OpsCode
from daimon.core.ops_events import OpsEvent, report_ops_event
from daimon.core.outside_place import identity_server_closure
from daimon.core.place_decision import Operation
from daimon.core.signed_server_access import list_refusal
from daimon.core.stores import watches
from daimon.core.stores.domain import (
    ChatPlatform,
    TurnOriginRow,
)
from daimon.core.stores.routines import get_routine
from daimon.core.stores.session_settle_state import find_agent_chat_session
from daimon.core.stores.thread_sessions import get_thread_session_by_id
from daimon.core.stores.turn_origins import get_session_origin
from daimon.core.turn_origin import origin_place
from daimon.core.workflows.place import bound_step
from fastmcp.server.auth.auth import TokenVerifier
from pydantic import JsonValue, SecretStr
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from starlette.background import BackgroundTask
from starlette.requests import Request
from starlette.responses import JSONResponse, Response, StreamingResponse

log = structlog.get_logger(__name__)

RELAY_ROUTE = RELAY_PATH + "/{name}"
RELAY_METHODS = ["GET", "POST", "DELETE"]
REFUSED_TEXT = "This connector tool can't run here."
#: A JSON-RPC request body; anything larger is refused before it is read in full.
MAX_BODY_BYTES = 4 * 1024 * 1024
#: Gap allowed between bytes of a POST answer, a tool call's SSE stream included.
POST_READ_TIMEOUT = 300.0
#: Open connections per server, so one slow server cannot hold every socket.
MAX_CONNECTIONS = 100
#: Wait for a free connection; past it the caller is told to retry (503).
POOL_TIMEOUT = 5.0
_REQUEST_HEADERS = (
    "accept",
    "content-type",
    "last-event-id",
    "mcp-protocol-version",
    "mcp-session-id",
)
_RESPONSE_HEADERS = ("content-type", "mcp-session-id", "mcp-protocol-version", "cache-control")
#: A wake link's watch lasts this long after the latest call that asked for one, never
#: longer than `callback_watch_lifetime` allows: one live per conversation and server,
#: so the owner's watch limit is never filled by old jobs.
WAKE_LIFETIME = timedelta(days=1)


@dataclass(frozen=True)
class TurnWait:
    """How long a turn session's handshake or tool listing waits for its turn to be written,
    and how often it looks. A turn binds a second or two after its session is created; the
    provider keeps a tools/list request open far longer than `timeout_s`. One deadline bounds
    every look, a stalled database read included; past it the request is refused with a
    retryable 503, never answered with a list made for nobody."""

    timeout_s: float = 10.0
    poll_initial_s: float = 0.05
    poll_max_s: float = 0.5


TURN_WAIT = TurnWait()
#: The JSON-RPC methods of an MCP handshake and tool listing.
_LISTING_METHODS = frozenset({"initialize", "notifications/initialized", "tools/list"})


async def _wake_link(
    sessionmaker: async_sessionmaker[AsyncSession],
    origin: TurnOriginRow,
    *,
    tenant_id: uuid.UUID,
    account_id: uuid.UUID,
    person: str,
    server: str,
    now: datetime,
) -> str | None:
    """A fresh link to the conversation's wake watch for `server` (`watches.wake_link`);
    None when watches or callbacks are off here, or the watch cannot be made (a helper's
    turn, a Slack DM, the owner's limit). It skips the approval card, as
    `test_a_wake_link_is_made_without_the_approval_card` records. The link is a secret:
    it goes only into the forwarded call, never into a log."""
    settings = load_watches_settings()
    if not settings.enabled or settings.callback_base_url is None:
        return None
    binding = ContinuationRequest(
        tenant_id=tenant_id,
        platform=cast(ChatPlatform, origin.platform),
        parent_channel_id=origin.parent_channel_id,
        thread_id=origin.thread_id,
        requester_account_id=account_id,
        requester_external_user_id=person,
        target_ma_agent_id=origin.responder_ma_agent_id,
        target_name=origin.responder_name,
        requested_work=None,
        reason="watch_fired",
        idempotency_key=uuid.uuid4(),
    )
    try:
        allowed = await callback_watch_terms(sessionmaker, None, origin)
        async with sessionmaker.begin() as db:
            watch_id, token = await watches.wake_link(
                db,
                binding,
                server=server,
                lifetime=WAKE_LIFETIME if allowed is None else min(allowed, WAKE_LIFETIME),
                now=now,
            )
    except Exception as err:  # boundary: the call still runs, only without a wake
        log.info("mcp_identity.wake_link_unavailable", server=server, error_type=type(err).__name__)
        return None
    return f"{settings.callback_base_url}/callbacks/watches/{watch_id}/{token}"


def build_relay_clients(servers: Iterable[SignedIdentityServer]) -> dict[str, httpx.AsyncClient]:
    """One bounded client per server; the caller closes them on shutdown."""
    clients: dict[str, httpx.AsyncClient] = {}
    for server in servers:
        verify: bool | ssl.SSLContext = True
        if server.ca_certificate is not None:
            context = ssl.create_default_context()
            try:
                context.load_verify_locations(cadata=server.ca_certificate)
            except (ssl.SSLError, ValueError) as err:
                raise ValueError("relay CA certificate is invalid") from err
            verify = context
        clients[server.name] = httpx.AsyncClient(
            verify=verify,
            timeout=httpx.Timeout(30.0, read=POST_READ_TIMEOUT, pool=POOL_TIMEOUT),
            limits=httpx.Limits(
                max_connections=MAX_CONNECTIONS, max_keepalive_connections=MAX_CONNECTIONS // 2
            ),
        )
    return clients


async def read_capped_body(request: Request, *, limit: int = MAX_BODY_BYTES) -> bytes | None:
    """The request body, or None once it passes the byte limit."""
    declared = request.headers.get("content-length")
    if declared is not None and declared.isdigit() and int(declared) > limit:
        return None
    body = bytearray()
    async for chunk in request.stream():
        if len(body) + len(chunk) > limit:
            return None
        body.extend(chunk)
    return bytes(body)


async def _await_turn(
    lookup: Callable[[], Awaitable[SessionTurn]], wait: TurnWait
) -> tuple[SessionTurn, float | None]:
    return await _await_lookup(
        lookup, wait, pending=lambda turn: turn.pending, unavailable=SessionTurn(pending=True)
    )


async def _await_lookup[T](
    lookup: Callable[[], Awaitable[T]],
    wait: TurnWait,
    *,
    pending: Callable[[T], bool],
    unavailable: T,
) -> tuple[T, float | None]:
    """The turn `lookup` finds, looking again with a growing pause while it is pending, and
    the seconds it waited (None when found at once). One deadline bounds every look and pause;
    past it the answer is pending. Holds no connection while it sleeps."""
    loop = asyncio.get_running_loop()
    start = loop.time()
    delay = wait.poll_initial_s
    try:
        async with asyncio.timeout(wait.timeout_s):
            found = await lookup()
            if not pending(found):
                return found, None
            while pending(found):
                await asyncio.sleep(delay)
                delay = min(delay * 2, wait.poll_max_s)
                found = await lookup()
    except TimeoutError:
        found = unavailable
    return found, loop.time() - start


def _is_listing(message: object) -> bool:
    """Whether one JSON-RPC message is part of a handshake or tool listing. A method that
    is not a string is not."""
    if not isinstance(message, dict):
        return False
    method = cast("dict[str, object]", message).get("method")
    return isinstance(method, str) and method in _LISTING_METHODS


def _lists_tools(parsed: object) -> bool:
    """Whether a parsed body is only a handshake or tool listing: one message, or a batch of
    them, each `_is_listing`. An unreadable body (None) is not."""
    messages = cast("list[object]", parsed) if isinstance(parsed, list) else [parsed]
    return all(_is_listing(message) for message in messages)


def _requests_tool_list(parsed: object) -> bool:
    messages = cast("list[object]", parsed) if isinstance(parsed, list) else [parsed]
    return any(
        isinstance(item, dict) and cast("dict[str, object]", item).get("method") == "tools/list"
        for item in messages
    )


#: A logged method name is clipped to this, and a batch names at most `_LOGGED_METHODS`.
_METHOD_CHARS = 48
_LOGGED_METHODS = 4


def _methods(parsed: object) -> str | None:
    """The JSON-RPC method a parsed body names, for a log line: a batch's distinct ones in
    order, joined by commas, the first few and a count of the rest. Never its params. None
    for a body that names none (unreadable, a response, a request with no body)."""
    messages = cast("list[object]", parsed) if isinstance(parsed, list) else [parsed]
    names: dict[str, None] = {}
    for message in messages:
        if isinstance(message, dict):
            method = cast("dict[str, object]", message).get("method")
            if isinstance(method, str):
                names[method[:_METHOD_CHARS]] = None
    shown = list(names)[:_LOGGED_METHODS]
    if len(names) > len(shown):
        shown.append(f"+{len(names) - len(shown)}")
    return ",".join(shown) or None


def _is_poll_message(message: object, tool: str) -> bool:
    """Whether a relayed body is part of a watch poll: the handshake, a tool listing or
    one call of the watch's own tool. A watch's credential is for nothing else."""
    if not isinstance(message, dict):
        return False
    fields = cast("dict[str, object]", message)
    if _is_listing(fields):
        return True
    method, params = fields.get("method"), fields.get("params")
    return (
        method == "tools/call"
        and isinstance(params, dict)
        and cast("dict[str, object]", params).get("name") == tool
    )


async def _is_seeded(
    anthropic: AsyncAnthropic | None,
    sessionmaker: async_sessionmaker[AsyncSession],
    binding: RelayBinding,
    *,
    tenant_id: uuid.UUID,
    agent_id: uuid.UUID,
) -> bool:
    """Whether the calling agent is the one Daimon seeded, so that a list naming it by its
    other built-in name still counts (`signed_server_access.list_refusal`); a workspace's
    own agent of either name never passes this way."""
    try:
        agent = await find_agent_or_builtin(
            anthropic,
            tenant_id=tenant_id,
            name=binding.agent_name,
            records=sessionmaker,
            surface="identity_relay",
        )
    except Exception as exc:  # boundary: an unverified agent is refused
        log.warning("mcp_identity.relay_builtin_lookup_failed", error_type=type(exc).__name__)
        return False
    return (
        agent is not None
        and agent.metadata.get(MA_METADATA_KEY_MANAGED) == "true"
        and derive_agent_uuid(tenant_id=tenant_id, ma_agent_id=agent.id) == agent_id
    )


async def _held_in_audience_mode_on(
    sessionmaker: async_sessionmaker[AsyncSession],
    raw_hold: object,
    *,
    tenant_id: uuid.UUID,
    platform: str,
) -> bool:
    """Whether a held token is one of a room outsiders may read, or nobody can vouch for, in
    mode `on`. Such a session mounts no signed-identity server there, so the token is a
    leftover. A relay-only hold of an internal room (`relay=True`) keeps working: the room's
    facts are read again here. An unreadable hold, mode or fact counts as yes: fail closed."""
    try:
        hold = parse_hold_claim(raw_hold)
        async with sessionmaker() as session:
            mode = await read_audience_mode(
                sessionmaker,
                tenant_id=tenant_id,
                platform=hold.platform,
                channel_id=hold.channel_id,
                session=session,
            )
            if mode != "on":
                return False
            # Reads only in this session: the wait for a republish may commit it.
            audience = await settled_audience(
                session,
                tenant_id=tenant_id,
                platform=hold.platform,
                channel_id=hold.channel_id,
                wait=True,
            )
    except Exception:
        log.warning("mcp_identity.relay_hold_unreadable", exc_info=True)
        return True
    # A turn held as an outsider's in a team room mounts no such server either.
    return audience.contained or (hold.client and audience.team_by_mark)


async def _credential_room(
    session: AsyncSession, source: AuthenticatedSource, who: Attributed, *, now: datetime
) -> str | None | Pending:
    """Return the parent room, None if unplaced, or an empty ID if it cannot be resolved."""
    binding = source.binding
    if isinstance(who.origin, WatchPoll):
        watch = who.origin.watch
        return None if watch.delivery == "dm" else watch.parent_channel_id or ""
    if binding.routine_id is not None:
        destination = binding.destination
        if destination == DM_ROUTINE_DESTINATION:
            return None
        kind, _, address = (destination or "").partition(":")
        channel, _, parent = address.partition(":")
        if kind == "channel":
            return channel
        if kind == "thread":
            return parent
        routine = await get_routine(session, binding.routine_id, tenant_id=source.tenant_id)
        return None if routine is not None and routine.destination_kind in (None, "dm") else ""
    if binding.workflow_run_id is not None:
        step = (
            who.origin.step
            if isinstance(who.origin, WorkflowStep)
            else await bound_step(
                session,
                tenant_id=source.tenant_id,
                run_id=binding.workflow_run_id,
                execution_id=binding.execution,
                agent_name=binding.agent_name,
            )
        )
        if step is None or step.subject.created_by_user_id != binding.owner:
            return ""
        if step.subject.destination_kind in (None, "dm"):
            return None
        conversation = routine_conversation(step.subject)
        return (
            (conversation.get("parent_channel_id") or conversation.get("channel_id") or "")
            if conversation is not None
            else ""
        )
    # A provider's turn has no session row: its own record, found here, says where it is.
    origin = turn_of(who)
    if origin is not None:
        return origin.parent_channel_id if origin_place(origin) == "channel" else None
    if binding.session_key is None:
        return source.held_channel()
    row = await get_thread_session_by_id(session, id=binding.session_key)
    if row is not None:
        if (row.tenant_id, row.account_id, row.platform) != (
            source.tenant_id,
            source.account_id,
            source.platform,
        ):
            return ""
        if row.thread_id.startswith(DM_SCOPE_PREFIX):
            return None
        return row.origin_channel_id or row.channel_id or row.thread_id
    if binding.grant is not None:
        origin = await get_session_origin(
            session,
            tenant_id=source.tenant_id,
            account_id=source.account_id,
            platform=source.platform,
            chat_session_id=binding.grant,
            now=now,
        )
    if origin is None:
        return Pending("turn")
    if (
        derive_agent_uuid(tenant_id=source.tenant_id, ma_agent_id=origin.responder_ma_agent_id)
        != source.agent_id
    ):
        return ""
    return origin.parent_channel_id if origin_place(origin) == "channel" else None


def _might_have_room(source: AuthenticatedSource, who: Attributed) -> bool:
    binding = source.binding
    if (
        binding.agent_chat is not None
        or binding.chat_grant is not None
        or binding.dm_channel is not None
        or binding.destination == DM_ROUTINE_DESTINATION
    ):
        return False
    if isinstance(who.origin, WatchPoll):
        return who.origin.watch.delivery != "dm"
    if isinstance(who.origin, WorkflowStep):
        return who.origin.step.subject.destination_kind not in (None, "dm")
    if binding.routine_id is not None or binding.workflow_run_id is not None:
        return True
    if (origin := turn_of(who)) is not None:
        return origin_place(origin) == "channel"
    return binding.session_key is not None or source.held_channel() is not None


_HANDSHAKE_METHODS = ("initialize", "notifications/initialized", "ping")


def _is_handshake(message: object) -> bool:
    return isinstance(message, dict) and cast("dict[str, object]", message).get("method") in (
        _HANDSHAKE_METHODS
    )


def _closed_reply(method: str, parsed: object, server: str) -> Response | None:
    """Keep handshake traffic working without forwarding requests for tools."""
    if method != "POST":
        return Response(status_code=405)
    messages = cast("list[object]", parsed) if isinstance(parsed, list) else [parsed]
    fields = [cast("dict[str, JsonValue]", item) for item in messages if isinstance(item, dict)]
    if messages and all(_is_handshake(item) for item in messages):
        return None
    replies: list[dict[str, JsonValue]] = []
    for item in fields:
        if "id" not in item:
            continue
        reply: dict[str, JsonValue] = {"jsonrpc": "2.0", "id": item["id"]}
        match item.get("method"):
            case "initialize":
                reply["result"] = {
                    "protocolVersion": PROTOCOL_VERSION,
                    "capabilities": {"tools": {}},
                    "serverInfo": {"name": server, "version": "0"},
                }
            case "tools/list":
                reply["result"] = {"tools": []}
            case "tools/call":
                reply["result"] = {
                    "isError": True,
                    "content": [{"type": "text", "text": REFUSED_TEXT}],
                }
            case "ping":
                reply["result"] = {}
            case _:
                reply["error"] = {"code": -32601, "message": "Method not found"}
        replies.append(reply)
    if not replies:
        return Response(status_code=202)
    return JSONResponse(replies if isinstance(parsed, list) else replies[0])


def _refused(
    status: int,
    reason: str,
    *,
    server: SignedIdentityServer | None = None,
    tenant_id: uuid.UUID | None = None,
    sessions: async_sessionmaker[AsyncSession] | None = None,
    headers: Mapping[str, str] | None = None,
) -> Response:
    """A refusal that used to be silent, with a fixed reason. The tenant is named only once
    the credential resolved it, and no server name is logged for one the relay does not have.
    With `sessions`, a refusal of a resolved tenant is also recorded as an issue."""
    # Scanner noise (an unknown path, a missing bearer) is info; the rest is a warning.
    noise = reason in {"unknown_server", "no_bearer"} and tenant_id is None
    (log.info if noise else log.warning)(
        "mcp_identity.relay_refused",
        status=status,
        reason=reason,
        server=server.name if server is not None else None,
        tenant_id=str(tenant_id) if tenant_id is not None else None,
    )
    if sessions is not None:
        _report_relay(sessions, "bridge.relay_refused", server, tenant_id, str(status))
    return Response(status_code=status, headers=dict(headers) if headers else None)


def _report_relay(
    sessions: async_sessionmaker[AsyncSession],
    code: OpsCode,
    server: SignedIdentityServer | None,
    tenant_id: uuid.UUID | None,
    reason: str,
) -> None:
    subject = server.name if server is not None else None
    report_ops_event(
        sessions, OpsEvent(code, tenant_id, reason=reason, subject_key=subject), logged=False
    )


def _claimed_tenant(claims: Mapping[str, object]) -> uuid.UUID | None:
    try:
        return uuid.UUID(str(claims["tenant_id"]))
    except (KeyError, ValueError):
        return None


def _turn_not_bound(server: SignedIdentityServer, tenant_id: uuid.UUID) -> Response:
    return _refused(
        503, "turn_not_bound", server=server, tenant_id=tenant_id, headers={"retry-after": "5"}
    )


async def _bearer_tenant(auth: TokenVerifier, request: Request) -> uuid.UUID | None:
    """The tenant a valid bearer names, so a refusal before its server is known is reported."""
    header = request.headers.get("authorization", "")
    if not header.lower().startswith("bearer "):
        return None
    access = await verify_unmarked(auth, header[len("bearer ") :])
    return _claimed_tenant(access.claims) if access is not None else None


def _operation(
    origin: TurnOriginRow, server: SignedIdentityServer, public_url: str | None, parsed: object
) -> Operation:
    """What a relayed body asks of `server`, as its tool rules name it: the turn's agent,
    which mounts the relay as the server's name at its relay URL (`relay_url`), and the whole
    name of a called tool. Without a public URL no agent can mount the relay, so no rule
    names the URL this gives."""
    tool = called_tool(parsed)
    method = cast("dict[str, object]", parsed).get("method") if isinstance(parsed, dict) else None
    return Operation(
        origin.responder_ma_agent_id,
        server.name,
        relay_url(public_url or "", server.name),
        tool=tool,
        listing=method == "tools/list",
    )


def _tool_name(parsed: object) -> str | None:
    """The tool a parsed `tools/call` names, clipped and safe for a log line. A batch's
    distinct ones are joined like `_methods`; a comma inside a name is replaced."""
    messages = cast("list[object]", parsed) if isinstance(parsed, list) else [parsed]
    names: dict[str, None] = {}
    for message in messages:
        if (name := called_tool(message)) is not None:
            clean = (char if char.isprintable() and char != "," else "?" for char in name[:64])
            names["".join(clean)] = None
    shown = list(names)[:_LOGGED_METHODS]
    if len(names) > len(shown):
        shown.append(f"+{len(names) - len(shown)}")
    return ",".join(shown) or None


def _relay_reads(
    source: AuthenticatedSource,
    sessionmaker: async_sessionmaker[AsyncSession],
    clock: Callable[[], datetime],
    turn_wait: TurnWait,
    server: SignedIdentityServer,
    public_url: str | None,
    parsed: object,
) -> EvidenceReader:
    async def turn(now: datetime) -> SessionTurn:
        return await session_turn(
            sessionmaker,
            source.binding,
            tenant_id=source.tenant_id,
            account_id=source.account_id,
            agent_id=source.agent_id,
            platform=source.platform,
            now=now,
        )

    async def chat_session(grant: str) -> str | None:
        async with sessionmaker() as db:
            row = await find_agent_chat_session(db, grant=grant, account_id=source.account_id)
        return row.managed_session_id if row is not None else None

    def turn_awaited(waited: float) -> None:
        log.info(
            "mcp_identity.turn_awaited",
            server=server.name,
            tenant_id=str(source.tenant_id),
            waited_ms=round(waited * 1000),
        )

    return EvidenceReader(
        sessions=sessionmaker,
        clock=clock,
        turn=turn,
        chat_session=chat_session,
        wait=lambda lookup: _await_turn(lookup, turn_wait),
        turn_awaited=turn_awaited,
        operation=lambda origin: _operation(origin, server, public_url, parsed),
        poll_message=lambda tool: _is_poll_message(parsed, tool),
    )


def known_servers(identity: McpIdentitySettings) -> dict[str, SignedIdentityServer]:
    """Return which configured server each name selects."""
    return {server.name: server for server in (*identity.ordinary_servers, *identity.doors)}


@dataclass(frozen=True)
class SignedCaller:
    """Who asks a signed server, read from a credential one of the two relays verified."""

    source: AuthenticatedSource
    #: The credential's own hold claim, as signed.
    hold: object | None = None
    #: The turn a provider's credential was found to hold; None for a Claude session, whose
    #: turn is read through its binding. Such a caller must be proven, and named by the server.
    provider_turn: SessionTurn | None = None


@dataclass(frozen=True)
class SignedRequest:
    """One HTTP request for a signed server."""

    method: str
    headers: Mapping[str, str]
    read_body: Callable[[], Awaitable[bytes | None]]


@dataclass(frozen=True)
class NotSent:
    """The server got nothing: `reason` for a log line, `response` for the caller."""

    reason: str
    response: Response


@dataclass(frozen=True)
class Allowed:
    """A request `SignedServers.decide` let through, with the caller it proved. Only this can
    be signed (`SignedServers.send`)."""

    server: SignedIdentityServer
    caller: SignedCaller
    who: Attributed
    method: str
    headers: Mapping[str, str]
    body: bytes
    parsed: object


@dataclass(frozen=True)
class SignedServers:
    """The deployment's signed servers: the one place that decides who reaches one, and signs.

    Claude sessions come through `build_identity_relay_route`; a turn on another provider
    through `connector_relay`, inside Daimon. Both get the same `decide` and `send`.

    `tokens` signs for servers whose auth is signed; `bearers` holds the key of each server
    whose auth is bearer. A server with neither is refused (503). A turn session's handshake
    and tool listing to a signed server wait up to `turn_wait` for its turn.
    """

    servers: Mapping[str, SignedIdentityServer]
    sessionmaker: async_sessionmaker[AsyncSession]
    tokens: IdentitySigner | None
    clients: Mapping[str, httpx.AsyncClient]
    clock: Callable[[], datetime]
    bearers: Mapping[str, SecretStr] | None = None
    anthropic: AsyncAnthropic | None = None
    public_url: str | None = None
    turn_wait: TurnWait = TURN_WAIT

    def _bearer(self, server: SignedIdentityServer) -> SecretStr | None:
        return (self.bearers or {}).get(server.name)

    def _not_sent(
        self, status: int, reason: str, server: SignedIdentityServer, tenant_id: uuid.UUID
    ) -> NotSent:
        return NotSent(
            reason,
            _refused(
                status, reason, server=server, tenant_id=tenant_id, sessions=self.sessionmaker
            ),
        )

    async def decide(
        self, server: SignedIdentityServer, caller: SignedCaller, request: SignedRequest
    ) -> Allowed | NotSent:
        """Whether this request may reach `server`: the hold, the server's workspaces and
        agents, who asks (`caller.verify`) and the room rule. Sends nothing."""
        source, sessionmaker = caller.source, self.sessionmaker
        binding, tenant_id, platform = source.binding, source.tenant_id, source.platform
        on_provider = caller.provider_turn is not None
        if caller.hold is not None and (
            # No provider's held turn reaches a connector (`mcp_hold.held_connectors`).
            on_provider
            or await _held_in_audience_mode_on(
                sessionmaker, caller.hold, tenant_id=tenant_id, platform=platform
            )
        ):
            # A held session is in a room outsiders may read, or nobody can vouch for: in
            # `on` it mounts no signed-identity server, so this token is a leftover. Refused.
            return self._not_sent(403, "held_session", server, tenant_id)
        unlisted = await list_refusal(
            server,
            workspace=f"{platform}:{source.workspace}",
            agent_name=binding.agent_name,
            agent_id=source.agent_id,
            is_seeded=lambda: _is_seeded(
                self.anthropic,
                sessionmaker,
                binding,
                tenant_id=tenant_id,
                agent_id=source.agent_id,
            ),
            must_be_named=on_provider,
        )
        if unlisted is not None:
            return self._not_sent(403, unlisted, server, tenant_id)
        if (server.auth == "bearer" and self._bearer(server) is None) or (
            server.auth == "signed" and self.tokens is None
        ):
            log.error(
                "mcp_identity.relay_unconfigured", server=server.name, tenant_id=str(tenant_id)
            )
            _report_relay(
                sessionmaker, "bridge.relay_failed", server, tenant_id, "relay_unconfigured"
            )
            return NotSent("relay_unconfigured", Response(status_code=503))
        body = await request.read_body()
        if body is None:
            return self._not_sent(413, "body_too_large", server, tenant_id)
        # Parsed once, for the wait, the stamp and the log lines. None: unreadable, or no POST.
        parsed: object = None
        unreadable = False
        post = request.method == "POST"
        if post:
            try:
                parsed = read_request_body(body)
            except RequesterBodyError:
                unreadable = True
        reads = _relay_reads(
            source, sessionmaker, self.clock, self.turn_wait, server, self.public_url, parsed
        )
        if caller.provider_turn is not None:
            reads = replace(reads, turn=_the_turn(caller.provider_turn))
        who = await verify(
            source,
            reads,
            # A key server is told nothing of the caller, so `verify` proves none for it. On
            # a provider the caller must be proven whatever the server is told.
            server.model_copy(update={"auth": "signed"}) if on_provider else server,
            public_url=self.public_url,
            post=post,
            listing=post and _lists_tools(parsed),
            unreadable=unreadable,
            on_provider=on_provider,
        )
        if isinstance(who, Pending):
            return NotSent("turn_not_bound", _turn_not_bound(server, tenant_id))
        if isinstance(who, Refused):
            return self._not_sent(
                400 if who.reason == "bad_body" else 403, who.reason, server, tenant_id
            )
        if isinstance(who, (MissingStart, Revoked, ReadFailed)):
            raise AssertionError("execution checks unavailable")
        if on_provider and not isinstance(who, Verified):
            # A helper's turn, an outside sender's, a timer's, a routine edited since it
            # began: nobody Daimon can name asks, so nothing is signed for them.
            return self._not_sent(403, "caller_not_proven", server, tenant_id)
        closed = await self._closed(
            server, source, who, parsed, request.method, on_provider=on_provider
        )
        if closed is not None:
            return closed
        if request.method in ("GET", "DELETE"):
            body = b""
        return Allowed(server, caller, who, request.method, request.headers, body, parsed)

    async def _closed(
        self,
        server: SignedIdentityServer,
        source: AuthenticatedSource,
        who: Attributed,
        parsed: object,
        method: str,
        *,
        on_provider: bool,
    ) -> NotSent | None:
        """The room rule: a room outsiders may read, nobody can resolve, or a Space closes.

        A Claude session's own handshake passes, so that it keeps its other tools. For a
        provider's turn Daimon opens the server itself, so there a closed room stops that too.
        """
        sessionmaker, tenant_id, platform = self.sessionmaker, source.tenant_id, source.platform
        handshake = _is_handshake(parsed) and not on_provider
        if platform != "discord" or handshake or not _might_have_room(source, who):
            return None
        tool_list = method == "POST" and _requests_tool_list(parsed)
        async with sessionmaker() as session:
            room_pending = False

            async def lookup_room() -> str | None | Pending:
                room = await _credential_room(session, source, who, now=self.clock())
                if isinstance(room, Pending):
                    # The wait never sleeps while holding a database connection.
                    await session.commit()
                return room

            async def room_for_rule() -> str | None:
                nonlocal room_pending
                if server.auth == "bearer" and tool_list and source.binding.session_key is not None:
                    room, _ = await _await_lookup(
                        lookup_room,
                        self.turn_wait,
                        pending=lambda value: isinstance(value, Pending),
                        unavailable=Pending("turn"),
                    )
                else:
                    room = await lookup_room()
                room_pending = tool_list and isinstance(room, Pending)
                return "" if isinstance(room, Pending) else room

            close_reason = await identity_server_closure(
                session,
                tenant_id=tenant_id,
                platform=platform,
                room=room_for_rule,
            )
        if room_pending:
            return NotSent("turn_not_bound", _turn_not_bound(server, tenant_id))
        if close_reason and on_provider:
            return self._not_sent(403, close_reason, server, tenant_id)
        if close_reason and (reply := _closed_reply(method, parsed, server.name)) is not None:
            log.info(
                "mcp_identity.room_closed",
                server=server.name,
                tenant_id=str(tenant_id),
                tool=_tool_name(parsed),
                reason=close_reason,
            )
            return NotSent(close_reason, reply)
        return None

    async def send(self, allowed: Allowed) -> httpx.Response | NotSent:
        """Sign and forward what `decide` allowed; the caller reads and closes the answer."""
        server, who, source = allowed.server, allowed.who, allowed.caller.source
        sessionmaker, tenant_id, binding = self.sessionmaker, source.tenant_id, source.binding
        parsed, body, method = allowed.parsed, allowed.body, _methods(allowed.parsed)
        origin, now, held = turn_of(who), who.now, who.held
        headers = {
            name: value
            for name in _REQUEST_HEADERS
            if (value := allowed.headers.get(name)) is not None
        }
        if server.auth == "bearer":
            bearer = self._bearer(server)
            assert bearer is not None
            headers["authorization"] = f"Bearer {bearer.get_secret_value()}"
        else:
            assert self.tokens is not None
            try:
                signed = self.tokens.token(plain_claims(who, server), now=now)
            except ReservedAudience:
                return NotSent(
                    "receiver_not_ready", _refused(503, "receiver_not_ready", server=server)
                )
            headers["authorization"] = f"Bearer {signed}"
        if server.requester_meta and allowed.method == "POST":
            stamp = await requester(who, server, sessions=sessionmaker, tool=called_tool(parsed))
            wake_url: str | None = None
            if stamp.wake_origin is not None:
                assert stamp.person is not None
                wake_url = await _wake_link(
                    sessionmaker,
                    stamp.wake_origin,
                    tenant_id=tenant_id,
                    account_id=source.account_id,
                    person=stamp.person,
                    server=server.name,
                    now=now,
                )
            try:
                body = stamp_parsed(
                    parsed,
                    person=stamp.person,
                    conversation=stamp.conversation,
                    kind=stamp.kind,
                    wake_url=wake_url,
                )
            except RequesterBodyError:
                return self._not_sent(400, "bad_body", server, tenant_id)
        http = self.clients[server.name]
        upstream = http.build_request(
            allowed.method,
            server.url,
            headers=headers,
            content=body,
            # A GET is the server's standing SSE stream, quiet between events.
            timeout=(
                httpx.Timeout(30.0, read=None, pool=POOL_TIMEOUT)
                if allowed.method == "GET"
                else httpx.USE_CLIENT_DEFAULT
            ),
        )
        try:
            response = await http.send(upstream, stream=True)
        except httpx.PoolTimeout:
            log.warning(
                "mcp_identity.relay_busy",
                server=server.name,
                tenant_id=str(tenant_id),
                tool=_tool_name(parsed),
            )
            _report_relay(sessionmaker, "bridge.relay_failed", server, tenant_id, "relay_busy")
            return NotSent("relay_busy", Response(status_code=503, headers={"retry-after": "5"}))
        except httpx.HTTPError as err:
            log.warning(
                "mcp_identity.relay_failed",
                server=server.name,
                tenant_id=str(tenant_id),
                tool=_tool_name(parsed),
                error_type=type(err).__name__,
            )
            _report_relay(sessionmaker, "bridge.relay_failed", server, tenant_id, "502")
            return NotSent("relay_failed", Response(status_code=502))
        # An upstream 5xx is a failed relay for alerting; the call still reaches the caller.
        # The parsed body, credential and binding already in hand supply these log fields.
        held_ms = round(held * 1000)
        tool = _tool_name(parsed)
        run_ids = {
            name: str(value)
            for name, value in (
                ("routine_id", binding.routine_id),
                ("workflow_run_id", binding.workflow_run_id),
                ("watch_id", binding.watch_id),
            )
            if value is not None
        }
        if response.status_code >= 500:
            log.warning(
                "mcp_identity.relay_failed",
                server=server.name,
                tenant_id=str(tenant_id),
                tool=tool,
                agent_id=str(source.agent_id),
                **run_ids,
                status=response.status_code,
                person=origin is not None,
                auth=server.auth,
                http=allowed.method,
                method=method,
                held_ms=held_ms,
            )
            _report_relay(
                sessionmaker, "bridge.relay_failed", server, tenant_id, str(response.status_code)
            )
        else:
            log.info(
                "mcp_identity.request_relayed",
                server=server.name,
                tenant_id=str(tenant_id),
                tool=tool,
                agent_id=str(source.agent_id),
                **run_ids,
                status=response.status_code,
                person=origin is not None,
                auth=server.auth,
                http=allowed.method,
                method=method,
                held_ms=held_ms,
            )
        return response


def _the_turn(found: SessionTurn) -> Callable[[datetime], Awaitable[SessionTurn]]:
    async def turn(_now: datetime) -> SessionTurn:
        return found

    return turn


def response_headers(response: httpx.Response) -> dict[str, str]:
    """The few headers of a signed server's answer that go back to a caller."""
    return {
        name: value
        for name in _RESPONSE_HEADERS
        if (value := response.headers.get(name)) is not None
    }


def build_identity_relay_route(
    signed: SignedServers, *, auth: TokenVerifier, world: FakeWorld | None = None
) -> Callable[[Request], Awaitable[Response]]:
    """The relay route of Claude sessions: it reads a session's own relay credential, and
    `signed` decides and signs. An eval caller is answered by its item's fake world and never
    relayed."""
    sessionmaker = signed.sessionmaker

    async def handler(request: Request) -> Response:
        server = signed.servers.get(request.path_params["name"])
        if server is None:
            tenant = await _bearer_tenant(auth, request)
            return _refused(404, "unknown_server", tenant_id=tenant, sessions=sessionmaker)
        if isinstance(server, DoorServer):
            return _refused(503, "receiver_not_ready", server=server)
        header = request.headers.get("authorization", "")
        if not header.lower().startswith("bearer "):
            return _refused(401, "no_bearer", server=server)
        access = await verify_unmarked(auth, header[len("bearer ") :])
        if access is None:
            return _refused(401, "token_rejected", server=server)
        claims = access.claims
        # Only a session's relay credential: it names the executing agent and the
        # session. Daimon's own chat credential, coding, operator and CLI keys do not.
        try:
            account_id = uuid.UUID(str(claims["sub"]))
            tenant_id = uuid.UUID(str(claims["tenant_id"]))
            agent_id = uuid.UUID(str(claims["chat_agent_id"]))
            binding = parse_relay_claim(claims[RELAY_CLAIM])
        except (KeyError, ValueError):
            return _refused(
                403,
                "not_session_credential",
                server=server,
                tenant_id=_claimed_tenant(claims),
                sessions=sessionmaker,
            )
        if claims.get(TOKEN_KIND_CLAIM) != "agent":
            return _refused(
                403, "not_agent_token", server=server, tenant_id=tenant_id, sessions=sessionmaker
            )
        if is_eval_tenant(tenant_id):
            body = await read_capped_body(request) if request.method == "POST" else None
            if body is None:
                return Response(status_code=405 if request.method != "POST" else 413)
            try:
                relayed: JsonValue = json.loads(body)
            except ValueError:
                return Response(status_code=400)
            return await answer_relayed(world, claims, server.name, relayed)
        decided = await signed.decide(
            server,
            SignedCaller(
                caller_source(
                    claims,
                    tenant_id=tenant_id,
                    account_id=account_id,
                    agent_id=agent_id,
                    binding=binding,
                ),
                hold=claims.get(HOLD_CLAIM),
            ),
            SignedRequest(request.method, request.headers, lambda: read_capped_body(request)),
        )
        if isinstance(decided, NotSent):
            return decided.response
        response = await signed.send(decided)
        if isinstance(response, NotSent):
            return response.response
        return StreamingResponse(
            response.aiter_bytes(),
            status_code=response.status_code,
            headers=response_headers(response),
            background=BackgroundTask(response.aclose),
        )

    return handler


def caller_source(
    claims: Mapping[str, object],
    *,
    tenant_id: uuid.UUID,
    account_id: uuid.UUID,
    agent_id: uuid.UUID,
    binding: RelayBinding,
) -> AuthenticatedSource:
    """The caller a verified credential's claims name, bound as `binding` says."""
    workspace, person = claims.get("external_id"), claims.get("platform_user_id")
    return AuthenticatedSource(
        tenant_id,
        account_id,
        agent_id,
        binding,
        str(claims.get("platform") or ""),
        workspace if isinstance(workspace, str) else None,
        person if isinstance(person, str) else None,
        FOREIGN_HOME_CLAIM in claims,
        lambda: parse_hold_claim(claims[HOLD_CLAIM]).channel_id if HOLD_CLAIM in claims else None,
    )
