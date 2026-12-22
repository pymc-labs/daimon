"""Send one admitted personal request to its signed receiver.

Whoever mounts the handler takes ``path``, ``server`` and ``decide`` from one
registration. An OAuth ``decide`` raises ``invalid`` as ``hub`` with its challenge.
"""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from datetime import UTC, datetime
from typing import Protocol

import httpx
import structlog
from daimon.adapters.mcp.door_transport import (
    BufferedDoorReply,
    DoorRequest,
    buffer_door_reply,
    door_bearer,
)
from daimon.adapters.mcp.personal_decision import PersonalDecision, PersonalRefused, Reason
from daimon.adapters.mcp.personal_protocol import parse_personal_request, public_personal_answer
from daimon.core.mcp_identity import IdentitySigner
from starlette.requests import Request
from starlette.responses import JSONResponse, PlainTextResponse, Response


class _Decide(Protocol):
    async def __call__(self, *, token: str, admitted: DoorRequest) -> PersonalDecision: ...


log = structlog.get_logger(__name__)

_MEMBERSHIP = "You don’t have access to company data in this server."
_UNAVAILABLE = "Daimon can’t check your access right now. Try again later."
_SIGN_IN = "Sign in to Daimon again, or reconnect with your personal key."
_REFUSALS: dict[Reason, tuple[int, str]] = {
    "invalid": (401, _SIGN_IN),
    "coding": (401, _SIGN_IN),
    "link": (
        403,
        "Daimon can’t match this key to your work account. Sign in with your work account.",
    ),
    "membership": (403, _MEMBERSHIP),
    "missing_tenant": (403, _MEMBERSHIP),
    "suspended": (403, "This account is suspended."),
    "connection": (403, "This company-data connection isn’t available to you."),
    "spaces_off": (403, "Company-data search isn’t enabled in this server."),
    "setup": (503, "The company-data connection isn’t ready. Try again later."),
}


def refusal_answer(reason: Reason) -> tuple[int, str]:
    """401 for an unusable sign-in, 403 for a known denial, 503 when access is not known."""
    return _REFUSALS.get(reason, (503, _UNAVAILABLE))


def _log_refusal(status: int, reason: str, server: str) -> None:
    log.info("personal.relay_refused", status=status, reason=reason, server=server)


def _refusal(admitted: DoorRequest, refusal: PersonalRefused) -> Response:
    reason = refusal.reason
    detail = refusal.detail
    if reason == "hub" and isinstance(detail, Response):
        return detail
    if reason == "tool" and isinstance(detail, dict):
        return JSONResponse(detail)

    status, message = refusal_answer(reason)
    if status == 401:
        return PlainTextResponse(message, status_code=status)
    if "id" not in admitted.body:
        return Response(status_code=status)
    return JSONResponse(
        {
            "jsonrpc": "2.0",
            "id": admitted.body["id"],
            "error": {"code": -32000, "message": message},
        },
        status_code=status,
    )


async def exchange_personal(
    decision: PersonalDecision,
    *,
    signer: IdentitySigner,
    transport: httpx.AsyncBaseTransport | None = None,
) -> BufferedDoorReply:
    """Sign the admitted request and return only its public answer."""
    admitted = decision.admitted
    if admitted.body["method"] == "tools/call":
        params = admitted.body["params"]
        assert isinstance(params, dict)
        if params["name"] not in decision.reads:
            return BufferedDoorReply(403)
    server = decision.server
    assert server.workspaces is not None
    (workspace,) = server.workspaces
    reply = await buffer_door_reply(
        admitted,
        server,
        signer,
        workspace,
        datetime.now(UTC),
        decision.document,
        transport=transport,
        sign_by=decision.deadline,
    )
    if reply.status not in (200, 202, 204):
        return BufferedDoorReply(reply.status)
    try:
        answer = public_personal_answer(
            admitted,
            reply,
            declaration=server.door,
            permitted_reads=decision.reads,
        )
    except (ValueError, RecursionError):
        return BufferedDoorReply(502)
    return BufferedDoorReply(reply.status, answer)


def build_personal_handler(
    *,
    path: str,
    server: str,
    decide: _Decide,
    signer: IdentitySigner,
    transport: httpx.AsyncBaseTransport | None = None,
) -> Callable[[Request], Awaitable[Response]]:
    """Bind one canonical entrance to its application-owned admission callable."""

    async def handle_personal_request(request: Request) -> Response:
        admitted = await parse_personal_request(request, path=path)
        if isinstance(admitted, BufferedDoorReply):
            _log_refusal(admitted.status, "request", server)
            return Response(status_code=admitted.status)

        # The bound authenticator owns missing credentials and the OAuth challenge.
        try:
            decision = await decide(token=door_bearer(request) or "", admitted=admitted)
        except PersonalRefused as refusal:
            response = _refusal(admitted, refusal)
            _log_refusal(response.status_code, refusal.reason, server)
            return response

        reply = await exchange_personal(decision, signer=signer, transport=transport)
        if reply.status not in (200, 202, 204):
            _log_refusal(reply.status, "exchange", server)
        if reply.answer is None:
            return Response(status_code=reply.status)
        return JSONResponse(reply.answer, status_code=reply.status)

    return handle_personal_request
