"""Send one admitted personal read to its signed receiver."""

from __future__ import annotations

from datetime import UTC, datetime

import httpx
from daimon.adapters.mcp.door_transport import (
    BufferedDoorReply,
    buffer_door_reply,
)
from daimon.adapters.mcp.personal_decision import PersonalDecision, Reason
from daimon.adapters.mcp.personal_protocol import public_personal_answer
from daimon.core.mcp_identity import IdentitySigner

_UNAVAILABLE = "Daimon can’t check your access right now. Try again later."
_REFUSALS: dict[Reason, tuple[int, str]] = {
    "invalid": (401, "Sign in to Daimon again."),
    "membership": (403, "You don’t have access to company data in this server."),
    "connection": (403, "This company-data connection isn’t available to you."),
    "spaces_off": (403, "Company-data search isn’t enabled in this server."),
}


def refusal_answer(reason: Reason) -> tuple[int, str]:
    """401 for an unusable sign-in, 403 for a known denial, 503 when access is not known."""
    return _REFUSALS.get(reason, (503, _UNAVAILABLE))


async def exchange_personal(
    decision: PersonalDecision,
    *,
    signer: IdentitySigner,
    transport: httpx.AsyncBaseTransport | None = None,
    changes: bool = False,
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
        app_changes=decision.changes if changes else (),
    )
    if reply.status not in (200, 202, 204):
        return BufferedDoorReply(reply.status)
    try:
        answer = public_personal_answer(
            admitted,
            reply,
            declaration=server.door,
            permitted_reads=decision.reads,
            permitted_changes=decision.changes if changes else (),
        )
    except (ValueError, RecursionError):
        return BufferedDoorReply(502)
    return BufferedDoorReply(reply.status, answer)
