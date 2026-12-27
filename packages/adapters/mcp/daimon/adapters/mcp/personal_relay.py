"""Send one admitted personal request to its signed receiver."""

from __future__ import annotations

from collections.abc import Callable
from datetime import UTC, datetime

import httpx
from daimon.adapters.mcp.door_transport import (
    BufferedDoorReply,
    buffer_door_reply,
    edit_never_ran,
    edit_outcome,
    file_facts,
    is_error,
)
from daimon.adapters.mcp.personal_decision import PersonalDecision, PersonalRefused, Reason
from daimon.adapters.mcp.personal_protocol import public_personal_answer
from daimon.core.company_data_calls import note, server_time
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


def refusal_text(refused: PersonalRefused) -> str:
    """What the person or their agent is told: a refused tool's own words, else the reason's."""
    error = refused.detail.get("error") if refused.reason == "tool" and refused.detail else None
    message = error.get("message") if isinstance(error, dict) else None
    return message if isinstance(message, str) else refusal_answer(refused.reason)[1]


def note_refused(refused: PersonalRefused) -> None:
    """Record why this call never left. A check that could not run is a failure, not a no."""
    note("failed" if refused.reason == "unavailable" else "refused", refused.reason)


async def exchange_personal(
    decision: PersonalDecision,
    *,
    signer: IdentitySigner,
    transport: httpx.AsyncBaseTransport | None = None,
    edit: str | None = None,
    signing_at: datetime | None = None,
    on_write_exchange: Callable[[], None] | None = None,
) -> BufferedDoorReply:
    """Sign the admitted request and return only its public answer. `edit` is the exact text of an
    edit; its outcome, and what the server says of a file, come back beside the answer."""
    admitted = decision.admitted
    if admitted.body["method"] == "tools/call":
        params = admitted.body["params"]
        assert isinstance(params, dict)
        if edit is None and params["name"] not in decision.reads:
            note("refused", "tool")
            return BufferedDoorReply(403)
    server = decision.server
    assert server.workspaces is not None
    (workspace,) = server.workspaces
    edit_sent = False

    def leaving() -> None:
        nonlocal edit_sent
        edit_sent = True
        note("unknown", "answer_lost")
        if on_write_exchange is not None:
            on_write_exchange()

    with server_time():
        reply = await buffer_door_reply(
            admitted,
            server,
            signer,
            workspace,
            signing_at if signing_at is not None else datetime.now(UTC),
            decision.document,
            transport=transport,
            sign_by=decision.deadline,
            signed_arguments=edit,
            on_write_exchange=leaving if edit is not None else on_write_exchange,
            origin="app",
        )
    if edit is not None and (not reply.call_id_digest or reply.audience != decision.audience):
        if edit_sent:
            note("unknown", "answer_lost")
        else:
            note("failed", "exchange_failed")
        return BufferedDoorReply(502, edit="uncertain")
    # Read before the public answer is made, which drops every hidden field.
    facts = file_facts(reply)
    ended = None if edit is None else edit_outcome(reply, sent=True)
    never_ran = edit is not None and edit_never_ran(reply)
    if reply.status not in (200, 202, 204) or never_ran:
        if ended == "uncertain":
            note("unknown", "answer_lost")
        elif never_ran:
            note("failed", "edits_unavailable")
        else:
            note("failed", "receiver_not_ready" if reply.status == 503 else "exchange_failed")
        return BufferedDoorReply(reply.status, edit=ended)
    try:
        answer = public_personal_answer(
            admitted,
            reply,
            declaration=server.door,
            permitted_reads=decision.reads,
        )
    except (ValueError, RecursionError):
        if edit is not None:
            note("unknown", "answer_lost")
        else:
            note("failed", "invalid_response")
        return BufferedDoorReply(502, edit="uncertain" if edit is not None else None)
    if ended == "uncertain":
        note("unknown", "answer_lost")
    else:
        note("tool_error" if answer is not None and is_error(answer) else "answered")
    return BufferedDoorReply(reply.status, answer, file=facts, edit=ended)
