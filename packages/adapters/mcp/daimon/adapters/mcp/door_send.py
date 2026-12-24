"""Send one acknowledged approval over the data server's write transport."""

from __future__ import annotations

import asyncio
import json
from collections.abc import Callable
from datetime import datetime

import structlog
from anthropic import AsyncAnthropic
from daimon.adapters.mcp.door_write_protocol import classify_write_response, parse_write_request
from daimon.adapters.mcp.door_write_transport import (
    WriteSuppressed,
    WriteUnconfirmed,
    exchange_write,
)
from daimon.core.company_data_calls import note, server_time
from daimon.core.config import Settings
from daimon.core.discord_admission import DiscordAdmission
from daimon.core.door_execution import Sessions, require_write_dispatch
from daimon.core.door_registration import DoorRegistration
from daimon.core.door_send import (
    WRITE_NOT_SENT,
    claim_write,
    may_send_write,
    refuse_write,
    settle_write,
)
from daimon.core.door_write_face import Refusal
from daimon.core.mcp_auth import SessionCredential
from daimon.core.mcp_identity import IdentitySigner, ReservedAudience
from daimon.core.mcp_rpc import PROTOCOL_VERSION
from daimon.core.stores.write_proofs import Success, WriteResolution
from daimon_door import JsonValue
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession

_UNKNOWN = "I couldn't confirm whether the change was saved."
_RECEIVER_REFUSED = (
    "The change was approved but couldn't be saved. A new approval is needed to try again."
)
log = structlog.get_logger(__name__)


def _error(text: str) -> dict[str, JsonValue]:
    return {"isError": True, "content": [{"type": "text", "text": text}]}


def _note_end(resolution: Success | WriteResolution) -> None:
    match resolution:
        case Success():
            note("answered")
        case WriteResolution.REFUSED:
            note("tool_error", resolution.value)
        case WriteResolution.SUPPRESSED:
            note("failed", resolution.value)
        case _:
            note("unknown", resolution.value)


def _json(value: str | int) -> str:
    return json.dumps(value, ensure_ascii=False, separators=(",", ":"))


def approved_body(request_id: str | int, tool: str, ordered: str, audience: str) -> bytes:
    return (
        '{"jsonrpc":"2.0","id":'
        + _json(request_id)
        + ',"method":"tools/call","params":{"name":'
        + _json(tool)
        + ',"arguments":'
        + ordered
        + ',"_meta":{"daimon/audience":'
        + _json(audience)
        + ',"daimon/arguments":'
        + _json(ordered)
        + "}}}"
    ).encode()


async def send_approved_write(
    sessions: Sessions,
    *,
    settings: Settings,
    discord: DiscordAdmission,
    client: AsyncAnthropic,
    signer: IdentitySigner,
    credential: SessionCredential,
    registration: DoorRegistration,
    raw_body: bytes | None,
    request_id: JsonValue,
    tool: str,
    utc_now: Callable[[], datetime],
    deadline: float,
    on_refusal: Callable[[], None] = lambda: None,
) -> dict[str, JsonValue]:
    if not may_send_write(credential):
        return _error(refuse_write("ineligible_session").title)
    engine = sessions.kw.get("bind")
    if not isinstance(engine, AsyncEngine) or raw_body is None:
        return _error(refuse_write("unavailable").title)
    try:
        call = parse_write_request(server=registration.name, body=raw_body)
        if (
            call.tool != tool
            or type(call.request_id) is not type(request_id)
            or call.request_id != request_id
        ):
            raise ValueError("write request differs from the admitted call")
    except ValueError:
        return _error(refuse_write("invalid").title)

    claim = await claim_write(
        sessions,
        settings=settings,
        discord=discord,
        client=client,
        credential=credential,
        registration=registration,
        tool=tool,
        arguments=call.arguments,
        deadline=deadline,
    )
    if isinstance(claim, Refusal):
        return _error(claim.title)

    spent = False
    owner = asyncio.current_task()

    def consume() -> bool:
        nonlocal spent
        if spent or asyncio.current_task() is not owner:
            return False
        spent = True
        return True

    async def before_send(db: AsyncSession) -> None:
        await require_write_dispatch(db, pin=claim.pin)

    resolution: Success | WriteResolution
    answer = None
    try:
        token, audience, _ = signer.approved_write_token(
            claim.server, claim.workspace, utc_now(), claim.document
        )
        if audience is None:
            raise ReservedAudience("missing write audience")
        # Paste the approved argument object as JSON, preserving the bytes shown
        # on the card. Only the envelope and audience are encoded here.
        body = approved_body(call.request_id, claim.row.tool, claim.arguments.ordered, audience)
        with server_time():
            status, content_type, session_id, payload = await exchange_write(
                engine=engine,
                claim=claim.row,
                server=claim.server,
                token=token,
                protocol=PROTOCOL_VERSION,
                body=body,
                dispatch_deadline=claim.dispatch_deadline,
                request_deadline=deadline,
                consume=consume,
                before_send=before_send,
            )
        resolution, answer = classify_write_response(
            request_id=call.request_id,
            status_code=status,
            content_type=content_type,
            mcp_session_id_present=session_id,
            body=payload,
        )
    except (ReservedAudience, WriteSuppressed):
        resolution = WriteResolution.SUPPRESSED
    except WriteUnconfirmed:
        resolution = WriteResolution.LOST
    except asyncio.CancelledError:
        resolution = WriteResolution.LOST if spent else WriteResolution.SUPPRESSED
        _note_end(resolution)
        await settle_write(sessions, claim.row, resolution)
        raise
    except Exception as error:
        log.warning("door.write_exchange_failed", error_type=type(error).__name__)
        resolution = WriteResolution.LOST if spent else WriteResolution.SUPPRESSED
    _note_end(resolution)
    await settle_write(sessions, claim.row, resolution)
    if resolution is WriteResolution.REFUSED:
        on_refusal()

    if isinstance(answer, dict):
        return answer
    if resolution is WriteResolution.LOST:
        return _error(f"{_UNKNOWN}\n{answer}" if answer else _UNKNOWN)
    if resolution is WriteResolution.REFUSED:
        return _error(f"{_RECEIVER_REFUSED}\n{answer}" if answer else _RECEIVER_REFUSED)
    return _error(WRITE_NOT_SENT)
