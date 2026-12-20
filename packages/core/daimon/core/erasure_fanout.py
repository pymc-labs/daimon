"""Exchange one outstanding account-erasure operation with its receiver."""

from __future__ import annotations

import asyncio
import ssl
from email.message import Message
from email.policy import HTTP
from typing import TYPE_CHECKING, Literal

import httpx
import structlog
from daimon.core.mcp_identity import ReservedAudience
from daimon.core.mcp_tool_call import (
    MAX_RESPONSE_BYTES,
    AddressRefusedError,
    McpCallError,
    pinned_http_client,
    read_bounded_response,
)
from daimon.core.stores import erasure_work
from daimon.core.stores.erasure_work import ErasureWorkRow

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable
    from datetime import datetime
    from uuid import UUID

    from daimon.core.config import Settings
    from daimon.core.mcp_identity import IdentitySigner
    from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

log = structlog.get_logger(__name__)

type Failure = Literal[
    "registration_missing",
    "registration_conflict",
    "signer_missing",
    "refused",
    "unreachable",
    "busy",
    "invalid_answer",
    "store_failed",
]


class _ExchangeFailure(Exception):
    def __init__(self, reason: Failure) -> None:
        super().__init__(reason)
        self.reason: Failure = reason


def _json_content_type(headers: httpx.Headers) -> bool:
    values = headers.get_list("content-type")
    if len(values) != 1 or values[0].partition(";")[0].strip().lower() != "application/json":
        return False
    value = values[0].lower()
    if HTTP.header_factory("Content-Type", value).defects:
        return False
    header = Message()
    header["Content-Type"] = value
    # Keep repeated or extended charset values visible instead of normalizing them away.
    charsets = [charset for name, charset in header.get_params([]) if name == "charset"]
    return charsets in ([], ["utf-8"])


async def _exchange(*, target: str, ca_certificate: str | None, token: str, body: bytes) -> bytes:
    trust = ssl.create_default_context()
    if ca_certificate is not None:
        trust.load_verify_locations(cadata=ca_certificate)

    headers = {
        "Authorization": f"Bearer {token}",
        "Content-Type": "application/json",
        "Accept": "application/json",
        "Accept-Encoding": "identity",
    }
    async with (
        asyncio.timeout(30),
        pinned_http_client(
            transport=httpx.AsyncHTTPTransport(verify=trust, trust_env=False),
            timeout=30,
        ) as http,
        http.stream("POST", target, content=body, headers=headers) as response,
    ):
        status = response.status_code
        if status == 429 or 500 <= status <= 599:
            raise _ExchangeFailure("busy")
        if 400 <= status <= 499:
            raise _ExchangeFailure("refused")
        if (
            not _json_content_type(response.headers)
            or status != 200
            or "mcp-session-id" in response.headers
        ):
            raise _ExchangeFailure("invalid_answer")
        try:
            return await read_bounded_response(response, limit=MAX_RESPONSE_BYTES)
        except McpCallError:
            raise _ExchangeFailure("invalid_answer") from None


def _failed(request_id: UUID, work: ErasureWorkRow | None, reason: Failure) -> Literal[False]:
    log.warning(
        "erasure.exchange_failed",
        request_id=str(request_id),
        server=work.server if work is not None else None,
        op=work.op if work is not None else None,
        reason=reason,
    )
    return False


async def exchange_erasure(
    sessions: async_sessionmaker[AsyncSession],
    *,
    settings: Settings,
    signer: IdentitySigner | None,
    request_id: UUID,
    clock: Callable[[], datetime],
    may_dispatch: Callable[[], Awaitable[bool]],
) -> bool:
    """Return whether this invocation committed a conditional work transition."""
    work: ErasureWorkRow | erasure_work.Unavailable | None = None
    try:
        async with sessions() as session:
            work = await erasure_work.get_pending(session, request_id=request_id)
    except Exception:
        # Without a completed read, dispatch has no evidence of account absence.
        return _failed(
            request_id, work if isinstance(work, ErasureWorkRow) else None, "store_failed"
        )
    if not isinstance(work, ErasureWorkRow):
        return False
    if signer is None:
        return _failed(request_id, work, "signer_missing")
    if not await may_dispatch():
        return False

    try:
        target, certificate, token, body = signer.erasure_request(
            settings=settings, work=work, now=clock()
        )
    except ReservedAudience as error:
        match error.args:
            case ("registration_missing",):
                return _failed(request_id, work, "registration_missing")
            case ("registration_conflict",):
                return _failed(request_id, work, "registration_conflict")
            case _:
                return _failed(request_id, work, "signer_missing")
    except Exception:
        # A signing failure cannot produce an authenticated request.
        return _failed(request_id, work, "signer_missing")

    try:
        reply = await _exchange(target=target, ca_certificate=certificate, token=token, body=body)
    except AddressRefusedError:
        return _failed(request_id, work, "registration_conflict")
    except _ExchangeFailure as error:
        return _failed(request_id, work, error.reason)
    except Exception:
        # A transport or cleanup failure leaves the receiver's outcome unknown.
        return _failed(request_id, work, "unreachable")

    try:
        async with sessions() as session:
            try:
                advanced = await erasure_work.apply_answer(session, work=work, body=reply)
            except ValueError:
                raise _ExchangeFailure("invalid_answer") from None
            if not advanced:
                return False
            await session.commit()
    except _ExchangeFailure as error:
        return _failed(request_id, work, error.reason)
    except Exception:
        # Commit may already have taken effect. The next invocation reads fresh work.
        return _failed(request_id, work, "store_failed")
    return True
