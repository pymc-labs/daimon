"""One read receipt for every call of a Demo chat tool: the wrapper around each tool's body.

``receipted`` makes the call's ``CallReceipt`` from its token (the workspace, the token's id
and the tool) before the body runs, so its input checks run inside it too. The body fills in
who asked and from where, and writes the receipt in its own decision's transaction when it
decides. When it ends without one, ``receipted`` writes it: the ``outcome`` the body set when
it refused (``refused``, ``stale``), or ``failed`` when it raised, was cancelled, or its
receipt could not be written. That write is shielded from a cancellation for at most
``SETTLE_SECONDS``, then the cancellation goes on.

A body whose receipt could not be written released nothing; the agent is told so in one line
(``NOT_RECORDED``) and says it in its own words. A call the capability gate refuses (Demo chat
Off) never reaches its body and leaves no receipt. A process or database that dies mid-call
leaves none either, and releases nothing.
"""

from __future__ import annotations

import uuid
from collections.abc import Awaitable, Callable

import anyio
from daimon.adapters.mcp.auth.resolver import AuthIdentity
from daimon.adapters.mcp.runtime import McpRuntime
from daimon.core.ids import ReceiptId, TenantId
from daimon.data.store import CallReceipt, ReceiptNotWritten, write_unwritten_receipt
from structlog.stdlib import BoundLogger, get_logger

__all__ = ["NOT_RECORDED", "SETTLE_SECONDS", "receipted"]

log: BoundLogger = get_logger(__name__)

NOT_RECORDED = "This couldn't be recorded, so nothing from it was shared."
SETTLE_SECONDS = 2.0
"""How long the receipt of a call that ended without one may hold off a cancellation."""


async def receipted(
    runtime: McpRuntime,
    auth: AuthIdentity,
    tool: str,
    body: Callable[[CallReceipt], Awaitable[str]],
) -> str:
    """Run ``body`` for this call with its receipt, and leave exactly one receipt behind."""
    call = CallReceipt(ReceiptId(uuid.uuid4()), TenantId(auth.tenant_id), auth.token_jti, tool)
    try:
        return await body(call)
    except ReceiptNotWritten:
        return NOT_RECORDED
    finally:
        await _settle(runtime, call)


async def _settle(runtime: McpRuntime, call: CallReceipt) -> None:
    """Write the receipt of a call that ended without one. This is the tool's entry point: a
    receipt that cannot be written here is logged, and the call releases nothing more."""
    engine = runtime.data_engine
    if call.written or engine is None:
        return
    with anyio.move_on_after(SETTLE_SECONDS, shield=True) as waited:
        try:
            await write_unwritten_receipt(engine, call)
        except Exception as exc:  # the database or the connection to it: logged by its kind
            log.warning("read_receipt_not_written", receipt=str(call.id), error=type(exc).__name__)
    if waited.cancelled_caught:
        log.warning("read_receipt_not_written", receipt=str(call.id), error="timeout")
