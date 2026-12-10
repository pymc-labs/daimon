"""One read receipt for every call of a Demo chat tool: the wrapper around each tool's body.

``receipted`` makes the call's ``CallReceipt`` from its token (the workspace, the token's id
and the tool) before the body runs, so its input checks run inside it too, with the call's one
deadline (``Deadline``), which the receipt carries to the commit that checks it. The body fills in
who asked and from where, and writes the receipt in its own decision's transaction when it
decides. When it ends without one, ``receipted`` writes it: the ``outcome`` the body set when
it refused (``refused``, ``stale``), or ``failed`` when it raised, was cancelled, or its
receipt could not be written. That write is shielded from a cancellation for at most
``SETTLE_SECONDS``, then the cancellation goes on.

A call whose receipt could not be written, by its body or after it (it failed or ran out of
time), released nothing; the agent is told so in one line (``NOT_RECORDED``), in place of the
body's answer, and says it in its own words. A call the capability gate refuses (Demo chat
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
from daimon.data.store import CallReceipt, Deadline, ReceiptNotWritten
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
    *,
    seconds: float,
) -> str:
    """Run ``body`` for this call with its receipt and its one deadline, ``seconds`` from now
    on the demo chat's clock, and leave exactly one receipt behind: the body's answer once the
    receipt is written, else ``NOT_RECORDED``. An error or a cancellation goes on after the
    receipt."""
    deadline = Deadline.after(seconds, runtime.demo.clock)
    call = CallReceipt(
        ReceiptId(uuid.uuid4()), TenantId(auth.tenant_id), auth.token_jti, tool, deadline=deadline
    )
    try:
        answer = await body(call)
    except ReceiptNotWritten:
        answer = NOT_RECORDED
    except BaseException:
        await _settle(runtime, call)
        raise
    return answer if await _settle(runtime, call) else NOT_RECORDED


async def _settle(runtime: McpRuntime, call: CallReceipt) -> bool:
    """Write the receipt of a call that ended without one; whether the call has its receipt.
    This is the tool's entry point: a receipt that cannot be written here is logged by the
    error's kind, or as ``timeout``."""
    engine = runtime.data_engine
    if call.written or engine is None:
        return call.written
    with anyio.move_on_after(SETTLE_SECONDS, shield=True) as waited:
        try:
            await runtime.demo.settle_receipt(engine, call)
        except Exception as exc:  # the database or the connection to it: logged by its kind
            log.warning("read_receipt_not_written", receipt=str(call.id), error=type(exc).__name__)
    if waited.cancelled_caught:
        log.warning("read_receipt_not_written", receipt=str(call.id), error="timeout")
    return call.written
