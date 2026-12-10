"""One read receipt for every call of a Server history tool: the wrapper around each tool's body.

``receipted`` makes the call's ``CallReceipt`` from its token (the workspace, the token's id
and the tool) before the body runs, so its input checks run inside it too, with the call's one
deadline (``Deadline``), which the receipt carries to the commit that checks it. The body fills in
who asked and from where, and writes the receipt in its own decision's transaction when it
decides. When it ends without one, ``receipted`` writes it: the ``outcome`` the body set when
it refused (``refused``, ``stale``), or ``failed`` when it raised, was cancelled, or its
receipt could not be written. That write is shielded from a cancellation for at most
``SETTLE_SECONDS``, then the cancellation goes on; past that bound the database stops its
statement, so nothing of it is left waiting (behind a purge's account lock, say).

A call whose receipt could not be written, by its body or after it (it failed or ran out of
time), released nothing; the agent is told so in one line (``NOT_RECORDED``), in place of the
body's answer, and says it in its own words. A call the capability gate refuses (Server history
Off) never reaches its body and leaves no receipt. A process or database that dies mid-call
leaves none either, and releases nothing.

One kind of call is the exception: a body that answers ``Kept`` (a notebook's take-down) shows
no stored content, and what it did, or the claim it left for the scheduler, stands whatever
its receipt does. Its receipt is best effort: one that cannot be written is logged
(``log_failure``) and the body's own answer is kept, "not confirmed yet" included, since
``NOT_RECORDED`` would tell the person a take-down that happened did not.
"""

from __future__ import annotations

import asyncio
import uuid
from collections.abc import Awaitable, Callable
from dataclasses import dataclass

import anyio
from daimon.adapters.mcp.auth.resolver import AuthIdentity
from daimon.adapters.mcp.runtime import McpRuntime
from daimon.core.data_store.failures import log_failure
from daimon.core.ids import ReceiptId, TenantId
from daimon.data.store import CallReceipt, Deadline, ReceiptNotWritten
from structlog.stdlib import BoundLogger, get_logger

__all__ = ["NOT_RECORDED", "SETTLE_SECONDS", "Kept", "receipted"]

log: BoundLogger = get_logger(__name__)

NOT_RECORDED = "This couldn't be recorded, so nothing from it was shared."
SETTLE_SECONDS = 2.0
"""How long the receipt of a call that ended without one may hold off a cancellation."""


@dataclass(frozen=True, slots=True)
class Kept:
    """A body's answer that stands whether or not the call's receipt is written: the call
    showed no stored content, and what it did happened outside the receipt's transaction (a
    notebook's take-down, which may finish after the call)."""

    answer: str


async def receipted(
    runtime: McpRuntime,
    auth: AuthIdentity,
    tool: str,
    body: Callable[[CallReceipt], Awaitable[str | Kept]],
    *,
    seconds: float,
) -> str:
    """Run ``body`` for this call with its receipt and its one deadline, ``seconds`` from now
    on server history's clock, and leave exactly one receipt behind: the body's answer once the
    receipt is written, else ``NOT_RECORDED``. A ``Kept`` answer is given either way, its
    receipt best effort. An error or a cancellation goes on after the receipt."""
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
    written = await _settle(runtime, call)
    if isinstance(answer, Kept):
        return answer.answer
    return answer if written else NOT_RECORDED


async def _settle(runtime: McpRuntime, call: CallReceipt) -> bool:
    """Write the receipt of a call that ended without one; whether the call has its receipt.
    This is the tool's entry point: a receipt that cannot be written here is logged by the
    error's type (``log_failure``), a ``TimeoutError`` when it was not written in time. The
    bound cancels the write once, as the call's deadline does, so the driver stops the
    statement in the database and closes the connection; a cancel scope's bound would cancel
    that cleanup too, and leave the statement running."""
    engine = runtime.data_engine
    if call.written or engine is None:
        return call.written
    with anyio.CancelScope(shield=True):
        try:
            async with asyncio.timeout(SETTLE_SECONDS):
                await runtime.demo.settle_receipt(engine, call)
        except Exception as exc:  # the database, the connection to it, or the bound
            _not_written(call, exc)
    return call.written


def _not_written(call: CallReceipt, error: BaseException) -> None:
    log_failure(
        log, "read_receipt_not_written", error, level="warning", receipt=str(call.id),
        tool=call.tool,
    )  # fmt: skip
