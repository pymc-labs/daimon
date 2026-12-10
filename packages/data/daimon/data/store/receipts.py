"""Read receipts: the record each call of a Demo chat tool leaves, written before anything
it read is released.

A tool's call makes one ``CallReceipt`` first, so its id exists before anything is decided.
Where the call decides (a read, a search), the receipt is written in the decision's own
transaction, after its rows: ``write_read_receipt`` resets the role to the store's login and
inserts the receipt and its items, and ``commit_with_receipt`` commits the two together. Any
failure there raises ``ReceiptNotWritten``, and the transaction rolls back with what it read.
A call that ends without one (refused, stale after every attempt, failed or cancelled) gets
its receipt from ``write_unwritten_receipt`` in a transaction of its own. Both insert by the
call's id and do nothing on a second insert, so a commit whose answer was lost never gets a
second receipt. A receipt records the release decision, not delivery: the answer it stands for
can still be lost after the commit (a lost acknowledgement, a cancellation, a deadline).

The store's login may insert and read receipts, never change or delete them (the migration
``read_receipts``); main's login runs retention and erasure (``daimon.core.stores.read_receipts``).
"""

from __future__ import annotations

import uuid
from collections.abc import Sequence
from dataclasses import dataclass
from typing import Literal

from daimon.core.audience import scope
from daimon.core.errors import DaimonError
from daimon.core.ids import AccountId, ReceiptId, RoomKey, TenantId
from daimon.data.store.read import Epochs
from sqlalchemy import text
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine

__all__ = [
    "CallReceipt",
    "Outcome",
    "ReceiptItem",
    "ReceiptNotWritten",
    "Why",
    "commit_with_receipt",
    "write_read_receipt",
    "write_unwritten_receipt",
]

type Outcome = Literal["released", "nothing", "discarded", "refused", "stale", "failed"]
"""What a call decided. ``released``: items were let out, which says nothing of whether anyone
saw them; ``nothing``: none were readable; ``discarded``: what was fetched was dropped
unread; ``refused``: no caller, or bad input; ``stale``: every attempt went stale;
``failed``: the call raised, was cancelled, or its receipt could not be written."""

type Why = Literal["expression", "label", "owner"]
"""Why an item was readable: its record's access expression, a shared label, or its owner."""


@dataclass(frozen=True, slots=True)
class ReceiptItem:
    """One released item: an opaque reference (a record id) and why it was readable, with
    the one value that says so (an expression id, a label or an owner's local account)."""

    ref: str
    why: Why
    expr_id: int | None = None
    label: str | None = None
    owner_account_id: AccountId | None = None


@dataclass(slots=True)
class CallReceipt:
    """One call of a Demo chat tool, made before its body runs. The tool's wrapper fills the
    workspace, token and tool; the body fills who asked and from where as it learns them,
    and ``attempts`` as it retries. ``outcome`` is what the call's receipt says when the body
    writes none: a body that refuses sets it, and any other end leaves ``failed``.
    ``written`` is set once the body's receipt has committed."""

    id: ReceiptId
    tenant_id: TenantId
    token_id: uuid.UUID | None
    tool: str
    account_id: AccountId | None = None
    turn_origin_id: uuid.UUID | None = None
    place: RoomKey | None = None
    attempts: int = 1
    outcome: Outcome = "failed"
    written: bool = False


class ReceiptNotWritten(DaimonError):
    """A call's receipt, or the commit that carries it, failed: its transaction rolled back,
    and nothing it read may be released."""

    code: Literal["receipt_not_written"] = "receipt_not_written"


_HEADER = (
    "INSERT INTO data.read_receipts (id, tenant_id, token_id, account_id, turn_origin_id, "
    "place, tool, outcome, attempts, content_epoch, directory_generation, file_revision) "
    "VALUES (:id, :t, :token, :a, :o, :p, :tool, :out, :n, :e, :g, :r) "
    "ON CONFLICT (id) DO NOTHING"
)
_ITEMS = (
    "INSERT INTO data.read_receipt_items (receipt_id, tenant_id, ord, ref, why, expr_id, "
    "label, owner_account_id) SELECT :id, :t, u.ord - 1, u.ref, u.why, u.expr, u.label, "
    "u.owner FROM unnest(CAST(:refs AS text[]), CAST(:whys AS text[]), "
    "CAST(:exprs AS integer[]), CAST(:labels AS text[]), CAST(:owners AS uuid[])) "
    "WITH ORDINALITY AS u(ref, why, expr, label, owner, ord)"
)


async def write_read_receipt(
    conn: AsyncConnection,
    call: CallReceipt,
    *,
    outcome: Outcome,
    items: Sequence[ReceiptItem] = (),
    epochs: Epochs | None = None,
    file_revision: int | None = None,
) -> None:
    """Write ``call``'s receipt in the decision's own transaction, after its rows: the role
    reset to the store's login, the receipt, then its items (none when there are none). The
    workspace the transaction names stays named, so the row rules hold. ``epochs`` are those
    the decision's read context was opened at; ``file_revision`` the workspace file's revision
    it read under. Nothing is read back. The caller commits with ``commit_with_receipt``.
    Raises ``ReceiptNotWritten``."""
    try:
        await conn.execute(text("RESET ROLE"))
        await conn.execute(
            text(_HEADER),
            {
                "id": call.id,
                "t": call.tenant_id,
                "token": call.token_id,
                "a": call.account_id,
                "o": call.turn_origin_id,
                "p": call.place,
                "tool": call.tool,
                "out": outcome,
                "n": call.attempts,
                "e": None if epochs is None else epochs.content,
                "g": None if epochs is None else epochs.directory,
                "r": file_revision,
            },
        )
        if items:
            await conn.execute(
                text(_ITEMS),
                {
                    "id": call.id,
                    "t": call.tenant_id,
                    "refs": [i.ref for i in items],
                    "whys": [i.why for i in items],
                    "exprs": [i.expr_id for i in items],
                    "labels": [i.label for i in items],
                    "owners": [i.owner_account_id for i in items],
                },
            )
    except DBAPIError as exc:
        raise ReceiptNotWritten("the read receipt could not be written") from exc


async def commit_with_receipt(conn: AsyncConnection, call: CallReceipt) -> None:
    """Commit the decision's transaction, which holds ``call``'s receipt, and mark it
    written. Raises ``ReceiptNotWritten`` when the commit fails: nothing of it is kept."""
    try:
        await conn.commit()
    except DBAPIError as exc:
        raise ReceiptNotWritten("the read receipt could not be committed") from exc
    call.written = True


async def write_unwritten_receipt(engine: AsyncEngine, call: CallReceipt) -> None:
    """The receipt of a call that ended without one, with its ``outcome`` and no items, in a
    short transaction of its own. Where the body's receipt did commit and only the answer
    was lost, this inserts nothing."""
    async with engine.connect() as conn:
        await scope(conn, call.tenant_id)
        await write_read_receipt(conn, call, outcome=call.outcome)
        await commit_with_receipt(conn, call)
