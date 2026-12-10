"""The runner: make a change and journal it in one transaction; and undo one.

It decides nothing about whether the call may run: the tool safety check did, before the
tool ran (`decide`), so a call a person approved on a card is never refused here. Whether
the person may read the target where they ask (and, for an undo, whether the change exists,
is theirs and their tool's) is settled first, taking no lock, with one answer for each way
it can fail. Only then does the act's capture lock the target and hold what that read
decision rests on, and decide it again under the locks, so neither the target nor the
person's access can move between the read decision and the write. The act, its journal row
and the row's settlement then commit together or not at all; where the change answers with
what the act read, the call's own record of it is written last and commits them
(`RecordAndCommit`). A run that stops partway leaves nothing.

A request may carry the time its caller has left (`wait_s`), which the runner counts from
when it gets it: before each statement, the transaction may wait for a lock only as long as
is left, and with nothing left it runs no further statement. Either way the transaction rolls
back whole and the receipt says it took too long; a request whose time is already spent is
refused before any statement. The runner keeps no deadline of its own and decides nothing
at the commit: the caller's record does (`RecordAndCommit`). A receipt says what the
committed write left. The runner knows nothing about the thing changed: that is a `ToolAct`.
"""

from __future__ import annotations

import math
import time
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from dataclasses import dataclass
from datetime import datetime
from typing import Final, Literal, Protocol

from daimon.core.audience import scope
from daimon.core.changes.decide import DECLARED, CallActor, Declarations
from daimon.core.changes.journal import (
    ALREADY_UNDONE,
    DID_NOT_HAPPEN,
    NO_SUCH_CHANGE,
    Entry,
    JournalRow,
    UndoOf,
    claim_undo,
    own_row,
    record,
    settle,
    undo_refusal,
)
from daimon.core.data_store.failures import sql_state
from daimon.core.errors import DaimonError
from daimon.core.extend import ToolDecl, UndoHow
from daimon.core.ids import ChangeId, RecordId, TenantId
from pydantic import BaseModel
from sqlalchemy import event
from sqlalchemy.engine.interfaces import DBAPICursor
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine

NOT_FOUND: Final = (
    "I can't find that among the things you may change here. Check what you can see here, "
    "then ask again."
)
"""The one answer for a target that is missing or cannot be read where the person asks, and
for retries that ran out: it says nothing about whether the target exists."""
CHANGED_MEANWHILE: Final = (
    "It changed while I was working, so I changed nothing. Look at it again, then ask again."
)
CHANGED_SINCE: Final = (
    "It was changed again after that, so I left it as it is: putting the old value back would "
    "undo the later change. Change it yourself if you still want the old value."
)
TOOK_TOO_LONG: Final = "That took too long, so I changed nothing. Ask again in a minute."
"""The answer for a change or an undo whose caller's time ran out (`ChangeRequest.wait_s`)
before it or while it waited for a lock: its transaction rolled back, so nothing was
written."""
UNDO_OFFERED: Final = "I can undo this if you ask."
NO_UNDO: Final = "This can't be undone."

ReceiptOutcome = Literal["done", "unchanged", "refused", "failed", "undone"]
"""What a call came to: the change was made, would have left its target as it was and wrote
nothing, was refused before anything was written, found its target moved and changed nothing,
or was undone."""


class Changed(DaimonError):
    """The target is no longer at the version the change expected: the act wrote nothing."""

    code: Literal["changed"] = "changed"


class ToolAct[S: BaseModel, I: BaseModel](Protocol):
    """The change itself, for one tool, with its own state `S` (what a change replaced and
    left, as the journal stores it) and intent `I`. Its methods run in one transaction on the
    workspace: `readable`, then `capture`, then `apply` or `restore`."""

    @property
    def state_model(self) -> type[S]:
        """The state's model, to read it back from the journal."""
        ...

    @property
    def noun(self) -> str:
        """The person's word for one change this act makes ("rename"): an undo's answers name
        the change with it ("that rename"), never by its number."""
        ...

    async def readable(self, conn: AsyncConnection, tenant_id: TenantId, target: RecordId) -> bool:
        """Whether the person may read the target where they ask, taking no lock: the same
        read decision as `capture`'s, made before anything is locked."""
        ...

    async def capture(
        self, conn: AsyncConnection, tenant_id: TenantId, target: RecordId
    ) -> S | None:
        """Lock the target, hold what the read decision rests on until the transaction ends,
        and return what is there now with its version; None when the person may not read it
        where they ask, or it is not there."""
        ...

    async def apply(
        self, conn: AsyncConnection, tenant_id: TenantId, target: RecordId, intent: I, before: S
    ) -> S:
        """Make the change if the target is still at `before`'s version; return what it left,
        or raise `Changed`."""
        ...

    async def restore(
        self, conn: AsyncConnection, tenant_id: TenantId, target: RecordId, before: S, after: S
    ) -> S:
        """Put `before` back if the target is still at `after`'s version; return what it left,
        or raise `Changed`."""
        ...

    def unchanged(self, before: S, intent: I) -> str | None:
        """What to say, in plain words, when `intent` would leave the target as `before` shows
        it: then nothing is written or journaled, so a retried call makes no second change and
        an undo still reaches the first. None when it changes something."""
        ...

    def words(self, before: S, after: S, *, undone: bool) -> str:
        """What happened, in plain words: `before` is what the write replaced and `after` what
        it left, as committed (for an undo, what it put back)."""
        ...


class RecordAndCommit(Protocol):
    """Write the call's own record of a change that answers with what the act read (one made,
    one left as it was, or an undo) last in the change's transaction, after its rows, then
    commit that transaction. A record that cannot be written or committed rolls the change
    back. Every request carries one: each change the runner takes is made to stored company
    data, and its call is recorded."""

    async def __call__(self, conn: AsyncConnection) -> None: ...


@dataclass(frozen=True, slots=True)
class Receipt:
    """What a call came to, in plain words, and the change's number when one was journaled."""

    outcome: ReceiptOutcome
    words: str
    change_id: ChangeId | None = None
    undo_offered: bool = False


@dataclass(frozen=True, slots=True)
class ChangeRequest[S: BaseModel, I: BaseModel]:
    """One change of `target` with `tool`, for `actor`, by `act`; `record_and_commit` records
    the call and commits the change."""

    tool: ToolDecl
    actor: CallActor
    tenant_id: TenantId
    target: RecordId
    intent: I
    act: ToolAct[S, I]
    now: datetime
    record_and_commit: RecordAndCommit
    wait_s: float | None = None
    """The seconds the caller has left for this change, counted from when the runner gets it:
    every statement may wait for a lock only as long as is left. None: as long as the database
    lets it."""


@dataclass(frozen=True, slots=True)
class UndoRequest[S: BaseModel, I: BaseModel]:
    """The undo of change `change_id`, made with `tool`, asked by `actor`; `act` is `tool`'s
    and carries the audience of the place the undo is asked from. `record_and_commit` records
    the call and commits the undo."""

    tool: ToolDecl
    actor: CallActor
    tenant_id: TenantId
    change_id: ChangeId
    act: ToolAct[S, I]
    now: datetime
    record_and_commit: RecordAndCommit
    wait_s: float | None = None
    """As `ChangeRequest.wait_s`."""


_WAITED_OUT = "55P03"  # lock_not_available, which a lock wait past `lock_timeout` raises
_LATE = Receipt("refused", TOOK_TOO_LONG)


class _Spent(Exception):
    """The time the caller gave ran out before a statement: none runs after it."""


def _until(wait_s: float | None) -> float | None:
    """When the caller's time runs out, on the monotonic clock, counted from now."""
    return None if wait_s is None else time.monotonic() + wait_s


@asynccontextmanager
async def _bounded(conn: AsyncConnection, until: float | None) -> AsyncGenerator[None]:
    """Before each statement on ``conn``, set the transaction's `lock_timeout` to what is left
    until ``until``, so no lock is waited for past it, however many the change takes; with
    nothing left, raise `_Spent` before the statement runs."""
    if until is None:
        yield
        return

    def before(_conn: object, cursor: DBAPICursor, *_rest: object) -> None:
        left = until - time.monotonic()
        if left <= 0:
            raise _Spent
        cursor.execute(f"SELECT set_config('lock_timeout', '{math.ceil(left * 1000)}ms', true)")

    sync = conn.sync_connection
    event.listen(sync, "before_cursor_execute", before)
    try:
        yield
    finally:
        event.remove(sync, "before_cursor_execute", before)


def _waited_out(err: DBAPIError) -> Receipt:
    if sql_state(err) != _WAITED_OUT:
        raise err
    return _LATE


async def run_change[S: BaseModel, I: BaseModel](
    engine: AsyncEngine, request: ChangeRequest[S, I], *, declared: Declarations = DECLARED
) -> Receipt:
    """In one transaction, settle whether the target may be read here, lock it and decide
    that again, make the change and journal it. It takes only a tool `declared` holds as it is
    (else `Undeclared`). A target the person may not read writes nothing. A change that would
    leave the target as it is (`ToolAct.unchanged`) changes no target and writes no journal
    row; it still records the call and commits (`record_and_commit`). An act that finds the
    target moved writes a `failed` row and changes nothing. A lock waited for past `wait_s`,
    or a statement with none of it left, rolls it all back; `wait_s` already spent runs
    nothing.

    Only tools the MCP server registers may call this. Every such call passes the tool
    safety check first, and that check is the only decision. A new caller outside
    `daimon.adapters.mcp` must go through that check, or it bypasses approval
    (`test_changes_imports.test_only_the_mcp_server_reaches_the_runner`)."""
    until = _until(request.wait_s)
    if request.wait_s is not None and request.wait_s <= 0:
        return _LATE
    try:
        return await _run(engine, request, declared, until)
    except _Spent:
        return _LATE
    except DBAPIError as err:
        return _waited_out(err)


async def _run[S: BaseModel, I: BaseModel](
    engine: AsyncEngine, request: ChangeRequest[S, I], declared: Declarations, until: float | None
) -> Receipt:
    tool, act, target = request.tool, request.act, request.target
    declared.require(tool)
    undo_how: UndoHow = "none" if tool.op.undo is None else tool.op.undo.how
    entry = Entry(
        request.tenant_id, tool.name, tool.op.code, target, request.actor.person, undo_how,
        request.intent, request.now,
    )  # fmt: skip
    async with engine.begin() as conn, _bounded(conn, until):
        await scope(conn, request.tenant_id)
        if not await act.readable(conn, request.tenant_id, target):
            return Receipt("refused", NOT_FOUND)
        before = await act.capture(conn, request.tenant_id, target)
        if before is None:
            return Receipt("refused", NOT_FOUND)
        same = act.unchanged(before, request.intent)
        if same is not None:
            await request.record_and_commit(conn)
            return Receipt("unchanged", same)
        try:
            async with conn.begin_nested():
                after = await act.apply(conn, request.tenant_id, target, request.intent, before)
        except Changed:
            failed = await record(
                conn, entry, state="failed", before=before, after=None, error="changed_meanwhile"
            )
            return Receipt("failed", CHANGED_MEANWHILE, failed)
        change = await record(conn, entry, state="confirmed", before=before, after=after)
        await request.record_and_commit(conn)
    offered = undo_how == "restore"
    words = f"{act.words(before, after, undone=False)} {UNDO_OFFERED if offered else NO_UNDO}"
    return Receipt("done", words, change, offered)


async def undo_change[S: BaseModel, I: BaseModel](
    engine: AsyncEngine, request: UndoRequest[S, I], *, declared: Declarations = DECLARED
) -> Receipt:
    """Undo a change of `request.tool`'s as the person who made it, where its target can be
    read now; the undo is journaled like any change, and its row is its claim.

    Before any lock, a change that is missing, someone else's, another tool's, or whose target
    the place cannot read now (the same read decision as a read) all get one answer. The
    restore compares the version the change left, not its value, so undoing a later change
    never makes an earlier undo valid again: every write takes a new version. Like
    `run_change`, it takes only a tool `declared` holds as it is (else `Undeclared`), and a
    lock waited for past `wait_s`, or a statement with none of it left, rolls it all back;
    `wait_s` already spent runs nothing.

    Only tools the MCP server registers may call this. Every such call passes the tool
    safety check first, and that check is the only decision. A new caller outside
    `daimon.adapters.mcp` must go through that check, or it bypasses approval
    (`test_changes_imports.test_only_the_mcp_server_reaches_the_runner`)."""
    until = _until(request.wait_s)
    if request.wait_s is not None and request.wait_s <= 0:
        return _LATE
    try:
        return await _undo(engine, request, declared, until)
    except _Spent:
        return _LATE
    except DBAPIError as err:
        return _waited_out(err)


async def _undo[S: BaseModel, I: BaseModel](
    engine: AsyncEngine, request: UndoRequest[S, I], declared: Declarations, until: float | None
) -> Receipt:
    act, tenant_id = request.act, request.tenant_id
    declared.require(request.tool)
    async with engine.begin() as conn, _bounded(conn, until):
        found = await own_row(
            conn, tenant_id, request.change_id, maker=request.actor.person,
            tool=request.tool.name, state=act.state_model,
        )  # fmt: skip
        if found is None or not await act.readable(conn, tenant_id, found.target):
            return _refused(NO_SUCH_CHANGE, act.noun)
        why_not = undo_refusal(found, now=request.now)
        before, after = found.before, found.after
        if why_not is not None or before is None or after is None:
            return _refused(why_not or DID_NOT_HAPPEN, act.noun)
        if await act.capture(conn, tenant_id, found.target) is None:
            return _refused(NO_SUCH_CHANGE, act.noun)
        return await _restore(conn, request, found, before, after)


def _refused(words: str, noun: str) -> Receipt:
    """An undo's refusal, naming the change by the person's word for it."""
    return Receipt("refused", words.format(noun=noun))


async def _restore[S: BaseModel, I: BaseModel](
    conn: AsyncConnection,
    request: UndoRequest[S, I],
    found: JournalRow[S],
    before: S,
    after: S,
) -> Receipt:
    """Claim the undo, put `before` back and settle the claim with what that left, together
    or not at all. An undo that finds the target changed since writes a `failed` row."""
    act, tenant_id = request.act, request.tenant_id
    entry = Entry(
        tenant_id, request.tool.name, found.op, found.target, request.actor.person, "none",
        UndoOf(undoes=found.id), request.now, undoes=found.id,
    )  # fmt: skip
    try:
        async with conn.begin_nested():
            claim = await claim_undo(conn, entry, before=after)
            if claim is None:
                return _refused(ALREADY_UNDONE, act.noun)
            left = await act.restore(conn, tenant_id, found.target, before, after)
            await settle(conn, tenant_id, claim, left)
    except Changed:
        failed = await record(
            conn, entry, state="failed", before=after, after=None, error="changed_since"
        )
        return Receipt("refused", CHANGED_SINCE, failed)
    await request.record_and_commit(conn)
    return Receipt("undone", act.words(after, left, undone=True), claim)
