"""The change journal: one row per change a tool makes for a person, written in the change's
own transaction.

A row says who made the change (`maker`), with which tool and operation, to what (`target`),
what it replaced (`before`), what it left (`after`) and how it is undone (`undo_how`). It is
written after the act and before the commit, so a change that did not commit leaves no row: a
row is a change that happened (`confirmed`) or an attempt that found its target moved and
changed nothing (`failed`). An undo is a change of its own whose `undoes` names the change it
reverses. Its row is its claim: the table's one-undo index lets a change have one undo in any
state but `failed`, so two undos of one change cannot both go ahead.

Rows are the workspace's: every call names the workspace for its transaction (`scope`), and
the table's row rule shows and takes no other. When a person erases their account, their
changes keep their rows with `ERASED_MAKER` as the maker (`forget_maker`), and a row written
for them while the request waits, or after, is written with it by the store's trigger
(`change_journal_maker`, under the workspace's erasure lock), which the data store's migration
puts on this table; its function is in the store's schema, so a database without that schema
has no such trigger (`tests/changes/test_journal_triggers.py`). The table also holds the states
`intended` and `unknown` and columns for an approval and an act outside the database; nothing
here writes them (a notebook's take-down writes `intended`, `daimon.core.notebooks.take_down`).
"""

from __future__ import annotations

import uuid
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Final, Literal

from daimon.core.audience import scope
from daimon.core.extend import UndoHow
from daimon.core.ids import ChangeId, IdentityRef, RecordId, TenantId
from pydantic import BaseModel, ConfigDict
from sqlalchemy import TextClause, text
from sqlalchemy.ext.asyncio import AsyncConnection

ChangeState = Literal["intended", "confirmed", "failed", "unknown"]
"""A row's state, as the table's check allows. `intended` and `unknown` are for an act outside
the database: a notebook's take-down writes `intended`; nothing writes `unknown`."""
Settled = Literal["confirmed", "failed"]
"""The states a change made in the database is written in: it happened, or it found its target
moved and changed nothing."""

UNDO_WINDOW: Final = timedelta(days=30)
"""How long after a change the person who made it may undo it."""

# The answers an undo gives when it puts nothing back. Each names the change by the person's
# word for it, the act's `noun` ("that rename"), filled in with `.format(noun=...)`; none
# names the number the undo tool takes.
NO_SUCH_CHANGE: Final = (
    "I can't undo that {noun} here: it isn't one of your {noun}s that can still be undone from "
    "this place. Ask again in the place where you made it."
)
"""The one answer for a change that is missing, someone else's, another tool's, or whose target
cannot be read where the undo is asked: it confirms nothing about hidden activity."""
ALREADY_UNDONE: Final = "That {noun} was already undone, so there is nothing left to undo."
UNDO_OF_AN_UNDO: Final = (
    "That was an undo, and an undo can't itself be undone. Ask for the {noun} again instead."
)
CANNOT_UNDO: Final = "That {noun} can't be undone, as its reply said. Change it back yourself."
DID_NOT_HAPPEN: Final = "That {noun} didn't go through, so there is nothing to undo."
TOO_OLD: Final = (
    "That {noun} is more than 30 days old, so it can't be undone here. Change it back yourself."
)


class UndoOf(BaseModel):
    """An undo's intent: the change it reverses."""

    model_config = ConfigDict(frozen=True)

    undoes: ChangeId


@dataclass(frozen=True, slots=True)
class Entry[I: BaseModel]:
    """What a journal row says about a change, whatever its outcome."""

    tenant_id: TenantId
    tool: str
    """The tool's name (`ToolDecl.name`): an undo is refused for another tool's change."""
    op: str
    """The operation's code (`OpDecl.code`)."""
    target: RecordId
    maker: IdentityRef
    undo_how: UndoHow
    intent: I
    now: datetime
    undoes: ChangeId | None = None


_INSERT = (
    "INSERT INTO public.change_journal (id, tenant_id, tool, op, target, maker, undo_how, state, "
    "intent, before, after, undoes, error, created_at) VALUES (:i, :t, :tool, :op, :target, "
    ":maker, :how, :state, CAST(:intent AS jsonb), CAST(:before AS jsonb), CAST(:after AS jsonb), "
    ":undoes, :error, :now)"
)
_RECORD = text(_INSERT + " RETURNING id")
# An undo's claim: written only while the change has no undo in a state but failed.
_CLAIM = text(_INSERT + " ON CONFLICT (undoes) WHERE state <> 'failed' DO NOTHING RETURNING id")
_SETTLE = text("UPDATE public.change_journal SET after = CAST(:a AS jsonb) WHERE id = :i")
_FORGET = text("UPDATE public.change_journal SET maker = :erased WHERE maker = :m")

ERASED_MAKER: Final = "an erased account"
"""The maker of a change whose maker erased their account. It is no person's key (it holds no
`:`), so no undo matches it."""


def _json(value: BaseModel | None) -> str | None:
    return None if value is None else value.model_dump_json()


@dataclass(frozen=True, slots=True)
class _Write:
    """One row to write: the change, its state, what it replaced and left, and why it failed."""

    entry: Entry[BaseModel]
    state: Settled
    before: BaseModel | None
    after: BaseModel | None
    error: str | None = None


async def _insert(
    conn: AsyncConnection, statement: TextClause, change: ChangeId, row: _Write
) -> bool:
    """Write ``row`` as change ``change`` with ``statement``, under its workspace; whether the
    statement wrote it."""
    entry = row.entry
    await scope(conn, entry.tenant_id)
    written = await conn.execute(
        statement,
        {
            "i": change,
            "t": entry.tenant_id,
            "tool": entry.tool,
            "op": entry.op,
            "target": str(entry.target),
            "maker": entry.maker.key(),
            "how": entry.undo_how,
            "state": row.state,
            "intent": _json(entry.intent),
            "before": _json(row.before),
            "after": _json(row.after),
            "undoes": entry.undoes,
            "error": row.error,
            "now": entry.now,
        },
    )
    return written.first() is not None


async def record(
    conn: AsyncConnection,
    entry: Entry[BaseModel],
    *,
    state: Settled,
    before: BaseModel | None,
    after: BaseModel | None,
    error: str | None = None,
) -> ChangeId:
    """Journal a change in the transaction that made it; returns the row's id."""
    change = ChangeId(uuid.uuid4())
    await _insert(conn, _RECORD, change, _Write(entry, state, before, after, error))
    return change


async def claim_undo(
    conn: AsyncConnection, entry: Entry[BaseModel], *, before: BaseModel
) -> ChangeId | None:
    """Claim the undo of `entry.undoes`: its row, confirmed, with what it found and nothing
    yet for what it left (`settle`). None when the change has an undo already, in any state
    but failed: the caller must then not make its act."""
    change = ChangeId(uuid.uuid4())
    claimed = await _insert(conn, _CLAIM, change, _Write(entry, "confirmed", before, None))
    return change if claimed else None


async def settle(
    conn: AsyncConnection, tenant_id: TenantId, change_id: ChangeId, after: BaseModel
) -> None:
    """Write what a claimed undo left, in the transaction that claimed it."""
    await scope(conn, tenant_id)
    await conn.execute(_SETTLE, {"a": _json(after), "i": change_id})


@dataclass(frozen=True, slots=True)
class JournalRow[S: BaseModel]:
    """A change of one tool as the journal holds it, with what it replaced and what it left
    read as that tool's act's state."""

    id: ChangeId
    op: str
    target: RecordId
    undo_how: UndoHow
    state: ChangeState
    before: S | None
    after: S | None
    undoes: ChangeId | None
    created_at: datetime
    undone: bool
    """Whether an undo of it, in any state but failed, holds its claim."""


class _Row(BaseModel):
    model_config = ConfigDict(frozen=True)

    id: ChangeId
    op: str
    target: RecordId
    undo_how: UndoHow
    state: ChangeState
    before: str | None
    after: str | None
    undoes: ChangeId | None
    created_at: datetime
    undone: bool


_OWN = text(
    "SELECT j.id, j.op, j.target, j.undo_how, j.state, j.before::text AS before, "
    "j.after::text AS after, j.undoes, j.created_at, EXISTS (SELECT 1 FROM public.change_journal u "
    "WHERE u.undoes = j.id AND u.state <> 'failed') AS undone FROM public.change_journal j "
    "WHERE j.id = :i AND j.maker = :m AND j.tool = :tool"
)


async def own_row[S: BaseModel](
    conn: AsyncConnection,
    tenant_id: TenantId,
    change_id: ChangeId,
    *,
    maker: IdentityRef,
    tool: str,
    state: type[S],
) -> JournalRow[S] | None:
    """The change if `maker` made it with `tool` in this workspace, its `before` and `after`
    read as `state`; None otherwise. One query, whether the change is missing, someone else's
    or another tool's."""
    await scope(conn, tenant_id)
    found = (await conn.execute(_OWN, {"i": change_id, "m": maker.key(), "tool": tool})).first()
    if found is None:
        return None
    row = _Row.model_validate(found, from_attributes=True)
    return JournalRow(
        row.id,
        row.op,
        row.target,
        row.undo_how,
        row.state,
        None if row.before is None else state.model_validate_json(row.before),
        None if row.after is None else state.model_validate_json(row.after),
        row.undoes,
        row.created_at,
        row.undone,
    )


def undo_refusal(found: JournalRow[BaseModel], *, now: datetime) -> str | None:
    """Why the person who made a change may not undo it now, in plain words with the change's
    `{noun}` still to fill in; None when they may."""
    if found.undoes is not None:
        return UNDO_OF_AN_UNDO
    if found.undo_how == "none":
        return CANNOT_UNDO
    if found.state != "confirmed" or found.before is None or found.after is None:
        return DID_NOT_HAPPEN
    if now - found.created_at > UNDO_WINDOW:
        return TOO_OLD
    if found.undone:
        return ALREADY_UNDONE
    return None


async def forget_maker(conn: AsyncConnection, tenant_id: TenantId, maker: str) -> int:
    """Put `ERASED_MAKER` in place of the person whose key is ``maker`` on the workspace's
    changes, once they erased their account; how many rows. The caller has taken and let go
    the workspace's erasure lock first (`daimon.data.sources.erased`), so every row written
    for them before their request has committed, and every later one is written with
    `ERASED_MAKER`."""
    await scope(conn, tenant_id)
    done = await conn.execute(_FORGET, {"erased": ERASED_MAKER, "m": maker})
    return done.rowcount
