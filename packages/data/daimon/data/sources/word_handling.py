"""Change how a server's words are matched: what `daimon sources word-handling` does and prints.

A chunk's stored words (`data.chunks.tsv`) are built by the word handling it carries:
`stemmed`, English word stems with no stop words, so "deploy" finds "deployed" (the default),
or `plain`, the words as written. A source names the handling its new chunks take and the
generation of the last command that set it (`word_handling_gen`).

The command sets both in one transaction, holding the source's work row and then its row, so
a chunk being written commits before the change or takes the new handling. Then it rewrites the
source's chunks whose handling differs, `BATCH` at a time by id, each batch its own transaction
behind the work row; their stored words follow. Before each batch it reads the source
`FOR SHARE` and writes only while the source still names this command's handling and
generation; otherwise a newer command set it since, and this one stops without writing, so
only the newest finishes. Search is right
throughout, since each chunk is matched by the handling it carries, and the same command run
again finishes one that stopped part way. It changes no word, so it takes no lease and needs
no copy to stop, and it never reads Server history. While chunks are left to rewrite, `status`
says so (`SearchPart`).
"""

from __future__ import annotations

from collections.abc import Awaitable, Callable, Sequence
from dataclasses import dataclass
from enum import StrEnum
from typing import Final

from daimon.core.audience import scope
from daimon.core.data_store.query import first_row
from daimon.core.errors import DaimonError
from daimon.core.ids import SourceId, TenantId
from daimon.data.sources import words
from daimon.data.sources.batches import BatchStopped, deadlock_retried
from daimon.data.sources.status import find_source
from daimon.data.status import Context, Line, Slot
from pydantic import BaseModel, ConfigDict
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine


class WordHandling(StrEnum):
    """How a chunk's words are matched, as `data.sources` and `data.chunks` store it."""

    STEMMED = "stemmed"
    """By English stem, with no stop words: "deploy" finds "deployed"."""
    PLAIN = "plain"
    """Only as written."""


type Hook = Callable[[str], Awaitable[None]]
"""Called at a named point: "word_handling:set" (the source names the new handling, nothing
rewritten) and "word_handling:batch" (a batch committed). Tests hold or kill a command there."""

#: How many chunks one transaction rewrites.
BATCH: Final = 2000

#: The source's work row first, as every command that writes the source's row takes it: a
#: copy's write holds it from its first statement, so a change waits for a write in progress.
#: The chat process's marks hold it FOR KEY SHARE, which this lets through.
_HOLD_WORK = "SELECT 1 FROM data.source_work WHERE source_id = :s FOR NO KEY UPDATE"
_SET = (
    "UPDATE data.sources SET word_handling = :h, word_handling_gen = word_handling_gen + 1 "
    "WHERE id = :s RETURNING word_handling_gen AS gen"
)
_LEFT = "SELECT count(*) AS n FROM data.chunks WHERE source_id = :s AND word_handling <> :h"
_STILL = (
    "SELECT word_handling = :h AND word_handling_gen = :g AS still FROM data.sources "
    "WHERE id = :s FOR SHARE"
)
#: The source's handling and how many of its chunks carry another: a change still under way.
_CHANGING = (
    "SELECT s.word_handling AS handling, count(*) AS n FROM data.sources s "
    "JOIN data.chunks c ON c.source_id = s.id AND c.word_handling <> s.word_handling "
    "WHERE s.id = :s GROUP BY s.word_handling"
)
#: A batch locks its chunks in id order, as a scrub's batch does (`clear_named`), so the two
#: never wait on each other in a circle.
_BATCH = """UPDATE data.chunks SET word_handling = :h WHERE id IN (
  SELECT id FROM data.chunks WHERE source_id = :s AND word_handling <> :h
   ORDER BY id LIMIT :n FOR NO KEY UPDATE)"""


class WordHandlingStopped(DaimonError):
    """A newer word handling command set the server's handling while this one ran: it stopped
    without writing more. The message is the line the operator reads."""


class _Gen(BaseModel):
    model_config = ConfigDict(frozen=True)

    gen: int


class _Left(BaseModel):
    model_config = ConfigDict(frozen=True)

    n: int


class _Changing(BaseModel):
    model_config = ConfigDict(frozen=True)

    handling: WordHandling
    n: int


class _Still(BaseModel):
    model_config = ConfigDict(frozen=True)

    still: bool


async def _no_hook(point: str) -> None:
    del point


async def rewrite_words(
    store: AsyncEngine,
    tenant: TenantId,
    source: SourceId,
    handling: WordHandling,
    told: Callable[[int], None],
    hook: Hook = _no_hook,
) -> int | None:
    """Set the source's handling, tell ``told`` how many chunks it will rewrite, and rewrite
    them; how many were rewritten, or None when a newer command took over first. Each batch
    is one transaction, tried again when Postgres aborts it as a deadlock (`deadlock_retried`):
    an aborted one rolls back whole, so running the command again continues the rewrite."""
    async with store.begin() as conn:
        await scope(conn, tenant)
        await conn.execute(text(_HOLD_WORK), {"s": source})
        made = await first_row(conn, _Gen, _SET, {"s": source, "h": handling.value})
        left = await first_row(conn, _Left, _LEFT, {"s": source, "h": handling.value})
    if made is None or left is None:
        raise LookupError(f"source {source} is gone")
    told(left.n)
    await hook("word_handling:set")
    args = {"s": source, "h": handling.value, "g": made.gen}

    async def batch() -> int | None:
        """One batch, one transaction: how many chunks it rewrote, or None when a newer
        command took over."""
        async with store.begin() as conn:
            await scope(conn, tenant)
            await conn.execute(text(_HOLD_WORK), args)
            held = await first_row(conn, _Still, _STILL, args)
            if held is None or not held.still:
                return None
            return (await conn.execute(text(_BATCH), {**args, "n": BATCH})).rowcount

    rewritten = 0
    while True:
        done = await deadlock_retried(batch)
        if done is None:
            return None
        if done == 0:
            return rewritten
        rewritten += done
        await hook("word_handling:batch")


async def change_word_handling(
    store: AsyncEngine,
    tenant: TenantId,
    guild: str,
    handling: WordHandling,
    *,
    say: Callable[[str], None],
    hook: Hook = _no_hook,
) -> list[str]:
    """Match the server's words by ``handling`` from now on, its stored chunks included.
    ``say`` tells the operator how many chunks it will rewrite before it starts.
    ``WordHandlingStopped`` when a newer command took over."""
    found = await find_source(store, tenant, guild)
    if found is None:
        return words.not_copying(guild)

    def told(left: int) -> None:
        say(words.word_handling_will(guild, handling, left))

    try:
        rewritten = await rewrite_words(store, tenant, found.id, handling, told, hook)
    except BatchStopped as stopped:
        raise WordHandlingStopped(words.word_handling_clashed(guild, handling)) from stopped
    if rewritten is None:
        raise WordHandlingStopped(words.word_handling_stopped(guild))
    return words.word_handling_done(guild, handling, rewritten)


@dataclass(frozen=True, slots=True)
class SearchPart:
    """A change of word handling under way: how many chunks are left to rewrite
    (`search.word_handling`)."""

    slot: Slot = "search"

    async def lines(self, at: Context) -> Sequence[Line]:
        left = await first_row(at.conn, _Changing, _CHANGING, {"s": at.source})
        if left is None:
            return ()
        text = words.word_handling_left(left.handling, left.n)
        return (Line("search.word_handling", "waiting", text),)
