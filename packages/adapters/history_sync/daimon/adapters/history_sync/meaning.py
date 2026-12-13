"""The meaning vectors of a workspace's search windows, computed on a path of their own.

Only while `DAIMON_HISTORY_SEARCH__EMBEDDINGS_KEY` is set and the workspace's history search
is Report only or On: the text of each window built without a vector (its room's name, then
its messages, cut at the client's `MAX_CHARS`) goes to the embeddings provider
(`daimon.core.history_meaning`), in batches, newest first. A pass for a workspace sends at
most a cap of windows and stops starting batches at its time limit, or when the worker is
told to stop; it holds the source's meaning lock (`store.Vectors`), never its copy lock, so
copying this workspace and the others goes on while the provider is waited for. A window
built again after an edit, a deletion or an erasure has lost its vector with its old text,
so it is sent again as it is now.

When the provider refuses a batch for its text (`EmbeddingsFailed.about_text`), its
windows are sent once more one by one. Where some of them get a vector, each one the
provider refuses on its own is marked (`Vectors.refuse`), logged, and not sent again until
its text changes. Where none does, nothing is marked and the pass stops, as for a refusal
that is not about the text (a wrong key, for one): a provider that refuses everything never
marks the whole copy. So one refused window delays nothing past one pass, except when it is
the only window waiting: then it is asked for once a pass until others join it. The
provider's limits (`EmbeddingsBusy`) end the pass; the rest wait for the next one.
"""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable, Sequence
from dataclasses import dataclass
from typing import Literal

import structlog
from daimon.adapters.history_sync.store import Unembedded, Vectors
from daimon.core.history_meaning import Embedder, EmbeddingsBusy, EmbeddingsFailed

log = structlog.get_logger(__name__)

Why = Literal["busy", "failed", "time", "stopped"]


@dataclass(frozen=True, slots=True)
class Embedded:
    windows: int
    """Windows given a vector this pass."""
    refused: int = 0
    """Windows whose text the provider refused on its own, marked so they are not sent again."""
    stopped: Why | None = None
    """Why it stopped before the backlog or the cap ran out."""


class _Stop(Exception):
    def __init__(self, why: Why) -> None:
        self.why: Why = why


async def embed_windows(
    vectors: Vectors,
    embedder: Embedder,
    *,
    batch: int,
    cap: int,
    seconds: float,
    stop: asyncio.Event,
    clock: Callable[[], float] | None = None,
) -> Embedded:
    """Vectors for up to `cap` windows without one, `batch` to a request, for at most
    `seconds`; checks `stop` between batches and gives up a request it interrupts."""
    now = clock or asyncio.get_running_loop().time
    deadline = now() + seconds
    done = written = refused = 0

    async def ask(texts: Sequence[str]) -> list[list[float]]:
        left = deadline - now()
        if stop.is_set():
            raise _Stop("stopped")
        if left <= 0:
            raise _Stop("time")
        return await _until(stop, embedder.many(texts), left)

    try:
        while done < cap:
            rows = await vectors.unembedded(min(batch, cap - done))
            if not rows:
                break
            marked = 0
            try:
                found = await ask([r.body for r in rows])
                landed = await vectors.put_vectors(list(zip(rows, found, strict=True)))
            except EmbeddingsFailed as error:
                if not error.about_text or len(rows) == 1:
                    raise
                landed, marked = await _one_by_one(vectors, rows, ask)
            done, written, refused = done + len(rows), written + landed, refused + marked
            if len(rows) < min(batch, cap) or not landed + marked:
                break
    except (_Stop, EmbeddingsBusy, EmbeddingsFailed) as error:
        why: Why = (
            error.why
            if isinstance(error, _Stop)
            else "busy"
            if isinstance(error, EmbeddingsBusy)
            else "failed"
        )
        log.warning(
            "history_sync.embed_stopped",
            tenant_id=str(vectors.tenant_id),
            why=why,
            written=written,
            refused=refused,
        )
        return Embedded(written, refused, why)
    return Embedded(written, refused)


async def _one_by_one(
    vectors: Vectors,
    rows: Sequence[Unembedded],
    ask: Callable[[Sequence[str]], Awaitable[list[list[float]]]],
) -> tuple[int, int]:
    """After a batch was refused for its text: each window alone, once; (vectors written,
    windows marked). The ones refused alone are marked only when another got a vector;
    otherwise the last refusal is raised and nothing is marked."""
    landed = got = 0
    alone: list[Unembedded] = []
    failure: EmbeddingsFailed | None = None
    for row in rows:
        try:
            (found,) = await ask([row.body])
        except EmbeddingsFailed as error:
            if not error.about_text:
                raise
            alone.append(row)
            failure = error
            continue
        got += 1
        landed += await vectors.put_vectors([(row, found)])
    if failure is not None and not got:
        raise failure
    marked = 0
    for row in alone:
        marked += await vectors.refuse(row)
        log.warning(
            "history_sync.embed_refused", tenant_id=str(vectors.tenant_id), window=str(row.id)
        )
    return landed, marked


async def _until[T](stop: asyncio.Event, work: Awaitable[T], seconds: float) -> T:
    """`work`'s result, unless `stop` is set or `seconds` pass first (`_Stop`)."""
    task = asyncio.ensure_future(work)
    halt = asyncio.ensure_future(stop.wait())
    try:
        done, _ = await asyncio.wait({task, halt}, timeout=seconds, return_when="FIRST_COMPLETED")
    finally:
        for pending in (task, halt):
            pending.cancel()
        await asyncio.gather(task, halt, return_exceptions=True)
    if task in done:
        return task.result()
    raise _Stop("stopped" if halt in done else "time")
