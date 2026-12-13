"""Meaning vectors for the history store's search: one provider route, behind one key.

What is sent, and by whom, only while `DAIMON_HISTORY_SEARCH__EMBEDDINGS_KEY` is set, and
only for a workspace whose history search is Report only or On:

- The copy worker sends the text of each search window of the rooms it copies: the room's
  name, then its messages of a two-hour bucket, with the names of their attached files,
  cut at `MAX_CHARS` characters. It sends a window once when it is built, and again each
  time an edit, a deletion or an erasure rebuilds it.
- The history tools send the words of each search, as the person wrote them; the tools
  run only while history search is On.

Both go to OpenRouter's embeddings endpoint (`URL`) for the model `MODEL`, and to nowhere
else. Without the key, or with history search Off, nothing is sent, even while Spaces keeps
the copy: search ranks by words alone and says nothing about it.

A vector is the model's first `DIMENSIONS` numbers, scaled back to length one.
"""

from __future__ import annotations

import asyncio
import math
from collections.abc import Awaitable, Callable, Sequence
from typing import Final, cast

import httpx
import structlog

log = structlog.get_logger(__name__)

URL: Final = "https://openrouter.ai/api/v1/embeddings"
MODEL: Final = "perplexity/pplx-embed-v1-0.6b"
DIMENSIONS: Final = 384
MAX_CHARS: Final = 8000
"""A text past this is cut before it is sent."""
QUERY_SECONDS: Final = 3.0
"""Most time a search waits for its query's vector before it ranks by words alone."""


class EmbeddingsBusy(Exception):
    """The provider asked to wait, or kept failing, through every try: try again later."""


class EmbeddingsFailed(Exception):
    """The provider refused the request or answered with something that is not vectors.
    `about_text`: it refused the texts sent (400, 413 or 422), not the key or the route."""

    def __init__(self, message: str, *, about_text: bool = False) -> None:
        super().__init__(message)
        self.about_text = about_text


TEXT_REFUSALS: Final = frozenset({400, 413, 422})
"""The provider's answers that refuse the texts sent rather than the request."""


Sleep = Callable[[float], Awaitable[None]]


class Embedder:
    """The provider's vectors for texts, in one request per batch.

    A rate limit (429) or a provider error (5xx, or no answer) is tried again after a wait:
    the provider's `Retry-After` when it gives one, else `backoff` seconds doubling each
    time, never more than `max_wait`; after `attempts` tries it raises `EmbeddingsBusy`."""

    def __init__(
        self,
        key: str,
        *,
        client: httpx.AsyncClient,
        attempts: int = 4,
        backoff: float = 1.0,
        max_wait: float = 30.0,
        sleep: Sleep = asyncio.sleep,
    ) -> None:
        self._key = key
        self._client = client
        self._attempts = max(1, attempts)
        self._backoff = backoff
        self._max_wait = max_wait
        self._sleep = sleep

    async def many(self, texts: Sequence[str], *, attempts: int | None = None) -> list[list[float]]:
        """One vector per text, in order, in at most `attempts` tries (the client's own
        number when None)."""
        if not texts:
            return []
        body = {"model": MODEL, "input": [t[:MAX_CHARS] for t in texts]}
        wait = self._backoff
        tries = self._attempts if attempts is None else max(1, attempts)
        for attempt in range(1, tries + 1):
            try:
                response = await self._client.post(
                    URL, json=body, headers={"Authorization": f"Bearer {self._key}"}
                )
            except httpx.HTTPError:
                response = None
            if response is not None and response.status_code == 200:
                return _vectors(response, len(texts))
            if response is not None and response.status_code != 429 and response.status_code < 500:
                raise EmbeddingsFailed(
                    f"the provider refused the request ({response.status_code})",
                    about_text=response.status_code in TEXT_REFUSALS,
                )
            if attempt == tries:
                break
            await self._sleep(min(self._max_wait, _retry_after(response) or wait))
            wait *= 2
        raise EmbeddingsBusy("the provider asked to wait, or kept failing")

    async def query(self, words: str) -> list[float] | None:
        """The vector of a search's words, in one try, or None (logged) when the provider
        does not give one in time; the search then ranks by words alone."""
        if not words.strip():
            return None
        try:
            async with asyncio.timeout(QUERY_SECONDS):
                return (await self.many([words], attempts=1))[0]
        except (TimeoutError, EmbeddingsBusy, EmbeddingsFailed) as error:
            log.warning("history_meaning.query_failed", err_type=type(error).__name__)
            return None


def _retry_after(response: httpx.Response | None) -> float | None:
    if response is None:
        return None
    try:
        seconds = float(response.headers.get("Retry-After", ""))
    except ValueError:
        return None
    return seconds if seconds >= 0 else None


def _vectors(response: httpx.Response, count: int) -> list[list[float]]:
    """The answer's vectors in input order, each cut to `DIMENSIONS` and scaled to one.

    Each row names the input it belongs to (`index`). The answer has exactly `count` rows,
    each index is an `int` (not a bool, not a float), and together they are 0..count-1, each
    once; all of that is checked before any vector is placed, and any failure fails the whole
    answer, since a duplicate, a gap or a stray index would pair a vector with another text."""
    try:
        rows = cast(list[dict[str, object]], response.json()["data"])
        indices = [row["index"] for row in rows]
        embeddings = [row["embedding"] for row in rows]
    except (ValueError, KeyError, TypeError) as error:
        raise EmbeddingsFailed("the provider's answer holds no vectors") from error
    if (
        len(rows) != count
        or any(type(i) is not int for i in indices)
        or sorted(cast(list[int], indices)) != list(range(count))
    ):
        raise EmbeddingsFailed("the provider's answer does not name each text once")
    by_index = dict(zip(cast(list[int], indices), embeddings, strict=True))
    try:
        return [_unit(cast(list[float], by_index[i])) for i in range(count)]
    except (ValueError, TypeError) as error:
        raise EmbeddingsFailed("the provider's answer holds no vectors") from error


def _unit(numbers: Sequence[float]) -> list[float]:
    head = [float(x) for x in numbers[:DIMENSIONS]]
    if len(head) != DIMENSIONS:
        raise EmbeddingsFailed("a vector is too short")
    length = math.sqrt(sum(x * x for x in head))
    if not math.isfinite(length) or length == 0:
        raise EmbeddingsFailed("a vector has no direction")
    return [x / length for x in head]


__all__ = [
    "DIMENSIONS",
    "MAX_CHARS",
    "MODEL",
    "URL",
    "Embedder",
    "EmbeddingsBusy",
    "EmbeddingsFailed",
]
