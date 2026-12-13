"""The history tools' connections for one MCP application, owned by its lifespan.

The `reader` login's engine, and the HTTP client shared by checks with Discord and the
embeddings provider's search-words client (`embedder`), open on first use, inside the
serving loop (the app factory runs before it exists). The application's lifespan closes them
at shutdown (`close`) and forgets them, so a later lifespan opens new ones.
Discord's waits for each bot (`Waits`) live here too, one table per application.
"""

from __future__ import annotations

from typing import Final

import httpx
from daimon.core.history_meaning import Embedder
from sqlalchemy.ext.asyncio import AsyncEngine, create_async_engine

WAITS_KEPT: Final = 1024
"""Most channel waits kept at once; past it, a bot's channel waits fold into one wait for
all its channels, until the latest of them."""


class Waits:
    """Until when (monotonic seconds) Discord asked a bot to wait: by a digest of its token,
    and a channel id or `*` for every channel. Expired waits go on each use; an active one
    is never dropped, only folded into its bot's wait for every channel."""

    def __init__(self, kept: int = WAITS_KEPT) -> None:
        self._kept = kept
        self._until: dict[tuple[str, str], float] = {}

    def __len__(self) -> int:
        return len(self._until)

    def until(self, bot: str, channel: str, now: float) -> float:
        """When the wait for `channel` of `bot` ends: its own or its bot's, whichever is
        later; `now` or earlier when there is none."""
        self._prune(now)
        return max(self._until.get((bot, "*"), 0.0), self._until.get((bot, channel), 0.0))

    def hold(self, bot: str, channel: str, until: float, now: float) -> None:
        """Keep a wait for `channel` (or `*`) of `bot` until `until`."""
        self._prune(now)
        key = (bot, channel)
        self._until[key] = max(self._until.get(key, 0.0), until)
        if len(self._until) > self._kept:
            self._fold()

    def clear(self) -> None:
        self._until.clear()

    def _prune(self, now: float) -> None:
        for key in [k for k, until in self._until.items() if until <= now]:
            del self._until[key]

    def _fold(self) -> None:
        """Each bot's waits become one wait for all its channels, until the latest."""
        folded: dict[tuple[str, str], float] = {}
        for (bot, _), until in self._until.items():
            key = (bot, "*")
            folded[key] = max(folded.get(key, 0.0), until)
        self._until = folded


class HistoryConnections:
    """The `reader` login's engines, the HTTP client of the checks with Discord and of the
    embeddings provider, and that provider's client."""

    def __init__(self) -> None:
        self._engines: dict[str, AsyncEngine] = {}
        self._client: httpx.AsyncClient | None = None
        self._embedder: tuple[str, httpx.AsyncClient, Embedder] | None = None
        self.waits = Waits()

    def engine(self, url: str) -> AsyncEngine:
        """The engine for `url`, an asyncpg URL (`config.asyncpg_url`). Its errors never carry
        the values bound to a statement: those are people's words."""
        engine = self._engines.get(url)
        if engine is None:
            engine = create_async_engine(url, pool_size=2, max_overflow=2, hide_parameters=True)
            self._engines[url] = engine
        return engine

    def client(self) -> httpx.AsyncClient:
        """The one HTTP client for checks with Discord."""
        if self._client is None or self._client.is_closed:
            self._client = httpx.AsyncClient(timeout=httpx.Timeout(5.0))
        return self._client

    def embedder(self, key: str) -> Embedder:
        """The embeddings provider's client for search words, on the shared HTTP client."""
        client = self.client()
        if self._embedder is None or self._embedder[:2] != (key, client):
            self._embedder = (key, client, Embedder(key, client=client, attempts=1))
        return self._embedder[2]

    async def close(self) -> None:
        """Close the client and dispose of the engines, and forget them, the embeddings
        client and the waits."""
        client, engines = self._client, list(self._engines.values())
        self._client = None
        self._embedder = None
        self._engines.clear()
        self.waits.clear()
        try:
            if client is not None:
                await client.aclose()
        finally:
            for engine in engines:
                await engine.dispose()


__all__ = ["WAITS_KEPT", "HistoryConnections", "Waits"]
