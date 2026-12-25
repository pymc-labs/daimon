"""Build the runner a process uses, or none while GitHub reviews are off."""

from __future__ import annotations

import anthropic
import httpx
from daimon.core.config import Settings
from daimon.core.github_reviews.runner import ReviewRunner
from daimon.core.github_reviews.workers import ClaudeWorker, NeonWorker, Worker
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker


def build_runner(
    client: anthropic.AsyncAnthropic,
    sm: async_sessionmaker[AsyncSession],
    settings: Settings,
    http: httpx.AsyncClient,
) -> ReviewRunner | None:
    app = settings.github_app
    if not settings.github_reviews.on or app.app_id is None or app.private_key is None:
        return None
    reviewer = ClaudeWorker(client, sm, settings)
    answerer: Worker = reviewer
    if settings.gemini.api_key is not None:
        # The provider's SDK is loaded only where it is used.
        from mux.drivers.gemini import configured_transport

        transport = configured_transport(api_key=settings.gemini.api_key.get_secret_value())
        answerer = NeonWorker(transport, sm, settings)
    return ReviewRunner(sm, settings, http, reviewer, answerer)
