"""Build the runner a process uses, or none while GitHub reviews are off."""

from __future__ import annotations

import os
from collections.abc import Mapping

import httpx
from daimon.core.config import Settings
from daimon.core.github_reviews.runner import ReviewRunner
from daimon.core.github_reviews.workers import DeepSeekWorker, NeonWorker, Worker
from daimon.core.provider_keys import DEFAULT_KEY_ENV
from mux.profiles import INLINE_REUSE
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker


def build_runner(
    sm: async_sessionmaker[AsyncSession],
    settings: Settings,
    http: httpx.AsyncClient,
    environ: Mapping[str, str] = os.environ,
) -> ReviewRunner | None:
    app = settings.github_app
    if not settings.github_reviews.on or app.app_id is None or app.private_key is None:
        return None
    reviewer = DeepSeekWorker(sm, settings, http, environ)
    answerer: Worker = reviewer
    # The key chat turns on Gemini use; the scheduler has no other.
    if key := environ.get(DEFAULT_KEY_ENV[INLINE_REUSE.provider], "").strip():
        # The provider's SDK is loaded only where it is used.
        from mux.drivers.gemini import configured_transport

        transport = configured_transport(api_key=key)
        answerer = NeonWorker(transport, sm, settings)
    return ReviewRunner(sm, settings, http, reviewer, answerer)
