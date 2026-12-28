"""Build the runner a process uses, including recovery when reviews are off."""

from __future__ import annotations

import os
from collections.abc import Mapping

import httpx
from daimon.core.config import Settings
from daimon.core.github_reviews.runner import ReviewRunner
from daimon.core.github_reviews.workers import NeonWorker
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
    if app.app_id is None or app.private_key is None:
        return None
    # The key chat turns on Gemini use; the scheduler has no other.
    key = environ.get(DEFAULT_KEY_ENV[INLINE_REUSE.provider], "").strip()

    def worker() -> NeonWorker:
        if not key:
            return NeonWorker(None, None)
        # An idle deployment does not load the provider SDK.
        from mux.drivers.gemini import configured_completions, configured_transport

        return NeonWorker(
            configured_transport(api_key=key),
            configured_completions(api_key=key, timeout_s=settings.github_reviews.max_minutes * 60),
        )

    if not settings.github_reviews.on:
        return ReviewRunner(sm, settings, http, NeonWorker(None, None), worker_factory=worker)
    return ReviewRunner(sm, settings, http, worker())
