"""What a deployment without a Gemini key says when it is asked for a review."""

from __future__ import annotations

import asyncio
import uuid
from datetime import UTC, datetime, timedelta
from decimal import Decimal

import httpx
import pytest
from daimon.core.config import (
    AnthropicSettings,
    DatabaseSettings,
    GithubAppSettings,
    GithubReviewsSettings,
    Settings,
)
from daimon.core.github_reviews.build import build_runner
from daimon.core.github_reviews.workers import NeonWorker, NotStarted, Order
from pydantic import PostgresDsn, SecretStr
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker


@pytest.mark.parametrize(
    ("environ", "ready"),
    [({"DAIMON_CHANNEL_GEMINI_KEY": "k"}, True), ({}, False)],
    ids=["the key chat turns use", "no Gemini key"],
)
async def test_the_worker_uses_the_key_chat_turns_use(environ: dict[str, str], ready: bool) -> None:
    settings = Settings(
        database=DatabaseSettings(url=PostgresDsn("postgresql+asyncpg://u:p@h/d")),
        anthropic=AnthropicSettings(api_key=SecretStr("unused")),
        github_app=GithubAppSettings(app_id="1", private_key=SecretStr("pem")),
        github_reviews=GithubReviewsSettings(workspace_id=uuid.uuid4(), owners=("acme",)),
    )
    async with httpx.AsyncClient() as http:
        runner = build_runner(async_sessionmaker[AsyncSession](), settings, http, environ)
    assert runner is not None, "reviews are on"
    assert isinstance(runner.worker, NeonWorker)
    assert (runner.worker.transport is not None) is ready
    if ready:
        assert runner.worker.completions is not None
        assert vars(runner.worker.completions)["_timeout_s"] == (
            settings.github_reviews.max_minutes * 60
        )
    if not ready:
        order = Order(
            ask_id=uuid.uuid4(),
            tenant_id=uuid.uuid4(),
            step="review",
            prompt="",
            files=None,
            max_usd=Decimal(5),
            deadline=datetime.now(UTC) + timedelta(minutes=1),
            stop=asyncio.Event(),
        )
        with pytest.raises(NotStarted) as raised:
            await runner.worker.run(order)
        assert not raised.value.later, "an admin has to set the key first"


@pytest.mark.parametrize(
    "reviews", [GithubReviewsSettings(), GithubReviewsSettings(owners=("acme",))]
)
async def test_removed_review_setup_still_builds_recovery(reviews: GithubReviewsSettings) -> None:
    settings = Settings(
        database=DatabaseSettings(url=PostgresDsn("postgresql+asyncpg://u:p@h/d")),
        anthropic=AnthropicSettings(api_key=SecretStr("unused")),
        github_app=GithubAppSettings(app_id="1", private_key=SecretStr("pem")),
        github_reviews=reviews,
    )
    async with httpx.AsyncClient() as http:
        assert build_runner(async_sessionmaker[AsyncSession](), settings, http, {}) is not None


async def test_off_reviews_defer_gemini_setup_until_recovery() -> None:
    settings = Settings(
        database=DatabaseSettings(url=PostgresDsn("postgresql+asyncpg://u:p@h/d")),
        anthropic=AnthropicSettings(api_key=SecretStr("unused")),
        github_app=GithubAppSettings(app_id="1", private_key=SecretStr("pem")),
        github_reviews=GithubReviewsSettings(),
    )
    async with httpx.AsyncClient() as http:
        runner = build_runner(
            async_sessionmaker[AsyncSession](), settings, http, {"DAIMON_CHANNEL_GEMINI_KEY": "k"}
        )
    assert runner is not None and isinstance(runner.worker, NeonWorker)
    assert runner.worker.transport is None and runner.worker.completions is None


def test_review_owner_and_exclusion_lists_are_normalized() -> None:
    reviews = GithubReviewsSettings.model_validate(
        {"workspace_id": uuid.uuid4(), "owners": (" Acme ",), "excluded_repos": ["Acme/Secret"]}
    )
    assert reviews.owners == ("acme",)
    assert reviews.excluded_repos == ("acme/secret",)
    assert reviews.takes("ACME/model") and not reviews.takes("acme/secret")
