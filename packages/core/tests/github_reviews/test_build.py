"""Which model reviews and which answers, from what a deployment sets."""

from __future__ import annotations

import uuid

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
from daimon.core.github_reviews.workers import DeepSeekWorker, NeonWorker
from pydantic import PostgresDsn, SecretStr
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker


@pytest.mark.parametrize(
    ("environ", "answers"),
    [({"DAIMON_CHANNEL_GEMINI_KEY": "k"}, NeonWorker), ({}, DeepSeekWorker)],
    ids=["the key chat turns use", "no Gemini key"],
)
async def test_gemini_answers_with_the_key_chat_turns_use(
    environ: dict[str, str], answers: type
) -> None:
    settings = Settings(
        database=DatabaseSettings(url=PostgresDsn("postgresql+asyncpg://u:p@h/d")),
        anthropic=AnthropicSettings(api_key=SecretStr("unused")),
        github_app=GithubAppSettings(app_id="1", private_key=SecretStr("pem")),
        github_reviews=GithubReviewsSettings(workspace_id=uuid.uuid4(), owners=("acme",)),
    )
    async with httpx.AsyncClient() as http:
        runner = build_runner(async_sessionmaker[AsyncSession](), settings, http, environ)
    assert runner is not None, "reviews are on"
    assert isinstance(runner.reviewer, DeepSeekWorker)
    assert isinstance(runner.answerer, answers)
