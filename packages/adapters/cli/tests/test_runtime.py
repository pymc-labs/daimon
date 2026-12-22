from __future__ import annotations

import os

import pytest
from anthropic import AsyncAnthropic
from daimon.adapters.cli.runtime import CliRuntime, build_runtime
from daimon.core.config import Settings
from daimon.core.db import DatabaseRole
from sqlalchemy import text


@pytest.mark.asyncio
@pytest.mark.parametrize(("role", "timeout"), [("app", "1min"), ("migrate", "0")])
async def test_build_runtime_yields_wired_bundle_and_disposes_engine(
    monkeypatch: pytest.MonkeyPatch,
    role: DatabaseRole,
    timeout: str,
) -> None:
    url = os.environ["DAIMON_DATABASE__TEST_URL"]
    monkeypatch.setenv("DAIMON_DATABASE__URL", url)
    monkeypatch.setenv("DAIMON_ANTHROPIC__API_KEY", "sk-test-not-real")
    monkeypatch.setenv("DAIMON_DATABASE__APPLY_ROLE_TIMEOUTS", "true")
    settings = Settings()  # pyright: ignore[reportCallIssue]
    runtime = build_runtime(settings) if role == "app" else build_runtime(settings, role=role)
    async with runtime as rt:
        assert isinstance(rt, CliRuntime)
        assert isinstance(rt.anthropic, AsyncAnthropic)
        async with rt.sessionmaker() as s:
            assert await s.scalar(text("SHOW statement_timeout")) == timeout
