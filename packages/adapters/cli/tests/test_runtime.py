from __future__ import annotations

import os
import uuid
from contextlib import asynccontextmanager
from unittest.mock import AsyncMock

import pytest
from anthropic import AsyncAnthropic
from daimon.adapters.cli.commands import workflows
from daimon.adapters.cli.runtime import CliRuntime, build_runtime
from daimon.core.config import Settings
from daimon.core.db import DatabaseRole
from sqlalchemy import text
from typer.testing import CliRunner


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


def test_workflows_export_selects_migrate_role(monkeypatch: pytest.MonkeyPatch) -> None:
    roles: list[DatabaseRole] = []
    export = AsyncMock()

    @asynccontextmanager
    async def runtime(_settings: Settings, *, role: DatabaseRole):
        roles.append(role)
        yield object()

    monkeypatch.setattr(workflows, "load_settings", lambda: None)
    monkeypatch.setattr(workflows, "build_runtime", runtime)
    monkeypatch.setattr(workflows, "export_workflow", export)
    result = CliRunner().invoke(
        workflows.workflows_app, ["export", str(uuid.uuid4()), "--tenant", str(uuid.uuid4())]
    )
    assert result.exit_code == 0, result.output
    assert roles == ["migrate"]
    export.assert_awaited_once()
