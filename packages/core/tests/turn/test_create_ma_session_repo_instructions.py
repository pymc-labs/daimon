"""A new session carries its working repo's CLAUDE.md on every platform."""

from __future__ import annotations

import uuid
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock

import httpx
import pytest
from daimon.core import repo_instructions
from daimon.core.github_app_session import AppSessionAccess, AppToken
from daimon.core.turn.prepare import create_ma_session
from daimon.testing.ma_models import ma_agent, ma_environment
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from .test_create_ma_session_cleanup import _Upstream  # pyright: ignore[reportPrivateUsage]
from .test_run_prepared_turn import _admission  # pyright: ignore[reportPrivateUsage]

from daimon.testing.factories import make_account, make_tenant  # isort: skip


@pytest.mark.parametrize("found", [True, False], ids=["file", "no-file"])
@pytest.mark.parametrize("platform", ["discord", "slack", "teams", "cli"])
async def test_a_new_session_when_the_working_repo_has_a_claude_md_then_the_prompt_holds_it(
    platform: str,
    found: bool,
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    await db_session.commit()
    token = AppToken(uuid.uuid4(), "ghs_app", 1, (1,), "write", "GH_TOKEN_I1_0")
    access = AppSessionAccess(
        (
            {
                "type": "github_repository",
                "url": "https://github.com/acme/app",
                "authorization_token": "ghs_app",
                "mount_path": "/workspace/acme/app",
            },
        ),
        (token,),
        "ghs_app",
    )
    grants = (((None, SimpleNamespace(installation_id=1), "write"),), None, None, ())
    for name, value in {
        "effective_app_grant_view": AsyncMock(return_value=grants),
        "create_session_vault": AsyncMock(return_value="vlt_app"),
        "prepare_app_access": AsyncMock(return_value=access),
        "add_app_credentials": AsyncMock(),
        "finish_app_delivery": AsyncMock(),
        "resolve_bot_identity": AsyncMock(return_value=None),
    }.items():
        monkeypatch.setattr(f"daimon.core.sessions.{name}", value)
    read: list[repo_instructions.Checkout] = []

    async def read_file(_client: httpx.AsyncClient, checkout: repo_instructions.Checkout) -> str:
        read.append(checkout)
        return "Always run `make lint`." if found else ""

    monkeypatch.setattr(repo_instructions, "_read_file", read_file)
    upstream = _Upstream()
    agent = ma_agent(id="ag_1", tenant_id=tenant.id, system="You are Scout.")
    admission = _admission(
        account_id=account.id, agent=agent, env=ma_environment(id="env_1", tenant_id=tenant.id)
    )

    await create_ma_session(
        upstream.deps(db_session_factory), admission, tenant_id=tenant.id, platform=platform
    )

    assert [checkout.path for checkout in read] == ["/workspace/acme/app"], "the mounted repo"
    (body,) = upstream.session_bodies
    sent: Any = body["agent"]
    if found:
        assert sent["type"] == "agent_with_overrides" and sent["id"] == "ag_1", sent
        assert sent["system"].startswith("You are Scout.\n\n<repo_instructions>\n"), (
            "the agent's own prompt comes first"
        )
        assert "Always run `make lint`." in sent["system"], "in context before the first message"
    else:
        assert sent == "ag_1", "no file changes nothing about the session"
