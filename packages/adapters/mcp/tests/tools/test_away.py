"""`replace_away_statuses` through the real app and an operator token: scope, validation, replace."""

from __future__ import annotations

import datetime as dt
import uuid
from typing import Any
from unittest.mock import AsyncMock

import pytest
from daimon.adapters.mcp.server import create_mcp_app
from daimon.core.away import AwayKind
from daimon.core.config import (
    AnthropicSettings,
    DatabaseSettings,
    DiscordSettings,
    McpSettings,
    Settings,
)
from daimon.core.discord_membership import DiscordRestMembershipResolver
from daimon.core.execution_grant import WorkflowExecution
from daimon.core.mcp_auth import mint_agent_mcp_token, mint_operator_mcp_token
from daimon.core.membership import Membership
from daimon.core.operator_tokens import OperatorScope
from daimon.core.stores import away as away_store
from daimon.testing.asgi import call_mcp_tool, mcp_session
from pydantic import HttpUrl, PostgresDsn, SecretStr
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from starlette.applications import Starlette

from ..harness import registered_account_token, seed_server_admin

SECRET = "a" * 32


@pytest.fixture(autouse=True)
def live_admin(monkeypatch: pytest.MonkeyPatch) -> AsyncMock:
    """The platform's answer to "is this person an admin?"; every test starts with yes."""
    resolve = AsyncMock(return_value=Membership(is_member=True, is_admin=True))
    monkeypatch.setattr(DiscordRestMembershipResolver, "resolve", resolve)
    return resolve


NOW = dt.datetime.now(dt.UTC)
DAY = dt.timedelta(days=1)


@pytest.fixture
def app(committing_sessionmaker: async_sessionmaker[AsyncSession]) -> Starlette:
    """The real app, built once per test: building it is most of a call's cost."""
    return create_mcp_app(
        settings=Settings(
            database=DatabaseSettings(url=PostgresDsn("postgresql+asyncpg://u:p@h/d")),
            anthropic=AnthropicSettings(api_key=SecretStr("sk-test")),
            discord=DiscordSettings(bot_token=SecretStr("test")),
            mcp=McpSettings(jwt_secret=SecretStr(SECRET), public_url=HttpUrl("https://x/mcp")),
        ),
        sessionmaker=committing_sessionmaker,
    )


async def _workspace(
    sessionmaker: async_sessionmaker[AsyncSession], *scopes: OperatorScope
) -> tuple[uuid.UUID, str]:
    async with sessionmaker.begin() as session:
        tenant_id, account_id = await seed_server_admin(session)
        token = await mint_operator_mcp_token(
            session,
            account_id=account_id,
            tenant_id=tenant_id,
            scopes=frozenset(scopes),
            label=None,
            secret=SECRET.encode(),
            now=NOW,
            ttl_days=1,
        )
    return tenant_id, token


def _status(user: str, *, kind: str = "away", start: int = -1, end: int = 1) -> dict[str, Any]:
    return {
        "platform_user_id": user,
        "kind": kind,
        "starts_at": (NOW + start * DAY).isoformat(),
        "ends_at": (NOW + end * DAY).isoformat(),
    }


async def _push(
    app: Starlette,
    token: str,
    source: str,
    statuses: list[dict[str, Any]],
) -> tuple[bool, Any]:
    reply = await call_mcp_tool(
        app,
        token=token,
        name="replace_away_statuses",
        arguments={"source": source, "statuses": statuses},
    )
    result: dict[str, Any] = reply["result"]  # type: ignore[assignment]
    if result.get("isError"):
        return True, result["content"][0]["text"]
    return False, result["structuredContent"]


async def _away(
    sessionmaker: async_sessionmaker[AsyncSession], tenant_id: uuid.UUID, *users: str
) -> dict[str, AwayKind]:
    async with sessionmaker() as session:
        return await away_store.away_at(
            session,
            tenant_id=tenant_id,
            platform="discord",
            user_ids=users,
            now=dt.datetime.now(dt.UTC),
        )


async def test_a_feed_push_replaces_what_the_source_gave_before(
    committing_sessionmaker: async_sessionmaker[AsyncSession], app: Starlette
) -> None:
    tenant_id, token = await _workspace(committing_sessionmaker, "away:write")

    refused, first = await _push(
        app,
        token,
        "Leave-Calendar",
        [_status("1"), _status("2", kind="limited"), _status("3", start=-5, end=-3)],
    )
    assert not refused
    assert first == {"source": "leave-calendar", "stored": 2, "dropped": 1}, "the name is cleaned"
    assert await _away(committing_sessionmaker, tenant_id, "1", "2", "3") == {
        "1": AwayKind.AWAY,
        "2": AwayKind.LIMITED,
    }

    refused, second = await _push(
        app, token, "leave-calendar", [_status("2"), _status("3", start=-5)]
    )
    assert not refused and (second["stored"], second["dropped"]) == (2, 0)
    assert await _away(committing_sessionmaker, tenant_id, "1", "2", "3") == {
        "2": AwayKind.AWAY,
        "3": AwayKind.AWAY,
    }, "person 1 left the feed"

    refused, cleared = await _push(app, token, "leave-calendar", [])
    assert not refused and cleared["stored"] == 0
    assert await _away(committing_sessionmaker, tenant_id, "2", "3") == {}


async def test_a_push_leaves_another_source_and_other_workspaces_alone(
    committing_sessionmaker: async_sessionmaker[AsyncSession], app: Starlette
) -> None:
    mine, my_token = await _workspace(committing_sessionmaker, "away:write")
    theirs, their_token = await _workspace(committing_sessionmaker, "away:write")
    await _push(app, my_token, "hr", [_status("1")])
    await _push(app, their_token, "cal", [_status("1")])

    await _push(app, my_token, "cal", [_status("2")])
    await _push(app, my_token, "cal", [])

    assert await _away(committing_sessionmaker, mine, "1", "2") == {"1": AwayKind.AWAY}
    assert await _away(committing_sessionmaker, theirs, "1") == {"1": AwayKind.AWAY}


async def test_a_push_never_touches_a_persons_own_away(
    committing_sessionmaker: async_sessionmaker[AsyncSession], app: Starlette
) -> None:
    tenant_id, token = await _workspace(committing_sessionmaker, "away:write")
    async with committing_sessionmaker.begin() as session:
        await away_store.set_own(
            session,
            tenant_id=tenant_id,
            platform="discord",
            platform_user_id="1",
            kind=AwayKind.LIMITED,
            starts_at=NOW - DAY,
            ends_at=NOW + DAY,
            now=NOW,
        )

    await _push(app, token, "cal", [])

    assert await _away(committing_sessionmaker, tenant_id, "1") == {"1": AwayKind.LIMITED}


async def test_a_token_without_the_scope_is_refused_and_changes_nothing(
    committing_sessionmaker: async_sessionmaker[AsyncSession], app: Starlette
) -> None:
    tenant_id, token = await _workspace(committing_sessionmaker, "tenant:read", "channels:write")

    refused, text = await _push(app, token, "cal", [_status("1")])

    assert refused and "Unknown tool" in text, text
    assert await _away(committing_sessionmaker, tenant_id, "1") == {}


@pytest.mark.parametrize(
    ("source", "statuses", "message"),
    [
        ("self", [_status("1")], "cannot be 'self'"),
        ("has space", [_status("1")], "short name"),
        ("cal", [_status("1", kind="busy")], "kind"),
        ("cal", [_status("1", start=2, end=1)], "must end after it starts"),
        ("cal", [{**_status("1"), "starts_at": "2026-12-01T00:00:00"}], "timezone"),
        ("cal", [_status("1")] * 5001, "5000"),
    ],
)
async def test_a_push_that_cannot_be_taken_is_refused_whole(
    committing_sessionmaker: async_sessionmaker[AsyncSession],
    app: Starlette,
    source: str,
    statuses: list[dict[str, Any]],
    message: str,
) -> None:
    tenant_id, token = await _workspace(committing_sessionmaker, "away:write")
    await _push(app, token, "cal", [_status("9")])

    refused, text = await _push(app, token, source, statuses)

    assert refused and message in text, text
    assert await _away(committing_sessionmaker, tenant_id, "9") == {"9": AwayKind.AWAY}, (
        "a refused push leaves the earlier one in place"
    )


async def test_a_token_whose_person_is_no_longer_an_admin_changes_nothing(
    committing_sessionmaker: async_sessionmaker[AsyncSession], app: Starlette, live_admin: AsyncMock
) -> None:
    tenant_id, token = await _workspace(committing_sessionmaker, "away:write")
    live_admin.return_value = Membership(is_member=True, is_admin=False)

    refused, text = await _push(app, token, "cal", [_status("1")])

    assert refused and "requires a server admin" in text, text
    assert await _away(committing_sessionmaker, tenant_id, "1") == {}


@pytest.mark.parametrize("caller", ["panel", "agent key", "action step"])
async def test_only_a_running_action_step_or_an_operator_token_reaches_the_tool(
    committing_sessionmaker: async_sessionmaker[AsyncSession], app: Starlette, caller: str
) -> None:
    """An admin's own panel or key is never shown the tool. An Action credential
    is, and then meets the gate that lets only its running step's tool through."""
    async with committing_sessionmaker.begin() as session:
        tenant_id, account_id = await seed_server_admin(session)
    if caller == "panel":
        token = await registered_account_token(committing_sessionmaker, account_id=account_id)
    else:
        step = caller == "action step"
        async with committing_sessionmaker.begin() as session:
            token = await mint_agent_mcp_token(
                session,
                account_id=account_id,
                tenant_id=tenant_id,
                agent_id=uuid.uuid4(),
                label="k",
                secret=SECRET.encode(),
                # Not NOW: the token lasts 15 minutes, and a long run loaded this file earlier.
                now=dt.datetime.now(dt.UTC),
                ttl_days=900 / 86400,  # pyright: ignore[reportArgumentType]
                chat_execution=step,
                surface="provider_turn" if step else None,
                workflow_execution=WorkflowExecution(uuid.uuid4(), uuid.uuid4()) if step else None,
                action_step=step,
            )

    listed = await mcp_session(app, token=token, method="tools/list")
    names = {t["name"] for t in listed["result"]["tools"]}  # type: ignore[index]
    assert ("replace_away_statuses" in names) is (caller == "action step"), names
    refused, text = await _push(app, token, "cal", [_status("1")])
    assert refused, text
    assert ("Unknown tool" in text) is (caller != "action step"), text
    assert await _away(committing_sessionmaker, tenant_id, "1") == {}
