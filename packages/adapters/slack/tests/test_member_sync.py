"""A workspace's member list follows Slack: users.list at start, then team_join and user_change."""

from __future__ import annotations

import asyncio
import contextlib
from collections.abc import Callable
from datetime import UTC, datetime
from typing import Any
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from daimon.adapters.slack.member_sync import SlackMemberSync, member_entry
from daimon.core.mcp_auth import mint_agent_mcp_token, mint_chat_mcp_token, token_jti
from daimon.core.member_reloads import MemberState
from daimon.core.stores import connections as connection_store
from daimon.core.stores.identity import get_or_create_platform_principal
from daimon.core.stores.mcp_tokens import get_mcp_token
from daimon.core.stores.tenants import list_tenants_by_platform
from daimon.testing.factories import make_account, make_platform_principal, make_tenant
from sqlalchemy import text
from sqlalchemy.exc import OperationalError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

_TEAM = "T01"


def _user(user_id: str, **flags: object) -> dict[str, object]:
    return {"id": user_id, "team_id": _TEAM, **flags}


def test_only_people_of_the_workspace_are_members() -> None:
    entries = [
        member_entry(u, team_id=_TEAM)
        for u in (
            _user("U1", is_owner=True),
            _user("U2"),
            _user("U3", is_bot=True),
            _user("U4", deleted=True),
            _user("USLACKBOT"),
            {"id": "U5", "team_id": "T_OTHER"},
            _user("U6", is_restricted=True, is_ultra_restricted=False),
            _user("U7", is_restricted=False, is_ultra_restricted=True),
            _user("U8", is_restricted=False, is_ultra_restricted=False),
        )
    ]

    assert entries == [
        ("U1", MemberState(True)),
        ("U2", MemberState(False)),
        None,
        None,
        None,
        None,
        ("U6", MemberState(False, is_guest=True)),
        ("U7", MemberState(False, is_guest=True)),
        ("U8", MemberState(False, is_guest=False)),
    ]


def _client() -> Any:
    client = MagicMock()
    client.auth_test = AsyncMock(return_value={"team": "Team"})
    client.users_list = AsyncMock(
        side_effect=[
            {"members": [_user("U1", is_admin=True)], "response_metadata": {"next_cursor": "c"}},
            {"members": [_user("U2"), _user("B1", is_bot=True)], "response_metadata": {}},
        ]
    )
    return client


async def _rows(factory: async_sessionmaker[AsyncSession]) -> dict[str, bool]:
    async with factory() as session:
        rows = await session.execute(
            text("SELECT platform_user_id, is_admin FROM workspace_members")
        )
        return {user_id: is_admin for user_id, is_admin in rows.tuples()}


async def _shared_with(
    factory: async_sessionmaker[AsyncSession], tenant_id: Any, users: tuple[str, ...]
) -> None:
    """A connection of the workspace, shared with each of these people."""
    async with factory.begin() as session:
        conn = await connection_store.create_connection(
            session, tenant_id=tenant_id, key="docs", name="Docs", url="https://docs.example.com",
            sign_in="none", signed_server=None, added_by=None,
        )  # fmt: skip
        for user in users:
            principal = await get_or_create_platform_principal(
                session, tenant_id=tenant_id, platform="slack", external_id=user
            )
            await connection_store.add_share(
                session, tenant_id=tenant_id, connection_id=conn.id, audience="person",
                person_id=principal.account_id, state="approved", requested_by=None,
            )  # fmt: skip


async def _people_shared_with(factory: async_sessionmaker[AsyncSession]) -> set[str]:
    async with factory() as session:
        rows = await session.execute(
            text(
                "SELECT p.external_id FROM connection_shares s "
                "JOIN platform_principals p ON p.account_id = s.person_id"
            )
        )
        return {user for (user,) in rows.tuples()}


async def test_a_person_who_leaves_loses_what_was_shared_with_them(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    tenant = await make_tenant(db_session, platform="slack", workspace_id=_TEAM)
    await db_session.commit()
    await _shared_with(db_session_factory, tenant.id, ("U2", "U3", "U9"))
    sync = SlackMemberSync(
        MagicMock(sessionmaker=db_session_factory), clock=lambda: datetime(2026, 5, 1, tzinfo=UTC)
    )
    await sync.user_event(_TEAM, _user("U2", deleted=True))
    assert await _people_shared_with(db_session_factory) == {"U3", "U9"}, "a deactivation"

    with patch(
        "daimon.adapters.slack.member_sync.resolve_web_client", AsyncMock(return_value=_client())
    ):
        assert sync.claim_load(_TEAM)
        await sync.load(_TEAM)
    assert await _people_shared_with(db_session_factory) == set(), "a full list without them"


async def test_load_pages_users_list_then_events_keep_it_current(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    await make_tenant(db_session, platform="slack", workspace_id=_TEAM)
    await db_session.commit()
    runtime = MagicMock(sessionmaker=db_session_factory)
    sync = SlackMemberSync(runtime, clock=lambda: datetime(2026, 5, 1, tzinfo=UTC))
    with patch(
        "daimon.adapters.slack.member_sync.resolve_web_client", AsyncMock(return_value=_client())
    ):
        assert sync.claim_load(_TEAM) and not sync.claim_load(_TEAM), "one load at a time"
        await sync.load(_TEAM)

    assert await _rows(db_session_factory) == {"U1": True, "U2": False}

    await sync.user_event(_TEAM, _user("U3"))
    await sync.user_event(_TEAM, _user("U2", deleted=True))
    await sync.user_event(_TEAM, _user("U1"))
    assert await _rows(db_session_factory) == {"U1": False, "U3": False}, (
        "a join adds, a deactivation removes, a demotion clears admin"
    )


async def test_a_workspace_not_installed_is_tried_again_later() -> None:
    clock = [0.0]
    sync = SlackMemberSync(MagicMock(), monotonic=lambda: clock[0])
    with patch(
        "daimon.adapters.slack.member_sync.resolve_web_client", AsyncMock(return_value=None)
    ):
        assert sync.claim_load(_TEAM)
        await sync.load(_TEAM)

    assert not sync.claim_load(_TEAM), "not at once"
    clock[0] += 61
    assert sync.claim_load(_TEAM), "but after a minute"


async def test_a_deactivation_during_a_load_is_not_undone(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    """users.list still returns the user deactivated while the load paged through it."""
    await make_tenant(db_session, platform="slack", workspace_id=_TEAM)
    await db_session.commit()
    sync = SlackMemberSync(
        MagicMock(sessionmaker=db_session_factory), clock=lambda: datetime(2026, 5, 1, tzinfo=UTC)
    )
    client = _client()
    pages = list(client.users_list.side_effect)

    async def page_then_deactivate(**_: object) -> dict[str, Any]:
        if len(pages) == 1:
            await sync.user_event(_TEAM, _user("U2", deleted=True))
        return pages.pop(0)

    client.users_list = AsyncMock(side_effect=page_then_deactivate)
    with patch(
        "daimon.adapters.slack.member_sync.resolve_web_client", AsyncMock(return_value=client)
    ):
        assert sync.claim_load(_TEAM)
        await sync.load(_TEAM)

    assert await _rows(db_session_factory) == {"U1": True}, "the deactivation stands"


async def _until(check: Callable[[], bool]) -> None:
    for _ in range(200):
        if check():
            return
        await asyncio.sleep(0.01)
    raise AssertionError("condition never held")


async def _stop(task: asyncio.Task[None], sync: SlackMemberSync) -> None:
    """Cancel once the load in flight has committed, so no transaction is cut mid-way.

    The test's session and the sync's sessions share one connection, so a cancel
    that lands inside a statement or a commit corrupts it for the fixture's teardown.
    A fixed pause only guesses how long the write takes; a slow runner outlasts it.
    `_loading` holds the team until the write is done."""
    await _until(lambda: not sync._loading)  # pyright: ignore[reportPrivateUsage]
    task.cancel()
    with contextlib.suppress(asyncio.CancelledError):
        await task


async def test_lists_load_again_after_a_reconnect_and_on_a_timer(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    """Slack never replays events missed while disconnected, so a reconnect reloads, and
    so does the timer."""
    await make_tenant(db_session, platform="slack", workspace_id=_TEAM)
    await db_session.commit()
    runtime = MagicMock(sessionmaker=db_session_factory)
    client = MagicMock()
    client.auth_test = AsyncMock(return_value={"team": "Team"})
    client.users_list = AsyncMock(return_value={"members": [_user("U1")]})
    with patch(
        "daimon.adapters.slack.member_sync.resolve_web_client", AsyncMock(return_value=client)
    ):
        sync = SlackMemberSync(runtime)
        task = asyncio.create_task(sync.keep_loaded())
        await _until(lambda: client.users_list.await_count == 1)
        await sync.on_socket_message(None, {"type": "hello"}, None)
        await asyncio.sleep(0.05)
        after_first_hello = client.users_list.await_count
        await sync.on_socket_message(None, {"type": "hello"}, None)
        await _until(lambda: client.users_list.await_count == 2)
        await _stop(task, sync)

        timed = SlackMemberSync(runtime, reload_every_s=0.3)
        timed_task = asyncio.create_task(timed.keep_loaded())
        await _until(lambda: client.users_list.await_count == 4)
        await _stop(timed_task, timed)

    assert after_first_hello == 1, "the first connection's hello loads nothing more"


async def test_keep_loaded_survives_a_failing_pass_and_loads_on_the_next(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    """A database error listing the installs ends one pass, not the loop."""
    await make_tenant(db_session, platform="slack", workspace_id=_TEAM)
    await db_session.commit()
    runtime = MagicMock(sessionmaker=db_session_factory)
    client = MagicMock()
    client.auth_test = AsyncMock(return_value={"team": "Team"})
    client.users_list = AsyncMock(return_value={"members": [_user("U1")]})
    real = list_tenants_by_platform
    calls = 0

    async def flaky(*args: Any, **kwargs: Any) -> Any:
        nonlocal calls
        calls += 1
        if calls == 1:
            raise OperationalError("select", {}, Exception("connection lost"))
        return await real(*args, **kwargs)

    with (
        patch("daimon.adapters.slack.member_sync.list_tenants_by_platform", flaky),
        patch(
            "daimon.adapters.slack.member_sync.resolve_web_client",
            AsyncMock(return_value=client),
        ),
    ):
        sync = SlackMemberSync(runtime)
        task = asyncio.create_task(sync.keep_loaded())
        await _until(lambda: calls == 1)
        await sync.on_socket_message(None, {"type": "hello"}, None)
        await sync.on_socket_message(None, {"type": "hello"}, None)
        await _until(lambda: client.users_list.await_count == 1)
        crashed = task.done()
        await _stop(task, sync)

    assert not crashed, "the loop outlives the failed pass"
    assert calls >= 2, "the next pass lists the installs again"


@pytest.mark.parametrize("while_reloading", [False, True])
@pytest.mark.parametrize("deleted", [False, True])
async def test_a_bots_profile_update_keeps_its_running_turn_but_its_removal_ends_it(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    deleted: bool,
    while_reloading: bool,
) -> None:
    """Slack sends user_change for both; a bot is never listed, so only `deleted` tells."""
    now = datetime(2026, 5, 1, tzinfo=UTC)
    tenant = await make_tenant(db_session, platform="slack", workspace_id=_TEAM)
    account = await make_account(db_session, tenant=tenant)
    await make_platform_principal(
        db_session, platform="slack", external_id="B1", tenant=tenant, account=account
    )
    provider = token_jti(
        await mint_agent_mcp_token(
            db_session,
            account_id=account.id,
            tenant_id=tenant.id,
            agent_id=account.id,
            label="turn",
            secret=b"s" * 32,
            now=now,
            ttl_days=2460 / 86400,  # pyright: ignore[reportArgumentType]
            chat_execution=True,
            surface="provider_turn",
        )
    )
    _, claude, _ = await mint_chat_mcp_token(
        db_session, account_id=account.id, agent_id=account.id, secret=b"s" * 32, now=now
    )
    await db_session.commit()
    sync = SlackMemberSync(MagicMock(sessionmaker=db_session_factory), clock=lambda: now)
    client = _client()
    if while_reloading:
        pages = list(client.users_list.side_effect)

        async def page_then_event(**_: object) -> dict[str, Any]:
            if len(pages) == 1:
                await sync.user_event(_TEAM, _user("B1", is_bot=True, deleted=deleted))
            return pages.pop(0)

        client.users_list = AsyncMock(side_effect=page_then_event)
        with patch(
            "daimon.adapters.slack.member_sync.resolve_web_client", AsyncMock(return_value=client)
        ):
            await sync.load(_TEAM)
        assert await _rows(db_session_factory) == {"U1": True, "U2": False}
    else:
        await sync.user_event(_TEAM, _user("B1", is_bot=True, deleted=deleted))

    async with db_session_factory() as session:
        rows = [await get_mcp_token(session, jti=jti) for jti in (provider, claude)]
    assert [row is not None and row.revoked_at is not None for row in rows] == [deleted, deleted]
