"""`renew_operator_token` through the real app: an operator token swaps itself near expiry."""

from __future__ import annotations

import asyncio
import datetime as dt
import uuid
from typing import Any
from unittest.mock import AsyncMock

import jwt as pyjwt
import pytest
from daimon.adapters.mcp.server import create_mcp_app
from daimon.core.config import (
    AnthropicSettings,
    DatabaseSettings,
    DiscordSettings,
    McpSettings,
    Settings,
)
from daimon.core.discord_membership import DiscordRestMembershipResolver
from daimon.core.mcp_auth import mint_operator_mcp_token
from daimon.core.membership import Membership
from daimon.core.operator_tokens import OperatorScope
from daimon.core.stores import privacy_session_deletes as privacy_deletes_store
from daimon.core.stores.domain import McpTokenRow
from daimon.core.stores.mcp_tokens import get_mcp_token, list_mcp_tokens, revoke_mcp_token
from daimon.core.stores.security_audit import list_events
from daimon.testing.asgi import call_mcp_tool, mcp_session
from pydantic import HttpUrl, PostgresDsn, SecretStr
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker
from starlette.applications import Starlette

from ..harness import seed_server_admin

SECRET = "a" * 32
DAY = dt.timedelta(days=1)


@pytest.fixture(autouse=True)
def live_admin(monkeypatch: pytest.MonkeyPatch) -> AsyncMock:
    """The platform's answer to "is this person an admin?"; every test starts with yes."""
    resolve = AsyncMock(return_value=Membership(is_member=True, is_admin=True))
    monkeypatch.setattr(DiscordRestMembershipResolver, "resolve", resolve)
    return resolve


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


async def _token(
    sessionmaker: async_sessionmaker[AsyncSession],
    *scopes: OperatorScope,
    days_left: int,
    ttl_days: int = 90,
    label: str | None = "away feed",
) -> tuple[uuid.UUID, uuid.UUID, str]:
    """A token minted ``ttl_days - days_left`` days ago, so ``days_left`` remain."""
    async with sessionmaker.begin() as session:
        tenant_id, account_id = await seed_server_admin(session)
        token = await mint_operator_mcp_token(
            session,
            account_id=account_id,
            tenant_id=tenant_id,
            scopes=frozenset(scopes),
            label=label,
            secret=SECRET.encode(),
            now=dt.datetime.now(dt.UTC) - (ttl_days - days_left) * DAY,
            ttl_days=ttl_days,
        )
    return tenant_id, _jti(token), token


def _jti(token: str) -> uuid.UUID:
    return uuid.UUID(pyjwt.decode(token, options={"verify_signature": False})["jti"])


async def _renew(app: Starlette, token: str) -> tuple[bool, Any]:
    reply = await call_mcp_tool(app, token=token, name="renew_operator_token")
    result: dict[str, Any] = reply["result"]  # type: ignore[assignment]
    if result.get("isError"):
        return True, result["content"][0]["text"]
    return False, result["structuredContent"]


async def _row(sessionmaker: async_sessionmaker[AsyncSession], jti: uuid.UUID) -> McpTokenRow:
    async with sessionmaker() as session:
        row = await get_mcp_token(session, jti=jti)
    assert row is not None, "the token row exists"
    return row


async def _tool_names(app: Starlette, token: str) -> set[str]:
    result = await mcp_session(app, token=token, method="tools/list")
    payload: Any = result["result"]
    return {tool["name"] for tool in payload["tools"]}


async def test_a_token_near_expiry_swaps_itself_for_one_with_the_same_terms(
    committing_sessionmaker: async_sessionmaker[AsyncSession], app: Starlette
) -> None:
    tenant_id, old_jti, old = await _token(
        committing_sessionmaker, "token:renew", "away:write", days_left=20
    )
    before = dt.datetime.now(dt.UTC)

    refused, renewed = await _renew(app, old)

    assert not refused, renewed
    new_jti = uuid.UUID(renewed["jti"])
    assert _jti(renewed["token"]) == new_jti, "the returned token carries the returned jti"
    new, previous = (
        await _row(committing_sessionmaker, new_jti),
        await _row(committing_sessionmaker, old_jti),
    )
    assert (new.account_id, new.tenant_id, new.kind, new.label) == (
        previous.account_id,
        tenant_id,
        "operator",
        "away feed",
    ), "same account, workspace and label"
    assert set(new.scopes) == {"token:renew", "away:write"}, "same scopes"
    assert new.renewal_root == old_jti, "the chain is recorded"
    assert new.expires_at is not None and new.expires_at - new.created_at == 90 * DAY
    assert new.created_at >= before, "the new token starts now"
    assert renewed["expires_at"] == new.expires_at.isoformat()
    assert previous.revoked_at is None, "the old token stays valid until its own expiry"
    assert "renew_operator_token" in await _tool_names(app, renewed["token"]), "the new one works"
    assert "renew_operator_token" in await _tool_names(app, old), "so does the old one"


async def test_a_token_far_from_expiry_is_told_the_date_and_nothing_is_made(
    committing_sessionmaker: async_sessionmaker[AsyncSession], app: Starlette
) -> None:
    _tenant_id, old_jti, old = await _token(committing_sessionmaker, "token:renew", days_left=60)

    refused, text = await _renew(app, old)

    assert refused and "Too early: renew within 30 days of expiry, after " in text, text
    async with committing_sessionmaker() as session:
        rows = await list_mcp_tokens(session, now=dt.datetime.now(dt.UTC), kind="operator")
    assert [row.jti for row in rows] == [old_jti], "no successor was made"


async def test_a_token_without_the_scope_cannot_see_or_call_the_tool(
    committing_sessionmaker: async_sessionmaker[AsyncSession], app: Starlette
) -> None:
    _tenant_id, _jti_, token = await _token(committing_sessionmaker, "away:write", days_left=5)

    refused, text = await _renew(app, token)

    assert refused and "Unknown tool" in text, text
    assert "renew_operator_token" not in await _tool_names(app, token)


async def test_renewing_again_from_the_same_token_revokes_the_earlier_successor(
    committing_sessionmaker: async_sessionmaker[AsyncSession], app: Starlette
) -> None:
    _tenant_id, old_jti, old = await _token(committing_sessionmaker, "token:renew", days_left=5)

    _, first = await _renew(app, old)
    _, second = await _renew(app, old)

    first_row = await _row(committing_sessionmaker, uuid.UUID(first["jti"]))
    second_row = await _row(committing_sessionmaker, uuid.UUID(second["jti"]))
    assert first_row.revoked_at is not None, "the earlier successor is revoked"
    assert second_row.revoked_at is None and second_row.renewal_root == old_jti
    assert (await _row(committing_sessionmaker, old_jti)).revoked_at is None, "the old one stays"
    with pytest.raises(AssertionError, match="invalid_token"):
        await _renew(app, first["token"])  # a revoked successor is turned away at the door


async def test_a_renewed_token_renewing_revokes_the_token_it_came_from(
    committing_sessionmaker: async_sessionmaker[AsyncSession], app: Starlette
) -> None:
    _tenant_id, old_jti, old = await _token(
        committing_sessionmaker, "token:renew", days_left=5, ttl_days=14
    )
    refused, first = await _renew(app, old)
    assert not refused, first

    refused, second = await _renew(app, first["token"])

    assert not refused, second
    assert (await _row(committing_sessionmaker, old_jti)).revoked_at is not None, "A is revoked"
    assert (await _row(committing_sessionmaker, uuid.UUID(first["jti"]))).revoked_at is None
    row = await _row(committing_sessionmaker, uuid.UUID(second["jti"]))
    assert row.revoked_at is None and row.renewal_root == old_jti, "C belongs to A's family"


async def test_a_short_lived_token_is_renewed_for_its_own_short_lifetime(
    committing_sessionmaker: async_sessionmaker[AsyncSession], app: Starlette
) -> None:
    _tenant_id, _old_jti, old = await _token(
        committing_sessionmaker, "token:renew", days_left=3, ttl_days=14
    )

    _, renewed = await _renew(app, old)

    row = await _row(committing_sessionmaker, uuid.UUID(renewed["jti"]))
    assert row.expires_at is not None and row.expires_at - row.created_at == 14 * DAY


async def test_a_revoked_or_demoted_token_cannot_renew(
    committing_sessionmaker: async_sessionmaker[AsyncSession],
    app: Starlette,
    live_admin: AsyncMock,
) -> None:
    _tenant_id, revoked_jti, revoked = await _token(
        committing_sessionmaker, "token:renew", days_left=5
    )
    _tenant_id, _demoted_jti, demoted = await _token(
        committing_sessionmaker, "token:renew", days_left=5
    )
    async with committing_sessionmaker.begin() as session:
        await revoke_mcp_token(session, jti=revoked_jti, now=dt.datetime.now(dt.UTC))

    with pytest.raises(AssertionError, match="invalid_token"):
        await _renew(app, revoked)
    live_admin.return_value = Membership(is_member=True, is_admin=False)
    refused, text = await _renew(app, demoted)

    assert refused and "requires a server admin" in text, text
    async with committing_sessionmaker() as session:
        live = await list_mcp_tokens(session, now=dt.datetime.now(dt.UTC), kind="operator")
    assert len(live) == 1, "only the demoted admin's own token is live, and nothing new was made"


async def test_a_renewal_is_audited_with_both_ids_and_never_a_token(
    committing_sessionmaker: async_sessionmaker[AsyncSession], app: Starlette
) -> None:
    tenant_id, old_jti, old = await _token(committing_sessionmaker, "token:renew", days_left=5)

    _, renewed = await _renew(app, old)

    async with committing_sessionmaker() as session:
        events = [
            e
            for e in await list_events(session, tenant_id=tenant_id)
            if e.tool_name == "mcp/renew_operator_token"
        ]
    (event,) = events
    assert event.token_jti == old_jti and renewed["jti"] in event.reason, event
    assert renewed["token"] not in str(events) and old not in str(events), "no token value"


async def test_a_renewal_waits_for_an_account_deletion_in_progress(
    app: Starlette,
    committing_sessionmaker: async_sessionmaker[AsyncSession],
    db_committing_engine: AsyncEngine,
) -> None:
    """Renewal takes the account deletion lock before the token's, as deletion does, so the
    two run one after the other instead of deadlocking on the token and the account row."""
    _, _, token = await _token(committing_sessionmaker, "token:renew", days_left=10)
    others = async_sessionmaker(db_committing_engine)  # the app's own pool stays free for it
    async with others() as deleting:
        await deleting.begin()
        account_id = uuid.UUID(pyjwt.decode(token, options={"verify_signature": False})["sub"])
        await privacy_deletes_store.lock_account(deleting, account_id=account_id)
        renewing = asyncio.create_task(_renew(app, token))
        async with others() as probe:
            for _ in range(500):  # until the renewal waits on the account lock
                stmt = text(
                    "SELECT count(*) FROM pg_locks WHERE locktype = 'advisory' AND NOT granted"
                )
                if await probe.scalar(stmt):
                    break
                await probe.rollback()
                await asyncio.sleep(0.01)
            else:
                pytest.fail("the renewal never waited for the account lock")
        assert not renewing.done(), "the renewal is held while the deletion runs"
        await deleting.commit()
    failed, _ = await renewing
    assert not failed, "after the deletion lock is released the renewal goes on"


async def test_tenant_capture_orders_operator_renewal(
    app: Starlette,
    committing_sessionmaker: async_sessionmaker[AsyncSession],
    db_committing_engine: AsyncEngine,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from daimon.adapters.mcp.tools import operator_token_renew
    from daimon.core import tenant_retirement
    from daimon.core.stores import erasure_work, tenant_erasure, tenants
    from daimon.testing.factories import make_erasure_receiver

    tenant_id, old_jti, token = await _token(committing_sessionmaker, "token:renew", days_left=5)
    account_id = (await _row(committing_sessionmaker, old_jti)).account_id
    sm = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    async with sm() as observer:
        target = await tenants.get_tenant(observer, tenant_id)
        assert target is not None
    door = make_erasure_receiver(f"discord:{target.external_id}")

    held_token = asyncio.Event()
    release_renewal = asyncio.Event()
    fence_attempt = asyncio.Event()
    release_retirement = asyncio.Event()
    tenant_probe = []
    tenant_locks = []
    renewal_pid = None
    real_lock = operator_token_renew.lock_mcp_token
    real_fence = tenant_erasure.lock_account
    real_tenant_lock = tenant_erasure.lock_lifecycle_tenant
    expected_account = account_id

    async def hold_token(session, **kwargs):
        nonlocal renewal_pid
        locked = await real_lock(session, **kwargs)
        renewal_pid = await session.scalar(text("SELECT pg_backend_pid()"))
        held_token.set()
        await release_renewal.wait()
        available = await session.scalar(
            text("SELECT id FROM tenants WHERE id = :id FOR KEY SHARE NOWAIT"),
            {"id": tenant_id},
        )
        tenant_probe.append(available)
        return locked

    async def watch_fence(session, *, account_id):
        if not fence_attempt.is_set():
            assert await session.scalar(text("SELECT pg_backend_pid()")) != renewal_pid
            assert account_id == expected_account, (
                "retirement fences the account whose token is renewing"
            )
            assert tenant_locks == [], "the matched account fence precedes the tenant update lock"
            fence_attempt.set()
        await real_fence(session, account_id=account_id)
        await release_retirement.wait()

    async def watch_tenant_lock(session, **kwargs):
        assert fence_attempt.is_set(), "the privacy fence must be attempted before tenant U"
        tenant_locks.append(kwargs["tenant_id"])
        return await real_tenant_lock(session, **kwargs)

    monkeypatch.setattr(operator_token_renew, "lock_mcp_token", hold_token)
    monkeypatch.setattr(tenant_erasure, "lock_account", watch_fence)
    monkeypatch.setattr(tenant_erasure, "lock_lifecycle_tenant", watch_tenant_lock)
    # Only a deadlock may end this early: a busy machine can need several seconds for the queries.
    async with asyncio.timeout(60), asyncio.TaskGroup() as tasks:
        renewing = tasks.create_task(_renew(app, token))
        await held_token.wait()
        retiring = tasks.create_task(
            tenant_retirement.retire(sm, tenant_id=tenant_id, doors=(door,))
        )
        await fence_attempt.wait()
        assert not retiring.done() and tenant_locks == [], (
            "the retirement waits before acquiring its lifecycle lock"
        )
        release_renewal.set()
        failed, successor = await renewing
        assert not failed, "renewal finishes while retirement waits on its account fence"
        assert tenant_probe == [tenant_id], "renewal can still acquire the tenant key share"
        new_jti = uuid.UUID(successor["jti"])
        async with sm() as observer:
            assert await get_mcp_token(observer, jti=new_jti) is not None
            audit = [
                item
                for item in await list_events(observer, tenant_id=tenant_id)
                if item.tool_name == "mcp/renew_operator_token"
            ]
            assert len(audit) == 1 and audit[0].token_jti == old_jti
        release_retirement.set()
    assert retiring.result() is True
    async with sm() as observer:
        assert await get_mcp_token(observer, jti=new_jti) is None
        work = await erasure_work.for_account(observer, account_id=account_id)
        assert tuple(
            (item.account_id, item.workspace, item.server, item.issuer, item.origin, item.op)
            for item in work
        ) == (
            (
                account_id,
                f"discord:{target.external_id}",
                "records",
                "daimon",
                "https://records.example:443",
                "preview",
            ),
        )
