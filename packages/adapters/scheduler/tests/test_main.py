"""Tests for the scheduler entrypoint wiring.

The scheduler adapter meters through ``daimon.core.usage_recording.record_turn_usage``.
These tests exercise that wiring at the unit level — they do not boot the full ``run()``
lifecycle (covered by ``tests/integration/test_routines_end_to_end.py``).
"""

from __future__ import annotations

import asyncio
import contextlib
import errno
import functools
import json
import os
import signal
import socket
import ssl
import types
import unittest.mock
import uuid
from collections.abc import Awaitable, Callable, Mapping, Sequence
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from types import SimpleNamespace
from typing import Any, Literal, cast

import anthropic
import asyncpg
import httpx
import pytest
import structlog.testing
from anthropic import AsyncAnthropic, NotFoundError
from cryptography.fernet import Fernet
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
from daimon.adapters.scheduler import main as scheduler_main
from daimon.adapters.scheduler.main import (
    _build_fire,  # pyright: ignore[reportPrivateUsage]  # test seam for balance gate + debit binding
    _close_github_app_sessions,  # pyright: ignore[reportPrivateUsage]  # vault cleanup retry
    _reattach_agent_chats,  # pyright: ignore[reportPrivateUsage]  # --once reattach pass
    _refresh_github_app_sessions,  # pyright: ignore[reportPrivateUsage]  # MCP token renewal
    _run_loops,  # pyright: ignore[reportPrivateUsage]  # tick and usage-sweep loops
    _settle_promo_credit,  # pyright: ignore[reportPrivateUsage]  # test seam for the promo settlement wrapper
    _sweep_github_app_tokens,  # pyright: ignore[reportPrivateUsage]  # test seam for the token close step
    _sweep_github_issued_tokens,  # pyright: ignore[reportPrivateUsage]  # test seam for the closed-token prune wrapper
    _sweep_long_jobs,  # pyright: ignore[reportPrivateUsage]  # long-job claim boundary
    _sweep_privacy_deletes,  # pyright: ignore[reportPrivateUsage]  # privacy retry boundary
    _sweep_retired_turn_card_intents,  # pyright: ignore[reportPrivateUsage]  # test seam for the card-intent sweep wrapper
    _sweep_slack_event_dedup,  # pyright: ignore[reportPrivateUsage]  # test seam for the slack_event_dedup sweep wrapper
    _sweep_wizard_sessions,  # pyright: ignore[reportPrivateUsage]  # test seam for the wizard sweep wrapper
    _usage_sweep_once,  # pyright: ignore[reportPrivateUsage]  # --once usage pass
    _validate_mcp_settings,
)
from daimon.core import erasure_fanout
from daimon.core.config import Settings
from daimon.core.github_app_session import AppSessionAccess, GitHubTokenMintUnavailable, RepoState
from daimon.core.github_credentials import build_multifernet
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.ma_resolver import new_resolver_cache
from daimon.core.mcp_identity import encode_seed
from daimon.core.pricing import MODEL_PRICING, ModelRates
from daimon.core.process_owner import HardExit
from daimon.core.promo_codes import build_promo_code_terms
from daimon.core.rule_views import RoutineOrigin
from daimon.core.scheduler import run_one_tick
from daimon.core.scope import ChannelScopeRef, DeploymentDefault, TenantScopeRef
from daimon.core.session_snapshot import SessionSnapshot
from daimon.core.stores import (
    erasure_work,
    github_issued_tokens,
    spend_allowances,
    tenant_ledger,
)
from daimon.core.stores import promo_codes as promo_store
from daimon.core.stores.accounts import delete_account
from daimon.core.stores.domain import RoutineRow, ThreadSessionRow
from daimon.core.stores.identity import find_platform_principal, get_or_create_platform_principal
from daimon.core.stores.routines import create_routine, get_routine, update_routine
from daimon.core.stores.scoped_config_write import set_fields
from daimon.core.stores.tenants import set_provision_status
from daimon.core.stores.thread_sessions import create_thread_session
from daimon.core.usage_recording import record_turn_usage
from daimon.testing.db import sibling_nullpool_engine
from daimon.testing.eventually import eventually
from daimon.testing.factories import (
    make_account,
    make_channel_budget,
    make_ledger_entry,
    make_platform_principal,
    make_tenant,
)
from daimon.testing.hang_limit import hang_limit
from daimon.testing.silent_engines import ends_without_its_engines
from sqlalchemy import event, exc, text
from sqlalchemy.exc import ProgrammingError, SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine, AsyncSession, async_sessionmaker

# Routine fires collect generated files; skip the real 6 s settle wait.
pytestmark = pytest.mark.usefixtures("instant_routine_file_settle")

# A hang guard for tests that boot the scheduler, including cold provider SDK imports.
_SCHEDULER_STARTUP_GUARD_S = 30


@pytest.fixture
def db_session_factory(
    db_committing_engine: AsyncEngine,
    db_session: AsyncSession,
) -> async_sessionmaker[AsyncSession]:
    """Concurrent fire finalizers need independent connections, as in production.

    db_session triggers schema cleanup; these tests commit setup before dispatch.
    """
    return async_sessionmaker(bind=db_committing_engine, expire_on_commit=False)


async def test_privacy_sweep_boundary_retries_after_error(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    sweep = unittest.mock.AsyncMock(side_effect=[RuntimeError("temporary"), None])
    retire = unittest.mock.AsyncMock(side_effect=[RuntimeError("temporary"), None])
    monkeypatch.setattr("daimon.adapters.scheduler.main.sweep_privacy_session_deletes", sweep)
    monkeypatch.setattr("daimon.adapters.scheduler.main.tenant_retirement.sweep", retire)
    client = unittest.mock.Mock()
    sm = unittest.mock.Mock()
    settings = unittest.mock.Mock()
    await _sweep_privacy_deletes(client, sm, settings)
    await _sweep_privacy_deletes(client, sm, settings)
    assert sweep.await_count == 2, "account erasures are retried after a failure"
    assert retire.await_count == 2, "tenant retirement cleanup is retried after a failure"


async def test_app_vault_archive_retries_after_failure(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    tenant = await make_tenant(db_session)
    await github_issued_tokens.register_headless_app_session(
        db_session,
        session_id="retry-vault-session",
        tenant_id=tenant.id,
        vault_id="retry-vault",
    )
    await github_issued_tokens.finish_headless_app_session(
        db_session, session_id="retry-vault-session"
    )
    await db_session.commit()
    archive = unittest.mock.AsyncMock(side_effect=[RuntimeError("temporary failure"), None])
    anthropic = SimpleNamespace(beta=SimpleNamespace(vaults=SimpleNamespace(archive=archive)))

    await _close_github_app_sessions(anthropic, db_session_factory, fernet=None)
    async with db_session_factory() as session:
        assert (
            len(await github_issued_tokens.list_closed_app_sessions(session, now=datetime.now(UTC)))
            == 1
        )

    await _close_github_app_sessions(anthropic, db_session_factory, fernet=None)
    async with db_session_factory() as session:
        assert (
            await github_issued_tokens.list_closed_app_sessions(session, now=datetime.now(UTC))
            == []
        )
    assert archive.await_count == 2


async def test_mcp_app_session_refreshes_before_token_expiry(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    agent_id = uuid.uuid4()
    await github_issued_tokens.register_app_session_vault(
        db_session,
        session_id="mcp-refresh",
        tenant_id=tenant.id,
        vault_id="mcp-vault",
        is_unmapped=True,
        is_mcp=True,
        agent_id=agent_id,
        account_id=account.id,
        repo_urls=("https://github.com/acme/repo",),
        repo_resource_ids={"https://github.com/acme/repo": "res-1"},
    )
    fernet = build_multifernet((Fernet.generate_key().decode(),))
    pending = await github_issued_tokens.create_pending(
        db_session,
        tenant_id=tenant.id,
        agent_id=agent_id,
        session_id="mcp-refresh",
        installation_id=1,
        repo_ids=[11],
        permissions={"contents": "read"},
        grant_versions={"grant:11": 1, "authorization:11": 1},
        expires_at=datetime.now(UTC) + timedelta(minutes=10),
    )
    await github_issued_tokens.store_token(
        db_session, token_id=pending.token_id, token="test-token", fernet=fernet
    )
    await github_issued_tokens.mark_delivered(db_session, token_id=pending.token_id)
    await db_session.execute(
        text(
            "UPDATE github_app_session_vaults SET last_started_at = :started "
            "WHERE session_id = 'mcp-refresh'"
        ),
        {"started": datetime.now(UTC) - timedelta(minutes=20)},
    )
    await db_session.commit()
    desired = unittest.mock.AsyncMock(
        return_value=RepoState(("https://github.com/acme/repo",), {11: {"contents": "read"}}, True)
    )
    rotate = unittest.mock.AsyncMock(return_value=AppSessionAccess((), (), None))
    monkeypatch.setattr("daimon.adapters.scheduler.main.effective_repo_state", desired)
    monkeypatch.setattr("daimon.adapters.scheduler.main.rotate_live_app_tokens", rotate)
    checks: dict[str, datetime] = {}
    monkeypatch.setattr("daimon.adapters.scheduler.main._last_app_access_checks", checks)
    retrieve = unittest.mock.AsyncMock(return_value=SimpleNamespace(status="idle"))
    anthropic = SimpleNamespace(beta=SimpleNamespace(sessions=SimpleNamespace(retrieve=retrieve)))
    await _refresh_github_app_sessions(
        anthropic,
        db_session_factory,
        settings=Settings.model_validate(
            {
                "database": {"url": "postgresql+asyncpg://localhost/test"},
                "anthropic": {"api_key": "test"},
            }
        ),
        fernet=fernet,
    )
    rotate.assert_awaited_once()
    assert rotate.await_args.kwargs["session_id"] == "mcp-refresh"
    assert rotate.await_args.kwargs["resource_ids"] == {"https://github.com/acme/repo": "res-1"}
    checks.clear()
    rotate.reset_mock()
    rotate.side_effect = RuntimeError("mint failed")
    for _ in range(2):
        await _refresh_github_app_sessions(
            anthropic,
            db_session_factory,
            settings=Settings.model_validate(
                {
                    "database": {"url": "postgresql+asyncpg://localhost/test"},
                    "anthropic": {"api_key": "test"},
                }
            ),
            fernet=fernet,
        )
    assert rotate.await_count == 1
    assert "mcp-refresh" in checks


_MINT_UNAVAILABLE = "GitHub access is temporarily unavailable. Try again."


def _mint_unavailable(cause: BaseException | None = None) -> GitHubTokenMintUnavailable:
    """The error the mint raises, wrapping its cause (a 503 unless told otherwise)."""
    if cause is None:
        cause = _github_status_error(503)
    error = GitHubTokenMintUnavailable(_MINT_UNAVAILABLE)
    error.__cause__ = cause
    return error


def _github_status_error(status: int) -> httpx.HTTPStatusError:
    request = httpx.Request("POST", "https://api.github.com/app/installations/1/access_tokens")
    return httpx.HTTPStatusError(
        "status", request=request, response=httpx.Response(status, request=request)
    )


async def _refresh_mcp_session_that_fails(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
    error: Exception,
    *,
    token_expires_in: timedelta | None = None,
) -> Sequence[Mapping[str, Any]]:
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    url = "https://github.com/acme/failing"
    agent_id = uuid.uuid4()
    await github_issued_tokens.register_app_session_vault(
        db_session,
        session_id=_MCP_FAILING,
        tenant_id=tenant.id,
        vault_id="failing-vault",
        is_unmapped=True,
        is_mcp=True,
        agent_id=agent_id,
        account_id=account.id,
        repo_urls=(url,),
    )
    fernet = build_multifernet((Fernet.generate_key().decode(),))
    if token_expires_in is not None:
        pending = await github_issued_tokens.create_pending(
            db_session,
            tenant_id=tenant.id,
            agent_id=agent_id,
            session_id=_MCP_FAILING,
            installation_id=1,
            repo_ids=[11],
            permissions={"contents": "read"},
            grant_versions={"grant:11": 1, "authorization:11": 1},
            expires_at=datetime.now(UTC) + token_expires_in,
        )
        await github_issued_tokens.store_token(
            db_session, token_id=pending.token_id, token="t", fernet=fernet
        )
        await github_issued_tokens.mark_delivered(db_session, token_id=pending.token_id)
    await db_session.commit()
    monkeypatch.setattr(
        "daimon.adapters.scheduler.main.effective_repo_state",
        unittest.mock.AsyncMock(return_value=RepoState((url,), {11: {"contents": "read"}}, True)),
    )
    monkeypatch.setattr(
        "daimon.adapters.scheduler.main.rotate_live_app_tokens",
        unittest.mock.AsyncMock(side_effect=error),
    )
    retrieve = unittest.mock.AsyncMock(return_value=SimpleNamespace(status="running"))
    anthropic = SimpleNamespace(beta=SimpleNamespace(sessions=SimpleNamespace(retrieve=retrieve)))
    settings = Settings.model_validate(
        {
            "database": {"url": "postgresql+asyncpg://localhost/test"},
            "anthropic": {"api_key": "test"},
        }
    )
    with structlog.testing.capture_logs() as logs:
        await _refresh_github_app_sessions(
            anthropic,
            db_session_factory,
            settings=settings,
            fernet=fernet,
        )
    return logs


_MCP_FAILING = "mcp-failing-session"


async def test_mcp_refresh_defers_a_first_github_mint_outage_at_warning(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
    fresh_refresh_state: dict[str, tuple[int, datetime]],
) -> None:
    error = _mint_unavailable()
    logs = await _refresh_mcp_session_that_fails(db_session, db_session_factory, monkeypatch, error)
    [deferred] = _events(logs, "scheduler.github_mcp_app_session_refresh.deferred")
    assert deferred["log_level"] == "warning"
    assert deferred["session_id"] == _MCP_FAILING
    assert deferred["consecutive_failures"] == 1
    assert _events(logs, "scheduler.github_mcp_app_session_refresh.failed") == []
    assert [entry for entry in logs if entry["log_level"] == "error"] == []


async def test_mcp_refresh_keeps_the_error_for_other_failures(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
    fresh_refresh_state: dict[str, tuple[int, datetime]],
) -> None:
    logs = await _refresh_mcp_session_that_fails(
        db_session, db_session_factory, monkeypatch, RuntimeError("vault exploded")
    )
    [failed] = _events(logs, "scheduler.github_mcp_app_session_refresh.failed")
    assert failed["log_level"] == "error"
    assert _events(logs, "scheduler.github_mcp_app_session_refresh.deferred") == []


async def test_mcp_refresh_alerts_when_a_github_mint_outage_outlasts_the_retry_budget(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
    fresh_refresh_state: dict[str, tuple[int, datetime]],
) -> None:
    fresh_refresh_state[_MCP_FAILING] = (4, datetime.now(UTC) - timedelta(seconds=1))
    logs = await _refresh_mcp_session_that_fails(
        db_session, db_session_factory, monkeypatch, _mint_unavailable()
    )
    [failed] = _events(logs, "scheduler.github_mcp_app_session_refresh.failed")
    assert failed["log_level"] == "error"


_NON_TRANSIENT_CAUSES = [
    pytest.param(_github_status_error(401), id="401"),
    pytest.param(_github_status_error(403), id="403"),
    pytest.param(RuntimeError("bug in the mint"), id="unknown"),
]
_TRANSIENT_CAUSES = [
    pytest.param(_github_status_error(503), id="503"),
    pytest.param(_github_status_error(429), id="429"),
    pytest.param(httpx.ReadTimeout("slow"), id="timeout"),
    pytest.param(httpx.ConnectError("down"), id="connect"),
]


@pytest.mark.parametrize("cause", _NON_TRANSIENT_CAUSES)
async def test_mcp_refresh_keeps_the_error_when_the_mint_cause_is_not_transient(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
    fresh_refresh_state: dict[str, tuple[int, datetime]],
    cause: BaseException,
) -> None:
    logs = await _refresh_mcp_session_that_fails(
        db_session, db_session_factory, monkeypatch, _mint_unavailable(cause)
    )
    assert len(_events(logs, "scheduler.github_mcp_app_session_refresh.failed")) == 1
    assert _events(logs, "scheduler.github_mcp_app_session_refresh.deferred") == []


@pytest.mark.parametrize("cause", _TRANSIENT_CAUSES)
async def test_mcp_refresh_defers_a_transient_mint_cause(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
    fresh_refresh_state: dict[str, tuple[int, datetime]],
    cause: BaseException,
) -> None:
    logs = await _refresh_mcp_session_that_fails(
        db_session, db_session_factory, monkeypatch, _mint_unavailable(cause)
    )
    assert len(_events(logs, "scheduler.github_mcp_app_session_refresh.deferred")) == 1
    assert _events(logs, "scheduler.github_mcp_app_session_refresh.failed") == []


async def test_mcp_refresh_alerts_after_a_restart_when_the_token_is_about_to_expire(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
    fresh_refresh_state: dict[str, tuple[int, datetime]],
) -> None:
    # The failure count is empty (a restart reset it), yet the token has 2 minutes left.
    logs = await _refresh_mcp_session_that_fails(
        db_session,
        db_session_factory,
        monkeypatch,
        _mint_unavailable(),
        token_expires_in=timedelta(minutes=2),
    )
    assert len(_events(logs, "scheduler.github_mcp_app_session_refresh.failed")) == 1
    assert _events(logs, "scheduler.github_mcp_app_session_refresh.deferred") == []


async def test_mcp_coverage_refusal_backs_off_next_tick_during_active_turn(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
    fresh_refresh_state: dict[str, tuple[int, datetime]],
) -> None:
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    session_id = f"mcp-refused-{uuid.uuid4()}"
    url = "https://github.com/acme/refused"
    await github_issued_tokens.register_app_session_vault(
        db_session,
        session_id=session_id,
        tenant_id=tenant.id,
        vault_id="refused-vault",
        is_unmapped=True,
        is_mcp=True,
        agent_id=uuid.uuid4(),
        account_id=account.id,
        repo_urls=(url,),
    )
    await db_session.commit()
    monkeypatch.setattr(
        "daimon.adapters.scheduler.main.effective_repo_state",
        unittest.mock.AsyncMock(return_value=RepoState((url,), {11: {"contents": "read"}}, True)),
    )
    rotate = unittest.mock.AsyncMock(return_value=SimpleNamespace(excluded_repo_urls=(url,)))
    monkeypatch.setattr("daimon.adapters.scheduler.main.rotate_live_app_tokens", rotate)
    retrieve = unittest.mock.AsyncMock(return_value=SimpleNamespace(status="running"))
    anthropic = SimpleNamespace(beta=SimpleNamespace(sessions=SimpleNamespace(retrieve=retrieve)))
    settings = Settings.model_validate(
        {
            "database": {"url": "postgresql+asyncpg://localhost/test"},
            "anthropic": {"api_key": "test"},
        }
    )
    fernet = build_multifernet((Fernet.generate_key().decode(),))
    before = datetime.now(UTC)
    await _refresh_github_app_sessions(
        anthropic, db_session_factory, settings=settings, fernet=fernet
    )
    rotate.assert_awaited_once()
    assert rotate.await_args.kwargs["active_turn"] is True
    count, retry_at = fresh_refresh_state[session_id]
    assert count == 1
    assert before + timedelta(minutes=1) <= retry_at <= datetime.now(UTC) + timedelta(minutes=1)
    await _refresh_github_app_sessions(
        anthropic, db_session_factory, settings=settings, fernet=fernet
    )
    assert rotate.await_count == 1


async def test_running_mcp_turn_refreshes_across_three_token_expiries(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(
        "daimon.adapters.scheduler.main.session_token_needs_rotation",
        unittest.mock.AsyncMock(return_value=False),
    )
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    agent_id = uuid.uuid4()
    session_id = f"mcp-long-turn-{uuid.uuid4()}"
    started = datetime.now(UTC)
    await github_issued_tokens.register_app_session_vault(
        db_session,
        session_id=session_id,
        tenant_id=tenant.id,
        vault_id="long-turn-vault",
        is_unmapped=True,
        is_mcp=True,
        agent_id=agent_id,
        account_id=account.id,
        repo_urls=("https://github.com/acme/repo",),
        repo_resource_ids={"https://github.com/acme/repo": "res-1"},
    )
    fernet = build_multifernet((Fernet.generate_key().decode(),))
    pending = await github_issued_tokens.create_pending(
        db_session,
        tenant_id=tenant.id,
        agent_id=agent_id,
        session_id=session_id,
        installation_id=1,
        repo_ids=[11],
        permissions={"contents": "read"},
        grant_versions={"grant:11": 1, "authorization:11": 1},
        expires_at=started + timedelta(hours=1),
    )
    await github_issued_tokens.store_token(
        db_session, token_id=pending.token_id, token="test-token", fernet=fernet
    )
    await github_issued_tokens.mark_delivered(db_session, token_id=pending.token_id)
    await db_session.commit()

    clock = {"now": started}

    class Clock(datetime):
        @classmethod
        def now(cls, tz: object = None) -> datetime:
            return clock["now"]

    monkeypatch.setattr("daimon.adapters.scheduler.main.datetime", Clock)
    monkeypatch.setattr(
        "daimon.adapters.scheduler.main.effective_repo_state",
        unittest.mock.AsyncMock(
            return_value=RepoState(
                ("https://github.com/acme/repo",), {11: {"contents": "read"}}, True
            )
        ),
    )
    rotations: list[datetime] = []

    async def rotate(*args: object, **kwargs: object) -> None:
        assert kwargs["active_turn"] is True
        rotations.append(clock["now"])
        async with db_session_factory.begin() as session:
            await session.execute(
                text("UPDATE github_issued_tokens SET expires_at = :expires WHERE token_id = :id"),
                {"expires": clock["now"] + timedelta(hours=1), "id": pending.token_id},
            )

    monkeypatch.setattr("daimon.adapters.scheduler.main.rotate_live_app_tokens", rotate)
    archive = unittest.mock.AsyncMock()
    anthropic = SimpleNamespace(
        beta=SimpleNamespace(
            sessions=SimpleNamespace(
                retrieve=unittest.mock.AsyncMock(return_value=SimpleNamespace(status="running")),
                archive=archive,
            ),
            vaults=SimpleNamespace(archive=archive),
        )
    )
    settings = Settings.model_validate(
        {
            "database": {"url": "postgresql+asyncpg://localhost/test"},
            "anthropic": {"api_key": "test"},
        }
    )
    for minutes in (0, 50, 105, 160, 180):
        clock["now"] = started + timedelta(minutes=minutes)
        await _refresh_github_app_sessions(
            anthropic, db_session_factory, settings=settings, fernet=fernet
        )
        await _close_github_app_sessions(anthropic, db_session_factory, fernet=fernet)
    assert rotations == [started + timedelta(minutes=offset) for offset in (50, 105, 160)]
    archive.assert_not_awaited()
    async with db_session_factory() as session:
        assert await github_issued_tokens.list_closed_app_sessions(session, now=clock["now"]) == []


def _mapped_app_session(
    *,
    active_turn: bool = True,
    started_ago: timedelta = timedelta(hours=1),
    expires_in: timedelta = timedelta(minutes=10),
) -> SimpleNamespace:
    expires_at = datetime.now(UTC) + expires_in
    url = "https://github.com/acme/repo"
    return SimpleNamespace(
        mapping=SimpleNamespace(
            id=uuid.UUID(int=1),
            tenant_id=uuid.UUID(int=2),
            account_id=uuid.UUID(int=3),
            ma_session_id="mapped-active-turn",
            active_turn_message_id="turn-1" if active_turn else None,
            active_turn_started_at=datetime.now(UTC) - started_ago if active_turn else None,
            effective_config=SimpleNamespace(
                vault_id="mapped-vault",
                repo_urls=(url,),
                repo_resource_ids={url: "res-1"},
                unavailable_repos=(),
                unavailable_notice_pending=(),
            ),
        ),
        agent_id=uuid.UUID(int=4),
        expires_at=expires_at,
        last_expires_at=expires_at,
        permissions_by_repo={11: {"contents": "read"}},
    )


async def _refresh_mapped(
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
    listed: list[list[SimpleNamespace]],
    *,
    rotate: unittest.mock.AsyncMock | None = None,
    desired: tuple[tuple[str, ...], dict[int, dict[str, str]]] = (
        ("https://github.com/acme/other",),
        {11: {"contents": "none"}},
    ),
) -> tuple[unittest.mock.AsyncMock, unittest.mock.AsyncMock, unittest.mock.AsyncMock]:
    """Run the mapped refresh; ``listed`` is the pre-fence then in-fence mapping read."""
    lister = unittest.mock.AsyncMock(side_effect=listed)
    monkeypatch.setattr("daimon.adapters.scheduler.main.list_live_app_sessions", lister)
    monkeypatch.setattr(
        "daimon.adapters.scheduler.main.list_live_app_session_ids",
        unittest.mock.AsyncMock(return_value={item.mapping.ma_session_id for item in listed[0]}),
    )
    monkeypatch.setattr(
        "daimon.adapters.scheduler.main.list_live_mcp_app_sessions",
        unittest.mock.AsyncMock(return_value=[]),
    )
    monkeypatch.setattr(
        "daimon.adapters.scheduler.main.effective_repo_state",
        unittest.mock.AsyncMock(return_value=RepoState(*desired, True)),
    )
    monkeypatch.setattr("daimon.adapters.scheduler.main.mark_dead", unittest.mock.AsyncMock())
    monkeypatch.setattr(
        "daimon.adapters.scheduler.main.revoke_session_tokens", unittest.mock.AsyncMock()
    )
    monkeypatch.setattr(
        "daimon.adapters.scheduler.main.archive_app_vault", unittest.mock.AsyncMock()
    )
    rotate = rotate or unittest.mock.AsyncMock()
    monkeypatch.setattr("daimon.adapters.scheduler.main.rotate_live_app_tokens", rotate)
    archive = unittest.mock.AsyncMock()
    anthropic = SimpleNamespace(beta=SimpleNamespace(sessions=SimpleNamespace(archive=archive)))
    anthropic.with_options = unittest.mock.Mock(return_value=anthropic)
    anthropic.with_middleware = unittest.mock.Mock(return_value=anthropic)
    await _refresh_github_app_sessions(
        anthropic,
        db_session_factory,
        settings=Settings.model_validate(
            {
                "database": {"url": "postgresql+asyncpg://localhost/test"},
                "anthropic": {"api_key": "test"},
            }
        ),
        fernet=build_multifernet((Fernet.generate_key().decode(),)),
    )
    return lister, rotate, archive


@pytest.fixture
def fresh_refresh_state(monkeypatch: pytest.MonkeyPatch) -> dict[str, tuple[int, datetime]]:
    failures: dict[str, tuple[int, datetime]] = {}
    monkeypatch.setattr("daimon.adapters.scheduler.main._last_app_access_checks", {})
    monkeypatch.setattr("daimon.adapters.scheduler.main._app_refresh_failures", failures)
    monkeypatch.setattr("daimon.adapters.scheduler.main._app_refresh_retired", {})
    monkeypatch.setattr("daimon.adapters.scheduler.main._mcp_running_since", {})
    return failures


async def test_mapped_active_turn_rotates_without_archiving(
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
    fresh_refresh_state: dict[str, tuple[int, datetime]],
) -> None:
    item = _mapped_app_session()
    lister, rotate, archive = await _refresh_mapped(
        db_session_factory, monkeypatch, [[item], [item]]
    )
    rotate.assert_awaited_once()
    assert rotate.await_args.kwargs["active_turn"] is True
    archive.assert_not_awaited()
    assert lister.await_args_list[1].kwargs == {"session_id": "mapped-active-turn"}


async def test_mapped_excluded_working_repo_is_not_archived_before_retry(
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
    fresh_refresh_state: dict[str, tuple[int, datetime]],
) -> None:
    item = _mapped_app_session(active_turn=False)
    url = "https://github.com/acme/repo"
    item.mapping.effective_config.repo_urls = ()
    item.mapping.effective_config.unavailable_repos = (
        (url, datetime.now(UTC) - timedelta(minutes=30)),
    )
    _, rotate, archive = await _refresh_mapped(
        db_session_factory,
        monkeypatch,
        [[item], [item]],
        desired=((url,), {11: {"contents": "read"}}),
    )
    archive.assert_not_awaited()
    rotate.assert_awaited_once()


async def test_mapped_expired_exclusion_is_left_to_the_turn_boundary(
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
    fresh_refresh_state: dict[str, tuple[int, datetime]],
) -> None:
    # Retiring here would drop the refusal and notice history; the next turn
    # replaces the session through the path that carries it.
    item = _mapped_app_session(active_turn=False)
    url = "https://github.com/acme/repo"
    item.mapping.effective_config.repo_urls = ()
    item.mapping.effective_config.unavailable_repos = (
        (url, datetime.now(UTC) - timedelta(minutes=61)),
    )
    _, _, archive = await _refresh_mapped(
        db_session_factory,
        monkeypatch,
        [[item], [item]],
        desired=((url,), {11: {"contents": "read"}}),
    )
    archive.assert_not_awaited()


async def test_mapped_pending_notice_is_left_to_the_turn_boundary(
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
    fresh_refresh_state: dict[str, tuple[int, datetime]],
) -> None:
    item = _mapped_app_session(active_turn=False)
    item.mapping.effective_config.repo_urls = ()
    item.mapping.effective_config.unavailable_notice_pending = ("https://github.com/acme/old",)
    _, _, archive = await _refresh_mapped(
        db_session_factory,
        monkeypatch,
        [[item], [item]],
        desired=(("https://github.com/acme/repo",), {11: {"contents": "read"}}),
    )
    archive.assert_not_awaited()


async def test_idle_mapped_session_renews_only_for_a_turn_or_a_narrowed_live_token(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
    fresh_refresh_state: dict[str, tuple[int, datetime]],
) -> None:
    # Idle, nothing can use a token, and the next turn renews a revoked one at
    # its start; renewing every idle session made one pass outgrow the token.
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    ma_agent_id = "agent_revoked_token"
    agent_id = derive_agent_uuid(tenant_id=tenant.id, ma_agent_id=ma_agent_id)
    session_id = f"mapped-revoked-{uuid.uuid4()}"
    url = "https://github.com/acme/repo"
    await create_thread_session(
        db_session,
        tenant_id=tenant.id,
        platform="discord",
        thread_id=session_id,
        account_id=account.id,
        ma_session_id=session_id,
        ma_agent_id=ma_agent_id,
        effective_config=SessionSnapshot.model_validate(
            {
                "ma_agent_id": ma_agent_id,
                "model_id": "test-model",
                "system_sha256": None,
                "skills_sha256": "skills",
                "environment_id": "environment",
                "github_mode": "app",
                "repo_urls": [url],
                "token_repo_urls": [url],
                "repo_url": None,
                "repo_branch": None,
                "memory_store_id": None,
                "memory_read_only": False,
                "vault_id": "vault-revoked",
                "tools_sha256": "tools",
                "mcp_servers_sha256": "servers",
                "env_sha256": None,
                "agent_version": 1,
                "agent_name": "Agent",
            }
        ),
    )
    await db_session.flush()
    fernet = build_multifernet((Fernet.generate_key().decode(),))
    pending = await github_issued_tokens.create_pending(
        db_session,
        tenant_id=tenant.id,
        agent_id=agent_id,
        session_id=session_id,
        installation_id=1,
        repo_ids=[11],
        permissions={"contents": "write"},
        grant_versions={"grant:11": 1, "authorization:11": 1},
        expires_at=datetime.now(UTC) + timedelta(minutes=45),
    )
    await github_issued_tokens.store_token(
        db_session, token_id=pending.token_id, token="dead", fernet=fernet
    )
    await github_issued_tokens.mark_delivered(db_session, token_id=pending.token_id)
    await github_issued_tokens.mark_revoked(db_session, token_id=pending.token_id)
    await db_session.commit()
    past_failure = (1, datetime.now(UTC) - timedelta(minutes=1))
    fresh_refresh_state.update({session_id: past_failure, "gone": past_failure})
    async with db_session_factory() as session:
        [discovered] = await github_issued_tokens.list_live_app_sessions(session)
    assert discovered.agent_id == agent_id and discovered.expires_at is None
    validate = unittest.mock.Mock(wraps=ThreadSessionRow.model_validate)
    monkeypatch.setattr(ThreadSessionRow, "model_validate", validate)
    rotate = unittest.mock.AsyncMock()
    monkeypatch.setattr("daimon.adapters.scheduler.main.rotate_live_app_tokens", rotate)
    monkeypatch.setattr(
        "daimon.adapters.scheduler.main.effective_repo_state",
        unittest.mock.AsyncMock(return_value=RepoState((url,), {11: {"contents": "write"}}, True)),
    )
    anthropic = SimpleNamespace(beta=SimpleNamespace(sessions=SimpleNamespace()))
    settings = Settings.model_validate(
        {
            "database": {"url": "postgresql+asyncpg://localhost/test"},
            "anthropic": {"api_key": "test"},
        }
    )
    await _refresh_github_app_sessions(
        anthropic, db_session_factory, settings=settings, fernet=fernet
    )
    rotate.assert_not_awaited()
    validate.assert_not_called()
    assert fresh_refresh_state == {session_id: past_failure}
    await db_session.execute(
        text(
            "UPDATE thread_sessions SET active_turn_message_id = 'turn-1', "
            "active_turn_started_at = now() WHERE ma_session_id = :sid"
        ),
        {"sid": session_id},
    )
    await db_session.commit()
    await _refresh_github_app_sessions(
        anthropic, db_session_factory, settings=settings, fernet=fernet
    )
    rotate.assert_awaited_once()
    # One row in the sweep and one in the fenced re-read. The prune pass
    # needs only the ID.
    assert [call.args[0].ma_session_id for call in validate.call_args_list] == [session_id] * 2
    validate.reset_mock()
    # Idle again, holding one expired and one live token from two installations:
    # the live one still gets its access check, and narrowed access replaces it.
    await db_session.execute(
        text(
            "UPDATE thread_sessions SET active_turn_message_id = NULL, "
            "active_turn_started_at = NULL WHERE ma_session_id = :sid"
        ),
        {"sid": session_id},
    )
    expiry_by_repo = {}
    for installation_id, repo_id, expires_in in ((2, 12, -1), (3, 13, 30)):
        row = await github_issued_tokens.create_pending(
            db_session,
            tenant_id=tenant.id,
            agent_id=agent_id,
            session_id=session_id,
            installation_id=installation_id,
            repo_ids=[repo_id],
            permissions={"contents": "write"},
            grant_versions={f"grant:{repo_id}": 1, f"authorization:{repo_id}": 1},
            expires_at=datetime.now(UTC) + timedelta(minutes=45),
        )
        await github_issued_tokens.store_token(
            db_session, token_id=row.token_id, token="live", fernet=fernet
        )
        await github_issued_tokens.mark_delivered(db_session, token_id=row.token_id)
        expiry_by_repo[repo_id] = datetime.now(UTC) + timedelta(minutes=expires_in)
        await db_session.execute(
            text("UPDATE github_issued_tokens SET expires_at = :at WHERE token_id = :id"),
            {"at": expiry_by_repo[repo_id], "id": row.token_id},
        )
    await db_session.commit()
    async with db_session_factory() as session:
        [discovered] = await github_issued_tokens.list_live_app_sessions(
            session, refresh_at=datetime.now(UTC)
        )
    assert discovered.expires_at == expiry_by_repo[12]
    assert discovered.last_expires_at == expiry_by_repo[13]
    assert discovered.permissions_by_repo == {12: {"contents": "write"}, 13: {"contents": "write"}}
    validate.reset_mock()
    monkeypatch.setattr(
        "daimon.adapters.scheduler.main.effective_repo_state",
        unittest.mock.AsyncMock(return_value=RepoState((url,), {12: {"contents": "read"}}, True)),
    )
    await _refresh_github_app_sessions(
        anthropic, db_session_factory, settings=settings, fernet=fernet
    )
    assert rotate.await_count == 2
    assert [call.args[0].ma_session_id for call in validate.call_args_list] == [session_id] * 4


async def test_mapped_refresh_rereads_turn_state_inside_the_fence(
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
    fresh_refresh_state: dict[str, tuple[int, datetime]],
) -> None:
    # The turn finished between the sweep's listing and the fence: the moved
    # repos now archive the session instead of rotating it as an active turn.
    _, rotate, archive = await _refresh_mapped(
        db_session_factory,
        monkeypatch,
        [[_mapped_app_session()], [_mapped_app_session(active_turn=False)]],
    )
    rotate.assert_not_awaited()
    archive.assert_awaited_once_with("mapped-active-turn")


async def test_mapped_turn_older_than_twelve_hours_stops_refreshing(
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
    fresh_refresh_state: dict[str, tuple[int, datetime]],
) -> None:
    item = _mapped_app_session(started_ago=timedelta(hours=12, minutes=1))
    _, rotate, archive = await _refresh_mapped(db_session_factory, monkeypatch, [[item], [item]])
    rotate.assert_not_awaited()
    archive.assert_not_awaited()


_SAME_ACCESS = (("https://github.com/acme/repo",), {11: {"contents": "read"}})
_NARROWED_ACCESS = (("https://github.com/acme/repo",), {11: {"contents": "none"}})


@pytest.mark.parametrize(
    ("active_turn", "desired", "renewed"),
    [
        (True, _SAME_ACCESS, True),
        # Idle: the token lapses and the next turn renews it at its start.
        (False, _SAME_ACCESS, False),
        # Idle with a live token whose access narrowed: still narrowed now.
        (False, _NARROWED_ACCESS, True),
    ],
    ids=["running-turn", "idle", "idle-narrowed"],
)
async def test_mapped_token_is_renewed_only_for_a_running_turn_or_lost_access(
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
    fresh_refresh_state: dict[str, tuple[int, datetime]],
    active_turn: bool,
    desired: tuple[tuple[str, ...], dict[int, dict[str, str]]],
    renewed: bool,
) -> None:
    item = _mapped_app_session(active_turn=active_turn, expires_in=timedelta(minutes=10))
    monkeypatch.setattr(
        "daimon.adapters.scheduler.main.session_token_needs_rotation",
        unittest.mock.AsyncMock(return_value=False),
    )
    _, rotate, archive = await _refresh_mapped(
        db_session_factory, monkeypatch, [[item], [item]], desired=desired
    )
    assert rotate.await_count == int(renewed)
    archive.assert_not_awaited()


async def test_mapped_refresh_reads_the_clock_per_session(
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
    fresh_refresh_state: dict[str, tuple[int, datetime]],
) -> None:
    # The second token was not due when the pass began, but is by the time the
    # pass reaches it; a pass-wide clock left it to expire before the next pass.
    clock = {"now": datetime.now(UTC)}

    class Clock(datetime):
        @classmethod
        def now(cls, tz: object = None) -> datetime:
            return clock["now"]

    first = _mapped_app_session(expires_in=timedelta(minutes=50))
    first.mapping.ma_session_id = "first"
    second = _mapped_app_session(expires_in=timedelta(minutes=20))
    second.mapping.ma_session_id = "second"

    async def slow_access_check(*_args: object, **_kwargs: object) -> object:
        clock["now"] += timedelta(minutes=10)
        return RepoState(*_SAME_ACCESS, True)

    monkeypatch.setattr("daimon.adapters.scheduler.main.datetime", Clock)
    monkeypatch.setattr(
        "daimon.adapters.scheduler.main.session_token_needs_rotation",
        unittest.mock.AsyncMock(return_value=False),
    )
    rotate = unittest.mock.AsyncMock()
    lister = unittest.mock.AsyncMock(side_effect=[[first, second], [first], [second]])
    monkeypatch.setattr("daimon.adapters.scheduler.main.list_live_app_sessions", lister)
    monkeypatch.setattr(
        "daimon.adapters.scheduler.main.list_live_app_session_ids",
        unittest.mock.AsyncMock(return_value={"first", "second"}),
    )
    monkeypatch.setattr(
        "daimon.adapters.scheduler.main.list_live_mcp_app_sessions",
        unittest.mock.AsyncMock(return_value=[]),
    )
    monkeypatch.setattr(
        "daimon.adapters.scheduler.main.effective_repo_state",
        unittest.mock.AsyncMock(side_effect=slow_access_check),
    )
    monkeypatch.setattr("daimon.adapters.scheduler.main.rotate_live_app_tokens", rotate)
    await _refresh_github_app_sessions(
        SimpleNamespace(),
        db_session_factory,
        settings=Settings.model_validate(
            {
                "database": {"url": "postgresql+asyncpg://localhost/test"},
                "anthropic": {"api_key": "test"},
            }
        ),
        fernet=build_multifernet((Fernet.generate_key().decode(),)),
    )
    assert [call.kwargs["session_id"] for call in rotate.await_args_list] == ["second"]


async def test_failed_refresh_backs_off_exponentially(
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
    fresh_refresh_state: dict[str, tuple[int, datetime]],
) -> None:
    item = _mapped_app_session()
    rotate = unittest.mock.AsyncMock(side_effect=RuntimeError("mint failed"))

    async def failing_tick(delay: timedelta) -> None:
        before = datetime.now(UTC)
        await _refresh_mapped(db_session_factory, monkeypatch, [[item], [item]], rotate=rotate)
        _, retry_at = fresh_refresh_state["mapped-active-turn"]
        assert before + delay <= retry_at <= datetime.now(UTC) + delay

    await failing_tick(timedelta(minutes=1))
    assert fresh_refresh_state["mapped-active-turn"][0] == 1
    # Still backing off: the next tick neither reads nor mints.
    await _refresh_mapped(db_session_factory, monkeypatch, [[item]], rotate=rotate)
    assert rotate.await_count == 1
    for expected in (2, 4, 8, 16, 30, 30):
        fresh_refresh_state["mapped-active-turn"] = (
            fresh_refresh_state["mapped-active-turn"][0],
            datetime.now(UTC) - timedelta(seconds=1),
        )
        await failing_tick(timedelta(minutes=expected))
    rotate.side_effect = None
    fresh_refresh_state["mapped-active-turn"] = (7, datetime.now(UTC) - timedelta(seconds=1))
    await _refresh_mapped(db_session_factory, monkeypatch, [[item], [item]], rotate=rotate)
    assert "mapped-active-turn" not in fresh_refresh_state


@pytest.fixture
def retired_refresh_state(
    fresh_refresh_state: dict[str, tuple[int, datetime]], monkeypatch: pytest.MonkeyPatch
) -> dict[str, str]:
    retired: dict[str, str] = {}
    monkeypatch.setattr("daimon.adapters.scheduler.main._app_refresh_retired", retired)
    return retired


_ARCHIVED_400 = (
    anthropic.BadRequestError,
    400,
    "invalid_request_error",
    "Cannot update resources on an archived session",
)
_GONE_404 = (anthropic.NotFoundError, 404, "not_found_error", "Session not found: sesn_011")
_SESSION = "mapped-active-turn"


def _api_error(
    kind: type[anthropic.APIStatusError], status: int, error_type: str, message: str
) -> anthropic.APIStatusError:
    """Build the error the SDK raises: message and body come from the response JSON."""
    body = {
        "type": "error",
        "error": {"type": error_type, "message": message},
        "request_id": "req_011",
    }
    response = httpx.Response(
        status,
        json=body,
        request=httpx.Request("POST", "https://api.anthropic.com/v1/sessions/sesn_011"),
    )
    return kind(f"Error code: {status} - {body}", response=response, body=body)


def _session_record(*, archived: bool = False, status: str = "idle") -> SimpleNamespace:
    return SimpleNamespace(
        archived_at=datetime.now(UTC) if archived else None,
        status=status,
    )


def _patch_retrieve(
    monkeypatch: pytest.MonkeyPatch,
    *,
    record: SimpleNamespace | None = None,
    error: BaseException | None = None,
) -> unittest.mock.AsyncMock:
    retrieve = unittest.mock.AsyncMock(return_value=record, side_effect=error)
    monkeypatch.setattr("daimon.adapters.scheduler.main.retrieve_session_record", retrieve)
    return retrieve


def _events(logs: Sequence[Mapping[str, Any]], event: str) -> list[Mapping[str, Any]]:
    return [entry for entry in logs if entry["event"] == event]


@pytest.mark.parametrize(
    ("failure", "confirm", "reason"),
    [
        pytest.param(
            _ARCHIVED_400, {"record": _session_record(archived=True)}, "session_archived", id="400"
        ),
        pytest.param(
            _ARCHIVED_400,
            {"record": _session_record(status="terminated")},
            "session_archived",
            id="400-terminated",
        ),
        pytest.param(
            _GONE_404,
            {"error": _api_error(*_GONE_404)},
            "session_not_found",
            id="404",
        ),
    ],
)
async def test_refresh_retires_a_session_ma_reports_gone(
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
    retired_refresh_state: dict[str, str],
    fresh_refresh_state: dict[str, tuple[int, datetime]],
    failure: tuple[type[anthropic.APIStatusError], int, str, str],
    confirm: dict[str, Any],
    reason: str,
) -> None:
    item = _mapped_app_session()
    rotate = unittest.mock.AsyncMock(side_effect=_api_error(*failure))
    retrieve = _patch_retrieve(monkeypatch, **confirm)
    with structlog.testing.capture_logs() as logs:
        await _refresh_mapped(db_session_factory, monkeypatch, [[item], [item]], rotate=rotate)
    assert retired_refresh_state == {_SESSION: reason}
    assert _SESSION not in fresh_refresh_state
    assert retrieve.await_count == 1
    assert retrieve.await_args is not None
    assert retrieve.await_args.args[1] == _SESSION
    scope = retrieve.await_args.kwargs["scope"]
    assert (scope.tenant_id, scope.account_id) == (
        str(item.mapping.tenant_id),
        str(item.mapping.account_id),
    )
    assert scope.authorization_id == "scheduler:refresh_github_app_sessions"
    [retired] = _events(logs, "scheduler.github_app_session_refresh.retired")
    assert retired["log_level"] == "info"
    assert {key: retired[key] for key in retired if key not in ("event", "log_level")} == {
        "session_id": _SESSION,
        "reason": reason,
    }
    assert _events(logs, "scheduler.github_app_session_refresh.failed") == []

    # Next tick, past the due checks and with the old backoff expired: no mint, no
    # read. Without the retired state the same tick tries again.
    fresh_refresh_state[_SESSION] = (1, datetime.now(UTC) - timedelta(seconds=1))
    lister, _, _ = await _refresh_mapped(db_session_factory, monkeypatch, [[item]], rotate=rotate)
    assert rotate.await_count == 1
    assert retrieve.await_count == 1
    lister.assert_awaited_once()  # The prune uses the ID listing.
    retired_refresh_state.clear()
    await _refresh_mapped(db_session_factory, monkeypatch, [[item], [item]], rotate=rotate)
    assert rotate.await_count == 2


async def test_refresh_keeps_backing_off_when_ma_still_shows_the_session_live(
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
    retired_refresh_state: dict[str, str],
    fresh_refresh_state: dict[str, tuple[int, datetime]],
) -> None:
    item = _mapped_app_session()
    rotate = unittest.mock.AsyncMock(side_effect=_api_error(*_ARCHIVED_400))
    retrieve = _patch_retrieve(monkeypatch, record=_session_record())
    with structlog.testing.capture_logs() as logs:
        await _refresh_mapped(db_session_factory, monkeypatch, [[item], [item]], rotate=rotate)
    retrieve.assert_awaited_once()
    assert retired_refresh_state == {}
    assert fresh_refresh_state[_SESSION][0] == 1
    assert len(_events(logs, "scheduler.github_app_session_refresh.failed")) == 1
    assert _events(logs, "scheduler.github_app_session_refresh.retired") == []


@pytest.mark.parametrize(
    "confirm_error",
    [
        _api_error(anthropic.InternalServerError, 500, "api_error", "Internal server error"),
        anthropic.APITimeoutError(request=httpx.Request("GET", "https://api.anthropic.com")),
    ],
    ids=["500", "timeout"],
)
async def test_refresh_does_not_retire_when_the_confirming_read_fails(
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
    retired_refresh_state: dict[str, str],
    fresh_refresh_state: dict[str, tuple[int, datetime]],
    confirm_error: Exception,
) -> None:
    item = _mapped_app_session()
    rotate = unittest.mock.AsyncMock(side_effect=_api_error(*_ARCHIVED_400))
    retrieve = _patch_retrieve(monkeypatch, error=confirm_error)
    with structlog.testing.capture_logs() as logs:
        await _refresh_mapped(db_session_factory, monkeypatch, [[item], [item]], rotate=rotate)
    retrieve.assert_awaited_once()
    assert retired_refresh_state == {}
    assert fresh_refresh_state[_SESSION][0] == 1
    assert len(_events(logs, "scheduler.github_app_session_refresh.failed")) == 1


_REQUEST = httpx.Request("POST", "https://api.anthropic.com/v1/sessions/sesn_011")


@pytest.mark.parametrize(
    "error",
    [
        _api_error(anthropic.BadRequestError, 400, "invalid_request_error", "Invalid resource id"),
        _api_error(anthropic.NotFoundError, 404, "not_found_error", "Vault not found: vlt_011"),
        _api_error(anthropic.AuthenticationError, 401, "authentication_error", "invalid x-api-key"),
        _api_error(anthropic.PermissionDeniedError, 403, "permission_error", "Forbidden"),
        _api_error(anthropic.ConflictError, 409, "invalid_request_error", "Conflict"),
        _api_error(anthropic.RateLimitError, 429, "rate_limit_error", "Rate limited"),
        _api_error(anthropic.InternalServerError, 500, "api_error", "Internal server error"),
        _api_error(anthropic.InternalServerError, 529, "overloaded_error", "Overloaded"),
        httpx.ReadTimeout("timed out"),
        anthropic.APITimeoutError(request=_REQUEST),
        anthropic.APIConnectionError(request=_REQUEST),
    ],
    ids=[
        "other-400",
        "vault-404",
        "401",
        "403",
        "409",
        "429",
        "500",
        "529",
        "httpx-timeout",
        "api-timeout",
        "connection",
    ],
)
async def test_refresh_keeps_backing_off_on_any_other_failure(
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
    retired_refresh_state: dict[str, str],
    fresh_refresh_state: dict[str, tuple[int, datetime]],
    error: Exception,
) -> None:
    item = _mapped_app_session()
    rotate = unittest.mock.AsyncMock(side_effect=error)
    retrieve = _patch_retrieve(monkeypatch, record=_session_record(archived=True))
    with structlog.testing.capture_logs() as logs:
        await _refresh_mapped(db_session_factory, monkeypatch, [[item], [item]], rotate=rotate)
    retrieve.assert_not_awaited()
    assert retired_refresh_state == {}
    assert fresh_refresh_state[_SESSION][0] == 1
    assert len(_events(logs, "scheduler.github_app_session_refresh.failed")) == 1
    assert _events(logs, "scheduler.github_app_session_refresh.retired") == []


async def test_refresh_defers_a_first_github_mint_outage_at_warning(
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
    retired_refresh_state: dict[str, str],
    fresh_refresh_state: dict[str, tuple[int, datetime]],
) -> None:
    item = _mapped_app_session()
    rotate = unittest.mock.AsyncMock(side_effect=_mint_unavailable())
    with structlog.testing.capture_logs() as logs:
        await _refresh_mapped(db_session_factory, monkeypatch, [[item], [item]], rotate=rotate)
    [deferred] = _events(logs, "scheduler.github_app_session_refresh.deferred")
    assert deferred["log_level"] == "warning"
    assert deferred["session_id"] == _SESSION
    assert deferred["consecutive_failures"] == 1
    assert _events(logs, "scheduler.github_app_session_refresh.failed") == []
    assert [entry for entry in logs if entry["log_level"] == "error"] == []
    assert fresh_refresh_state[_SESSION][0] == 1


async def test_refresh_alerts_when_a_github_mint_outage_outlasts_the_retry_budget(
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
    retired_refresh_state: dict[str, str],
    fresh_refresh_state: dict[str, tuple[int, datetime]],
) -> None:
    item = _mapped_app_session()
    rotate = unittest.mock.AsyncMock(side_effect=_mint_unavailable())
    fresh_refresh_state[_SESSION] = (4, datetime.now(UTC) - timedelta(seconds=1))
    with structlog.testing.capture_logs() as logs:
        await _refresh_mapped(db_session_factory, monkeypatch, [[item], [item]], rotate=rotate)
    [failed] = _events(logs, "scheduler.github_app_session_refresh.failed")
    assert failed["log_level"] == "error"
    assert _events(logs, "scheduler.github_app_session_refresh.deferred") == []
    assert fresh_refresh_state[_SESSION][0] == 5


async def test_refresh_keeps_the_error_for_a_non_retryable_failure_on_the_first_try(
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
    retired_refresh_state: dict[str, str],
    fresh_refresh_state: dict[str, tuple[int, datetime]],
) -> None:
    item = _mapped_app_session()
    rotate = unittest.mock.AsyncMock(side_effect=RuntimeError("vault exploded"))
    with structlog.testing.capture_logs() as logs:
        await _refresh_mapped(db_session_factory, monkeypatch, [[item], [item]], rotate=rotate)
    [failed] = _events(logs, "scheduler.github_app_session_refresh.failed")
    assert failed["log_level"] == "error"
    assert _events(logs, "scheduler.github_app_session_refresh.deferred") == []


@pytest.mark.parametrize("cause", _NON_TRANSIENT_CAUSES)
async def test_refresh_keeps_the_error_when_the_mint_cause_is_not_transient(
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
    retired_refresh_state: dict[str, str],
    fresh_refresh_state: dict[str, tuple[int, datetime]],
    cause: BaseException,
) -> None:
    item = _mapped_app_session()
    rotate = unittest.mock.AsyncMock(side_effect=_mint_unavailable(cause))
    with structlog.testing.capture_logs() as logs:
        await _refresh_mapped(db_session_factory, monkeypatch, [[item], [item]], rotate=rotate)
    assert len(_events(logs, "scheduler.github_app_session_refresh.failed")) == 1
    assert _events(logs, "scheduler.github_app_session_refresh.deferred") == []


@pytest.mark.parametrize("cause", _TRANSIENT_CAUSES)
async def test_refresh_defers_a_transient_mint_cause(
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
    retired_refresh_state: dict[str, str],
    fresh_refresh_state: dict[str, tuple[int, datetime]],
    cause: BaseException,
) -> None:
    item = _mapped_app_session()
    rotate = unittest.mock.AsyncMock(side_effect=_mint_unavailable(cause))
    with structlog.testing.capture_logs() as logs:
        await _refresh_mapped(db_session_factory, monkeypatch, [[item], [item]], rotate=rotate)
    assert len(_events(logs, "scheduler.github_app_session_refresh.deferred")) == 1
    assert _events(logs, "scheduler.github_app_session_refresh.failed") == []


@pytest.mark.parametrize(
    ("active_turn", "event"),
    [
        (True, "scheduler.github_app_session_refresh.failed"),
        # Idle: nothing uses the token, so its expiry is no reason to alert.
        (False, "scheduler.github_app_session_refresh.deferred"),
    ],
    ids=["running-turn", "idle"],
)
async def test_refresh_alerts_after_a_restart_only_when_a_running_turn_token_is_about_to_expire(
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
    retired_refresh_state: dict[str, str],
    fresh_refresh_state: dict[str, tuple[int, datetime]],
    active_turn: bool,
    event: str,
) -> None:
    # No failure history (a restart reset it), but the token has 2 minutes left.
    item = _mapped_app_session(active_turn=active_turn, expires_in=timedelta(minutes=2))
    rotate = unittest.mock.AsyncMock(side_effect=_mint_unavailable())
    with structlog.testing.capture_logs() as logs:
        await _refresh_mapped(
            db_session_factory,
            monkeypatch,
            [[item], [item]],
            rotate=rotate,
            desired=_NARROWED_ACCESS,
        )
    assert [entry["event"] for entry in logs if "session_refresh." in entry["event"]] == [event]


async def test_retired_session_does_not_stop_the_others_in_the_sweep(
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
    retired_refresh_state: dict[str, str],
    fresh_refresh_state: dict[str, tuple[int, datetime]],
) -> None:
    gone = _mapped_app_session()
    live = _mapped_app_session()
    live.mapping.ma_session_id = "other-live"
    minted: list[str] = []

    async def rotate(*_args: object, session_id: str, **_kwargs: object) -> AppSessionAccess:
        minted.append(session_id)
        if session_id == _SESSION:
            raise _api_error(*_ARCHIVED_400)
        return unittest.mock.MagicMock(spec=AppSessionAccess)

    _patch_retrieve(monkeypatch, record=_session_record(archived=True))
    await _refresh_mapped(
        db_session_factory,
        monkeypatch,
        [[gone, live], [gone], [live]],
        rotate=unittest.mock.AsyncMock(side_effect=rotate),
    )
    assert minted == [_SESSION, "other-live"]
    assert retired_refresh_state == {_SESSION: "session_archived"}
    assert "other-live" not in fresh_refresh_state


async def test_retired_state_is_dropped_once_the_mapping_is_no_longer_live(
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
    retired_refresh_state: dict[str, str],
) -> None:
    item = _mapped_app_session()
    retired_refresh_state[_SESSION] = "session_archived"
    # Still mapped live: kept, so the loop keeps skipping it.
    await _refresh_mapped(db_session_factory, monkeypatch, [[item]])
    assert retired_refresh_state == {_SESSION: "session_archived"}
    # The turn path replaced the mapping: the next sweep no longer lists it.
    await _refresh_mapped(db_session_factory, monkeypatch, [[]])
    assert retired_refresh_state == {}


async def test_access_check_with_nothing_to_rotate_clears_the_backoff(
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
    fresh_refresh_state: dict[str, tuple[int, datetime]],
) -> None:
    item = _mapped_app_session()
    item.expires_at = datetime.now(UTC) + timedelta(minutes=50)
    fresh_refresh_state["mapped-active-turn"] = (4, datetime.now(UTC) - timedelta(seconds=1))
    monkeypatch.setattr(
        "daimon.adapters.scheduler.main.session_token_needs_rotation",
        unittest.mock.AsyncMock(return_value=False),
    )
    _, rotate, _ = await _refresh_mapped(
        db_session_factory,
        monkeypatch,
        [[item], [item]],
        desired=(("https://github.com/acme/repo",), {11: {"contents": "read"}}),
    )
    rotate.assert_not_awaited()
    assert "mapped-active-turn" not in fresh_refresh_state


async def test_refresh_state_is_pruned_for_sessions_no_longer_live(
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
    fresh_refresh_state: dict[str, tuple[int, datetime]],
) -> None:
    import daimon.adapters.scheduler.main as scheduler_main

    checks = scheduler_main._last_app_access_checks  # pyright: ignore[reportPrivateUsage]
    checks["dead-session"] = datetime.now(UTC)
    fresh_refresh_state["dead-session"] = (2, datetime.now(UTC) + timedelta(minutes=2))
    item = _mapped_app_session()
    await _refresh_mapped(db_session_factory, monkeypatch, [[item], [item]])
    assert "dead-session" not in checks
    assert "dead-session" not in fresh_refresh_state
    assert "mapped-active-turn" in checks


@pytest.mark.parametrize("missing", [False, True])
async def test_terminated_mcp_session_is_closed_instead_of_kept_active(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    missing: bool,
) -> None:
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    session_id = f"mcp-terminated-{uuid.uuid4()}"
    await github_issued_tokens.register_app_session_vault(
        db_session,
        session_id=session_id,
        tenant_id=tenant.id,
        vault_id="terminated-vault",
        is_unmapped=True,
        is_mcp=True,
        agent_id=uuid.uuid4(),
        account_id=account.id,
    )
    await db_session.execute(
        text(
            "UPDATE github_app_session_vaults SET last_started_at = :started WHERE session_id = :id"
        ),
        {"started": datetime.now(UTC) - timedelta(minutes=47), "id": session_id},
    )
    await db_session.commit()
    archive = unittest.mock.AsyncMock()
    retrieve = unittest.mock.AsyncMock(return_value=SimpleNamespace(status="terminated"))
    if missing:
        retrieve.side_effect = NotFoundError(
            "session missing",
            response=httpx.Response(
                404,
                request=httpx.Request("GET", f"https://api.anthropic.com/v1/sessions/{session_id}"),
            ),
            body=None,
        )
    anthropic = SimpleNamespace(
        beta=SimpleNamespace(
            sessions=SimpleNamespace(retrieve=retrieve),
            vaults=SimpleNamespace(archive=archive),
        )
    )
    await _close_github_app_sessions(anthropic, db_session_factory, fernet=None)
    archive.assert_awaited_once_with("terminated-vault")
    async with db_session_factory() as session:
        assert (
            await github_issued_tokens.list_closed_app_sessions(session, now=datetime.now(UTC))
            == []
        )


async def test_mcp_refresh_cap_counts_continuous_running_not_session_age(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
    fresh_refresh_state: dict[str, tuple[int, datetime]],
) -> None:
    import daimon.adapters.scheduler.main as scheduler_main

    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    session_id = f"mcp-old-session-{uuid.uuid4()}"
    await github_issued_tokens.register_app_session_vault(
        db_session,
        session_id=session_id,
        tenant_id=tenant.id,
        vault_id="old-vault",
        is_unmapped=True,
        is_mcp=True,
        agent_id=uuid.uuid4(),
        account_id=account.id,
    )
    await db_session.execute(
        text("UPDATE github_app_session_vaults SET created_at = :created WHERE session_id = :id"),
        {"created": datetime.now(UTC) - timedelta(hours=13), "id": session_id},
    )
    await db_session.commit()
    desired = unittest.mock.AsyncMock(return_value=RepoState((), {}, True))
    monkeypatch.setattr("daimon.adapters.scheduler.main.effective_repo_state", desired)
    archive = unittest.mock.AsyncMock()
    retrieve = unittest.mock.AsyncMock(return_value=SimpleNamespace(status="running"))
    anthropic = SimpleNamespace(
        beta=SimpleNamespace(
            sessions=SimpleNamespace(retrieve=retrieve),
            vaults=SimpleNamespace(archive=archive),
        )
    )
    settings = Settings.model_validate(
        {
            "database": {"url": "postgresql+asyncpg://localhost/test"},
            "anthropic": {"api_key": "test"},
        }
    )
    fernet = build_multifernet((Fernet.generate_key().decode(),))

    async def refresh() -> None:
        scheduler_main._last_app_access_checks.clear()  # pyright: ignore[reportPrivateUsage]
        await _refresh_github_app_sessions(
            anthropic, db_session_factory, settings=settings, fernet=fernet
        )

    # A 13-hour-old session that has just started running still refreshes and stays open.
    scheduler_main._app_refresh_failures["gone-session"] = (1, datetime.now(UTC))  # pyright: ignore[reportPrivateUsage]
    scheduler_main._mcp_running_since["gone-session"] = datetime.now(UTC)  # pyright: ignore[reportPrivateUsage]
    await refresh()
    assert desired.await_count == 1
    running = scheduler_main._mcp_running_since  # pyright: ignore[reportPrivateUsage]
    assert set(running) == {session_id}
    assert "gone-session" not in scheduler_main._app_refresh_failures  # pyright: ignore[reportPrivateUsage]
    await _close_github_app_sessions(anthropic, db_session_factory, fernet=None)
    archive.assert_not_awaited()

    # Twelve hours of continuous running stops the refresh.
    running[session_id] = datetime.now(UTC) - timedelta(hours=12, minutes=1)
    await refresh()
    assert desired.await_count == 1

    # Seen idle, the running clock resets; the next run refreshes again.
    retrieve.return_value = SimpleNamespace(status="idle")
    await refresh()
    assert session_id not in running
    retrieve.return_value = SimpleNamespace(status="running")
    await refresh()
    assert desired.await_count == 3


async def test_mcp_app_session_with_erased_requester_is_retired(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    await github_issued_tokens.register_app_session_vault(
        db_session,
        session_id="mcp-erased-requester",
        tenant_id=tenant.id,
        vault_id="mcp-vault",
        is_unmapped=True,
        is_mcp=True,
        agent_id=uuid.uuid4(),
        account_id=account.id,
    )
    await db_session.commit()
    await delete_account(db_session, account_id=account.id)
    await db_session.commit()
    desired = unittest.mock.AsyncMock()
    revoke = unittest.mock.AsyncMock()
    monkeypatch.setattr("daimon.adapters.scheduler.main.effective_repo_state", desired)
    monkeypatch.setattr("daimon.adapters.scheduler.main.revoke_session_tokens", revoke)
    archive_session = unittest.mock.AsyncMock()
    archive_vault = unittest.mock.AsyncMock()
    anthropic = SimpleNamespace(
        beta=SimpleNamespace(
            sessions=SimpleNamespace(
                retrieve=unittest.mock.AsyncMock(return_value=SimpleNamespace(status="idle")),
                archive=archive_session,
            ),
            vaults=SimpleNamespace(archive=archive_vault),
        )
    )
    anthropic.with_options = unittest.mock.Mock(return_value=anthropic)
    anthropic.with_middleware = unittest.mock.Mock(return_value=anthropic)
    await _refresh_github_app_sessions(
        anthropic,
        db_session_factory,
        settings=Settings.model_validate(
            {
                "database": {"url": "postgresql+asyncpg://localhost/test"},
                "anthropic": {"api_key": "test"},
            }
        ),
        fernet=build_multifernet((Fernet.generate_key().decode(),)),
    )
    desired.assert_not_awaited()
    archive_session.assert_awaited_once_with("mcp-erased-requester")
    anthropic.with_options.assert_called_once_with(max_retries=0)
    archive_vault.assert_awaited_once_with("mcp-vault")
    revoke.assert_awaited_once()


async def test_close_sweep_rechecks_a_stale_unmapped_candidate(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    tenant = await make_tenant(db_session)
    await github_issued_tokens.register_app_session_vault(
        db_session,
        session_id="mcp-continued",
        tenant_id=tenant.id,
        vault_id="mcp-vault",
        is_unmapped=True,
    )
    await db_session.commit()
    stale = github_issued_tokens.ClosedAppSession(session_id="mcp-continued", vault_id="mcp-vault")
    monkeypatch.setattr(
        "daimon.adapters.scheduler.main.list_closed_app_sessions",
        unittest.mock.AsyncMock(return_value=[stale]),
    )
    archive = unittest.mock.AsyncMock()
    anthropic = SimpleNamespace(beta=SimpleNamespace(vaults=SimpleNamespace(archive=archive)))
    await _close_github_app_sessions(anthropic, db_session_factory, fernet=None)
    archive.assert_not_awaited()


async def test_run_one_tick_resolves_tenant_per_row(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """run_one_tick passes each row's own tenant_id to fire — not a shared singleton."""
    now = datetime(2026, 5, 8, 12, 0, 0, tzinfo=UTC)

    tenant_a = await make_tenant(db_session)
    tenant_b = await make_tenant(db_session)

    await create_routine(
        db_session,
        created_by_user_id="ua",
        agent_id="agent_a",
        agent_name="daimon",
        cron_expr="* * * * *",
        timezone_="UTC",
        trigger_message="trigger-a",
        next_fire_at=now - timedelta(minutes=1),
        tenant_id=tenant_a.id,
    )
    await create_routine(
        db_session,
        created_by_user_id="ub",
        agent_id="agent_b",
        agent_name="daimon",
        cron_expr="* * * * *",
        timezone_="UTC",
        trigger_message="trigger-b",
        next_fire_at=now - timedelta(minutes=1),
        tenant_id=tenant_b.id,
    )
    await db_session.commit()

    captured_tenant_ids: list[uuid.UUID] = []

    async def recording_fire(r: RoutineRow) -> None:
        captured_tenant_ids.append(r.tenant_id)

    await run_one_tick(
        now=now,
        sm=db_session_factory,
        fire=recording_fire,
        max_age=timedelta(minutes=15),
        max_concurrent_fires=10,
        dispatch_timeout_s=5.0,
        wait_for_completion=True,
    )

    assert set(captured_tenant_ids) == {
        tenant_a.id,
        tenant_b.id,
    }, "each routine must fire under its own tenant_id, not a shared boot singleton"


def _isolate_settings_env(monkeypatch: pytest.MonkeyPatch) -> None:
    """Strip DAIMON_* env vars + repo .env so tests see exactly what they construct."""
    for name in list(os.environ):
        if name.startswith("DAIMON_"):
            monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("DAIMON_DATABASE__URL", "postgresql+asyncpg://u:p@h:5432/d")
    monkeypatch.setenv("DAIMON_ANTHROPIC__API_KEY", "sk-test")


def test_validate_mcp_settings_raises_when_jwt_secret_missing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Boot must fail fast when DAIMON_MCP__JWT_SECRET is unset — routine fires
    cannot bind the daimon-mcp vault without the signing secret."""
    _isolate_settings_env(monkeypatch)
    monkeypatch.setenv("DAIMON_MCP__PUBLIC_URL", "https://mcp.example.com/mcp")
    settings = Settings(_env_file=None)  # pyright: ignore[reportCallIssue]

    with pytest.raises(RuntimeError, match="DAIMON_MCP__JWT_SECRET"):
        _validate_mcp_settings(settings)


def test_validate_mcp_settings_raises_when_public_url_missing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Boot must fail fast when DAIMON_MCP__PUBLIC_URL is unset — without it
    ensure_mcp_vault silently skips and the per-fire vault path never runs."""
    _isolate_settings_env(monkeypatch)
    monkeypatch.setenv("DAIMON_MCP__JWT_SECRET", "a" * 32)
    settings = Settings(_env_file=None)  # pyright: ignore[reportCallIssue]

    with pytest.raises(RuntimeError, match="DAIMON_MCP__PUBLIC_URL"):
        _validate_mcp_settings(settings)


def test_validate_mcp_settings_returns_none_when_both_set(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Both fields populated -> no raise, returns None."""
    _isolate_settings_env(monkeypatch)
    monkeypatch.setenv("DAIMON_MCP__JWT_SECRET", "a" * 32)
    monkeypatch.setenv("DAIMON_MCP__PUBLIC_URL", "https://mcp.example.com/mcp")
    settings = Settings(_env_file=None)  # pyright: ignore[reportCallIssue]

    result = _validate_mcp_settings(settings)
    assert result is None, "_validate_mcp_settings must return None on success"


def _make_test_settings(monkeypatch: pytest.MonkeyPatch) -> Settings:
    """Build a minimal Settings for _build_fire tests (no real .env read)."""
    _isolate_settings_env(monkeypatch)
    monkeypatch.setenv("DAIMON_MCP__JWT_SECRET", "a" * 32)
    monkeypatch.setenv("DAIMON_MCP__PUBLIC_URL", "https://mcp.example.com/mcp")
    return Settings(_env_file=None)  # pyright: ignore[reportCallIssue]


async def test_fire_records_error_and_skips_run_turn_when_created_by_user_id_is_none(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """_fire records 'This routine has no owner. Create it again.' and does NOT call run_turn
    when the RoutineRow has created_by_user_id=None (main.py:152-160 bail branch)."""
    now = datetime(2026, 5, 30, 12, 0, 0, tzinfo=UTC)

    tenant = await make_tenant(db_session)
    row = await create_routine(
        db_session,
        created_by_user_id=None,
        agent_id="agent_no_user",
        agent_name="daimon",
        cron_expr="* * * * *",
        timezone_="UTC",
        trigger_message="trigger",
        next_fire_at=now - timedelta(minutes=1),
        tenant_id=tenant.id,
    )
    await db_session.commit()

    settings = _make_test_settings(monkeypatch)
    fake_client = AsyncAnthropic(api_key="sk-test", base_url="http://localhost:99999")

    run_turn_called = False

    async def fake_run_turn(**kwargs: object) -> object:
        nonlocal run_turn_called
        run_turn_called = True
        return ""

    fire = await _build_fire(
        client=fake_client,
        sm=db_session_factory,
        settings=settings,
        deployment_default=DeploymentDefault(),
        resolver_cache=new_resolver_cache(),
    )

    with unittest.mock.patch("daimon.adapters.scheduler.main.run_turn", side_effect=fake_run_turn):
        await fire(row)

    assert not run_turn_called, "run_turn must NOT be called when created_by_user_id is None"

    async with db_session_factory() as s:
        fetched = await get_routine(s, row.id, tenant_id=tenant.id)
    assert fetched is not None, "routine row must still exist after bail"
    assert fetched.last_error == "This routine has no owner. Create it again.", (
        f"routine must record 'This routine has no owner. Create it again.'; got {fetched.last_error!r}"
    )

    await fake_client.close()


async def test_fire_rejects_tenant_archived_after_claim(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    tenant = await make_tenant(db_session)
    row = await create_routine(
        db_session,
        tenant_id=tenant.id,
        created_by_user_id="u1",
        agent_id="agent_a",
        agent_name="daimon",
        cron_expr="* * * * *",
        timezone_="UTC",
        trigger_message="run",
    )
    await db_session.commit()
    await set_provision_status(db_session_factory, tenant_id=tenant.id, archive=True)

    client = AsyncAnthropic(api_key="sk-test", base_url="http://localhost:99999")
    fire = await _build_fire(
        client=client,
        sm=db_session_factory,
        settings=_make_test_settings(monkeypatch),
        deployment_default=DeploymentDefault(),
        resolver_cache=new_resolver_cache(),
    )
    with (
        unittest.mock.patch(
            "daimon.adapters.scheduler.main.get_or_create_platform_principal"
        ) as principal,
        unittest.mock.patch("daimon.adapters.scheduler.main.run_turn") as run_turn,
    ):
        await fire(row)
    principal.assert_not_called()
    run_turn.assert_not_called()
    async with db_session_factory() as session:
        saved = await get_routine(session, row.id, tenant_id=tenant.id)
    assert saved is not None and saved.last_error == "Daimon was removed from here."
    await client.close()


async def test_fire_resolves_principal_using_tenant_platform_not_hardcoded_discord(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A routine on a Slack tenant fires against a slack PlatformPrincipal.

    The fire path resolves created_by_user_id -> account via the routine's tenant
    platform. If it were still hardcoded to discord, a slack-created routine would
    mint a discord principal for the slack user id (wrong account/vault)."""
    now = datetime(2026, 5, 30, 12, 0, 0, tzinfo=UTC)

    tenant = await make_tenant(db_session, platform="slack", workspace_id="T_FIRE_SLACK")
    row = await create_routine(
        db_session,
        created_by_user_id="U_SLACK_FIRE",
        agent_id="agent_slack",
        agent_name="daimon",
        cron_expr="* * * * *",
        timezone_="UTC",
        trigger_message="trigger",
        next_fire_at=now - timedelta(minutes=1),
        tenant_id=tenant.id,
    )
    await db_session.commit()

    settings = _make_test_settings(monkeypatch)
    fake_client = AsyncAnthropic(api_key="sk-test", base_url="http://localhost:99999")

    async def fake_run_turn(**kwargs: object) -> object:
        return ""

    fire = await _build_fire(
        client=fake_client,
        sm=db_session_factory,
        settings=settings,
        deployment_default=DeploymentDefault(),
        resolver_cache=new_resolver_cache(),
    )

    with unittest.mock.patch("daimon.adapters.scheduler.main.run_turn", side_effect=fake_run_turn):
        await fire(row)

    async with db_session_factory() as s:
        slack_principal = await find_platform_principal(
            s, tenant_id=tenant.id, platform="slack", external_id="U_SLACK_FIRE"
        )
        discord_principal = await find_platform_principal(
            s, tenant_id=tenant.id, platform="discord", external_id="U_SLACK_FIRE"
        )

    assert slack_principal is not None and discord_principal is None, (
        "fire must resolve the principal on the tenant's platform (slack), "
        f"never hardcoded discord; got slack={slack_principal!r} discord={discord_principal!r}"
    )

    await fake_client.close()


async def test_fire_rejects_routine_when_tenant_balance_depleted(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """_fire records balance_depleted and does not invoke run_turn when the
    tenant ledger balance is <= 0 (admission gate, Stripe-independent)."""
    now = datetime(2026, 5, 30, 12, 0, 0, tzinfo=UTC)

    tenant = await make_tenant(db_session)
    # Seed a depleted ledger — insert a zero-balance entry so balance is 0.
    await tenant_ledger.insert_entry(
        db_session,
        tenant_id=tenant.id,
        delta_usd=Decimal("0"),
        reason="trial_credit",
        idempotency_key=f"trial:{tenant.id}",
    )
    row = await create_routine(
        db_session,
        created_by_user_id="u1",
        agent_id="agent_x",
        agent_name="daimon",
        cron_expr="* * * * *",
        timezone_="UTC",
        trigger_message="trigger",
        next_fire_at=now - timedelta(minutes=1),
        tenant_id=tenant.id,
        destination_kind="channel",
        destination_id="111222333",
    )
    await db_session.commit()

    settings = _make_test_settings(monkeypatch)
    fake_client = AsyncAnthropic(api_key="sk-test", base_url="http://localhost:99999")

    run_turn_called = False

    async def fake_run_turn(**kwargs: object) -> object:
        nonlocal run_turn_called
        run_turn_called = True
        return ""

    fire = await _build_fire(
        client=fake_client,
        sm=db_session_factory,
        settings=settings,
        deployment_default=DeploymentDefault(),
        resolver_cache=new_resolver_cache(),
    )

    with unittest.mock.patch("daimon.adapters.scheduler.main.run_turn", side_effect=fake_run_turn):
        await fire(row)

    assert not run_turn_called, (
        "run_turn must NOT be called when tenant balance is depleted (balance_depleted gate)"
    )

    async with db_session_factory() as s:
        fetched = await get_routine(s, row.id, tenant_id=tenant.id)
    assert fetched is not None, "routine row must still exist after rejection"
    assert fetched.last_error == "balance_depleted", (
        f"routine must record 'balance_depleted' after balance gate rejection; "
        f"got {fetched.last_error!r}"
    )
    assert fetched.delivery_status == "pending", "the destination is told the run failed"
    assert fetched.delivery_payload is not None
    assert fetched.delivery_payload.startswith("Your team's Daimon credit has run out.")

    await fake_client.close()


@pytest.mark.parametrize(
    ("amount", "is_cap", "error"),
    [
        (Decimal("0"), False, "allowance_exhausted"),
        (Decimal("0"), True, "cap_exceeded"),
        (Decimal("5"), False, None),
    ],
    ids=["exhausted", "capped", "room"],
)
async def test_fire_is_stopped_by_the_creators_exhausted_allowance(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
    amount: Decimal,
    is_cap: bool,
    error: str | None,
) -> None:
    """The creator's allowance or monthly cap gates a fire after balance and channel budget."""
    now = datetime(2026, 5, 30, 12, 0, 0, tzinfo=UTC)
    tenant = await make_tenant(db_session)
    await make_ledger_entry(db_session, tenant=tenant, delta_usd=Decimal("10"))
    await spend_allowances.create_allowance(
        db_session,
        tenant_id=tenant.id,
        subject_kind="person",
        subject_id="u4",
        agent_id=None,
        amount_usd=amount,
        window="month" if is_cap else "total",
        starts_at=now - timedelta(days=1),
        is_cap=is_cap,
    )
    row = await create_routine(
        db_session,
        created_by_user_id="u4",
        agent_id="agent_z",
        agent_name="daimon",
        cron_expr="* * * * *",
        timezone_="UTC",
        trigger_message="trigger",
        next_fire_at=now - timedelta(minutes=1),
        tenant_id=tenant.id,
        channel_id="chan-4",
    )
    await db_session.commit()
    fake_client = AsyncAnthropic(api_key="sk-test", base_url="http://localhost:99999")
    calls: list[dict[str, object]] = []

    async def capturing_run_turn(**kwargs: object) -> str:
        calls.append(kwargs)
        return "tail"

    async def fake_resolve(*args: object, **kwargs: object) -> str:
        return "agent_z"

    fire = await _build_fire(
        client=fake_client,
        sm=db_session_factory,
        settings=_make_test_settings(monkeypatch),
        deployment_default=DeploymentDefault(),
        resolver_cache=new_resolver_cache(),
    )
    with (
        unittest.mock.patch(
            "daimon.adapters.scheduler.main.run_turn", side_effect=capturing_run_turn
        ),
        unittest.mock.patch("daimon.adapters.scheduler.main.resolve_agent", fake_resolve),
        unittest.mock.patch("daimon.adapters.scheduler.main.resolve_environment", fake_resolve),
    ):
        await fire(row)
    await fake_client.close()

    async with db_session_factory() as s:
        fetched = await get_routine(s, row.id, tenant_id=tenant.id)
    assert fetched is not None
    if error is not None:
        assert calls == [], "an exhausted allowance or cap must refuse the fire"
        assert fetched.last_error == error, "the failure names the cap apart from an allowance"
        return
    assert fetched.last_error is None, "an allowance with room lets the fire run"
    assert len(calls) == 1


@pytest.mark.parametrize("limit", [Decimal("0"), Decimal("5")], ids=["over", "under"])
async def test_fire_gates_on_and_attributes_to_the_routine_channel(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
    limit: Decimal,
) -> None:
    """A routine's channel budget is checked after the balance gate, and a fire
    it admits bills that channel through both the live recorder and the stamp."""
    now = datetime(2026, 5, 30, 12, 0, 0, tzinfo=UTC)
    tenant = await make_tenant(db_session)
    await make_ledger_entry(db_session, tenant=tenant, delta_usd=Decimal("10"))
    await make_channel_budget(db_session, tenant=tenant, channel_id="chan-9", limit_usd=limit)
    row = await create_routine(
        db_session,
        created_by_user_id="u3",
        agent_id="agent_z",
        agent_name="daimon",
        cron_expr="* * * * *",
        timezone_="UTC",
        trigger_message="trigger",
        next_fire_at=now - timedelta(minutes=1),
        tenant_id=tenant.id,
        channel_id="chan-9",
    )
    await db_session.commit()
    fake_client = AsyncAnthropic(api_key="sk-test", base_url="http://localhost:99999")
    calls: list[dict[str, object]] = []

    async def capturing_run_turn(**kwargs: object) -> str:
        calls.append(kwargs)
        return "tail"

    async def fake_resolve(*args: object, **kwargs: object) -> str:
        return "agent_z"

    fire = await _build_fire(
        client=fake_client,
        sm=db_session_factory,
        settings=_make_test_settings(monkeypatch),
        deployment_default=DeploymentDefault(),
        resolver_cache=new_resolver_cache(),
    )
    with (
        unittest.mock.patch(
            "daimon.adapters.scheduler.main.run_turn", side_effect=capturing_run_turn
        ),
        unittest.mock.patch("daimon.adapters.scheduler.main.resolve_agent", fake_resolve),
        unittest.mock.patch("daimon.adapters.scheduler.main.resolve_environment", fake_resolve),
    ):
        await fire(row)
    await fake_client.close()

    async with db_session_factory() as s:
        fetched = await get_routine(s, row.id, tenant_id=tenant.id)
    assert fetched is not None
    if limit == 0:
        assert calls == [], "an exhausted channel budget must refuse the fire"
        assert fetched.last_error == "channel_budget_exceeded"
        return
    assert fetched.last_error is None
    assert calls[0]["budget_channel_id"] == "chan-9"
    assert calls[0]["origin_place"] == RoutineOrigin(
        "chan-9", None, frozenset(), f"routine:{row.id}"
    ), "the routine session is stamped with the channel it runs in"
    factory = calls[0]["usage_record_factory"]
    assert callable(factory)
    partial = factory("sess_abc", "claude-opus-4-7")
    assert isinstance(partial, functools.partial)
    assert partial.keywords["channel_id"] == "chan-9"


async def test_fire_refuses_a_record_agent_that_would_answer_on_claude(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A name one of Daimon's own agents holds, at a place that answers on Claude: refused in
    words before its environment is looked up or a turn starts."""
    tenant = await make_tenant(db_session)
    await make_ledger_entry(db_session, tenant=tenant, delta_usd=Decimal("10"))
    row = await create_routine(
        db_session,
        created_by_user_id="u3",
        agent_id="agent_z",
        agent_name="aria",
        cron_expr="* * * * *",
        timezone_="UTC",
        trigger_message="trigger",
        tenant_id=tenant.id,
        channel_id="chan-9",
    )
    await db_session.commit()
    run_turn, environment = unittest.mock.AsyncMock(), unittest.mock.AsyncMock()
    fire = await _build_fire(
        client=AsyncAnthropic(api_key="sk-test", base_url="http://localhost:99999"),
        sm=db_session_factory,
        settings=_make_test_settings(monkeypatch),
        deployment_default=DeploymentDefault(),
        resolver_cache=new_resolver_cache(),
    )
    with (
        unittest.mock.patch("daimon.adapters.scheduler.main.run_turn", run_turn),
        unittest.mock.patch(
            "daimon.adapters.scheduler.main.resolve_agent",
            unittest.mock.AsyncMock(return_value="sh_agent_aria"),
        ),
        unittest.mock.patch("daimon.adapters.scheduler.main.resolve_environment", environment),
    ):
        await fire(row)

    async with db_session_factory() as s:
        fetched = await get_routine(s, row.id, tenant_id=tenant.id)
    assert fetched is not None and fetched.last_error == (
        "aria is one of Daimon's own agents, which Claude can't run. Switch it to another"
        " provider, or clear the Claude pin where it runs."
    )
    run_turn.assert_not_called()
    environment.assert_not_called()


async def test_fire_stamps_a_sealed_destinations_seal_on_the_routine_session(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A routine posting into a sealed thread opens its session stamped with the
    thread, its parent and the seal, so its transcript stays inside the channel."""
    from daimon.core.access_policy import TenantAccessPolicy
    from daimon.testing.access_policy import seed_access_policy

    now = datetime(2026, 5, 30, 12, 0, 0, tzinfo=UTC)
    tenant = await make_tenant(db_session)
    await make_ledger_entry(db_session, tenant=tenant, delta_usd=Decimal("10"))
    await seed_access_policy(
        db_session, tenant_id=tenant.id, policy=TenantAccessPolicy(sealed_channel_ids=("room",))
    )
    row = await create_routine(
        db_session,
        created_by_user_id="u3",
        agent_id="agent_z",
        agent_name="daimon",
        cron_expr="* * * * *",
        timezone_="UTC",
        trigger_message="trigger",
        next_fire_at=now - timedelta(minutes=1),
        tenant_id=tenant.id,
        destination_kind="thread",
        destination_id="555000555",
        channel_id="room",
    )
    await db_session.commit()
    fake_client = AsyncAnthropic(api_key="sk-test", base_url="http://localhost:99999")
    calls: list[dict[str, object]] = []

    async def capturing_run_turn(**kwargs: object) -> str:
        calls.append(kwargs)
        return "tail"

    async def fake_resolve(*args: object, **kwargs: object) -> str:
        return "agent_z"

    async def fake_agent(*args: object, **kwargs: object) -> object:
        return types.SimpleNamespace(metadata={})

    fire = await _build_fire(
        client=fake_client,
        sm=db_session_factory,
        settings=_make_test_settings(monkeypatch),
        deployment_default=DeploymentDefault(),
        resolver_cache=new_resolver_cache(),
    )
    with (
        unittest.mock.patch(
            "daimon.adapters.scheduler.main.run_turn", side_effect=capturing_run_turn
        ),
        unittest.mock.patch("daimon.adapters.scheduler.main.resolve_agent", fake_resolve),
        unittest.mock.patch("daimon.adapters.scheduler.main.retrieve_agent_cached", fake_agent),
        unittest.mock.patch("daimon.adapters.scheduler.main.resolve_environment", fake_resolve),
    ):
        await fire(row)
    await fake_client.close()

    assert len(calls) == 1, "the routine runs"
    assert calls[0]["origin_place"] == RoutineOrigin(
        "room", "555000555", frozenset({"room"}), f"routine:{row.id}", reads_inside=True
    ), "the session carries the destination and the seal over it, and the run reads inside it"


async def test_fire_checks_the_agent_pin_before_the_channel_budget(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A fire both pinned out and over its channel budget records the pin refusal:
    the budget gate runs last, after the pin is checked on the resolved agent."""
    from daimon.core.access_policy import TenantAccessPolicy
    from daimon.testing.access_policy import seed_access_policy
    from daimon.testing.ma_models import ma_agent
    from mux.testing.drivers.anthropic.ma import MARouter, build_fake_anthropic

    now = datetime(2026, 9, 28, 12, 0, 0, tzinfo=UTC)
    tenant = await make_tenant(db_session)
    await seed_access_policy(
        db_session,
        tenant_id=tenant.id,
        policy=TenantAccessPolicy(agent_channel_pins={"Acme Display": ("111000111",)}),
    )
    await make_ledger_entry(db_session, tenant=tenant, delta_usd=Decimal("10"))
    await make_channel_budget(
        db_session, tenant=tenant, channel_id="999000999", limit_usd=Decimal("0")
    )
    row = await create_routine(
        db_session,
        created_by_user_id="U_PIN",
        agent_id="agent_dest",
        agent_name="acme-config",
        cron_expr="0 9 * * 1",
        timezone_="UTC",
        trigger_message="report",
        next_fire_at=now - timedelta(minutes=1),
        tenant_id=tenant.id,
        destination_kind="channel",
        destination_id="999000999",
        channel_id="999000999",
    )
    await db_session.commit()
    router = MARouter()
    router.add_agent(
        ma_agent(
            id="agent_dest",
            name="Acme Display",
            tenant_id=tenant.id,
            metadata={"daimon_name": "acme-config"},
        )
    )
    client = build_fake_anthropic(router.dispatch)
    fire = await _build_fire(
        client=client,
        sm=db_session_factory,
        settings=_make_test_settings(monkeypatch),
        deployment_default=DeploymentDefault(),
        resolver_cache=new_resolver_cache(),
    )
    ran: list[object] = []

    async def fake_run_turn(**kwargs: object) -> object:
        ran.append(kwargs)
        return "done"

    async def fake_resolve(*args: object, **kwargs: object) -> str:
        return "agent_dest"

    async def fake_retrieve(*args: object, **kwargs: object) -> object:
        return types.SimpleNamespace(name="daimon", metadata={})

    with (
        unittest.mock.patch("daimon.adapters.scheduler.main.run_turn", side_effect=fake_run_turn),
        unittest.mock.patch(
            "daimon.adapters.scheduler.main.resolve_agent", side_effect=fake_resolve
        ),
        unittest.mock.patch(
            "daimon.adapters.scheduler.main.resolve_environment", side_effect=fake_resolve
        ),
    ):
        await fire(row)
    await client.close()
    async with db_session_factory() as s:
        after = await get_routine(s, row.id, tenant_id=tenant.id)
    assert after is not None
    assert after.last_error == "runs_elsewhere", (
        "the pin refusal must win over the channel budget refusal"
    )
    assert ran == [], "a refused fire must not run a turn"


async def test_fire_balance_gate_passes_threads_tenant_id_markup_pricing_into_usage_record_factory(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """usage_record_factory partial binds tenant_id, markup, and pricing so a
    successful scheduled turn writes a transactional ledger debit."""
    now = datetime(2026, 5, 30, 12, 0, 0, tzinfo=UTC)

    tenant = await make_tenant(db_session)
    # Positive balance so the gate passes.
    await tenant_ledger.insert_entry(
        db_session,
        tenant_id=tenant.id,
        delta_usd=Decimal("10.00"),
        reason="trial_credit",
        idempotency_key=f"trial:{tenant.id}",
    )
    row = await create_routine(
        db_session,
        created_by_user_id="u2",
        agent_id="agent_y",
        agent_name="daimon",
        cron_expr="* * * * *",
        timezone_="UTC",
        trigger_message="trigger",
        next_fire_at=now - timedelta(minutes=1),
        tenant_id=tenant.id,
    )
    await db_session.commit()

    settings = _make_test_settings(monkeypatch)
    fake_client = AsyncAnthropic(api_key="sk-test", base_url="http://localhost:99999")

    # Capture the usage_record_factory callable that _fire passes to run_turn.
    captured_factory: list[Callable[[str, str], object]] = []

    async def capturing_run_turn(
        *,
        usage_record_factory: Callable[[str, str], object],
        **kwargs: object,
    ) -> str:
        captured_factory.append(usage_record_factory)
        return "fake tail"

    fire = await _build_fire(
        client=fake_client,
        sm=db_session_factory,
        settings=settings,
        deployment_default=DeploymentDefault(),
        resolver_cache=new_resolver_cache(),
    )

    with unittest.mock.patch(
        "daimon.adapters.scheduler.main.run_turn", side_effect=capturing_run_turn
    ):
        # resolve_agent / resolve_environment will fail (fake client/no MA), so
        # we patch those too to keep the test focused on the debit-binding shape.
        async def fake_resolve_agent(*args: object, **kwargs: object) -> str:
            return "agent_y"

        async def fake_resolve_environment(*args: object, **kwargs: object) -> str:
            return "env_default"

        with (
            unittest.mock.patch(
                "daimon.adapters.scheduler.main.resolve_agent", side_effect=fake_resolve_agent
            ),
            unittest.mock.patch(
                "daimon.adapters.scheduler.main.resolve_environment",
                side_effect=fake_resolve_environment,
            ),
            unittest.mock.patch("daimon.adapters.scheduler.main.record_result"),
        ):
            await fire(row)

    assert len(captured_factory) == 1, (
        "run_turn must be called exactly once when balance is positive"
    )
    factory = captured_factory[0]

    # Call the factory with a representative model_id and inspect the partial.
    model_id = "claude-opus-4-7"
    partial = factory("sess_abc", model_id)
    assert isinstance(partial, functools.partial), (
        "usage_record_factory must return a functools.partial"
    )
    kw = partial.keywords
    assert kw.get("tenant_id") == tenant.id, (
        f"partial must bind tenant_id={tenant.id!r}; got {kw.get('tenant_id')!r}"
    )
    assert kw.get("markup") == settings.billing.markup, (
        f"partial must bind markup={settings.billing.markup!r}; got {kw.get('markup')!r}"
    )
    expected_pricing: ModelRates | None = MODEL_PRICING.get(model_id)
    assert kw.get("pricing") == expected_pricing, (
        f"partial must bind pricing=MODEL_PRICING.get({model_id!r}); got {kw.get('pricing')!r}"
    )
    assert partial.func is record_turn_usage, "partial must wrap record_turn_usage"

    await fake_client.close()


# ---------------------------------------------------------------------------
# RED tests — DeploymentDefault injection in scheduler
#
# This test imports DeploymentDefault which does not yet exist (Plan 03).
# It is RED until Plans 03 and 08 (scheduler main.py update) land.
# ---------------------------------------------------------------------------


async def test_fire_uses_deployment_default(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """_fire with RoutineRow.agent_name=None resolves to DeploymentDefault.agent_name (R8).

    Verifies that the scheduler fire closure uses the injected DeploymentDefault
    instead of hardcoded 'daimon'/'default' string literals.
    RED until Plan 03 (DeploymentDefault) + Plan 08 (_build_fire signature update) land.
    """
    from daimon.core.scope import DeploymentDefault

    now = datetime(2026, 6, 1, 12, 0, 0, tzinfo=UTC)

    tenant = await make_tenant(db_session)
    await tenant_ledger.insert_entry(
        db_session,
        tenant_id=tenant.id,
        delta_usd=Decimal("10.00"),
        reason="trial_credit",
        idempotency_key=f"trial:{tenant.id}",
    )
    row = await create_routine(
        db_session,
        created_by_user_id="u1",
        agent_id="agent_x",
        agent_name="",  # intentionally empty — falsy, must resolve via deployment default
        cron_expr="* * * * *",
        timezone_="UTC",
        trigger_message="trigger",
        next_fire_at=now - timedelta(minutes=1),
        tenant_id=tenant.id,
    )
    await db_session.commit()

    deployment_default = DeploymentDefault(agent_name="x", environment_name="y")
    settings = _make_test_settings(monkeypatch)
    fake_client = AsyncAnthropic(api_key="sk-test", base_url="http://localhost:99999")

    captured_agent: list[str] = []
    captured_env: list[str] = []

    async def fake_resolve_agent(*args: object, daimon_tag: str, **kwargs: object) -> str:
        captured_agent.append(daimon_tag)
        return "resolved-agent"

    async def fake_resolve_environment(*args: object, daimon_tag: str, **kwargs: object) -> str:
        captured_env.append(daimon_tag)
        return "resolved-env"

    # After Plan 08, _build_fire accepts deployment_default= keyword arg.
    # RED until then: this call will fail with an unexpected kwarg.
    fire = await _build_fire(
        client=fake_client,
        sm=db_session_factory,
        settings=settings,
        deployment_default=deployment_default,
        resolver_cache=new_resolver_cache(),
    )

    with (
        unittest.mock.patch(
            "daimon.adapters.scheduler.main.resolve_agent", side_effect=fake_resolve_agent
        ),
        unittest.mock.patch(
            "daimon.adapters.scheduler.main.resolve_environment",
            side_effect=fake_resolve_environment,
        ),
        unittest.mock.patch("daimon.adapters.scheduler.main.run_turn", return_value="tail"),
        unittest.mock.patch("daimon.adapters.scheduler.main.record_result"),
    ):
        await fire(row)

    assert len(captured_agent) == 1, "resolve_agent must be called exactly once"
    assert captured_agent[0] == "x", (
        f"scheduler fire must pass deployment_default.agent_name='x' to resolve_agent; "
        f"got {captured_agent[0]!r}"
    )
    assert len(captured_env) == 1, "resolve_environment must be called exactly once"
    assert captured_env[0] == "y", (
        "with no channel or tenant environment, scheduler fire must pass "
        f"deployment_default.environment_name='y'; got {captured_env[0]!r}"
    )

    await fake_client.close()


@pytest.mark.parametrize(
    ("channel_env", "tenant_env", "expected"),
    [("gpu", "shared", "gpu"), (None, "shared", "shared")],
    ids=["channel", "tenant-default"],
)
async def test_fire_runs_in_the_routine_channels_environment(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
    channel_env: str | None,
    tenant_env: str | None,
    expected: str,
) -> None:
    """A routine runs where a turn in its channel would: channel, then tenant default."""
    now = datetime(2026, 6, 1, 12, 0, 0, tzinfo=UTC)
    tenant = await make_tenant(db_session)
    await tenant_ledger.insert_entry(
        db_session,
        tenant_id=tenant.id,
        delta_usd=Decimal("10.00"),
        reason="trial_credit",
        idempotency_key=f"trial:{tenant.id}",
    )
    if channel_env is not None:
        await set_fields(
            db_session,
            scope=ChannelScopeRef(tenant_id=tenant.id, channel_id="C_ENV"),
            tenant_id=tenant.id,
            environment_name=channel_env,
        )
    if tenant_env is not None:
        await set_fields(
            db_session,
            scope=TenantScopeRef(tenant_id=tenant.id),
            tenant_id=tenant.id,
            environment_name=tenant_env,
        )
    row = await create_routine(
        db_session,
        created_by_user_id="u1",
        agent_id="agent_x",
        agent_name="x",
        cron_expr="* * * * *",
        timezone_="UTC",
        trigger_message="trigger",
        next_fire_at=now - timedelta(minutes=1),
        tenant_id=tenant.id,
        channel_id="C_ENV",
    )
    await db_session.commit()
    fake_client = AsyncAnthropic(api_key="sk-test", base_url="http://localhost:99999")
    captured_env: list[str] = []

    async def fake_resolve_environment(*args: object, daimon_tag: str, **kwargs: object) -> str:
        captured_env.append(daimon_tag)
        return "resolved-env"

    fire = await _build_fire(
        client=fake_client,
        sm=db_session_factory,
        settings=_make_test_settings(monkeypatch),
        deployment_default=DeploymentDefault(agent_name="x", environment_name="y"),
        resolver_cache=new_resolver_cache(),
    )
    with (
        unittest.mock.patch(
            "daimon.adapters.scheduler.main.resolve_agent", return_value="resolved-agent"
        ),
        unittest.mock.patch(
            "daimon.adapters.scheduler.main.resolve_environment",
            side_effect=fake_resolve_environment,
        ),
        unittest.mock.patch("daimon.adapters.scheduler.main.run_turn", return_value="tail"),
        unittest.mock.patch("daimon.adapters.scheduler.main.record_result"),
    ):
        await fire(row)

    assert captured_env == [expected], f"the routine must run in {expected!r}"
    await fake_client.close()


async def test_fire_runs_in_the_destination_channels_environment_without_a_saved_channel(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A routine saved before its channel was recorded runs where it delivers."""
    now = datetime(2026, 6, 1, 12, 0, 0, tzinfo=UTC)
    tenant = await make_tenant(db_session)
    await tenant_ledger.insert_entry(
        db_session,
        tenant_id=tenant.id,
        delta_usd=Decimal("10.00"),
        reason="trial_credit",
        idempotency_key=f"trial:{tenant.id}",
    )
    await set_fields(
        db_session,
        scope=ChannelScopeRef(tenant_id=tenant.id, channel_id="C_ENV"),
        tenant_id=tenant.id,
        environment_name="gpu",
    )
    row = await create_routine(
        db_session,
        created_by_user_id="u1",
        agent_id="agent_x",
        agent_name="x",
        cron_expr="* * * * *",
        timezone_="UTC",
        trigger_message="trigger",
        next_fire_at=now - timedelta(minutes=1),
        tenant_id=tenant.id,
        destination_kind="channel",
        destination_id="C_ENV",
    )
    await db_session.commit()
    fake_client = AsyncAnthropic(api_key="sk-test", base_url="http://localhost:99999")
    captured_env: list[str] = []

    async def fake_resolve_environment(*args: object, daimon_tag: str, **kwargs: object) -> str:
        captured_env.append(daimon_tag)
        return "resolved-env"

    fire = await _build_fire(
        client=fake_client,
        sm=db_session_factory,
        settings=_make_test_settings(monkeypatch),
        deployment_default=DeploymentDefault(agent_name="x", environment_name="y"),
        resolver_cache=new_resolver_cache(),
    )
    with (
        unittest.mock.patch(
            "daimon.adapters.scheduler.main.resolve_agent", return_value="resolved-agent"
        ),
        unittest.mock.patch(
            "daimon.adapters.scheduler.main.resolve_environment",
            side_effect=fake_resolve_environment,
        ),
        unittest.mock.patch("daimon.adapters.scheduler.main.run_turn", return_value="tail"),
        unittest.mock.patch("daimon.adapters.scheduler.main.record_result"),
    ):
        await fire(row)

    assert captured_env == ["gpu"], "the destination's channel picks the environment"
    await fake_client.close()


async def test_fire_closure_threads_public_url_from_settings(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """_fire's apply_callable closure must thread public_url=str(settings.mcp.public_url)
    to reconcile_tenant_defaults — NOT None. Contrast with CLI/Discord callers which
    pass public_url=None. This ensures self-healed scheduler agents come up with
    daimon-mcp attached.

    Strategy: patch resolve_agent so it calls its apply_callable kwarg, which lets
    us observe what reconcile_tenant_defaults receives — specifically public_url.
    """
    now = datetime(2026, 6, 10, 12, 0, 0, tzinfo=UTC)

    tenant = await make_tenant(db_session)
    await tenant_ledger.insert_entry(
        db_session,
        tenant_id=tenant.id,
        delta_usd=Decimal("10.00"),
        reason="trial_credit",
        idempotency_key=f"trial:{tenant.id}",
    )
    row = await create_routine(
        db_session,
        created_by_user_id="u_pub",
        agent_id="agent_pub",
        agent_name="daimon",
        cron_expr="* * * * *",
        timezone_="UTC",
        trigger_message="trigger",
        next_fire_at=now - timedelta(minutes=1),
        tenant_id=tenant.id,
    )
    await db_session.commit()

    settings = _make_test_settings(monkeypatch)
    fake_client = AsyncAnthropic(api_key="sk-test", base_url="http://localhost:99999")

    # Capture what reconcile_tenant_defaults receives as public_url.
    captured_public_urls: list[str | None] = []

    async def fake_reconcile(
        client: object,
        session_factory: object,
        defaults_root: object,
        *,
        settings: object,
        tenant_id: uuid.UUID,
        public_url: str | None = None,
    ) -> object:
        captured_public_urls.append(public_url)
        return object()

    # Patch resolve_agent so it invokes apply_callable (the closure under test)
    # then returns a stub id. This drives the reconcile_tenant_defaults call path
    # without making real Anthropic API calls.
    async def fake_resolve_agent(
        *args: object, apply_callable: Callable[[], object], **kwargs: object
    ) -> str:
        await apply_callable()  # type: ignore[misc]  # invoke closure to observe args
        return "ag_stub"

    async def fake_resolve_environment(*args: object, **kwargs: object) -> str:
        return "env_stub"

    fire = await _build_fire(
        client=fake_client,
        sm=db_session_factory,
        settings=settings,
        deployment_default=DeploymentDefault(),
        resolver_cache=new_resolver_cache(),
    )

    with (
        unittest.mock.patch(
            "daimon.adapters.scheduler.main.reconcile_tenant_defaults",
            side_effect=fake_reconcile,
        ),
        unittest.mock.patch(
            "daimon.adapters.scheduler.main.resolve_agent",
            side_effect=fake_resolve_agent,
        ),
        unittest.mock.patch(
            "daimon.adapters.scheduler.main.resolve_environment",
            side_effect=fake_resolve_environment,
        ),
        unittest.mock.patch("daimon.adapters.scheduler.main.run_turn", return_value="tail"),
        unittest.mock.patch("daimon.adapters.scheduler.main.record_result"),
    ):
        await fire(row)

    assert len(captured_public_urls) >= 1, (
        "reconcile_tenant_defaults must be called at least once via the apply_callable path"
    )
    expected_url = str(settings.mcp.public_url)
    for url in captured_public_urls:
        assert url == expected_url, (
            f"scheduler closure must thread public_url=str(settings.mcp.public_url)={expected_url!r}; "
            f"got {url!r}"
        )

    await fake_client.close()


async def test_sweep_long_jobs_logs_database_error_instead_of_ending_the_tick() -> None:
    executor = SimpleNamespace(sweep=unittest.mock.AsyncMock(side_effect=SQLAlchemyError("boom")))

    with structlog.testing.capture_logs() as logs:
        await _sweep_long_jobs(executor)  # pyright: ignore[reportArgumentType]

    executor.sweep.assert_awaited_once()
    assert [entry["event"] for entry in logs] == ["scheduler.long_jobs_sweep.failed"]


async def test_sweep_wizard_sessions_swallows_sqlalchemy_error(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """A SQLAlchemyError from the core sweep must not propagate — the wrapper's
    named boundary catch exists so a DB hiccup cannot kill the scheduler loop."""
    with unittest.mock.patch(
        "daimon.adapters.scheduler.main.sweep_expired_wizard_sessions",
        side_effect=SQLAlchemyError("boom"),
    ):
        await _sweep_wizard_sessions(db_session_factory)  # must not raise


async def test_sweep_wizard_sessions_forwards_sessionmaker_and_returns_cleanly(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """Happy path: the wrapper forwards the injected sessionmaker to the core
    sweep and returns without raising."""
    captured_sm: list[async_sessionmaker[AsyncSession]] = []

    async def fake_sweep(
        sm: async_sessionmaker[AsyncSession], *, now: datetime, limit: int = 500
    ) -> int:
        captured_sm.append(sm)
        return 0

    with unittest.mock.patch(
        "daimon.adapters.scheduler.main.sweep_expired_wizard_sessions",
        side_effect=fake_sweep,
    ):
        await _sweep_wizard_sessions(db_session_factory)

    assert captured_sm == [db_session_factory], (
        "wrapper must forward the injected sessionmaker to the core sweep unchanged"
    )


async def test_sweep_slack_event_dedup_swallows_sqlalchemy_error(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """A SQLAlchemyError from the core sweep must not propagate — the wrapper's
    named boundary catch exists so a DB hiccup cannot kill the scheduler loop."""
    with unittest.mock.patch(
        "daimon.adapters.scheduler.main.sweep_expired_slack_event_dedup",
        side_effect=SQLAlchemyError("boom"),
    ):
        await _sweep_slack_event_dedup(db_session_factory)  # must not raise


async def test_sweep_slack_event_dedup_forwards_sessionmaker_and_returns_cleanly(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """Happy path: the wrapper forwards the injected sessionmaker to the core
    sweep and passes a timezone-aware `now`."""
    captured_sm: list[async_sessionmaker[AsyncSession]] = []
    captured_now: list[datetime] = []

    async def fake_sweep(
        sm: async_sessionmaker[AsyncSession], *, now: datetime, limit: int = 500
    ) -> int:
        captured_sm.append(sm)
        captured_now.append(now)
        return 0

    with unittest.mock.patch(
        "daimon.adapters.scheduler.main.sweep_expired_slack_event_dedup",
        side_effect=fake_sweep,
    ):
        await _sweep_slack_event_dedup(db_session_factory)

    assert captured_sm == [db_session_factory], (
        "wrapper must forward the injected sessionmaker to the core sweep unchanged"
    )
    assert captured_now[0].tzinfo is not None, (
        "wrapper must pass a timezone-aware `now` to the core sweep"
    )


@pytest.fixture
def token_prune_state(monkeypatch: pytest.MonkeyPatch) -> dict[str, datetime]:
    """Each test starts with the closed-token prune never having run."""
    state: dict[str, datetime] = {}
    monkeypatch.setattr("daimon.adapters.scheduler.main._last_github_token_prune", state)
    return state


async def test_github_token_prune_runs_at_most_once_per_ten_minutes(
    db_session_factory: async_sessionmaker[AsyncSession],
    token_prune_state: dict[str, datetime],
) -> None:
    starts = datetime(2026, 10, 17, 12, 0, tzinfo=UTC)
    ran_at: list[datetime] = []

    async def fake_sweep(sm: async_sessionmaker[AsyncSession], *, now: datetime) -> int:
        assert sm is db_session_factory
        ran_at.append(now)
        return 0

    with unittest.mock.patch(
        "daimon.adapters.scheduler.main.sweep_closed_github_issued_tokens",
        side_effect=fake_sweep,
    ):
        # The scheduler ticks every 30 seconds; only the first and the 10-minute mark run.
        for tick in range(0, 21):
            await _sweep_github_issued_tokens(
                db_session_factory, now=starts + timedelta(seconds=30 * tick)
            )
        await _sweep_github_issued_tokens(
            db_session_factory, now=starts + timedelta(minutes=10, seconds=1)
        )

    assert ran_at == [starts, starts + timedelta(minutes=10)]


async def test_github_token_prune_waits_out_the_interval_after_a_database_error(
    db_session_factory: async_sessionmaker[AsyncSession],
    token_prune_state: dict[str, datetime],
) -> None:
    starts = datetime(2026, 10, 17, 12, 0, tzinfo=UTC)
    with unittest.mock.patch(
        "daimon.adapters.scheduler.main.sweep_closed_github_issued_tokens",
        side_effect=SQLAlchemyError("boom"),
    ) as sweep:
        await _sweep_github_issued_tokens(db_session_factory, now=starts)  # must not raise
        await _sweep_github_issued_tokens(db_session_factory, now=starts + timedelta(seconds=30))
        assert sweep.call_count == 1, "a failing database is retried per interval, not per tick"
        await _sweep_github_issued_tokens(db_session_factory, now=starts + timedelta(minutes=10))
        assert sweep.call_count == 2


async def test_github_token_prune_deletes_closed_rows_and_keeps_live_ones(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    token_prune_state: dict[str, datetime],
) -> None:
    tenant = await make_tenant(db_session)
    now = datetime.now(UTC)

    async def insert(status: str, expired_ago: timedelta) -> uuid.UUID:
        token_id = uuid.uuid4()
        await db_session.execute(
            text("""
            INSERT INTO github_issued_tokens
                (token_id, tenant_id, agent_id, session_id, installation_id, repo_ids,
                 permissions, grant_versions, expires_at, status)
            VALUES (:token_id, :tenant, gen_random_uuid(), 'sesn_prune', 77, ARRAY[1]::bigint[],
                    '{}'::jsonb, '{}'::jsonb, :expires_at, :status)
            """),
            {
                "token_id": token_id,
                "tenant": tenant.id,
                "expires_at": now - expired_ago,
                "status": status,
            },
        )
        return token_id

    await insert("revoked", timedelta(days=8))
    await insert("pending", timedelta(hours=2))
    young_revoked = await insert("revoked", timedelta(days=1))
    old_delivered = await insert("delivered", timedelta(days=30))
    await db_session.commit()

    await _sweep_github_issued_tokens(db_session_factory)

    async with db_session_factory() as session:
        remaining = set(
            (await session.execute(text("SELECT token_id FROM github_issued_tokens"))).scalars()
        )
    assert remaining == {young_revoked, old_delivered}


async def test_github_token_sweep_closes_expired_rows_without_calling_github(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    token_prune_state: dict[str, datetime],
) -> None:
    tenant = await make_tenant(db_session)
    now = datetime.now(UTC)
    ids: dict[str, uuid.UUID] = {}
    for name, status, expired_ago in (
        ("old", "delivered", timedelta(days=8)),
        ("expired", "delivered", timedelta(hours=2)),
        ("expired_stored", "stored", timedelta(hours=2)),
        ("just_expired", "delivered", timedelta(minutes=30)),
        ("live", "delivered", timedelta(minutes=-30)),
    ):
        ids[name] = uuid.uuid4()
        await db_session.execute(
            text("""
            INSERT INTO github_issued_tokens
                (token_id, tenant_id, agent_id, session_id, installation_id, repo_ids,
                 permissions, grant_versions, expires_at, status)
            VALUES (:token_id, :tenant, gen_random_uuid(), 'sesn_expiry', 77, ARRAY[1]::bigint[],
                    '{}'::jsonb, '{}'::jsonb, :expires_at, :status)
            """),
            {
                "token_id": ids[name],
                "tenant": tenant.id,
                "expires_at": now - expired_ago,
                "status": status,
            },
        )
    await db_session.commit()
    fernet = build_multifernet((Fernet.generate_key().decode(),))

    with (
        unittest.mock.patch(
            "daimon.adapters.scheduler.main.revoke_token",
            side_effect=AssertionError("called GitHub"),
        ),
        unittest.mock.patch("daimon.adapters.scheduler.main.select_stale_tokens", return_value=[]),
    ):
        await _sweep_github_app_tokens(db_session_factory, fernet=fernet)

    async def statuses() -> dict[uuid.UUID, str]:
        async with db_session_factory() as session:
            rows = await session.execute(text("SELECT token_id, status FROM github_issued_tokens"))
            return {row.token_id: row.status for row in rows}

    assert await statuses() == {
        ids["old"]: "revoked",
        ids["expired"]: "revoked",
        ids["expired_stored"]: "revoked",
        ids["just_expired"]: "delivered",
        ids["live"]: "delivered",
    }
    async with db_session_factory() as session:
        audited = await session.scalar(text("SELECT count(*) FROM security_audit_events"))
    assert audited == 0, "closing an expired token writes no audit row"

    await _sweep_github_issued_tokens(db_session_factory)
    assert ids["old"] not in await statuses(), "a closed row goes 7 days after its expiry"
    assert ids["expired"] in await statuses()


async def test_sweep_retired_turn_card_intents_swallows_sqlalchemy_error(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    with unittest.mock.patch(
        "daimon.adapters.scheduler.main.sweep_retired_turn_card_intents",
        side_effect=SQLAlchemyError("boom"),
    ):
        await _sweep_retired_turn_card_intents(db_session_factory)


async def test_sweep_retired_turn_card_intents_forwards_sessionmaker_and_now(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    captured: list[tuple[async_sessionmaker[AsyncSession], datetime]] = []

    async def fake_sweep(sm: async_sessionmaker[AsyncSession], *, now: datetime) -> int:
        captured.append((sm, now))
        return 0

    with unittest.mock.patch(
        "daimon.adapters.scheduler.main.sweep_retired_turn_card_intents",
        side_effect=fake_sweep,
    ):
        await _sweep_retired_turn_card_intents(db_session_factory)

    assert captured[0][0] is db_session_factory
    assert captured[0][1].tzinfo is not None


async def test_run_loops_keeps_ticking_while_a_usage_pass_is_in_flight() -> None:
    """A usage pass that outlasts many ticks no longer holds up routine claims,
    and stopping cancels the pass in flight."""
    stop = asyncio.Event()
    ticks = 0
    pass_cancelled = False

    async def tick() -> None:
        nonlocal ticks
        ticks += 1
        if ticks == 3:
            stop.set()

    async def endless_pass() -> None:
        nonlocal pass_cancelled
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            pass_cancelled = True
            raise

    async with asyncio.timeout(5):
        await _run_loops(
            tick=tick,
            housekeeping=unittest.mock.AsyncMock(),
            github_sessions=unittest.mock.AsyncMock(),
            usage_sweep=endless_pass,
            compute_sweep=unittest.mock.AsyncMock(),
            compute_task_poll=unittest.mock.AsyncMock(),
            privacy_sweep=unittest.mock.AsyncMock(),
            interval_s=0.01,
            stop_event=stop,
        )

    assert ticks == 3, f"ticks continue while the usage pass runs, got {ticks}"
    assert pass_cancelled, "stopping cancels the usage pass in flight"


async def test_run_loops_repeats_usage_passes_while_a_tick_is_in_flight() -> None:
    """Usage passes keep their own cadence when a tick is slow."""
    stop = asyncio.Event()
    third_pass = asyncio.Event()
    passes = 0

    async def slow_tick() -> None:
        await third_pass.wait()
        stop.set()

    async def usage_pass() -> None:
        nonlocal passes
        passes += 1
        if passes == 3:
            third_pass.set()

    async with asyncio.timeout(5):
        await _run_loops(
            tick=slow_tick,
            housekeeping=unittest.mock.AsyncMock(),
            github_sessions=unittest.mock.AsyncMock(),
            usage_sweep=usage_pass,
            compute_sweep=unittest.mock.AsyncMock(),
            compute_task_poll=unittest.mock.AsyncMock(),
            privacy_sweep=unittest.mock.AsyncMock(),
            interval_s=0.01,
            stop_event=stop,
        )

    assert passes >= 3, f"usage passes repeat while the first tick is still running, got {passes}"


async def test_run_loops_ends_when_a_usage_pass_crashes() -> None:
    """An error the sweep's own boundary does not catch still stops the
    scheduler, as it did when the sweep ran inline."""

    async def tick() -> None:
        return None

    async def crashing_pass() -> None:
        raise RuntimeError("unexpected sweep failure")

    async with asyncio.timeout(5):
        with pytest.raises(ExceptionGroup) as raised:
            await _run_loops(
                tick=tick,
                housekeeping=unittest.mock.AsyncMock(),
                github_sessions=unittest.mock.AsyncMock(),
                usage_sweep=crashing_pass,
                compute_sweep=unittest.mock.AsyncMock(),
                compute_task_poll=unittest.mock.AsyncMock(),
                privacy_sweep=unittest.mock.AsyncMock(),
                interval_s=0.01,
                stop_event=asyncio.Event(),
            )

    assert raised.group_contains(RuntimeError, match="unexpected sweep failure"), (
        "the sweep's error propagates out of the loops"
    )


async def test_run_loops_ends_when_a_tick_crashes() -> None:
    """A tick crash stops the scheduler and cancels a usage pass in flight."""
    pass_cancelled = asyncio.Event()

    async def crashing_tick() -> None:
        await asyncio.sleep(0)
        raise RuntimeError("unexpected tick failure")

    async def endless_pass() -> None:
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            pass_cancelled.set()
            raise

    async with asyncio.timeout(5):
        with pytest.raises(ExceptionGroup) as raised:
            await _run_loops(
                tick=crashing_tick,
                housekeeping=unittest.mock.AsyncMock(),
                github_sessions=unittest.mock.AsyncMock(),
                usage_sweep=endless_pass,
                compute_sweep=unittest.mock.AsyncMock(),
                compute_task_poll=unittest.mock.AsyncMock(),
                privacy_sweep=unittest.mock.AsyncMock(),
                interval_s=0.01,
                stop_event=asyncio.Event(),
            )

    assert raised.group_contains(RuntimeError, match="unexpected tick failure"), (
        "the tick's error propagates out of the loops"
    )
    assert pass_cancelled.is_set(), "the usage pass in flight is cancelled"


async def test_a_lost_lock_cancels_a_pass_in_flight_once() -> None:
    """A second cancel lands while the first one's connection closes, and that connection
    never goes back to the pool."""
    stop, lost, started = asyncio.Event(), asyncio.Event(), asyncio.Event()
    cancels = 0
    limits: list[float] = []
    hard_exit = HardExit(pytest.fail, limit_s=200, later=lambda after, _: limits.append(after))

    async def lose_the_lock() -> None:
        await started.wait()
        hard_exit.begin(100)
        lost.set()
        stop.set()

    async def pass_in_flight() -> None:
        nonlocal cancels
        started.set()
        try:
            await asyncio.Future()
        except asyncio.CancelledError:
            cancels += 1
            try:
                for _ in range(20):  # what it still does, such as closing a connection
                    await asyncio.sleep(0)
            except asyncio.CancelledError:
                cancels += 1
            raise

    async with asyncio.timeout(5):
        with pytest.raises(scheduler_main._SchedulerLockLost):  # pyright: ignore[reportPrivateUsage]
            await _run_loops(
                tick=lose_the_lock,
                housekeeping=unittest.mock.AsyncMock(),
                github_sessions=unittest.mock.AsyncMock(),
                usage_sweep=None,
                compute_sweep=unittest.mock.AsyncMock(),
                compute_task_poll=unittest.mock.AsyncMock(),
                privacy_sweep=pass_in_flight,
                interval_s=0.01,
                stop_event=stop,
                lock_loss_event=lost,
                passes_ended=hard_exit.begin,
            )
    assert cancels == 1
    assert limits == [100], "its own limit, and no more time after it"


@pytest.mark.parametrize("finishing", ["housekeeping", "github_sessions"])
async def test_what_a_stop_cancels_has_a_limit_and_what_may_finish_has_none(finishing: str) -> None:
    """A cancelled query waits for its answer, on a silent network for ever. The limit of a
    stop begins there, once nothing is left that may still finish."""
    stop, started, cancelled, go_on, begun, let_go = (asyncio.Event() for _ in range(6))
    steps: list[str] = []

    async def finishes() -> None:
        started.set()
        await go_on.wait()
        steps.append("the pass has finished")

    async def never_ends() -> None:
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            cancelled.set()
            await let_go.wait()
            raise

    def begins() -> None:
        steps.append("the limit begins")
        begun.set()

    passes = dict.fromkeys(("housekeeping", "github_sessions"), unittest.mock.AsyncMock())
    running = asyncio.create_task(
        _run_loops(
            tick=unittest.mock.AsyncMock(),
            **(passes | {finishing: finishes}),
            usage_sweep=None,
            compute_sweep=unittest.mock.AsyncMock(),
            compute_task_poll=unittest.mock.AsyncMock(),
            privacy_sweep=never_ends,
            interval_s=0.01,
            stop_event=stop,
            passes_ended=begins,
        )
    )

    try:
        async with hang_limit("the stop to cancel the loops"):
            await started.wait()
            stop.set()
            await cancelled.wait()
        assert steps == [], "the pass in flight has no limit"
        go_on.set()
        async with hang_limit("the limit to begin"):
            await begun.wait()
        assert steps == ["the pass has finished", "the limit begins"] and not running.done()
    finally:
        go_on.set()
        let_go.set()
        async with hang_limit("the loops to end"):
            await running


async def test_an_error_gives_the_loops_that_it_cancels_a_limit() -> None:
    """A database that went silent is a likely cause of it, and hangs a cancelled query too."""
    cancelled, begun, let_go = (asyncio.Event() for _ in range(3))

    async def never_ends() -> None:
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            cancelled.set()
            await let_go.wait()
            raise

    running = asyncio.create_task(
        _run_loops(
            tick=unittest.mock.AsyncMock(),
            housekeeping=unittest.mock.AsyncMock(),
            github_sessions=unittest.mock.AsyncMock(),
            usage_sweep=unittest.mock.AsyncMock(side_effect=RuntimeError("a loop broke")),
            compute_sweep=unittest.mock.AsyncMock(),
            compute_task_poll=unittest.mock.AsyncMock(),
            privacy_sweep=never_ends,
            interval_s=0.01,
            stop_event=asyncio.Event(),
            passes_ended=begun.set,
        )
    )
    try:
        async with hang_limit("the error to cancel the loops"):
            await cancelled.wait()
        async with hang_limit("the limit to begin"):
            await begun.wait()
        assert not running.done()
    finally:
        let_go.set()
        async with hang_limit("the loops to end"):
            await asyncio.wait({running})
    with pytest.raises(ExceptionGroup) as raised:
        running.result()
    assert raised.group_contains(RuntimeError, match="a loop broke")


async def test_a_pass_that_fails_after_the_stop_still_ends_the_loops_with_its_error() -> None:
    stop = asyncio.Event()

    async def fails() -> None:
        stop.set()
        for _ in range(5):  # until the stop waits for it
            await asyncio.sleep(0)
        raise RuntimeError("the last pass failed")

    async with hang_limit("the loops to end"):
        with pytest.raises(ExceptionGroup) as raised:
            await _run_loops(
                tick=unittest.mock.AsyncMock(),
                housekeeping=fails,
                github_sessions=stop.wait,  # pyright: ignore[reportArgumentType]
                usage_sweep=None,
                compute_sweep=unittest.mock.AsyncMock(),
                compute_task_poll=unittest.mock.AsyncMock(),
                privacy_sweep=asyncio.Event().wait,  # pyright: ignore[reportArgumentType]
                interval_s=0.01,
                stop_event=stop,
                passes_ended=lambda: None,
            )
    assert raised.group_contains(RuntimeError, match="the last pass failed")


@pytest.mark.parametrize("slow", ["housekeeping", "github_sessions"])
async def test_run_loops_keeps_ticking_while_a_background_pass_is_in_flight(slow: str) -> None:
    """Slow housekeeping or GitHub session upkeep never holds up routine claims or the
    other, and a stop lets the pass in flight finish."""
    stop = asyncio.Event()
    slow_started = asyncio.Event()
    ticks = 0
    other_passes = 0
    finished = False

    async def tick() -> None:
        nonlocal ticks
        await slow_started.wait()
        ticks += 1
        if ticks >= 3 and other_passes >= 3:
            stop.set()

    async def slow_pass() -> None:
        nonlocal finished
        slow_started.set()
        await stop.wait()
        await asyncio.sleep(0.02)
        finished = True

    async def other_pass() -> None:
        nonlocal other_passes
        other_passes += 1

    async with asyncio.timeout(5):
        await _run_loops(
            tick=tick,
            housekeeping=slow_pass if slow == "housekeeping" else other_pass,
            github_sessions=slow_pass if slow == "github_sessions" else other_pass,
            usage_sweep=unittest.mock.AsyncMock(),
            compute_sweep=unittest.mock.AsyncMock(),
            compute_task_poll=unittest.mock.AsyncMock(),
            privacy_sweep=unittest.mock.AsyncMock(),
            interval_s=0.01,
            stop_event=stop,
        )

    assert ticks >= 3
    assert other_passes >= 3
    assert finished, "a pass in flight finishes before the loops end"


async def test_run_loops_keeps_ticking_while_privacy_upstream_is_slow() -> None:
    stop = asyncio.Event()
    upstream_started = asyncio.Event()
    ticks = 0
    cancelled = False

    async def tick() -> None:
        nonlocal ticks
        await upstream_started.wait()
        ticks += 1
        if ticks == 3:
            stop.set()

    async def slow_privacy() -> None:
        nonlocal cancelled
        upstream_started.set()
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            cancelled = True
            raise

    async with asyncio.timeout(5):
        await _run_loops(
            tick=tick,
            housekeeping=unittest.mock.AsyncMock(),
            github_sessions=unittest.mock.AsyncMock(),
            usage_sweep=unittest.mock.AsyncMock(),
            compute_sweep=unittest.mock.AsyncMock(),
            compute_task_poll=unittest.mock.AsyncMock(),
            privacy_sweep=slow_privacy,
            interval_s=0.01,
            stop_event=stop,
        )

    assert ticks == 3
    assert cancelled


async def test_run_loops_keeps_ticking_and_settling_while_retention_runs_long() -> None:
    """The retention sweep has its own loop: a long sweep delays neither the tick nor usage."""
    stop = asyncio.Event()
    retention_started = asyncio.Event()
    ticks = settles = 0
    cancelled = False

    async def tick() -> None:
        nonlocal ticks
        await retention_started.wait()
        ticks += 1
        if ticks == 3:
            stop.set()

    async def usage() -> None:
        nonlocal settles
        settles += 1

    async def slow_retention() -> None:
        nonlocal cancelled
        retention_started.set()
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            cancelled = True
            raise

    async with asyncio.timeout(5):
        await _run_loops(
            tick=tick,
            housekeeping=unittest.mock.AsyncMock(),
            github_sessions=unittest.mock.AsyncMock(),
            usage_sweep=usage,
            privacy_sweep=unittest.mock.AsyncMock(),
            retention_sweep=slow_retention,
            compute_sweep=unittest.mock.AsyncMock(),
            compute_task_poll=unittest.mock.AsyncMock(),
            interval_s=0.01,
            stop_event=stop,
        )

    assert ticks == 3, "ticks continued while the retention sweep was running"
    assert settles >= 1, "usage settlement ran while the retention sweep was running"
    assert cancelled, "stopping cancels the sweep in flight"


@pytest.mark.parametrize(
    ("policy_sql", "expected_error"),
    [
        ('{"invoker_user_ids": ["staff"]}', "invoker_not_allowed"),
        ("null", "access_policy_unreadable"),
        ('{"agent_channel_pins": {"daimon": ["rx-chan"]}}', "runs_elsewhere"),
    ],
    ids=["creator-not-allowlisted", "unreadable-policy", "agent-pinned-elsewhere"],
)
async def test_fire_skips_routine_the_invoker_policy_refuses(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
    policy_sql: str,
    expected_error: str,
) -> None:
    """SYS-047: a routine fires as its creator, so taking the creator off the
    allowlist stops it; a policy that can't be read stops it too."""
    now = datetime(2026, 5, 30, 12, 0, 0, tzinfo=UTC)
    tenant = await make_tenant(db_session)
    await tenant_ledger.insert_entry(
        db_session,
        tenant_id=tenant.id,
        delta_usd=Decimal("10"),
        reason="trial_credit",
        idempotency_key=f"trial:{tenant.id}",
    )
    await db_session.execute(
        text(
            "INSERT INTO tenant_access_policies (tenant_id, policy) VALUES (:t, CAST(:p AS jsonb))"
        ),
        {"t": tenant.id, "p": policy_sql},
    )
    row = await create_routine(
        db_session,
        created_by_user_id="u1",
        agent_id="agent_x",
        agent_name="daimon",
        cron_expr="* * * * *",
        timezone_="UTC",
        trigger_message="trigger",
        next_fire_at=now - timedelta(minutes=1),
        tenant_id=tenant.id,
    )
    await db_session.commit()

    fake_client = AsyncAnthropic(api_key="sk-test", base_url="http://localhost:99999")
    fire = await _build_fire(
        client=fake_client,
        sm=db_session_factory,
        settings=_make_test_settings(monkeypatch),
        deployment_default=DeploymentDefault(),
        resolver_cache=new_resolver_cache(),
    )
    with unittest.mock.patch(
        "daimon.adapters.scheduler.main.run_turn",
        side_effect=AssertionError("a refused routine must not run a turn"),
    ):
        await fire(row)

    async with db_session_factory() as s:
        fetched = await get_routine(s, row.id, tenant_id=tenant.id)
    assert fetched is not None, "routine row must still exist after the skip"
    assert fetched.last_error == expected_error, f"got {fetched.last_error!r}"
    await fake_client.close()


# --- FEAT-085: routine destination and fallback post -----------------------


async def _fire_with_fake_turn(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
    *,
    destination: tuple[str, str] | None,
    agent_posts_to: str | None,
    policy: object | None = None,
    membership_resolver=None,
    send_dm=None,
    dm_mode: str | None = None,
    tenant_dms: bool = True,
    ran_agent_name: str = "daimon",
    fires: int = 1,
    final: str = "Weekly summary: all green.",
    reports_problem: bool = False,
    agent_post_tool: str = "send_message",
    turn_refusal: Exception | None = None,
) -> tuple[RoutineRow, dict[str, object]]:
    from daimon.core.stores.direct_messages import set_dm_enabled
    from daimon.core.turn.state import ToolUseBlock, TurnState

    now = datetime(2026, 9, 28, 12, 0, 0, tzinfo=UTC)
    tenant = await make_tenant(db_session)
    await set_dm_enabled(db_session, tenant_id=tenant.id, enabled=tenant_dms)
    if policy is not None:
        from daimon.testing.access_policy import seed_access_policy

        await seed_access_policy(db_session, tenant_id=tenant.id, policy=policy)  # type: ignore[arg-type]
    await tenant_ledger.insert_entry(
        db_session,
        tenant_id=tenant.id,
        delta_usd=Decimal("10.00"),
        reason="trial_credit",
        idempotency_key=f"trial:{tenant.id}",
    )
    row = await create_routine(
        db_session,
        created_by_user_id="U_DEST",
        agent_id="agent_dest",
        agent_name="daimon",
        cron_expr="0 9 * * 1",
        timezone_="Europe/Lisbon",
        trigger_message="summarize the week",
        next_fire_at=now - timedelta(minutes=1),
        tenant_id=tenant.id,
        destination_kind=destination[0] if destination else None,
        destination_id=destination[1] if destination else None,
    )
    await db_session.commit()
    seen: dict[str, object] = {}

    async def fake_run_turn(**kwargs: object) -> object:
        seen.update(kwargs)
        if turn_refusal is not None:
            raise turn_refusal
        blocks: list[ToolUseBlock] = []
        if agent_posts_to is not None:
            blocks.append(
                ToolUseBlock(
                    kind="tool_use",
                    id="tu_post",
                    type="agent.mcp_tool_use",
                    name=agent_post_tool,
                    input={"channel_id": agent_posts_to, "content": "done"},
                    mcp_server_name="daimon-mcp",
                    status="complete",
                )
            )
        if reports_problem:
            blocks.append(
                ToolUseBlock(
                    kind="tool_use",
                    id="tu_problem",
                    type="agent.mcp_tool_use",
                    name="report_routine_problem",
                    input={"category": "source_unavailable", "note": "x"},
                    mcp_server_name="daimon-mcp",
                    status="complete",
                )
            )
        on_state = kwargs["on_state"]
        assert callable(on_state)
        on_state(TurnState(content=list(blocks)))
        return final

    settings = _make_test_settings(monkeypatch)
    if dm_mode is not None:
        from daimon.core.config import DirectMessagePolicy

        settings = settings.model_copy(
            update={"direct_message_policies": {tenant.id: DirectMessagePolicy(mode=dm_mode)}}  # type: ignore[arg-type]
        )
    fire = await _build_fire(
        client=AsyncAnthropic(api_key="sk-test", base_url="http://localhost:99999"),
        sm=db_session_factory,
        settings=settings,
        deployment_default=DeploymentDefault(),
        resolver_cache=new_resolver_cache(),
        membership_resolver=membership_resolver,
        send_dm=send_dm,
    )

    async def fake_resolve(*args: object, **kwargs: object) -> str:
        return "agent_dest"

    async def fake_retrieve(*args: object, **kwargs: object) -> object:
        return types.SimpleNamespace(name=ran_agent_name, metadata={})

    with (
        unittest.mock.patch("daimon.adapters.scheduler.main.run_turn", side_effect=fake_run_turn),
        unittest.mock.patch(
            "daimon.adapters.scheduler.main.resolve_agent", side_effect=fake_resolve
        ),
        unittest.mock.patch(
            "daimon.adapters.scheduler.main.resolve_environment", side_effect=fake_resolve
        ),
        unittest.mock.patch(
            "daimon.adapters.scheduler.main.retrieve_agent",
            side_effect=fake_retrieve,
        ),
    ):
        for _ in range(fires):  # a repeat fires the row as first claimed
            await fire(row)
    async with db_session_factory() as s:
        after = await get_routine(s, row.id, tenant_id=tenant.id)
    assert after is not None
    return after, seen


async def test_claude_channel_routine_records_membership_refusal_without_alerting(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from daimon.core.turn.errors import AdmissionDenied
    from structlog.testing import capture_logs

    rest = _SentDms()
    with capture_logs() as logs:
        after, seen = await _fire_with_fake_turn(
            db_session,
            db_session_factory,
            monkeypatch,
            destination=("channel", "234"),
            agent_posts_to=None,
            send_dm=rest,
            turn_refusal=AdmissionDenied(reason="membership_unavailable"),
        )
    assert seen and after.last_error is not None and "Try again in a minute." in after.last_error
    assert after.enabled and after.delivery_status is None and not rest.sent
    assert not any(log["event"] == "routine.fire_failed" for log in logs)


async def test_fire_without_destination_is_unchanged(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    after, seen = await _fire_with_fake_turn(
        db_session, db_session_factory, monkeypatch, destination=None, agent_posts_to=None
    )

    assert seen["trigger_message"] == "summarize the week", "no controls without a destination"
    assert after.last_result_tail == "Weekly summary: all green."
    assert after.delivery_status is None, "nothing queued without a destination"


async def test_fire_with_destination_queues_the_tail_when_the_agent_did_not_post(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    after, seen = await _fire_with_fake_turn(
        db_session,
        db_session_factory,
        monkeypatch,
        destination=("channel", "111222333"),
        agent_posts_to=None,
    )

    trigger = str(seen["trigger_message"])
    assert trigger.startswith("<turn_controls>\n")
    assert '"channel_id": "111222333"' in trigger
    assert '"schedule": "0 9 * * 1"' in trigger
    assert trigger.endswith("</turn_controls>\nsummarize the week")
    assert after.delivery_status == "pending"


@pytest.mark.parametrize("reports_problem", [False, True], ids=["quiet", "reported_a_problem"])
async def test_fire_with_destination_queues_no_text_for_a_quiet_run(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
    reports_problem: bool,
) -> None:
    """Admins see a reported problem on Issues, its owner is told (`RoutineFireStore.finish`)
    and the destination stays quiet."""
    after, _seen = await _fire_with_fake_turn(
        db_session,
        db_session_factory,
        monkeypatch,
        destination=("channel", "111222333"),
        agent_posts_to=None,
        final="I checked.\n\nNO_POST: nothing new",
        reports_problem=reports_problem,
    )

    assert not after.delivery_payload, "the outbox settles it as no_result"
    assert after.last_result_tail == "nothing new", "the record keeps the reason"
    assert after.last_problem == ("source_unavailable" if reports_problem else None)


@pytest.mark.parametrize("tool", ["send_message", "create_thread"])
async def test_fire_with_destination_skips_the_fallback_when_the_agent_posted(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
    tool: str,
) -> None:
    """A post to the channel, or a thread opened under it, is the run's own delivery."""
    after, _seen = await _fire_with_fake_turn(
        db_session,
        db_session_factory,
        monkeypatch,
        destination=("channel", "111222333"),
        agent_posts_to="111222333",
        agent_post_tool=tool,
        final="I posted the check-in thread for today's meeting.",
    )

    assert (after.delivery_status, after.delivery_note) == ("skipped", "agent_posted")


async def test_fire_posting_elsewhere_still_queues_the_fallback(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    after, _seen = await _fire_with_fake_turn(
        db_session,
        db_session_factory,
        monkeypatch,
        destination=("channel", "111222333"),
        agent_posts_to="999",
    )

    assert after.delivery_status == "pending"


async def test_fire_does_not_invite_a_post_into_a_destination_protected_since(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Eval regression: the controls must not tell the agent to post into a
    channel the access policy now protects (send_message has no guard yet)."""
    from daimon.core.access_policy import TenantAccessPolicy

    after, seen = await _fire_with_fake_turn(
        db_session,
        db_session_factory,
        monkeypatch,
        destination=("channel", "111222333"),
        agent_posts_to=None,
        policy=TenantAccessPolicy(protected_channel_ids=("111222333",)),
    )

    trigger = str(seen["trigger_message"])
    assert "do not post there" in trigger
    assert "posts your full final reply there" not in trigger
    assert after.delivery_status == "pending", "the poster still routes it (DM fallback)"


@pytest.mark.parametrize(
    ("kind", "policy_kwargs"),
    [
        # A thread under a channel protected since: the scheduler cannot see
        # the thread's parent, so it must not invite a direct post.
        ("thread", {"protected_channel_ids": ("444",)}),
        ("thread", {"protected_category_ids": ("77",)}),
        # A channel in a category protected since.
        ("channel", {"protected_category_ids": ("77",)}),
    ],
)
async def test_fire_does_not_invite_a_post_when_placement_cannot_be_checked(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
    kind: str,
    policy_kwargs: dict[str, tuple[str, ...]],
) -> None:
    """Review regression (round 2): fire-time protection only checked the id,
    so a thread under a protected parent/category was still offered."""
    from daimon.core.access_policy import TenantAccessPolicy

    after, seen = await _fire_with_fake_turn(
        db_session,
        db_session_factory,
        monkeypatch,
        destination=(kind, "111222333"),
        agent_posts_to=None,
        policy=TenantAccessPolicy(**policy_kwargs),
    )

    if kind == "thread":
        assert after.last_error == "routine_destination_parent_unknown"
        assert not seen, "unknown parent must refuse before starting the provider turn"
        return
    trigger = str(seen["trigger_message"])
    assert "Do not post to the destination yourself" in trigger
    assert "posts your full final reply there" not in trigger
    assert after.delivery_status == "pending", "the poster resolves placement and delivers"


async def test_fire_still_invites_a_post_when_nothing_relevant_is_protected(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from daimon.core.access_policy import TenantAccessPolicy

    _after, seen = await _fire_with_fake_turn(
        db_session,
        db_session_factory,
        monkeypatch,
        destination=("channel", "111222333"),
        agent_posts_to=None,
        policy=TenantAccessPolicy(protected_channel_ids=("999",)),
    )

    assert "posts your full final reply there" in str(seen["trigger_message"])


async def test_settle_promo_credit_grants_a_due_timed_code(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """The tick step grants timed credit whose window opened since the last tick."""
    start = datetime.now(UTC) - timedelta(minutes=5)
    terms = build_promo_code_terms(
        amount_usd=Decimal("10"),
        timed=True,
        credit_starts_at=start,
        credit_ends_at=start + timedelta(days=1),
    )
    async with db_session_factory.begin() as s:
        tenant = await make_tenant(s)
        code = await promo_store.insert_promo_code(s, code_hash="h", terms=terms)
        assert code is not None, "the promo code should be inserted"
        await promo_store.insert_redemption(
            s,
            promo_code_id=code.id,
            tenant_id=tenant.id,
            account_id=None,
            now=start - timedelta(hours=1),
            granted=False,
        )
    await _settle_promo_credit(db_session_factory)
    async with db_session_factory() as s:
        assert await tenant_ledger.get_balance(s, tenant_id=tenant.id) == Decimal("10"), (
            "the due timed credit should be granted"
        )


async def test_settle_promo_credit_swallows_sqlalchemy_error(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """A database error in promo settlement is logged, not raised into the tick."""
    with unittest.mock.patch(
        "daimon.adapters.scheduler.main.settle_promo_credit",
        side_effect=SQLAlchemyError("boom"),
    ):
        await _settle_promo_credit(db_session_factory)  # must not raise


@pytest.mark.parametrize(
    ("destination_kind", "destination_id", "channel_id"),
    [("channel", "room", "room"), ("thread", "555000555", None)],
    ids=["channel", "thread saved without its parent"],
)
async def test_fire_skips_a_routine_that_would_post_across_an_isolated_channels_line(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
    destination_kind: Literal["channel", "thread"],
    destination_id: str,
    channel_id: str | None,
) -> None:
    """Routing may change after a routine is saved: an outside agent's routine
    posting into a channel isolated since then is skipped, not run. A Discord
    thread saved before its parent was recorded may lie under that channel, so
    it is skipped too while anything is isolated."""
    from daimon.core.access_policy import TenantAccessPolicy
    from daimon.testing.access_policy import seed_access_policy
    from daimon.testing.ma_models import ma_agent

    now = datetime(2026, 5, 30, 12, 0, 0, tzinfo=UTC)
    tenant = await make_tenant(db_session)
    await tenant_ledger.insert_entry(
        db_session,
        tenant_id=tenant.id,
        delta_usd=Decimal("10"),
        reason="trial_credit",
        idempotency_key=f"trial:{tenant.id}",
    )
    await seed_access_policy(
        db_session,
        tenant_id=tenant.id,
        policy=TenantAccessPolicy(
            sealed_channel_ids=("room",),
            isolated_channel_ids=("room",),
            agent_channel_pins={"local": ("room",)},
        ),
    )
    row = await create_routine(
        db_session,
        created_by_user_id="u1",
        agent_id="agent_x",
        agent_name="daimon",
        cron_expr="* * * * *",
        timezone_="UTC",
        trigger_message="trigger",
        next_fire_at=now - timedelta(minutes=1),
        tenant_id=tenant.id,
        destination_kind=destination_kind,
        destination_id=destination_id,
        channel_id=channel_id,
    )
    await db_session.commit()

    client = AsyncAnthropic(api_key="sk-test", base_url="http://localhost:99999")
    fire = await _build_fire(
        client=client,
        sm=db_session_factory,
        settings=_make_test_settings(monkeypatch),
        deployment_default=DeploymentDefault(),
        resolver_cache=new_resolver_cache(),
    )

    async def fake_resolve(*args: object, **kwargs: object) -> str:
        return "agent_x"

    agent = ma_agent(id="agent_x", name="daimon", tenant_id=tenant.id)
    with (
        unittest.mock.patch(
            "daimon.adapters.scheduler.main.run_turn",
            side_effect=AssertionError("a routine crossing the line must not run a turn"),
        ),
        unittest.mock.patch(
            "daimon.adapters.scheduler.main.resolve_agent", side_effect=fake_resolve
        ),
        unittest.mock.patch(
            "daimon.adapters.scheduler.main.resolve_environment", side_effect=fake_resolve
        ),
        unittest.mock.patch.object(
            client.beta.agents, "retrieve", new=unittest.mock.AsyncMock(return_value=agent)
        ),
    ):
        await fire(row)

    async with db_session_factory() as s:
        fetched = await get_routine(s, row.id, tenant_id=tenant.id)
    expected = "routine_destination_parent_unknown" if channel_id is None else "own_agents_only"
    assert fetched is not None and fetched.last_error == expected
    await client.close()


@pytest.mark.parametrize(
    ("destination", "pinned_out"),
    [(None, True), ("999000999", True), ("111000111", False)],
    ids=["no-destination", "other-channel", "pinned-channel"],
)
async def test_fire_checks_the_pin_on_the_agent_that_will_run_by_its_display_name(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
    destination: str | None,
    pinned_out: bool,
) -> None:
    """The routine saved its config name; the pin is on the agent's display name.
    The fire must check the resolved agent's names, not the saved name alone."""
    from daimon.core.access_policy import TenantAccessPolicy
    from daimon.testing.access_policy import seed_access_policy
    from daimon.testing.ma_models import ma_agent

    now = datetime(2026, 9, 28, 12, 0, 0, tzinfo=UTC)
    tenant = await make_tenant(db_session)
    await seed_access_policy(
        db_session,
        tenant_id=tenant.id,
        policy=TenantAccessPolicy(agent_channel_pins={"Acme Display": ("111000111",)}),
    )
    await tenant_ledger.insert_entry(
        db_session,
        tenant_id=tenant.id,
        delta_usd=Decimal("10.00"),
        reason="trial_credit",
        idempotency_key=f"trial:{tenant.id}",
    )
    row = await create_routine(
        db_session,
        created_by_user_id="U_PIN",
        agent_id="agent_dest",
        agent_name="acme-config",
        cron_expr="0 9 * * 1",
        timezone_="UTC",
        trigger_message="report",
        next_fire_at=now - timedelta(minutes=1),
        tenant_id=tenant.id,
        destination_kind="channel" if destination else None,
        destination_id=destination,
    )
    await db_session.commit()
    client = AsyncAnthropic(api_key="sk-test", base_url="http://localhost:99999")
    fire = await _build_fire(
        client=client,
        sm=db_session_factory,
        settings=_make_test_settings(monkeypatch),
        deployment_default=DeploymentDefault(),
        resolver_cache=new_resolver_cache(),
    )
    ran: list[object] = []

    async def fake_run_turn(**kwargs: object) -> object:
        ran.append(kwargs)
        return "done"

    async def fake_resolve(*args: object, **kwargs: object) -> str:
        return "agent_dest"

    agent = ma_agent(
        id="agent_dest",
        name="Acme Display",
        tenant_id=tenant.id,
        metadata={"daimon_name": "acme-config"},
    )
    with (
        unittest.mock.patch("daimon.adapters.scheduler.main.run_turn", side_effect=fake_run_turn),
        unittest.mock.patch(
            "daimon.adapters.scheduler.main.resolve_agent", side_effect=fake_resolve
        ),
        unittest.mock.patch(
            "daimon.adapters.scheduler.main.resolve_environment", side_effect=fake_resolve
        ),
        unittest.mock.patch.object(
            client.beta.agents, "retrieve", new=unittest.mock.AsyncMock(return_value=agent)
        ),
    ):
        await fire(row)
    async with db_session_factory() as s:
        after = await get_routine(s, row.id, tenant_id=tenant.id)
    assert after is not None
    if pinned_out:
        assert after.last_error == "runs_elsewhere" and ran == []
    else:
        assert after.last_error is None and len(ran) == 1
    await client.close()


async def test_run_loops_without_a_usage_sweep_still_runs_privacy_deletes() -> None:
    """With the usage sweep switched off, ticks and privacy deletion retries still run."""
    stop = asyncio.Event()
    ticks = 0
    privacy_passes = 0

    async def tick() -> None:
        nonlocal ticks
        ticks += 1
        await asyncio.sleep(0)
        if ticks == 3:
            stop.set()

    async def privacy_sweep() -> None:
        nonlocal privacy_passes
        privacy_passes += 1

    async with asyncio.timeout(5):
        await _run_loops(
            tick=tick,
            housekeeping=unittest.mock.AsyncMock(),
            github_sessions=unittest.mock.AsyncMock(),
            usage_sweep=None,
            compute_sweep=unittest.mock.AsyncMock(),
            compute_task_poll=unittest.mock.AsyncMock(),
            privacy_sweep=privacy_sweep,
            interval_s=0.01,
            stop_event=stop,
        )

    assert ticks == 3, f"ticks run without a usage sweep, got {ticks}"
    assert privacy_passes >= 1, "a pending erasure must not wait on the usage sweep switch"


@pytest.mark.parametrize(("enabled", "expected"), [(False, 0), (True, 1)])
async def test_once_usage_pass_honours_the_switch(enabled: bool, expected: int) -> None:
    """`--once` runs the usage pass only when the sweep is switched on."""
    calls = 0

    async def sweep() -> None:
        nonlocal calls
        calls += 1

    await _usage_sweep_once(enabled=enabled, sweep=sweep)

    assert calls == expected, f"usage pass ran {calls} times with enabled={enabled}"


async def test_once_reattach_pass_waits_for_the_turns_it_resumes() -> None:
    """`--once` exits only after the agent chat turns it went on with end."""
    calls: list[str] = []

    class Chats:
        async def reattach_stale(self) -> int:
            calls.append("reattach")
            return 1

        async def wait(self) -> None:
            calls.append("wait")

    await _reattach_agent_chats(cast(Any, Chats()), wait=True)
    assert calls == ["reattach", "wait"]


@pytest.mark.usefixtures("db_clean")
@pytest.mark.parametrize("erasure_complete", [True, False])
async def test_once_runs_every_sweep_before_it_waits_for_resumed_chat_turns(
    db_committing_engine: AsyncEngine, monkeypatch: pytest.MonkeyPatch, erasure_complete: bool
) -> None:
    """The providers start before the resumed turns, and billing sweeps do not wait for them."""
    from daimon.adapters.scheduler import main as scheduler
    from daimon.core.turn.deps import TurnDeps

    settings = _make_test_settings(monkeypatch)
    settings.observability.health_interval_s = 0
    monkeypatch.setattr(scheduler, "load_settings", lambda: settings)
    monkeypatch.setattr(scheduler, "configure_logging", lambda _level, *, process: None)
    monkeypatch.setenv("DAIMON_SCHEDULER__ADVISORY_LOCK_KEY", str(uuid.uuid4().int >> 65))
    monkeypatch.setenv("DAIMON_SCHEDULER__HEALTH_PORT", "0")
    monkeypatch.setattr(asyncio.get_running_loop(), "add_signal_handler", lambda *_args: None)
    calls: list[str] = []

    def providers(_self: object) -> None:
        calls.append("providers")

    async def reattach(_chats: object, *, wait: bool = False) -> None:
        calls.append("reattach+wait" if wait else "reattach")

    async def pending_usage(*_args: object, **_kwargs: object) -> None:
        calls.append("pending_usage")

    async def headless_usage(*_args: object, **_kwargs: object) -> None:
        calls.append("headless_usage")

    async def workflow(*_args: object) -> None:
        calls.append("workflows")

    async def receiver(*_args: object, **_kwargs: object) -> bool:
        calls.append("receiver")
        return erasure_complete

    monkeypatch.setattr(TurnDeps, "start_context_providers", providers)
    monkeypatch.setattr(scheduler, "_reattach_agent_chats", reattach)
    monkeypatch.setattr(scheduler, "_drain_pending_usage", pending_usage)
    monkeypatch.setattr(scheduler, "_sweep_headless_usage", headless_usage)
    monkeypatch.setattr(scheduler, "_workflows_once", workflow)
    monkeypatch.setattr(scheduler, "sweep_erasure", receiver)

    async def client_for(_settings: Settings) -> AsyncAnthropic:
        return AsyncAnthropic(
            api_key="test-key",
            max_retries=0,
            http_client=httpx.AsyncClient(
                transport=httpx.MockTransport(
                    lambda _request: httpx.Response(200, json={"data": [], "has_more": False})
                )
            ),
        )

    async with asyncio.timeout(_SCHEDULER_STARTUP_GUARD_S):
        exit_code = await scheduler.run(
            ["--once"], _anthropic_factory=client_for, _engine_override=db_committing_engine
        )

    assert calls[0] == "providers", "the providers start before any resumed turn"
    assert calls[-3:] == ["workflows", "receiver", "reattach+wait"]
    assert {"pending_usage", "headless_usage"} <= set(calls[:-3])
    assert exit_code == (0 if erasure_complete else 1)


async def test_only_a_routine_answering_its_owner_alone_reads_their_personal_memory(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A routine with no destination and no channel mounts its owner's personal
    memory; the same routine with a destination, or only a channel, does not."""
    now = datetime(2026, 5, 30, 12, 0, 0, tzinfo=UTC)
    tenant = await make_tenant(db_session)
    await make_ledger_entry(db_session, tenant=tenant, delta_usd=Decimal("10"))
    row = await create_routine(
        db_session,
        created_by_user_id="123",
        agent_id="agent_z",
        agent_name="daimon",
        cron_expr="* * * * *",
        timezone_="UTC",
        trigger_message="trigger",
        destination_kind=None,
        next_fire_at=now - timedelta(minutes=1),
        tenant_id=tenant.id,
    )
    await db_session.commit()
    fake_client = AsyncAnthropic(api_key="sk-test", base_url="http://localhost:99999")
    calls: list[dict[str, object]] = []

    async def capturing_run_turn(**kwargs: object) -> str:
        calls.append(kwargs)
        return "tail"

    async def fake_resolve(*args: object, **kwargs: object) -> str:
        return "agent_z"

    fire = await _build_fire(
        client=fake_client,
        sm=db_session_factory,
        settings=_make_test_settings(monkeypatch),
        deployment_default=DeploymentDefault(),
        resolver_cache=new_resolver_cache(),
        membership_resolver=None,
    )
    posting = row.model_copy(
        update={"destination_kind": "channel", "destination_id": "chan-9", "channel_id": "chan-9"}
    )
    # Made in a channel with no automatic delivery: the channel can still read it.
    channel_only = row.model_copy(update={"channel_id": "chan-9"})
    with (
        unittest.mock.patch(
            "daimon.adapters.scheduler.main.run_turn", side_effect=capturing_run_turn
        ),
        unittest.mock.patch("daimon.adapters.scheduler.main.resolve_agent", fake_resolve),
        unittest.mock.patch("daimon.adapters.scheduler.main.resolve_environment", fake_resolve),
    ):
        await fire(row)
        await fire(posting)
        await fire(channel_only)
    await fake_client.close()

    assert [call["personal_memory"] for call in calls] == [True, False, False]
    async with db_session_factory() as session:
        owner = await get_or_create_platform_principal(
            session, tenant_id=tenant.id, platform=tenant.platform, external_id="123"
        )
    assert all(call["account_id"] == owner.account_id for call in calls), (
        "personal memory and credentials are the routine owner's own"
    )


async def test_routine_fires_into_a_shared_channel_run_held_and_never_unheld(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A destination recorded as shared is read by people from another
    organisation, so its fire runs held to that channel (its own memory, the held
    credential). A destination elsewhere runs as before, and a thread whose parent
    is unknown is refused (before any hold) rather than run unheld."""
    from daimon.core.stores.shared_channels import mark_channel_shared
    from daimon.core.turn_hold import TurnHold

    now = datetime(2026, 5, 30, 12, 0, 0, tzinfo=UTC)
    tenant = await make_tenant(db_session)
    await make_ledger_entry(db_session, tenant=tenant, delta_usd=Decimal("10"))
    row = await create_routine(
        db_session,
        created_by_user_id="u-owner",
        agent_id="agent_z",
        agent_name="daimon",
        cron_expr="* * * * *",
        timezone_="UTC",
        trigger_message="trigger",
        next_fire_at=now - timedelta(minutes=1),
        tenant_id=tenant.id,
    )
    await mark_channel_shared(
        db_session,
        tenant_id=tenant.id,
        platform=tenant.platform,
        channel_id="chan-shared",
        source="platform",
    )
    await db_session.commit()
    fake_client = AsyncAnthropic(api_key="sk-test", base_url="http://localhost:99999")
    calls: list[dict[str, object]] = []

    async def capturing_run_turn(**kwargs: object) -> str:
        calls.append(kwargs)
        return "tail"

    async def fake_resolve(*args: object, **kwargs: object) -> str:
        return "agent_z"

    fire = await _build_fire(
        client=fake_client,
        sm=db_session_factory,
        settings=_make_test_settings(monkeypatch),
        deployment_default=DeploymentDefault(),
        resolver_cache=new_resolver_cache(),
    )

    def to_channel(channel: str) -> RoutineRow:
        return row.model_copy(
            update={"destination_kind": "channel", "destination_id": channel, "channel_id": channel}
        )

    with (
        unittest.mock.patch(
            "daimon.adapters.scheduler.main.run_turn", side_effect=capturing_run_turn
        ),
        unittest.mock.patch("daimon.adapters.scheduler.main.resolve_agent", fake_resolve),
        unittest.mock.patch("daimon.adapters.scheduler.main.resolve_environment", fake_resolve),
    ):
        await fire(to_channel("chan-shared"))
        await fire(to_channel("chan-private"))
        await fire(row)
        async with db_session_factory.begin() as session:
            await update_routine(
                session,
                row.id,
                tenant_id=tenant.id,
                destination_kind="thread",
                destination_id="thread-1",
                channel_id=None,
                edited_by="u-owner",
            )
            unplaced_thread = await get_routine(session, row.id, tenant_id=tenant.id)
        assert unplaced_thread is not None
        await fire(unplaced_thread)
    await fake_client.close()

    assert [call.get("hold") for call in calls] == [
        TurnHold(tenant.platform, "chan-shared", client=False),
        None,
        None,
    ], "the unplaceable thread never reached run_turn"
    assert calls[0]["personal_memory"] is False
    async with db_session_factory() as session:
        refused = await get_routine(session, row.id, tenant_id=tenant.id)
    assert refused is not None and refused.last_error == "routine_destination_parent_unknown"


async def test_mcp_token_sweep_prunes_only_past_the_retention_grace(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    from daimon.adapters.scheduler.main import _sweep_mcp_tokens
    from daimon.core.mcp_auth import mint_chat_mcp_token
    from daimon.core.stores.mcp_tokens import create_mcp_token_row, get_mcp_token

    account = await make_account(db_session)
    old = datetime.now(UTC) - timedelta(days=2)
    _, expired_jti, _ = await mint_chat_mcp_token(
        db_session,
        account_id=account.id,
        agent_id=uuid.uuid4(),
        secret=b"a" * 32,
        now=old,
    )
    _, recent_jti, _ = await mint_chat_mcp_token(
        db_session,
        account_id=account.id,
        agent_id=uuid.uuid4(),
        secret=b"a" * 32,
        now=datetime.now(UTC) - timedelta(hours=2),
    )
    _, scoped_jti, _ = await mint_chat_mcp_token(
        db_session,
        account_id=account.id,
        agent_id=uuid.uuid4(),
        secret=b"a" * 32,
        now=old,
        chat_session_id=str(uuid.uuid4()),
        receiver_name="reports",
    )
    receiver_old, receiver_recent, receiver_live, user_label = (uuid.uuid4() for _ in range(4))
    now = datetime.now(UTC)
    for jti, expiry, label in (
        (receiver_old, old, f"vault-door:{receiver_old}"),
        (receiver_recent, now - timedelta(minutes=15), f"vault-door:{receiver_recent}"),
        (receiver_live, now + timedelta(minutes=15), f"vault-door:{receiver_live}"),
        (user_label, old, "vault-door:example"),
    ):
        await create_mcp_token_row(
            db_session,
            jti=jti,
            account_id=account.id,
            tenant_id=account.tenant_id,
            agent_id=str(uuid.uuid4()),
            label=label,
            expires_at=expiry,
            created_at=expiry - timedelta(hours=1),
        )
    await db_session.commit()
    await _sweep_mcp_tokens(db_session_factory)
    async with db_session_factory() as session:
        assert await get_mcp_token(session, jti=expired_jti) is None
        assert await get_mcp_token(session, jti=recent_jti) is not None
        assert await get_mcp_token(session, jti=receiver_old) is None
        assert await get_mcp_token(session, jti=scoped_jti) is None
        for surviving in (receiver_recent, receiver_live, user_label):
            assert await get_mcp_token(session, jti=surviving) is not None


@pytest.mark.parametrize("allowed", [True, False])
async def test_role_gated_fire_fetches_fresh_creator_facts(
    db_session, db_session_factory, monkeypatch, allowed
):  # type: ignore[no-untyped-def]
    from daimon.core.access_policy import TenantAccessPolicy
    from daimon.core.membership import CachedMembershipResolver, Membership

    calls = []

    async def fetch(tenant_id, guild_id, user_id):  # type: ignore[no-untyped-def]
        calls.append(user_id)
        return Membership(is_member=True, role_ids=("123",) if allowed else ())

    resolver = CachedMembershipResolver(fetch)
    after, seen = await _fire_with_fake_turn(
        db_session,
        db_session_factory,
        monkeypatch,
        destination=None,
        agent_posts_to=None,
        policy=TenantAccessPolicy(invoker_role_ids=("123",)),
        membership_resolver=resolver,
    )
    assert calls == ["U_DEST"]
    if allowed:
        assert seen and after.last_result_tail == "Weekly summary: all green."
    else:
        assert not seen and after.last_error == "invoker_not_allowed"


@pytest.mark.parametrize(
    "mode",
    ["tenant_disabled", "outbound_disabled", "revoked", "unknown", "sealed", "thread_sealed"],
)
async def test_dm_fire_refuses_disabled_or_unverified_private_access(
    db_session, db_session_factory, monkeypatch, mode
):
    from daimon.core.access_policy import ChannelRule, TenantAccessPolicy
    from daimon.core.config import DirectMessagePolicy
    from daimon.core.membership import CachedMembershipResolver, Membership
    from daimon.core.stores.direct_messages import set_dm_enabled
    from daimon.testing.access_policy import seed_access_policy

    tenant = await make_tenant(db_session, platform="discord", workspace_id="424242")
    row = await create_routine(
        db_session,
        tenant_id=tenant.id,
        created_by_user_id="123",
        agent_id="ag",
        agent_name="daimon",
        cron_expr="0 9 * * *",
        timezone_="UTC",
        trigger_message="summary",
        destination_kind="dm",
        channel_id="456",
        source_thread_id="789",
    )
    await set_dm_enabled(db_session, tenant_id=tenant.id, enabled=mode != "tenant_disabled")
    if mode in ("sealed", "thread_sealed"):
        await seed_access_policy(
            db_session,
            tenant_id=tenant.id,
            policy=TenantAccessPolicy(
                channel_rules={
                    "789" if mode == "thread_sealed" else "456": ChannelRule(readers="inside")
                }
            ),
        )
    await db_session.commit()
    settings = _make_test_settings(monkeypatch).model_copy(
        update={
            "direct_message_policies": {
                tenant.id: DirectMessagePolicy(
                    mode="disabled" if mode == "outbound_disabled" else "members"
                )
            }
        }
    )

    async def member(*args):
        return Membership(is_member=None if mode == "unknown" else mode != "revoked")

    client = AsyncAnthropic(api_key="sk-test", base_url="http://localhost:99999")
    fire = await _build_fire(
        client=client,
        sm=db_session_factory,
        settings=settings,
        deployment_default=DeploymentDefault(),
        resolver_cache=new_resolver_cache(),
        membership_resolver=CachedMembershipResolver(member),
    )
    with unittest.mock.patch("daimon.adapters.scheduler.main.run_turn") as turn:
        await fire(row)
        turn.assert_not_called()
    async with db_session_factory() as session:
        after = await get_routine(session, row.id, tenant_id=tenant.id)
    assert after is not None and after.last_error and after.delivery_status is None
    await client.close()


async def test_dm_fire_holds_the_owner_to_the_agents_grant_by_their_server_roles(
    db_session, db_session_factory, monkeypatch
):
    """A grant listing a role is checked against the owner's current roles."""
    from daimon.core.membership import CachedMembershipResolver, Membership
    from daimon.core.stores.direct_messages import set_dm_enabled

    tenant = await make_tenant(db_session, platform="discord", workspace_id="424242")
    row = await create_routine(
        db_session, tenant_id=tenant.id, created_by_user_id="123", agent_id="ag",
        agent_name="daimon", cron_expr="0 9 * * *", timezone_="UTC",
        trigger_message="summary", destination_kind="dm",
    )  # fmt: skip
    await set_dm_enabled(db_session, tenant_id=tenant.id, enabled=True)
    await db_session.commit()

    async def member(_tenant, guild_id, _user):
        assert guild_id == "424242"
        return Membership(is_member=True, role_ids=("R1", "R9"))

    seen = []

    async def admits(*_a, agent_name, user_id, groups, **_k):
        seen.append((agent_name, user_id, await groups(user_id, frozenset({"R1", "R2"}))))
        return False

    monkeypatch.setattr("daimon.adapters.scheduler.main.sender_admits", admits)
    client = AsyncAnthropic(api_key="sk-test", base_url="http://localhost:99999")
    fire = await _build_fire(
        client=client,
        sm=db_session_factory,
        settings=_make_test_settings(monkeypatch),
        deployment_default=DeploymentDefault(),
        resolver_cache=new_resolver_cache(),
        membership_resolver=CachedMembershipResolver(member),
    )
    with unittest.mock.patch("daimon.adapters.scheduler.main.run_turn") as turn:
        await fire(row)
        turn.assert_not_called()
    assert seen == [("daimon", "123", frozenset({"R1"}))], "only the grant's roles are asked"
    async with db_session_factory() as session:
        after = await get_routine(session, row.id, tenant_id=tenant.id)
    assert after is not None and after.last_error
    await client.close()


@pytest.mark.parametrize("platform", ["discord", "slack", "teams"])
@pytest.mark.parametrize("kind", ["channel", "thread"])
async def test_legacy_public_routines_still_fire_with_unknown_creation_source(
    db_session, db_session_factory, monkeypatch, platform, kind
):
    tenant = await make_tenant(db_session, platform=platform)
    await make_ledger_entry(db_session, tenant=tenant, delta_usd=Decimal("10"))
    target = "789"
    if kind == "thread" and platform == "slack":
        target = "456:1710000000.000001"
    elif kind == "thread" and platform == "teams":
        target = "19:channel@thread.tacv2;messageid=789"
    row = await create_routine(
        db_session,
        tenant_id=tenant.id,
        created_by_user_id="123",
        agent_id="agent_z",
        agent_name="daimon",
        cron_expr="0 9 * * *",
        timezone_="UTC",
        trigger_message="summary",
        destination_kind=kind,
        destination_id=target,
        channel_id="456",
        source_provenance_known=False,
    )
    await db_session.commit()
    client = AsyncAnthropic(api_key="offline", base_url="http://localhost:99999")
    fire = await _build_fire(
        client=client,
        sm=db_session_factory,
        settings=_make_test_settings(monkeypatch),
        deployment_default=DeploymentDefault(),
        resolver_cache=new_resolver_cache(),
    )

    async def resolve(*args, **kwargs):
        return "agent_z"

    with (
        unittest.mock.patch("daimon.adapters.scheduler.main.resolve_agent", resolve),
        unittest.mock.patch("daimon.adapters.scheduler.main.resolve_environment", resolve),
        unittest.mock.patch("daimon.adapters.scheduler.main.run_turn", return_value="tail") as turn,
    ):
        await fire(row)
        turn.assert_called_once()
    async with db_session_factory() as session:
        saved = await get_routine(session, row.id, tenant_id=tenant.id)
    assert saved is not None and saved.delivery_status == "pending"
    assert not saved.source_provenance_known
    await client.close()


@pytest.mark.parametrize("sandbox", ["default", "opted_in", "agent_changed", "environment_changed"])
@pytest.mark.parametrize("agent_posted", [False, True])
async def test_fire_has_no_sandbox_file_outputs_from_real_headless_turn(
    db_session, db_session_factory, monkeypatch, agent_posted, sandbox
):
    """Sandbox tools are disabled before a routine runs, so it produces no files.

    Only a routine an admin opted in keeps them on the wire at send time, and
    only while the run's agent version and environment are the ones the
    admin approved. After an edit to either, the run goes ahead without them
    and the opt-in is cleared.
    """
    from dataclasses import replace
    from datetime import timedelta

    from daimon.core.features.service import FeatureActor
    from daimon.core.routine_files import decode_payload
    from daimon.core.routine_sandbox import change_sandbox, own_opt_in, routine_place
    from daimon.core.stores.channel_changes import WORKSPACE_ID, list_changes
    from daimon.core.stores.domain import SandboxPin
    from daimon.testing.ma import MARouter
    from daimon.testing.ma_models import ma_agent, ma_environment
    from mux.testing.drivers.anthropic.ma import build_fake_anthropic, list_response, sse_response
    from mux.testing.drivers.anthropic.ma_models import ma_session

    environment = ma_environment(id="env")
    approved = SandboxPin(
        agent_id="ag",
        agent_version=ma_session(agent_id="ag").agent.version,
        environment_id="env",
        environment_updated_at=datetime.fromisoformat(environment.updated_at),
    )
    pin = {
        "agent_changed": replace(approved, agent_version=approved.agent_version - 1),
        "environment_changed": replace(
            approved, environment_updated_at=approved.environment_updated_at - timedelta(hours=1)
        ),
    }.get(sandbox, approved)
    builtins_on = sandbox == "opted_in"

    tenant = await make_tenant(db_session, platform="slack")
    await make_ledger_entry(db_session, tenant=tenant, delta_usd=Decimal("10"))
    row = await create_routine(
        db_session,
        tenant_id=tenant.id,
        created_by_user_id="U1",
        agent_id="ag",
        agent_name="daimon",
        cron_expr="0 9 * * 1",
        timezone_="UTC",
        trigger_message="go",
        destination_kind="channel",
        destination_id="C123",
    )
    await db_session.commit()
    if sandbox != "default":

        async def _admin(_action: object) -> bool:
            return True

        actor = FeatureActor(tenant.id, None, "cli", None, _admin)
        settings = _make_test_settings(monkeypatch)
        place = routine_place(row, "slack")
        await change_sandbox(db_session_factory, settings, actor, place, value="on", pin=pin)
    router = MARouter()
    snapshot = ma_session(id="ses_output", agent_id="ag", environment_id="env").model_dump(
        mode="json"
    )
    snapshot["agent"]["tools"] = [
        {
            "type": "agent_toolset_20260401",
            "default_config": {"enabled": True, "permission_policy": {"type": "always_allow"}},
            "configs": [
                {"name": "bash", "enabled": True, "permission_policy": {"type": "always_allow"}}
            ],
        }
    ]

    def update_session(request, match):
        snapshot["agent"].update(json.loads(request.content)["agent"])
        return httpx.Response(200, json=snapshot)

    def send_event(request, match):
        [builtins] = snapshot["agent"]["tools"]
        assert builtins["default_config"]["enabled"] is builtins_on
        assert all(config["enabled"] is builtins_on for config in builtins["configs"])
        return httpx.Response(200, json={"data": None})

    router.add("POST", r"/v1/sessions/[^/]+$", update_session)
    router.add(
        "GET",
        r"/v1/agents/([^/]+)",
        lambda r, m: httpx.Response(200, json=ma_agent(id="ag").model_dump(mode="json")),
    )
    router.add(
        "GET",
        r"/v1/environments/([^/]+)",
        lambda r, m: httpx.Response(200, json=environment.model_dump(mode="json")),
    )
    router.add(
        "POST",
        r"/v1/sessions",
        lambda r, m: httpx.Response(
            200,
            json=snapshot,
        ),
    )
    router.add(
        "GET",
        r"/v1/sessions/[^/]+$",
        lambda r, m: httpx.Response(
            200,
            json=snapshot,
        ),
    )
    router.add("POST", r"/v1/sessions/[^/]+/events", send_event)
    now = datetime.now(UTC)
    router.add(
        "GET",
        r"/v1/sessions/[^/]+/events/stream",
        lambda r, m: sse_response(
            [
                *(
                    [
                        {
                            "id": "evt_tool",
                            "type": "agent.mcp_tool_use",
                            "name": "send_message",
                            "mcp_server_name": "daimon-mcp",
                            "input": {"channel_id": "C123", "content": "Report"},
                            "processed_at": now.isoformat(),
                        },
                        {
                            "id": "evt_result",
                            "type": "agent.mcp_tool_result",
                            "mcp_tool_use_id": "evt_tool",
                            "content": [{"type": "text", "text": "posted"}],
                            "is_error": False,
                            "processed_at": now.isoformat(),
                        },
                    ]
                    if agent_posted
                    else []
                ),
                {
                    "id": "evt_msg",
                    "type": "agent.message",
                    "processed_at": now.isoformat(),
                    "content": [{"type": "text", "text": "Here is the report."}],
                },
                {
                    "id": "evt_end",
                    "type": "session.status_idle",
                    "processed_at": now.isoformat(),
                    "stop_reason": {"type": "end_turn"},
                },
            ]
        ),
    )
    router.add(
        "GET",
        r"/v1/files",
        lambda r, m: list_response([]),
    )
    router.add(
        "GET", r"/v1/vaults", lambda r, m: httpx.Response(200, json={"data": [], "has_more": False})
    )
    router.add(
        "POST",
        r"/v1/vaults",
        lambda r, m: httpx.Response(
            200,
            json={
                "id": "vlt_session",
                "type": "vault",
                "display_name": "test",
                "metadata": None,
                "archived_at": None,
                "created_at": now.isoformat(),
            },
        ),
    )
    router.add(
        "POST",
        r"/v1/vaults/[^/]+/archive",
        lambda r, m: httpx.Response(200, json={"id": "vlt_session", "type": "vault"}),
    )
    router.add(
        "GET",
        r"/v1/vaults/[^/]+/credentials",
        lambda r, m: httpx.Response(200, json={"data": [], "has_more": False}),
    )
    monkeypatch.setattr(
        "daimon.adapters.scheduler.main.resolve_agent", unittest.mock.AsyncMock(return_value="ag")
    )
    monkeypatch.setattr(
        "daimon.adapters.scheduler.main.resolve_environment",
        unittest.mock.AsyncMock(return_value="env"),
    )
    settings = _make_test_settings(monkeypatch)
    settings = settings.model_copy(
        update={"mcp": settings.mcp.model_copy(update={"public_url": None})}
    )
    fire = await _build_fire(
        client=build_fake_anthropic(router.dispatch),
        sm=db_session_factory,
        settings=settings,
        deployment_default=DeploymentDefault(),
        resolver_cache=new_resolver_cache(),
    )
    await fire(row)
    async with db_session_factory() as session:
        after = await get_routine(session, row.id, tenant_id=tenant.id)
    assert after is not None
    assert after.last_error is None
    assert after.delivery_status == ("skipped" if agent_posted else "pending")
    assert after.delivery_note == ("agent_posted" if agent_posted else None)
    payload = decode_payload(after.delivery_payload)
    assert payload.text == ("" if agent_posted else "Here is the report.")
    assert payload.files == []
    assert after.last_result_tail == "Here is the report."
    # A drifted opt-in is cleared, by the fire, without touching the run's result.
    kept = ("on", pin) if sandbox == "opted_in" else (None, None)
    place = routine_place(after, "slack")
    assert await own_opt_in(db_session_factory, place) == kept, "drift clears"
    if sandbox in ("agent_changed", "environment_changed"):
        async with db_session_factory() as session:
            [last, *_] = await list_changes(session, tenant_id=tenant.id, channel_id=WORKSPACE_ID)
        assert (last.after, last.surface) == (None, "system"), "Daimon's own clear"


@pytest.mark.parametrize("at_destination", [False, True], ids=["origin", "destination"])
async def test_selfhosted_routine_runs_as_a_provider_turn_without_anthropic(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
    at_destination: bool,
) -> None:
    """The destination's backend decides, as for OpenAI or Gemini (`admit_place`)."""
    from typing import cast

    from daimon.core.anthropic_guard import without_anthropic
    from daimon.core.channel_backend import channel_ref, set_channel_backend
    from mux.contracts.config import BackendConfig

    class NoAnthropic:
        def __getattribute__(self, name: str) -> object:
            raise AssertionError(f"selfhosted routine accessed Anthropic.{name}")

    tenant = await make_tenant(db_session)
    await set_channel_backend(
        db_session,
        channel_ref(tenant.id, tenant.platform, "dest" if at_destination else "origin"),
        BackendConfig(backend="selfhosted", profile="selfhosted.loop", model="gpt-6-luna"),
    )
    row = await create_routine(
        db_session,
        tenant_id=tenant.id,
        created_by_user_id="owner",
        agent_id="sh_agent_test",
        agent_name="test",
        cron_expr="* * * * *",
        timezone_="UTC",
        trigger_message="private scheduled content",
        # The saved channel is the destination's own, where admission reads the backend.
        channel_id="dest" if at_destination else "origin",
        destination_kind="channel",
        destination_id="dest",
    )
    await db_session.commit()
    ran = await _fake_provider_routine(monkeypatch, db_session, tenant.id, "sh_agent_test")
    fire = await _build_fire(
        client=cast(AsyncAnthropic, NoAnthropic()),
        sm=db_session_factory,
        settings=_make_test_settings(monkeypatch),
        deployment_default=DeploymentDefault(),
        resolver_cache=new_resolver_cache(),
        dm_turn_deps=cast("Any", SimpleNamespace()),
    )
    with without_anthropic():
        await fire(row)
    after = await get_routine(db_session, row.id, tenant_id=tenant.id)
    assert after is not None
    assert after.last_error is None and ran == ["test"], "the fire runs on the harness"


async def _fake_provider_routine(
    monkeypatch: pytest.MonkeyPatch, db_session: AsyncSession, tenant_id: uuid.UUID, agent_id: str
) -> list[str]:
    """A funded tenant whose provider routine admission and turn are faked; returns the
    routines it admitted."""
    from daimon.core.provider_routine import ProviderRoutineRun
    from daimon.core.turn.state import TurnState

    await tenant_ledger.insert_entry(
        db_session,
        tenant_id=tenant_id,
        delta_usd=Decimal("10.00"),
        reason="trial_credit",
        idempotency_key=f"trial:{tenant_id}",
    )
    await db_session.commit()
    admitted: list[str] = []

    async def fake_admit(deps: object, routine: RoutineRow, **kwargs: object) -> object:
        admitted.append(routine.agent_name)
        return SimpleNamespace(agent=SimpleNamespace(id=agent_id, name="test", metadata={}))

    async def fake_run(deps: object, admission: object, **kwargs: object) -> ProviderRoutineRun:
        return ProviderRoutineRun("Weekly summary: all green.", TurnState(content=[]))

    monkeypatch.setattr("daimon.adapters.scheduler.main.admit_provider_routine", fake_admit)
    monkeypatch.setattr("daimon.adapters.scheduler.main.run_provider_routine", fake_run)
    return admitted


_NATIVE = {
    "gemini": ("gemini.inline_reuse", "gemini-3.8-flash"),
    "selfhosted": ("selfhosted.loop", "gpt-6-luna"),
}


@pytest.mark.parametrize("quiet", [False, True])
@pytest.mark.parametrize("pinned", ["channel", "agent"])
@pytest.mark.parametrize("backend", ["gemini", "selfhosted"])
async def test_routine_on_a_gemini_channel_or_agent_runs_on_gemini_not_claude(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
    backend: Literal["gemini", "selfhosted"],
    pinned: str,
    quiet: bool,
) -> None:
    """A routine whose channel or agent is on Gemini or a self-hosted harness runs as an
    unattended provider turn, with no Anthropic access, and its reply is delivered (or kept
    quiet) as on Claude."""
    from typing import cast

    from daimon.core.anthropic_guard import without_anthropic
    from daimon.core.channel_backend import channel_ref, record_born_backend, set_channel_backend
    from daimon.core.provider_routine import ProviderRoutineRun
    from daimon.core.turn.state import TurnState
    from mux.contracts.config import BackendConfig

    class NoAnthropic:
        def __getattribute__(self, name: str) -> object:
            raise AssertionError(f"native routine accessed Anthropic.{name}")

    tenant = await make_tenant(db_session)
    await tenant_ledger.insert_entry(
        db_session,
        tenant_id=tenant.id,
        delta_usd=Decimal("10.00"),
        reason="trial_credit",
        idempotency_key=f"trial:{tenant.id}",
    )
    profile, model = _NATIVE[backend]
    if pinned == "channel":
        await set_channel_backend(
            db_session,
            channel_ref(tenant.id, tenant.platform, "4200"),
            BackendConfig(backend=backend, profile=profile, model=model),
        )
    else:
        await record_born_backend(
            db_session,
            tenant_id=tenant.id,
            record_id="agt_native",
            agent_name="test",
            provider=backend,
            model=model,
        )
    row = await create_routine(
        db_session,
        tenant_id=tenant.id,
        created_by_user_id="owner",
        agent_id="agt_native",
        agent_name="test",
        cron_expr="* * * * *",
        timezone_="UTC",
        trigger_message="scheduled content",
        channel_id="4200",
        destination_kind="channel",
        destination_id="4200",
    )
    await db_session.commit()
    seen: dict[str, object] = {}

    async def fake_admit(deps: object, routine: RoutineRow, **kwargs: object) -> object:
        seen["admitted"] = routine.agent_name
        return SimpleNamespace(agent=SimpleNamespace(id="agt_native", name="test", metadata={}))

    async def fake_run(deps: object, admission: object, **kwargs: object) -> ProviderRoutineRun:
        seen["prompt"] = kwargs["prompt"]
        text = "NO_POST: nothing new" if quiet else "Weekly summary: all green."
        return ProviderRoutineRun(text, TurnState(content=[]))

    monkeypatch.setattr("daimon.adapters.scheduler.main.admit_provider_routine", fake_admit)
    monkeypatch.setattr("daimon.adapters.scheduler.main.run_provider_routine", fake_run)
    fire = await _build_fire(
        client=cast(AsyncAnthropic, NoAnthropic()),
        sm=db_session_factory,
        settings=_make_test_settings(monkeypatch),
        deployment_default=DeploymentDefault(),
        resolver_cache=new_resolver_cache(),
        dm_turn_deps=cast("Any", SimpleNamespace()),
    )
    with without_anthropic():
        await fire(row)
    after = await get_routine(db_session, row.id, tenant_id=tenant.id)
    assert after is not None
    assert after.last_error is None, "a Gemini routine runs instead of being refused"
    assert seen["admitted"] == "test", "the fire is admitted for the routine's own agent"
    prompt = str(seen["prompt"])
    assert "scheduled routine run" in prompt and prompt.endswith("scheduled content"), (
        "the provider turn opens with the same routine controls as a Claude fire"
    )
    if quiet:
        assert after.delivery_payload == "" and after.last_result_tail == "nothing new", (
            "a quiet run posts nothing and keeps its reason"
        )
    else:
        assert after.delivery_status == "pending", "Daimon posts the reply the agent did not"
        assert after.delivery_payload == "Weekly summary: all green."


@pytest.mark.parametrize("platform", ["discord", "slack", "teams"])
@pytest.mark.parametrize("backend_case", ["legacy", "current", "retained"])
async def test_thread_routine_checks_parent_and_retained_backend_before_anthropic(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
    platform: Literal["discord", "slack", "teams"],
    backend_case: str,
) -> None:
    from typing import cast

    from daimon.core.anthropic_guard import without_anthropic
    from daimon.core.channel_backend import channel_ref, set_channel_backend
    from daimon.core.stores import mux_state
    from daimon.testing.factories import make_account, make_platform_principal
    from mux.contracts.config import BackendConfig
    from mux.contracts.ids import ThreadRef
    from mux.contracts.resources import ProviderBinding

    class NoAnthropic:
        def __getattribute__(self, name: str) -> object:
            raise AssertionError(f"thread routine accessed Anthropic.{name}")

    tenant = await make_tenant(db_session, platform=platform)
    parent = "19:room@thread.tacv2" if platform == "teams" else "4200"
    thread_id = f"{parent};messageid=4242" if platform == "teams" else "4242"
    destination = f"{parent}:{thread_id}" if platform == "slack" else thread_id
    channel = channel_ref(tenant.id, platform, parent)
    revision = await set_channel_backend(
        db_session,
        channel,
        BackendConfig(backend="selfhosted", profile="selfhosted.loop", model="gpt-6-luna"),
    )
    if backend_case == "retained":
        account = await make_account(db_session, tenant=tenant)
        await make_platform_principal(
            db_session, tenant=tenant, account=account, platform=platform, external_id="owner"
        )
        await mux_state.put_binding(
            db_session,
            ProviderBinding(
                id="routine-selfhosted",
                thread=ThreadRef(channel=channel, thread_id=thread_id),
                provider=revision.backend,
                profile=revision.profile,
                native_refs={},
                generation=1,
                config_revision=revision.local,
                legacy_account_id=str(account.id),
            ),
            expected_generation=0,
        )
        await set_channel_backend(db_session, channel, BackendConfig())
    row = await create_routine(
        db_session,
        tenant_id=tenant.id,
        created_by_user_id="owner",
        agent_id="agt_saved",
        agent_name="test",
        cron_expr="* * * * *",
        timezone_="UTC",
        trigger_message="private scheduled content",
        # Discord's legacy destination does not carry its parent. Other
        # platforms encode the parent and can still resolve retained bindings.
        channel_id=None if backend_case == "legacy" else parent,
        destination_kind="thread",
        destination_id=destination,
    )
    await db_session.commit()
    ran = await _fake_provider_routine(monkeypatch, db_session, tenant.id, "agt_saved")
    fire = await _build_fire(
        client=cast(AsyncAnthropic, NoAnthropic()),
        sm=db_session_factory,
        settings=_make_test_settings(monkeypatch),
        deployment_default=DeploymentDefault(),
        resolver_cache=new_resolver_cache(),
        dm_turn_deps=cast("Any", SimpleNamespace()),
    )
    with without_anthropic():
        await fire(row)
    after = await get_routine(db_session, row.id, tenant_id=tenant.id)
    assert after is not None
    if platform == "discord" and backend_case == "legacy":
        assert after.last_error == "routine_destination_parent_unknown"
        assert after.last_result_tail is None and ran == []
    else:
        assert after.last_error is None and ran == ["test"], "it runs on the harness"


async def _role_gated_fire(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
    fetch: Callable[..., Awaitable[object]] | None,
    *,
    send_dm: _SentDms | None = None,
    gated_name: str | None = "daimon",
    ran_agent_name: str = "daimon",
    fires: int = 1,
) -> tuple[RoutineRow, dict[str, object]]:
    from daimon.core.access_policy import AgentRule, TenantAccessPolicy
    from daimon.core.membership import CachedMembershipResolver

    return await _fire_with_fake_turn(
        db_session,
        db_session_factory,
        monkeypatch,
        destination=None,
        agent_posts_to=None,
        policy=(
            TenantAccessPolicy(agent_rules={gated_name: AgentRule(invoker_role_ids=("123",))})
            if gated_name is not None
            else TenantAccessPolicy(invoker_role_ids=("123",))
        ),
        membership_resolver=CachedMembershipResolver(fetch) if fetch is not None else None,  # type: ignore[arg-type]
        send_dm=send_dm,
        ran_agent_name=ran_agent_name,
        fires=fires,
    )


async def test_routine_fires_role_gated_agent_for_owner_holding_the_role(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from daimon.core.membership import Membership

    async def fetch(*_args: object) -> Membership:
        return Membership(is_member=True, role_ids=("123",), is_admin=False)

    after, seen = await _role_gated_fire(db_session, db_session_factory, monkeypatch, fetch)
    assert seen["runs_as_user"] == "U_DEST"
    assert after.last_error is None


class _SentDms:
    """Records each owner DM card; `accepts=False` fails the send as Discord would."""

    def __init__(self, *, accepts: bool = True) -> None:
        self.accepts = accepts
        self.sent: list[tuple[str, str]] = []

    async def __call__(self, user_id: str, title: str, todo: str) -> None:
        self.sent.append((user_id, f"{title}\n{todo}"))
        if not self.accepts:
            raise httpx.HTTPStatusError(
                "403", request=httpx.Request("POST", "https://x"), response=httpx.Response(403)
            )


def _lapsed(roles: tuple[str, ...]):  # type: ignore[no-untyped-def]
    from daimon.core.membership import Membership

    async def fetch(*_args: object) -> Membership:
        return Membership(is_member=True, role_ids=roles, is_admin=roles == ("999",))

    return fetch


@pytest.mark.parametrize("roles", [("999",), ()])
async def test_lapsed_role_pauses_the_routine_and_dms_the_owner_once(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
    roles: tuple[str, ...],
) -> None:
    """An admin without the role is no bypass; the owner hears once, in plain words."""
    rest = _SentDms()
    after, seen = await _role_gated_fire(
        db_session, db_session_factory, monkeypatch, _lapsed(roles), send_dm=rest
    )
    assert not seen
    assert after.last_error == "owner_lacks_agent_role"
    assert after.enabled is False
    assert after.next_fire_at is None
    assert after.delivery_status is None, "no failure notice is queued for the destination"
    ((user, text),) = rest.sent
    assert user == "U_DEST"
    assert "paused" in text and "/routines" in text and "123" not in text, "no role ids"


async def test_lapsed_role_still_pauses_when_the_dm_cannot_be_sent(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A refused DM is logged with the routine; the pause stands."""
    from structlog.testing import capture_logs

    rest = _SentDms(accepts=False)
    with capture_logs() as logs:
        after, _ = await _role_gated_fire(
            db_session, db_session_factory, monkeypatch, _lapsed(()), send_dm=rest
        )
    assert after.enabled is False, "the routine is paused even though the DM failed"
    assert len(rest.sent) == 1, "the DM was tried once"
    failed = [e for e in logs if e["event"] == "routine.lapsed_role_dm_failed"]
    assert [e["routine_id"] for e in failed] == [str(after.id)], "the failure names the routine"


async def test_lapsed_role_pauses_without_a_dm_when_dms_are_disabled_or_unavailable(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from daimon.core.access_policy import AgentRule, TenantAccessPolicy
    from daimon.core.membership import CachedMembershipResolver

    rest = _SentDms()

    after, _ = await _fire_with_fake_turn(
        db_session,
        db_session_factory,
        monkeypatch,
        destination=None,
        agent_posts_to=None,
        policy=TenantAccessPolicy(agent_rules={"daimon": AgentRule(invoker_role_ids=("123",))}),
        membership_resolver=CachedMembershipResolver(_lapsed(())),
        send_dm=rest,
        dm_mode="disabled",
    )
    assert after.enabled is False
    assert not rest.sent
    # The workspace's own direct-message switch is off: paused, no DM.
    off, _ = await _fire_with_fake_turn(
        db_session,
        db_session_factory,
        monkeypatch,
        destination=None,
        agent_posts_to=None,
        policy=TenantAccessPolicy(agent_rules={"daimon": AgentRule(invoker_role_ids=("123",))}),
        membership_resolver=CachedMembershipResolver(_lapsed(())),
        send_dm=rest,
        tenant_dms=False,
    )
    assert off.enabled is False
    assert off.last_error == "owner_lacks_agent_role"
    assert not rest.sent
    # No Discord credential at all: still paused.
    bare, _ = await _role_gated_fire(db_session, db_session_factory, monkeypatch, _lapsed(()))
    assert bare.enabled is False


async def test_the_dm_is_sent_only_after_the_pause_commits(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from sqlalchemy import text

    class _Rest(_SentDms):
        committed_when_sent = 0

        async def __call__(self, user_id: str, title: str, todo: str) -> None:
            async with db_session_factory() as other:  # a separate connection sees commits only
                self.committed_when_sent = (
                    await other.scalar(
                        text(
                            "select count(*) from routines"
                            " where last_error = 'owner_lacks_agent_role' and not enabled"
                        )
                    )
                    or 0
                )
            return await super().__call__(user_id, title, todo)

    rest = _Rest()
    await _role_gated_fire(db_session, db_session_factory, monkeypatch, _lapsed(()), send_dm=rest)
    assert rest.committed_when_sent == 1


async def test_a_paused_lapsed_routine_does_not_fire_or_dm_again(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from daimon.core.stores.routines import pause_for_lapsed_role

    rest = _SentDms()
    after, seen = await _role_gated_fire(
        db_session, db_session_factory, monkeypatch, _lapsed(()), send_dm=rest, fires=2
    )
    assert not seen and after.enabled is False
    assert len(rest.sent) == 1, "the second claim of the same fire pauses nothing and tells nobody"
    async with db_session_factory() as session, session.begin():
        assert not await pause_for_lapsed_role(session, after, error="again"), "already paused"
    async with db_session_factory() as session:
        assert (await get_routine(session, after.id, tenant_id=after.tenant_id)) == after, (
            "the repeat call leaves the first pause's record alone"
        )


async def test_a_role_the_resolved_agent_adds_pauses_the_routine_and_dms_the_owner(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The saved name is open; the agent it resolves to carries the gate."""
    rest = _SentDms()
    after, seen = await _role_gated_fire(
        db_session,
        db_session_factory,
        monkeypatch,
        _lapsed(()),
        send_dm=rest,
        gated_name="Reviewer",
        ran_agent_name="Reviewer",
    )
    assert not seen, "the turn never started"
    assert after.enabled is False and after.last_error == "owner_lacks_agent_role"
    ((user, text),) = rest.sent
    assert user == "U_DEST" and "paused" in text, "the owner is told once"


async def test_a_role_the_resolved_agent_adds_lets_a_holder_run(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    after, seen = await _role_gated_fire(
        db_session,
        db_session_factory,
        monkeypatch,
        _lapsed(("123",)),
        gated_name="Reviewer",
        ran_agent_name="Reviewer",
    )
    assert seen and after.enabled is True and after.last_error is None


async def test_routine_refuses_a_non_member_without_pausing(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from daimon.core.membership import Membership

    async def fetch(*_args: object) -> Membership:
        return Membership(is_member=False)

    rest = _SentDms()
    after, seen = await _role_gated_fire(
        db_session, db_session_factory, monkeypatch, fetch, send_dm=rest
    )
    assert not seen
    assert after.last_error == "invoker_not_allowed"
    assert after.enabled is True
    assert not rest.sent


@pytest.mark.parametrize("gated_name", ["daimon", None], ids=["agent-role", "workspace-role"])
async def test_routine_role_gate_retries_when_membership_is_unreadable(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
    gated_name: str | None,
) -> None:
    async def fetch(*_args: object) -> object:
        raise RuntimeError("discord down")

    after, seen = await _role_gated_fire(
        db_session, db_session_factory, monkeypatch, fetch, gated_name=gated_name
    )
    assert not seen
    assert after.last_error == "membership_unavailable"


async def test_routine_refuses_role_gated_agent_without_a_resolver(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    after, seen = await _role_gated_fire(db_session, db_session_factory, monkeypatch, None)
    assert not seen
    assert after.last_error is not None


async def test_a_routine_result_is_queued_with_the_hold_its_fire_ran_under(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Delivery reads the hold the fire ran under: held to the shared channel, or explicitly
    unheld, written with the pending result."""
    from daimon.core.stores.shared_channels import mark_channel_shared

    now = datetime(2026, 5, 30, 12, 0, 0, tzinfo=UTC)
    tenant = await make_tenant(db_session)
    await make_ledger_entry(db_session, tenant=tenant, delta_usd=Decimal("10"))
    row = await create_routine(
        db_session,
        created_by_user_id="u-owner",
        agent_id="agent_z",
        agent_name="daimon",
        cron_expr="* * * * *",
        timezone_="UTC",
        trigger_message="trigger",
        next_fire_at=now - timedelta(minutes=1),
        tenant_id=tenant.id,
    )
    await mark_channel_shared(
        db_session,
        tenant_id=tenant.id,
        platform=tenant.platform,
        channel_id="chan-shared",
        source="platform",
    )
    await db_session.commit()
    fake_client = AsyncAnthropic(api_key="sk-test", base_url="http://localhost:99999")

    async def fake_run_turn(**kwargs: object) -> str:
        return "tail"

    async def fake_resolve(*args: object, **kwargs: object) -> str:
        return "agent_z"

    fire = await _build_fire(
        client=fake_client,
        sm=db_session_factory,
        settings=_make_test_settings(monkeypatch),
        deployment_default=DeploymentDefault(),
        resolver_cache=new_resolver_cache(),
    )
    stored: list[object] = []
    with (
        unittest.mock.patch("daimon.adapters.scheduler.main.run_turn", side_effect=fake_run_turn),
        unittest.mock.patch("daimon.adapters.scheduler.main.resolve_agent", fake_resolve),
        unittest.mock.patch("daimon.adapters.scheduler.main.resolve_environment", fake_resolve),
    ):
        for channel in ("chan-shared", "chan-private"):
            async with db_session_factory.begin() as session:
                await update_routine(
                    session,
                    row.id,
                    tenant_id=tenant.id,
                    destination_kind="channel",
                    destination_id=channel,
                    channel_id=channel,
                    edited_by="u-owner",
                )
                placed = await get_routine(session, row.id, tenant_id=tenant.id)
            assert placed is not None
            await fire(placed)
            async with db_session_factory() as session:
                current = await get_routine(session, row.id, tenant_id=tenant.id)
            assert current is not None and current.delivery_status == "pending"
            stored.append(current.delivery_hold)
    await fake_client.close()

    assert stored == [
        {"held": True, "channel_id": "chan-shared", "client": False, "relay": False},
        {"held": False},
    ]


@pytest.mark.parametrize("wait", [True, False])
async def test_a_routine_aimed_at_a_channel_the_bot_cannot_reach_waits_quietly(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
    wait: bool,
) -> None:
    import daimon.adapters.scheduler.main as scheduler_main

    async def on(*_args: object, **_kwargs: object) -> bool:
        return wait

    async def blocked(*_args: object, **_kwargs: object) -> bool:
        return True

    monkeypatch.setattr(scheduler_main, "bot_access_wait_on", on)
    monkeypatch.setattr(scheduler_main, "bot_access_blocked", blocked)
    rest = _SentDms()
    after, seen = await _fire_with_fake_turn(
        db_session,
        db_session_factory,
        monkeypatch,
        destination=("channel", "555"),
        agent_posts_to=None,
        send_dm=rest,
    )
    assert (not seen) is wait, "with the setting on the turn never starts"
    assert (after.last_error == "bot_access_unavailable") is wait
    assert after.enabled is True and not rest.sent


@pytest.mark.usefixtures("db_clean")
@pytest.mark.parametrize("once", [True, False], ids=["once", "continuous"])
@pytest.mark.parametrize(
    "failure",
    [
        "available",
        "first-busy",
        "candidate-refused",
        "discovery-refused",
        "discovery-refused-twice",
    ],
)
async def test_pending_expires_without_waiter(
    db_committing_engine: AsyncEngine,
    monkeypatch: pytest.MonkeyPatch,
    once: bool,
    failure: str,
) -> None:
    from daimon.adapters.scheduler import main as scheduler
    from daimon.core.session_fence_retry import FenceUnavailable
    from daimon.core.stores import access_policy, write_proofs

    settings = _make_test_settings(monkeypatch)
    settings.observability.health_interval_s = 0
    monkeypatch.setattr(scheduler, "load_settings", lambda: settings)

    def configure_logging(_level: str, *, process: str) -> None:
        pass

    monkeypatch.setattr(scheduler, "configure_logging", configure_logging)
    monkeypatch.setenv("DAIMON_SCHEDULER__ADVISORY_LOCK_KEY", str(uuid.uuid4().int >> 65))
    monkeypatch.setenv("DAIMON_SCHEDULER__HEALTH_PORT", "0")
    now = datetime(2026, 1, 15, 0, 1, tzinfo=UTC)
    engine = db_committing_engine
    sm = async_sessionmaker(engine, expire_on_commit=False)

    reject_checkout = None
    refusals = 0
    discovery_skips = {"discovery-refused": 1, "discovery-refused-twice": 2}.get(failure, 0)
    expected_refusals = 1 if failure == "candidate-refused" else discovery_skips

    def checkout(_connection: object, _record: object, _proxy: object) -> None:
        nonlocal refusals
        if asyncio.current_task() is reject_checkout and refusals < expected_refusals:
            refusals += 1
            raise ConnectionRefusedError("sample database connection refused")

    async def clock(session: AsyncSession) -> datetime:
        nonlocal reject_checkout
        if discovery_skips:
            reject_checkout = asyncio.current_task()
        if failure == "candidate-refused":
            # Discovery already owns a connection when the next checkout is refused.
            await session.connection()
            reject_checkout = asyncio.current_task()
        return now

    monkeypatch.setattr(scheduler, "database_clock", clock)

    async with sm.begin() as session:
        principal = await make_platform_principal(
            session, platform="discord", external_id="requester"
        )
        execution = {
            "origin_id": str(uuid.uuid4()),
            "mapping_id": str(uuid.uuid4()),
            "token_id": str(uuid.uuid4()),
            "recovery_deadline": "2026-01-15T00:05:00Z",
            "attempt_digest": "A" * 43,
        }
        evidence = json.dumps(
            {
                "source": {
                    "guild_id": "workspace",
                    "parent_channel_id": "room",
                    "thread_id": "thread",
                    "message_id": "source",
                    "provider_session_id": "session",
                    "principal_id": str(principal.id),
                },
                "execution": execution,
                "attachment": {
                    "upstream_url": "https://receiver.example/tools",
                    "relay_url": "https://service.example/tools",
                    "registration_digest": "A" * 43,
                },
                "authority": {"destination_key": "indistinguishable", "authority_digest": "A" * 43},
                "declaration": {"kind": "write", "cannot_undo": False},
            }
        )
        await session.execute(
            text("""
            INSERT INTO write_proofs
                (id, tenant_id, account_id, platform_user_id, agent_id, run_id, decision_id, server,
                 tool, arguments, evidence, card, status, created_at, expires_at, answered_at, claimed_at)
            SELECT gen_random_uuid(), :tenant, :account, :requester, gen_random_uuid(), runs.id,
                   sample.decision, 'sample', sample.tool, '{}', CAST(:evidence AS jsonb),
                   jsonb_build_object('posted', sample.posted, 'message_ids', sample.messages),
                   sample.status, timestamp with time zone '2026-01-15 00:00:00+00',
                   CAST(sample.expires AS timestamptz), CAST(sample.answered AS timestamptz),
                   CAST(sample.claimed AS timestamptz)
            FROM (VALUES
                ('expired', 'other', false, ARRAY[]::text[], 'pending',
                 '2026-01-15 00:00:59+00', NULL, NULL),
                ('peer', 'change', true, ARRAY['peer'], 'approved',
                 '2026-01-15 00:01:30+00', '2026-01-15 00:00:02+00', NULL),
                ('abandoned', 'change', true, ARRAY['first'], 'claimed',
                 '2026-01-15 00:01:30+00', '2026-01-15 00:00:01+00', '2026-01-15 00:00:30+00'),
                ('live', 'live', true, ARRAY['latest'], 'claimed',
                 '2026-01-15 00:01:30+00', '2026-01-15 00:00:01+00', '2026-01-15 00:00:31+00')
            ) AS sample(decision, tool, posted, messages, status, expires, answered, claimed)
            CROSS JOIN (SELECT gen_random_uuid() AS id) AS runs
        """),
            {
                "tenant": principal.tenant_id,
                "account": principal.account_id,
                "requester": principal.external_id,
                "evidence": evidence,
            },
        )

    async with sm.begin() as session:
        first = await make_platform_principal(session, platform="discord", external_id="first")
        await session.execute(
            text("""
            INSERT INTO write_proofs
                (id, tenant_id, account_id, platform_user_id, agent_id, run_id, decision_id, server,
                 tool, arguments, evidence, card, status, created_at, expires_at)
            SELECT '00000000-0000-0000-0000-000000000001', :tenant, :account, :requester,
                   agent_id, gen_random_uuid(), 'first-busy', server, tool, arguments,
                   jsonb_set(evidence, '{source,principal_id}', to_jsonb(CAST(:principal AS text))),
                   card, status, created_at, expires_at
            FROM write_proofs WHERE tenant_id = :other AND decision_id = 'expired'
            """),
            {
                "tenant": first.tenant_id,
                "account": first.account_id,
                "requester": first.external_id,
                "principal": str(first.id),
                "other": principal.tenant_id,
            },
        )

    transport_calls: list[httpx.Request] = []

    def transport(request: httpx.Request) -> httpx.Response:
        # The once-only mode also runs unrelated vault housekeeping when it is due.
        if request.method == "GET" and request.url.path == "/v1/vaults":
            return httpx.Response(200, json={"data": [], "has_more": False})
        transport_calls.append(request)
        return httpx.Response(500)

    async def client_for(_settings: Settings) -> AsyncAnthropic:
        return AsyncAnthropic(
            api_key="test-key",
            max_retries=0,
            http_client=httpx.AsyncClient(transport=httpx.MockTransport(transport)),
        )

    monkeypatch.setattr(asyncio.get_running_loop(), "add_signal_handler", lambda *_args: None)
    passes = 2 if failure in {"candidate-refused", "discovery-refused-twice"} else 1

    async def run_housekeeping(
        *, housekeeping: Callable[[], Awaitable[None]], stop_event: asyncio.Event, **_loops: object
    ) -> None:
        for _ in range(passes):
            await housekeeping()
        stop_event.set()

    async def lock_policy_without_retry(session: AsyncSession, *, tenant_id: uuid.UUID) -> None:
        try:
            await access_policy.lock_policy_writes_shared(session, tenant_id=tenant_id)
        except FenceUnavailable as error:
            # Exhaust the retry budget after PostgreSQL refuses the try-lock.
            assert error.reason == "advisory", "the held policy lock must cause the refusal"
            raise FenceUnavailable(asyncio.get_running_loop().time(), error.reason) from error

    monkeypatch.setattr(scheduler, "_run_loops", run_housekeeping)
    event.listen(engine.sync_engine, "checkout", checkout)
    try:
        async with asyncio.timeout(30), sm.begin() as holder:
            if failure == "first-busy":
                await access_policy.lock_policy_writes_exclusive(holder, tenant_id=first.tenant_id)
                monkeypatch.setattr(
                    write_proofs, "lock_policy_writes_shared", lock_policy_without_retry
                )
            with structlog.testing.capture_logs() as logs:
                rc = await scheduler.run(
                    ["--once"] if once else [],
                    _anthropic_factory=client_for,
                    _engine_override=engine,
                )
    finally:
        event.remove(engine.sync_engine, "checkout", checkout)
    assert refusals == expected_refusals
    assert transport_calls == []
    async with sm() as session:
        rows = (
            await session.execute(
                text("""
            SELECT decision_id, status, finished_at, unconfirmed_at, receipt
            FROM write_proofs
            ORDER BY decision_id
        """)
            )
        ).all()
    if once and failure == "discovery-refused-twice":
        assert rows == [
            ("abandoned", "claimed", None, None, None),
            ("expired", "pending", None, None, None),
            ("first-busy", "pending", None, None, None),
            ("live", "claimed", None, None, None),
            ("peer", "approved", None, None, None),
        ]
    else:
        assert rows == [
            ("abandoned", "unconfirmed", now, now, {"reason": "abandoned"}),
            ("expired", "expired", now, None, None),
            ("first-busy", "pending", None, None, None)
            if failure == "first-busy" or (once and failure == "candidate-refused")
            else ("first-busy", "expired", now, None, None),
            ("live", "claimed", None, None, None),
            ("peer", "retired", now, None, None),
        ]
    assert rc == (1 if once and failure != "available" else 0)
    reports = [
        entry.get("skipped")
        for entry in logs
        if entry.get("event") == "scheduler.write_proof_sweep_incomplete"
    ]
    assert reports == ([] if failure == "available" else [discovery_skips or 1])
    skipped_tenants = [
        entry.get("tenant_id")
        for entry in logs
        if entry.get("event") == "write_proofs.sweep_candidate_skipped"
    ]
    assert skipped_tenants == (
        [str(first.tenant_id)] if failure in {"first-busy", "candidate-refused"} else []
    )
    assert (
        sum(entry.get("event") == "write_proofs.sweep_discovery_skipped" for entry in logs)
        == discovery_skips
    )


_RECEIVER_PREVIEW = b'{"v":1,"op":"preview","erased":false,"counts":{}}'
_RECEIVER_REQUEST = "3732b570-4f02-562a-86b0-cf1b31cef65b"
_RECEIVER_BODY = (
    b'{"op":"preview","person":{"account_id":"00000000-0000-0000-0000-000000000001",'
    b'"chat_users":[],"emails":[],"github_ids":[]},'
    b'"request_id":"3732b570-4f02-562a-86b0-cf1b31cef65b","v":1}'
)
_MISSING_JWT = (
    "DAIMON_MCP__JWT_SECRET is required for the scheduler — "
    "routine fires bind the daimon-mcp vault per-account using this secret."
)
_MISSING_URL = (
    "DAIMON_MCP__PUBLIC_URL is required for the scheduler — "
    "routine fires bind the daimon-mcp vault per-account"
)
_LIMITED_MESSAGE = (
    "Routine dispatch is unavailable because its MCP configuration "
    "is incomplete. Receiver erasure cleanup is still running."
)
_SECRET_DB_ERROR = "synthetic-private-input"
_DISCOVERY_WARNING = {
    "event": "scheduler.erasure_discovery_failed",
    "reason": "store_failed",
    "log_level": "warning",
}


def _combined_refusal():
    return OSError(
        "Multiple exceptions: "
        f"[Errno {errno.ECONNREFUSED}] Connect call failed ('::1', 5432, 0, 0), "
        f"[Errno {errno.ECONNREFUSED}] Connect call failed ('192.0.2.1', 5432)"
    )


def _refusal():
    return ConnectionRefusedError(_SECRET_DB_ERROR)


def _programming_error():
    return ProgrammingError("SELECT ...", None, Exception(_SECRET_DB_ERROR))


def _mixed_refusal():
    return OSError(
        "Multiple exceptions: "
        f"[Errno {errno.ECONNREFUSED}] Connect call failed ('192.0.2.1', 5432), "
        f"[Errno {errno.EACCES}] Permission denied"
    )


_STORE_FAILURES = [
    pytest.param(
        _refusal,
        {"error_type": "ConnectionRefusedError"},
        id="refusal",
    ),
    pytest.param(
        _combined_refusal,
        {"error_type": "OSError"},
        id="combined-refusal",
    ),
    pytest.param(
        _programming_error,
        {"error_type": "ProgrammingError"},
        id="programming",
    ),
    pytest.param(
        lambda: PermissionError(errno.EACCES, _SECRET_DB_ERROR, "/private/ca.pem"),
        {"error_type": "PermissionError", "errno": errno.EACCES},
        id="permission",
    ),
    pytest.param(
        lambda: FileNotFoundError(errno.ENOENT, _SECRET_DB_ERROR, "/private/ca.pem"),
        {"error_type": "FileNotFoundError", "errno": errno.ENOENT},
        id="missing-file",
    ),
    pytest.param(
        lambda: OSError(_SECRET_DB_ERROR),
        {"error_type": "OSError"},
        id="unclassified",
    ),
    pytest.param(
        _mixed_refusal,
        {"error_type": "OSError"},
        id="mixed-refusal",
    ),
    pytest.param(
        lambda: ssl.SSLCertVerificationError(_SECRET_DB_ERROR),
        {"error_type": "SSLCertVerificationError"},
        id="certificate",
    ),
    pytest.param(
        lambda: asyncpg.InterfaceError(_SECRET_DB_ERROR),
        {"error_type": "InterfaceError"},
        id="interface",
    ),
    pytest.param(
        lambda: asyncpg.TargetServerAttributeNotMatched(_SECRET_DB_ERROR),
        {"error_type": "TargetServerAttributeNotMatched"},
        id="no-primary",
    ),
    pytest.param(
        lambda: asyncpg.InsufficientPrivilegeError(_SECRET_DB_ERROR),
        {"error_type": "InsufficientPrivilegeError", "sqlstate": "42501"},
        id="database-code",
    ),
    pytest.param(
        lambda: ExceptionGroup(
            _SECRET_DB_ERROR,
            [PermissionError(errno.EACCES, _SECRET_DB_ERROR), TimeoutError()],
        ),
        {
            "error_type": "ExceptionGroup",
            "members": [
                {"error_type": "PermissionError", "errno": errno.EACCES},
                {"error_type": "TimeoutError"},
            ],
        },
        id="database-group",
    ),
]


def _assert_store_redaction(logs):
    assert _SECRET_DB_ERROR not in repr(logs)
    assert "192.0.2.1" not in repr(logs)
    assert "Multiple exceptions:" not in repr(logs)
    assert "/private/ca.pem" not in repr(logs)


def _assert_discovery_warning(logs, expected):
    assert [
        entry
        for entry in logs
        if entry["event"] in (_DISCOVERY_WARNING["event"], "scheduler.step.failed")
    ] == [{**_DISCOVERY_WARNING, **expected}]
    _assert_store_redaction(logs)


@pytest.fixture
def receiver_startup(db_clean, db_nullpool_engine, monkeypatch):
    def configure(*, missing=None, enrolled=True, signing=True, usage=False, interval=0):
        _isolate_settings_env(monkeypatch)
        monkeypatch.delenv("DAIMON_ANTHROPIC__API_KEY")
        settings = Settings(
            _env_file=None,
            mcp={
                "jwt_secret": None if missing in ("jwt", "both") else "a" * 32,
                "public_url": None
                if missing in ("url", "both")
                else "https://management.example/mcp",
            },
            mcp_identity={
                "signing_key": encode_seed(Ed25519PrivateKey.generate()) if signing else None,
                "servers": [
                    {
                        "name": "records",
                        "url": "https://records.example/mcp",
                        "issuer": "daimon",
                        "audience": "records",
                        "workspaces": ["discord:1"],
                        "door": {"tools": [], "erasure": True},
                    }
                ]
                if enrolled
                else [],
            },
            observability={"health_interval_s": 0},
        )
        key = uuid.uuid4().int >> 65
        monkeypatch.setenv("DAIMON_SCHEDULER__ADVISORY_LOCK_KEY", str(key))
        monkeypatch.setenv("DAIMON_SCHEDULER__HEALTH_PORT", "0")
        monkeypatch.setenv("DAIMON_SCHEDULER__TICK_INTERVAL_S", str(interval))
        monkeypatch.setenv("DAIMON_SCHEDULER__USAGE_SWEEP_ENABLED", str(usage))
        monkeypatch.setattr(scheduler_main, "load_settings", lambda: settings)
        monkeypatch.setattr(scheduler_main, "configure_logging", lambda _level, *, process: None)
        monkeypatch.setattr(scheduler_main, "init_sentry", lambda **_kwargs: None)

        handlers = {}
        event_loop = asyncio.get_running_loop()
        monkeypatch.setattr(event_loop, "add_signal_handler", handlers.__setitem__)
        monkeypatch.setattr(
            event_loop, "remove_signal_handler", lambda sig: handlers.pop(sig, None)
        )
        monkeypatch.setattr(scheduler_main, "mark_shutting_down", lambda: None)

        async def run(*argv, engine=db_nullpool_engine, client=None, hard_exit=None):
            async with asyncio.timeout(_SCHEDULER_STARTUP_GUARD_S):
                return await scheduler_main.run(
                    list(argv),
                    _anthropic_factory=client or _receiver_test_provider,
                    _engine_override=engine,
                    _hard_exit=hard_exit,
                )

        return SimpleNamespace(
            run=run,
            settings=settings,
            key=key,
            handlers=handlers,
            engine=db_nullpool_engine,
            sessions=async_sessionmaker(db_nullpool_engine, expire_on_commit=False),
        )

    return configure


async def test_once_uses_the_advisory_engine_for_push_resync(receiver_startup, monkeypatch):
    startup = receiver_startup()
    app_engine = startup.engine
    lock_engine = app_engine.execution_options()

    def engine_for_role(_url, *, role, **_kwargs):
        return {"app": app_engine, "advisory_lock": lock_engine}[role]

    async def resync(*, engine, **_kwargs):
        assert engine is lock_engine

    drain = unittest.mock.AsyncMock(side_effect=resync)
    monkeypatch.setattr(scheduler_main, "build_engine", engine_for_role)
    monkeypatch.setattr(scheduler_main, "_drain_github_push_resync", drain)
    assert await startup.run("--once", engine=None) == 0
    drain.assert_awaited_once()


async def _receiver_test_provider(settings: Settings) -> AsyncAnthropic:
    return AsyncAnthropic(
        api_key=settings.anthropic.resolved_api_key(),
        max_retries=0,
        http_client=httpx.AsyncClient(
            transport=httpx.MockTransport(
                lambda _request: httpx.Response(200, json={"data": [], "has_more": False})
            )
        ),
    )


async def _receiver_work(startup, account=1, *, live=False, acknowledged=False):
    account_id = uuid.UUID(int=account)
    async with startup.sessions.begin() as session:
        await make_account(session, id=account_id)
        work = await erasure_work.ensure_work(
            session,
            account_id=account_id,
            workspace="discord:1",
            server="records",
            issuer="daimon",
            origin="https://records.example:443",
        )
        if not live:
            await delete_account(session, account_id=account_id)
        if acknowledged:
            assert (
                await erasure_work.acknowledge(session, work=work, local_user="example-operator")
                == "recorded"
            )
    return work


async def _receiver_state(startup, work):
    async with startup.sessions() as session:
        return await erasure_work.get_pending(session, request_id=work.request_id)


def _forbid_receiver_calls(*_args, **_kwargs):
    pytest.fail("this startup must not reach that operation")


@pytest.mark.parametrize("limited", [False, True])
async def test_receiver_active_lock_probe_runs_with_empty_queue(
    receiver_startup, monkeypatch, limited
):
    startup = receiver_startup(missing="jwt" if limited else None, interval=3600)
    erasure_done, tick_blocked = asyncio.Event(), asyncio.Event()
    probe_started, tick_cancelled = asyncio.Event(), asyncio.Event()
    real_sweep = scheduler_main.sweep_erasure

    async def sweep(*args, **kwargs):
        result = await real_sweep(*args, **kwargs)
        assert result
        erasure_done.set()
        return result

    async def tick(**_kwargs):
        tick_blocked.set()
        try:
            await asyncio.Future()
        finally:
            tick_cancelled.set()

    watch = scheduler_main._SchedulerLock.watch

    async def install_probe(lock):
        await watch(lock)
        raw = lock.raw
        original = type(raw).fetchval

        async def fetchval(driver, query, *args, **kwargs):
            if driver is not raw or query != "SELECT 1":
                return await original(driver, query, *args, **kwargs)
            await erasure_done.wait()
            if not limited:
                await tick_blocked.wait()
            probe_started.set()
            raise TimeoutError

        monkeypatch.setattr(type(raw), "fetchval", fetchval)

    monkeypatch.setattr(scheduler_main, "sweep_erasure", sweep)
    monkeypatch.setattr(scheduler_main, "_run_one_tick_step", tick)
    monkeypatch.setattr(scheduler_main._SchedulerLock, "watch", install_probe)
    monkeypatch.setattr(scheduler_main, "OWNER_PROBE_INTERVAL_S", 0)

    run = asyncio.create_task(startup.run())
    try:
        await erasure_done.wait()
        if not limited:
            await tick_blocked.wait()
        await asyncio.wait_for(probe_started.wait(), timeout=2)
        assert await run == 1
    finally:
        if not run.done():
            run.cancel()
            await asyncio.gather(run, return_exceptions=True)
    assert tick_cancelled.is_set() is not limited


async def test_receiver_signal_during_queued_probe_skips_next_claim(receiver_startup, monkeypatch):
    startup = receiver_startup(interval=3600)
    pending = asyncio.Event()
    dispatched = []
    real_probe = scheduler_main._SchedulerLock.probe

    async def probe(owner):
        pending.set()
        await real_probe(owner)

    async def tick(**_kwargs):
        dispatched.append(True)

    limits = []
    hard_exit = HardExit(pytest.fail, limit_s=200, later=lambda after, _: limits.append(after))

    async def run_two_ticks(*, tick, passes_ended, **_kwargs):
        await tick()
        assert len(dispatched) == 1
        async with owner._use_connection, asyncio.TaskGroup() as tasks:
            waiting_tick = tasks.create_task(tick())
            await pending.wait()
            startup.handlers[signal.SIGTERM]()
            await waiting_tick
            assert not owner.lost.is_set()
        assert limits == []
        passes_ended()
        assert limits == [200], "before the cancelled loops are waited for"

    watch = scheduler_main._SchedulerLock.watch

    async def capture(lock):
        nonlocal owner
        await watch(lock)
        owner = lock

    owner = None
    monkeypatch.setattr(scheduler_main._SchedulerLock, "watch", capture)
    monkeypatch.setattr(scheduler_main._SchedulerLock, "probe", probe)
    monkeypatch.setattr(scheduler_main, "_run_loops", run_two_ticks)
    monkeypatch.setattr(scheduler_main, "_run_one_tick_step", tick)
    monkeypatch.setattr(scheduler_main, "_SCHEDULER_LOCK_CHECK_BUDGET_S", 0.25)
    assert await startup.run(hard_exit=hard_exit) == 0
    assert dispatched == [True]


async def test_receiver_once_cancels_claim_on_lock_termination(receiver_startup, monkeypatch):
    startup = receiver_startup()
    started, cancelled = asyncio.Event(), asyncio.Event()
    backend = None

    watch = scheduler_main._SchedulerLock.watch

    async def capture(lock):
        nonlocal backend
        await watch(lock)
        backend = lock.raw.get_server_pid()

    async def tick(**_kwargs):
        started.set()
        try:
            await asyncio.Future()
        finally:
            cancelled.set()

    monkeypatch.setattr(scheduler_main._SchedulerLock, "watch", capture)
    monkeypatch.setattr(scheduler_main, "_run_one_tick_step", tick)
    monkeypatch.setattr(scheduler_main, "_send_held_owner_notices", _forbid_receiver_calls)
    run = asyncio.create_task(startup.run("--once"))
    try:
        await started.wait()
        assert backend is not None
        async with startup.engine.connect() as control:
            assert await control.scalar(text("SELECT pg_terminate_backend(:pid)"), {"pid": backend})
        assert await asyncio.wait_for(asyncio.shield(run), timeout=2) == 1
        assert cancelled.is_set()
    finally:
        if not run.done():
            run.cancel()
            await asyncio.gather(run, return_exceptions=True)


async def test_receiver_pass_runs_once_without_a_provider_key(receiver_startup, monkeypatch):
    startup = receiver_startup()
    work = await _receiver_work(startup)
    assert startup.settings.anthropic.api_key is None
    requests = []

    async def exchange(*, target, ca_certificate, token, body):
        requests.append((target, body))
        return _RECEIVER_PREVIEW

    monkeypatch.setattr(erasure_fanout, "_exchange", exchange)
    assert await startup.run("--once") == 0
    assert requests == [("https://records.example:443/daimon/v1/erasure", _RECEIVER_BODY)]
    assert (await _receiver_state(startup, work)).op == "erase"


async def test_receiver_loop_retries_only_after_the_existing_pause(receiver_startup, monkeypatch):
    startup = receiver_startup(missing="jwt", interval=713)
    work = await _receiver_work(startup)
    paused = asyncio.Event()
    release = asyncio.Event()
    original_wait = asyncio.wait_for
    waits = []
    requests = []

    async def controlled_wait(awaitable, timeout):
        if timeout != 713:
            return await original_wait(awaitable, timeout)
        waits.append(timeout)
        if len(waits) == 1:
            try:
                paused.set()
                await release.wait()
            finally:
                awaitable.close()
            raise TimeoutError
        return await awaitable

    async def exchange(*, body, **_kwargs):
        requests.append(body)
        if len(requests) == 1:
            raise httpx.ReadTimeout("receiver unavailable")
        startup.handlers[signal.SIGTERM]()
        return _RECEIVER_PREVIEW

    monkeypatch.setattr(asyncio, "wait_for", controlled_wait)
    monkeypatch.setattr(erasure_fanout, "_exchange", exchange)
    async with asyncio.timeout(_SCHEDULER_STARTUP_GUARD_S), asyncio.TaskGroup() as tasks:
        process = tasks.create_task(startup.run())
        await paused.wait()
        assert requests == [_RECEIVER_BODY], "the second exchange must wait for the pause"
        assert await _receiver_state(startup, work) == work
        release.set()
    assert process.result() == 0
    assert waits and waits[0] == 713
    assert requests == [_RECEIVER_BODY, _RECEIVER_BODY]
    assert (await _receiver_state(startup, work)).op == "erase"


@pytest.mark.parametrize("usage", [True, False])
async def test_slow_receiver_does_not_delay_other_scheduler_work(
    receiver_startup, monkeypatch, usage
):
    startup = receiver_startup(usage=usage)
    work = await _receiver_work(startup)
    entered = asyncio.Event()
    stopped = asyncio.Event()
    dispatching = asyncio.Event()
    checked = {}
    waited_for = ["dispatch", "housekeeping", "github", "privacy", "compute", "catalog", "usage"]
    observed = {name: asyncio.Event() for name in waited_for}
    acquire = scheduler_main._acquire_advisory_lock

    async def acquire_and_observe(*args):
        connection = await acquire(*args)
        checked["owner"] = connection
        return connection

    async def exchange(**_kwargs):
        owner = checked["owner"]
        assert not owner.in_transaction(), "ownership query must finish before HTTP"
        entered.set()
        try:
            await asyncio.Event().wait()
        finally:
            assert not owner.closed, "receiver must end before its ownership is released"
            stopped.set()

    def observe(name):
        async def step(*_args, **_kwargs):
            await entered.wait()
            observed[name].set()
            if name == "dispatch":
                await dispatching.wait()

        return step

    for name, step in zip(
        waited_for,
        (
            "_run_one_tick_step",
            "_send_held_owner_notices",
            "_refresh_github_app_sessions",
            "_sweep_privacy_deletes",
            "_sweep_compute",
            "_sweep_selfhosted_catalogs",
            "_sweep_headless_usage",
        ),
        strict=True,
    ):
        monkeypatch.setattr(scheduler_main, step, observe(name))
    monkeypatch.setattr(scheduler_main, "_acquire_advisory_lock", acquire_and_observe)
    monkeypatch.setattr(erasure_fanout, "_exchange", exchange)

    async with asyncio.timeout(_SCHEDULER_STARTUP_GUARD_S), asyncio.TaskGroup() as tasks:
        process = tasks.create_task(startup.run())
        for name in waited_for if usage else waited_for[:-1]:
            await observed[name].wait()
        if not usage:
            assert not observed["usage"].is_set()
        async with startup.sessions.begin() as session:
            assert (
                await erasure_work.acknowledge(session, work=work, local_user="example-operator")
                == "recorded"
            ), "operator can commit while HTTP is in flight"
        startup.handlers[signal.SIGTERM]()
        dispatching.set()

    assert process.result() == 0
    assert stopped.is_set() and checked["owner"].closed
    assert await _receiver_state(startup, work) == "acknowledged"


@pytest.mark.parametrize("missing", ["jwt", "url", "both"])
@pytest.mark.parametrize("eligibility", ["enrolled", "pending", "live", "acknowledged", "empty"])
async def test_limited_startup_requires_enrollment_or_outstanding_work(
    receiver_startup, monkeypatch, missing, eligibility
):
    startup = receiver_startup(missing=missing, enrolled=eligibility == "enrolled")
    if eligibility not in ("enrolled", "empty"):
        await _receiver_work(
            startup,
            live=eligibility == "live",
            acknowledged=eligibility == "acknowledged",
        )
    monkeypatch.setattr(erasure_fanout, "_exchange", _forbid_receiver_calls)
    reads = []
    discover = erasure_work.pending_ids

    async def observe(session):
        reads.append(True)
        return await discover(session)

    monkeypatch.setattr(erasure_work, "pending_ids", observe)
    detail = _MISSING_URL if missing == "url" else _MISSING_JWT
    with structlog.testing.capture_logs() as logs:
        if eligibility in ("enrolled", "pending"):
            assert await startup.run("--once") == (0 if eligibility == "enrolled" else 1)
        else:
            with pytest.raises(RuntimeError) as refusal:
                await startup.run("--once")
            assert str(refusal.value) == detail
    if eligibility in ("enrolled", "pending"):
        assert [entry for entry in logs if entry["event"] == "scheduler.erasure_only"] == [
            {
                "event": "scheduler.erasure_only",
                "message": _LIMITED_MESSAGE,
                "detail": detail,
                "log_level": "warning",
            },
        ]
    else:
        assert all(entry["event"] != "scheduler.erasure_only" for entry in logs)
    assert len(reads) == (2 if eligibility == "pending" else 1)


@pytest.mark.parametrize("once", [True, False])
async def test_limited_startup_runs_only_receiver_work(receiver_startup, monkeypatch, once):
    startup = receiver_startup(missing="jwt")
    work = await _receiver_work(startup)
    from daimon.core.turn.deps import TurnDeps

    for name in (
        "AsyncAnthropic",
        "open_legacy_client",
        "build_turn_deps",
        "AgentChats",
        "LongJobExecutor",
        "_sweep_retention",
        "retention_sweep",
        "_sweep_selfhosted_catalogs",
        "runtime_health",
        "_run_loops",
        "drain_owner_notices",
        "drain_outcomes",
        "drain_ops_events",
    ):
        monkeypatch.setattr(scheduler_main, name, _forbid_receiver_calls)
    monkeypatch.setattr(TurnDeps, "start_context_providers", _forbid_receiver_calls)
    monkeypatch.setattr(scheduler_main.workflows, "WorkflowEngine", _forbid_receiver_calls)
    requests = []

    async def exchange(*, body, **_kwargs):
        assert signal.SIGTERM in startup.handlers
        requests.append(body)
        if not once:
            startup.handlers[signal.SIGTERM]()
        return _RECEIVER_PREVIEW

    monkeypatch.setattr(erasure_fanout, "_exchange", exchange)
    assert await startup.run(*(["--once"] if once else []), client=_forbid_receiver_calls) == 0
    assert requests == [_RECEIVER_BODY]
    assert startup.handlers == {}
    assert (await _receiver_state(startup, work)).op == "erase"
    async with startup.engine.connect() as connection:
        assert await connection.scalar(
            text("SELECT pg_try_advisory_lock(:key)"), {"key": startup.key}
        )


@pytest.mark.parametrize("limited", [False, True])
async def test_missing_signer_does_not_disable_the_scheduler(
    receiver_startup, monkeypatch, limited
):
    startup = receiver_startup(missing="url" if limited else None, signing=False)
    work = await _receiver_work(startup)
    monkeypatch.setattr(erasure_fanout, "_exchange", _forbid_receiver_calls)
    routine = unittest.mock.AsyncMock()
    monkeypatch.setattr(scheduler_main, "_run_one_tick_step", routine)
    with structlog.testing.capture_logs() as logs:
        assert await startup.run("--once") == 1
    assert routine.await_count == (0 if limited else 1)
    assert [entry for entry in logs if entry["event"] == "erasure.exchange_failed"] == [
        {
            "event": "erasure.exchange_failed",
            "request_id": _RECEIVER_REQUEST,
            "server": "records",
            "op": "preview",
            "reason": "signer_missing",
            "log_level": "warning",
        }
    ]
    assert await _receiver_state(startup, work) == work


@pytest.mark.parametrize(
    "phase",
    [
        "normal-acquire",
        "limited-acquire",
        pytest.param("eligibility", id="failed_eligibility_read_is_not_an_empty_queue"),
    ],
)
@pytest.mark.parametrize(("make_error", "expected"), _STORE_FAILURES)
async def test_receiver_start_failure_is_closed_and_nonzero(
    receiver_startup, monkeypatch, phase, make_error, expected
):
    startup = receiver_startup(
        missing=None if phase == "normal-acquire" else "jwt",
        enrolled=phase != "eligibility",
    )

    async def fail(*_args):
        raise make_error()

    if phase == "eligibility":
        monkeypatch.setattr(erasure_work, "pending_ids", fail)
        monkeypatch.setattr(scheduler_main, "_acquire_advisory_lock", _forbid_receiver_calls)
    else:
        monkeypatch.setattr(scheduler_main, "_acquire_advisory_lock", fail)
    monkeypatch.setattr(scheduler_main, "start_liveness_responder", _forbid_receiver_calls)
    with structlog.testing.capture_logs() as logs:
        assert await startup.run("--once", client=_forbid_receiver_calls) == 1

    report = {
        "event": "scheduler.erasure_start_failed",
        "reason": "store_failed",
        "log_level": "error",
        **expected,
    }
    if phase != "normal-acquire":
        report["detail"] = _MISSING_JWT
    assert [entry for entry in logs if entry["event"].startswith("scheduler.")] == [report]
    _assert_store_redaction(logs)


@pytest.mark.parametrize("limited", [False, True], ids=["normal", "limited"])
@pytest.mark.parametrize(("make_error", "expected"), _STORE_FAILURES)
async def test_receiver_once_discovery_failure_is_closed_and_nonzero(
    receiver_startup, monkeypatch, limited, make_error, expected
):
    startup = receiver_startup(missing="jwt" if limited else None)
    work = await _receiver_work(startup)

    async def refuse(_session):
        raise make_error()

    monkeypatch.setattr(erasure_work, "pending_ids", refuse)
    monkeypatch.setattr(erasure_fanout, "_exchange", _forbid_receiver_calls)
    with structlog.testing.capture_logs() as logs:
        assert await startup.run("--once") == 1

    _assert_discovery_warning(logs, expected)
    assert await _receiver_state(startup, work) == work


@pytest.mark.parametrize("stage", ["startup", "discovery"])
@pytest.mark.parametrize(
    "error",
    [
        RuntimeError(_SECRET_DB_ERROR),
        exc.ArgumentError(_SECRET_DB_ERROR),
        exc.CompileError(_SECRET_DB_ERROR),
        exc.InvalidRequestError(_SECRET_DB_ERROR),
        exc.MissingGreenlet(_SECRET_DB_ERROR),
        ExceptionGroup("mixed", [OSError(), RuntimeError(_SECRET_DB_ERROR)]),
    ],
    ids=["runtime", "argument", "compile", "invalid-request", "greenlet", "mixed"],
)
async def test_receiver_discovery_propagates_unrelated_errors(
    receiver_startup, monkeypatch, stage, error
):
    startup = receiver_startup(missing="jwt")

    async def unrelated(*_args):
        raise error

    if stage == "startup":
        monkeypatch.setattr(scheduler_main, "_acquire_advisory_lock", unrelated)
    else:
        monkeypatch.setattr(erasure_work, "pending_ids", unrelated)
    monkeypatch.setattr(erasure_fanout, "_exchange", _forbid_receiver_calls)

    with structlog.testing.capture_logs() as logs, pytest.raises(BaseException) as raised:
        await startup.run("--once")

    assert raised.value is error
    assert not any(
        entry["event"]
        in {
            "scheduler.erasure_start_failed",
            "scheduler.erasure_discovery_failed",
        }
        for entry in logs
    )


@pytest.mark.parametrize(("make_error", "expected"), _STORE_FAILURES)
async def test_receiver_discovery_refusal_does_not_stop_normal_loops(
    receiver_startup, monkeypatch, make_error, expected
):
    startup = receiver_startup()
    work = await _receiver_work(startup)
    discover = erasure_work.pending_ids
    failed = asyncio.Event()
    ticked = asyncio.Event()
    requests = []

    async def discovery(session):
        if not failed.is_set():
            failed.set()
            raise make_error()
        if requests:
            startup.handlers[signal.SIGTERM]()
        await ticked.wait()
        return await discover(session)

    async def tick(*_args, **_kwargs):
        if failed.is_set():
            ticked.set()

    async def exchange(*, body, **_kwargs):
        assert ticked.is_set()
        requests.append(body)
        return _RECEIVER_PREVIEW

    monkeypatch.setattr(erasure_work, "pending_ids", discovery)
    monkeypatch.setattr(scheduler_main, "_run_one_tick_step", tick)
    monkeypatch.setattr(erasure_fanout, "_exchange", exchange)
    with structlog.testing.capture_logs() as logs:
        assert await startup.run() == 0

    assert failed.is_set()
    assert ticked.is_set()
    assert requests == [_RECEIVER_BODY]
    _assert_discovery_warning(logs, expected)
    assert (await _receiver_state(startup, work)).op == "erase"


@pytest.mark.parametrize("approval_complete", [False, True])
@pytest.mark.parametrize("receiver_complete", [False, True])
async def test_receiver_once_preserves_existing_recovery_exit(
    receiver_startup, monkeypatch, approval_complete, receiver_complete
):
    startup = receiver_startup()
    work = await _receiver_work(startup)
    phases = []

    async def recover(_sessions):
        phases.append("approval")
        return approval_complete

    async def receive(**_kwargs):
        phases.append("receiver")
        return _RECEIVER_PREVIEW

    async def reattach(_chats, *, wait):
        assert wait
        phases.append("reattach")

    def fail_commit(_session):
        raise ConnectionRefusedError(_SECRET_DB_ERROR)

    apply = erasure_work.apply_answer

    async def apply_then_lose_commit(session, **kwargs):
        advanced = await apply(session, **kwargs)
        event.listen(session.sync_session, "before_commit", fail_commit, once=True)
        return advanced

    if not receiver_complete:
        monkeypatch.setattr(erasure_work, "apply_answer", apply_then_lose_commit)
    monkeypatch.setattr(scheduler_main, "_sweep_write_proofs", recover)
    monkeypatch.setattr(scheduler_main, "_reattach_agent_chats", reattach)
    monkeypatch.setattr(erasure_fanout, "_exchange", receive)
    assert await startup.run("--once") == (0 if approval_complete and receiver_complete else 1)
    assert phases == ["approval", "receiver", "reattach"]
    assert (await _receiver_state(startup, work)).op == (
        "erase" if receiver_complete else "preview"
    )


@pytest.mark.parametrize("limited", [True, False])
@pytest.mark.parametrize("loss", ["transfer", "terminated"])
async def test_lost_lock_stops_receiver_dispatch(receiver_startup, monkeypatch, limited, loss):
    startup = receiver_startup(missing="jwt" if limited else None)
    first = await _receiver_work(startup)
    second = await _receiver_work(startup, 2)
    ownership = []
    replacement = None
    posts = []
    acquire = scheduler_main._acquire_advisory_lock

    async def acquire_and_observe(*args):
        owner = await acquire(*args)
        ownership.append(owner)
        return owner

    async def exchange(*, body, **_kwargs):
        nonlocal replacement
        posts.append(json.loads(body)["request_id"])
        if len(posts) == 1:
            if loss == "transfer":
                assert await ownership[0].scalar(
                    text("SELECT pg_advisory_unlock(:key)"),
                    {"key": startup.key},
                )
                await ownership[0].rollback()
                replacement = await acquire(startup.engine, startup.key)
                assert replacement is not None
            else:
                backend = await ownership[0].scalar(text("SELECT pg_backend_pid()"))
                await ownership[0].rollback()
                async with startup.engine.connect() as other:
                    assert await other.scalar(
                        text("SELECT pg_terminate_backend(:pid, 500)"),
                        {"pid": backend},
                    )
                await asyncio.Future()  # confirmed loss must cancel the in-flight exchange
        else:
            startup.handlers[signal.SIGTERM]()
        return _RECEIVER_PREVIEW

    limits = []
    hard_exit = HardExit(pytest.fail, limit_s=200, later=lambda after, _: limits.append(after))
    monkeypatch.setattr(scheduler_main, "_acquire_advisory_lock", acquire_and_observe)
    monkeypatch.setattr(erasure_fanout, "_exchange", exchange)
    try:
        with structlog.testing.capture_logs() as logs:
            code = await startup.run(*(["--once"] if not limited else []), hard_exit=hard_exit)
        assert posts == [_RECEIVER_REQUEST], "the old scheduler must not send a second POST"
        assert code == 1 and len(ownership) == 1 and ownership[0].closed
        assert limits == [100], "from the loss on, whatever the closing steps may take"
        assert [entry for entry in logs if entry["event"] == "scheduler.erasure_lock_lost"] == [
            {"event": "scheduler.erasure_lock_lost", "log_level": "error"},
        ]
        assert (await _receiver_state(startup, first)).op == (
            "preview" if loss == "terminated" else "erase"
        )
        assert await _receiver_state(startup, second) == second
    finally:
        if replacement is not None:
            await replacement.close()


@pytest.mark.parametrize("once", [True, False])
async def test_a_lost_lock_stops_the_process_before_it_is_logged(
    receiver_startup, monkeypatch, once
):
    """The reader of the log can be what ended first: then a write hangs, or raises as here."""
    startup = receiver_startup(missing=None if once else "jwt")
    await _receiver_work(startup)
    await _receiver_work(startup, 2)
    limits, logged, marked, posts = [], [], [], []
    hard_exit = HardExit(pytest.fail, limit_s=200, later=lambda after, _: limits.append(after))
    sweep = scheduler_main.sweep_erasure
    stopping = None

    async def sweep_and_observe(*args, **kwargs):
        nonlocal stopping
        stopping = kwargs["stopping"]
        return await sweep(*args, **kwargs)

    async def exchange(*, body, **_kwargs):
        posts.append(json.loads(body)["request_id"])
        if len(posts) > 1:
            startup.handlers[signal.SIGTERM]()
            return _RECEIVER_PREVIEW
        async with startup.engine.connect() as other:
            assert await other.scalar(
                text("""SELECT pg_terminate_backend(pid, 5000) FROM pg_locks
                        WHERE locktype = 'advisory' AND granted AND objsubid = 1
                        AND classid = CAST(:upper AS oid) AND objid = CAST(:lower AS oid)"""),
                {"upper": startup.key >> 32, "lower": startup.key & 0xFFFFFFFF},
            )
        return _RECEIVER_PREVIEW

    def broken(_logger, _method, line):
        if line["event"] not in ("scheduler.lock.lost", "scheduler.erasure_lock_lost"):
            raise structlog.DropEvent
        logged.append((line["event"], limits.copy(), stopping(), marked.copy()))
        raise BrokenPipeError

    monkeypatch.setattr(scheduler_main, "mark_shutting_down", lambda: marked.append(True))
    monkeypatch.setattr(scheduler_main, "sweep_erasure", sweep_and_observe)
    monkeypatch.setattr(erasure_fanout, "_exchange", exchange)
    processors = structlog.get_config()["processors"]  # a bound logger holds this very list
    was = processors.copy()
    processors[:] = [broken]
    try:
        code = await startup.run(*(["--once"] if once else []), hard_exit=hard_exit)
    finally:
        processors[:] = was
    assert code == 1 and posts == [_RECEIVER_REQUEST]
    assert limits == [100]
    assert logged[:2] == [
        ("scheduler.erasure_lock_lost", [100], True, []),
        ("scheduler.lock.lost", [100], True, []),
    ], "stopped first, and not marked as a deploy's stop"


@pytest.mark.parametrize("why", ["a signal", "once", "a taken port", "a lost lock"])
async def test_a_process_whose_engines_never_close_still_ends(receiver_startup, monkeypatch, why):
    """It ends by itself, with its own exit code or error. The last resort of an ordinary stop
    counts from the closing steps on: a pass in flight at the signal may still finish."""
    startup = receiver_startup(missing="jwt", interval=3600)
    monkeypatch.setattr(
        scheduler_main, "build_engine", lambda *_a, **_kw: sibling_nullpool_engine(startup.engine)
    )
    limits = []
    hard_exit = HardExit(pytest.fail, limit_s=200, later=lambda after, _: limits.append(after))

    async def act():
        async def started():
            return signal.SIGTERM in startup.handlers

        assert await eventually(started)
        if why == "a signal":
            startup.handlers[signal.SIGTERM]()
            assert limits == [], "the pass in flight has no limit"
            return
        async with startup.engine.connect() as other:
            assert await other.scalar(
                text("""SELECT pg_terminate_backend(pid, 5000) FROM pg_locks
                        WHERE locktype = 'advisory' AND granted AND objsubid = 1
                        AND classid = CAST(:upper AS oid) AND objid = CAST(:lower AS oid)"""),
                {"upper": startup.key >> 32, "lower": startup.key & 0xFFFFFFFF},
            )

    with socket.create_server(("0.0.0.0", 0)) as taken:
        ends = contextlib.nullcontext()
        if why == "a taken port":
            monkeypatch.setenv("DAIMON_SCHEDULER__HEALTH_PORT", str(taken.getsockname()[1]))
            ends = pytest.raises(OSError, match="address already in use")
        acting = asyncio.create_task(act()) if why in ("a signal", "a lost lock") else None
        code = None
        process = startup.run(
            *(["--once"] if why == "once" else []), engine=None, hard_exit=hard_exit
        )
        with ends:
            code = await ends_without_its_engines(process, engines=2, limits=limits)
        if acting is not None:
            await acting
    assert code == {"a signal": 0, "once": 0, "a taken port": None, "a lost lock": 1}[why]
    assert limits == [100 if why == "a lost lock" else 200]


async def test_receiver_lock_loss_skips_new_chat_claims(receiver_startup, monkeypatch):
    startup = receiver_startup()
    work = await _receiver_work(startup)
    from daimon.core.agent_chat_turns import AgentChats

    waited = []
    actual_wait = AgentChats.wait

    async def wait(chats):
        waited.append(True)
        await actual_wait(chats)

    async def no_ownership(_connection, _key, **_kwargs):
        return False

    monkeypatch.setattr(scheduler_main, "_holds_scheduler_lock", no_ownership)
    monkeypatch.setattr(scheduler_main, "_reattach_agent_chats", _forbid_receiver_calls)
    monkeypatch.setattr(erasure_fanout, "_exchange", _forbid_receiver_calls)
    monkeypatch.setattr(AgentChats, "wait", wait)
    assert await startup.run("--once") == 1
    assert waited == [True]
    assert await _receiver_state(startup, work) == work


@pytest.mark.parametrize(
    "failure",
    [
        "listener",
        "normal-setup",
        "acquire-commit",
        "cancel",
        "contention",
        "unlock",
    ],
)
async def test_receiver_shutdown_releases_resources(receiver_startup, monkeypatch, failure):
    startup = receiver_startup(missing=None if failure == "normal-setup" else "jwt")
    held = None
    acquire = scheduler_main._acquire_advisory_lock
    handlers = startup.handlers
    tracked = []
    listeners = []
    providers = []
    discarded = []
    disposed = []
    in_flight = asyncio.Event()
    exchange_ended = asyncio.Event()
    actual_listen = scheduler_main.start_liveness_responder

    async def track_acquire(*args):
        connection = await acquire(*args)
        if connection is not None:
            tracked.append(connection)
        return connection

    async def track_listener(port):
        if failure == "listener":
            raise RuntimeError("listener failed")
        server = await actual_listen(port)
        listeners.append(server)
        return server

    async def track_provider(settings):
        client = await _receiver_test_provider(settings)
        providers.append(client)
        return client

    def fail_setup(*_args):
        raise RuntimeError("setup failed")

    async def exchange(**_kwargs):
        in_flight.set()
        try:
            await asyncio.Event().wait()
        finally:
            assert tracked and not tracked[0].closed
            exchange_ended.set()

    original_commit = AsyncConnection.commit

    async def fail_commit(connection):
        if not tracked:
            tracked.append(connection)
            raise ConnectionRefusedError(_SECRET_DB_ERROR)
        await original_commit(connection)

    def refuse_unlock(_connection, _cursor, statement, _params, _context, _many):
        if "pg_advisory_unlock" in statement:
            raise ProgrammingError(statement, None, Exception(_SECRET_DB_ERROR))

    def observe_invalidation(*_args):
        discarded.append(True)

    def observe_disposal(_engine):
        disposed.append(True)

    monkeypatch.setattr(scheduler_main, "_acquire_advisory_lock", track_acquire)
    monkeypatch.setattr(scheduler_main, "start_liveness_responder", track_listener)
    if failure == "listener":
        monkeypatch.setattr(scheduler_main, "build_engine", lambda *_a, **_kw: startup.engine)
    if failure == "normal-setup":
        monkeypatch.setattr(scheduler_main, "parse_deployment_default", fail_setup)
    elif failure == "acquire-commit":
        monkeypatch.setattr(AsyncConnection, "commit", fail_commit)
    elif failure == "contention":
        held = await acquire(startup.engine, startup.key)
        assert held is not None
    elif failure == "unlock":
        event.listen(startup.engine.sync_engine, "before_cursor_execute", refuse_unlock)
    elif failure == "cancel":
        await _receiver_work(startup)
        monkeypatch.setattr(erasure_fanout, "_exchange", exchange)

    event.listen(startup.engine.sync_engine, "invalidate", observe_invalidation)
    event.listen(startup.engine.sync_engine, "engine_disposed", observe_disposal)
    try:
        with structlog.testing.capture_logs() as logs:
            if failure in ("listener", "normal-setup"):
                with pytest.raises(RuntimeError, match="failed"):
                    await startup.run(
                        "--once",
                        engine=None if failure == "listener" else startup.engine,
                        client=track_provider,
                    )
            elif failure == "cancel":
                async with (
                    asyncio.timeout(_SCHEDULER_STARTUP_GUARD_S),
                    asyncio.TaskGroup() as tasks,
                ):
                    task = tasks.create_task(startup.run())
                    await in_flight.wait()
                    task.cancel()
                assert task.cancelled() and exchange_ended.is_set()
            else:
                expected = 0 if failure == "unlock" else 1
                assert await startup.run("--once", client=track_provider) == expected
        if failure == "unlock":
            assert [
                entry for entry in logs if entry["event"] == "scheduler.erasure_cleanup_failed"
            ] == [
                {"event": "scheduler.erasure_cleanup_failed", "log_level": "error"},
            ]
    finally:
        event.remove(startup.engine.sync_engine, "invalidate", observe_invalidation)
        event.remove(startup.engine.sync_engine, "engine_disposed", observe_disposal)
        if held is not None:
            await held.close()
        if failure == "unlock":
            event.remove(startup.engine.sync_engine, "before_cursor_execute", refuse_unlock)
    assert handlers == {}
    assert all(not listener.is_serving() for listener in listeners)
    assert all(client.is_closed() for client in providers)
    assert all(connection.closed for connection in tracked)
    assert disposed == ([True] if failure == "listener" else [])
    assert discarded == ([True] if failure in ("acquire-commit", "unlock") else [])
    async with startup.engine.connect() as connection:
        assert await connection.scalar(
            text("SELECT pg_try_advisory_lock(:key)"), {"key": startup.key}
        )


async def test_an_unreadable_session_page_is_logged_and_deletes_no_vault(
    db_session_factory: async_sessionmaker[AsyncSession], monkeypatch: pytest.MonkeyPatch
) -> None:
    """The janitor cannot tell which vaults are mounted, so it changes none, and the step ends."""
    from anthropic import AsyncAnthropic
    from anthropic.types.beta import BetaManagedAgentsVault
    from daimon.adapters.scheduler import main as scheduler_main

    now = datetime.now(UTC)
    monkeypatch.setattr(scheduler_main, "_last_relay_vault_archive", {})
    secret = "SECRET-BODY-TEXT"
    old = now - timedelta(hours=1)
    vault = BetaManagedAgentsVault(
        id="vlt_relay",
        type="vault",
        display_name=f"daimon-relay:{uuid.uuid4()}:{uuid.uuid4()}",
        metadata={},
        archived_at=None,
        created_at=old,
        updated_at=old,
    ).model_dump(mode="json")
    writes: list[str] = []

    def handler(req: httpx.Request) -> httpx.Response:
        if req.method == "GET" and req.url.path == "/v1/vaults":
            return httpx.Response(200, json={"data": [vault], "has_more": False})
        if req.method == "GET" and req.url.path == "/v1/sessions":
            return httpx.Response(200, content=f'{{"data": "{secret}"'.encode())
        writes.append(f"{req.method} {req.url.path}")
        return httpx.Response(200, json=vault)

    with structlog.testing.capture_logs() as logs:
        async with AsyncAnthropic(
            api_key="sk-test", http_client=httpx.AsyncClient(transport=httpx.MockTransport(handler))
        ) as client:
            await scheduler_main._archive_idle_relay_vaults(client, db_session_factory, now=now)
    assert writes == []
    failed = [entry for entry in logs if entry["event"] == "scheduler.relay_vault_archive.failed"]
    assert len(failed) == 1
    assert secret not in repr(logs)
