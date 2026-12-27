"""Shared fixtures for MCP adapter tests.

MA transport fakes (MARouter, build_fake_anthropic, list_response, sse_response,
send_events_response, json_body) are imported from daimon.testing.ma.

DB fixtures come from daimon.testing.db: one schema per worker, wiped before
every test by `db_clean`, and `committing_sessionmaker` for tests that must
observe real COMMIT visibility.
"""

from __future__ import annotations

from collections.abc import AsyncIterator, Iterator
from datetime import timedelta

import pytest
import pytest_asyncio
from daimon.testing.db import (  # noqa: F401
    add_background_drain,
    committing_sessionmaker,
    db_clean,
    db_committing_engine,
    db_committing_pool,
    db_engine,
    db_nullpool_engine,
    db_schema,
    db_session,
    db_session_factory,
)
from sqlalchemy.ext.asyncio import (
    AsyncEngine,
    AsyncSession,
    async_sessionmaker,
)

from .harness import stop_confirmation_workers

# A worker reads through the test's connection; stopping it only in the autouse
# fixture below, which tears down after the database, races the rollback.
add_background_drain(stop_confirmation_workers)


@pytest.fixture
def private_admission_budget(
    room_admission_db_budget: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Keep private access tests focused on decisions while real database work runs."""
    from daimon.adapters.mcp import door_relay, personal_decision
    from daimon.core import discord_admission, door_decision
    from daimon.core.stores import discord_admission_kv

    monkeypatch.setattr(discord_admission_kv, "_DB_STEP_S", 60.0)
    monkeypatch.setattr(discord_admission, "_SEND_MARGIN_S", 60.0)
    monkeypatch.setattr(discord_admission, "_SCAN_S", 60.0)
    monkeypatch.setattr(discord_admission, "_CLAIM_TTL", timedelta(seconds=70))
    monkeypatch.setattr(personal_decision, "FACTS_WAIT_S", 60.0)
    monkeypatch.setattr(door_decision, "FACTS_WAIT_S", 60.0)
    monkeypatch.setattr(door_relay, "FACTS_WAIT_S", 60.0)


@pytest.fixture(autouse=True)
def org_proof_on_github(monkeypatch: pytest.MonkeyPatch) -> None:
    """The connect page proves the signer may hand over a whole org before offering to follow
    it (GitHub membership, else the installation's listing). The scripted GitHubs of the route
    tests serve neither; the follow tests set their own."""
    from daimon.core import github_connect_follow

    async def proved(*_args: object, **_kwargs: object) -> str:
        return "org_admin"

    monkeypatch.setattr(github_connect_follow, "org_proof", proved)


@pytest_asyncio.fixture(autouse=True)
async def isolate_confirmation_workers() -> AsyncIterator[None]:
    """An agent-chat send starts its turn's confirmation worker; one test's
    worker must not outlive it into the next test's fakes."""
    yield
    await stop_confirmation_workers()


@pytest.fixture(autouse=True)
def isolate_skill_reads() -> Iterator[None]:
    """Skill sizes are measured in the background and latest versions are remembered
    process-wide; neither may carry one test's fakes into the next."""
    from daimon.core.skills.latest_versions import LATEST_VERSIONS
    from daimon.core.turn.session_skills import cancel_pending_measures

    LATEST_VERSIONS.clear()
    yield
    cancel_pending_measures()
    LATEST_VERSIONS.clear()


@pytest.fixture(autouse=True)
def reset_environment_chip() -> Iterator[None]:
    """create_mcp_app sets the page shell's environment chip process-wide; an
    app built with a non-empty name must not leak the chip into later pages."""
    from daimon.adapters.mcp.web_shell import configure_environment_label

    yield
    configure_environment_label(name="", label="")


@pytest_asyncio.fixture
async def sessionmaker(
    db_session_factory: async_sessionmaker[AsyncSession],  # noqa: F811
) -> async_sessionmaker[AsyncSession]:
    """Readable alias for `db_session_factory` used throughout MCP tests."""
    return db_session_factory


@pytest_asyncio.fixture
async def pooled_sessionmaker(
    db_committing_engine: AsyncEngine,  # noqa: F811
    db_clean: None,  # noqa: F811
) -> async_sessionmaker[AsyncSession]:
    """Like `committing_sessionmaker` on the production-sized pool.

    For code that opens a second session while one is open (a records read inside
    a transaction): the two-connection engine behind `db_session` has no room.
    """
    return async_sessionmaker(bind=db_committing_engine, expire_on_commit=False)


@pytest.fixture(autouse=True)
def current_discord_membership(monkeypatch: pytest.MonkeyPatch) -> None:
    """Existing MCP fixtures simulate a current non-admin server member.

    Explicit resolver fakes override this default in role/admin/error tests.
    No runtime constructed by this suite can accidentally call Discord REST.
    """
    from daimon.adapters.mcp.runtime import McpRuntime
    from daimon.core.membership import CachedMembershipResolver, Membership

    async def fetch(tenant_id, guild_id, user_id):  # type: ignore[no-untyped-def]
        return Membership(is_member=True)

    original = McpRuntime.__post_init__

    def initialize(runtime: McpRuntime) -> None:
        if runtime.membership_resolver is None:
            object.__setattr__(runtime, "membership_resolver", CachedMembershipResolver(fetch))
        original(runtime)

    monkeypatch.setattr(McpRuntime, "__post_init__", initialize)


@pytest.fixture
def platform_admin_edge(monkeypatch: pytest.MonkeyPatch) -> None:
    """Platform facts for transport tests; token claims never serve as attestation."""
    from daimon.adapters.mcp.middleware import mcp_identity
    from daimon.testing.admin_facts import platform_authority_from_test_accounts

    monkeypatch.setattr(mcp_identity, "resolve_authority", platform_authority_from_test_accounts)


@pytest.fixture(autouse=True)
def empty_accounts_for_mock_database(monkeypatch: pytest.MonkeyPatch) -> None:
    """Schema-only unit harnesses have no accounts; real DB tests stay untouched."""
    from unittest.mock import Mock

    from daimon.adapters.mcp.middleware import mcp_identity

    real = mcp_identity.get_account_with_tenant

    async def lookup(session, *, account_id):
        if isinstance(session, Mock):
            return None
        return await real(session, account_id=account_id)

    monkeypatch.setattr(mcp_identity, "get_account_with_tenant", lookup)
