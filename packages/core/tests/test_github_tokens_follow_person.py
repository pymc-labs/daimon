"""Session token renewal follows the person recorded on the session."""

# pyright: reportPrivateUsage=false

from __future__ import annotations

import ast
import asyncio
import random
import re
import uuid
from collections.abc import Awaitable, Callable, Iterator
from contextlib import contextmanager
from datetime import UTC, datetime, timedelta, tzinfo
from typing import Any

import httpx
import pytest
from anthropic import BadRequestError
from cryptography.fernet import Fernet
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import rsa
from daimon.adapters.scheduler import main as scheduler
from daimon.core._models import (
    Account,
    AgentGitHubGrant,
    GitHubAccountAccess,
    GitHubAppSessionVault,
    GitHubIssuedToken,
    GitHubRepoFacts,
    GitHubRouterSession,
    ProviderBindingSlot,
    SecurityAuditEvent,
    TenantGitHubRepo,
    ThreadSession,
)
from daimon.core.config import DatabaseSettings, GithubAppSettings, Settings
from daimon.core.github_app_auth import READ_PERMISSIONS, WRITE_PERMISSIONS
from daimon.core.github_app_session import rotate_live_app_tokens
from daimon.core.github_credentials import build_multifernet
from daimon.core.github_router_tokens import load_usable_rows
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.session_compat import (
    MaCapabilities,
    ReuseAsIs,
    RotateAppTokens,
    UpdateInPlace,
    decide_session_compatibility,
)
from daimon.core.session_preparation import PreparationFailure
from daimon.core.session_snapshot import SessionSnapshot, token_scope_parts
from daimon.core.sessions import create_session
from daimon.core.shared_threads import shared_owner, shared_slot
from daimon.core.stores import (
    external_ids,
    github_app_installations,
    github_issued_tokens,
    github_router_sessions,
)
from daimon.core.stores.accounts import set_role
from daimon.core.stores.domain import AccountRow, FeatureTarget, Role, TenantRow
from daimon.core.stores.external_ids import ExternalId
from daimon.core.stores.feature_values import set_feature_value
from daimon.core.stores.github_access import (
    NoPerson,
    admissible_grant_rows,
    request_repositories,
    stage_grant,
)
from daimon.core.stores.github_connect import RepoConfirmation, write_repo_confirmation
from daimon.core.stores.github_issued_tokens import (
    IssuedToken,
    session_asker,
    session_installations_needing_rotation,
    session_token_needs_rotation,
    tokens_too_wide,
    tokens_wider,
)
from daimon.core.stores.github_lock_order import acquire_github_locks
from daimon.core.tool_safety import OPEN_TOOL_SAFETY
from daimon.core.turn.prepare import PreparedTurn
from daimon.testing.builders import plain_turn_deps
from daimon.testing.db import sibling_nullpool_engine
from daimon.testing.factories import make_account, make_tenant
from daimon.testing.github_api import GitHubUsers
from daimon.testing.membership import FixtureMembershipResolver
from daimon.testing.sim.vaults import Vaults
from mux.testing.drivers.anthropic.ma import NotHandled
from pydantic import PostgresDsn, SecretStr
from sqlalchemy import delete, event, func, select, update
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker
from sqlalchemy.util import await_only

from .test_github_grant_reader_contract import ROOT, _modules, _relevant_source
from .test_session_preparation import _AGENT_ID, _admission, _live_row, _prepare, _Transport

I1, I2, I3 = 771, 772, 773
R1, R2, R3, R4, R9 = 101, 102, 201, 202, 301
_KEY = rsa.generate_private_key(public_exponent=65537, key_size=2048)
APP = GithubAppSettings(
    app_id="1001",
    private_key=SecretStr(
        _KEY.private_bytes(
            serialization.Encoding.PEM,
            serialization.PrivateFormat.PKCS8,
            serialization.NoEncryption(),
        ).decode()
    ),
)


class World:
    tenant: TenantRow
    account: AccountRow
    agent_id: uuid.UUID

    def __init__(
        self, sm: async_sessionmaker[AsyncSession], monkeypatch: pytest.MonkeyPatch
    ) -> None:
        self.sm = sm
        self.github = GitHubUsers(logins={}, installations={}, permissions={})
        self.vaults = Vaults()
        self.fernet = build_multifernet((Fernet.generate_key().decode(),))
        self.fail_vault_write: Callable[[int], bool] = lambda _n: False
        self.vault_writes = 0
        self.transport = _Transport()
        self.transport.extra_handlers.append(self._vaults)

        async def edge(_self: Any, request: httpx.Request) -> httpx.Response:
            return await httpx.MockTransport(self.github._answer).handle_async_request(request)

        monkeypatch.setattr(httpx.AsyncHTTPTransport, "handle_async_request", edge)
        self.deps = plain_turn_deps(
            self.transport.client(),
            sm,
            membership_resolver=FixtureMembershipResolver("user-1"),
            fernet=self.fernet,
            agent_github_app=APP,
        )

    def _vaults(self, request: httpx.Request) -> httpx.Response:
        for method, path, handler in self.vaults.routes():
            match = re.fullmatch(path, request.url.path)
            if method == request.method and match:
                if method == "POST" and "/credentials" in path:
                    self.vault_writes += 1
                    if self.fail_vault_write(self.vault_writes):
                        error = {"type": "invalid_request_error", "message": "vault write refused"}
                        return httpx.Response(400, json={"type": "error", "error": error})
                return handler(request, match)
        raise NotHandled

    async def seed(self, grants: list[tuple[int, int, str]], *, working: int | None = None) -> None:
        async with self.sm.begin() as db:
            self.tenant = await make_tenant(db)
            self.account = await make_account(db, tenant=self.tenant)
            self.agent_id = derive_agent_uuid(tenant_id=self.tenant.id, ma_agent_id=_AGENT_ID)
            for installation, repo, _ in grants:
                self.connect(db, installation, repo)
            await db.flush()
            for installation in sorted({i for i, _, _ in grants}):
                await self.installation(db, installation)
            for _, repo, access in grants:
                self.grant(db, repo, access, working=repo == working)

    async def installation(self, db: AsyncSession, installation: int) -> None:
        await github_app_installations.upsert_github_app(
            db,
            installation_id=installation,
            account_id=installation,
            account_login=f"owner{installation}",
            account_type="Organization",
            repository_selection="selected",
            suspended_at=None,
        )

    def connect(self, db: AsyncSession, installation: int, repo: int) -> None:
        db.add(
            TenantGitHubRepo(
                tenant_id=self.tenant.id,
                repo_id=repo,
                owner_id=installation,
                installation_id=installation,
                repo_full_name=f"owner{installation}/repo{repo}",
                max_access="write",
                authorized_by_github_user_id=2,
                status="active",
                version=1,
            )
        )

    def grant(self, db: AsyncSession, repo: int, access: str, *, working: bool = False) -> None:
        db.add(
            AgentGitHubGrant(
                tenant_id=self.tenant.id,
                agent_id=self.agent_id,
                repo_id=repo,
                baseline_access=access,
                ceiling_access=access,
                mount_path=None,
                is_working_repo=working,
                granted_by_account_id=None,
            )
        )

    async def turn(self) -> PreparedTurn:
        got = await _prepare(
            self.deps,
            _admission(account=self.account),
            tenant=self.tenant,
            account=self.account,
            now=datetime.now(UTC),
        )
        assert isinstance(got, PreparedTurn), got
        return got

    async def snapshot(self) -> SessionSnapshot:
        row = await _live_row(self.sm, tenant=self.tenant, account=self.account)
        assert row is not None and row.effective_config is not None
        return row.effective_config

    async def rows(self, session_id: str) -> list[IssuedToken]:
        async with self.sm() as db:
            return [
                IssuedToken.model_validate(row)
                for row in await db.scalars(
                    select(GitHubIssuedToken)
                    .where(GitHubIssuedToken.session_id == session_id)
                    .order_by(GitHubIssuedToken.created_at)
                )
            ]

    async def current(self, session_id: str) -> list[IssuedToken]:
        return [
            row
            for row in await self.rows(session_id)
            if row.status == "delivered" and row.superseded_at is None
        ]

    async def due(self, session_id: str) -> tuple[tuple[int, ...], bool]:
        async with self.sm() as db:
            return (
                await session_installations_needing_rotation(db, session_id=session_id),
                await session_token_needs_rotation(db, session_id=session_id),
            )

    async def rotate(
        self,
        session_id: str,
        *,
        active_turn: bool = False,
        installation_ids: tuple[int, ...] = (),
        account_id: uuid.UUID | None = None,
        mcp: bool = False,
    ) -> None:
        if mcp:
            async with self.sm() as db:
                vault = await db.get(GitHubAppSessionVault, session_id)
                assert vault is not None
                vault_id, resource_ids = vault.vault_id, vault.repo_resource_ids or {}
        else:
            snapshot = await self.snapshot()
            vault_id, resource_ids = snapshot.vault_id, snapshot.repo_resource_ids
        assert vault_id is not None
        await rotate_live_app_tokens(
            self.deps.anthropic,
            self.sm,
            session_id=session_id,
            tenant_id=self.tenant.id,
            agent_id=self.agent_id,
            account_id=account_id or self.account.id,
            vault_id=vault_id,
            resource_ids=resource_ids,
            config=APP,
            fernet=self.fernet,
            active_turn=active_turn,
            installation_ids=installation_ids,
        )

    def secrets(self, *, vault_id: str | None = None) -> dict[str, str]:
        return {
            c["auth"]["secret_name"]: c["auth"]["secret_value"]
            for c in self.vaults.credentials.values()
            if c["auth"]["type"] == "environment_variable"
            and (vault_id is None or c["vault_id"] == vault_id)
        }

    async def switch(self, value: str) -> None:
        async with self.sm.begin() as db:
            await set_feature_value(
                db,
                tenant_id=self.tenant.id,
                target=FeatureTarget("workspace"),
                key="github_user_access",
                value=value,
                set_by=None,
                surface="cli",
            )


@pytest.fixture
def world(
    committing_sessionmaker: async_sessionmaker[AsyncSession], monkeypatch: pytest.MonkeyPatch
) -> World:
    return World(committing_sessionmaker, monkeypatch)


def seed_answer(db: AsyncSession, world: World, repo: int, level: str, now: datetime) -> None:
    db.add(
        GitHubAccountAccess(
            tenant_id=world.tenant.id,
            account_id=world.account.id,
            repo_id=repo,
            github_user_id=9001,
            level=level,
            checked_at=now,
            fresh_until=now + timedelta(minutes=60),
        )
    )
    db.add(
        GitHubRepoFacts(
            tenant_id=world.tenant.id,
            repo_id=repo,
            visibility="private",
            checked_at=now,
            fresh_until=now + timedelta(minutes=60),
        )
    )


async def set_level(world: World, repo: int, level: str) -> None:
    async with world.sm.begin() as db:
        await db.execute(delete(GitHubAccountAccess).where(GitHubAccountAccess.repo_id == repo))
        await db.execute(delete(GitHubRepoFacts).where(GitHubRepoFacts.repo_id == repo))
        seed_answer(db, world, repo, level, datetime.now(UTC))


async def link_person(world: World) -> None:
    async with world.sm.begin() as db:
        await external_ids.link(
            db,
            tenant_id=world.tenant.id,
            account_id=world.account.id,
            tie=ExternalId("github", "9001", "imported", label="account-one"),
        )


async def mcp_session(world: World) -> str:
    """The real creation path of an MCP agent chat: `app_session_unmapped`, no thread row."""
    admission = _admission(account=world.account)
    created = await create_session(
        world.deps.anthropic,
        agent=admission.agent,
        environment=admission.environment,
        account_id=world.account.id,
        tenant_id=world.tenant.id,
        agent_uuid=world.agent_id,
        session_factory=world.sm,
        fernet=world.fernet,
        agent_github_app=APP,
        app_session_unmapped=True,
        tool_safety=OPEN_TOOL_SAFETY,
    )
    async with world.sm() as db:
        vault = await db.get(GitHubAppSessionVault, created.id)
        assert vault is not None and vault.is_mcp and vault.account_id == world.account.id
        assert await db.scalar(select(func.count()).select_from(ThreadSession)) == 0
    return created.id


async def refresh_sessions(world: World, sm: async_sessionmaker[AsyncSession]) -> None:
    await scheduler._refresh_github_app_sessions(
        world.deps.anthropic,
        sm,
        settings=Settings.model_validate(
            {
                "database": DatabaseSettings(
                    url=PostgresDsn("postgresql+asyncpg://u:p@localhost/d")
                ),
                "github_app": APP,
            }
        ),
        fernet=world.fernet,
    )


async def scheduler_pass(world: World) -> list[tuple[int, tuple[int, ...], dict[str, str]]]:
    """One pass, access check due; returns the mints it made."""
    start = len(world.github.mints)
    await refresh_sessions(world, world.sm)
    assert scheduler._app_refresh_failures == {}, "no swallowed error"
    assert scheduler._last_app_access_checks, "the session was checked, not skipped"
    return world.github.mints[start:]


async def test_unscoped_session_detects_narrowing_and_renews_on_turn_start(world: World) -> None:
    await world.seed([(I1, R2, "write")])
    await link_person(world)
    await set_level(world, R2, "write")
    await world.switch("on")
    session_id = (await world.turn()).ma_session_id
    assert (await world.snapshot()).token_scopes == ()
    await set_level(world, R2, "read")

    assert await world.due(session_id) == ((I1,), True)
    assert (await world.turn()).ma_session_id == session_id
    assert [
        (row.repo_ids, row.permissions["contents"]) for row in await world.current(session_id)
    ] == [([R2], "read")]
    assert await world.due(session_id) == ((), False)


ONE = [(I1, R1, "write"), (I1, R2, "write")]
TWO = [*ONE, (I2, R3, "write")]


async def seed_person(
    world: World,
    grants: list[tuple[int, int, str]],
    *,
    levels: dict[int, str] | None = None,
    working: int | None = None,
    mode: str = "on",
) -> None:
    await world.seed(grants, working=working)
    await link_person(world)
    answers = {R2: "write"} if levels is None else levels
    now = datetime.now(UTC)
    async with world.sm.begin() as db:
        for _, repo_id, _ in grants:
            seed_answer(db, world, repo_id, answers.get(repo_id, "none"), now)
    await world.switch(mode)


def inventory(rows: list[IssuedToken]) -> list[tuple[int, int | None, tuple[int, ...], str]]:
    return sorted(
        (row.installation_id, row.chunk, tuple(sorted(row.repo_ids)), row.permissions["contents"])
        for row in rows
    )


@pytest.mark.parametrize(
    ("grants", "levels", "new_level", "expected"),
    [
        (ONE, {R2: "write"}, "none", []),
        (TWO, {R2: "write", R3: "write"}, "read", [(I2, None, (R3,), "write")]),
    ],
    ids=["private-repository-lost", "multi-installation-read-dropped"],
)
async def test_rotation_contracts_to_the_persons_reach(
    world: World, grants: Any, levels: Any, new_level: str, expected: Any
) -> None:
    await seed_person(world, grants, levels=levels)
    session_id = (await world.turn()).ma_session_id
    await set_level(world, R2, new_level)
    assert await world.due(session_id) == ((I1,), True)

    await world.rotate(session_id, installation_ids=(I1,))

    assert inventory(await world.current(session_id)) == expected
    assert (await world.due(session_id))[0] == ()


@pytest.mark.parametrize(
    ("grants", "levels", "gained_repo", "credentials"),
    [
        (ONE, {R2: "read"}, R2, {"GH_TOKEN"}),
        (TWO, {R2: "write"}, R3, {"GH_TOKEN"}),
        (ONE, {R1: "read", R2: "write"}, R1, {"GH_TOKEN", "GH_TOKEN_I771_0", "GH_TOKEN_I771_1"}),
    ],
    ids=["higher-level", "second-installation", "existing-read-group"],
)
async def test_gained_access_alone_does_not_trigger_rotation(
    world: World, grants: Any, levels: Any, gained_repo: int, credentials: set[str]
) -> None:
    await seed_person(world, grants, levels=levels)
    session_id = (await world.turn()).ma_session_id
    world.github.mints.clear()
    before = world.secrets()

    await set_level(world, gained_repo, "write")

    assert await world.due(session_id) == ((), False)
    assert {key for key in before if key.startswith("GH_TOKEN")} == credentials
    assert world.secrets() == before
    assert world.github.mints == []


@pytest.mark.parametrize("minutes", [40, 61])
async def test_previously_refused_unheld_repo_does_not_trigger_rotation(
    world: World, minutes: int
) -> None:
    await seed_person(world, ONE)
    session_id = (await world.turn()).ma_session_id
    snapshot = await world.snapshot()
    unavailable_since = datetime.now(UTC) - timedelta(minutes=minutes)
    snapshot = snapshot.model_copy(
        update={"unavailable_repos": (("https://github.com/owner771/repo101", unavailable_since),)}
    )
    async with world.sm.begin() as db:
        await db.execute(
            update(ThreadSession)
            .where(ThreadSession.ma_session_id == session_id)
            .values(effective_config=snapshot.model_dump(mode="json"))
        )
    await set_level(world, R1, "read")
    await set_level(world, R1, "write")

    [current] = await world.current(session_id)
    assert current.repo_ids == [R2] and current.expires_at > datetime.now(UTC)
    assert await world.due(session_id) == ((), False)


async def test_unheld_over_budget_installation_does_not_trigger_rotation(world: World) -> None:
    grants = [(number, number, "write") for number in range(1, 14)]
    await seed_person(world, grants, levels=dict.fromkeys(range(1, 14), "write"), working=1)
    session_id = (await world.turn()).ma_session_id
    assert {row.installation_id for row in await world.current(session_id)} == set(range(1, 13))
    assert await world.due(session_id) == ((), False)
    assert await world.due(session_id) == ((), False)


async def test_missing_answer_over_the_budget_displaces_one_installation_once(world: World) -> None:
    """Installation 13 is refused for its newest repository; without that answer it goes first."""
    grants = [*((number, number, "write") for number in range(1, 14)), (13, 14, "write")]
    await seed_person(world, grants, levels=dict.fromkeys(range(1, 15), "write"), working=1)
    now = datetime.now(UTC)
    async with world.sm.begin() as db:
        for repo in range(1, 15):
            age = 30 if repo == 13 else 20 - repo
            await db.execute(
                update(TenantGitHubRepo)
                .where(TenantGitHubRepo.repo_id == repo)
                .values(authorized_at=now - timedelta(days=age))
            )
    session_id = (await world.turn()).ma_session_id
    assert {row.installation_id for row in await world.current(session_id)} == {*range(1, 13)}
    assert await world.due(session_id) == ((), False)
    await lapse_answer(world, 14)
    start = len(world.github.mints)

    named: list[tuple[int, ...]] = []
    for _ in range(3):
        due, _ = await world.due(session_id)
        named.append(due)
        if due:
            await world.rotate(session_id, installation_ids=due)

    assert named == [(12,), (), ()]
    assert world.github.mints[start:] == []
    assert {row.installation_id for row in await world.current(session_id)} == {*range(1, 12)}


@pytest.mark.parametrize(
    ("grants", "status", "expected"),
    [
        (TWO, "delivered", ((), False)),
        (TWO, "stored", ((), False)),
        (ONE, "delivered", ((), False)),
    ],
    ids=["scoped-healthy", "scoped-undelivered", "unscoped-healthy"],
)
async def test_unsettled_reach_only_checks_token_status(
    world: World, grants: Any, status: str, expected: Any
) -> None:
    await seed_person(world, grants, levels={R2: "write", R3: "write"})
    session_id = (await world.turn()).ma_session_id
    async with world.sm.begin() as db:
        await db.execute(
            update(GitHubAccountAccess)
            .where(GitHubAccountAccess.repo_id == R2)
            .values(fresh_until=datetime.now(UTC) - timedelta(minutes=1))
        )
        await db.execute(
            update(GitHubIssuedToken)
            .where(
                GitHubIssuedToken.session_id == session_id, GitHubIssuedToken.installation_id == I1
            )
            .values(status=status)
        )

    assert await world.due(session_id) == expected


async def test_mcp_session_renews_a_lower_level(world: World) -> None:
    await seed_person(world, ONE)
    session_id = await mcp_session(world)
    await set_level(world, R2, "read")
    assert await world.due(session_id) == ((I1,), True)

    await world.rotate(session_id, mcp=True)

    assert inventory(await world.current(session_id)) == [(I1, None, (R2,), "read")]
    assert await world.due(session_id) == ((), False)


@pytest.mark.parametrize("mcp", [False, True], ids=["recorded-scopes", "mcp"])
async def test_surviving_installation_keeps_its_numbered_token(world: World, mcp: bool) -> None:
    await seed_person(world, TWO, levels={R2: "write", R3: "write"})
    world.github.refused_mints[I2] = 422
    session_id = await mcp_session(world) if mcp else (await world.turn()).ma_session_id
    assert inventory(await world.current(session_id)) == [(I1, 0, (R2,), "write")]
    assert {key for key in world.secrets() if key.startswith("GH_TOKEN")} == {"GH_TOKEN_I771_0"}
    assert await world.due(session_id) == ((), False)
    assert await world.due(session_id) == ((), False)


async def test_renewal_uses_session_person_and_audits_caller(world: World) -> None:
    await seed_person(world, ONE)
    session_id = (await world.turn()).ma_session_id
    other = await another_writer(world)
    world.github.mints.clear()

    await world.rotate(session_id, account_id=other.id)

    assert world.github.mints == [(I1, (R2,), dict(WRITE_PERMISSIONS))]
    assert inventory(await world.current(session_id)) == [(I1, None, (R2,), "write")]
    async with world.sm() as db:
        accounts = await db.scalars(
            select(SecurityAuditEvent.account_id)
            .where(SecurityAuditEvent.operation == "github_token_mint")
            .order_by(SecurityAuditEvent.occurred_at)
        )
        assert list(accounts) == [world.account.id, other.id]


@pytest.fixture
def fresh_scheduler() -> Iterator[None]:
    states = (
        scheduler._last_app_access_checks,
        scheduler._app_refresh_failures,
        scheduler._app_refresh_retired,
        scheduler._mcp_running_since,
    )
    for state in states:
        state.clear()
    yield
    for state in states:
        state.clear()


@pytest.mark.parametrize("route", ["turn", "scheduler"])
@pytest.mark.parametrize("extra", [0, 500], ids=["one-chunk", "two-chunks"])
async def test_missing_delivered_scope_is_restored(
    world: World, fresh_scheduler: None, route: str, extra: int
) -> None:
    extra_repos = range(1000, 1000 + extra)
    await seed_person(
        world,
        [(I1, R2, "write"), (I2, R3, "write"), *((I1, repo, "write") for repo in extra_repos)],
        levels=dict.fromkeys((R2, R3, *extra_repos), "write"),
    )
    session_id = (await world.turn()).ma_session_id
    snapshot = await world.snapshot()
    assert len(snapshot.token_scopes) == (3 if extra else 2)
    async with world.sm.begin() as db:
        token_id = await db.scalar(
            select(GitHubIssuedToken.token_id)
            .where(
                GitHubIssuedToken.session_id == session_id, GitHubIssuedToken.installation_id == I1
            )
            .order_by(GitHubIssuedToken.created_at)
        )
        assert token_id is not None
        await github_issued_tokens.mark_revoked(db, token_id=token_id)
    assert await world.due(session_id) == ((I1,), True)
    if route == "turn":
        assert (await world.turn()).ma_session_id == session_id
    else:
        await scheduler_pass(world)

    current = await world.current(session_id)
    assert {row.installation_id for row in current} == {I1, I2}
    assert sorted(len(row.repo_ids) for row in current) == ([1, 1, 500] if extra else [1, 1])
    assert await world.due(session_id) == ((), False)


async def another_writer(world: World) -> AccountRow:
    now = datetime.now(UTC)
    async with world.sm.begin() as db:
        other = await make_account(db, tenant=world.tenant)
        await db.execute(update(Account).where(Account.id == other.id).values(role="admin"))
        await external_ids.link(
            db,
            tenant_id=world.tenant.id,
            account_id=other.id,
            tie=ExternalId("github", "9002", "imported", label="account-two"),
        )
        for repo_id in (R1, R2, R3):
            db.add(
                GitHubAccountAccess(
                    tenant_id=world.tenant.id,
                    account_id=other.id,
                    repo_id=repo_id,
                    github_user_id=9002,
                    level="write",
                    checked_at=now,
                    fresh_until=now + timedelta(minutes=60),
                )
            )
    return other


async def shared_account(world: World, db: AsyncSession) -> uuid.UUID:
    slot = shared_slot(world.tenant.id, "discord", "shared-room", "shared-thread")
    owner = shared_owner(slot)
    db.add(
        ProviderBindingSlot(
            binding_id=str(owner),
            generation=1,
            tenant_id=world.tenant.id,
            platform="discord",
            channel_id="shared-room",
            thread_id="shared-thread",
            account_id=None,
        )
    )
    return owner


@pytest.mark.parametrize("with_vault", [False, True])
@pytest.mark.parametrize("owner", ["person", "shared", "null", "conflict", "same", "dead"])
async def test_live_thread_is_authoritative(world: World, owner: str, with_vault: bool) -> None:
    await world.seed([(I1, R2, "write")])
    async with world.sm.begin() as db:
        other = await make_account(db, tenant=world.tenant)
        shared = await shared_account(world, db) if owner == "shared" else None
        account_id = {"null": None, "shared": shared}.get(owner, world.account.id)
        db.add(
            ThreadSession(
                tenant_id=world.tenant.id,
                platform="discord",
                thread_id="thread-one",
                account_id=account_id,
                ma_session_id="session-one",
                status="dead" if owner == "dead" else "live",
            )
        )
        if owner in {"conflict", "same"}:
            db.add(
                ThreadSession(
                    tenant_id=world.tenant.id,
                    platform="discord",
                    thread_id="thread-two",
                    account_id=other.id if owner == "conflict" else world.account.id,
                    ma_session_id="session-one",
                )
            )
        if with_vault:
            db.add(
                GitHubAppSessionVault(
                    tenant_id=world.tenant.id,
                    session_id="session-one",
                    vault_id="vault-one",
                    is_unmapped=True,
                    is_mcp=True,
                    account_id=other.id,
                )
            )
    expected = {
        "person": world.account.id,
        "shared": NoPerson.SHARED_CONVERSATION,
        "null": NoPerson.NO_ACCOUNT,
        "conflict": NoPerson.NO_ACCOUNT,
        "same": world.account.id,
        "dead": other.id if with_vault else NoPerson.NO_ACCOUNT,
    }
    async with world.sm() as db:
        assert await session_asker(db, "session-one") == expected[owner]


@pytest.mark.parametrize(
    "source", ["mcp-vault", "router", "newer-router", "closed-stamp", "open-stamp", "none"]
)
async def test_session_person_without_live_thread(world: World, source: str) -> None:
    await seed_person(world, ONE)
    if source == "mcp-vault":
        session_id = await mcp_session(world)
        async with world.sm() as db:
            assert await session_asker(db, session_id) == world.account.id
        return

    session_id = "session-without-thread"
    expected_account = world.account.id
    now = datetime.now(UTC)
    async with world.sm.begin() as db:
        if source != "none":
            bound_id = None if source.endswith("-stamp") else session_id
            older, _ = await github_router_sessions.create(
                db,
                tenant_id=world.tenant.id,
                agent_id=world.agent_id,
                account_id=world.account.id,
                expires_at=now + timedelta(hours=1),
                ma_session_id=bound_id,
            )
            if source == "newer-router":
                other = await make_account(db, tenant=world.tenant)
                expected_account = other.id
                await db.execute(
                    update(GitHubRouterSession)
                    .where(GitHubRouterSession.id == older.id)
                    .values(created_at=now - timedelta(minutes=5))
                )
                await github_router_sessions.create(
                    db,
                    tenant_id=world.tenant.id,
                    agent_id=world.agent_id,
                    account_id=other.id,
                    expires_at=now + timedelta(hours=1),
                    ma_session_id=session_id,
                )
            if source.endswith("-stamp"):
                token = await github_issued_tokens.create_pending(
                    db,
                    tenant_id=world.tenant.id,
                    agent_id=world.agent_id,
                    session_id=session_id,
                    installation_id=I1,
                    repo_ids=[R2],
                    permissions=dict(WRITE_PERMISSIONS),
                    grant_versions={"grant:102": 1, "authorization:102": 1},
                    expires_at=now + timedelta(minutes=55),
                    router_session_id=older.id,
                )
                await github_issued_tokens.store_token(
                    db, token_id=token.token_id, token="fixture", fernet=world.fernet
                )
                if source == "closed-stamp":
                    await github_router_sessions.close_local(db, router_session_id=older.id)

    async with world.sm() as db:
        if source in {"none", "closed-stamp"}:
            assert await session_asker(db, session_id) is NoPerson.NO_ACCOUNT
        else:
            assert await session_asker(db, session_id) == expected_account


@pytest.mark.parametrize("mode", ["off", "shadow"])
@pytest.mark.parametrize("owner", ["person", "admin", "unlinked", "shared"])
@pytest.mark.parametrize("scoped", [False, True], ids=["unscoped", "scoped"])
@pytest.mark.parametrize("change", ["none", "removed", "stale", "stored", "pruned"])
async def test_inactive_modes_keep_existing_checks(
    world: World, mode: str, owner: str, scoped: bool, change: str
) -> None:
    grants = [(I1, R2, "write"), (I2, R3, "write")] if scoped else [(I1, R2, "write")]
    await seed_person(world, grants, mode=mode)
    session_id = (await world.turn()).ma_session_id
    async with world.sm.begin() as db:
        if owner != "person":
            if owner == "shared":
                account_id = await shared_account(world, db)
            elif owner == "admin":
                account_id = (await another_writer(world)).id
            else:
                account_id = (await make_account(db, tenant=world.tenant)).id
            await db.execute(
                update(ThreadSession)
                .where(ThreadSession.ma_session_id == session_id)
                .values(account_id=account_id)
            )
        i1_token = (GitHubIssuedToken.session_id == session_id) & (
            GitHubIssuedToken.installation_id == I1
        )
        if change == "removed":
            await db.execute(delete(AgentGitHubGrant).where(AgentGitHubGrant.repo_id == R2))
        elif change == "stale":
            await db.execute(
                update(AgentGitHubGrant).where(AgentGitHubGrant.repo_id == R2).values(version=2)
            )
        elif change == "stored":
            await db.execute(update(GitHubIssuedToken).where(i1_token).values(status="stored"))
        elif change == "pruned":
            await db.execute(
                delete(GitHubIssuedToken).where(GitHubIssuedToken.session_id == session_id)
            )
    if change == "none":
        assert await world.due(session_id) == ((), False)
    elif change == "pruned":
        assert await world.due(session_id) == (((I1, I2) if scoped else ()), True)
    else:
        assert await world.due(session_id) == ((I1,), True)


async def fail_vault_write_after(world: World, session_id: str, offset: int) -> None:
    before = world.secrets()
    refuse_at = world.vault_writes + offset
    world.fail_vault_write = lambda number: number == refuse_at
    try:
        with pytest.raises(BadRequestError, match="vault write refused"):
            await world.rotate(session_id, active_turn=True)
    finally:
        world.fail_vault_write = lambda _number: False
    assert world.secrets() == before


@pytest.mark.parametrize("unrecorded", [False, True], ids=["recorded", "unrecorded"])
async def test_retained_wider_token_is_made_due_after_successful_rotation(
    world: World, unrecorded: bool
) -> None:
    grants = [*TWO, (I3, R9, "write")] if unrecorded else TWO
    await seed_person(
        world, grants, levels={R2: "write", R3: "write"}, working=R2 if unrecorded else None
    )
    session_id = (await world.turn()).ma_session_id
    assert inventory(await world.current(session_id)) == [
        (I1, 0, (R2,), "write"),
        (I2, 0, (R3,), "write"),
    ]
    gained_repo = R9 if unrecorded else R1
    await set_level(world, gained_repo, "write")
    await fail_vault_write_after(world, session_id, 4 if unrecorded else 2)
    [kept] = [
        row
        for row in await world.rows(session_id)
        if row.superseded_at is not None and gained_repo in row.repo_ids
    ]
    assert kept.status == "delivered"
    assert kept.revoke_after is not None and kept.revoke_after > datetime.now(UTC)
    await set_level(world, gained_repo, "none")

    if unrecorded:
        assert await world.due(session_id) == ((I1, I2, I3), True)
        assert (await world.turn()).ma_session_id == session_id
    else:
        assert await world.due(session_id) == ((I1,), True)
        await fail_vault_write_after(world, session_id, 2)
        assert await world.due(session_id) == ((I1,), True)
        await world.rotate(session_id)

    [after] = [row for row in await world.rows(session_id) if row.token_id == kept.token_id]
    assert after.revoke_after is not None and after.revoke_after <= datetime.now(UTC)
    assert await world.due(session_id) == ((), False)


async def lapse_visibility(world: World, repo: int) -> None:
    async with world.sm.begin() as db:
        await db.execute(
            update(GitHubRepoFacts)
            .where(GitHubRepoFacts.repo_id == repo)
            .values(fresh_until=datetime.now(UTC) - timedelta(minutes=1))
        )


@pytest.mark.parametrize("unrecorded", [False, True], ids=["recorded", "unrecorded"])
@pytest.mark.parametrize("route", ["turn", "scheduler"])
async def test_retained_lost_access_is_made_due_while_another_answer_is_missing(
    world: World, fresh_scheduler: None, route: str, unrecorded: bool
) -> None:
    grants = [*TWO, (I3, R9, "write")] if unrecorded else TWO
    await seed_person(
        world, grants, levels={R2: "write", R3: "write"}, working=R2 if unrecorded else None
    )
    session_id = (await world.turn()).ma_session_id
    gained_repo = R9 if unrecorded else R1
    await set_level(world, gained_repo, "write")
    await fail_vault_write_after(world, session_id, 4 if unrecorded else 2)
    [kept] = [
        row
        for row in await world.rows(session_id)
        if row.superseded_at is not None and gained_repo in row.repo_ids
    ]
    assert kept.revoke_after is not None and kept.revoke_after > datetime.now(UTC)
    await set_level(world, gained_repo, "none")
    await lapse_visibility(world, R3)

    named = (I1, I2, I3) if unrecorded else (I1,)
    assert await world.due(session_id) == (named, True)
    await fail_vault_write_after(world, session_id, 2)
    assert await world.due(session_id) == (named, True)
    start = len(world.github.mints)
    if route == "turn":
        assert (await world.turn()).ma_session_id == session_id
    else:
        await scheduler_pass(world)

    whole = [(I1, (R2,), dict(WRITE_PERMISSIONS)), (I2, (R3,), dict(WRITE_PERMISSIONS))]
    assert world.github.mints[start:] == (
        whole[:1] if route == "turn" and not unrecorded else whole
    )
    [after] = [row for row in await world.rows(session_id) if row.token_id == kept.token_id]
    assert after.revoke_after is not None and after.revoke_after <= datetime.now(UTC)
    assert inventory(await world.current(session_id)) == [
        (I1, 0, (R2,), "write"),
        (I2, 0, (R3,), "write"),
    ]
    assert await world.due(session_id) == ((), False)


@pytest.mark.parametrize(
    ("lost_repo", "settled", "minted", "held", "second_credential"),
    [
        (R4, True, [(I1, (R2,)), (I2, (R3,))], [(I1, R2), (I2, R3), (I3, R9)], "token-772-5"),
        (R3, True, [(I1, (R2,))], [(I1, R2), (I3, R9)], None),
        (R3, False, [(I1, (R2,))], [(I1, R2), (I3, R9)], None),
    ],
    ids=["repository-lost", "installation-lost", "unsettled"],
)
async def test_partial_rotation_drops_retained_access_lost_since_the_check(
    world: World,
    lost_repo: int,
    settled: bool,
    minted: list[tuple[int, tuple[int, ...]]],
    held: list[tuple[int, int]],
    second_credential: str | None,
) -> None:
    repos = [(I1, R2), (I2, R3), (I3, R9), *([(I2, R4)] if lost_repo == R4 else [])]
    await seed_person(
        world,
        [(installation, repo, "write") for installation, repo in repos],
        levels={repo: "write" for _, repo in repos},
    )
    session_id = (await world.turn()).ma_session_id
    [first] = [row for row in await world.current(session_id) if row.installation_id == I1]
    async with world.sm.begin() as db:
        await github_issued_tokens.mark_revoked(db, token_id=first.token_id)
    assert await world.due(session_id) == ((I1,), True)
    [second] = [row for row in await world.current(session_id) if row.installation_id == I2]
    start = len(world.github.mints)

    await set_level(world, lost_repo, "none")
    if not settled:
        await lapse_visibility(world, R9)
    await world.rotate(session_id, installation_ids=(I1,))

    assert world.github.mints[start:] == [
        (installation, repo_ids, dict(WRITE_PERMISSIONS)) for installation, repo_ids in minted
    ]
    assert inventory(await world.current(session_id)) == [
        (installation, 0, (repo,), "write") for installation, repo in held
    ]
    secrets = world.secrets()
    assert secrets.get("GH_TOKEN_I772_0") == second_credential
    assert secrets["GH_TOKEN_I773_0"] == "token-773-3"
    [after] = [row for row in await world.rows(session_id) if row.token_id == second.token_id]
    assert after.revoke_after is not None and after.revoke_after <= datetime.now(UTC)
    assert await world.due(session_id) == ((), False)


@pytest.mark.parametrize("mode", ["off", "shadow"])
async def test_partial_rotation_keeps_other_tokens_when_the_switch_is_not_on(
    world: World, mode: str
) -> None:
    numbers = range(1, 13)
    await seed_person(
        world,
        [(number, number, "write") for number in numbers],
        levels=dict.fromkeys(numbers, "write"),
        working=1,
        mode=mode,
    )
    session_id = (await world.turn()).ma_session_id
    before = {row.installation_id: row.token_id for row in await world.current(session_id)}
    assert set(before) == set(numbers)
    # A repository the workspace connected earlier is granted: installation 12
    # no longer fits the budget, so its held token is wider than the agent's rows.
    async with world.sm.begin() as db:
        world.connect(db, 13, 13)
        await db.flush()
        await db.execute(
            update(TenantGitHubRepo)
            .where(TenantGitHubRepo.repo_id == 13)
            .values(authorized_at=datetime.now(UTC) - timedelta(days=1))
        )
        await world.installation(db, 13)
        world.grant(db, 13, "write")
    async with world.sm() as db:
        reach = await request_repositories(
            db, tenant_id=world.tenant.id, agent_id=world.agent_id, asker=world.account.id
        )
    admissible, _ = admissible_grant_rows(reach.rows)
    assert {repo.installation_id for _, repo, _ in admissible} == {*range(1, 12), 13}
    await set_level(world, 2, "none")
    start = len(world.github.mints)

    await world.rotate(session_id, installation_ids=(1,))

    assert world.github.mints[start:] == [(1, (1,), dict(WRITE_PERMISSIONS))]
    after = {row.installation_id: row.token_id for row in await world.current(session_id)}
    assert set(after) == set(numbers)
    assert {number for number in numbers if after[number] != before[number]} == {1}


async def interrupt_before_recording(world: World, session_id: str, installation: int) -> None:
    """Renew one installation; the process stops after delivery, before the snapshot is written."""

    def stop(
        _connection: Any, _cursor: Any, statement: str, _values: Any, _context: Any, _many: bool
    ) -> None:
        if statement.startswith("UPDATE thread_sessions"):
            raise asyncio.CancelledError("process stopped")

    engine = world.sm.kw["bind"].sync_engine
    event.listen(engine, "before_cursor_execute", stop)
    try:
        with pytest.raises(asyncio.CancelledError, match="process stopped"):
            await world.rotate(session_id, installation_ids=(installation,))
    finally:
        event.remove(engine, "before_cursor_execute", stop)


@pytest.mark.parametrize("lost", ["answer", "answer-while-unsettled", "grant-while-unsettled"])
@pytest.mark.parametrize("route", ["turn", "scheduler"])
async def test_unrecorded_current_token_is_dropped_after_an_interrupted_renewal(
    world: World, fresh_scheduler: None, route: str, lost: str
) -> None:
    await seed_person(
        world,
        [(I1, R2, "write"), (I2, R3, "write"), (I3, R9, "write")],
        levels={R2: "write", R3: "write"},
    )
    session_id = (await world.turn()).ma_session_id
    await set_level(world, R9, "write")
    await interrupt_before_recording(world, session_id, I3)
    snapshot = await world.snapshot()
    assert [scope[:3] for scope in snapshot.token_scopes] == [(I1, 0, (R2,)), (I2, 0, (R3,))]
    [extra] = [row for row in await world.current(session_id) if row.installation_id == I3]
    if lost != "grant-while-unsettled":
        await set_level(world, R9, "none")
        if lost == "answer-while-unsettled":
            await lapse_visibility(world, R3)
    else:
        async with world.sm.begin() as db:
            await db.execute(delete(AgentGitHubGrant).where(AgentGitHubGrant.repo_id == R9))
        await lapse_visibility(world, R3)

    assert await world.due(session_id) == ((I1, I2, I3), True)
    decision = decide_session_compatibility(
        recorded=snapshot,
        desired=snapshot,
        capabilities=MaCapabilities(),
        now=datetime.now(UTC),
        force_app_token_rotation=True,
        forced_app_installation_ids=(I1, I2, I3),
    )
    assert isinstance(decision, UpdateInPlace)
    assert [op.installation_ids for op in decision.ops if isinstance(op, RotateAppTokens)] == [
        (I1, I2)
    ]
    start = len(world.github.mints)
    if route == "turn":
        turn = await world.turn()
        assert (turn.ma_session_id, turn.continuity.applied) == (session_id, ("repo_token_age",))
    else:
        await scheduler_pass(world)

    minted = [(I1, (R2,), dict(WRITE_PERMISSIONS)), (I2, (R3,), dict(WRITE_PERMISSIONS))]
    assert world.github.mints[start:] == minted
    assert inventory(await world.current(session_id)) == [
        (I1, 0, (R2,), "write"),
        (I2, 0, (R3,), "write"),
    ]
    assert {key for key in world.secrets() if key.startswith("GH_TOKEN")} == {
        "GH_TOKEN_I771_0",
        "GH_TOKEN_I772_0",
    }
    [after] = [row for row in await world.rows(session_id) if row.token_id == extra.token_id]
    assert after.status == "delivered" and after.superseded_at is not None
    assert after.revoke_after is not None and after.revoke_after <= datetime.now(UTC)
    assert await world.due(session_id) == ((), False)
    assert (await world.turn()).ma_session_id == session_id
    assert await world.due(session_id) == ((), False)
    assert world.github.mints[start:] == minted


EXTRA = range(1000, 1500)


async def undelivered_first_chunk(world: World, *, mode: str, at: str) -> str:
    """GitHub refuses I3's second chunk and the first chunk's revocation fails."""
    repos = [(I1, R2), (I2, R3), (I3, R9), *((I3, repo) for repo in EXTRA)]
    held = [R2, R3] if at == "renewal" else [repo for _, repo in repos]
    await seed_person(
        world,
        [(installation, repo, "write") for installation, repo in repos],
        levels=dict.fromkeys(held, "write"),
        mode=mode,
    )
    session_id = (await world.turn()).ma_session_id if at == "renewal" else ""
    async with world.sm.begin() as db:
        await db.execute(update(GitHubAccountAccess).values(level="write"))
    world.github.refused_repositories[EXTRA[-1]] = 422
    world.github.failed_paths.add("/installation/token")
    if at == "renewal":
        await world.rotate(session_id, installation_ids=(I3,))
    else:
        session_id = (await world.turn()).ma_session_id
    world.github.failed_paths.clear()
    [row] = [row for row in await world.rows(session_id) if row.status == "stored"]
    assert (row.installation_id, row.chunk, len(row.repo_ids)) == (I3, 0, 500)
    assert row.superseded_at is None and row.revoke_after is None
    assert [scope[:3] for scope in (await world.snapshot()).token_scopes] == [
        (I1, 0, (R2,)),
        (I2, 0, (R3,)),
    ]
    assert {key for key in world.secrets() if key.startswith("GH_TOKEN")} == {
        "GH_TOKEN_I771_0",
        "GH_TOKEN_I772_0",
    }
    return session_id


@pytest.mark.parametrize("at", ["renewal", "creation"])
async def test_token_never_handed_over_starts_no_renewal(
    world: World, fresh_scheduler: None, at: str
) -> None:
    session_id = await undelivered_first_chunk(world, mode="on", at=at)
    start = len(world.github.mints)

    assert await world.due(session_id) == ((), False)
    snapshot = await world.snapshot()
    assert (
        decide_session_compatibility(
            recorded=snapshot,
            desired=snapshot,
            capabilities=MaCapabilities(),
            now=datetime.now(UTC),
        )
        == ReuseAsIs()
    )
    turn = await world.turn()
    assert (turn.ma_session_id, turn.continuity.applied) == (session_id, ())
    assert await scheduler_pass(world) == []
    assert world.github.mints[start:] == []

    await world.rotate(session_id, installation_ids=(I1, I2))
    assert world.github.mints[start:] == [
        (I1, (R2,), dict(WRITE_PERMISSIONS)),
        (I2, (R3,), dict(WRITE_PERMISSIONS)),
    ]
    [row] = [row for row in await world.rows(session_id) if row.status == "stored"]
    assert (row.installation_id, row.superseded_at, row.revoke_after) == (I3, None, None)
    assert await world.due(session_id) == ((), False)


async def test_only_an_undelivered_token_left_still_renews(world: World) -> None:
    session_id = await undelivered_first_chunk(world, mode="on", at="renewal")
    async with world.sm.begin() as db:
        for row in await world.current(session_id):
            await github_issued_tokens.mark_revoked(db, token_id=row.token_id)
    assert await world.due(session_id) == ((I1, I2), True)
    await lapse_visibility(world, R3)
    assert await world.due(session_id) == ((), True)
    start = len(world.github.mints)

    assert (await world.turn()).ma_session_id == session_id

    assert world.github.mints[start:] == [
        (I1, (R2,), dict(WRITE_PERMISSIONS)),
        (I2, (R3,), dict(WRITE_PERMISSIONS)),
    ]
    assert await world.due(session_id) == ((), False)


@pytest.mark.parametrize("mode", ["off", "shadow"])
async def test_undelivered_token_keeps_its_name_when_the_switch_is_not_on(
    world: World, mode: str
) -> None:
    session_id = await undelivered_first_chunk(world, mode=mode, at="creation")
    start = len(world.github.mints)
    for _ in range(2):
        assert await world.due(session_id) == ((I3,), True)
        turn = await world.turn()
        assert (turn.ma_session_id, turn.continuity.applied) == (session_id, ())
    assert world.github.mints[start:] == []


async def test_session_asker_reads_only_its_own_workspaces_shared_threads(world: World) -> None:
    await seed_person(world, ONE)
    session_id = (await world.turn()).ma_session_id
    read: list[tuple[str, Any]] = []

    def record(
        _connection: Any, _cursor: Any, statement: str, values: Any, _context: Any, _many: bool
    ) -> None:
        if "FROM provider_binding_slot" in statement:
            read.append((statement.split("WHERE")[1], values))

    engine = world.sm.kw["bind"].sync_engine
    event.listen(engine, "before_cursor_execute", record)
    try:
        async with world.sm() as db:
            assert await session_asker(db, session_id) == world.account.id
    finally:
        event.remove(engine, "before_cursor_execute", record)

    [(condition, values)] = read
    assert "provider_binding_slot.tenant_id = " in condition
    assert tuple(values) == (world.tenant.id,)


async def test_equal_retained_token_is_left_alone_when_its_answer_lapses(world: World) -> None:
    await seed_person(world, TWO, levels={R2: "write", R3: "write"})
    session_id = (await world.turn()).ma_session_id
    await world.rotate(session_id)
    async with world.sm.begin() as db:
        await db.execute(
            update(GitHubAccountAccess)
            .where(GitHubAccountAccess.repo_id == R2)
            .values(fresh_until=datetime.now(UTC) - timedelta(minutes=1))
        )
    held = inventory(await world.current(session_id))
    start = len(world.github.mints)

    for _ in range(3):
        assert await world.due(session_id) == ((), False)

    assert world.github.mints[start:] == []
    assert held == [(I1, 0, (R2,), "write"), (I2, 0, (R3,), "write")]


async def move_second_repo(world: World) -> None:
    """GitHub moves R2 from the first installation to the second, still at write."""
    now = datetime.now(UTC)
    async with world.sm.begin() as db:
        await acquire_github_locks(db, tenant_id=world.tenant.id, grants=True, workspace="share")
        await write_repo_confirmation(
            db,
            tenant_id=world.tenant.id,
            scope_agent_id=None,
            repo=RepoConfirmation(
                repo_id=R2,
                owner_id=I2,
                installation_id=I2,
                full_name="owner772/repo102",
                max_access="write",
            ),
            github_user_id=2,
            account_id=world.account.id,
            max_access="write",
            now=now,
        )
        await db.flush()
        for installation in (I1, I2):
            await world.installation(db, installation)


@pytest.mark.parametrize("settled", [False, True], ids=["unsettled", "settled"])
@pytest.mark.parametrize(
    ("levels", "minted"),
    [
        ({R2: "write", R3: "write"}, [(I2, (R2, R3))]),
        ({R1: "write", R2: "write", R3: "write"}, [(I1, (R1,)), (I2, (R2, R3))]),
    ],
    ids=["one-installation-left", "two-installations-left"],
)
async def test_repository_moved_between_installations_is_renewed_once(
    world: World, settled: bool, levels: Any, minted: list[tuple[int, tuple[int, ...]]]
) -> None:
    await seed_person(world, TWO, levels=levels)
    session_id = (await world.turn()).ma_session_id
    await move_second_repo(world)
    if not settled:
        await lapse_visibility(world, R3)
    assert await world.due(session_id) == ((I1,), True)
    start = len(world.github.mints)

    await world.rotate(session_id)

    assert world.github.mints[start:] == [
        (installation, repo_ids, dict(WRITE_PERMISSIONS)) for installation, repo_ids in minted
    ]
    assert await world.due(session_id) == ((), False)


@pytest.mark.parametrize("mcp", [False, True], ids=["mapped", "mcp"])
async def test_scheduler_narrows_a_known_loss_while_another_answer_is_missing(
    world: World, fresh_scheduler: None, mcp: bool
) -> None:
    await seed_person(world, TWO, levels={R2: "write", R3: "write"})
    session_id = await mcp_session(world) if mcp else (await world.turn()).ma_session_id
    await set_level(world, R2, "none")
    await lapse_visibility(world, R3)
    assert await world.due(session_id) == ((I1,), True)

    assert await scheduler_pass(world) == [(I2, (R3,), dict(WRITE_PERMISSIONS))]
    assert inventory(await world.current(session_id)) == [(I2, None, (R3,), "write")]
    assert await world.due(session_id) == ((), False)


THREE = [(I1, R2, "write"), (I2, R3, "write"), (I3, R9, "write")]
RENEWAL_STARTS = "FROM github_router_sessions"
READS_TOKENS = (
    "FROM github_issued_tokens WHERE github_issued_tokens.session_id = $1::VARCHAR "
    "AND github_issued_tokens.status IN ($2::VARCHAR, $3::VARCHAR)"
)


@contextmanager
def before_statement(
    world: World,
    statements: list[str],
    action: Callable[[async_sessionmaker[AsyncSession]], Awaitable[None]],
) -> Iterator[None]:
    """Another process acts just before the last of these statements, seen in this order."""
    left = list(statements)
    engine = world.sm.kw["bind"]

    async def act() -> None:
        other = sibling_nullpool_engine(engine)
        try:
            await action(async_sessionmaker(other, expire_on_commit=False))
        finally:
            await other.dispose()

    def watch(
        _connection: Any, _cursor: Any, statement: str, _values: Any, _context: Any, _many: bool
    ) -> None:
        if left and left[0] in " ".join(statement.split()):
            left.pop(0)
            if not left:
                await_only(act())

    event.listen(engine.sync_engine, "before_cursor_execute", watch)
    try:
        yield
        assert left == [], "the other process acted"
    finally:
        event.remove(engine.sync_engine, "before_cursor_execute", watch)


async def lapse_answer(world: World, repo: int) -> None:
    async with world.sm.begin() as db:
        await db.execute(
            update(GitHubAccountAccess)
            .where(GitHubAccountAccess.repo_id == repo)
            .values(fresh_until=datetime.now(UTC) - timedelta(minutes=1))
        )


async def three_with_first_revoked(world: World, *, working: int | None = None) -> str:
    """Three installations; only the first one's token is due."""
    await seed_person(world, THREE, levels={R2: "write", R3: "write", R9: "write"}, working=working)
    session_id = (await world.turn()).ma_session_id
    [first] = [row for row in await world.current(session_id) if row.installation_id == I1]
    async with world.sm.begin() as db:
        await github_issued_tokens.mark_revoked(db, token_id=first.token_id)
    assert await world.due(session_id) == ((I1,), True)
    return session_id


@pytest.mark.parametrize("answer", ["missing", "known-lost"])
async def test_moved_repository_is_not_renewed_again_when_its_answer_lapses(
    world: World, answer: str
) -> None:
    await seed_person(world, TWO, levels={R1: "write", R2: "write", R3: "write"})
    session_id = (await world.turn()).ma_session_id
    await move_second_repo(world)
    await world.rotate(session_id)
    assert inventory(await world.current(session_id)) == [
        (I1, 0, (R1,), "write"),
        (I2, 0, (R2, R3), "write"),
    ]
    assert await world.due(session_id) == ((), False)
    await (lapse_answer(world, R2) if answer == "missing" else set_level(world, R2, "none"))
    start = len(world.github.mints)

    named: list[tuple[int, ...]] = []
    for _ in range(3):
        due, _ = await world.due(session_id)
        named.append(due)
        if due:
            await world.rotate(session_id, installation_ids=due)

    write = dict(WRITE_PERMISSIONS)
    assert (named, world.github.mints[start:]) == (
        ([(), (), ()], [])
        if answer == "missing"
        else ([(I1, I2), (), ()], [(I1, (R1,), write), (I2, (R3,), write)])
    )


async def lose_third_repo_grant(sm: async_sessionmaker[AsyncSession]) -> None:
    async with sm.begin() as db:
        await db.execute(delete(AgentGitHubGrant).where(AgentGitHubGrant.repo_id == R3))


async def assert_only_the_second_installation_went(world: World, session_id: str) -> None:
    assert [scope[:3] for scope in (await world.snapshot()).token_scopes] == [
        (I1, 0, (R2,)),
        (I3, 0, (R9,)),
    ]
    assert inventory(await world.current(session_id)) == [
        (I1, 0, (R2,), "write"),
        (I3, 0, (R9,), "write"),
    ]
    assert world.secrets() == {"GH_TOKEN_I771_0": "token-771-4", "GH_TOKEN_I773_0": "token-773-3"}
    assert await world.due(session_id) == ((), False)
    assert await scheduler_pass(world) == []
    assert [mint[0] for mint in world.github.mints] == [I1, I2, I3, I1]


async def test_token_revoked_during_a_partial_renewal_is_not_kept(
    world: World, fresh_scheduler: None
) -> None:
    session_id = await three_with_first_revoked(world)

    async def sweep(sm: async_sessionmaker[AsyncSession]) -> None:
        await scheduler._sweep_github_app_tokens(sm, fernet=world.fernet)

    # The renewal alone: a turn holds the session's fence, so the sweep waits for it.
    with (
        before_statement(world, [RENEWAL_STARTS], lose_third_repo_grant),
        before_statement(world, [RENEWAL_STARTS, READS_TOKENS, READS_TOKENS], sweep),
    ):
        await world.rotate(session_id, installation_ids=(I1,))

    assert world.github.mints[3:] == [(I1, (R2,), dict(WRITE_PERMISSIONS))]
    await assert_only_the_second_installation_went(world, session_id)


async def routed(world: World, session_id: str) -> uuid.UUID:
    """Attach the session's tokens to a router session."""
    async with world.sm.begin() as db:
        record, _ = await github_router_sessions.create(
            db,
            tenant_id=world.tenant.id,
            agent_id=world.agent_id,
            account_id=world.account.id,
            expires_at=datetime.now(UTC) + timedelta(hours=1),
            ma_session_id=session_id,
        )
        await db.execute(
            update(GitHubIssuedToken)
            .where(GitHubIssuedToken.session_id == session_id)
            .values(router_session_id=record.id)
        )
    return record.id


@contextmanager
def overlapping(
    first: AsyncEngine,
    pause_at: list[str],
    second: AsyncEngine,
    monkeypatch: pytest.MonkeyPatch,
    start: Callable[[], Awaitable[Any]],
    started: list[asyncio.Future[Any]],
) -> Iterator[None]:
    """Pause `first` at a statement until the second attempt to acquire the session lock."""
    left = list(pause_at)
    waiting = asyncio.Event()
    attempts: list[str] = []

    def pause(
        _connection: Any, _cursor: Any, statement: str, _values: Any, _context: Any, _many: bool
    ) -> None:
        if left and left[0] in " ".join(statement.split()):
            left.pop(0)
            if not left:
                await_only(run_second())

    async def run_second() -> None:
        started.append(asyncio.ensure_future(start()))
        second_attempt = asyncio.create_task(waiting.wait())
        await asyncio.wait({started[0], second_attempt}, return_when=asyncio.FIRST_COMPLETED)
        second_attempt.cancel()
        assert waiting.is_set() and not started[0].done()

    def fence(
        _connection: Any, _cursor: Any, _statement: str, values: Any, _context: Any, _many: bool
    ) -> None:
        if started and "session_mutation:" in str(values):
            attempts.append(str(values))
            if len(attempts) == 2:
                waiting.set()

    def no_jitter(_low: float, _high: float) -> float:
        return 0.0

    monkeypatch.setattr(random, "uniform", no_jitter)
    event.listen(first.sync_engine, "before_cursor_execute", pause)
    event.listen(second.sync_engine, "before_cursor_execute", fence)
    try:
        yield
        assert left == [], "the first renewal was paused"
    finally:
        event.remove(first.sync_engine, "before_cursor_execute", pause)
        event.remove(second.sync_engine, "before_cursor_execute", fence)


async def usable(world: World, session_id: str, router_session_id: uuid.UUID) -> dict[int, str]:
    """Compare decrypted router candidates with the vault, record and current rows."""
    async with world.sm() as db:
        served = await load_usable_rows(db, router_session_id, fernet=world.fernet)
    current = await world.current(session_id)
    recorded = {scope[4] for scope in map(token_scope_parts, (await world.snapshot()).token_scopes)}
    assert recorded == {str(row.token_id) for row in current} == {str(t.token_id) for t in served}
    assert world.secrets() == {f"GH_TOKEN_I{t.installation_id}_0": t.token for t in served}
    return {token.installation_id: token.token for token in served}


@pytest.mark.parametrize(
    "pause_at",
    [
        [RENEWAL_STARTS, READS_TOKENS, READS_TOKENS],
        [RENEWAL_STARTS, READS_TOKENS, "INSERT INTO github_issued_tokens"],
    ],
    ids=["before-second-read", "before-mint"],
)
async def test_scheduler_renewal_waits_for_the_turns_partial_renewal(
    world: World, monkeypatch: pytest.MonkeyPatch, fresh_scheduler: None, pause_at: list[str]
) -> None:
    session_id = await three_with_first_revoked(world)
    router_session_id = await routed(world, session_id)
    start = len(world.github.mints)
    engine = world.sm.kw["bind"]
    other = sibling_nullpool_engine(engine)
    passes: list[asyncio.Future[Any]] = []
    try:
        other_sm = async_sessionmaker(other, expire_on_commit=False)
        with overlapping(
            engine, pause_at, other, monkeypatch, lambda: refresh_sessions(world, other_sm), passes
        ):
            turn = await world.turn()
            await passes[0]
    finally:
        await asyncio.gather(*passes, return_exceptions=True)
        await other.dispose()

    assert (turn.ma_session_id, turn.continuity.applied) == (session_id, ("repo_token_age",))
    assert scheduler._app_refresh_failures == {}
    assert session_id in scheduler._last_app_access_checks
    # The pass read the session again after the turn: nothing was left to renew.
    assert [mint[0] for mint in world.github.mints[start:]] == [I1]
    assert await usable(world, session_id, router_session_id) == {
        I1: "token-771-4",
        I2: "token-772-2",
        I3: "token-773-3",
    }
    assert await world.due(session_id) == ((), False)


async def test_sweep_waits_for_the_turns_partial_renewal(
    world: World, monkeypatch: pytest.MonkeyPatch, fresh_scheduler: None
) -> None:
    session_id = await three_with_first_revoked(world)
    engine = world.sm.kw["bind"]
    other = sibling_nullpool_engine(engine)
    sweeps: list[asyncio.Future[Any]] = []
    try:
        other_sm = async_sessionmaker(other, expire_on_commit=False)
        with (
            before_statement(world, [RENEWAL_STARTS], lose_third_repo_grant),
            overlapping(
                engine,
                [RENEWAL_STARTS, READS_TOKENS, READS_TOKENS],
                other,
                monkeypatch,
                lambda: scheduler._sweep_github_app_tokens(other_sm, fernet=world.fernet),
                sweeps,
            ),
        ):
            turn = await world.turn()
            await sweeps[0]
    finally:
        await asyncio.gather(*sweeps, return_exceptions=True)
        await other.dispose()

    assert (turn.ma_session_id, turn.continuity.applied) == (session_id, ("repo_token_age",))
    [lost] = [row for row in await world.rows(session_id) if row.installation_id == I2]
    assert lost.status == "revoked"
    assert lost.superseded_at is not None, "the turn retired it before the sweep closed it"
    await assert_only_the_second_installation_went(world, session_id)


async def test_turn_that_decided_before_the_schedulers_renewal_keeps_its_replacements(
    world: World, fresh_scheduler: None
) -> None:
    session_id = await three_with_first_revoked(world)
    router_session_id = await routed(world, session_id)
    start = len(world.github.mints)

    async def renew(sm: async_sessionmaker[AsyncSession]) -> None:
        await refresh_sessions(world, sm)

    # The second fence the turn takes is the session's own, after its decision.
    fences = ["pg_try_advisory_xact_lock", "pg_try_advisory_xact_lock"]
    with before_statement(world, fences, renew):
        turn = await world.turn()

    assert (turn.ma_session_id, turn.continuity.applied) == (session_id, ("repo_token_age",))
    assert [mint[0] for mint in world.github.mints[start:]] == [I1, I2, I3, I1]
    assert await usable(world, session_id, router_session_id) == {
        I1: "token-771-7",
        I2: "token-772-5",
        I3: "token-773-6",
    }
    assert await world.due(session_id) == ((), False)


async def test_turn_waits_for_the_schedulers_renewal_and_reuses_it(
    world: World, monkeypatch: pytest.MonkeyPatch, fresh_scheduler: None
) -> None:
    session_id = await three_with_first_revoked(world)
    router_session_id = await routed(world, session_id)
    start = len(world.github.mints)
    engine = world.sm.kw["bind"]
    other = sibling_nullpool_engine(engine)
    turns: list[asyncio.Future[PreparedTurn]] = []
    pause_at = [RENEWAL_STARTS, "INSERT INTO github_issued_tokens"]
    try:
        other_sm = async_sessionmaker(other, expire_on_commit=False)
        with overlapping(other, pause_at, engine, monkeypatch, world.turn, turns):
            await refresh_sessions(world, other_sm)
            turn = await turns[0]
    finally:
        await asyncio.gather(*turns, return_exceptions=True)
        await other.dispose()

    assert scheduler._app_refresh_failures == {}
    # The turn decided again after the pass: nothing was left to renew.
    assert (turn.ma_session_id, turn.continuity.applied) == (session_id, ())
    assert [mint[0] for mint in world.github.mints[start:]] == [I1, I2, I3]
    assert await usable(world, session_id, router_session_id) == {
        I1: "token-771-4",
        I2: "token-772-5",
        I3: "token-773-6",
    }
    assert await world.due(session_id) == ((), False)


async def test_lost_access_restored_by_a_failed_turn_start_renewal_ends_at_the_next_turn(
    world: World,
) -> None:
    session_id = await three_with_first_revoked(world)
    refuse_at = world.vault_writes + 1
    world.fail_vault_write = lambda number: number == refuse_at

    async def lose_answer(sm: async_sessionmaker[AsyncSession]) -> None:
        async with sm.begin() as db:
            await db.execute(
                update(GitHubAccountAccess)
                .where(GitHubAccountAccess.repo_id == R3)
                .values(level="none")
            )

    with before_statement(world, [RENEWAL_STARTS], lose_answer):
        got = await _prepare(
            world.deps,
            _admission(account=world.account),
            tenant=world.tenant,
            account=world.account,
            now=datetime.now(UTC),
        )

    assert isinstance(got, PreparationFailure)
    assert (got.stage, got.reasons) == ("update", ("repo_token_age",))
    # The head's restore: the lost token is back until the next successful check.
    assert world.secrets() == {"GH_TOKEN_I772_0": "token-772-2", "GH_TOKEN_I773_0": "token-773-3"}
    assert await world.due(session_id) == ((I1, I2), True)
    after = await world.turn()
    assert after.ma_session_id != session_id
    assert [scope[:3] for scope in (await world.snapshot()).token_scopes] == [
        (I1, 0, (R2,)),
        (I3, 0, (R9,)),
    ]


async def test_lost_access_restored_by_a_failed_renewal_ends_at_the_next_pass(
    world: World, fresh_scheduler: None
) -> None:
    await seed_person(world, THREE, levels={R2: "write", R3: "write", R9: "write"})
    session_id = (await world.turn()).ma_session_id
    await set_level(world, R3, "none")
    await fail_vault_write_after(world, session_id, 2)
    assert inventory(await world.current(session_id)) == [
        (I1, 0, (R2,), "write"),
        (I2, 0, (R3,), "write"),
        (I3, 0, (R9,), "write"),
    ]
    assert await world.due(session_id) == ((I2,), True)
    await mark_running(world, session_id)

    write = dict(WRITE_PERMISSIONS)
    assert await scheduler_pass(world) == [(I1, (R2,), write), (I3, (R9,), write)]

    assert inventory(await world.current(session_id)) == [
        (I1, 0, (R2,), "write"),
        (I3, 0, (R9,), "write"),
    ]
    assert world.secrets() == {"GH_TOKEN_I771_0": "token-771-6", "GH_TOKEN_I773_0": "token-773-7"}
    [lost] = [row for row in await world.rows(session_id) if row.installation_id == I2]
    assert lost.revoke_after is not None and lost.revoke_after <= datetime.now(UTC)
    assert await world.due(session_id) == ((), False)


async def mark_running(world: World, session_id: str) -> None:
    async with world.sm.begin() as db:
        await db.execute(
            update(ThreadSession)
            .where(ThreadSession.ma_session_id == session_id)
            .values(active_turn_message_id="m-1", active_turn_started_at=datetime.now(UTC))
        )


async def test_failed_narrowing_to_one_installation_restores_the_running_turns_credentials(
    world: World,
) -> None:
    await seed_person(world, THREE[:2], levels={R2: "write", R3: "write"})
    session_id = (await world.turn()).ma_session_id
    await mark_running(world, session_id)
    await set_level(world, R3, "none")

    await fail_vault_write_after(world, session_id, 1)

    # Both layouts were touched: the numbered names went before `GH_TOKEN` was refused.
    assert set(world.secrets()) == {"GH_TOKEN_I771_0", "GH_TOKEN_I772_0"}
    assert inventory(await world.current(session_id)) == [
        (I1, 0, (R2,), "write"),
        (I2, 0, (R3,), "write"),
    ]
    async with world.sm() as db:
        [mapping] = await db.scalars(select(ThreadSession))
    assert (mapping.ma_session_id, mapping.status, mapping.active_turn_message_id) == (
        session_id,
        "live",
        "m-1",
    )


async def test_missing_answer_keeps_a_healthy_token_through_a_partial_renewal(
    world: World,
) -> None:
    session_id = await three_with_first_revoked(world, working=R3)
    [healthy] = [row for row in await world.current(session_id) if row.installation_id == I2]
    before = world.secrets()
    assert before["GH_TOKEN"] == before["GH_TOKEN_I772_0"] == "token-772-2"
    await lapse_answer(world, R3)
    start = len(world.github.mints)

    await world.rotate(session_id, installation_ids=(I1,))

    for _ in range(3):
        assert await world.due(session_id) == ((), False)
    assert world.github.mints[start:] == [(I1, (R2,), dict(WRITE_PERMISSIONS))]
    assert world.secrets() == before | {"GH_TOKEN_I771_0": "token-771-4"}
    [after] = [row for row in await world.current(session_id) if row.installation_id == I2]
    assert after.token_id == healthy.token_id


@pytest.mark.parametrize(
    ("held", "now_level", "missing", "expected"),
    [
        ("write", "write", "answer", ((), False)),
        ("write", "write", "visibility", ((), False)),
        ("write", "read", "visibility", ((I1,), True)),
        ("write", "none", "visibility", ((I1,), True)),
        ("read", "none", "visibility", ((), False)),
        ("write", "ceiling-read", "answer", ((I1,), True)),
    ],
)
async def test_only_what_the_missing_fact_cannot_explain_is_a_loss(
    world: World, held: str, now_level: str, missing: str, expected: Any
) -> None:
    """`read` from a public repository survives a lapsed visibility; lost `write` does not."""
    await seed_person(world, ONE, levels={R2: held})
    session_id = (await world.turn()).ma_session_id
    if now_level == "ceiling-read":
        async with world.sm.begin() as db:
            await db.execute(
                update(AgentGitHubGrant)
                .where(AgentGitHubGrant.repo_id == R2)
                .values(baseline_access="read", ceiling_access="read")
            )
    else:
        await set_level(world, R2, now_level)
    await (lapse_answer if missing == "answer" else lapse_visibility)(world, R2)
    async with world.sm() as db:
        reach = await request_repositories(
            db, tenant_id=world.tenant.id, agent_id=world.agent_id, asker=world.account.id
        )
    assert reach.settled is False

    for _ in range(3):
        assert await world.due(session_id) == expected


async def test_turn_replaces_session_when_narrowing_changes_github_helper(world: World) -> None:
    await seed_person(world, ONE, levels={R1: "read", R2: "write"})
    old = (await world.turn()).ma_session_id
    await set_level(world, R2, "read")

    turn = await world.turn()
    new = turn.ma_session_id

    assert new != old
    assert turn.continuity.state == "replaced"
    assert "github_helper" in turn.continuity.applied
    assert inventory(await world.current(new)) == [(I1, None, (R1, R2), "read")]
    vault_id = (await world.snapshot()).vault_id
    assert vault_id is not None
    assert {key for key in world.secrets(vault_id=vault_id) if key.startswith("GH_TOKEN")} == {
        "GH_TOKEN"
    }


@pytest.mark.parametrize("mcp", [False, True], ids=["mapped", "mcp"])
@pytest.mark.parametrize(
    ("before", "repo", "after", "mints"),
    [
        ("write", R2, "read", [(I1, (R2,), dict(READ_PERMISSIONS))]),
        ("read", R2, "write", []),
        ("write", R3, "write", []),
        ("write", None, None, []),
    ],
    ids=["narrowed", "upgraded", "gained-installation", "unchanged"],
)
async def test_scheduler_renews_only_narrowed_access(
    world: World,
    fresh_scheduler: None,
    monkeypatch: pytest.MonkeyPatch,
    mcp: bool,
    before: str,
    repo: int | None,
    after: str | None,
    mints: Any,
) -> None:
    offset = timedelta()

    class SchedulerClock(datetime):
        @classmethod
        def now(cls, tz: tzinfo | None = None) -> datetime:
            return datetime.now(tz) + offset

    monkeypatch.setattr(scheduler, "datetime", SchedulerClock)
    await seed_person(world, TWO if repo == R3 else ONE, levels={R2: before})
    session_id = await mcp_session(world) if mcp else (await world.turn()).ma_session_id
    for row in await world.current(session_id):
        assert row.expires_at > datetime.now(UTC) + timedelta(minutes=15)
    assert await scheduler_pass(world) == []
    if repo is not None:
        assert after is not None
        await set_level(world, repo, after)
    offset = timedelta(minutes=6)

    assert await scheduler_pass(world) == mints
    assert await world.due(session_id) == ((), False)
    if repo == R3:
        assert {key for key in world.secrets() if key.startswith("GH_TOKEN")} == {"GH_TOKEN"}


@pytest.mark.parametrize("mode", ["off", "shadow", "on"])
@pytest.mark.parametrize(
    "held",
    [[], [(I1, R1, "read")], [(I1, R2, "write")], [(I2, R3, "write")]],
    ids=["no repo", "the repo to read", "another repo", "a repo of another installation"],
)
async def test_the_next_turn_has_a_repo_an_admin_added_since_the_session_was_prepared(
    world: World, held: list[tuple[int, int, str]], mode: str
) -> None:
    """Queued work for a GitHub request starts as that next turn."""
    await world.seed(held)
    await link_person(world)
    for repo in (R1, R2, R3):
        await set_level(world, repo, "write")
    await world.switch(mode)
    before = await world.current((await world.turn()).ma_session_id)
    assert (I1, "write") not in {
        (row.installation_id, row.permissions["contents"]) for row in before if R1 in row.repo_ids
    }

    async with world.sm.begin() as db:
        admin = await make_account(db, tenant=world.tenant)
        await set_role(db, admin.id, Role.ADMIN)
        if R1 not in {repo for _, repo, _ in held}:
            world.connect(db, I1, R1)
            await db.flush()
            await world.installation(db, I1)
        await stage_grant(
            db, tenant_id=world.tenant.id, agent_id=world.agent_id, repo_id=R1,
            baseline_access="write", ceiling_access="write", granted_by_account_id=admin.id,
        )  # fmt: skip

    after = await world.current((await world.turn()).ma_session_id)
    assert [row.permissions["contents"] for row in after if R1 in row.repo_ids] == ["write"]


@pytest.mark.parametrize("mcp", [False, True], ids=["mapped", "mcp"])
async def test_running_session_gets_gained_access_at_ordinary_expiry(
    world: World, fresh_scheduler: None, mcp: bool
) -> None:
    await seed_person(world, ONE, levels={R2: "read"})
    session_id = await mcp_session(world) if mcp else (await world.turn()).ma_session_id
    await set_level(world, R2, "write")
    now = datetime.now(UTC)
    async with world.sm.begin() as db:
        await db.execute(
            update(GitHubIssuedToken)
            .where(GitHubIssuedToken.session_id == session_id)
            .values(expires_at=now + timedelta(minutes=10))
        )
        if not mcp:
            await db.execute(
                update(ThreadSession)
                .where(ThreadSession.ma_session_id == session_id)
                .values(active_turn_message_id="turn-one", active_turn_started_at=now)
            )
    if mcp:
        sessions = world.transport.state.sessions
        sessions[session_id] = sessions[session_id].model_copy(update={"status": "running"})

    assert await scheduler_pass(world) == [(I1, (R2,), dict(WRITE_PERMISSIONS))]


@pytest.mark.parametrize(
    ("held", "desired", "expected"),
    [
        ({R2: {"contents": "write"}}, {R2: {"contents": "write"}}, False),
        ({R2: {"contents": "write"}}, {R2: {"contents": "read"}}, True),
        ({R2: {"contents": "read"}}, {R2: {"contents": "write"}}, False),
        ({R2: {"contents": "write"}}, {}, True),
    ],
)
def test_tokens_wider(held: Any, desired: Any, expected: bool) -> None:
    assert tokens_wider(held, desired) is expected


async def test_tokens_too_wide_only_names_excess_access(world: World) -> None:
    await seed_person(world, TWO, levels={R2: "write"})
    session_id = (await world.turn()).ma_session_id
    [held] = await world.current(session_id)
    async with world.sm() as db:
        reach = await request_repositories(
            db, tenant_id=world.tenant.id, agent_id=world.agent_id, asker=world.account.id
        )
        [target] = reach.rows
        assert target[1].repo_id == R2
    read_target = (*target[:2], "read")
    extra_repo = (target[0], target[1].model_copy(update={"repo_id": R1}), "write")
    extra_installation = (
        target[0],
        target[1].model_copy(update={"installation_id": I2, "repo_id": R3}),
        "write",
    )
    weaker = held.model_copy(update={"permissions": dict(READ_PERMISSIONS)})
    extra_held_repo = held.model_copy(update={"repo_ids": [R1, R2]})
    assert tokens_too_wide([held], (read_target,)) == {I1}
    assert tokens_too_wide([held, weaker], (read_target,)) == {I1}
    assert tokens_too_wide([extra_held_repo], (target,)) == {I1}
    assert tokens_too_wide([held], (extra_installation,)) == {I1}
    assert tokens_too_wide([held.model_copy(update={"permissions": {}})], ()) == {I1}
    assert tokens_too_wide([held], (target,)) == set()
    assert tokens_too_wide([held], (target, extra_repo)) == set()
    assert tokens_too_wide([weaker], (target,)) == set()
    assert tokens_too_wide([held], (target, extra_installation)) == set()


def _function(path: str, name: str) -> ast.AsyncFunctionDef:
    tree = ast.parse((ROOT / path).read_text())
    return next(
        node for node in tree.body if isinstance(node, ast.AsyncFunctionDef) and node.name == name
    )


def _asker_argument(function: ast.AsyncFunctionDef, reader: str) -> str:
    [call] = [
        node
        for node in ast.walk(function)
        if isinstance(node, ast.Call) and isinstance(node.func, ast.Name) and node.func.id == reader
    ]
    [asker] = [keyword.value for keyword in call.keywords if keyword.arg == "asker"]
    return ast.unparse(asker)


def _wider_references(tree: ast.AST) -> list[ast.AST]:
    return [
        node
        for node in ast.walk(tree)
        if (isinstance(node, ast.Name) and node.id == "tokens_too_wide")
        or (isinstance(node, ast.Attribute) and node.attr == "tokens_too_wide")
        or (isinstance(node, ast.alias) and node.name == "tokens_too_wide")
    ]


def test_rotation_checks_use_the_session_person_and_keep_status_checks() -> None:
    store = "packages/core/daimon/core/stores/github_issued_tokens.py"
    check = _function(store, "session_installations_needing_rotation")
    assert (
        _asker_argument(check, "request_repositories") == "await session_asker(session, session_id)"
    )
    rotate = _function(
        "packages/core/daimon/core/github_app_session.py", "_rotate_live_app_tokens_unlocked"
    )
    assert _asker_argument(rotate, "_app_grant_view_with_mode") == "asker"
    assignments = [
        ast.unparse(node)
        for node in ast.walk(rotate)
        if isinstance(node, ast.Assign)
        and any(ast.unparse(target) == "asker" for target in node.targets)
    ]
    assert assignments == ["asker = await session_asker(session, session_id)"]

    [on] = [
        node
        for node in check.body
        if isinstance(node, ast.If)
        and ast.unparse(node.test) == "reach is not None and reach.mode == 'on'"
    ]
    # The comparison runs whether or not every answer is in; the record check waits.
    assert [ast.unparse(node) for node in on.body if _wider_references(node)] == [
        "differing_installations.update(tokens_too_wide(current, holdable))"
    ]
    [settled] = [
        node for node in on.body if isinstance(node, ast.If) and "settled" in ast.unparse(node.test)
    ]
    assert ast.unparse(settled.test) == (
        "reach.settled and snapshot is not None and snapshot.token_scopes"
    )
    held = "tokens_wider(dict.fromkeys(row.repo_ids, row.permissions), {})"
    retirement = _function(store, "mark_session_tokens_superseded")
    for function, desired in ((on, "target"), (retirement, "replacements")):
        assert [
            ast.unparse(node)
            for node in ast.walk(function)
            if isinstance(node, ast.Call) and ast.unparse(node.func) == "tokens_wider"
        ] == [held.format(desired)]
    [kept_tokens] = [
        node
        for node in ast.walk(rotate)
        if isinstance(node, ast.If)
        and ast.unparse(node.test) == "holdable is not None"
        and _wider_references(node)
    ]
    assert "tokens_too_wide(retained, holdable)" in ast.unparse(kept_tokens)
    assert len(_wider_references(rotate)) == 1
    renewal = "packages/core/daimon/core/github_app_session.py"
    assert sorted(path for path, tree in _modules() for _ in _wider_references(tree)) == [
        renewal,
        renewal,
        store,
    ]

    tail = check.body[check.body.index(on) + 1 :]
    assert len(tail) == 4
    stale, named, widened, result = tail
    assert isinstance(stale, ast.Assign) and [ast.unparse(target) for target in stale.targets] == [
        "stale_ids"
    ]
    assert ast.unparse(named) == (
        "named = differing_installations | {row.installation_id for row in current "
        "if row.status != 'delivered' or row.link_generation is not None or row.token_id in stale_ids}"
    )
    assert ast.unparse(widened) == (
        "if named - recorded_installations:\n    named |= recorded_installations"
    )
    assert ast.unparse(result) == "return tuple(sorted(named))"
    recorded = [
        node
        for node in ast.walk(check)
        if isinstance(node, (ast.Assign, ast.AnnAssign))
        and "recorded_installations" in ast.unparse(node).split("=")[0]
    ]
    assert [ast.unparse(node) for node in recorded] == [
        "recorded_installations: set[int] = set()",
        "recorded_installations = {scope[0] for scope in snapshot.token_scopes}",
    ]
    assert recorded[1] in set(ast.walk(on)), "Off and Report only add no installation"


@pytest.mark.parametrize(
    "extra_reference",
    [
        "from daimon.core.stores.github_issued_tokens import tokens_too_wide as compare",
        "def compare(rows, target): return tokens_too_wide(rows, target)",
        "issued_tokens.tokens_too_wide(current, admissible)",
    ],
    ids=["aliased-import", "extra-helper", "additional-caller"],
)
def test_rotation_scan_detects_unreviewed_references(extra_reference: str) -> None:
    assert _relevant_source(extra_reference)
    assert len(_wider_references(ast.parse(extra_reference))) == 1


def test_scheduler_uses_one_permission_comparison_in_both_passes() -> None:
    refresh = _function(
        "packages/adapters/scheduler/daimon/adapters/scheduler/main.py",
        "_refresh_github_app_sessions",
    )
    narrowed = [
        ast.unparse(node.value)
        for node in ast.walk(refresh)
        if isinstance(node, ast.Assign)
        and any(isinstance(target, ast.Name) and target.id == "narrowed" for target in node.targets)
    ]
    assert narrowed == [
        "tokens_wider(item.permissions_by_repo, desired_permissions)",
        "tokens_wider(current.permissions_by_repo, desired_permissions)",
    ]
