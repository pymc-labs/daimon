"""The scheduler continues GitHub requests that settled away from their card."""

from __future__ import annotations

import asyncio
import uuid
from datetime import UTC, datetime
from typing import Any, Literal

import asyncpg
import httpx
import pytest
import structlog
from cryptography.fernet import Fernet
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import rsa
from daimon.adapters.scheduler.github_requests_resume import resume_github_requests
from daimon.core.config import DatabaseSettings, GithubAppSettings, Settings
from daimon.core.github_app_session import prepare_app_access
from daimon.core.github_credentials import build_multifernet
from daimon.core.github_requester_access import PermissionCache
from daimon.core.stores import github_access, github_app_installations, github_connect
from daimon.core.stores.accounts import set_role
from daimon.core.stores.domain import FeatureTarget, Role
from daimon.core.stores.feature_values import set_feature_value
from daimon.core.stores.github_access_requests import (
    AccessRequest,
    get_request,
    request_access,
)
from daimon.core.stores.github_lock_order import acquire_github_locks
from daimon.core.stores.github_person_identity import pair
from daimon.core.stores.task_continuations import get_continuation
from daimon.core.stores.tenants import get_tenant, set_provision_status
from daimon.testing.factories import (
    make_account,
    make_agent_github_grant,
    make_github_account_access,
    make_github_repo_facts,
    make_tenant,
    make_tenant_github_repo,
)
from daimon.testing.github_api import GitHubUsers
from daimon.testing.hang_limit import hang_limit
from pydantic import PostgresDsn, SecretStr
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

_SETTINGS = Settings.model_validate(
    {
        "database": DatabaseSettings(url=PostgresDsn("postgresql+asyncpg://u:p@localhost/d")),
        "github_app": GithubAppSettings(),
    }
)


async def test_scheduler_continues_settled_wait_with_no_fernet(
    committing_sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    async with committing_sessionmaker.begin() as session:
        tenant = await make_tenant(session)
        asker = await make_account(session, tenant=tenant)
        await set_feature_value(
            session,
            tenant_id=tenant.id,
            target=FeatureTarget("workspace"),
            key="github_user_access",
            value="on",
            set_by=None,
            surface="cli",
        )
        await pair(
            session,
            tenant_id=tenant.id,
            account_id=asker.id,
            platform=None,
            platform_user_id=None,
            github_user_id=2211,
            login="member",
            made_by=asker.id,
        )
        request = await request_access(
            session,
            tenant_id=tenant.id,
            requester_account_id=asker.id,
            requester_platform_user_id="person",
            platform="discord",
            parent_channel_id="channel",
            thread_id="thread",
            agent_id=uuid.uuid4(),
            ma_agent_id="agent",
            agent_name="Helper",
            repo_name="one/repo",
            requested_work="Continue task",
            is_admin=False,
            waits_for="person",
        )
    await resume_github_requests(committing_sessionmaker, _SETTINGS, None)
    async with committing_sessionmaker() as session:
        saved = await get_request(session, tenant_id=tenant.id, request_id=request.id)
        assert saved is not None and saved.status == "ready"
        assert await get_continuation(session, idempotency_key=request.id) is not None


@pytest.mark.parametrize(("thread_id", "goes_on"), [("dm:1b4e", True), ("thread", False)])
async def test_a_repo_an_admin_added_lets_a_direct_message_go_on(
    committing_sessionmaker: async_sessionmaker[AsyncSession], thread_id: str, goes_on: bool
) -> None:
    """No admin has a card to press there; in a thread one does, and that press goes on."""
    async with committing_sessionmaker.begin() as session:
        tenant = await make_tenant(session)
        asker, admin = [await make_account(session, tenant=tenant) for _ in range(2)]
        await set_role(session, admin.id, Role.ADMIN)
        request = await request_access(
            session, tenant_id=tenant.id, requester_account_id=asker.id,
            requester_platform_user_id="person", platform="discord",
            parent_channel_id="channel", thread_id=thread_id, agent_id=uuid.uuid4(),
            ma_agent_id="agent", agent_name="Helper", repo_name="one/repo",
            requested_work="Continue task", is_admin=False,
        )  # fmt: skip
    async with committing_sessionmaker.begin() as session:
        await github_app_installations.upsert(
            session, installation_id=7, account_login="one", repo_full_names=["one/repo"]
        )
        await make_tenant_github_repo(
            session, tenant_id=tenant.id, repo_id=70, full_name="one/repo", installation_id=7
        )
        await github_access.stage_grant(
            session, tenant_id=tenant.id, agent_id=request.agent_id, repo_id=70,
            baseline_access="none", ceiling_access="write", granted_by_account_id=admin.id,
        )  # fmt: skip

    async def goes_on_now() -> bool:
        await resume_github_requests(committing_sessionmaker, _SETTINGS, None)
        # The asker has not linked GitHub, which the approved work does not wait for.
        async with committing_sessionmaker() as session:
            return await get_continuation(session, idempotency_key=request.id) is not None

    await set_provision_status(committing_sessionmaker, tenant_id=tenant.id, archive=True)
    assert not await goes_on_now(), "nothing goes on in an archived workspace"
    await set_provision_status(committing_sessionmaker, tenant_id=tenant.id, clear_archive=True)
    assert await goes_on_now() is goes_on
    if goes_on:
        async with committing_sessionmaker.begin() as session:
            successor = await request_access(
                session, tenant_id=tenant.id, requester_account_id=asker.id,
                requester_platform_user_id="person", platform="discord",
                parent_channel_id="channel", thread_id=thread_id,
                agent_id=request.agent_id, ma_agent_id="agent", agent_name="Helper",
                repo_name="one/repo", requested_work="Continue the next task", is_admin=False,
            )  # fmt: skip
        await resume_github_requests(committing_sessionmaker, _SETTINGS, None)
        async with committing_sessionmaker() as session:
            saved = await get_request(session, tenant_id=tenant.id, request_id=successor.id)
            wake = await get_continuation(session, idempotency_key=successor.id)
        assert saved is not None and saved.status == "open"
        assert wake is None, "the same grant cannot wake a later request"


async def _dm_request(
    session: AsyncSession, *, mode: str, repo: str = "one/repo",
    ability: Literal["read", "write"] = "write",
) -> tuple[AccessRequest, uuid.UUID]:  # fmt: skip
    """An open request in a direct message, and the admin who can add its repo."""
    tenant = await make_tenant(session)
    asker, admin = [await make_account(session, tenant=tenant) for _ in range(2)]
    await set_role(session, admin.id, Role.ADMIN)
    await set_feature_value(
        session, tenant_id=tenant.id, target=FeatureTarget("workspace"),
        key="github_user_access", value=mode, set_by=None, surface="cli",
    )  # fmt: skip
    request = await request_access(
        session, tenant_id=tenant.id, requester_account_id=asker.id,
        requester_platform_user_id="person", platform="discord",
        parent_channel_id="channel", thread_id="dm:limit", agent_id=uuid.uuid4(),
        ma_agent_id="agent", agent_name="Helper", repo_name=repo,
        requested_work="Continue task", is_admin=False, required_ability=ability,
    )  # fmt: skip
    return request, admin.id


async def _pair_with_access(
    session: AsyncSession, request: AccessRequest, levels: dict[int, str]
) -> None:
    """The asker's GitHub account is known, and GitHub just said what it can do on each repo."""
    await pair(
        session, tenant_id=request.tenant_id, account_id=request.requester_account_id,
        platform=None, platform_user_id=None, github_user_id=9001, login="person",
        made_by=request.requester_account_id,
    )  # fmt: skip
    now = datetime.now(UTC)
    for repo_id, level in levels.items():
        await make_github_repo_facts(
            session, tenant_id=request.tenant_id, repo_id=repo_id, checked_at=now
        )
        await make_github_account_access(
            session, tenant_id=request.tenant_id, account_id=request.requester_account_id,
            repo_id=repo_id, github_user_id=9001, checked_at=now, level=level,
        )  # fmt: skip


async def _two_github_accounts(
    session: AsyncSession, request: AccessRequest, admin_id: uuid.UUID, *, newer: str
) -> None:
    """Repo 6, "one/repo", older and read-only; repo 7, `newer`, writable, from another
    GitHub account. The asker can write to both."""
    for number, name in ((6, "one/repo"), (7, newer)):
        await github_app_installations.upsert(
            session, installation_id=number, account_login=name[:3], repo_full_names=[name]
        )
        await make_tenant_github_repo(
            session, tenant_id=request.tenant_id, repo_id=number, full_name=name,
            installation_id=number,
        )  # fmt: skip
        await github_access.stage_grant(
            session, tenant_id=request.tenant_id, agent_id=request.agent_id, repo_id=number,
            baseline_access="write", ceiling_access="write", granted_by_account_id=admin_id,
        )  # fmt: skip
    await session.execute(
        text(
            "UPDATE tenant_github_repos SET max_access = 'read', "
            "authorized_at = authorized_at - interval '1 hour' WHERE repo_id = 6"
        )
    )
    await _pair_with_access(session, request, {6: "write", 7: "write"})


async def _thirteen_github_accounts(
    session: AsyncSession, request: AccessRequest, admin_id: uuid.UUID
) -> None:
    """Writable repos 1 to 13, each from its own GitHub account. The asker has only the newest."""
    for number in range(1, 14):
        name = f"org{number}/repo"
        await github_app_installations.upsert(
            session, installation_id=number, account_login=f"org{number}", repo_full_names=[name]
        )
        await make_tenant_github_repo(
            session, tenant_id=request.tenant_id, repo_id=number, full_name=name,
            installation_id=number,
        )  # fmt: skip
        # `stage_grant` refuses a 13th account, so these rows are older than that limit.
        await make_agent_github_grant(
            session, tenant_id=request.tenant_id, agent_id=request.agent_id, repo_id=number
        )
    await session.execute(
        text(
            "UPDATE agent_github_grants "
            "SET granted_by_account_id = :id, granted_at = clock_timestamp()"
        ),
        {"id": admin_id},
    )
    await session.execute(
        text(
            "UPDATE tenant_github_repos "
            "SET authorized_at = authorized_at - interval '1 hour' WHERE repo_id < 13"
        )
    )
    await _pair_with_access(session, request, {**dict.fromkeys(range(1, 13), "none"), 13: "write"})


async def _tokens_prepared(
    sessions: async_sessionmaker[AsyncSession], request: AccessRequest
) -> dict[int, str]:
    """Prepare the asker's tokens: each repo GitHub was asked to cover, and its access."""
    key = rsa.generate_private_key(public_exponent=65537, key_size=2048).private_bytes(
        serialization.Encoding.PEM,
        serialization.PrivateFormat.PKCS8,
        serialization.NoEncryption(),
    )
    github = GitHubUsers(logins={}, installations={}, permissions={})
    async with httpx.AsyncClient(transport=httpx.MockTransport(github)) as client:
        access = await prepare_app_access(
            sessions, client, tenant_id=request.tenant_id, agent_id=request.agent_id,
            account_id=request.requester_account_id, provisional_session_id="pending:agreement",
            config=GithubAppSettings(app_id="1001", private_key=SecretStr(key.decode())),
            fernet=build_multifernet((Fernet.generate_key().decode(),)), cache=PermissionCache(),
        )  # fmt: skip
    given = {repo_id: token.profile for token in access.tokens for repo_id in token.repo_ids}
    asked = {
        repo_id: sent["contents"] for _, repo_ids, sent in github.mints for repo_id in repo_ids
    }
    assert asked == given
    return asked


async def _check_after_the_pass(
    sessions: async_sessionmaker[AsyncSession], request: AccessRequest, admin_id: uuid.UUID,
    *, goes_on: bool,
) -> None:  # fmt: skip
    """These askers have not signed in, and the request ends here all the same."""
    async with sessions() as session:
        saved = await get_request(session, tenant_id=request.tenant_id, request_id=request.id)
        final = await get_continuation(session, idempotency_key=request.id)
        entries = await session.scalar(text("SELECT count(*) FROM task_continuations"))
    assert saved is not None
    assert saved.approved_by_account_id == (admin_id if goes_on else None)
    assert saved.status == ("ready" if goes_on else "open")
    assert (final and (final.requested_work, final.status)) == (
        ("Continue task", "pending") if goes_on else None
    )
    assert entries == (1 if goes_on else 0), "one entry for one request"


@pytest.mark.parametrize("mode", ["off", "on"])
@pytest.mark.parametrize(
    ("scope", "limit", "ceiling", "ability", "goes_on"),
    [
        ("server", "read", "write", "write", False),
        ("agent", "read", "write", "write", False),
        ("agent", "write", "write", "write", True),
        ("agent", "read", "write", "read", True),
        ("agent", "read", "read", "read", True),
    ],
)
async def test_a_direct_message_goes_on_only_with_the_access_it_asked_for(
    committing_sessionmaker: async_sessionmaker[AsyncSession], mode: str, scope: str, limit: str,
    ceiling: Literal["read", "write"], ability: Literal["read", "write"], goes_on: bool,
) -> None:  # fmt: skip
    """The lower of the connection's own limit and the grant's decides."""
    async with committing_sessionmaker.begin() as session:
        request, admin_id = await _dm_request(session, mode=mode, ability=ability)
        await github_app_installations.upsert(
            session, installation_id=7, account_login="one", repo_full_names=["one/repo"]
        )
        await make_tenant_github_repo(
            session, tenant_id=request.tenant_id, repo_id=70, full_name="one/repo",
            installation_id=7, scope_agent_id=request.agent_id if scope == "agent" else None,
        )  # fmt: skip
        await session.execute(
            text("UPDATE tenant_github_repos SET max_access = :limit"), {"limit": limit}
        )
        await github_access.stage_grant(
            session, tenant_id=request.tenant_id, agent_id=request.agent_id, repo_id=70,
            baseline_access=ceiling, ceiling_access=ceiling, granted_by_account_id=admin_id,
        )  # fmt: skip
    await resume_github_requests(committing_sessionmaker, _SETTINGS, None)
    await _check_after_the_pass(committing_sessionmaker, request, admin_id, goes_on=goes_on)


async def _confirm_connection(
    sessions: async_sessionmaker[AsyncSession], tenant_id: uuid.UUID, admin_id: uuid.UUID,
    agent_id: uuid.UUID | None,
) -> None:  # fmt: skip
    """An admin connects repo 70 on GitHub's page, which always gives write."""
    async with sessions.begin() as session:
        token = await github_connect.mint_invitation(
            session, tenant_id=tenant_id, requester_account_id=admin_id, agent_id=agent_id,
            agent_name="Helper" if agent_id else None, agent_ma_id="agent" if agent_id else None,
        )  # fmt: skip
        state = uuid.uuid4().hex
        await github_connect.create_flow(
            session, invitation_hash=github_connect.digest(token), state=state, cookie="cookie",
            encrypted_verifier=b"encrypted",
        )  # fmt: skip
    async with sessions.begin() as session:
        assert await github_connect.confirm(
            session, state=state, cookie="cookie", github_user_id=17,
            repos=[
                github_connect.RepoConfirmation(
                    repo_id=70, owner_id=55, installation_id=7, full_name="one/repo",
                    max_access="write",
                )
            ],
        )  # fmt: skip


@pytest.mark.parametrize("mode", ["off", "on"])
@pytest.mark.parametrize(
    ("before", "raised", "granter", "goes_on"),
    [
        ({"server": "read"}, "server", "Alice", True),
        ({"server": "read"}, "server", "erased", True),
        ({"agent": "read"}, "agent", "Alice", True),
        ({"server": "read"}, "agent", "Alice", True),
        ({"agent": "read", "server": "read"}, "server", "Alice", False),
        ({"agent": "write", "server": "read"}, "server", "Alice", False),
    ],
    ids=[
        "the server's", "the server's, its granter erased", "the agent's own",
        "a new one of its own", "one it does not use", "one it does not use, and it can write",
    ],
)  # fmt: skip
async def test_a_connection_raised_to_write_lets_a_direct_message_go_on_once(
    committing_sessionmaker: async_sessionmaker[AsyncSession], mode: str,
    before: dict[str, str], raised: str, granter: str, goes_on: bool,
) -> None:  # fmt: skip
    """Alice gave the agent the repo long ago. Bob confirms its connection with write now."""
    async with committing_sessionmaker.begin() as session:
        request, bob = await _dm_request(session, mode=mode)
        tenant = await get_tenant(session, request.tenant_id)
        assert tenant is not None
        alice = (await make_account(session, tenant=tenant)).id
        await set_role(session, alice, Role.ADMIN)
        scopes = {"agent": request.agent_id, "server": None}
        await github_app_installations.upsert(
            session, installation_id=7, account_login="one", repo_full_names=["one/repo"]
        )
        for scope, limit in before.items():
            await make_tenant_github_repo(
                session, tenant_id=request.tenant_id, repo_id=70, full_name="one/repo",
                installation_id=7, scope_agent_id=scopes[scope],
            )  # fmt: skip
            await session.execute(
                text(
                    "UPDATE tenant_github_repos SET max_access = :limit, "
                    "authorized_at = authorized_at - interval '1 hour' "
                    "WHERE scope_agent_id IS NOT DISTINCT FROM :agent"
                ),
                {"limit": limit, "agent": scopes[scope]},
            )
        await github_access.stage_grant(
            session, tenant_id=request.tenant_id, agent_id=request.agent_id, repo_id=70,
            baseline_access="write", ceiling_access="write", granted_by_account_id=alice,
        )  # fmt: skip
        await session.execute(
            text("UPDATE agent_github_grants SET granted_at = granted_at - interval '1 hour'")
        )
        if granter == "erased":
            await session.execute(text("DELETE FROM accounts WHERE id = :id"), {"id": alice})
    grant = text("SELECT granted_at, granted_by_account_id FROM agent_github_grants")
    async with committing_sessionmaker() as session:
        history = (await session.execute(grant)).one()
    assert history[1] == (None if granter == "erased" else alice)
    await resume_github_requests(committing_sessionmaker, _SETTINGS, None)
    await _check_after_the_pass(committing_sessionmaker, request, bob, goes_on=False)

    await _confirm_connection(committing_sessionmaker, request.tenant_id, bob, scopes[raised])
    await resume_github_requests(committing_sessionmaker, _SETTINGS, None)
    await _check_after_the_pass(committing_sessionmaker, request, bob, goes_on=goes_on)
    async with committing_sessionmaker() as session:
        assert (await session.execute(grant)).one() == history, "the panel's date and name stay"
    if not goes_on:
        return

    async with committing_sessionmaker.begin() as session:
        successor = await request_access(
            session, tenant_id=request.tenant_id,
            requester_account_id=request.requester_account_id,
            requester_platform_user_id="person", platform="discord",
            parent_channel_id="channel", thread_id="dm:limit", agent_id=request.agent_id,
            ma_agent_id="agent", agent_name="Helper", repo_name="one/repo",
            requested_work="Continue the next task", is_admin=False,
        )  # fmt: skip
    await resume_github_requests(committing_sessionmaker, _SETTINGS, None)
    async with committing_sessionmaker() as session:
        saved = await get_request(session, tenant_id=request.tenant_id, request_id=successor.id)
    assert saved is not None and saved.status == "open", "the same access wakes nothing more"


async def test_an_erased_admin_who_confirmed_later_does_not_hide_the_one_who_granted(
    committing_sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    """Alice gives the agent the repo after the request. Bob confirms its connection, and goes."""
    async with committing_sessionmaker.begin() as session:
        request, bob = await _dm_request(session, mode="on")
        tenant = await get_tenant(session, request.tenant_id)
        assert tenant is not None
        alice = (await make_account(session, tenant=tenant)).id
        await set_role(session, alice, Role.ADMIN)
        await github_app_installations.upsert(
            session, installation_id=7, account_login="one", repo_full_names=["one/repo"]
        )
        await make_tenant_github_repo(
            session, tenant_id=request.tenant_id, repo_id=70, full_name="one/repo",
            installation_id=7,
        )  # fmt: skip
        await github_access.stage_grant(
            session, tenant_id=request.tenant_id, agent_id=request.agent_id, repo_id=70,
            baseline_access="write", ceiling_access="write", granted_by_account_id=alice,
        )  # fmt: skip
    await _confirm_connection(committing_sessionmaker, request.tenant_id, bob, None)
    async with committing_sessionmaker.begin() as session:
        await session.execute(text("DELETE FROM accounts WHERE id = :id"), {"id": bob})
    await resume_github_requests(committing_sessionmaker, _SETTINGS, None)
    await _check_after_the_pass(committing_sessionmaker, request, alice, goes_on=True)


@pytest.mark.parametrize(
    ("mode", "ability", "repo", "newer", "goes_on"),
    [
        ("off", "write", "two/repo", "two/repo", False),
        ("shadow", "write", "two/repo", "two/repo", False),
        ("on", "write", "two/repo", "two/repo", True),
        ("off", "read", "one/repo", "two/repo", True),
        ("shadow", "read", "one/repo", "two/repo", True),
        ("on", "read", "one/repo", "two/repo", False),
        # Both accounts have a repo of this name; refusing the newer one leaves neither a token.
        ("off", "read", "one/repo", "one/repo", False),
        ("shadow", "read", "one/repo", "one/repo", False),
        ("on", "read", "one/repo", "one/repo", True),
    ],
)
async def test_a_direct_message_follows_the_repos_two_github_accounts_leave_the_agent(
    committing_sessionmaker: async_sessionmaker[AsyncSession],
    mode: str, ability: Literal["read", "write"], repo: str, newer: str, goes_on: bool,
) -> None:  # fmt: skip
    """An agent gets no token for a read-only repo beside one of a second GitHub account. With
    personal access On the read-only repo gives way; otherwise the account added later does."""
    async with committing_sessionmaker.begin() as session:
        request, admin_id = await _dm_request(session, mode=mode, repo=repo, ability=ability)
        await _two_github_accounts(session, request, admin_id, newer=newer)
    await resume_github_requests(committing_sessionmaker, _SETTINGS, None)
    await _check_after_the_pass(committing_sessionmaker, request, admin_id, goes_on=goes_on)

    async with committing_sessionmaker.begin() as session:
        await session.execute(text("UPDATE tenant_github_repos SET max_access = 'write'"))
    await resume_github_requests(committing_sessionmaker, _SETTINGS, None)
    await _check_after_the_pass(committing_sessionmaker, request, admin_id, goes_on=True)


@pytest.mark.parametrize(("mode", "goes_on"), [("off", False), ("shadow", False), ("on", True)])
async def test_a_direct_message_goes_on_past_the_account_limit_only_when_the_asker_can_lower_it(
    committing_sessionmaker: async_sessionmaker[AsyncSession], mode: str, goes_on: bool
) -> None:
    """An older agent has repos from 13 GitHub accounts; tokens cover 12. With personal access
    On, an asker who can use only the newest repo still gets its token."""
    async with committing_sessionmaker.begin() as session:
        request, admin_id = await _dm_request(session, mode=mode, repo="org13/repo")
        await _thirteen_github_accounts(session, request, admin_id)
    await resume_github_requests(committing_sessionmaker, _SETTINGS, None)
    await _check_after_the_pass(committing_sessionmaker, request, admin_id, goes_on=goes_on)


_FIRST_TWELVE = dict.fromkeys(range(1, 13), "write")


@pytest.mark.parametrize(
    ("mode", "newer", "tokens", "counted"),
    [
        ("off", "two/repo", {6: "read"}, {6: "read"}),
        ("shadow", "two/repo", {6: "read"}, {6: "read"}),
        ("on", "two/repo", {7: "write"}, {7: "write"}),
        ("off", "one/repo", {}, {}),
        ("shadow", "one/repo", {}, {}),
        ("on", "one/repo", {7: "write"}, {7: "write"}),
        ("off", None, _FIRST_TWELVE, _FIRST_TWELVE),
        ("shadow", None, _FIRST_TWELVE, _FIRST_TWELVE),
        # The pass does not look the asker up: it counts what someone with every repo could use.
        ("on", None, {13: "write"}, {**_FIRST_TWELVE, 13: "write"}),
    ],
)
async def test_the_pass_counts_the_repos_that_token_preparation_gives(
    committing_sessionmaker: async_sessionmaker[AsyncSession],
    mode: Literal["off", "shadow", "on"], newer: str | None,
    tokens: dict[int, str], counted: dict[int, str],
) -> None:  # fmt: skip
    """`newer` is the second GitHub account's repo; None is the agent with 13 accounts."""
    async with committing_sessionmaker.begin() as session:
        request, admin_id = await _dm_request(session, mode=mode)
        if newer is None:
            await _thirteen_github_accounts(session, request, admin_id)
        else:
            await _two_github_accounts(session, request, admin_id, newer=newer)
    async with committing_sessionmaker() as session:
        reach = await github_access.request_repositories(
            session, tenant_id=request.tenant_id, agent_id=request.agent_id,
            asker=request.requester_account_id,
        )  # fmt: skip
    assert reach.settled is True
    assert reach.state == "known"
    assert await _tokens_prepared(committing_sessionmaker, request) == tokens
    async with committing_sessionmaker() as session:
        readable, writable = [
            await github_access.granted_repositories(
                session, tenant_id=request.tenant_id, agent_id=request.agent_id,
                ability=ability, mode=mode,
            )
            for ability in ("read", "write")
        ]  # fmt: skip
    names = (
        {number: f"org{number}/repo" for number in range(1, 14)}
        if newer is None
        else {6: "one/repo", 7: newer}
    )
    assert readable.keys() == {names[repo_id] for repo_id in counted}
    assert writable.keys() == {names[i] for i, access in counted.items() if access == "write"}


@pytest.mark.parametrize("mode", ["off", "on"])
@pytest.mark.parametrize(
    "last", ["granted_at = granted_at - interval '1 hour'", "granted_by_account_id = NULL"]
)
async def test_a_new_grant_counts_beside_another_for_a_repo_of_the_same_name(
    committing_sessionmaker: async_sessionmaker[AsyncSession], mode: str, last: str
) -> None:
    """A repo deleted and made again keeps its name and gets a new id. The other grant is older
    than the request, or as new but without the admin who made it."""
    async with committing_sessionmaker.begin() as session:
        request, admin_id = await _dm_request(session, mode=mode)
        await github_app_installations.upsert(
            session, installation_id=7, account_login="one", repo_full_names=["one/repo"]
        )
        for repo_id in (70, 71):
            await make_tenant_github_repo(
                session, tenant_id=request.tenant_id, repo_id=repo_id, full_name="one/repo",
                installation_id=7,
            )  # fmt: skip
            await github_access.stage_grant(
                session, tenant_id=request.tenant_id, agent_id=request.agent_id, repo_id=repo_id,
                baseline_access="write", ceiling_access="write", granted_by_account_id=admin_id,
            )  # fmt: skip
        # The inventory reads by id, so this grant comes last.
        await session.execute(text(f"UPDATE agent_github_grants SET {last} WHERE repo_id = 71"))
    await resume_github_requests(committing_sessionmaker, _SETTINGS, None)
    await _check_after_the_pass(committing_sessionmaker, request, admin_id, goes_on=True)


async def test_newly_granted_dm_queues_the_turn_without_fetching(
    committing_sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    async with committing_sessionmaker.begin() as session:
        tenant = await make_tenant(session)
        asker, admin = [await make_account(session, tenant=tenant) for _ in range(2)]
        await set_role(session, admin.id, Role.ADMIN)
        await set_feature_value(
            session,
            tenant_id=tenant.id,
            target=FeatureTarget("workspace"),
            key="github_user_access",
            value="on",
            set_by=None,
            surface="cli",
        )
        await pair(
            session,
            tenant_id=tenant.id,
            account_id=asker.id,
            platform=None,
            platform_user_id=None,
            github_user_id=9001,
            login="account-one",
            made_by=asker.id,
        )
        request = await request_access(
            session,
            tenant_id=tenant.id,
            requester_account_id=asker.id,
            requester_platform_user_id="person",
            platform="discord",
            parent_channel_id="channel",
            thread_id="dm:new-repo",
            agent_id=uuid.uuid4(),
            ma_agent_id="agent",
            agent_name="Helper",
            repo_name="one/repo",
            requested_work="Continue task",
            is_admin=False,
        )
    async with committing_sessionmaker.begin() as session:
        await github_app_installations.upsert(
            session, installation_id=7, account_login="one", repo_full_names=["one/repo"]
        )
        await make_tenant_github_repo(
            session, tenant_id=tenant.id, repo_id=70, full_name="one/repo", installation_id=7
        )
        await github_access.stage_grant(
            session,
            tenant_id=tenant.id,
            agent_id=request.agent_id,
            repo_id=70,
            baseline_access="none",
            ceiling_access="write",
            granted_by_account_id=admin.id,
        )
    await resume_github_requests(committing_sessionmaker, _SETTINGS, None)
    async with committing_sessionmaker() as session:
        saved = await get_request(session, tenant_id=tenant.id, request_id=request.id)
        continuation = await get_continuation(session, idempotency_key=request.id)
    assert saved is not None and saved.status == "ready"
    assert continuation is not None
    async with committing_sessionmaker.begin() as session:
        successor = await request_access(
            session, tenant_id=tenant.id, requester_account_id=asker.id,
            requester_platform_user_id="person", platform="discord",
            parent_channel_id="channel", thread_id="dm:new-repo",
            agent_id=request.agent_id, ma_agent_id="agent", agent_name="Helper",
            repo_name="one/repo", requested_work="Continue the next task", is_admin=False,
        )  # fmt: skip
    await resume_github_requests(committing_sessionmaker, _SETTINGS, None)
    async with committing_sessionmaker() as session:
        saved = await get_request(session, tenant_id=tenant.id, request_id=successor.id)
        second_wake = await get_continuation(session, idempotency_key=successor.id)
    assert saved is not None and saved.status == "open"
    assert second_wake is None, "one grant does not wake a successor request twice"


@pytest.mark.parametrize("mode_after", ["on", "off"])
async def test_dm_wake_uses_the_mode_committed_during_its_lock_wait(
    committing_sessionmaker: async_sessionmaker[AsyncSession],
    db_committing_engine: AsyncEngine,
    mode_after: str,
) -> None:
    """Two GitHub accounts: a token for the newer one's repo comes only with personal access On."""
    mode_before = "off" if mode_after == "on" else "on"
    async with committing_sessionmaker.begin() as session:
        tenant = await make_tenant(session)
        asker, admin = [await make_account(session, tenant=tenant) for _ in range(2)]
        await set_role(session, admin.id, Role.ADMIN)
        await set_feature_value(
            session, tenant_id=tenant.id, target=FeatureTarget("workspace"),
            key="github_user_access", value=mode_before, set_by=None, surface="cli",
        )  # fmt: skip
        request = await request_access(
            session, tenant_id=tenant.id, requester_account_id=asker.id,
            requester_platform_user_id="person", platform="discord",
            parent_channel_id="channel", thread_id="dm:mode-wait",
            agent_id=uuid.uuid4(), ma_agent_id="agent", agent_name="Helper",
            repo_name="two/repo", requested_work="Continue task", is_admin=False,
            required_ability="write",
        )  # fmt: skip
        await _two_github_accounts(session, request, admin.id, newer="two/repo")
    watcher = await asyncpg.connect(
        dsn=db_committing_engine.url.set(drivername="postgresql").render_as_string(
            hide_password=False
        )
    )
    running: asyncio.Task[int] | None = None
    try:
        async with committing_sessionmaker.begin() as writer:
            await writer.execute(text("SET LOCAL lock_timeout = '2s'"))
            await acquire_github_locks(writer, tenant_id=tenant.id, grants=True, workspace="share")
            writer_pid = int(await writer.scalar(text("SELECT pg_backend_pid()")))

            async def wake() -> int:
                async with committing_sessionmaker.begin() as session:
                    from daimon.core.stores.github_request_actions import go_on_with_granted_dms

                    return await go_on_with_granted_dms(session, tenant_id=tenant.id)

            running = asyncio.create_task(wake())
            async with hang_limit("direct-message wake to wait for the mode writer"):
                while not await watcher.fetchval(
                    "SELECT EXISTS (SELECT 1 FROM pg_stat_activity WHERE "
                    "$1::integer = ANY(pg_blocking_pids(pid)) "
                    "AND query LIKE '%pg_advisory_xact_lock%')",
                    writer_pid,
                ):
                    assert not running.done(), "wake ended before waiting"
            await set_feature_value(
                writer, tenant_id=tenant.id, target=FeatureTarget("workspace"),
                key="github_user_access", value=mode_after, set_by=None, surface="cli",
            )  # fmt: skip
        assert running is not None
        async with hang_limit("direct-message wake to use the committed mode"):
            assert await running == (1 if mode_after == "on" else 0)
        async with committing_sessionmaker() as session:
            saved = await get_request(session, tenant_id=tenant.id, request_id=request.id)
            work = await get_continuation(session, idempotency_key=request.id)
        assert saved is not None
        assert (saved.status, work and work.status) == (
            ("ready", "pending") if mode_after == "on" else ("open", None)
        )
    finally:
        if running is not None and not running.done():
            running.cancel()
            await asyncio.gather(running, return_exceptions=True)
        await watcher.close()


class _CancelsTheFirstDirectMessage(AsyncSession):
    """Cancel the first workspace's request on its own connection once its grants are read."""

    async def execute(self, statement: Any, params: Any = None, **kwargs: Any) -> Any:  # type: ignore[override]
        result = await super().execute(statement, params, **kwargs)
        broken: list[uuid.UUID] = self.info["broken"]
        if not broken and "FROM agent_github_grants" in str(statement):
            _, tenant_id = self.info["github_tenant_grant_lock"]
            broken.append(tenant_id)
            await super().execute(
                text("UPDATE github_access_requests SET status = 'cancelled' WHERE tenant_id = :t"),
                {"t": tenant_id},
            )
        return result


async def test_a_workspace_whose_request_cannot_go_on_does_not_stop_the_next_one(
    committing_sessionmaker: async_sessionmaker[AsyncSession], db_committing_engine: AsyncEngine
) -> None:
    requests: dict[uuid.UUID, uuid.UUID] = {}
    for number in (1, 2):
        async with committing_sessionmaker.begin() as session:
            tenant = await make_tenant(session)
            asker, admin = [await make_account(session, tenant=tenant) for _ in range(2)]
            await set_role(session, admin.id, Role.ADMIN)
            await set_feature_value(
                session, tenant_id=tenant.id, target=FeatureTarget("workspace"),
                key="github_user_access", value="on", set_by=None, surface="cli",
            )  # fmt: skip
            request = await request_access(
                session, tenant_id=tenant.id, requester_account_id=asker.id,
                requester_platform_user_id="person", platform="discord",
                parent_channel_id="channel", thread_id="dm:one", agent_id=uuid.uuid4(),
                ma_agent_id="agent", agent_name="Helper", repo_name="one/repo",
                requested_work="Continue task", is_admin=False,
            )  # fmt: skip
            await github_app_installations.upsert(
                session, installation_id=number, account_login="one", repo_full_names=["one/repo"]
            )
            await make_tenant_github_repo(
                session, tenant_id=tenant.id, repo_id=number, full_name="one/repo",
                installation_id=number,
            )  # fmt: skip
            await github_access.stage_grant(
                session, tenant_id=tenant.id, agent_id=request.agent_id, repo_id=number,
                baseline_access="none", ceiling_access="write", granted_by_account_id=admin.id,
            )  # fmt: skip
            requests[tenant.id] = request.id
    broken: list[uuid.UUID] = []
    sessions = async_sessionmaker(
        db_committing_engine,
        class_=_CancelsTheFirstDirectMessage,
        expire_on_commit=False,
        info={"broken": broken},
    )
    with structlog.testing.capture_logs() as logs:
        await resume_github_requests(sessions, _SETTINGS, None)
    [first] = broken
    [second] = requests.keys() - {first}
    async with committing_sessionmaker() as session:
        rolled_back = await get_request(session, tenant_id=first, request_id=requests[first])
        went_on = await get_request(session, tenant_id=second, request_id=requests[second])
        first_wake = await get_continuation(session, idempotency_key=requests[first])
        second_wake = await get_continuation(session, idempotency_key=requests[second])
    assert rolled_back is not None and rolled_back.status == "open"
    assert rolled_back.approved_by_account_id is None and first_wake is None
    assert went_on is not None and went_on.status == "ready" and second_wake is not None
    assert [(row["event"], row["tenant_id"]) for row in logs if row["log_level"] == "error"] == [
        ("scheduler.github_granted_dms.failed", str(first))
    ]
