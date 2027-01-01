"""Request-time GitHub answers, including the default switch-off path."""

from __future__ import annotations

import asyncio
import re
import uuid
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from typing import Any, cast

import httpx
import pytest
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import rsa
from daimon.core import github_person_answers
from daimon.core._models import (
    Account,
    AccountGitHubLink,
    AgentGitHubGrant,
    GitHubInstallationBudget,
    GitHubPersonSwitch,
    GitHubUserLink,
    TenantGitHubRepo,
)
from daimon.core.config import DatabaseSettings, GithubAppSettings, Settings
from daimon.core.github_person_answers import _fill, ensure, reach_for_request
from daimon.core.github_person_epoch import person_access_epoch
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.stores import (
    external_ids,
    github_access,
    github_installation_budget,
    github_user_access,
)
from daimon.core.stores.domain import FeatureTarget
from daimon.core.stores.external_ids import ExternalId
from daimon.core.stores.feature_values import set_feature_value
from daimon.core.stores.github_access_requests import get_request, request_access, resume_settled
from daimon.core.stores.github_person_identity import resolve
from daimon.core.stores.github_user_access import DueAnswer
from daimon.core.stores.task_continuations import get_continuation
from daimon.testing.eventually import eventually
from daimon.testing.factories import (
    make_account,
    make_github_app_installation,
    make_tenant,
    make_tenant_github_repo,
)
from daimon.testing.github_api import GitHubUsers
from daimon.testing.hang_limit import hang_limit
from daimon.testing.stopped_clock import stopped_clock
from pydantic import PostgresDsn, SecretStr
from sqlalchemy import event, func, select, text, update
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from structlog.testing import capture_logs

NOW = datetime.now(UTC).replace(microsecond=0)
INSTALLATION = 4401
REPOS = (6101, 6102)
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


def _settings(app: GithubAppSettings = APP) -> Settings:
    url = PostgresDsn("postgresql+asyncpg://u:p@localhost/d")
    return Settings.model_validate({"database": DatabaseSettings(url=url), "github_app": app})


async def _world(
    sessions: async_sessionmaker[AsyncSession], *, repos: int = 2, linked: bool = True
) -> tuple[uuid.UUID, uuid.UUID, uuid.UUID]:
    async with sessions.begin() as session:
        tenant = await make_tenant(session)
        person = await make_account(session, tenant=tenant)
        agent_id = derive_agent_uuid(tenant_id=tenant.id, ma_agent_id="agent-example")
        if linked:
            await external_ids.link(
                session,
                tenant_id=tenant.id,
                account_id=person.id,
                tie=ExternalId("github", "9001", "imported", label="account-one"),
            )
        names = [f"example/repo-{number}" for number in range(repos)]
        await make_github_app_installation(
            session,
            installation_id=INSTALLATION,
            account_login="example",
            repo_full_names=names,
            github_repo_full_names=names,
        )
        for number, name in enumerate(names):
            await make_tenant_github_repo(
                session,
                tenant_id=tenant.id,
                repo_id=REPOS[0] + number,
                full_name=name,
                installation_id=INSTALLATION,
            )
            session.add(
                AgentGitHubGrant(
                    tenant_id=tenant.id,
                    agent_id=agent_id,
                    repo_id=REPOS[0] + number,
                    baseline_access="write",
                    ceiling_access="write",
                    is_working_repo=False,
                )
            )
        await session.flush()
    return tenant.id, agent_id, person.id


class _PausingIdentitySessions:
    def __init__(self, sessions: async_sessionmaker[AsyncSession]) -> None:
        self.sessions = sessions
        self.identity_read = asyncio.Event()
        self.resume = asyncio.Event()

    @asynccontextmanager
    async def __call__(self) -> AsyncIterator[AsyncSession]:
        async with self.sessions() as session:
            yield session
        self.identity_read.set()
        await self.resume.wait()

    def begin(self) -> object:
        return self.sessions.begin()


class _NotifyingIdentitySessions:
    def __init__(self, sessions: async_sessionmaker[AsyncSession]) -> None:
        self.sessions = sessions
        self.entered = asyncio.Event()

    @asynccontextmanager
    async def __call__(self) -> AsyncIterator[AsyncSession]:
        self.entered.set()
        async with self.sessions() as session:
            yield session

    def begin(self) -> object:
        return self.sessions.begin()


@pytest.mark.asyncio
async def test_switch_off_keeps_the_existing_grants_without_asking_github(
    committing_sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    tenant, agent, person = await _world(committing_sessionmaker)
    async with committing_sessionmaker.begin() as session:
        inventory = await github_access.agent_repository_inventory(
            session, tenant_id=tenant, agent_id=agent
        )

    def refuse(request: httpx.Request) -> httpx.Response:
        raise AssertionError(f"GitHub was called while Off: {request.method}")

    engine = committing_sessionmaker.kw["bind"]
    statements: list[str] = []

    def observe_statement(
        connection: object, cursor: object, statement: str, *args: object
    ) -> None:
        statements.append(statement)

    event.listen(engine.sync_engine, "before_cursor_execute", observe_statement)
    try:
        async with httpx.AsyncClient(transport=httpx.MockTransport(refuse)) as http:
            reach = await reach_for_request(
                committing_sessionmaker, _settings(), None, tenant, agent, person, http=http
            )
    finally:
        event.remove(engine.sync_engine, "before_cursor_execute", observe_statement)
    assert not any(re.search(r"\b(INSERT|UPDATE|DELETE)\b", query, re.I) for query in statements)
    assert not any("pg_advisory_xact_lock" in query for query in statements)
    assert reach.mode == "off" and reach.epoch is None
    assert [(repo.repo_id, level) for _, repo, level in reach.rows] == [
        (repo.repo_id, "write") for _, repo in inventory
    ]
    async with committing_sessionmaker() as session:
        assert await session.scalar(select(func.count()).select_from(GitHubInstallationBudget)) == 0


@pytest.mark.asyncio
async def test_link_soon_after_unlinked_request_still_fetches_and_continues(
    committing_sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    tenant, agent, person = await _world(committing_sessionmaker, repos=1, linked=False)
    async with committing_sessionmaker.begin() as session:
        await set_feature_value(
            session,
            tenant_id=tenant,
            target=FeatureTarget("workspace"),
            key="github_user_access",
            value="on",
            set_by=None,
            surface="cli",
        )
        saved = await request_access(
            session,
            tenant_id=tenant,
            requester_account_id=person,
            requester_platform_user_id="person",
            platform="discord",
            parent_channel_id="channel",
            thread_id="thread",
            agent_id=agent,
            ma_agent_id="agent-example",
            agent_name="Helper",
            repo_name="example/repo-0",
            requested_work="Continue the task",
            is_admin=False,
            waits_for="person",
        )
    api = GitHubUsers(
        logins={9001: "account-one"},
        installations={INSTALLATION: {6101: "private"}},
        permissions={(6101, 9001): "write"},
    )
    async with httpx.AsyncClient(transport=httpx.MockTransport(api)) as http:
        await ensure(
            committing_sessionmaker,
            _settings(),
            None,
            tenant,
            agent,
            person,
            mode="on",
            wait=None,
            http=http,
        )
        async with committing_sessionmaker.begin() as session:
            await external_ids.link(
                session,
                tenant_id=tenant,
                account_id=person,
                tie=ExternalId("github", "9001", "imported", label="account-one"),
            )
        reach = await reach_for_request(
            committing_sessionmaker,
            _settings(),
            None,
            tenant,
            agent,
            person,
            wait=None,
            http=http,
        )
    assert reach.settled and reach.state == "known"
    assert any("/collaborators/account-one/permission" in path for _, path, _ in api.seen)
    pending, continued = await resume_settled(
        committing_sessionmaker, _settings(), None, tenant, person
    )
    assert [row.id for row in pending] == [saved.id]
    assert continued == {saved.id}
    async with committing_sessionmaker() as session:
        request = await get_request(session, tenant_id=tenant, request_id=saved.id)
        assert request is not None and request.status == "ready"
        assert await get_continuation(session, idempotency_key=saved.id) is not None


@pytest.mark.asyncio
async def test_switching_github_account_fetches_within_pair_pause(
    committing_sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    tenant, agent, person = await _world(committing_sessionmaker, repos=1)
    api = GitHubUsers(
        logins={9001: "account-one", 9002: "account-two"},
        installations={INSTALLATION: {6101: "private"}},
        permissions={(6101, 9001): "read", (6101, 9002): "write"},
    )
    instant = datetime.now(UTC)
    async with httpx.AsyncClient(transport=httpx.MockTransport(api)) as http:
        await ensure(
            committing_sessionmaker,
            _settings(),
            None,
            tenant,
            agent,
            person,
            mode="on",
            wait=None,
            http=http,
            now=instant,
        )
        async with committing_sessionmaker.begin() as session:
            await external_ids.link(
                session,
                tenant_id=tenant,
                account_id=person,
                tie=ExternalId("github", "9002", "imported", label="account-two"),
            )
        await ensure(
            committing_sessionmaker,
            _settings(),
            None,
            tenant,
            agent,
            person,
            mode="on",
            wait=None,
            http=http,
            now=instant + timedelta(seconds=1),
        )
    assert any("/collaborators/account-two/permission" in path for _, path, _ in api.seen)
    async with committing_sessionmaker() as session:
        answers, _ = await github_user_access.load(
            session, tenant_id=tenant, accounts={person: 9002}, repo_ids={6101}
        )
    assert answers[(person, 6101)].level == "write"


async def test_an_earlier_identity_check_cannot_replace_the_new_accounts_answer(
    committing_sessionmaker: async_sessionmaker[AsyncSession], monkeypatch: pytest.MonkeyPatch
) -> None:
    tenant, agent, person = await _world(committing_sessionmaker, repos=1)
    api = GitHubUsers(
        logins={9001: "account-one", 9002: "account-two"},
        installations={INSTALLATION: {6101: "private"}},
        permissions={(6101, 9001): "read", (6101, 9002): "write"},
    )
    instant = datetime.now(UTC)
    clock = [instant]

    class CheckClock(datetime):
        @classmethod
        def now(cls, tz: object = None) -> datetime:
            assert tz is UTC
            return clock[0]

    monkeypatch.setattr(github_person_answers, "datetime", CheckClock)
    first_identity_read = asyncio.Event()
    resume_first = asyncio.Event()
    first_session = True

    @asynccontextmanager
    async def session_after_identity() -> AsyncIterator[AsyncSession]:
        nonlocal first_session
        pause = first_session
        first_session = False
        async with committing_sessionmaker() as session:
            yield session
        if pause:
            first_identity_read.set()
            await resume_first.wait()

    class PausingSessions:
        def __call__(self) -> object:
            return session_after_identity()

        def begin(self) -> object:
            return committing_sessionmaker.begin()

    sessions = cast(async_sessionmaker[AsyncSession], PausingSessions())
    async with httpx.AsyncClient(transport=httpx.MockTransport(api)) as http:
        first = asyncio.create_task(
            ensure(
                sessions, _settings(), None, tenant, agent, person, mode="on", wait=None, http=http
            )
        )
        try:
            async with hang_limit("first check to read the old identity"):
                await first_identity_read.wait()
            async with committing_sessionmaker.begin() as session:
                await external_ids.link(
                    session,
                    tenant_id=tenant,
                    account_id=person,
                    tie=ExternalId("github", "9002", "imported", label="account-two"),
                )
            clock[0] = instant + timedelta(seconds=1)
            second = asyncio.create_task(
                ensure(
                    sessions,
                    _settings(),
                    None,
                    tenant,
                    agent,
                    person,
                    mode="on",
                    wait=None,
                    http=http,
                    now=instant + timedelta(seconds=1),
                )
            )
            resume_first.set()
            await first
            await second
            clock[0] = instant + timedelta(seconds=2)
        finally:
            resume_first.set()
            await first
    async with committing_sessionmaker() as session:
        answers, _ = await github_user_access.load(
            session, tenant_id=tenant, accounts={person: 9002}, repo_ids={6101}
        )
    assert answers[(person, 6101)].level == "write"
    assert answers[(person, 6101)].checked_at == instant + timedelta(seconds=1)
    seen = list(api.seen)
    async with httpx.AsyncClient(transport=httpx.MockTransport(api)) as http:
        await ensure(
            committing_sessionmaker,
            _settings(),
            None,
            tenant,
            agent,
            person,
            mode="on",
            wait=None,
            http=http,
            now=instant + timedelta(seconds=3),
        )
    assert api.seen == seen, "the new account's pair pause survives the older check"


async def test_a_resuming_old_account_cannot_reset_the_new_accounts_pause(
    committing_sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    sessions = committing_sessionmaker
    tenant, agent, person = await _world(sessions, repos=1)
    api = GitHubUsers(
        logins={9001: "account-one", 9002: "account-two", 9003: "account-three"},
        installations={INSTALLATION: {6101: "private"}},
        permissions={(6101, 9001): "read", (6101, 9002): "read", (6101, 9003): "write"},
    )
    pause = _PausingIdentitySessions(sessions)
    second_sessions = _NotifyingIdentitySessions(sessions)
    instant = datetime.now(UTC)
    pair = (asyncio.get_running_loop(), tenant, agent, person)
    async with httpx.AsyncClient(transport=httpx.MockTransport(api)) as http:
        await ensure(
            sessions,
            _settings(),
            None,
            tenant,
            agent,
            person,
            mode="on",
            wait=None,
            http=http,
            now=instant,
        )
        async with sessions.begin() as session:
            await external_ids.link(
                session,
                tenant_id=tenant,
                account_id=person,
                tie=ExternalId("github", "9002", "imported", label="account-two"),
            )
        first = asyncio.create_task(
            ensure(
                cast(async_sessionmaker[AsyncSession], pause),
                _settings(),
                None,
                tenant,
                agent,
                person,
                mode="on",
                wait=None,
                http=http,
                now=instant + timedelta(seconds=1),
            )
        )
        second: asyncio.Task[None] | None = None
        try:
            async with hang_limit("first check to read the old account"):
                await pause.identity_read.wait()
            async with sessions.begin() as session:
                await external_ids.link(
                    session,
                    tenant_id=tenant,
                    account_id=person,
                    tie=ExternalId("github", "9003", "imported", label="account-three"),
                )
            second = asyncio.create_task(
                ensure(
                    cast(async_sessionmaker[AsyncSession], second_sessions),
                    _settings(),
                    None,
                    tenant,
                    agent,
                    person,
                    mode="on",
                    wait=None,
                    http=http,
                    now=instant + timedelta(seconds=2),
                )
            )
            with stopped_clock() as clock:
                await clock.settle()
            assert not second_sessions.entered.is_set(), "second check waits for the pair lock"
            assert not second.done()
        finally:
            pause.resume.set()
            await first
            if second is not None:
                await second
        current = github_person_answers._active[pair]
        assert current[0] == 9003
        assert github_person_answers._finished[pair][0] is current[1]
        seen = list(api.seen)
        await ensure(
            sessions,
            _settings(),
            None,
            tenant,
            agent,
            person,
            mode="on",
            wait=None,
            http=http,
            now=instant + timedelta(seconds=3),
        )
        assert api.seen == seen, "the new account's pause survives the older check"


async def test_two_checks_for_a_new_account_join_one_fill(
    committing_sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    sessions = committing_sessionmaker
    tenant, agent, person = await _world(sessions, repos=1)
    api = GitHubUsers(
        logins={9001: "account-one", 9002: "account-two"},
        installations={INSTALLATION: {6101: "private"}},
        permissions={(6101, 9001): "read", (6101, 9002): "write"},
    )
    pause = _PausingIdentitySessions(sessions)
    second_sessions = _NotifyingIdentitySessions(sessions)
    instant = datetime.now(UTC)
    pair = (asyncio.get_running_loop(), tenant, agent, person)
    async with httpx.AsyncClient(transport=httpx.MockTransport(api)) as http:
        await ensure(
            sessions,
            _settings(),
            None,
            tenant,
            agent,
            person,
            mode="on",
            wait=None,
            http=http,
            now=instant,
        )
        async with sessions.begin() as session:
            await external_ids.link(
                session,
                tenant_id=tenant,
                account_id=person,
                tie=ExternalId("github", "9002", "imported", label="account-two"),
            )
        first = asyncio.create_task(
            ensure(
                cast(async_sessionmaker[AsyncSession], pause),
                _settings(),
                None,
                tenant,
                agent,
                person,
                mode="on",
                wait=None,
                http=http,
                now=instant + timedelta(seconds=1),
            )
        )
        second: asyncio.Task[None] | None = None
        try:
            async with hang_limit("first check to read the new account"):
                await pause.identity_read.wait()
            second = asyncio.create_task(
                ensure(
                    cast(async_sessionmaker[AsyncSession], second_sessions),
                    _settings(),
                    None,
                    tenant,
                    agent,
                    person,
                    mode="on",
                    wait=None,
                    http=http,
                    now=instant + timedelta(seconds=2),
                )
            )
            with stopped_clock() as clock:
                await clock.settle()
            assert not second_sessions.entered.is_set(), "second check waits for the pair lock"
            assert not second.done()
        finally:
            pause.resume.set()
            await first
            if second is not None:
                await second
        assert github_person_answers._active[pair][0] == 9002
        permissions = [path for _, path, _ in api.seen if "/collaborators/account-two/" in path]
        assert len(permissions) == 1, "both checks join the same fill"


async def test_switching_back_to_a_recent_account_fetches_again(
    committing_sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    tenant, agent, person = await _world(committing_sessionmaker, repos=1)
    api = GitHubUsers(
        logins={9001: "account-one", 9002: "account-two"},
        installations={INSTALLATION: {6101: "private"}},
        permissions={(6101, 9001): "write", (6101, 9002): "read"},
    )
    instant = datetime.now(UTC)
    async with httpx.AsyncClient(transport=httpx.MockTransport(api)) as http:
        for offset, number, login in (
            (0, 9001, "account-one"),
            (1, 9002, "account-two"),
            (2, 9001, "account-one"),
        ):
            if offset:
                async with committing_sessionmaker.begin() as session:
                    await external_ids.link(
                        session,
                        tenant_id=tenant,
                        account_id=person,
                        tie=ExternalId("github", str(number), "imported", label=login),
                    )
            await ensure(
                committing_sessionmaker,
                _settings(),
                None,
                tenant,
                agent,
                person,
                mode="on",
                wait=None,
                http=http,
                now=instant + timedelta(seconds=offset),
            )
        reach = await reach_for_request(
            committing_sessionmaker,
            _settings(),
            None,
            tenant,
            agent,
            person,
            wait=None,
            http=http,
        )
    permissions = [path for _, path, _ in api.seen if "/collaborators/" in path]
    assert len(permissions) == 3
    assert permissions[-1].endswith("/collaborators/account-one/permission")
    assert reach.state == "known" and reach.settled


@pytest.mark.parametrize("caller", ["unlinked", "broken", "no_person"])
async def test_a_missing_active_account_keeps_the_pair_pause(
    committing_sessionmaker: async_sessionmaker[AsyncSession],
    caller: str,
) -> None:
    tenant, agent, person = await _world(committing_sessionmaker, repos=1, linked=False)
    if caller == "broken":
        async with committing_sessionmaker.begin() as session:
            session.add(
                GitHubUserLink(
                    github_user_id=9001,
                    login="account-one",
                    encrypted_access_token=b"encrypted",
                    access_expires_at=datetime.now(UTC) + timedelta(hours=1),
                    status="broken",
                )
            )
            await session.flush()
            session.add(
                AccountGitHubLink(
                    account_id=person,
                    github_user_id=9001,
                    platform="discord",
                    platform_user_id="person",
                    verified_via="discord_oauth",
                )
            )
    api = GitHubUsers(
        logins={9001: "account-one"},
        installations={INSTALLATION: {6101: "private"}},
        permissions={},
        failed_paths={"/installation/repositories"},
    )
    asker = github_access.NoPerson.NO_ACCOUNT if caller == "no_person" else person
    instant = datetime.now(UTC)
    async with httpx.AsyncClient(transport=httpx.MockTransport(api)) as http:
        for offset in (0, 1):
            await ensure(
                committing_sessionmaker,
                _settings(),
                None,
                tenant,
                agent,
                asker,
                mode="on",
                wait=None,
                http=http,
                now=instant + timedelta(seconds=offset),
            )
    listings = [path for _, path, _ in api.seen if "/installation/repositories" in path]
    assert len(listings) == 1


async def test_repaired_link_fetches_after_broken_link_pause(
    committing_sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    tenant, agent, person = await _world(committing_sessionmaker, repos=1, linked=False)
    async with committing_sessionmaker.begin() as session:
        session.add(
            GitHubUserLink(
                github_user_id=9001,
                login="account-one",
                encrypted_access_token=b"encrypted",
                access_expires_at=datetime.now(UTC) + timedelta(hours=1),
                status="broken",
            )
        )
        await session.flush()
        session.add(
            AccountGitHubLink(
                account_id=person,
                github_user_id=9001,
                platform="discord",
                platform_user_id="person",
                verified_via="discord_oauth",
            )
        )
    api = GitHubUsers(
        logins={9001: "account-one"},
        installations={INSTALLATION: {6101: "private"}},
        permissions={(6101, 9001): "write"},
    )
    instant = datetime.now(UTC)
    async with httpx.AsyncClient(transport=httpx.MockTransport(api)) as http:
        await ensure(
            committing_sessionmaker,
            _settings(),
            None,
            tenant,
            agent,
            person,
            mode="on",
            wait=None,
            http=http,
            now=instant,
        )
        async with committing_sessionmaker.begin() as session:
            await session.execute(
                update(GitHubUserLink)
                .where(
                    GitHubUserLink.github_user_id == 9001,
                )
                .values(status="active")
            )
        await ensure(
            committing_sessionmaker,
            _settings(),
            None,
            tenant,
            agent,
            person,
            mode="on",
            wait=None,
            http=http,
            now=instant + timedelta(seconds=1),
        )
    assert any("/collaborators/account-one/permission" in path for _, path, _ in api.seen)


async def test_fill_uses_the_identity_resolved_before_the_link_changes(
    committing_sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    tenant, agent, person = await _world(committing_sessionmaker, repos=1)
    async with committing_sessionmaker() as session:
        identity = await resolve(session, account_id=person)
    assert identity is not None and identity.github_user_id == 9001
    async with committing_sessionmaker.begin() as session:
        await external_ids.link(
            session,
            tenant_id=tenant,
            account_id=person,
            tie=ExternalId("github", "9002", "imported", label="account-two"),
        )
    api = GitHubUsers(
        logins={9001: "account-one", 9002: "account-two"},
        installations={INSTALLATION: {6101: "private"}},
        permissions={(6101, 9001): "write", (6101, 9002): "read"},
    )
    async with httpx.AsyncClient(transport=httpx.MockTransport(api)) as http:
        await _fill(
            committing_sessionmaker,
            _settings(),
            tenant,
            agent,
            person,
            identity=identity,
            background=False,
            http=http,
            now=datetime.now(UTC),
        )
    permissions = [path for _, path, _ in api.seen if "/collaborators/" in path]
    assert len(permissions) == 1
    assert permissions[0].endswith("/collaborators/account-one/permission")


async def test_an_older_fill_finishing_late_cannot_replace_the_newer_pause(
    committing_sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    tenant, agent, person = await _world(committing_sessionmaker, repos=1)
    release = asyncio.Event()
    older_api = GitHubUsers(
        logins={9001: "account-one"},
        installations={INSTALLATION: {6101: "private"}},
        permissions={(6101, 9001): "read"},
        failed_paths={"/installation/repositories"},
        release=release,
    )
    newer_api = GitHubUsers(
        logins={9002: "account-two"},
        installations={INSTALLATION: {6101: "private"}},
        permissions={(6101, 9002): "write"},
        failed_paths={"/installation/repositories"},
    )
    instant = datetime.now(UTC)

    async def older_started() -> bool:
        return older_api.permission_started > 0

    async with (
        httpx.AsyncClient(transport=httpx.MockTransport(older_api)) as older_http,
        httpx.AsyncClient(transport=httpx.MockTransport(newer_api)) as newer_http,
    ):
        older = asyncio.create_task(
            ensure(
                committing_sessionmaker,
                _settings(),
                None,
                tenant,
                agent,
                person,
                mode="on",
                wait=None,
                http=older_http,
                now=instant,
            )
        )
        try:
            assert await eventually(older_started)
            async with committing_sessionmaker.begin() as session:
                await external_ids.link(
                    session,
                    tenant_id=tenant,
                    account_id=person,
                    tie=ExternalId("github", "9002", "imported", label="account-two"),
                )
            await ensure(
                committing_sessionmaker,
                _settings(),
                None,
                tenant,
                agent,
                person,
                mode="on",
                wait=None,
                http=newer_http,
                now=instant + timedelta(seconds=1),
            )
        finally:
            release.set()
            await older
        before = len(newer_api.seen)
        await ensure(
            committing_sessionmaker,
            _settings(),
            None,
            tenant,
            agent,
            person,
            mode="on",
            wait=None,
            http=newer_http,
            now=instant + timedelta(seconds=2),
        )
    assert len(newer_api.seen) == before
    async with committing_sessionmaker() as session:
        answers, _ = await github_user_access.load(
            session,
            tenant_id=tenant,
            accounts={person: 9002},
            repo_ids={6101},
        )
    assert answers[(person, 6101)].level == "write"


@pytest.mark.parametrize("before,after", [("off", "on"), ("on", "off")])
async def test_switch_flip_during_fill_returns_matching_mode_and_epoch(
    committing_sessionmaker: async_sessionmaker[AsyncSession], before: str, after: str
) -> None:
    tenant, agent, person = await _world(committing_sessionmaker)

    async def set_mode(mode: str) -> None:
        async with committing_sessionmaker.begin() as session:
            await set_feature_value(
                session,
                tenant_id=tenant,
                target=FeatureTarget("workspace"),
                key="github_user_access",
                value=mode,
                set_by=None,
                surface="cli",
            )

    await set_mode(before)
    release = asyncio.Event()
    api = GitHubUsers(
        logins={9001: "account-one"},
        installations={INSTALLATION: {6101: "private", 6102: "public"}},
        permissions={(6101, 9001): "read"},
        release=release,
    )

    async def started() -> bool:
        return api.permission_started > 0

    async with httpx.AsyncClient(transport=httpx.MockTransport(api)) as http:
        running = asyncio.create_task(
            reach_for_request(
                committing_sessionmaker,
                _settings(),
                None,
                tenant,
                agent,
                person,
                wait=None,
                evaluate="on" if before == "off" else "live",
                http=http,
            )
        )
        assert await eventually(started)
        await set_mode(after)
        release.set()
        reach = await running
    assert reach.mode == after
    assert (reach.epoch is not None) == (after == "on")
    async with committing_sessionmaker() as session:
        mark = await session.get(GitHubPersonSwitch, (tenant, agent))
    assert (mark is not None) == (after == "on")


@pytest.mark.parametrize("before,after", [("off", "on"), ("on", "off")])
async def test_switch_flip_while_epoch_lock_is_held_uses_the_latest_mode(
    committing_sessionmaker: async_sessionmaker[AsyncSession], before: str, after: str
) -> None:
    tenant, agent, person = await _world(committing_sessionmaker)

    async def set_mode(mode: str) -> None:
        async with committing_sessionmaker.begin() as session:
            await set_feature_value(
                session,
                tenant_id=tenant,
                target=FeatureTarget("workspace"),
                key="github_user_access",
                value=mode,
                set_by=None,
                surface="cli",
            )

    await set_mode(before)
    original = await person_access_epoch(committing_sessionmaker, tenant, agent, "on")
    assert original is not None
    waiting = asyncio.Event()
    engine = committing_sessionmaker.kw["bind"]

    def saw_lock(connection: object, cursor: object, statement: str, *args: object) -> None:
        if "pg_advisory_xact_lock" in statement:
            waiting.set()

    async with committing_sessionmaker.begin() as holder:
        await holder.execute(
            text("SELECT pg_advisory_xact_lock(hashtextextended(:key, 0))"),
            {"key": f"github-person:{tenant}:{agent}"},
        )
        event.listen(engine.sync_engine, "before_cursor_execute", saw_lock)
        try:
            request = asyncio.create_task(
                reach_for_request(
                    committing_sessionmaker,
                    _settings(GithubAppSettings()),
                    None,
                    tenant,
                    agent,
                    person,
                )
            )
            async with hang_limit("request to wait for the epoch lock"):
                await waiting.wait()
            await set_feature_value(
                holder,
                tenant_id=tenant,
                target=FeatureTarget("workspace"),
                key="github_user_access",
                value=after,
                set_by=None,
                surface="cli",
            )
        finally:
            event.remove(engine.sync_engine, "before_cursor_execute", saw_lock)
    reach = await request
    assert reach.mode == after
    async with committing_sessionmaker() as session:
        mark = await session.get(GitHubPersonSwitch, (tenant, agent))
    if after == "on":
        assert mark is not None and reach.epoch == mark.on_since.isoformat() == original
    else:
        assert mark is None and reach.epoch is None


async def test_a_fill_keeps_permissions_and_visibility(
    committing_sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    tenant, agent, person = await _world(committing_sessionmaker)
    api = GitHubUsers(
        logins={9001: "account-one"},
        installations={INSTALLATION: {6101: "private", 6102: "public"}},
        permissions={(6101, 9001): "write", (6102, 9001): "read"},
    )
    async with httpx.AsyncClient(transport=httpx.MockTransport(api)) as http:
        await ensure(
            committing_sessionmaker,
            _settings(),
            None,
            tenant,
            agent,
            person,
            mode="on",
            wait=None,
            http=http,
            now=NOW,
        )
    async with committing_sessionmaker() as session:
        answers, facts = await github_user_access.load(
            session, tenant_id=tenant, accounts={person: 9001}, repo_ids=REPOS
        )
    assert {repo: answer.level for (_, repo), answer in answers.items()} == {
        6101: "write",
        6102: "read",
    }
    assert {repo: fact.visibility for repo, fact in facts.items()} == {
        6101: "private",
        6102: "public",
    }
    assert len(api.seen) == 4, "one token, one listing page, two permission calls"


async def test_background_skips_cold_hour_floor_and_refreshes_conditional_answer(
    committing_sessionmaker: async_sessionmaker[AsyncSession], monkeypatch: pytest.MonkeyPatch
) -> None:
    tenant, agent, person = await _world(committing_sessionmaker, repos=3)
    async with committing_sessionmaker.begin() as session:
        await make_github_app_installation(
            session,
            installation_id=4402,
            account_login="another",
            repo_full_names=["example/repo-2"],
            github_repo_full_names=["example/repo-2"],
        )
        await session.execute(
            update(TenantGitHubRepo)
            .where(
                TenantGitHubRepo.tenant_id == tenant,
                TenantGitHubRepo.repo_id == 6103,
            )
            .values(installation_id=4402)
        )
        await github_user_access.put_answer(
            session,
            tenant_id=tenant,
            due=DueAnswer(person, 6101, 9001, "account-one", None, INSTALLATION),
            login="account-one",
            level="read",
            etag='W/"held"',
            now=NOW,
            fresh_until=NOW + timedelta(minutes=20),
        )
    assert (
        await github_installation_budget.admit(
            committing_sessionmaker,
            INSTALLATION,
            background=False,
            conditional=False,
        )
        == 1
    )
    reset_at = datetime.now(UTC) + timedelta(minutes=50)
    await github_installation_budget.observe(
        committing_sessionmaker,
        INSTALLATION,
        httpx.Response(
            200,
            headers={
                "x-ratelimit-limit": "1000",
                "x-ratelimit-remaining": "400",
                "x-ratelimit-reset": str(int(reset_at.timestamp())),
            },
        ),
        limited=False,
    )
    api = GitHubUsers(
        logins={9001: "account-one"},
        installations={INSTALLATION: {6101: "private", 6102: "private"}, 4402: {6103: "private"}},
        permissions={(6101, 9001): "write", (6103, 9001): "read"},
        remaining=1000,
        hour_limit=1000,
        hour_reset_at=reset_at,
    )

    async def no_sleep(seconds: float) -> None:
        raise AssertionError(f"background fill tried to sleep {seconds} seconds")

    async with httpx.AsyncClient(transport=httpx.MockTransport(api)) as http:
        with monkeypatch.context() as patch:
            patch.setattr(asyncio, "sleep", no_sleep)
            measured = await ensure(
                committing_sessionmaker,
                _settings(),
                None,
                tenant,
                agent,
                person,
                mode="on",
                wait=None,
                background=True,
                http=http,
            )
    assert measured is not None
    assert (measured.answers_fetched, measured.answers_refreshed) == (2, 0)
    paths = [path for _, path, _ in api.seen]
    assert len([path for path in paths if "/access_tokens" in path]) == 2
    assert len([path for path in paths if "/collaborators/" in path]) == 2
    assert any("/6101/" in path for path in paths)
    assert any("/6103/" in path for path in paths)
    assert not any("/6102/" in path for path in paths)
    async with committing_sessionmaker() as session:
        answers, _ = await github_user_access.load(
            session,
            tenant_id=tenant,
            accounts={person: 9001},
            repo_ids=(6101, 6102, 6103),
        )
    assert answers[(person, 6101)].level == "write"
    assert (person, 6102) not in answers
    assert answers[(person, 6103)].level == "read"


async def test_one_fill_counts_a_conditional_refresh_and_a_cold_answer_separately(
    committing_sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    tenant, agent, person = await _world(committing_sessionmaker)
    api = GitHubUsers(
        logins={9001: "account-one"},
        installations={INSTALLATION: {6101: "private", 6102: "private"}},
        permissions={(6101, 9001): "read", (6102, 9001): "write"},
    )
    async with httpx.AsyncClient(transport=httpx.MockTransport(api)) as http:
        held = await http.get(
            "https://api.github.com/repositories/6101/collaborators/account-one/permission",
            headers={"Authorization": f"Bearer token-{INSTALLATION}"},
        )
    assert held.status_code == 200 and held.headers.get("etag")
    async with committing_sessionmaker.begin() as session:
        await github_user_access.put_answer(
            session,
            tenant_id=tenant,
            due=DueAnswer(person, 6101, 9001, "account-one", None, INSTALLATION),
            login="account-one",
            level="read",
            etag=held.headers["etag"],
            now=NOW,
            fresh_until=NOW + timedelta(minutes=20),
        )
    async with httpx.AsyncClient(transport=httpx.MockTransport(api)) as http:
        measured = await ensure(
            committing_sessionmaker,
            _settings(),
            None,
            tenant,
            agent,
            person,
            mode="on",
            wait=None,
            http=http,
            now=NOW,
        )
    assert measured is not None and measured.complete
    assert (measured.answers_fetched, measured.answers_refreshed) == (1, 1)


async def test_a_failed_fill_is_the_same_answer_joined_or_over(
    committing_sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    tenant, agent, person = await _world(committing_sessionmaker)
    asked, fail = asyncio.Event(), asyncio.Event()

    async def broken(request: httpx.Request) -> httpx.Response:
        asked.set()
        await fail.wait()
        raise TypeError("an error the fill does not expect")

    async def reach(sessions: async_sessionmaker[AsyncSession]) -> tuple[str, bool]:
        got = await reach_for_request(
            sessions, _settings(), None, tenant, agent, person, None, evaluate="on", http=http
        )
        return got.state, got.settled

    second = _NotifyingIdentitySessions(committing_sessionmaker)
    async with httpx.AsyncClient(transport=httpx.MockTransport(broken)) as http:
        with capture_logs() as logs:
            async with hang_limit("the failed fill"):
                starts = asyncio.create_task(reach(committing_sessionmaker))
                await asked.wait()
                joins = asyncio.create_task(reach(cast(Any, second)))
                # From here to the join it holds the pair's lock, which the fill needs to end.
                await second.entered.wait()
                fail.set()
                assert await asyncio.gather(starts, joins, return_exceptions=True) == [
                    ("waiting", False),
                    ("waiting", False),
                ]
                assert await reach(committing_sessionmaker) == ("waiting", False), "it is over"
    failures = [log for log in logs if log["event"] == "github_person.fill_failed"]
    assert [(log["log_level"], log["error_type"]) for log in failures] == [("error", "TypeError")]


async def test_a_failed_fill_is_measured_as_incomplete(
    committing_sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    tenant, agent, person = await _world(committing_sessionmaker)

    def broken(request: httpx.Request) -> httpx.Response:
        raise TypeError("an error the fill does not expect")

    async with httpx.AsyncClient(transport=httpx.MockTransport(broken)) as http:
        measured = await ensure(
            committing_sessionmaker, _settings(), None, tenant, agent, person,
            mode="on", wait=None, http=http,
        )  # fmt: skip
    assert measured is not None
    assert (measured.answers_fetched, measured.complete) == (0, False)


async def test_a_cancelled_fill_stays_cancelled(
    committing_sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    tenant, agent, person = await _world(committing_sessionmaker)
    asked = asyncio.Event()

    async def hangs(request: httpx.Request) -> httpx.Response:
        asked.set()
        await asyncio.Event().wait()
        raise AssertionError("never answers")

    async with (
        httpx.AsyncClient(transport=httpx.MockTransport(hangs)) as http,
        hang_limit("the cancelled fill"),
    ):
        waits = asyncio.create_task(
            ensure(
                committing_sessionmaker,
                _settings(),
                None,
                tenant,
                agent,
                person,
                mode="on",
                wait=None,
                http=http,
            )
        )
        await asked.wait()
        [fill] = [
            task for (pair, _), task in github_person_answers._fills.items() if pair[3] == person
        ]
        fill.cancel()
        with pytest.raises(asyncio.CancelledError):
            await waits


async def test_reach_uses_held_answers_and_marks_each_switch_on(
    committing_sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    tenant, agent, person = await _world(committing_sessionmaker)
    api = GitHubUsers(
        logins={9001: "account-one"},
        installations={INSTALLATION: {6101: "private", 6102: "public"}},
        permissions={(6101, 9001): "write", (6102, 9001): "read"},
    )
    async with httpx.AsyncClient(transport=httpx.MockTransport(api)) as http:
        await ensure(
            committing_sessionmaker,
            _settings(),
            None,
            tenant,
            agent,
            person,
            mode="on",
            wait=None,
            http=http,
            now=NOW,
        )

    async def set_mode(value: str) -> None:
        async with committing_sessionmaker.begin() as session:
            await set_feature_value(
                session,
                tenant_id=tenant,
                target=FeatureTarget("workspace"),
                key="github_user_access",
                value=value,
                set_by=None,
                surface="cli",
            )

    await set_mode("on")
    first = await reach_for_request(
        committing_sessionmaker,
        _settings(GithubAppSettings()),
        None,
        tenant,
        agent,
        person,
    )
    assert first.mode == "on" and first.settled and first.epoch is not None
    assert [(repo.repo_id, level) for _, repo, level in first.rows] == [
        (6101, "write"),
        (6102, "read"),
    ]
    async with committing_sessionmaker.begin() as session:
        unlinked = Account(tenant_id=tenant)
        session.add(unlinked)
        await session.flush()
        unlinked_id = unlinked.id
    no_tie = await reach_for_request(
        committing_sessionmaker,
        _settings(GithubAppSettings()),
        None,
        tenant,
        agent,
        unlinked_id,
    )
    assert no_tie.state == "no_tie"
    assert [(repo.repo_id, level) for _, repo, level in no_tie.rows] == [(6102, "read")]
    again = await reach_for_request(
        committing_sessionmaker,
        _settings(GithubAppSettings()),
        None,
        tenant,
        agent,
        person,
    )
    assert again.epoch == first.epoch
    await set_mode("off")
    off = await reach_for_request(
        committing_sessionmaker,
        _settings(GithubAppSettings()),
        None,
        tenant,
        agent,
        person,
    )
    assert off.mode == "off" and off.epoch is None
    evaluated = await reach_for_request(
        committing_sessionmaker,
        _settings(GithubAppSettings()),
        None,
        tenant,
        agent,
        person,
        evaluate="on",
    )
    assert evaluated.mode == "off" and evaluated.epoch is None
    assert [(repo.repo_id, level) for _, repo, level in evaluated.rows] == [
        (6101, "write"),
        (6102, "read"),
    ]
    await set_mode("on")
    later = await reach_for_request(
        committing_sessionmaker,
        _settings(GithubAppSettings()),
        None,
        tenant,
        agent,
        person,
    )
    assert later.epoch is not None and later.epoch != first.epoch


async def test_unchanged_answer_uses_etag_and_a_renamed_account_is_rechecked(
    committing_sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    tenant, agent, person = await _world(committing_sessionmaker)
    api = GitHubUsers(
        logins={9001: "account-one"},
        installations={INSTALLATION: {6101: "private", 6102: "public"}},
        permissions={(6101, 9001): "write", (6102, 9001): "read"},
    )
    async with httpx.AsyncClient(transport=httpx.MockTransport(api)) as http:
        await ensure(
            committing_sessionmaker,
            _settings(),
            None,
            tenant,
            agent,
            person,
            mode="on",
            wait=None,
            http=http,
            now=NOW,
        )
        before = api.remaining
        refreshed = await ensure(
            committing_sessionmaker,
            _settings(),
            None,
            tenant,
            agent,
            person,
            mode="on",
            wait=None,
            http=http,
            now=NOW + timedelta(minutes=50),
        )
        assert refreshed is not None
        assert (refreshed.answers_fetched, refreshed.answers_refreshed) == (0, 2)
        assert any(etag and "/collaborators/" in path for _, path, etag in api.seen)
        assert api.remaining == before - 2, "the token and listing cost quota; 304 answers do not"
        api.logins = {9001: "account-new", 9002: "account-one"}
        api.permissions[(6101, 9001)] = "read"
        await ensure(
            committing_sessionmaker,
            _settings(),
            None,
            tenant,
            agent,
            person,
            mode="on",
            wait=None,
            http=http,
            now=NOW + timedelta(minutes=100),
        )
    async with committing_sessionmaker() as session:
        answers, _ = await github_user_access.load(
            session, tenant_id=tenant, accounts={person: 9001}, repo_ids=REPOS
        )
    assert answers[(person, 6101)].level == "read"
    assert any("/user/9001" in path for _, path, _ in api.seen)


async def test_a_failed_call_leaves_the_held_answer_until_it_lapses(
    committing_sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    tenant, agent, person = await _world(committing_sessionmaker)
    api = GitHubUsers(
        logins={9001: "account-one"},
        installations={INSTALLATION: {6101: "private", 6102: "public"}},
        permissions={(6101, 9001): "write"},
    )
    async with httpx.AsyncClient(transport=httpx.MockTransport(api)) as http:
        await ensure(
            committing_sessionmaker,
            _settings(),
            None,
            tenant,
            agent,
            person,
            mode="on",
            wait=None,
            http=http,
            now=NOW,
        )
        api.failed_paths.add("/repositories/6101/collaborators/account-one/permission")
        await ensure(
            committing_sessionmaker,
            _settings(),
            None,
            tenant,
            agent,
            person,
            mode="on",
            wait=None,
            http=http,
            now=NOW + timedelta(minutes=50),
        )
    async with committing_sessionmaker() as session:
        answers, _ = await github_user_access.load(
            session, tenant_id=tenant, accounts={person: 9001}, repo_ids=REPOS
        )
    assert answers[(person, 6101)].level == "write"
    assert answers[(person, 6101)].fresh_until == NOW + timedelta(minutes=75)


async def test_two_fills_share_ten_concurrent_calls(
    committing_sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    tenant, agent, first = await _world(committing_sessionmaker, repos=243)
    async with committing_sessionmaker.begin() as session:
        second_row = Account(tenant_id=tenant)
        session.add(second_row)
        await session.flush()
        second = second_row.id
        await external_ids.link(
            session,
            tenant_id=tenant,
            account_id=second,
            tie=ExternalId("github", "9002", "imported", label="account-two"),
        )
    release = asyncio.Event()
    at_capacity = asyncio.Event()
    api = GitHubUsers(
        logins={9001: "account-one", 9002: "account-two"},
        installations={INSTALLATION: {6101 + n: "private" for n in range(243)}},
        permissions={},
        release=release,
        at_capacity=at_capacity,
    )
    async with httpx.AsyncClient(transport=httpx.MockTransport(api)) as http:
        fills = [
            asyncio.create_task(
                ensure(
                    committing_sessionmaker,
                    _settings(),
                    None,
                    tenant,
                    agent,
                    account,
                    mode="on",
                    wait=None,
                    http=http,
                    now=NOW,
                )
            )
            for account in (first, second)
        ]
        async with hang_limit("ten concurrent permission calls"):
            await at_capacity.wait()
        assert api.most_in_flight == 10
        release.set()
        async with hang_limit("both fills"):
            await asyncio.gather(*fills)
    permissions = [path for _, path, _ in api.seen if "/collaborators/" in path]
    listings = [path for _, path, _ in api.seen if "/installation/repositories" in path]
    tokens = [path for _, path, _ in api.seen if "/access_tokens" in path]
    assert len(permissions) == 486
    assert len(listings) <= 6
    assert len(tokens) == 2


async def test_two_callers_join_one_fill_and_a_short_wait_keeps_landed_answers(
    committing_sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    tenant, agent, person = await _world(committing_sessionmaker, repos=20)
    release = asyncio.Event()
    api = GitHubUsers(
        logins={9001: "account-one"},
        installations={INSTALLATION: {6101 + n: "private" for n in range(20)}},
        permissions={},
        release=release,
        block_after=5,
    )

    async def landed() -> bool:
        async with committing_sessionmaker() as session:
            answers, _ = await github_user_access.load(
                session,
                tenant_id=tenant,
                accounts={person: 9001},
                repo_ids=range(6101, 6121),
            )
            return 0 < len(answers) < 20

    async with httpx.AsyncClient(transport=httpx.MockTransport(api)) as http:
        await asyncio.gather(
            *(
                ensure(
                    committing_sessionmaker,
                    _settings(),
                    None,
                    tenant,
                    agent,
                    person,
                    mode="on",
                    wait=0,
                    http=http,
                    now=NOW,
                )
                for _ in range(2)
            )
        )
        assert await eventually(landed), "the task keeps writing after the callers stop waiting"
        release.set()
        await ensure(
            committing_sessionmaker,
            _settings(),
            None,
            tenant,
            agent,
            person,
            mode="on",
            wait=None,
            http=http,
            now=NOW,
        )
        before = len(api.seen)
        await ensure(
            committing_sessionmaker,
            _settings(),
            None,
            tenant,
            agent,
            person,
            mode="on",
            wait=None,
            http=http,
            now=NOW + timedelta(seconds=30),
        )
        assert len(api.seen) == before
    assert len([path for _, path, _ in api.seen if "/collaborators/" in path]) == 20
    assert len([path for _, path, _ in api.seen if "/access_tokens" in path]) == 1


@pytest.mark.parametrize("broken", [False, True])
async def test_missing_or_broken_github_sign_in_gets_visibility_without_permissions(
    committing_sessionmaker: async_sessionmaker[AsyncSession],
    broken: bool,
) -> None:
    tenant, agent, person = await _world(committing_sessionmaker, linked=False)
    if broken:
        async with committing_sessionmaker.begin() as session:
            session.add(
                GitHubUserLink(
                    github_user_id=9001,
                    login="account-one",
                    encrypted_access_token=b"encrypted",
                    access_expires_at=datetime.now(UTC) + timedelta(hours=1),
                    status="broken",
                )
            )
            await session.flush()
            session.add(
                AccountGitHubLink(
                    account_id=person,
                    github_user_id=9001,
                    platform="discord",
                    platform_user_id="account-one",
                    verified_via="discord_oauth",
                )
            )
    api = GitHubUsers(
        logins={},
        installations={INSTALLATION: {6101: "private", 6102: "public"}},
        permissions={},
    )
    async with httpx.AsyncClient(transport=httpx.MockTransport(api)) as http:
        await ensure(
            committing_sessionmaker,
            _settings(),
            None,
            tenant,
            agent,
            person,
            mode="on",
            wait=None,
            http=http,
            now=NOW,
        )
    assert not any("/collaborators/" in path for _, path, _ in api.seen)
    async with committing_sessionmaker() as session:
        _, facts = await github_user_access.load(
            session, tenant_id=tenant, accounts={}, repo_ids=REPOS
        )
    assert facts[6102].visibility == "public"


async def test_a_rate_limited_token_mint_stops_the_fill_before_any_answer(
    committing_sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    tenant, agent, person = await _world(committing_sessionmaker)
    api = GitHubUsers(
        logins={9001: "account-one"},
        installations={INSTALLATION: {6101: "private", 6102: "public"}},
        permissions={},
        retry_after="60",
    )
    async with httpx.AsyncClient(transport=httpx.MockTransport(api)) as http:
        await ensure(
            committing_sessionmaker,
            _settings(),
            None,
            tenant,
            agent,
            person,
            mode="on",
            wait=None,
            http=http,
            now=NOW,
        )
    assert len(api.seen) == 1 and "/access_tokens" in api.seen[0][1]
    async with committing_sessionmaker() as session:
        answers, _ = await github_user_access.load(
            session, tenant_id=tenant, accounts={person: 9001}, repo_ids=REPOS
        )
    assert answers == {}


async def test_an_account_github_no_longer_knows_gets_no_access(
    committing_sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    tenant, agent, person = await _world(committing_sessionmaker)
    api = GitHubUsers(
        logins={},
        installations={INSTALLATION: {6101: "private", 6102: "public"}},
        permissions={},
    )
    async with httpx.AsyncClient(transport=httpx.MockTransport(api)) as http:
        await ensure(
            committing_sessionmaker,
            _settings(),
            None,
            tenant,
            agent,
            person,
            mode="on",
            wait=None,
            http=http,
            now=NOW,
        )
    async with committing_sessionmaker() as session:
        answers, _ = await github_user_access.load(
            session, tenant_id=tenant, accounts={person: 9001}, repo_ids=REPOS
        )
    assert {answer.level for answer in answers.values()} == {"none"}
    assert any("/user/9001" in path for _, path, _ in api.seen)
