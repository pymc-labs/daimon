"""The scheduler's personal access fill stays dark with the switch Off."""

from __future__ import annotations

import uuid
from datetime import UTC, datetime, timedelta
from typing import cast

import httpx
import pytest
import structlog.testing
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import rsa
from daimon.adapters.scheduler import staged
from daimon.core.config import DatabaseSettings, GithubAppSettings, Settings
from daimon.core.github_person_answers import reach_for_request
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.stores import external_ids, github_user_access, thread_sessions
from daimon.core.stores.domain import FeatureTarget
from daimon.core.stores.external_ids import ExternalId
from daimon.core.stores.feature_values import set_feature_value
from daimon.core.stores.github_access_requests import get_request, request_access, resume_settled
from daimon.core.stores.github_user_access import DueAnswer
from daimon.core.stores.task_continuations import get_continuation
from daimon.testing.factories import (
    make_account,
    make_github_app_installation,
    make_tenant,
    make_tenant_github_repo,
)
from daimon.testing.github_api import GitHubUsers
from pydantic import PostgresDsn, SecretStr
from sqlalchemy import event, text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker


def _keep_warm() -> staged.StagedLoop:
    [loop] = [x for x in staged.LOOPS if x.switch == "github_user_access"]
    return loop


def _settings() -> Settings:
    key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    app = GithubAppSettings(
        app_id="1001",
        private_key=SecretStr(
            key.private_bytes(
                serialization.Encoding.PEM,
                serialization.PrivateFormat.PKCS8,
                serialization.NoEncryption(),
            ).decode()
        ),
    )
    return Settings.model_validate(
        {
            "database": DatabaseSettings(url=PostgresDsn("postgresql+asyncpg://u:p@localhost/d")),
            "github_app": app,
        }
    )


def test_the_fill_is_registered_from_its_own_module() -> None:
    assert _keep_warm().step is staged.keep_warm


async def test_warm_keep_before_sign_in_does_not_pause_the_new_account(
    committing_sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    sessions = committing_sessionmaker
    async with sessions.begin() as session:
        tenant = await make_tenant(session)
        person = await make_account(session, tenant=tenant)
        agent_id = derive_agent_uuid(tenant_id=tenant.id, ma_agent_id="agent-example")
        await make_github_app_installation(
            session,
            installation_id=4401,
            account_login="example",
            repo_full_names=["example/repo"],
            github_repo_full_names=["example/repo"],
        )
        await make_tenant_github_repo(
            session,
            tenant_id=tenant.id,
            repo_id=6101,
            full_name="example/repo",
            installation_id=4401,
        )
        await session.execute(
            text("""
                INSERT INTO agent_github_grants
                    (tenant_id, agent_id, repo_id, baseline_access, ceiling_access)
                VALUES (:tenant, :agent, 6101, 'write', 'write')
            """),
            {"tenant": tenant.id, "agent": agent_id},
        )
        await set_feature_value(
            session,
            tenant_id=tenant.id,
            target=FeatureTarget("workspace"),
            key="github_user_access",
            value="on",
            set_by=None,
            surface="cli",
        )
        saved = await request_access(
            session,
            tenant_id=tenant.id,
            requester_account_id=person.id,
            requester_platform_user_id="person",
            platform="discord",
            parent_channel_id="channel",
            thread_id="thread",
            agent_id=agent_id,
            ma_agent_id="agent-example",
            agent_name="Helper",
            repo_name="example/repo",
            requested_work="Continue task",
            is_admin=False,
            waits_for="person",
        )
    api = GitHubUsers(
        logins={9001: "account-one"},
        installations={4401: {6101: "private"}},
        permissions={(6101, 9001): "write"},
    )
    settings = _settings()
    async with httpx.AsyncClient(transport=httpx.MockTransport(api)) as http:
        await staged.keep_warm(sessions, settings, tenant.id, http=http)
        async with sessions.begin() as session:
            await external_ids.link(
                session,
                tenant_id=tenant.id,
                account_id=person.id,
                tie=ExternalId("github", "9001", "imported", label="account-one"),
            )
        reach = await reach_for_request(
            sessions,
            settings,
            None,
            tenant.id,
            agent_id,
            person.id,
            wait=None,
            http=http,
        )
    assert reach.mode == "on" and reach.state == "known" and reach.settled
    assert any("/collaborators/account-one/permission" in path for _, path, _ in api.seen)
    pending, continued = await resume_settled(sessions, settings, None, tenant.id, person.id)
    assert [row.id for row in pending] == [saved.id]
    assert continued == {saved.id}
    async with sessions() as session:
        request = await get_request(session, tenant_id=tenant.id, request_id=saved.id)
        assert request is not None and request.status == "ready"
        assert await get_continuation(session, idempotency_key=saved.id) is not None


async def test_a_tick_while_the_refresh_is_off_everywhere_is_one_read(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    for value in ("off",):
        tenant = (await make_tenant(db_session, workspace_id=f"refresh-{value}")).id
        await set_feature_value(
            db_session,
            tenant_id=tenant,
            target=FeatureTarget("workspace"),
            key="github_user_access",
            value=value,
            set_by=None,
            surface="cli",
        )
    await db_session.commit()
    statements: list[str] = []

    def count(conn: object, cursor: object, statement: str, *_: object) -> None:
        statements.append(statement)

    connection = (await db_session.connection()).sync_connection
    assert connection is not None
    event.listen(connection, "before_cursor_execute", count)
    try:
        await staged.run_staged_loop(_keep_warm(), db_session_factory, cast(Settings, object()))
    finally:
        event.remove(connection, "before_cursor_execute", count)
    assert len(statements) == 1, statements


@pytest.mark.parametrize("mode", ["on", "shadow"])
async def test_an_agent_only_on_or_report_only_switch_visits_recent_people(
    committing_sessionmaker: async_sessionmaker[AsyncSession],
    mode: str,
) -> None:
    sessions = committing_sessionmaker
    async with sessions.begin() as session:
        tenant = await make_tenant(session)
        recent = await make_account(session, tenant=tenant)
        old = await make_account(session, tenant=tenant)
        newer = await make_account(session, tenant=tenant)
        waiting = await make_account(session, tenant=tenant)
        agent_name = "agent-example"
        agent_id = derive_agent_uuid(tenant_id=tenant.id, ma_agent_id=agent_name)
        await make_github_app_installation(
            session,
            installation_id=4401,
            account_login="example",
            repo_full_names=["example/repo"],
            github_repo_full_names=["example/repo"],
        )
        await make_tenant_github_repo(
            session,
            tenant_id=tenant.id,
            repo_id=6101,
            full_name="example/repo",
            installation_id=4401,
        )
        await session.execute(
            text("""
                INSERT INTO agent_github_grants
                    (tenant_id, agent_id, repo_id, baseline_access, ceiling_access)
                VALUES (:tenant, :agent, 6101, 'write', 'write')
            """),
            {"tenant": tenant.id, "agent": agent_id},
        )
        for account, number, login in (
            (recent, 9001, "account-one"),
            (old, 9002, "account-two"),
            (newer, 9003, "account-three"),
            (waiting, 9004, "account-four"),
        ):
            await external_ids.link(
                session,
                tenant_id=tenant.id,
                account_id=account.id,
                tie=ExternalId("github", str(number), "imported", label=login),
            )
            if account is not waiting:
                await thread_sessions.create_thread_session(
                    session,
                    tenant_id=tenant.id,
                    platform="discord",
                    thread_id=uuid.uuid4().hex,
                    account_id=account.id,
                    ma_session_id=uuid.uuid4().hex,
                    ma_agent_id=agent_name,
                )
        await session.execute(
            text("UPDATE thread_sessions SET last_turn_at = :old WHERE account_id = :account"),
            {"old": datetime.now(UTC) - timedelta(days=2), "account": old.id},
        )
        for account, number, minutes, login in (
            (recent, 9001, 5, "account-one"),
            (newer, 9003, 10, "account-three"),
        ):
            await github_user_access.put_answer(
                session,
                tenant_id=tenant.id,
                due=DueAnswer(account.id, 6101, number, login, None, 4401),
                login=login,
                level="read",
                etag=None,
                now=datetime.now(UTC) - timedelta(hours=1),
                fresh_until=datetime.now(UTC) + timedelta(minutes=minutes),
            )
        await session.execute(
            text("""
                INSERT INTO github_access_requests
                    (id, tenant_id, requester_account_id, requester_platform_user_id,
                     platform, parent_channel_id, thread_id, agent_id, ma_agent_id,
                     agent_name, repo_names, expires_at)
                VALUES (:id, :tenant, :account, 'waiting', 'discord', 'channel', 'waiting',
                        :agent, :ma_agent, 'Agent', '[]'::jsonb, :expires)
            """),
            {
                "id": uuid.uuid4(),
                "tenant": tenant.id,
                "account": waiting.id,
                "agent": agent_id,
                "ma_agent": agent_name,
                "expires": datetime.now(UTC) + timedelta(hours=1),
            },
        )
        await set_feature_value(
            session,
            tenant_id=tenant.id,
            target=FeatureTarget("agent", agent_id=agent_name),
            key="github_user_access",
            value=mode,
            set_by=None,
            surface="cli",
        )
    api = GitHubUsers(
        logins={
            9001: "account-one",
            9002: "account-two",
            9003: "account-three",
            9004: "account-four",
        },
        installations={4401: {6101: "private"}},
        permissions={},
    )
    async with httpx.AsyncClient(transport=httpx.MockTransport(api)) as http:

        async def step(
            maker: async_sessionmaker[AsyncSession], settings: Settings, chosen: uuid.UUID
        ) -> None:
            await staged.keep_warm(maker, settings, chosen, http=http)

        with structlog.testing.capture_logs() as logs:
            await staged.run_staged_loop(
                staged.StagedLoop("github_user_access", "test", step), sessions, _settings()
            )
    asks = [path for _, path, _ in api.seen if "/collaborators/" in path]
    assert len(asks) == 3
    assert [
        next(name for name in ("account-one", "account-three", "account-four") if name in path)
        for path in asks
    ] == ["account-one", "account-three", "account-four"]
    would = [entry for entry in logs if entry["event"] == "github_user_access.would"]
    assert len(would) == (2 if mode == "shadow" else 0)
    assert all(entry["withheld"] == 1 for entry in would)
