"""The scheduler's personal access fill stays dark with the switch Off."""

from __future__ import annotations

import uuid
from datetime import UTC, datetime, timedelta
from typing import cast

import httpx
import structlog.testing
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import rsa
from daimon.adapters.scheduler import staged
from daimon.core.config import DatabaseSettings, GithubAppSettings, Settings
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.stores import external_ids, thread_sessions
from daimon.core.stores.domain import FeatureTarget
from daimon.core.stores.external_ids import ExternalId
from daimon.core.stores.feature_values import set_feature_value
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


async def test_an_agent_only_switch_visits_recent_people_and_report_only_logs_what_on_would_withhold(
    committing_sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    sessions = committing_sessionmaker
    async with sessions.begin() as session:
        tenant = await make_tenant(session)
        recent = await make_account(session, tenant=tenant)
        old = await make_account(session, tenant=tenant)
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
        for account, number, login in ((recent, 9001, "account-one"), (old, 9002, "account-two")):
            await external_ids.link(
                session,
                tenant_id=tenant.id,
                account_id=account.id,
                tie=ExternalId("github", str(number), "imported", label=login),
            )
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
        await set_feature_value(
            session,
            tenant_id=tenant.id,
            target=FeatureTarget("agent", agent_id=agent_name),
            key="github_user_access",
            value="shadow",
            set_by=None,
            surface="cli",
        )
    api = GitHubUsers(
        logins={9001: "account-one", 9002: "account-two"},
        installations={4401: {6101: "private"}},
        permissions={},
    )
    async with httpx.AsyncClient(transport=httpx.MockTransport(api)) as http:
        with structlog.testing.capture_logs() as logs:
            await staged.keep_warm(sessions, _settings(), tenant.id, http=http)
    asks = [path for _, path, _ in api.seen if "/collaborators/" in path]
    assert len(asks) == 1 and "account-one" in asks[0]
    would = [entry for entry in logs if entry["event"] == "github_user_access.would"]
    assert len(would) == 1 and would[0]["withheld"] == 1
