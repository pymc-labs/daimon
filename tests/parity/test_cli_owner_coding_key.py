"""`daimon mcp mint-agent-token --for-owner`: the key is the agent's owner's, and works as theirs."""

from __future__ import annotations

import asyncio
import datetime as dt
import re
import uuid
from typing import Any

import httpx
import pytest
import typer
from daimon.adapters.cli.commands.mcp import mcp_app, mint_agent_token
from daimon.adapters.cli.runtime import CliRuntime
from daimon.adapters.mcp.auth.verifier import DaimonJWTVerifier
from daimon.core.access_policy import TenantAccessPolicy
from daimon.core.agent_ownership import agent_name_lock
from daimon.core.config import Settings
from daimon.core.errors import ConfigError
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.stores.access_policy import set_access_policy
from daimon.core.stores.agent_owners import set_owner
from daimon.core.stores.domain import FeatureTarget
from daimon.core.stores.feature_values import set_feature_value
from daimon.core.stores.identity import get_or_create_cli_principal, mark_principal_foreign
from daimon.core.stores.mcp_tokens import list_mcp_tokens
from daimon.core.stores.security_audit import list_events
from daimon.core.stores.workspace_members import upsert_member
from daimon.testing.factories import make_account, make_platform_principal, make_tenant
from daimon.testing.ma_models import ma_agent
from mux.testing.drivers.anthropic.ma import MARouter, build_fake_anthropic, list_response
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker
from typer.main import get_group

from packages.adapters.mcp.tests.test_chat_session_tool_reachability import SECRET
from packages.adapters.mcp.tests.test_owner_coding_key import coding_key_surface
from packages.core.tests.conftest import wait_for_pg_blocker


class _Workspace:
    """A server that holds outside people; `move-agent` may have an outside owner."""

    def __init__(self, sessions: async_sessionmaker[AsyncSession]) -> None:
        self.sessions = sessions
        self.archived = False

    async def build(self, *, owner: str) -> None:
        async with self.sessions.begin() as session:
            tenant = await make_tenant(session, platform="discord", workspace_id="owner-key")
            self.tenant_id = tenant.id
            self.agent_id = derive_agent_uuid(tenant_id=tenant.id, ma_agent_id="agent_move")
            account = await make_account(session, tenant=tenant)
            self.owner_id = account.id
            person = await make_platform_principal(
                session, platform="discord", external_id="u-owner", tenant=tenant, account=account
            )
            operator = await get_or_create_cli_principal(
                session, tenant_id=tenant.id, os_user="operator"
            )
            self.operator_id = operator.account_id
            await set_access_policy(
                session, tenant_id=tenant.id, policy=TenantAccessPolicy(internal_role_ids=("710",))
            )
            await set_feature_value(
                session,
                tenant_id=tenant.id,
                target=FeatureTarget("workspace"),
                key="audience_hold",
                value="on",
                set_by=None,
                surface="cli",
            )
            await upsert_member(
                session,
                tenant_id=tenant.id,
                platform_user_id="u-owner",
                is_admin=False,
                now=dt.datetime.now(dt.UTC),
                role_ids=("720",),
            )
            if owner != "nobody":
                await set_owner(
                    session,
                    tenant_id=tenant.id,
                    agent_id=self.agent_id,
                    owner_account_id=account.id,
                    source="admin_assigned",
                )
            if owner == "another-organisations":
                await mark_principal_foreign(session, principal_id=person.id, home_id="elsewhere")

    async def mint(self, *, ttl_days: int = 30, **option: bool) -> None:
        def listed(_request: httpx.Request, _match: re.Match[str]) -> httpx.Response:
            agent = ma_agent(id="agent_move", name="move-agent", tenant_id=self.tenant_id)
            return list_response([] if self.archived else [agent.model_dump(mode="json")])

        router = MARouter()
        router.add("GET", r"/v1/agents", listed)
        runtime = object.__new__(CliRuntime)
        settings = Settings.model_validate(
            {
                "database": {"url": "postgresql+asyncpg://u:p@h/d"},
                "anthropic": {"api_key": "test"},
                "cli": {"local_user": "operator"},
                "mcp": {"jwt_secret": SECRET},
            }
        )
        for name, value in (
            ("settings", settings),
            ("anthropic", build_fake_anthropic(router.dispatch)),
            ("sessionmaker", self.sessions),
        ):
            object.__setattr__(runtime, name, value)
        await mint_agent_token(
            rt=runtime,
            tenant=str(self.tenant_id),
            agent="move-agent",
            label=None,
            ttl_days=ttl_days,
            **option,
        )

    async def keys(self) -> list[Any]:
        async with self.sessions() as session:
            return list(
                await list_mcp_tokens(
                    session,
                    now=dt.datetime.now(dt.UTC),
                    tenant_id=self.tenant_id,
                    kind=None,
                    include_inactive=True,
                )
            )

    async def audited(self) -> list[Any]:
        async with self.sessions() as session:
            return await list_events(session, tenant_id=self.tenant_id)


async def test_a_key_for_the_owner_works_as_theirs_and_the_audit_names_the_operator(
    db_session_factory: async_sessionmaker[AsyncSession], capsys: pytest.CaptureFixture[str]
) -> None:
    here = _Workspace(db_session_factory)
    await here.build(owner="an-outside-person")

    await here.mint(for_owner=True)

    printed = capsys.readouterr()
    token = printed.out.strip()
    assert printed.err == "This key is for move-agent's owner: it acts as them, not as you.\n"
    [key] = await here.keys()
    assert (key.account_id, key.agent_id, key.purpose) == (
        here.owner_id,
        str(here.agent_id),
        "coding",
    )
    [entry] = await here.audited()
    assert (entry.tool_name, entry.reason, entry.outcome, entry.token_kind) == (
        "cli/mint-agent-token",
        "token_minted_for_owner",
        "allowed",
        "agent",
    )
    assert (entry.account_id, entry.agent_id, entry.token_jti) == (
        here.operator_id,
        here.agent_id,
        key.jti,
    )
    assert token not in entry.model_dump_json()
    access = await DaimonJWTVerifier(
        secret=SECRET.encode(), sessionmaker=db_session_factory
    ).verify_token(token)
    assert access is not None and access.claims["sub"] == str(here.owner_id)
    # The real server: what the key lists, and one call with it.
    await coding_key_surface(
        db_session_factory,
        token=token,
        tenant_id=here.tenant_id,
        owner_id=here.owner_id,
        other_id=uuid.uuid4(),
        provider_agent_id="agent_move",
    )


@pytest.mark.parametrize("owner", ["nobody", "another-organisations"])
async def test_without_an_owner_who_can_use_it_no_key_is_made(
    db_session_factory: async_sessionmaker[AsyncSession], owner: str
) -> None:
    here = _Workspace(db_session_factory)
    await here.build(owner=owner)

    with pytest.raises(ConfigError) as refused:
        await here.mint(for_owner=True)

    assert str(refused.value) == (
        "No key was made. Ask an admin to assign an eligible owner to move-agent."
    )
    assert await here.keys() == [] and await here.audited() == []


async def test_an_agent_archived_while_the_key_waits_gets_none(
    db_committing_engine: AsyncEngine,
    db_clean: None,  # the rows are committed, so an earlier run's must go first
) -> None:
    sessions = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    here = _Workspace(sessions)
    await here.build(owner="an-outside-person")

    async with agent_name_lock(sessions, tenant_id=here.tenant_id, name="move-agent") as archiving:
        blocker = await archiving.scalar(text("SELECT pg_backend_pid()"))
        assert isinstance(blocker, int)
        minting = asyncio.create_task(here.mint(for_owner=True))
        await wait_for_pg_blocker(
            sessions,
            blocker=blocker,
            work=minting,
            boundary="the key to wait for the archive",
        )
        here.archived = True

    with pytest.raises(ConfigError, match="no agent named 'move-agent'"):
        await minting
    assert await here.keys() == [] and await here.audited() == []


async def test_an_owners_key_lasts_ninety_days_unless_told_and_never_longer(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    here = _Workspace(db_session_factory)
    await here.build(owner="an-outside-person")
    command = get_group(mcp_app).commands["mint-agent-token"]
    [default] = [option.default for option in command.params if option.name == "ttl_days"]
    assert isinstance(default, int) and default == 90

    for days in (-1, 0, 91):
        with pytest.raises(typer.BadParameter) as refused:
            await here.mint(for_owner=True, ttl_days=days)
        assert str(refused.value) == "--ttl-days must be 1 to 90 with --for-owner"
    assert await here.keys() == []
    await here.mint(for_owner=True, ttl_days=default)

    [key] = await here.keys()
    left = key.expires_at - dt.datetime.now(dt.UTC)
    assert dt.timedelta(days=89) < left <= dt.timedelta(days=90)


async def test_without_the_option_the_key_is_the_operators_as_before(
    db_session_factory: async_sessionmaker[AsyncSession], capsys: pytest.CaptureFixture[str]
) -> None:
    """Passes on the base too: this must not change."""
    here = _Workspace(db_session_factory)
    await here.build(owner="an-outside-person")

    await here.mint()

    assert capsys.readouterr().err == ""
    [key] = await here.keys()
    assert key.account_id == here.operator_id
    assert await here.audited() == []
