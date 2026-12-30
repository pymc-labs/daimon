"""Cross-boundary regressions for live delegation and registered chat credentials."""

from __future__ import annotations

import asyncio
import uuid
from datetime import UTC, datetime
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import httpx
import jwt
import pytest
from cryptography.fernet import Fernet
from daimon.adapters.mcp.auth.resolver import AuthIdentity
from daimon.adapters.mcp.auth.verifier import (
    CHAT_EXECUTION_CLAIM,
    TOKEN_LABEL_CLAIM,
    DaimonJWTVerifier,
)
from daimon.adapters.mcp.tools._admin import current_admin
from daimon.adapters.mcp.tools._authz_facts import mcp_subject
from daimon.adapters.mcp.tools._ctx import _require_platform_admin
from daimon.adapters.mcp.tools._session_access import (
    _hub_reads_as_anyone,
    hub_session_access,
    load_hub_subject,
    session_belongs_to_caller,
)
from daimon.adapters.mcp.tools.admins import change_admin
from daimon.core import admin_authority
from daimon.core.admin_actions import DelegatedAction
from daimon.core.admin_authority import AUTHORITY_TTL_S, AuthorityCache, resolve_authority
from daimon.core.authz import Subject
from daimon.core.config import DiscordSettings
from daimon.core.defaults.metadata import (
    MA_METADATA_KEY_ACCOUNT,
    MA_METADATA_KEY_CHANNEL,
    MA_METADATA_KEY_SEALED,
)
from daimon.core.discord_membership import DiscordRestMembershipResolver
from daimon.core.github_credentials import build_multifernet, encrypt_token
from daimon.core.github_panel import sync_connect_admin
from daimon.core.mcp_auth import (
    mint_agent_mcp_token,
    mint_chat_mcp_token,
    mint_cli_mcp_token,
    mint_panel_mcp_token,
)
from daimon.core.membership import Membership
from daimon.core.operator_tokens import OperatorTokenError
from daimon.core.panel_operator_tokens import mint_panel_operator_token, panel_admin
from daimon.core.stores import agent_owners
from daimon.core.stores.accounts import get_account, set_role
from daimon.core.stores.daimon_admins import change_grant
from daimon.core.stores.domain import Role
from daimon.core.stores.slack_bot_tokens import upsert_slack_bot_token
from daimon.testing.asgi import call_mcp_tool, mcp_session
from daimon.testing.factories import make_platform_principal, make_tenant
from daimon.testing.mcp_server import MCPTestServer
from fastmcp import Context, FastMCP
from fastmcp.exceptions import ToolError
from mux.testing.drivers.anthropic.ma_models import ma_session
from pydantic import SecretStr
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from .harness import auth_identity, production_identity_middleware

SECRET = b"chat-integration-secret-at-least-32-bytes"


@pytest.mark.parametrize("kind", ["member", "delegate", "platform"])
@pytest.mark.parametrize("execution", [True, False])
async def test_real_chat_mint_verifier_middleware_preserves_config_but_refuses_human_operations(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
    kind: str,
    execution: bool,
) -> None:
    tenant = await make_tenant(db_session, workspace_id="123456789012345678")
    principal = await make_platform_principal(
        db_session, tenant=tenant, platform="discord", external_id="223456789012345678"
    )
    if kind == "platform":
        await set_role(db_session, principal.account_id, Role.ADMIN)
    if kind == "delegate":
        await change_grant(
            db_session,
            tenant_id=tenant.id,
            platform="discord",
            subject_kind="user",
            subject_id=principal.external_id,
            actor_user_id="owner",
            is_platform_admin=True,
        )
    agent_id = uuid.uuid4()
    if execution:
        token, _, _ = await mint_chat_mcp_token(
            db_session,
            account_id=principal.account_id,
            agent_id=agent_id,
            secret=SECRET,
            now=datetime.now(UTC),
        )
    else:
        token = await mint_cli_mcp_token(
            db_session,
            account_id=principal.account_id,
            tenant_id=tenant.id,
            secret=SECRET,
            now=datetime.now(UTC),
            ttl_days=1,
        )
    await db_session.commit()
    verifier = DaimonJWTVerifier(secret=SECRET, sessionmaker=db_session_factory)
    access = await verifier.verify_token(token)
    assert access is not None and access.claims[CHAT_EXECUTION_CLAIM] is execution
    assert "agent_id" not in access.claims
    monkeypatch.setattr(
        DiscordRestMembershipResolver,
        "resolve",
        AsyncMock(return_value=Membership(is_member=True, is_admin=kind == "platform")),
    )
    settings = MagicMock(discord=DiscordSettings(bot_token=SecretStr("test")))
    mcp = MCPTestServer(name="real-chat", auth=verifier)
    mcp.add_middleware(production_identity_middleware(db_session_factory, settings=settings))
    observed: list[AuthIdentity] = []

    @mcp.tool
    async def inspect_chat(ctx: Context) -> bool:
        auth = await ctx.get_state("auth")
        assert isinstance(auth, AuthIdentity)
        observed.append(auth)
        assert auth.is_chat_execution is execution
        assert auth.chat_agent_id == (agent_id if execution else None)
        assert auth.is_personal_user is (not execution)
        assert auth.agent_id is None and not auth.is_external_agent
        assert not mcp_subject(auth).via_agent_key
        async with db_session_factory() as db:
            assert await current_admin(db, auth, action=DelegatedAction.AGENT_SETTINGS) is (
                kind != "member"
            )
        runtime = SimpleNamespace(session_factory=db_session_factory, settings=settings)
        if kind != "platform":
            from daimon.adapters.mcp.tools.agents import _require_connection_editor
            from daimon.adapters.mcp.tools.credential_requests import _caller_is_admin

            assert not _caller_is_admin(auth)
            with pytest.raises(ToolError):
                await _require_connection_editor(
                    runtime, auth, SimpleNamespace(id="agent_no_owner")
                )
        for revoke in (False, True):
            if execution or kind != "platform":
                with pytest.raises(ToolError):
                    await change_admin(runtime, auth, subject_id="new-admin", revoke=revoke)
            else:
                await change_admin(runtime, auth, subject_id="new-admin", revoke=revoke)
        if execution or kind != "platform":
            with pytest.raises(ToolError):
                _require_platform_admin(auth)
        else:
            _require_platform_admin(auth)
        return auth.is_admin

    result = await call_mcp_tool(mcp.http_app(), token=token, name="inspect_chat")
    assert "error" not in result and observed
    assert observed[-1].is_admin is (kind != "member")
    assert observed[-1].is_platform_admin is (kind == "platform")
    account = await get_account(db_session, principal.account_id)
    assert account is not None and account.role is (Role.ADMIN if kind == "platform" else Role.USER)


async def test_an_action_steps_credential_holds_no_admin_standing(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from daimon.core.lead_intake_execution import WorkflowExecution

    tenant = await make_tenant(db_session, workspace_id="123456789012345678")
    principal = await make_platform_principal(
        db_session, tenant=tenant, platform="discord", external_id="223456789012345678"
    )
    await set_role(db_session, principal.account_id, Role.ADMIN)
    run_id = uuid.uuid4()
    token = await mint_agent_mcp_token(
        db_session,
        account_id=principal.account_id,
        tenant_id=tenant.id,
        agent_id=uuid.uuid4(),
        label="step",
        secret=SECRET,
        now=datetime.now(UTC),
        ttl_days=900 / 86400,  # pyright: ignore[reportArgumentType]
        chat_execution=True,
        surface="provider_turn",
        workflow_execution=WorkflowExecution(run_id, uuid.uuid4()),
        action_step=True,
    )
    await db_session.commit()
    monkeypatch.setattr(
        DiscordRestMembershipResolver,
        "resolve",
        AsyncMock(return_value=Membership(is_member=True, is_admin=True)),
    )
    settings = MagicMock(discord=DiscordSettings(bot_token=SecretStr("test")))
    verifier = DaimonJWTVerifier(secret=SECRET, sessionmaker=db_session_factory)
    mcp = MCPTestServer(name="action-step", auth=verifier)
    mcp.add_middleware(production_identity_middleware(db_session_factory, settings=settings))
    observed: list[AuthIdentity] = []

    @mcp.tool
    async def inspect_step(ctx: Context) -> bool:
        auth = await ctx.get_state("auth")
        assert isinstance(auth, AuthIdentity)
        observed.append(auth)
        return True

    await call_mcp_tool(mcp.http_app(), token=token, name="inspect_step")
    [auth] = observed
    assert (auth.action_step, auth.workflow_run_id) == (True, run_id)
    assert not (auth.is_admin or auth.is_platform_admin), "a platform admin's step is no admin"


async def test_external_key_cannot_forge_chat_or_drop_its_binding(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    tenant = await make_tenant(db_session)
    principal = await make_platform_principal(
        db_session, tenant=tenant, platform="discord", external_id="member"
    )
    # A coding key stands only for an admin or the agent's owner: this member owns it.
    agent_id = uuid.uuid4()
    await agent_owners.set_owner(
        db_session,
        tenant_id=tenant.id,
        agent_id=agent_id,
        owner_account_id=principal.account_id,
        source="admin_assigned",
    )
    token = await mint_agent_mcp_token(
        db_session,
        account_id=principal.account_id,
        tenant_id=tenant.id,
        agent_id=agent_id,
        label="external",
        secret=SECRET,
        now=datetime.now(UTC),
    )
    await db_session.commit()
    verifier = DaimonJWTVerifier(secret=SECRET, sessionmaker=db_session_factory)
    access = await verifier.verify_token(token)
    assert access is not None and access.claims[CHAT_EXECUTION_CLAIM] is False
    claims = jwt.decode(token, SECRET, algorithms=["HS256"])
    for malformed in [None, "not-a-uuid"]:
        changed = dict(claims)
        if malformed is None:
            changed.pop("agent_id")
        else:
            changed["agent_id"] = malformed
        changed[CHAT_EXECUTION_CLAIM] = True
        assert await verifier.verify_token(jwt.encode(changed, SECRET, algorithm="HS256")) is None
    claims[CHAT_EXECUTION_CLAIM] = True
    verified = await verifier.verify_token(jwt.encode(claims, SECRET, algorithm="HS256"))
    assert verified is not None and verified.claims[CHAT_EXECUTION_CLAIM] is False


async def test_panel_role_delegate_never_acquires_hub_sealed_transcript_exception(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    tenant = await make_tenant(db_session, workspace_id="123456789012345678")
    principal = await make_platform_principal(
        db_session, tenant=tenant, platform="discord", external_id="223456789012345678"
    )
    key = dict(
        tenant_id=tenant.id,
        platform="discord",
        subject_kind="role",
        subject_id="323456789012345678",
        actor_user_id="owner",
        is_platform_admin=True,
    )
    await change_grant(db_session, **key)
    await db_session.commit()
    facts = AsyncMock(return_value=Membership(is_member=True, role_ids=(key["subject_id"],)))
    monkeypatch.setattr(DiscordRestMembershipResolver, "resolve", facts)
    settings = MagicMock(discord=DiscordSettings(bot_token=SecretStr("test")))
    runtime = SimpleNamespace(
        session_factory=db_session_factory,
        membership_resolver=DiscordRestMembershipResolver("test"),
    )
    auth = auth_identity(
        principal.account_id,
        tenant.id,
        role=Role.USER,
        platform="discord",
        platform_user_id=principal.external_id,
    )
    sealed = ma_session(
        metadata={
            MA_METADATA_KEY_ACCOUNT: str(uuid.uuid4()),
            MA_METADATA_KEY_CHANNEL: "channel",
            MA_METADATA_KEY_SEALED: "channel",
        }
    )
    for stage in ("panel", "role-loss", "revoke"):
        if stage == "role-loss":
            facts.return_value = Membership(is_member=True)
        if stage == "revoke":
            facts.return_value = Membership(is_member=True, role_ids=(key["subject_id"],))
            await change_grant(db_session, **key, revoke=True)
            await db_session.commit()
        authority = await resolve_authority(
            db_session_factory,
            settings,
            tenant_id=tenant.id,
            platform_user_id=principal.external_id,
        )
        assert authority.daimon_admin is (stage == "panel")
        if stage == "panel":
            with pytest.raises(ValueError, match="platform admin"):
                await sync_connect_admin(
                    db_session,
                    tenant_id=tenant.id,
                    platform="discord",
                    platform_user_id=principal.external_id,
                    is_platform_admin=authority.platform_admin,
                )
            with pytest.raises(OperatorTokenError, match="Ask an admin"):
                await mint_panel_operator_token(
                    db_session,
                    subject=Subject(is_admin=False, platform_user_id=principal.external_id),
                    tenant_id=tenant.id,
                    platform="discord",
                    platform_user_id=principal.external_id,
                    scopes=["tenant:read"],
                    label=None,
                    secret=SECRET,
                    now=datetime.now(UTC),
                )
            await db_session.commit()
        account = await get_account(db_session, principal.account_id)
        assert account is not None and account.role is Role.USER and not account.platform_role_ids
        subject = await load_hub_subject(runtime, auth)
        assert not subject.is_admin
        assert not _hub_reads_as_anyone(subject, sealed.metadata)
        with hub_session_access(subject, "read"):
            assert not session_belongs_to_caller(sealed, auth)


@pytest.mark.parametrize(
    "binding",
    ["chat_agent_id", "routine_id", "execution_id", "slack_turn_context_id", "chat_session_id"],
)
async def test_malformed_execution_binding_never_becomes_a_personal_credential(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    binding: str,
) -> None:
    tenant = await make_tenant(db_session)
    principal = await make_platform_principal(
        db_session, tenant=tenant, platform="discord", external_id="member"
    )
    token = await mint_cli_mcp_token(
        db_session,
        account_id=principal.account_id,
        tenant_id=tenant.id,
        secret=SECRET,
        now=datetime.now(UTC),
        ttl_days=1,
    )
    await db_session.commit()
    claims = jwt.decode(token, SECRET, algorithms=["HS256"])
    claims[binding] = 42
    malformed = jwt.encode(claims, SECRET, algorithm="HS256")
    verifier = DaimonJWTVerifier(secret=SECRET, sessionmaker=db_session_factory)
    mcp = MCPTestServer(name="malformed-user-execution", auth=verifier)
    mcp.add_middleware(production_identity_middleware(db_session_factory))
    invoked = False

    @mcp.tool
    async def human_operation() -> bool:
        nonlocal invoked
        invoked = True
        return True

    result = await call_mcp_tool(mcp.http_app(), token=malformed, name="human_operation")
    assert "error" in result
    assert not invoked


@pytest.mark.parametrize("panel", [True, False])
async def test_only_personal_cli_tokens_can_exercise_human_authority(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
    panel: bool,
) -> None:
    tenant = await make_tenant(db_session, workspace_id="999999999999999995")
    principal = await make_platform_principal(
        db_session, tenant=tenant, platform="discord", external_id="111111111111111111"
    )
    if panel:
        token = await mint_panel_mcp_token(
            db_session, account_id=principal.account_id, secret=SECRET, now=datetime.now(UTC)
        )
    else:
        token = await mint_cli_mcp_token(
            db_session,
            account_id=principal.account_id,
            tenant_id=tenant.id,
            secret=SECRET,
            now=datetime.now(UTC),
            ttl_days=1,
        )
    await db_session.commit()
    # A token may not smuggle a different verifier-owned label.
    claims = jwt.decode(token, SECRET, algorithms=["HS256"])
    claims[TOKEN_LABEL_CLAIM] = "personal"
    token = jwt.encode(claims, SECRET, algorithm="HS256")
    verifier = DaimonJWTVerifier(secret=SECRET, sessionmaker=db_session_factory)
    access = await verifier.verify_token(token)
    assert access is not None
    assert access.claims[TOKEN_LABEL_CLAIM] == ("billing-panel" if panel else None)
    monkeypatch.setattr(
        DiscordRestMembershipResolver,
        "resolve",
        AsyncMock(return_value=Membership(is_member=True, is_admin=True)),
    )
    settings = MagicMock(discord=DiscordSettings(bot_token=SecretStr("test")))
    runtime = SimpleNamespace(session_factory=db_session_factory, settings=settings)
    mcp = MCPTestServer(name="personal-only", auth=verifier)
    mcp.add_middleware(production_identity_middleware(db_session_factory, settings=settings))

    @mcp.tool
    async def probe_personal(ctx: Context) -> bool:
        auth = await ctx.get_state("auth")
        assert isinstance(auth, AuthIdentity) and auth.is_platform_admin
        assert auth.is_personal_user is (not panel)
        if panel:
            with pytest.raises(ToolError, match="personal user credential"):
                _require_platform_admin(auth)
            with pytest.raises(ToolError, match="personal user credential"):
                await change_admin(runtime, auth, subject_id="target")
        else:
            _require_platform_admin(auth)
            await change_admin(runtime, auth, subject_id="target")
        return True

    result = await call_mcp_tool(mcp.http_app(), token=token, name="probe_personal")
    assert "error" not in result


def test_legacy_or_billing_panel_identity_is_never_a_personal_credential() -> None:
    from dataclasses import replace

    base = auth_identity(uuid.uuid4(), uuid.uuid4(), is_admin=False, token_kind="cli")
    assert base.is_personal_user
    for denied in (replace(base, token_kind=None), replace(base, token_label="billing-panel")):
        assert not denied.is_personal_user
        with pytest.raises(ToolError):
            _require_platform_admin(denied)


async def test_panel_operator_mint_refuses_user_snapshot_then_verifies_after_admin_turn(
    db_session, db_session_factory
) -> None:
    tenant = await make_tenant(db_session)
    principal = await make_platform_principal(
        db_session, tenant=tenant, platform="discord", external_id="111111111111111111"
    )
    arguments = dict(
        subject=panel_admin(principal.external_id),
        tenant_id=tenant.id,
        platform="discord",
        platform_user_id=principal.external_id,
        scopes=["tenant:read"],
        label="panel",
        secret=SECRET,
        now=datetime.now(UTC),
    )
    with pytest.raises(OperatorTokenError, match="Send Daimon a message"):
        await mint_panel_operator_token(db_session, **arguments)
    from daimon.core.stores.mcp_tokens import list_mcp_tokens

    assert await list_mcp_tokens(db_session, tenant_id=tenant.id, now=datetime.now(UTC)) == []
    account = await get_account(db_session, principal.account_id)
    assert account is not None and account.role is Role.USER
    # Emulate the native role snapshot recorded by admission, never by the panel.
    await set_role(db_session, principal.account_id, Role.ADMIN)
    minted = await mint_panel_operator_token(db_session, **arguments)
    await db_session.commit()
    verifier = DaimonJWTVerifier(secret=SECRET, sessionmaker=db_session_factory)
    assert await verifier.verify_token(minted.token) is not None
    account = await get_account(db_session, principal.account_id)
    assert account is not None and account.role is Role.ADMIN


@pytest.mark.parametrize("foreign", [False, True])
def test_held_and_foreign_callers_never_inherit_admin_or_human_authority(foreign):
    from daimon.core.turn_hold import TurnHold

    auth = auth_identity(
        uuid.uuid4(),
        uuid.uuid4(),
        platform="discord",
        platform_user_id="user",
        token_kind="cli",
        foreign_home_id="elsewhere" if foreign else None,
        hold=None if foreign else TurnHold("discord", "channel", False),
    )
    assert not auth.is_personal_user
    assert not auth.admin_for()
    assert all(not auth.admin_for(action) for action in DelegatedAction)


async def _platform_admin_app(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    cache: AuthorityCache,
) -> tuple[FastMCP, str]:
    tenant = await make_tenant(db_session, workspace_id="923456789012345678")
    principal = await make_platform_principal(
        db_session, tenant=tenant, platform="discord", external_id="823456789012345678"
    )
    token = await mint_cli_mcp_token(
        db_session,
        account_id=principal.account_id,
        tenant_id=tenant.id,
        secret=SECRET,
        now=datetime.now(UTC),
        ttl_days=1,
    )
    await db_session.commit()
    mcp = MCPTestServer(
        name="platform-admin",
        auth=DaimonJWTVerifier(secret=SECRET, sessionmaker=db_session_factory),
    )
    mcp.add_middleware(
        production_identity_middleware(
            db_session_factory,
            settings=MagicMock(discord=DiscordSettings(bot_token=SecretStr("test"))),
            authority_cache=cache,
        )
    )

    @mcp.tool
    async def probe_admin(ctx: Context) -> bool:
        auth = await ctx.get_state("auth")
        assert isinstance(auth, AuthIdentity)
        return auth.is_platform_admin and auth.is_admin

    return mcp, token


async def test_requests_that_show_no_tools_never_attest_platform_authority(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    facts = AsyncMock(return_value=Membership(is_member=True, is_admin=True))
    monkeypatch.setattr(DiscordRestMembershipResolver, "resolve", facts)
    mcp, token = await _platform_admin_app(db_session, db_session_factory, AuthorityCache())
    await mcp_session(mcp.http_app(), token=token, method="ping")
    assert facts.await_count == 0


async def test_a_burst_of_tool_calls_attests_platform_authority_once(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    facts = AsyncMock(return_value=Membership(is_member=True, is_admin=True))
    monkeypatch.setattr(DiscordRestMembershipResolver, "resolve", facts)
    mcp, token = await _platform_admin_app(db_session, db_session_factory, AuthorityCache())
    app = mcp.http_app()
    for _ in range(3):
        result = await call_mcp_tool(app, token=token, name="probe_admin")
        assert result["result"]["structuredContent"]["result"] is True  # type: ignore[index]
    assert facts.await_count == 1


@pytest.mark.parametrize("failure", [Membership(), RuntimeError("rate limited")])
async def test_failed_attestation_after_the_cached_one_expires_refuses_admin(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
    failure: Membership | Exception,
) -> None:
    now = [1000.0]
    facts = AsyncMock(return_value=Membership(is_member=True, is_admin=True))
    monkeypatch.setattr(DiscordRestMembershipResolver, "resolve", facts)
    mcp, token = await _platform_admin_app(
        db_session, db_session_factory, AuthorityCache(clock=lambda: now[0])
    )
    app = mcp.http_app()
    result = await call_mcp_tool(app, token=token, name="probe_admin")
    assert result["result"]["structuredContent"]["result"] is True  # type: ignore[index]
    facts.return_value, facts.side_effect = None, None
    if isinstance(failure, Exception):
        facts.side_effect = failure
    else:
        facts.return_value = failure
    now[0] += AUTHORITY_TTL_S
    for _ in range(2):
        result = await call_mcp_tool(app, token=token, name="probe_admin")
        assert result["result"]["structuredContent"]["result"] is False  # type: ignore[index]
    assert facts.await_count == 3
    facts.side_effect, facts.return_value = None, Membership(is_member=True, is_admin=True)
    result = await call_mcp_tool(app, token=token, name="probe_admin")
    assert result["result"]["structuredContent"]["result"] is True  # type: ignore[index]


async def test_cached_attestation_never_outlives_a_revoked_daimon_grant(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    tenant = await make_tenant(db_session, workspace_id="723456789012345678")
    principal = await make_platform_principal(
        db_session, tenant=tenant, platform="discord", external_id="623456789012345678"
    )
    key = dict(
        tenant_id=tenant.id,
        platform="discord",
        subject_kind="role",
        subject_id="523456789012345678",
        actor_user_id="owner",
        is_platform_admin=True,
    )
    await change_grant(db_session, **key)
    await db_session.commit()
    facts = AsyncMock(return_value=Membership(is_member=True, role_ids=(key["subject_id"],)))
    monkeypatch.setattr(DiscordRestMembershipResolver, "resolve", facts)
    settings = MagicMock(discord=DiscordSettings(bot_token=SecretStr("test")))
    cache = AuthorityCache()

    async def authority() -> bool:
        resolved = await resolve_authority(
            db_session_factory,
            settings,
            tenant_id=tenant.id,
            platform_user_id=principal.external_id,
            cache=cache,
        )
        return resolved.daimon_admin

    assert await authority()
    await change_grant(db_session, **key, revoke=True)
    await db_session.commit()
    assert not await authority()
    assert facts.await_count == 1


async def _settle() -> None:
    for _ in range(5):
        await asyncio.sleep(0)


async def test_a_lookup_joined_after_the_ttl_never_answers_with_its_older_grant() -> None:
    now = [0.0]
    release = asyncio.Event()
    cache = AuthorityCache(clock=lambda: now[0])
    key = (uuid.uuid4(), "teams", "owner")
    fetches = 0

    async def slow_owner_lookup() -> admin_authority._Attestation | None:
        nonlocal fetches
        fetches += 1
        await release.wait()
        return admin_authority._Attestation(platform_admin=True)

    early = asyncio.create_task(cache.get(key, slow_owner_lookup))
    await _settle()
    now[0] = AUTHORITY_TTL_S + 1
    late = asyncio.create_task(cache.get(key, slow_owner_lookup))
    await _settle()
    release.set()
    for waiter in (early, late):
        with pytest.raises(LookupError):
            await waiter
    assert fetches == 1
    release.clear()
    pending = asyncio.create_task(cache.get(key, slow_owner_lookup))
    await _settle()
    assert fetches == 2, "a late answer must not be cached"
    pending.cancel()


async def test_abandoned_lookups_end_at_the_deadline_and_pending_ones_are_capped() -> None:
    cache = AuthorityCache(ttl_s=0.05, max_in_flight=2)
    started = 0

    async def hung_lookup() -> admin_authority._Attestation | None:
        nonlocal started
        started += 1
        await asyncio.Event().wait()
        return admin_authority._Attestation(platform_admin=True)

    callers = [
        asyncio.create_task(cache.get((uuid.uuid4(), "slack", str(n)), hung_lookup))
        for n in range(2)
    ]
    await _settle()
    with pytest.raises(LookupError, match="too many pending"):
        await cache.get((uuid.uuid4(), "slack", "overflow"), hung_lookup)
    assert started == 2
    for caller in callers:
        caller.cancel()
    await asyncio.gather(*callers, return_exceptions=True)
    await asyncio.sleep(0.1)
    assert not cache._in_flight, "a lookup every caller abandoned must still end"


async def test_slack_rate_limit_reply_refuses_without_being_cached_as_a_denial(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    tenant = await make_tenant(db_session, platform="slack", workspace_id="T0RATELIMIT")
    key = Fernet.generate_key().decode()
    await upsert_slack_bot_token(
        db_session,
        team_id="T0RATELIMIT",
        encrypted_token=encrypt_token(build_multifernet((key,)), "xoxb-test"),
    )
    await db_session.commit()
    replies = [
        {"ok": False, "error": "ratelimited"},
        {
            "ok": True,
            "user": {
                "id": "U0ADMIN",
                "team_id": "T0RATELIMIT",
                "deleted": False,
                "is_bot": False,
                "is_admin": True,
            },
        },
    ]
    asked = 0

    def respond(_request: httpx.Request) -> httpx.Response:
        nonlocal asked
        asked += 1
        return httpx.Response(200, json=replies[asked - 1])

    real_client = httpx.AsyncClient
    monkeypatch.setattr(
        admin_authority.httpx,
        "AsyncClient",
        lambda **kwargs: real_client(transport=httpx.MockTransport(respond), **kwargs),
    )
    settings = MagicMock(crypto=SimpleNamespace(keys=(SecretStr(key),)))
    cache = AuthorityCache()

    async def authority() -> bool:
        resolved = await resolve_authority(
            db_session_factory,
            settings,
            tenant_id=tenant.id,
            platform_user_id="U0ADMIN",
            cache=cache,
        )
        return resolved.platform_admin

    assert not await authority()
    assert await authority()
    assert asked == 2
