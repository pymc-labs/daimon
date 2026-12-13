"""The bound repo trusts its App grant; alternate reads need personal access."""

import uuid
from dataclasses import replace
from datetime import UTC, datetime
from types import SimpleNamespace
from typing import cast
from unittest.mock import AsyncMock, MagicMock

import pytest
from cryptography.fernet import Fernet
from daimon.adapters.mcp.auth.resolver import AuthIdentity
from daimon.adapters.mcp.runtime import McpRuntime
from daimon.adapters.mcp.tools import repo_memory as tools
from daimon.core.access_policy import TenantAccessPolicy
from daimon.core.config import (
    AnthropicSettings,
    DatabaseSettings,
    DiscordSettings,
    GithubAppSettings,
    RepoMemorySettings,
    Settings,
)
from daimon.core.github_credentials import build_multifernet
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.stores.domain import FeatureTarget, Role, TurnOriginRow
from daimon.core.stores.external_ids import GITHUB, IMPORTED, ExternalId, add_if_free
from daimon.core.stores.feature_values import set_feature_value
from daimon.core.stores.github_access import AgentGrant, AuthorizedRepo
from daimon.core.stores.github_links import get_user, linked_github_identity, save_verified_link
from daimon.testing.factories import make_account, make_platform_principal, make_tenant
from fastmcp import FastMCP
from fastmcp.exceptions import ToolError
from pydantic import PostgresDsn, SecretStr
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from ..harness import auth_identity


def setup_call(
    monkeypatch: pytest.MonkeyPatch,
) -> tuple[SimpleNamespace, AuthIdentity, TurnOriginRow]:
    tenant, account = uuid.uuid4(), uuid.uuid4()
    origin = TurnOriginRow(
        id=uuid.uuid4(),
        tenant_id=tenant,
        account_id=account,
        chat_session_id="signed-session",
        memory_read_only=False,
        human_invocation=True,
        attended=True,
        platform="discord",
        parent_channel_id="channel",
        thread_id="thread",
        responder_ma_agent_id="ma_agent",
        responder_name="Agent",
        configuration_target_ma_agent_id=None,
        configuration_target_name=None,
        role=Role.USER,
        created_at=datetime.now(UTC),
        expires_at=datetime.now(UTC),
    )
    auth = auth_identity(
        account,
        tenant,
        role=Role.USER,
        platform="discord",
        chat_session_id="signed-session",
        chat_agent_id=derive_agent_uuid(tenant_id=tenant, ma_agent_id="ma_agent"),
        is_chat_execution=True,
    )
    runtime = SimpleNamespace(
        settings=SimpleNamespace(
            repo_memory=RepoMemorySettings(enabled=True), github_app=GithubAppSettings()
        ),
        session_factory=MagicMock(),
        fernet=object(),
    )
    target = AuthorizedRepo(
        tenant_id=tenant,
        repo_id=17,
        owner_id=1,
        installation_id=1,
        repo_full_name="owner/repo",
        max_access="read",
        authorized_by_github_user_id=1,
        authorized_by_account_id=account,
        authorized_at=datetime.now(UTC),
        status="active",
        status_reason=None,
        version=1,
    )
    grant = AgentGrant(
        tenant_id=tenant,
        agent_id=auth.chat_agent_id,
        repo_id=17,
        baseline_access="read",
        ceiling_access="read",
        mount_path=None,
        is_working_repo=True,
        granted_by_account_id=account,
        granted_at=datetime.now(UTC),
        version=1,
    )
    monkeypatch.setattr(tools, "require_turn_origin", AsyncMock(return_value=origin))
    monkeypatch.setattr(tools, "load_channel_policy", AsyncMock(return_value=TenantAccessPolicy()))
    monkeypatch.setattr(
        tools,
        "effective_app_grant_view",
        AsyncMock(return_value=(((grant, target, "read"),), None, None, ())),
    )
    monkeypatch.setattr(tools, "resolve_features", AsyncMock(return_value=_features("on")))
    return runtime, auth, origin


def _features(value: str) -> SimpleNamespace:
    def on(key: str) -> bool:
        return key == "repo_memory" and value == "on"

    return SimpleNamespace(on=on)


async def test_repo_memory_off_at_the_place_refuses(monkeypatch: pytest.MonkeyPatch) -> None:
    """A place with repository memory off refuses the tools, whatever the session holds."""
    runtime, auth, _ = setup_call(monkeypatch)
    resolve = AsyncMock(return_value=_features("off"))
    monkeypatch.setattr(tools, "resolve_features", resolve)
    with pytest.raises(ToolError, match="off here"):
        await tools.resolve_repo(runtime, auth, origin_context_id="origin")
    assert resolve.await_args is not None, "the place's features were read"
    place = resolve.await_args.args[2]
    assert (place.channel_id, place.thread_id, place.agent_id) == (
        "channel",
        "thread",
        "ma_agent",
    ), "resolved at the origin's place"


async def test_bound_repo_needs_no_personal_link(monkeypatch: pytest.MonkeyPatch) -> None:
    runtime, auth, _ = setup_call(monkeypatch)
    personal = AsyncMock(side_effect=AssertionError("Must not request a personal GitHub link"))
    monkeypatch.setattr(tools, "signed_in_github_user_id", personal)
    for write in (False, True):
        target = await tools.resolve_repo(runtime, auth, origin_context_id="origin", write=write)
        assert target.repo_id == 17
    assert (
        await tools.resolve_repo(runtime, auth, origin_context_id="origin", repo="OWNER/REPO")
    ).repo_id == 17
    personal.assert_not_called()


async def test_missing_working_grant_refuses(monkeypatch: pytest.MonkeyPatch) -> None:
    runtime, auth, _ = setup_call(monkeypatch)
    monkeypatch.setattr(
        tools, "effective_app_grant_view", AsyncMock(return_value=((), None, None, ()))
    )
    with pytest.raises(ToolError, match="No readable working"):
        await tools.resolve_repo(runtime, auth, origin_context_id="origin", write=True)


@pytest.mark.parametrize("write", [False, True])
async def test_routine_and_worker_refuse(monkeypatch: pytest.MonkeyPatch, write: bool) -> None:
    runtime, auth, _ = setup_call(monkeypatch)
    for identity in (replace(auth, routine_id=uuid.uuid4()), replace(auth, agent_id=uuid.uuid4())):
        with pytest.raises(ToolError, match="interactive"):
            await tools.resolve_repo(runtime, identity, origin_context_id="origin", write=write)


@pytest.mark.parametrize("operation", ["save", "delete"])
async def test_restricted_origin_blocks_both_mutations(
    monkeypatch: pytest.MonkeyPatch, operation: str
) -> None:
    runtime, auth, _ = setup_call(monkeypatch)
    policy = TenantAccessPolicy.model_validate(
        {"channel_rules": {"channel": {"readers": "inside"}}}
    )
    monkeypatch.setattr(tools, "load_channel_policy", AsyncMock(return_value=policy))
    with pytest.raises(ToolError, match="restricted"):
        await tools.repo_memory_impl(runtime, auth, operation=operation, origin_context_id="origin")


async def test_unattended_foreign_and_unknown_origins_refuse(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    runtime, auth, origin = setup_call(monkeypatch)
    for update in (
        {"attended": False},
        {"human_invocation": None},
        {"sender_foreign": True},
        {"shared_channel": True},
    ):
        monkeypatch.setattr(
            tools, "require_turn_origin", AsyncMock(return_value=origin.model_copy(update=update))
        )
        with pytest.raises(ToolError):
            await tools.resolve_repo(runtime, auth, origin_context_id="origin", write=True)
    monkeypatch.setattr(
        tools, "require_turn_origin", AsyncMock(side_effect=ToolError("invalid origin"))
    )
    with pytest.raises(ToolError, match="invalid origin"):
        await tools.resolve_repo(runtime, auth, origin_context_id="forged", write=True)


def _settings(**extra: object) -> Settings:
    return Settings.model_validate(
        {
            "database": DatabaseSettings(url=PostgresDsn("postgresql+asyncpg://u:p@localhost/d")),
            "anthropic": AnthropicSettings(api_key=SecretStr("test")),
            "discord": DiscordSettings(bot_token=SecretStr("test")),
            **extra,
        }
    )


async def test_native_family_needs_setup_and_a_feature_not_locked_off() -> None:
    async def names(settings: Settings) -> set[str]:
        mcp = FastMCP()
        tools.register_repo_memory_tools(mcp, cast(McpRuntime, SimpleNamespace(settings=settings)))
        return {t.name for t in await mcp.local_provider.list_tools()}

    assert not await names(_settings()), "no setup, no tools"
    setup = RepoMemorySettings(enabled=True)
    assert await names(_settings(repo_memory=setup)) == {
        "repo_memory_list",
        "repo_memory_view",
        "repo_memory_save",
        "repo_memory_delete",
    }, "set up is enough: the feature defaults On"
    locked = _settings(repo_memory=setup, features={"repo_memory": "off:locked"})
    assert not await names(locked), "the deployment locking it Off removes the tools"


async def test_alternate_repo_requires_personal_access(monkeypatch: pytest.MonkeyPatch) -> None:
    runtime, auth, _ = setup_call(monkeypatch)
    granted = await tools.effective_app_grant_view()
    grant, target, profile = granted[0][0]
    monkeypatch.setattr(
        tools,
        "effective_app_grant_view",
        AsyncMock(
            return_value=(
                ((grant.model_copy(update={"is_working_repo": False}), target, profile),),
                None,
                None,
                (),
            )
        ),
    )
    monkeypatch.setattr(tools, "signed_in_github_user_id", AsyncMock(return_value=None))
    with pytest.raises(ToolError, match="own GitHub sign-in"):
        await tools.resolve_repo(runtime, auth, origin_context_id="origin", repo="owner/repo")


@pytest.mark.parametrize("read_only", [None, True])
async def test_unknown_or_inherited_restriction_denies_both_writes(
    monkeypatch: pytest.MonkeyPatch, read_only: bool | None
) -> None:
    runtime, auth, origin = setup_call(monkeypatch)
    monkeypatch.setattr(
        tools,
        "require_turn_origin",
        AsyncMock(return_value=origin.model_copy(update={"memory_read_only": read_only})),
    )
    for operation in ("save", "delete"):
        with pytest.raises(ToolError, match="restricted"):
            await tools.repo_memory_impl(
                runtime, auth, operation=operation, origin_context_id="origin"
            )


async def test_an_imported_github_link_never_reaches_another_accounts_sign_in(
    monkeypatch: pytest.MonkeyPatch,
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """At On, an account whose GitHub link was imported, with no sign-in of its own, asks to
    read another repository. Another account signed in as that same GitHub account: its
    tokens are not read or refreshed, and the person is told to sign in."""
    runtime, auth, _ = setup_call(monkeypatch)
    here = await make_tenant(db_session, workspace_id="imported-here")
    imported = await make_account(db_session, tenant=here)
    await set_feature_value(
        db_session,
        tenant_id=here.id,
        target=FeatureTarget("workspace"),
        key="github_user_access",
        value="on",
        set_by=None,
        surface="cli",
    )
    tie = ExternalId(GITHUB, "4242", IMPORTED, "someone", "discord", "730000000000004242")
    assert await add_if_free(db_session, tenant_id=here.id, account_id=imported.id, tie=tie) is None
    elsewhere = await make_tenant(db_session, workspace_id="signed-in-elsewhere")
    signer = await make_platform_principal(
        db_session, platform="discord", external_id="730000000000004243", tenant=elsewhere
    )
    await save_verified_link(
        db_session,
        intent_account_id=signer.account_id,
        platform="discord",
        platform_user_id="730000000000004243",
        github_user_id=4242,
        login="someone",
        access_token="theirs",
        refresh_token="their-refresh",
        expires_in=-60,
        refresh_expires_in=86400,
        fernet=build_multifernet((Fernet.generate_key().decode(),)),
    )
    before = await get_user(db_session, github_user_id=4242)
    async with db_session_factory() as session:
        assert await linked_github_identity(session, account_id=imported.id) == 4242
    view = cast(AsyncMock, getattr(tools, "effective_app_grant_view"))  # noqa: B009
    grant, target, profile = cast(tuple[AgentGrant, AuthorizedRepo, str], view.return_value[0][0])
    monkeypatch.setattr(
        tools,
        "effective_app_grant_view",
        AsyncMock(
            return_value=(
                ((grant.model_copy(update={"is_working_repo": False}), target, profile),),
                None,
                None,
                (),
            )
        ),
    )
    monkeypatch.setattr(
        tools, "linked_permissions", AsyncMock(side_effect=AssertionError("a token was used"))
    )
    runtime.session_factory = db_session_factory
    runtime.settings.github_app = GithubAppSettings(
        client_id="client", client_secret=SecretStr("secret")
    )
    asker = replace(auth, account_id=imported.id, tenant_id=here.id)
    with pytest.raises(ToolError, match="own GitHub sign-in"):
        await tools.resolve_repo(
            cast(McpRuntime, runtime), asker, origin_context_id="origin", repo="owner/repo"
        )
    assert await get_user(db_session, github_user_id=4242) == before, "nothing refreshed"
