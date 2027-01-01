"""Shared GitHub connection actions for chat panels."""

from __future__ import annotations

import uuid
from datetime import datetime

from daimon.core.agent_ownership import owns_agent
from daimon.core.agent_pins import POLICY_UNREADABLE_REFUSAL
from daimon.core.config import Settings
from daimon.core.github_credentials import build_multifernet, encrypt_token
from daimon.core.native_admins import AdminCaller, load_live_subject, read_stored_admin
from daimon.core.scope import DeploymentDefault
from daimon.core.stores.access_policy import load_access_policy
from daimon.core.stores.github_access import (
    SERVER_WIDE_GRANT_MESSAGE,
    AdmissibleGrantRows,
    Asker,
    InstallationLimitError,
    ReadOnlyMultiInstallationError,
    SessionVaultBudgetError,
    request_repositories,
)
from daimon.core.stores.github_access_requests import PERSON_WAIT_ERROR
from daimon.core.stores.github_connect import (
    CHANNEL_LIMITED_REPO_MESSAGE,
    PINNED_AGENT_MESSAGE,
    expire_pending_invitation,
    mint_invitation,
    require_app_eligible_agent,
    set_invitation_encrypted_token,
)
from daimon.core.stores.github_panel_grants import (
    INVALID_CHANGE_MESSAGE,
    GrantsPanel,
    RepoChoice,
    activate_grants,
    load_grants_panel,
    remove_panel_grant,
    stage_panel_grant,
)
from daimon.core.stores.github_request_choices import (
    AGENT_GONE_TEXT,
    CONNECT_FIRST_TEXT,
    OWN_CONNECTION_TEXT,
    UNKNOWN_ADMIN_TEXT,
)
from daimon.core.stores.identity import get_or_create_platform_principal
from daimon.core.stores.security_audit import append_event
from daimon.core.web_links import WebLinks
from sqlalchemy.ext.asyncio import AsyncSession

__all__ = [
    "GrantsPanel",
    "RepoChoice",
    "activate_grants",
    "load_grants_panel",
    "remove_panel_grant",
    "stage_panel_grant",
    "CONNECT_COPY",
    "connect_root",
    "connect_link",
    "sync_connect_admin",
    "can_manage_agent_github",
    "requester_manages_agent",
]

CONNECT_COPY = "Choose repos on GitHub. If someone else has access to them, send them this link."


def may_read_grant_inventory(*, manages: bool, has_person: bool = True) -> bool:
    """Only an agent manager or a job without a person may see management grants."""
    return manages or not has_person


async def load_request_grants_panel(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    agent_id: uuid.UUID,
    asker: Asker,
    agent_name: str | None = None,
) -> GrantsPanel:
    """Show a member only repositories available to that request."""
    reach = await request_repositories(session, tenant_id=tenant_id, agent_id=agent_id, asker=asker)
    rows: AdmissibleGrantRows = reach.rows
    if agent_name is not None:
        policy = await load_access_policy(session, tenant_id=tenant_id)
        rule = policy.agent_rules.get(agent_name)
        if rule is not None and rule.runs_in is not None:
            rows = tuple(
                (grant, repo, profile)
                for grant, repo, profile in rows
                if repo.scope_agent_id == agent_id
            )
    repos = tuple(
        RepoChoice(
            repo_id=repo.repo_id,
            full_name=repo.repo_full_name,
            max_access=profile if reach.mode == "on" else repo.max_access,
            baseline=grant.baseline_access,
            ceiling=profile if reach.mode == "on" else grant.ceiling_access,
            staged=False,
            working=grant.is_working_repo,
            live_baseline=grant.baseline_access,
            live_ceiling=profile if reach.mode == "on" else grant.ceiling_access,
        )
        for grant, repo, profile in sorted(rows, key=lambda row: row[1].repo_id)
    )
    return GrantsPanel(
        repos=repos,
        working_repo=next((repo.full_name for repo in repos if repo.working), None),
    )


async def can_manage_agent_github(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    platform: str,
    caller: AdminCaller,
    agent_names: tuple[str | None, ...],
    ma_agent_id: str,
    is_daimon_managed: bool,
    default: DeploymentDefault,
) -> bool:
    """A platform admin, or an owner of the agent, can connect, grant and remove its repos.

    The owner is read now, from the live caller's platform user; a defaults-managed
    agent has no owner who counts.
    """
    if (
        await load_live_subject(session, tenant_id=tenant_id, platform=platform, caller=caller)
    ).is_admin:
        return True
    return (
        not is_daimon_managed
        and caller.platform_user_id is not None
        and await owns_agent(
            session,
            tenant_id=tenant_id,
            ma_agent_id=ma_agent_id,
            platform=platform,
            platform_user_id=caller.platform_user_id,
        )
    )


async def requester_manages_agent(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    account_id: uuid.UUID,
    platform: str | None,
    platform_user_id: str | None,
    agent_name: str | None,
    ma_agent_id: str | None,
    default: DeploymentDefault,
    is_daimon_managed: bool | None,
    other_names: tuple[str | None, ...] = (),
    allow_owner: bool = True,
) -> bool:
    """The stored native admin role, or a current owner of the agent, for an out-of-turn save.

    The owner is read from the owner tables at the call, never from the invitation
    that carries the request. A person from another organisation never owns an agent
    and a defaults-managed agent has no owner who counts. A caller whose credential
    cannot stand for an owner (an agent-scoped key) passes `allow_owner=False`.
    """
    if not agent_name or not ma_agent_id or platform is None or is_daimon_managed is None:
        return False
    stored = await read_stored_admin(
        session,
        tenant_id=tenant_id,
        platform=platform,
        account_id=account_id,
        platform_user_id=platform_user_id,
    )
    if stored.is_admin:
        return True
    return (
        allow_owner
        and not is_daimon_managed
        and await owns_agent(
            session, tenant_id=tenant_id, ma_agent_id=ma_agent_id, account_id=account_id
        )
    )


async def sync_connect_admin(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    platform: str,
    platform_user_id: str,
    is_platform_admin: bool,
) -> None:
    """Ensure a verified platform caller has a principal; never persist authority."""
    if is_platform_admin is not True:
        raise ValueError("Only a platform admin can connect GitHub.")
    await get_or_create_platform_principal(
        session, tenant_id=tenant_id, platform=platform, external_id=platform_user_id
    )


_PUBLIC_ERRORS = frozenset(
    {
        "A repo is no longer connected here. Review your choices.",
        INVALID_CHANGE_MESSAGE,
        POLICY_UNREADABLE_REFUSAL,
        "Connect the working repo first.",
        "Give this agent read and write access to its working repo first.",
        "Connect the agent's skill repo first.",
        "Give this agent read access to its skill repo first.",
        "This repo is no longer connected.",
        "Select at least one repo.",
        "Only an admin can manage connected repos.",
        "Only an admin can connect GitHub.",
        "Only an admin can approve this request.",
        "Only an admin can connect repos.",
        CHANNEL_LIMITED_REPO_MESSAGE,
        PINNED_AGENT_MESSAGE,
        SERVER_WIDE_GRANT_MESSAGE,
        PERSON_WAIT_ERROR,
        AGENT_GONE_TEXT,
        CONNECT_FIRST_TEXT,
        OWN_CONNECTION_TEXT,
        UNKNOWN_ADMIN_TEXT,
        "This request couldn't be saved just now. Try the button again.",
    }
)


def safe_github_error(error: ValueError) -> str:
    """Keep internal access and storage terminology off chat screens."""
    if isinstance(
        error, (InstallationLimitError, SessionVaultBudgetError, ReadOnlyMultiInstallationError)
    ):
        return str(error)
    message = str(error)
    return message if message in _PUBLIC_ERRORS else "GitHub didn't answer. Try again in a minute."


def connect_root(settings: Settings) -> str | None:
    """Where every Connect GitHub link opens: the web app when it runs, else the MCP host.

    None unless the complete App flow is configured.
    """
    app = settings.github_app
    web = WebLinks.from_settings(settings.web)
    root = web.base if web is not None else settings.mcp.app_root_url
    if (
        root is None
        or app.app_id is None
        or app.app_slug is None
        or app.private_key is None
        or app.client_id is None
        or app.client_secret is None
        or not settings.crypto.keys
    ):
        return None
    return root


async def connect_link(
    session: AsyncSession,
    *,
    settings: Settings,
    tenant_id: uuid.UUID,
    platform: str,
    platform_user_id: str,
    verified_tenant_admin: bool,
    workspace_label: str | None = None,
    requester_label: str | None = None,
    start_over: bool = False,
    agent_id: uuid.UUID | None = None,
    agent_name: str | None = None,
    agent_ma_id: str | None = None,
    verified_agent_manager: bool = False,
    origin_parent_channel_id: str | None = None,
    origin_thread_id: str | None = None,
    origin_followup_token: str | None = None,
    origin_followup_expires_at: datetime | None = None,
) -> str:
    """Mint for the clicker after resolving their current account.

    A server-wide link needs a live tenant admin. A link for one agent also
    allows someone the caller checked manages it (`can_manage_agent_github`);
    their repos are for that agent only.
    """
    root = connect_root(settings)
    if root is None:
        raise ValueError("GitHub connection is not configured here.")
    for_agent = agent_id is not None and agent_name is not None
    if verified_tenant_admin:
        await sync_connect_admin(
            session,
            tenant_id=tenant_id,
            platform=platform,
            platform_user_id=platform_user_id,
            is_platform_admin=True,
        )
    if verified_tenant_admin or (for_agent and verified_agent_manager):
        principal = await get_or_create_platform_principal(
            session, tenant_id=tenant_id, platform=platform, external_id=platform_user_id
        )
        account_id = principal.account_id
    else:
        raise ValueError("Only an admin can connect GitHub.")
    if agent_id is not None and agent_name is not None:
        await require_app_eligible_agent(
            session,
            tenant_id=tenant_id,
            agent_id=agent_id,
            agent_name=agent_name,
        )
    if start_over:
        await expire_pending_invitation(
            session,
            tenant_id=tenant_id,
            requester_account_id=account_id,
        )
    fernet = build_multifernet(tuple(key.get_secret_value() for key in settings.crypto.keys))
    token = await mint_invitation(
        session,
        tenant_id=tenant_id,
        requester_account_id=account_id,
        requester_label=requester_label or platform_user_id,
        requester_platform_user_id=platform_user_id,
        workspace_label=workspace_label,
        agent_id=agent_id,
        agent_name=agent_name,
        agent_ma_id=agent_ma_id,
        agent_manager_verified=verified_tenant_admin or verified_agent_manager,
        verified_platform_admin=verified_tenant_admin,
        origin_platform=platform,
        origin_parent_channel_id=origin_parent_channel_id,
        origin_thread_id=origin_thread_id,
        encrypted_origin_followup=(
            encrypt_token(fernet, origin_followup_token) if origin_followup_token else None
        ),
        origin_followup_expires_at=origin_followup_expires_at,
    )
    await set_invitation_encrypted_token(
        session, token=token, encrypted_token=encrypt_token(fernet, token)
    )
    await append_event(
        session,
        tenant_id=tenant_id,
        account_id=account_id,
        agent_id=agent_id,
        platform=platform,
        platform_user_id=platform_user_id,
        tool_name="github_connect",
        operation="github_connect",
        outcome="allowed",
        reason="invitation minted",
    )
    return f"{root}/oauth/github/connect/{token}"
