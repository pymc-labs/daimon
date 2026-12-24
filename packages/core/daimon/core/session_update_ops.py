"""Apply a compatibility decision's ops to a live MA session.

The shell half of `session_compat`: that module decides *what* has to change,
this one performs it against the API and reports the configuration the session
runs afterwards. Nothing here decides anything — the op list is the decision.

Three failure shapes the caller must act on:

- `SessionBusy` — MA refuses `sessions.update` while the session is running
  ("Cannot update agent while session is running"). That is a wait, not a
  fault: the caller defers and retries at the next bind.
- `EnvMountLost` — the old `.env` resource was deleted and the replacement
  could not be mounted. It IS an exception, because the turn must not run
  against a session whose secrets just vanished, but it carries the snapshot
  the caller must persist: with `env_sha256` cleared, the next bind's decision
  is another `ReplaceEnvFile` that only has to add.
- `RelayVaultMissing` — the agent has a signed-identity server this session holds
  no credential for and can never gain one, because MA fixes a session's vaults
  at create. It IS an exception, raised before any op runs: the caller replaces
  the session, whose successor mounts a relay vault.

Every other API failure propagates; the caller turns it into a preparation
failure that leaves the old session live and untouched.
"""

from __future__ import annotations

import datetime as dt
import uuid
from collections.abc import Sequence
from dataclasses import dataclass
from functools import partial
from typing import TypedDict, cast

import structlog
from anthropic import APIStatusError, AsyncAnthropic
from anthropic.types.beta import BetaManagedAgentsAgent
from anthropic.types.beta.beta_managed_agents_mcp_server_url_definition import (
    BetaManagedAgentsMCPServerURLDefinition,
)
from anthropic.types.beta.beta_managed_agents_session_agent_update_param import (
    BetaManagedAgentsSessionAgentUpdateParam,
    Tool,
)
from anthropic.types.beta.beta_managed_agents_url_mcp_server_params import (
    BetaManagedAgentsURLMCPServerParams,
)
from cryptography.fernet import MultiFernet
from daimon.core.agent_mcp_credentials import (
    McpVaultIds,
    resolve_hidden_mcp_server_names,
    resync_mounted_shared_vault,
    sync_agent_mcp_credentials,
)
from daimon.core.channel_backend import backend_refusal_causes
from daimon.core.config import GithubAppSettings, McpSettings, Settings
from daimon.core.connector_relay import relay_url as connector_url
from daimon.core.credential_env import assemble_env_bytes, upload_env_file
from daimon.core.errors import DaimonError
from daimon.core.features.model_input import DEFAULT_TOOLSET, SessionToolset
from daimon.core.github_app_session import rotate_live_app_tokens
from daimon.core.mcp_identity import identity_relay_urls, relay_base
from daimon.core.mcp_server_url import canonical_mcp_url, same_mcp_url
from daimon.core.mcp_vault import (
    GITHUB_ROUTER_SESSION_TTL,
    promote_receiver_session_credentials,
    refresh_mounted_mcp_vaults,
    refresh_restricted_receiver_credentials,
)
from daimon.core.receiver_offer_history import record_receiver_offers
from daimon.core.session_compat import (
    ChangeReason,
    RemirrorVaultCredentials,
    ReplaceEnvFile,
    ReplaceToolsAndMcpServers,
    RotateAppTokens,
    UpdateOp,
)
from daimon.core.session_ports_compat import (
    add_session_file_record,
    remove_session_resource_record,
    retrieve_session_record,
    session_scope,
    update_session_record,
    walk_session_resource_records,
)
from daimon.core.session_snapshot import (
    MaTool,
    SessionSnapshot,
    has_daimon_toolset,
    hash_env_bytes,
    hash_mcp_servers,
    hash_tools,
    needs_chat_session,
    refreshed_unavailable_state,
    session_mcp_servers,
    session_tools,
    snapshot_has_skills,
)
from daimon.core.stores import github_router_sessions
from daimon.core.stores.agent_daimon_tools import record_enabled_daimon_tools
from daimon.core.stores.agent_files import list_agent_files
from daimon.core.stores.domain import AgentFileRow
from daimon.core.tool_safety import ToolSafetyPolicy
from daimon.core.turn_hold import TurnHold
from mux.contracts.ids import Revision, Scope
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

log = structlog.get_logger(__name__)

__all__ = [
    "AppliedOps",
    "EnvMountLost",
    "RelayVaultMissing",
    "SessionBusy",
    "apply_update_ops",
]

_ENV_MOUNT_PATH = ".env"
_RUNNING_MARKER = "while session is running"


class _ReceiverRefreshArgs(TypedDict, total=False):
    receiver_session_vault_id: str
    receiver_session_urls: tuple[str, ...]


@dataclass(frozen=True, slots=True)
class AppliedOps:
    """Every op ran. `snapshot` is what the session runs from the next turn."""

    snapshot: SessionSnapshot
    applied: tuple[ChangeReason, ...]


@dataclass(frozen=True, slots=True)
class SessionBusy:
    """MA refused a mid-turn update. `snapshot` is what DID apply before that."""

    snapshot: SessionSnapshot
    applied: tuple[ChangeReason, ...]


class EnvMountLost(DaimonError):
    """The old `.env` is gone and the new one could not be mounted."""

    def __init__(self, *, snapshot: SessionSnapshot, session_id: str) -> None:
        super().__init__(f"the .env resource for session {session_id} could not be remounted")
        self.snapshot = snapshot
        self.session_id = session_id


class RelayVaultMissing(Exception):
    """The agent's signed servers need a vault this session was created without.

    Not a `DaimonError`: it asks for a new session, and is no failure to report.
    """

    def __init__(self, *, session_id: str) -> None:
        super().__init__(f"session {session_id} mounts no vault for the agent's signed servers")
        self.session_id = session_id


def _is_session_running(error: APIStatusError) -> bool:
    """MA's refusal to touch a session's agent mid-turn (capability matrix P2.d)."""
    return error.status_code == 400 and _RUNNING_MARKER in str(error).lower()


def _agent_update(
    tools: Sequence[MaTool], mcp_servers: Sequence[BetaManagedAgentsMCPServerURLDefinition]
) -> BetaManagedAgentsSessionAgentUpdateParam:
    """Both arrays, in full, from the agent as it stands now.

    `sessions.update` is a full replacement, so a partial array would silently
    drop whatever it omitted. `vault_ids` is never sent — MA rejects it
    outright ("Updating vault_ids is not yet supported"), and the vault a
    session mounts is fixed at create time anyway.

    "In full" means the caller's full list, not the agent's: a server only
    somebody else's OAuth grant can authenticate is left out here exactly as
    `create_session` leaves it out, or the first configuration change of the
    session's life would push it back onto a caller who cannot open it. And
    both are gated as `create_session` gated them (`session_tools`), or the
    update would write the agent's `always_allow` over the session's
    `always_ask`.
    """
    return {
        "tools": [cast(Tool, tool.model_dump(mode="json")) for tool in tools],
        "mcp_servers": [
            cast(BetaManagedAgentsURLMCPServerParams, server.model_dump(mode="json"))
            for server in mcp_servers
        ],
    }


async def _find_env_resource_id(
    anthropic: AsyncAnthropic, session_id: str, *, scope: Scope
) -> str | None:
    """The mounted `.env`'s resource id, for a snapshot that never recorded one."""
    async for resource in walk_session_resource_records(anthropic, session_id, scope=scope):
        if resource.kind == "artifact" and cast(str, resource.target_path).endswith(
            _ENV_MOUNT_PATH
        ):
            return resource.id
    return None


async def _replace_env_file(
    anthropic: AsyncAnthropic,
    sessionmaker: async_sessionmaker[AsyncSession],
    *,
    op: ReplaceEnvFile,
    session_id: str,
    snapshot: SessionSnapshot,
    tenant_id: uuid.UUID,
    agent_uuid: uuid.UUID,
    scope: Scope,
) -> SessionSnapshot:
    """Swap the session's `.env` for the agent's current secrets, in place.

    Delete-then-add, in that order: MA rejects a second resource at an occupied
    mount path (P0.f/P3.a), and the vacated path is visible to the same turn
    (P3.c). An agent whose last secret was removed keeps no `.env` at all,
    which is what a fresh session for it would mount, as does `agent_env_file` Off.
    """
    rows: list[AgentFileRow] = []
    if op.keep:
        async with sessionmaker() as session:
            rows = await list_agent_files(session, tenant_id=tenant_id, agent_id=agent_uuid)
    if snapshot.github_mode == "app":
        rows = [row for row in rows if row.key not in ("GH_TOKEN", "GITHUB_TOKEN")]

    file_id = (
        await upload_env_file(anthropic, sessionmaker, rows=rows, scope=scope) if rows else None
    )
    cleared = snapshot.model_copy(
        update={"env_sha256": None, "env_file_id": None, "env_resource_id": None}
    )

    resource_id = op.old_resource_id
    if resource_id is None:
        resource_id = await _find_env_resource_id(anthropic, session_id, scope=scope)
    if resource_id is not None:
        try:
            await remove_session_resource_record(anthropic, session_id, resource_id, scope=scope)
        except APIStatusError as error:
            # Already gone is the state we were asking for.
            if error.status_code != 404:
                raise

    if file_id is None:
        return cleared

    try:
        added = await add_session_file_record(
            anthropic, session_id, file_id=file_id, mount_path=op.mount_path, scope=scope
        )
    except APIStatusError as error:
        log.warning(
            "session_update.env_mount_lost",
            session_id=session_id,
            error=str(error),
            causes=backend_refusal_causes(error),
        )
        raise EnvMountLost(snapshot=cleared, session_id=session_id) from error

    return snapshot.model_copy(
        update={
            "env_sha256": hash_env_bytes(assemble_env_bytes(rows)),
            "env_file_id": file_id,
            "env_resource_id": added.id,
        }
    )


async def apply_update_ops(
    anthropic: AsyncAnthropic,
    sessionmaker: async_sessionmaker[AsyncSession],
    *,
    ops: Sequence[UpdateOp],
    session_id: str,
    recorded: SessionSnapshot,
    agent: BetaManagedAgentsAgent,
    tenant_id: uuid.UUID,
    agent_uuid: uuid.UUID,
    account_id: uuid.UUID,
    mcp: McpSettings,
    tool_safety: ToolSafetyPolicy,
    fernet: MultiFernet | None,
    github_fallback_pat: str | None,
    github_app_id: str | None,
    github_app_private_key: str | None,
    agent_github_app: GithubAppSettings | None = None,
    now: dt.datetime,
    asks_before_publishing: bool = False,
    confirmed_tools: frozenset[str] = frozenset(),
    daimon_rule_tools: frozenset[str] = frozenset(),
    toolset: SessionToolset = DEFAULT_TOOLSET,
    mcp_vault_ids: McpVaultIds | None = None,
    shared_owner: uuid.UUID | None = None,
    legacy_memory_servers: tuple[str, ...] = (),
    hold: TurnHold | None = None,
    slack_turn_context_id: uuid.UUID | None = None,
    settings: Settings | None = None,
    attached: bool = True,
) -> AppliedOps | SessionBusy:
    """Run `ops` against the live session and return what it runs afterwards.

    Ops are applied in the order `decide_session_compatibility` produced them
    and each one folds its result into the snapshot, so a `SessionBusy` return
    still reports everything that landed before MA refused. `applied` is
    coarse — the axes an op touches, not the exact fields that differed; the
    caller intersects it with its own decision's reasons. Without `attached`, a data server
    the session still has goes with its next change of servers.
    """
    scope = session_scope(
        tenant_id=tenant_id, account_id=account_id, call_site="session_update_ops:apply_update_ops"
    )
    snapshot = recorded
    receiver_only = recorded.receiver_only
    receiver_vault_id = recorded.receiver_vault_id
    chat_session_id = recorded.chat_session_id
    applied: list[ChangeReason] = []
    scoped_vault: str | None = None
    prune_receiver_offers = partial(record_receiver_offers, agent=agent)

    if recorded.github_transport == "router":
        # A refresh point for the router record, like the vault refresh below.
        await _renew_github_router_session(sessionmaker, session_id=session_id, now=now)

    # Shared workspaces must never acquire a caller's MCP identity. App mode
    # can mount both a caller and a repository vault; refresh every actual slot
    # rather than relying on undocumented provider credential precedence.
    relay_urls = (
        identity_relay_urls(
            (server.url for server in agent.mcp_servers), public_url=str(mcp.public_url)
        )
        if shared_owner is None and mcp.public_url is not None and mcp.jwt_secret is not None
        else ()
    )
    if relay_urls and snapshot.vault_id is None:
        raise RelayVaultMissing(session_id=session_id)
    if (
        shared_owner is None
        and snapshot.vault_id is not None
        and mcp.public_url is not None
        and mcp.jwt_secret is not None
    ):
        mounted_vaults = (snapshot.vault_id,)
        # Discover ordinary relay vaults from the live session. A receiver
        # installation records its own vault and original addresses.
        if snapshot.github_mode == "app" or snapshot.chat_session_id is not None or relay_urls:
            live = await retrieve_session_record(anthropic, session_id, scope=scope)
            mounted_vaults = tuple(dict.fromkeys(live.vault_ids))
        receiver: _ReceiverRefreshArgs = {}
        if receiver_only:
            scoped_vault = receiver_vault_id
            grant = chat_session_id
            if scoped_vault is None or scoped_vault not in mounted_vaults or grant is None:
                raise ValueError("receiver execution vault unavailable")
            root = str(mcp.public_url)
            await refresh_restricted_receiver_credentials(
                anthropic,
                vault_id=scoped_vault,
                account_id=account_id,
                agent_id=agent_uuid,
                jwt_secret=mcp.jwt_secret.get_secret_value().encode(),
                public_url=root,
                grant=grant,
                receivers={
                    item.name: item.local_url
                    for item in recorded.declared_receivers
                    if item.local_url == connector_url(root, item.name)
                },
                now=now,
                session_factory=sessionmaker,
                scope=scope,
                hold=hold,
            )
            mounted_vaults = tuple(
                vault_id for vault_id in mounted_vaults if vault_id != scoped_vault
            )
        elif receiver_vault_id is not None:
            receiver = {
                "receiver_session_vault_id": receiver_vault_id,
                "receiver_session_urls": tuple(
                    item.local_url for item in recorded.declared_receivers
                ),
            }
        reachable = await refresh_mounted_mcp_vaults(
            anthropic,
            vault_ids=mounted_vaults,
            account_id=account_id,
            agent_id=agent_uuid,
            jwt_secret=mcp.jwt_secret.get_secret_value().encode(),
            public_url=str(mcp.public_url),
            now=now,
            session_factory=sessionmaker,
            scope=scope,
            relay_urls=relay_urls,
            hold=hold,
            **receiver,
        )
        if not reachable.issuperset(relay_urls):
            raise RelayVaultMissing(session_id=session_id)

    for op in ops:
        match op:
            case ReplaceEnvFile():
                snapshot = await _replace_env_file(
                    anthropic,
                    sessionmaker,
                    op=op,
                    session_id=session_id,
                    snapshot=snapshot,
                    tenant_id=tenant_id,
                    agent_uuid=agent_uuid,
                    scope=scope,
                )
                applied.append("env_file")
            case ReplaceToolsAndMcpServers():
                hidden = await resolve_hidden_mcp_server_names(
                    sessionmaker,
                    tenant_id=tenant_id,
                    agent_id=agent_uuid,
                    account_id=account_id,
                    server_urls={server.name: server.url for server in agent.mcp_servers},
                )
                public_url = None if mcp.public_url is None else str(mcp.public_url)
                tools = session_tools(
                    agent,
                    hidden,
                    tool_safety=tool_safety,
                    public_url=public_url,
                    asks_before_publishing=asks_before_publishing,
                    confirmed_tools=confirmed_tools,
                    daimon_rule_tools=daimon_rule_tools,
                    legacy_memory_servers=legacy_memory_servers,
                    toolset=toolset,
                    # The live session's skills, which it keeps until `/new`.
                    has_skills=snapshot_has_skills(recorded),
                )
                await record_enabled_daimon_tools(
                    sessionmaker,
                    tenant_id=tenant_id,
                    agent_id=agent_uuid,
                    tools=[tool.model_dump(mode="json") for tool in tools],
                    agent_version=agent.version,
                )
                promotes_receiver = scoped_vault is not None and needs_chat_session(
                    agent, uses_receiver_session_credentials=True, toolset=toolset, hidden=hidden
                )
                servers = session_mcp_servers(
                    agent,
                    hidden,
                    tool_safety=tool_safety,
                    public_url=public_url,
                    confirmed_tools=confirmed_tools,
                    chat_session_id=(
                        None if receiver_only and not promotes_receiver else chat_session_id
                    ),
                    # The session's own mode: an in-place update never flips it.
                    github_transport=recorded.github_transport,
                    toolset=toolset,
                )
                if promotes_receiver and not has_daimon_toolset(servers, tools):
                    raise ValueError("the session credential requires Daimon's toolset")
                # The update replaces both arrays, so an installed receiver is sent again.
                # The hashes below stay those of the ordinary arrays.
                pairs = ()
                trimmed: set[str] = set()
                if attached and recorded.receiver_bindings and isinstance(settings, Settings):
                    from daimon.core.door_comparison import installed_door_pairs
                    from daimon.core.door_selection import report_receiver_name_conflict

                    pairs, trimmed = installed_door_pairs(
                        settings,
                        recorded,
                        agent,
                        await retrieve_session_record(anthropic, session_id, scope=scope),
                        servers=servers,
                        tools=tools,
                        on_name_conflict=partial(
                            report_receiver_name_conflict, sessionmaker, tenant_id, agent.id
                        ),
                    )
                try:
                    await update_session_record(
                        anthropic,
                        session_id,
                        scope=scope,
                        agent_id=agent.id,
                        revision=Revision(
                            local=snapshot.agent_version, native=str(snapshot.agent_version)
                        ),
                        agent=_agent_update(
                            (*tools, *(toolset for _, toolset in pairs)),
                            (*servers, *(server for server, _ in pairs)),
                        ),
                    )
                except APIStatusError as error:
                    if not _is_session_running(error):
                        raise
                    log.info(
                        "session_update.deferred_busy",
                        session_id=session_id,
                        causes=backend_refusal_causes(error),
                    )
                    return SessionBusy(snapshot=snapshot, applied=tuple(applied))
                snapshot = snapshot.model_copy(
                    update={
                        "tools_sha256": hash_tools(tools),
                        "mcp_servers_sha256": hash_mcp_servers(servers),
                    }
                )
                kept = {
                    server.name: {config.name for config in toolset.configs}
                    for server, toolset in pairs
                }
                declared = tuple(
                    item.model_copy(
                        update={
                            "writes": tuple(name for name in item.writes if name in kept[item.name])
                        }
                    )
                    for item in recorded.declared_receivers
                    if item.name in kept
                )
                if scoped_vault is not None and promotes_receiver:
                    assert mcp.public_url is not None and mcp.jwt_secret is not None
                    assert chat_session_id is not None
                    await promote_receiver_session_credentials(
                        anthropic,
                        vault_id=scoped_vault,
                        account_id=account_id,
                        agent_id=agent_uuid,
                        jwt_secret=mcp.jwt_secret.get_secret_value().encode(),
                        public_url=str(mcp.public_url),
                        grant=chat_session_id,
                        receivers={item.name: item.local_url for item in declared},
                        now=now,
                        session_factory=sessionmaker,
                        scope=scope,
                        hold=hold,
                    )
                    snapshot = snapshot.model_copy(update={"receiver_only": False})
                if recorded.declared_receivers or receiver_only:
                    snapshot = snapshot.model_copy(
                        update={
                            "declared_receivers": declared,
                            "receiver_tools_after_refresh": {
                                name: tuple(sorted(tool_names)) for name, tool_names in kept.items()
                            },
                            "receiver_vault_id": (
                                recorded.receiver_vault_id
                                if declared or snapshot.receiver_only
                                else None
                            ),
                        }
                    )
                invalidated_offers = {
                    (slot.name, slot.digest)
                    for slot in recorded.receiver_bindings
                    if slot.name in trimmed or slot.name not in kept
                }
                # A rollback can offer removed tools again.
                snapshot = prune_receiver_offers(snapshot, invalidated=invalidated_offers)
                applied.extend(("tools", "mcp_servers"))
            case RotateAppTokens():
                if snapshot.vault_id is None or not isinstance(fernet, MultiFernet):
                    raise ValueError("App session has no vault or encryption")
                access = await rotate_live_app_tokens(
                    anthropic,
                    sessionmaker,
                    session_id=session_id,
                    tenant_id=tenant_id,
                    agent_id=agent_uuid,
                    account_id=account_id,
                    vault_id=snapshot.vault_id,
                    resource_ids=op.resource_ids,
                    unavailable_repos=snapshot.unavailable_repos,
                    config=agent_github_app or GithubAppSettings(),
                    fernet=fernet,
                    installation_ids=op.installation_ids,
                )
                issued_at = int(now.timestamp())
                legacy_issued_at = issued_at
                snapshot = snapshot.model_copy(
                    update={
                        "repo_urls": tuple(
                            url
                            for url in snapshot.repo_urls
                            if url not in access.excluded_repo_urls
                        ),
                        "token_repo_urls": access.token_repo_urls,
                        "token_scopes": access.token_scopes,
                        "token_issued_at_by_installation": {
                            installation_id: min(
                                token.issued_at or issued_at
                                for token in access.tokens
                                if token.installation_id == installation_id
                            )
                            for installation_id in {scope[0] for scope in access.token_scopes}
                        },
                        **refreshed_unavailable_state(
                            snapshot, access.excluded_repo_urls, now=dt.datetime.now(dt.UTC)
                        ),
                        "repo_token_issued_at": legacy_issued_at,
                    }
                )
                applied.append("repo_token_age")
            case RemirrorVaultCredentials():
                # A shared thread re-mirrors its own vault, never a caller's.
                if shared_owner is not None:
                    # Only into a vault this session mounts; see the callee.
                    if fernet is not None and snapshot.vault_id is not None:
                        mounted: tuple[str, ...] = (snapshot.vault_id,)
                        if snapshot.github_mode == "app":
                            live = await retrieve_session_record(anthropic, session_id, scope=scope)
                            mounted = tuple(live.vault_ids)
                        await resync_mounted_shared_vault(
                            anthropic,
                            sessionmaker=sessionmaker,
                            fernet=fernet,
                            tenant_id=tenant_id,
                            agent_id=agent_uuid,
                            owner=shared_owner,
                            mounted_vault_ids=mounted,
                            exclude_github_copilot=snapshot.github_mode == "app",
                            vault_ids=mcp_vault_ids,
                        )
                # The organisation's tokens never reach an external caller's vault.
                elif (
                    fernet is not None
                    and mcp.public_url is not None
                    and mcp.jwt_secret is not None
                    # Nothing to mirror or clean in a session with no vault or no external server.
                    and snapshot.vault_id is not None
                    and any(
                        not same_mcp_url(server.url, str(mcp.public_url))
                        and not canonical_mcp_url(server.url).startswith(
                            relay_base(str(mcp.public_url))
                        )
                        for server in agent.mcp_servers
                    )
                ):
                    await sync_agent_mcp_credentials(
                        anthropic,
                        sessionmaker=sessionmaker,
                        fernet=fernet,
                        tenant_id=tenant_id,
                        agent_id=agent_uuid,
                        account_id=account_id,
                        jwt_secret=mcp.jwt_secret.get_secret_value().encode(),
                        public_url=str(mcp.public_url),
                        now=now,
                        exclude_github_copilot=snapshot.github_mode == "app",
                        vault_ids=mcp_vault_ids,
                        # Into the vault this session mounts, as `create_session` chose it.
                        hold=hold,
                        slack_turn_context_id=slack_turn_context_id,
                    )

    return AppliedOps(snapshot=snapshot, applied=tuple(applied))


async def _renew_github_router_session(
    sessionmaker: async_sessionmaker[AsyncSession], *, session_id: str, now: dt.datetime
) -> None:
    """Push a routed session's router record expiry forward before its turn.

    A closed record is not reopened: its bearer stays refused and the session's
    GitHub MCP calls fail until the session is replaced.
    """
    async with sessionmaker.begin() as db:
        router_session_id = await github_router_sessions.router_session_id_for_ma_session(
            db, ma_session_id=session_id
        )
        renewed = router_session_id is not None and await github_router_sessions.renew(
            db, router_session_id=router_session_id, expires_at=now + GITHUB_ROUTER_SESSION_TTL
        )
    if not renewed:
        log.warning("session_update.github_router_not_renewed", session_id=session_id)
