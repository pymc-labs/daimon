"""Install and verify a receiver batch for personal session creation."""

from __future__ import annotations

import asyncio
import datetime as dt
import uuid
from collections.abc import Awaitable, Callable, Collection, Mapping, Sequence
from dataclasses import dataclass, replace
from functools import partial
from typing import TYPE_CHECKING, TypeGuard, cast

import structlog
from anthropic import AsyncAnthropic
from anthropic.types.beta import (
    BetaManagedAgentsAgent,
    BetaManagedAgentsMCPServerURLDefinition,
    BetaManagedAgentsMCPToolset,
    BetaManagedAgentsSession,
    BetaManagedAgentsSessionAgent,
)
from daimon.core.agent_mcp_credentials import agent_mcp_write_lock
from daimon.core.mcp_identity import SessionKind
from daimon.core.mcp_server_url import session_mcp_url
from daimon.core.mcp_vault import (
    ensure_agent_mcp_vault,
    refresh_agent_mcp_vault,
    refresh_restricted_receiver_credentials,
)
from daimon.core.session_exit import ReleaseFailed, check_forward, check_release, ordinary_factory
from daimon.core.session_snapshot import (
    DeclaredReceiver,
    MaTool,
    hash_mcp_servers,
    hash_tools,
)
from daimon.core.stores.mcp_tokens import revoke_mcp_token
from daimon.core.tool_safety import ToolSafetyPolicy
from daimon.core.turn_hold import TurnHold
from mux.contracts.ids import Scope
from mux.drivers.anthropic import SessionReceipt
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

if TYPE_CHECKING:
    from daimon.core.door_selection import DoorChoice, DoorRequest

type Sessions = async_sessionmaker[AsyncSession]
type AgentModel = BetaManagedAgentsAgent
type Server = BetaManagedAgentsMCPServerURLDefinition

log = structlog.get_logger(__name__)


@dataclass(frozen=True, slots=True)
class SessionMount:
    ordinary_vault_id: str
    tools_sha256: str
    mcp_servers_sha256: str
    app_chat_jti: uuid.UUID | None = None
    declared_receivers: tuple[DeclaredReceiver, ...] = ()
    receiver_vault_id: str | None = None
    receiver_only: bool = False


@dataclass(frozen=True, slots=True)
class DoorInstallation:
    choices: tuple[DoorChoice, ...]
    grant: str
    receiver_vault_id: str | None = None
    receiver_only: bool = False


@dataclass(slots=True)
class DoorAttempt:
    relay_vault_id: str | None = None
    owned_session_id: str | None = None
    cleanup_required: bool = False


class DoorFallback(Exception):
    def __init__(self, message: str, *, stage: str) -> None:
        super().__init__(message)
        self.stage = stage


def _identifier(value: object) -> TypeGuard[str]:
    return type(value) is str and bool(value) and value == value.strip()


def _string_metadata(value: object) -> TypeGuard[Mapping[str, str]]:
    return isinstance(value, Mapping) and all(
        type(key) is str and type(item) is str
        for key, item in cast(Mapping[object, object], value).items()
    )


async def install_session_doors(
    client: AsyncAnthropic,
    *,
    sessions: Sessions,
    request: DoorRequest,
    agent: AgentModel,
    agent_id: uuid.UUID,
    account_id: uuid.UUID,
    tenant_id: uuid.UUID,
    scope: Scope,
    management_grant: str | None,
    execution_vault_id: str | None,
    ordinary_vault_ids: tuple[str, ...],
    servers: Sequence[Server],
    tools: Sequence[MaTool],
    hidden: frozenset[str],
    policy: ToolSafetyPolicy,
    hold: TurnHold | None,
    credential_seal_ids: Collection[str] = (),
    secret: bytes,
    attempt: DoorAttempt,
    clock: Callable[[], dt.datetime],
    session_kind: SessionKind,
) -> DoorInstallation | None:
    from daimon.core.door_selection import (
        placed_doors,
        report_receiver_name_conflict,
        select_door_mount,
    )

    check_forward(sessions)
    on_name_conflict = partial(
        report_receiver_name_conflict, ordinary_factory(sessions), tenant_id, agent.id
    )
    try:
        choices = await placed_doors(sessions, request, agent=agent, policy=policy, clock=clock)
        if not choices:
            return None
        async with agent_mcp_write_lock(sessions, tenant_id=tenant_id, agent_id=agent_id) as db:
            selected = await select_door_mount(
                db,
                client,
                request=request,
                choices=choices,
                agent=agent,
                agent_id=agent_id,
                scope=scope,
                servers=servers,
                tools=tools,
                hidden=hidden,
                vault_ids=ordinary_vault_ids,
                on_name_conflict=on_name_conflict,
            )
        check_forward(sessions)
        if not selected:
            return None
        root = request.settings.mcp.public_url
        assert root is not None
        chosen = tuple(
            replace(choice, registration=choice.registration.for_session(str(root)))
            for choice in selected
        )
        attempt.cleanup_required = True
        receiver_only = execution_vault_id is None
        if execution_vault_id is None:
            management_grant = str(uuid.uuid4())
            execution_vault_id = await ensure_agent_mcp_vault(
                client,
                account_id=account_id,
                agent_id=agent_id,
                jwt_secret=secret,
                public_url=session_mcp_url(str(root), management_grant),
                now=clock(),
                session_factory=sessions,
                chat_session_id=management_grant,
                hold=hold,
                scope=scope,
                initialize=False,
            )
            if not _identifier(execution_vault_id) or execution_vault_id in ordinary_vault_ids:
                raise ValueError("invalid receiver session vault")
            attempt.relay_vault_id = execution_vault_id
            await refresh_restricted_receiver_credentials(
                client,
                vault_id=execution_vault_id,
                account_id=account_id,
                agent_id=agent_id,
                jwt_secret=secret,
                public_url=str(root),
                grant=management_grant,
                receivers={
                    choice.registration.name: choice.registration.local_url for choice in chosen
                },
                now=clock(),
                session_factory=sessions,
                scope=scope,
                session_kind=session_kind,
                hold=hold,
                seal_ids=credential_seal_ids,
            )
        else:
            await refresh_agent_mcp_vault(
                client,
                vault_id=execution_vault_id,
                account_id=account_id,
                agent_id=agent_id,
                jwt_secret=secret,
                public_url=str(root),
                now=clock(),
                session_factory=sessions,
                scope=scope,
                hold=hold,
                seal_ids=credential_seal_ids,
                receiver_session_urls=tuple(choice.registration.local_url for choice in chosen),
            )
        assert management_grant is not None
        check_forward(sessions)
        return DoorInstallation(
            choices=chosen,
            grant=management_grant,
            receiver_vault_id=execution_vault_id,
            receiver_only=receiver_only,
        )
    except ReleaseFailed:
        raise
    except (asyncio.CancelledError, KeyboardInterrupt, SystemExit):
        raise
    except Exception as error:
        check_forward(sessions)
        if attempt.cleanup_required:
            raise DoorFallback("receiver installation failed", stage="session_credential") from None
        log.warning(
            "session.door_selection_failed",
            stage="selection",
            error_type=type(error).__name__,
        )
        return None


def owned_door_session_id(
    receipt: SessionReceipt,
    *,
    tenant_id: uuid.UUID,
    account_id: uuid.UUID,
    grant: str,
) -> str | None:
    identifier = receipt.session_id
    if (
        type(identifier) is not str
        or not identifier
        or identifier.strip() != identifier
        or type(receipt.tenant) is not str
        or receipt.tenant != str(tenant_id)
        or type(receipt.account) is not str
        or receipt.account != str(account_id)
        or type(receipt.grant) is not str
        or receipt.grant != grant
    ):
        return None
    return identifier


def verify_session_mount(
    session: BetaManagedAgentsSession,
    *,
    installation: DoorInstallation,
    agent: AgentModel,
    environment_id: str,
    metadata: Mapping[str, str],
    vault_ids: Sequence[str],
    ordinary_vault_id: str,
    servers: Sequence[Server],
    tools: Sequence[MaTool],
    app_chat_jti: uuid.UUID | None = None,
) -> tuple[BetaManagedAgentsSession, SessionMount]:
    from daimon.core.door_selection import checked_door_arrays, door_pair

    if (
        not isinstance(cast(object, session), BetaManagedAgentsSession)
        or not {"id", "type", "status", "environment_id", "metadata", "agent", "vault_ids"}
        <= session.model_fields_set
        or not _identifier(session.id)
        or type(session.type) is not str
        or session.type != "session"
        or session.archived_at is not None
        or type(session.status) is not str
        or session.status not in {"idle", "running", "rescheduling"}
        or type(session.environment_id) is not str
        or session.environment_id != environment_id
        or not _string_metadata(session.metadata)
        or any(session.metadata.get(key) != value for key, value in metadata.items())
        or type(session.vault_ids) is not list
        or any(not _identifier(value) for value in session.vault_ids)
        or len(session.vault_ids) != len(vault_ids)
        or set(session.vault_ids) != set(vault_ids)
    ):
        raise DoorFallback("receiver session mismatch", stage="verify") from None

    returned = session.agent
    if (
        not isinstance(cast(object, returned), BetaManagedAgentsSessionAgent)
        or not {"type", "id", "name", "version", "mcp_servers", "tools"}
        <= returned.model_fields_set
        or type(returned.type) is not str
        or returned.type != "agent"
        or type(returned.id) is not str
        or returned.id != agent.id
        or type(returned.name) is not str
        or returned.name != agent.name
        or type(returned.version) is not int
        or returned.version != agent.version
        or type(returned.mcp_servers) is not list
        or type(returned.tools) is not list
    ):
        raise DoorFallback("receiver session mismatch", stage="verify") from None

    try:
        actual_servers, actual_tools = checked_door_arrays(
            servers=returned.mcp_servers, tools=returned.tools
        )
        ordinary_servers, ordinary_tools = checked_door_arrays(servers=servers, tools=tools)
    except ValueError:
        raise DoorFallback("receiver session mismatch", stage="verify") from None

    pairs = tuple(door_pair(choice) for choice in installation.choices)
    expected_servers = (*ordinary_servers, *(server for server, _ in pairs))
    expected_tools = (*ordinary_tools, *(tool for _, tool in pairs))
    if (
        len(actual_servers) != len(expected_servers)
        or len(actual_tools) != len(expected_tools)
        or hash_mcp_servers(actual_servers) != hash_mcp_servers(expected_servers)
        or hash_tools(actual_tools) != hash_tools(expected_tools)
    ):
        raise DoorFallback("receiver session mismatch", stage="verify") from None
    for server, tool in pairs:
        returned_servers = [item for item in actual_servers if item.name == server.name]
        returned_tools = [
            item
            for item in actual_tools
            if isinstance(item, BetaManagedAgentsMCPToolset)
            and item.mcp_server_name == tool.mcp_server_name
        ]
        if (
            len(returned_servers) != 1
            or len(returned_tools) != 1
            or returned_servers[0].model_dump(exclude_unset=True)
            != server.model_dump(exclude_unset=True)
            or returned_tools[0].model_dump(exclude_unset=True)
            != tool.model_dump(exclude_unset=True)
        ):
            raise DoorFallback("receiver session mismatch", stage="verify") from None

    checked_agent = returned.model_copy(
        update={"mcp_servers": list(actual_servers), "tools": list(actual_tools)}
    )
    checked = session.model_copy(update={"agent": checked_agent})
    return checked, SessionMount(
        ordinary_vault_id=ordinary_vault_id,
        tools_sha256=hash_tools(ordinary_tools),
        mcp_servers_sha256=hash_mcp_servers(ordinary_servers),
        app_chat_jti=app_chat_jti,
        declared_receivers=tuple(
            DeclaredReceiver(
                name=choice.registration.name,
                digest=choice.registration.digest,
                local_url=choice.registration.local_url,
                channel_scoped=False,
                writes=choice.writes,
            )
            for choice in installation.choices
        ),
        receiver_vault_id=installation.receiver_vault_id,
        receiver_only=installation.receiver_only,
    )


async def revoke_app_chat(sessions: Sessions, jti: uuid.UUID) -> None:
    async with sessions.begin() as db:
        await revoke_mcp_token(db, jti=jti, now=dt.datetime.now(dt.UTC))


async def door_cleanup_step(
    sessions: Sessions,
    stage: str,
    action: Callable[[], Awaitable[object]],
) -> None:
    check_release(sessions)
    try:
        await action()
    except ReleaseFailed:
        raise
    except (asyncio.CancelledError, KeyboardInterrupt, SystemExit):
        raise
    except BaseException as error:
        check_release(sessions)
        log.warning(
            "session.door_cleanup_failed",
            stage=stage,
            error_type=type(error).__name__,
        )
    check_release(sessions)
