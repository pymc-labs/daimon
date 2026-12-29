"""The Claude execution record behind a private data-server read."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass, replace
from typing import Protocol, cast

from anthropic import AnthropicError, APIStatusError, AsyncAnthropic
from anthropic.types.beta import BetaManagedAgentsAgent, BetaManagedAgentsSession
from daimon.core.anthropic_guard import AnthropicDisabled, require_anthropic
from daimon.core.config import DoorServer, Settings
from daimon.core.door_comparison import (
    called_door_registration,
    installed_read_present,
    installed_write_present,
    ordinary_connections_clear,
    private_memory_access_permitted,
    private_session_matches,
    relay_scope_clear,
)
from daimon.core.door_decision import ReadRefused
from daimon.core.door_execution import (
    PrivateReadPin,
    identify_private_read,
    lock_private_read,
    read_private_stamp,
)
from daimon.core.door_registration import DoorRegistration
from daimon.core.door_selection import (
    DoorConnections,
    declared_door_choice,
    door_connections,
    saved_agent_matches,
)
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.mcp_auth import (
    DoorTokenFacts,
    SessionCredential,
    confirm_door_token_in,
    session_door_facts,
)
from daimon.core.mux_backend import resource_scope
from daimon.core.mux_compat import retrieve_agent
from daimon.core.session_ports_compat import retrieve_session_record
from daimon.core.stores.domain import ThreadSessionRow, TurnOriginRow
from mux.errors import ProviderError, ScopeViolation
from mux.state.lease import Lease
from sqlalchemy.ext.asyncio import AsyncSession


class IdentifiedPrivateExecution(Protocol):
    @property
    def origin(self) -> TurnOriginRow: ...


class PreparedPrivateExecution(Protocol):
    @property
    def agent_id(self) -> str: ...


class SavedAgent(Protocol):
    @property
    def name(self) -> str | None: ...

    @property
    def metadata(self) -> Mapping[str, str]: ...


class PrivateExecutionRecords(Protocol):
    @property
    def agent(self) -> SavedAgent: ...


class PrivateExecutionPort(Protocol):
    """The provider's execution records; handles belong to the selected implementation."""

    async def identify(
        self, db: AsyncSession, *, credential: SessionCredential
    ) -> IdentifiedPrivateExecution: ...

    async def prepare(
        self,
        db: AsyncSession,
        *,
        identified: IdentifiedPrivateExecution,
        settings: Settings,
        credential: SessionCredential,
        registration: DoorRegistration,
        edits: bool,
    ) -> PreparedPrivateExecution: ...

    async def records(
        self,
        client: object,
        *,
        saved: object | None,
        settings: Settings,
        credential: SessionCredential,
        registration: DoorRegistration,
        declaration: DoorServer,
        tool_name: str,
        draft: bool,
        edits: bool,
        private: bool,
        own_run: bool,
        execution: PreparedPrivateExecution,
    ) -> PrivateExecutionRecords: ...

    async def lock(self, db: AsyncSession, *, execution: PreparedPrivateExecution) -> Lease: ...

    async def token_deadline(
        self, db: AsyncSession, *, settings: Settings, execution: PreparedPrivateExecution
    ) -> float | None: ...

    async def stamp(
        self, db: AsyncSession, *, execution: PreparedPrivateExecution, locked_lease: Lease
    ) -> TurnOriginRow: ...

    def memory_permitted(
        self,
        *,
        execution: PreparedPrivateExecution,
        records: PrivateExecutionRecords,
        current: TurnOriginRow,
    ) -> bool: ...


@dataclass(frozen=True, slots=True)
class ClaudeIdentifiedExecution:
    pin: PrivateReadPin
    origin: TurnOriginRow
    mapping: ThreadSessionRow


@dataclass(frozen=True, slots=True)
class ClaudePreparedExecution:
    pin: PrivateReadPin
    origin: TurnOriginRow
    mapping: ThreadSessionRow
    agent_id: str
    installed: DoorRegistration
    facts: DoorTokenFacts
    connections: DoorConnections


@dataclass(frozen=True, slots=True)
class ClaudeRecords:
    agent: BetaManagedAgentsAgent
    session: BetaManagedAgentsSession


async def prepare_private_execution(
    db: AsyncSession,
    *,
    identified: IdentifiedPrivateExecution,
    settings: Settings,
    credential: SessionCredential,
    registration: DoorRegistration,
    edits: bool,
) -> ClaudePreparedExecution:
    claude_identified = cast(ClaudeIdentifiedExecution, identified)
    pin, origin, mapping = (
        claude_identified.pin,
        claude_identified.origin,
        claude_identified.mapping,
    )
    snapshot = mapping.effective_config
    agent_id = mapping.ma_agent_id
    if (
        snapshot is None
        or not agent_id
        or snapshot.agent_name != origin.responder_name
        or agent_id != origin.responder_ma_agent_id
        or derive_agent_uuid(tenant_id=credential.tenant_id, ma_agent_id=agent_id)
        != credential.agent_id
        or mapping.seal_ids is None
        or not (credential.connection or snapshot.uses_receiver_session_credentials)
        or (edits and (snapshot.mcp_hold is not None or snapshot.memory_scope is not None))
        or (installed := called_door_registration(settings, snapshot, registration, credential))
        is None
    ):
        raise ReadRefused("access")
    facts = await session_door_facts(
        db,
        settings=settings,
        registration=registration,
        credential=credential,
        agent_name=origin.responder_name,
        session_key=mapping.id,
        seal_ids=frozenset(mapping.seal_ids),
    )
    if facts is None:
        raise ReadRefused("access")
    connections = await door_connections(
        db,
        tenant_id=credential.tenant_id,
        agent_id=credential.agent_id,
        account_id=credential.account_id,
    )
    return ClaudePreparedExecution(pin, origin, mapping, agent_id, installed, facts, connections)


async def read_private_execution_records(
    client: object,
    *,
    saved: object | None,
    settings: Settings,
    credential: SessionCredential,
    registration: DoorRegistration,
    declaration: DoorServer,
    tool_name: str,
    draft: bool,
    edits: bool,
    private: bool,
    own_run: bool,
    execution: PreparedPrivateExecution,
) -> ClaudeRecords:
    claude_execution = cast(ClaudePreparedExecution, execution)
    claude_client = cast(AsyncAnthropic, client)
    try:
        require_anthropic(claude_client)
        provider = claude_client.with_options(max_retries=0)
        provider_scope = resource_scope(
            tenant_id=str(credential.tenant_id),
            account_id=str(credential.account_id),
            authorization_id="admitted-turn",
        )
        # The provider's agent record and connector conflicts are checked at the start only.
        provider_saved = await retrieve_agent(
            provider, claude_execution.agent_id, scope=provider_scope, records=None
        )
        if not saved_agent_matches(
            provider_saved,
            tenant_id=credential.tenant_id,
            ma_agent_id=claude_execution.agent_id,
            agent_name=claude_execution.origin.responder_name,
        ):
            raise ReadRefused("changed")
        provider_session = await retrieve_session_record(
            provider, claude_execution.mapping.ma_session_id, scope=provider_scope
        )
    except ScopeViolation:
        raise ReadRefused("access") from None
    except APIStatusError as failure:
        raise ReadRefused(
            "changed" if failure.status_code in (400, 404) else "unavailable"
        ) from None
    except (AnthropicDisabled, AnthropicError, ProviderError, TimeoutError):
        raise ReadRefused("unavailable") from None
    except ValueError:
        raise ReadRefused("invalid") from None
    if not private_session_matches(
        provider_session, claude_execution.pin, claude_execution.mapping
    ):
        raise ReadRefused("access")
    installed_tool_present = installed_write_present if draft or edits else installed_read_present
    if not (
        credential.connection
        or installed_tool_present(
            provider_session, declaration, claude_execution.installed, tool_name
        )
    ):
        raise ReadRefused("access")
    choice = replace(
        declared_door_choice(
            registration,
            declaration,
            private=private,
            own_run=own_run,
        ),
        registration=claude_execution.installed,
    )
    if not ordinary_connections_clear(
        provider_session,
        provider_saved,
        choice,
        tool_name,
        claude_execution.connections,
        installed=not credential.connection,
    ):
        raise ReadRefused("access")
    snapshot = claude_execution.mapping.effective_config
    assert snapshot is not None
    if not relay_scope_clear(settings, snapshot, provider_saved, provider_session):
        raise ReadRefused("access")
    return ClaudeRecords(provider_saved, provider_session)


class ClaudePrivateExecution:
    """Read and confirm the provider records for one private execution."""

    async def identify(
        self, db: AsyncSession, *, credential: SessionCredential
    ) -> ClaudeIdentifiedExecution:
        return ClaudeIdentifiedExecution(*await identify_private_read(db, credential=credential))

    async def prepare(
        self,
        db: AsyncSession,
        *,
        identified: IdentifiedPrivateExecution,
        settings: Settings,
        credential: SessionCredential,
        registration: DoorRegistration,
        edits: bool,
    ) -> ClaudePreparedExecution:
        return await prepare_private_execution(
            db,
            identified=identified,
            settings=settings,
            credential=credential,
            registration=registration,
            edits=edits,
        )

    async def records(
        self,
        client: object,
        *,
        saved: object | None,
        settings: Settings,
        credential: SessionCredential,
        registration: DoorRegistration,
        declaration: DoorServer,
        tool_name: str,
        draft: bool,
        edits: bool,
        private: bool,
        own_run: bool,
        execution: PreparedPrivateExecution,
    ) -> ClaudeRecords:
        return await read_private_execution_records(
            client,
            saved=saved,
            settings=settings,
            credential=credential,
            registration=registration,
            declaration=declaration,
            tool_name=tool_name,
            draft=draft,
            edits=edits,
            private=private,
            own_run=own_run,
            execution=execution,
        )

    async def lock(self, db: AsyncSession, *, execution: PreparedPrivateExecution) -> Lease:
        identified = cast(ClaudePreparedExecution, execution)
        return await lock_private_read(db, pin=identified.pin, mapping=identified.mapping)

    async def token_deadline(
        self, db: AsyncSession, *, settings: Settings, execution: PreparedPrivateExecution
    ) -> float | None:
        return await confirm_door_token_in(
            db, settings=settings, facts=cast(ClaudePreparedExecution, execution).facts
        )

    async def stamp(
        self, db: AsyncSession, *, execution: PreparedPrivateExecution, locked_lease: Lease
    ) -> TurnOriginRow:
        return await read_private_stamp(
            db, pin=cast(ClaudePreparedExecution, execution).pin, locked_lease=locked_lease
        )

    def memory_permitted(
        self,
        *,
        execution: PreparedPrivateExecution,
        records: PrivateExecutionRecords,
        current: TurnOriginRow,
    ) -> bool:
        claude_execution = cast(ClaudePreparedExecution, execution)
        claude_records = cast(ClaudeRecords, records)
        return private_memory_access_permitted(
            claude_records.session, claude_execution.pin, claude_execution.mapping, current
        )


CLAUDE_PRIVATE_EXECUTION = ClaudePrivateExecution()


def private_execution_port(credential: SessionCredential) -> PrivateExecutionPort:
    """Select the implementation for this credential's execution."""
    return CLAUDE_PRIVATE_EXECUTION
