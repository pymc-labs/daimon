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
    connection_door_registration,
    installed_read_present,
    installed_write_present,
    ordinary_connections_clear,
    private_memory_access_permitted,
    private_session_matches,
    relay_scope_clear,
)
from daimon.core.door_decision import ReadRefused
from daimon.core.door_execution import (
    HostedReadPin,
    PrivateReadPin,
    identify_hosted_run,
    identify_private_read,
    lock_hosted_run,
    lock_private_read,
    read_private_stamp,
)
from daimon.core.door_registration import DoorRegistration, eligible_door_registrations
from daimon.core.door_selection import (
    DoorConnections,
    declared_door_choice,
    door_connections,
    hosted_receiver_conflicts,
    hosted_saved_agent_allowed,
    operator_permits_door_read,
    saved_agent_matches,
)
from daimon.core.features.snapshot import deployment_on
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.mcp_auth import (
    DoorTokenFacts,
    SessionCredential,
    check_door_authority_fields,
    confirm_door_token_in,
    session_door_facts,
)
from daimon.core.mux_backend import resource_scope
from daimon.core.mux_compat import retrieve_agent
from daimon.core.session_ports_compat import retrieve_session_record
from daimon.core.stores.domain import ThreadSessionRow, TurnOriginRow
from mux.errors import ProviderError, ScopeViolation
from mux.profiles import DAIMON_RECORD_PROVIDERS
from mux.profiles.anthropic import MANAGED_AGENTS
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


@dataclass(frozen=True, slots=True)
class HostedIdentifiedExecution:
    pin: HostedReadPin

    @property
    def origin(self) -> TurnOriginRow:
        return self.pin.origin


@dataclass(slots=True)
class HostedPreparedExecution:
    pin: HostedReadPin
    credential: SessionCredential
    agent_id: str
    installed: DoorRegistration
    connections: DoorConnections
    deadline: float | None = None


@dataclass(frozen=True, slots=True)
class HostedRecords:
    agent: BetaManagedAgentsAgent


async def _hosted_connections(
    db: AsyncSession,
    *,
    settings: Settings,
    credential: SessionCredential,
    registration: DoorRegistration,
    origin: TurnOriginRow,
) -> tuple[DoorRegistration, DoorConnections]:
    """What a hosted private job's run reads `registration` with. Raises `ReadRefused`."""
    installed = connection_door_registration(settings, registration)
    if (
        credential.provider not in DAIMON_RECORD_PROVIDERS
        or not credential.connection
        or installed is None
        or credential.seal_ids
        and origin.memory_read_only is not True
    ):
        raise ReadRefused("access")
    try:
        await check_door_authority_fields(
            db,
            settings=settings,
            registration=registration,
            tenant_id=credential.tenant_id,
            account_id=credential.account_id,
            hold=credential.hold,
            seal_ids=credential.seal_ids,
        )
    except ValueError:
        raise ReadRefused("access") from None
    return installed, await door_connections(
        db,
        tenant_id=credential.tenant_id,
        agent_id=credential.agent_id,
        account_id=credential.account_id,
    )


def _hosted_agent_reads(
    settings: Settings,
    agent: BetaManagedAgentsAgent,
    *,
    credential: SessionCredential,
    registration: DoorRegistration,
    origin: TurnOriginRow,
    connections: DoorConnections,
) -> bool:
    """Whether the saved agent is the run's own, and nothing it has of its own shares the
    server's name or address."""
    return hosted_saved_agent_allowed(
        settings,
        agent,
        tenant_id=credential.tenant_id,
        credential_agent_id=credential.agent_id,
        record_agent_id=origin.responder_ma_agent_id,
        record_agent_name=origin.responder_name,
        provider=credential.provider,
    ) and not hosted_receiver_conflicts(
        settings,
        registration,
        saved=agent,
        provider=credential.provider,
        connections=connections,
    )


async def hosted_run_reads(
    db: AsyncSession,
    *,
    settings: Settings,
    credential: SessionCredential,
    origin: TurnOriginRow,
    saved: BetaManagedAgentsAgent,
    server: str,
    tool: str,
) -> bool:
    """Whether a hosted private job's run may make this read of an attached `server`, as far as
    its credential, its agent and the operator's rules say: for a list, by what decides each call.
    The run's lease and its owner's Spaces are the call's to check."""
    registration = next(
        (entry for entry in eligible_door_registrations(settings) if entry.name == server), None
    )
    if registration is None:
        return False
    try:
        _, connections = await _hosted_connections(
            db, settings=settings, credential=credential, registration=registration, origin=origin
        )
    except ReadRefused:
        return False
    return _hosted_agent_reads(
        settings,
        saved,
        credential=credential,
        registration=registration,
        origin=origin,
        connections=connections,
    ) and operator_permits_door_read(settings.tool_safety, server=server, tool=tool, arguments=None)


class HostedPrivateExecution:
    """The stamped lease and Daimon's saved record for a hosted owner-DM fire."""

    __slots__ = ()

    async def identify(
        self, db: AsyncSession, *, credential: SessionCredential
    ) -> HostedIdentifiedExecution:
        return HostedIdentifiedExecution(await identify_hosted_run(db, credential=credential))

    async def prepare(
        self,
        db: AsyncSession,
        *,
        identified: IdentifiedPrivateExecution,
        settings: Settings,
        credential: SessionCredential,
        registration: DoorRegistration,
        edits: bool,
    ) -> HostedPreparedExecution:
        pin = cast(HostedIdentifiedExecution, identified).pin
        origin = pin.origin
        if edits:
            raise ReadRefused("access")
        installed, connections = await _hosted_connections(
            db, settings=settings, credential=credential, registration=registration, origin=origin
        )
        return HostedPreparedExecution(
            pin, credential, origin.responder_ma_agent_id, installed, connections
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
    ) -> HostedRecords:
        del client, declaration, tool_name, private, own_run
        prepared = cast(HostedPreparedExecution, execution)
        origin = prepared.pin.origin
        agent = saved if isinstance(saved, BetaManagedAgentsAgent) else None
        if (
            agent is None
            or draft
            or edits
            or not _hosted_agent_reads(
                settings,
                agent,
                credential=credential,
                registration=registration,
                origin=origin,
                connections=prepared.connections,
            )
        ):
            raise ReadRefused("access")
        return HostedRecords(agent)

    async def lock(self, db: AsyncSession, *, execution: PreparedPrivateExecution) -> Lease:
        prepared = cast(HostedPreparedExecution, execution)
        prepared.deadline, locked_lease = await lock_hosted_run(
            db, credential=prepared.credential, pin=prepared.pin
        )
        return locked_lease

    async def token_deadline(
        self, db: AsyncSession, *, settings: Settings, execution: PreparedPrivateExecution
    ) -> float | None:
        del db, settings
        return cast(HostedPreparedExecution, execution).deadline

    async def stamp(
        self, db: AsyncSession, *, execution: PreparedPrivateExecution, locked_lease: Lease
    ) -> TurnOriginRow:
        prepared = cast(HostedPreparedExecution, execution)
        return await read_private_stamp(
            db,
            pin=PrivateReadPin(
                prepared.pin.origin.id, prepared.credential.grant, prepared.pin.lease
            ),
            locked_lease=locked_lease,
        )

    def memory_permitted(
        self,
        *,
        execution: PreparedPrivateExecution,
        records: PrivateExecutionRecords,
        current: TurnOriginRow,
    ) -> bool:
        del execution, records, current
        return True


HOSTED_PRIVATE_EXECUTION = HostedPrivateExecution()


def private_execution_port(
    credential: SessionCredential, settings: Settings
) -> PrivateExecutionPort:
    """Select the implementation for this credential's execution."""
    if (
        credential.provider != MANAGED_AGENTS.provider
        and credential.session_kind == "private"
        and credential.routine_execution is not None
        and deployment_on(settings, "provider_dm_signing", "discord")
    ):
        return HOSTED_PRIVATE_EXECUTION
    return CLAUDE_PRIVATE_EXECUTION
