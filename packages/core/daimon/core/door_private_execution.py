"""The Claude execution record behind a private data-server read."""

from __future__ import annotations

from dataclasses import dataclass, replace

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


@dataclass(frozen=True, slots=True)
class PrivateExecution:
    pin: PrivateReadPin
    origin: TurnOriginRow
    mapping: ThreadSessionRow
    agent_id: str
    installed: DoorRegistration
    facts: DoorTokenFacts
    connections: DoorConnections


@dataclass(frozen=True, slots=True)
class PrivateRecords:
    agent: BetaManagedAgentsAgent
    session: BetaManagedAgentsSession


class ClaudePrivateExecution:
    """Read and confirm the provider records for one private execution."""

    async def identify(
        self, db: AsyncSession, *, credential: SessionCredential
    ) -> tuple[PrivateReadPin, TurnOriginRow, ThreadSessionRow]:
        return await identify_private_read(db, credential=credential)

    async def prepare(
        self,
        db: AsyncSession,
        *,
        pin: PrivateReadPin,
        origin: TurnOriginRow,
        mapping: ThreadSessionRow,
        settings: Settings,
        credential: SessionCredential,
        registration: DoorRegistration,
        edits: bool,
    ) -> PrivateExecution:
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
        return PrivateExecution(pin, origin, mapping, agent_id, installed, facts, connections)

    async def records(
        self,
        client: AsyncAnthropic,
        *,
        settings: Settings,
        credential: SessionCredential,
        registration: DoorRegistration,
        declaration: DoorServer,
        tool_name: str,
        draft: bool,
        edits: bool,
        private: bool,
        own_run: bool,
        execution: PrivateExecution,
    ) -> PrivateRecords:
        try:
            require_anthropic(client)
            provider = client.with_options(max_retries=0)
            provider_scope = resource_scope(
                tenant_id=str(credential.tenant_id),
                account_id=str(credential.account_id),
                authorization_id="admitted-turn",
            )
            # The provider's agent record and connector conflicts are checked at the start only.
            saved = await retrieve_agent(
                provider, execution.agent_id, scope=provider_scope, records=None
            )
            if not saved_agent_matches(
                saved,
                tenant_id=credential.tenant_id,
                ma_agent_id=execution.agent_id,
                agent_name=execution.origin.responder_name,
            ):
                raise ReadRefused("changed")
            provider_session = await retrieve_session_record(
                provider, execution.mapping.ma_session_id, scope=provider_scope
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
        if not private_session_matches(provider_session, execution.pin, execution.mapping):
            raise ReadRefused("access")
        installed_tool_present = (
            installed_write_present if draft or edits else installed_read_present
        )
        if not (
            credential.connection
            or installed_tool_present(provider_session, declaration, execution.installed, tool_name)
        ):
            raise ReadRefused("access")
        choice = replace(
            declared_door_choice(
                registration,
                declaration,
                private=private,
                own_run=own_run,
            ),
            registration=execution.installed,
        )
        if not ordinary_connections_clear(
            provider_session,
            saved,
            choice,
            tool_name,
            execution.connections,
            installed=not credential.connection,
        ):
            raise ReadRefused("access")
        snapshot = execution.mapping.effective_config
        assert snapshot is not None
        if not relay_scope_clear(settings, snapshot, saved, provider_session):
            raise ReadRefused("access")
        return PrivateRecords(saved, provider_session)

    async def lock(self, db: AsyncSession, *, execution: PrivateExecution) -> Lease:
        return await lock_private_read(db, pin=execution.pin, mapping=execution.mapping)

    async def token_deadline(
        self, db: AsyncSession, *, settings: Settings, execution: PrivateExecution
    ) -> float | None:
        return await confirm_door_token_in(db, settings=settings, facts=execution.facts)

    async def stamp(
        self, db: AsyncSession, *, execution: PrivateExecution, locked_lease: Lease
    ) -> TurnOriginRow:
        return await read_private_stamp(db, pin=execution.pin, locked_lease=locked_lease)

    def memory_permitted(
        self, *, execution: PrivateExecution, records: PrivateRecords, current: TurnOriginRow
    ) -> bool:
        return private_memory_access_permitted(
            records.session, execution.pin, execution.mapping, current
        )


CLAUDE_PRIVATE_EXECUTION = ClaudePrivateExecution()
