"""Build the default backend around the host's already-configured SDK client.

This introduces no client, setting, credential lookup or provider request.
Adapters retain ownership of client configuration and lifetime.
"""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, overload
from uuid import uuid4

from anthropic import AsyncAnthropic
from daimon.core.anthropic_guard import (
    AnthropicUnconfigured,
    anthropic_configured,
    anthropic_disabled,
    require_anthropic_allowed,
)
from mux.contracts.config import ConfigRevision
from mux.contracts.events import Event
from mux.contracts.ids import ResourceRef, Scope
from mux.contracts.ports import ManagedAgents
from mux.drivers.anthropic import (
    AnthropicEvents,
    AnthropicManagedAgents,
    ResourceAuthorization,
    SecretResolver,
)
from mux.errors import ScopeViolation, UnsupportedCapability
from mux.profiles import get_profile
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

if TYPE_CHECKING:
    from daimon.core.agent_record_ports import RecordRoutedManagedAgents
    from daimon.core.provider_key_gate import ProviderKeySource
    from daimon.core.stores.neutral_catalog import AgentRevision
    from daimon.core.turn.contained_check import ContainedCheck
    from daimon.core.turn.deps import TurnDeps
    from daimon.core.turn.prepare import ProviderPreparationRequest


@dataclass(frozen=True)
class TurnRuntime:
    """Opaque provider-owned dependencies; host factories narrow their own types.

    The factory receives the admitted configuration and authorized scope.
    Transport implementations and journal/usage store protocols belong to
    the provider driver; this seam does not construct SDK clients.
    """

    transport_factory: Callable[[ConfigRevision, Scope], object]
    journal: object
    usage_store: object
    read_agent_counterpart: (
        Callable[[ProviderPreparationRequest], Awaitable[AgentRevision]] | None
    ) = field(default=None, kw_only=True)
    # Runs once when the turn ends (success, failure, cancel or deadline): revokes
    # per-turn credentials the runtime minted.
    end_of_turn: Callable[[], Awaitable[None]] | None = field(default=None, kw_only=True)
    # Called only by run_prepared_turn inside its finalizer-guarded block.
    start_credential_renewal: Callable[[bool], None] | None = field(default=None, kw_only=True)
    # Publishes a template row's counterpart for the admitted agent version, once.
    materialize_root: Callable[[ProviderPreparationRequest], Awaitable[AgentRevision]] | None = (
        field(default=None, kw_only=True)
    )
    # The check a contained run's provider requests pass; None for every other turn.
    contained: ContainedCheck | None = field(default=None, kw_only=True)
    # Names the API key this turn runs on, for the key's rate-limit wait and turn caps.
    provider_key: ProviderKeySource | None = field(default=None, kw_only=True)


@dataclass(frozen=True)
class TurnBackendRequest:
    """An admitted turn; provider factories own their injected runtime dependencies."""

    profile: str
    client: AsyncAnthropic
    scope: Scope
    session_id: str
    read_timeout_s: float = 120.0
    deps: TurnDeps | None = None
    config: ConfigRevision | None = None
    session: ResourceRef | None = None
    runtime: TurnRuntime | None = None
    on_stop_event: Callable[[ResourceRef, Event], Awaitable[None]] | None = None

    @property
    def model(self) -> str | None:
        return self.config.model if self.config is not None else None


@dataclass(frozen=True)
class TurnBackend:
    backend: ManagedAgents
    session: ResourceRef


BackendFactory = Callable[[TurnBackendRequest], TurnBackend]


def _anthropic_turn_backend(request: TurnBackendRequest) -> TurnBackend:
    require_anthropic_allowed()
    workspace = request.session.account_scope_id if request.session is not None else str(uuid4())
    authorization = ResourceAuthorization(
        request.scope, frozenset({("session", request.session_id)})
    )

    async def on_stop_event(event: Event) -> None:
        if request.on_stop_event is not None:
            await request.on_stop_event(
                resource_ref(backend, "session", request.session_id, scope=request.scope), event
            )

    backend = AnthropicManagedAgents(
        request.client,
        account_scope_id=workspace,
        authorization=authorization,
        events=AnthropicEvents(
            request.client,
            workspace,
            authorization,
            stream_read_timeout_s=request.read_timeout_s,
            on_stop_event=on_stop_event if request.on_stop_event is not None else None,
        ),
    )
    return TurnBackend(
        backend=backend,
        session=resource_ref(backend, "session", request.session_id, scope=request.scope),
    )


def turn_backend(request: TurnBackendRequest) -> TurnBackend:
    """Compose exactly the admitted profile, or fail before any provider I/O."""
    if request.config is not None and (
        request.config.profile != request.profile
        or request.config.channel.tenant_id != request.scope.tenant_id
    ):
        raise ScopeViolation(request.session_id, "backend request differs from admitted config")
    if request.profile != "anthropic.managed_agents" and request.session is None:
        raise ScopeViolation(request.session_id, "provider turn has no native prepared binding")
    if request.session is not None and (
        request.session.id != request.session_id
        or request.session.kind != "session"
        or request.session.tenant_id != request.scope.tenant_id
        or request.session.account_id != request.scope.account_id
        or request.session.provider != get_profile(request.profile).provider
    ):
        raise ScopeViolation(request.session_id, "backend request has a foreign native session")
    from daimon.core.turn.runtimes import hosted_backend

    hosted = hosted_backend(request.profile)
    factory = (
        _anthropic_turn_backend
        if request.profile == "anthropic.managed_agents"
        else hosted.backend
        if hosted is not None
        else None
    )
    if factory is None:
        raise UnsupportedCapability(("host_turn_backend",), request.profile)
    bound = factory(request)
    profile = bound.backend.capabilities()
    session = bound.session
    if profile.profile_id != request.profile or (
        session.id != request.session_id
        or session.kind != "session"
        or session.provider != profile.provider
        or session.tenant_id != request.scope.tenant_id
        or session.account_id != request.scope.account_id
    ):
        raise ScopeViolation(request.session_id, "factory returned a foreign profile or session")
    if request.session is not None and session != request.session:
        raise ScopeViolation(request.session_id, "factory replaced the authorized native session")
    return bound


@overload
def managed_agents(
    client: AsyncAnthropic,
    *,
    scope: Scope | None = None,
    resources: frozenset[tuple[str, str]] = frozenset(),
    secrets: SecretResolver | None = None,
    records: None = None,
    leaving: bool = False,
) -> AnthropicManagedAgents: ...
@overload
def managed_agents(
    client: AsyncAnthropic | None,
    *,
    scope: Scope | None = None,
    resources: frozenset[tuple[str, str]] = frozenset(),
    secrets: SecretResolver | None = None,
    records: async_sessionmaker[AsyncSession],
) -> RecordRoutedManagedAgents: ...
@overload
def managed_agents(
    client: AsyncAnthropic | None,
    *,
    scope: Scope | None = None,
    resources: frozenset[tuple[str, str]] = frozenset(),
    secrets: SecretResolver | None = None,
    records: async_sessionmaker[AsyncSession] | None,
) -> AnthropicManagedAgents: ...
def managed_agents(
    client: AsyncAnthropic | None,
    *,
    scope: Scope | None = None,
    resources: frozenset[tuple[str, str]] = frozenset(),
    secrets: SecretResolver | None = None,
    records: async_sessionmaker[AsyncSession] | None = None,
    leaving: bool = False,
) -> AnthropicManagedAgents:
    """The one Managed Agents constructor for host code.

    With `records`, agent and environment ports serve Daimon-owned records from
    the database and refuse Anthropic only for calls that reach it; `client` may
    then be None (a keyless install). In a self-hosted operation records reach
    Anthropic and sessions do not (`ModelGuardedManagedAgents`), except `leaving`: the
    session a conversation moves away from, whose text and files its new self-hosted one
    takes over. Reading it sends no model anything.
    """
    authorization = ResourceAuthorization(scope, resources) if scope is not None else None
    if records is not None:
        # The record store imports host modules that import this one.
        from daimon.core.agent_record_ports import RecordRoutedManagedAgents

        return RecordRoutedManagedAgents(
            client, records=records, authorization=authorization, secrets=secrets
        )
    if client is None:
        raise AnthropicUnconfigured("No Anthropic key is configured on this Daimon install.")
    if not anthropic_disabled() or (leaving and anthropic_configured(client)):
        return AnthropicManagedAgents(client, authorization=authorization, secrets=secrets)
    if not anthropic_configured(client):
        require_anthropic_allowed()
    from daimon.core.agent_record_ports import ModelGuardedManagedAgents

    return ModelGuardedManagedAgents(client, authorization=authorization, secrets=secrets)


def resource_ref(
    backend: AnthropicManagedAgents, kind: str, native_id: str, *, scope: Scope
) -> ResourceRef:
    return ResourceRef(
        id=native_id,
        kind=kind,
        provider="anthropic",
        account_scope_id=backend.account_scope_id,
        tenant_id=scope.tenant_id,
        account_id=scope.account_id,
    )


def resource_scope(
    *,
    tenant_id: str,
    account_id: str = "service",
    authorization_id: str = "host-resource",
) -> Scope:
    """Build a tenant scope from the host's existing authorization decision."""
    return Scope(
        tenant_id=tenant_id,
        account_id=account_id,
        principal_id="daimon",
        authorization_id=authorization_id,
    )


def owner_turn_scope(scope: Scope, shared_owner: str | None) -> Scope:
    """A shared thread's provider state runs as the thread's own owner, not the caller."""
    if shared_owner is None:
        return scope
    return resource_scope(
        tenant_id=scope.tenant_id, account_id=shared_owner, authorization_id=scope.authorization_id
    )


def platform_scope(reason: str, *, authorization_id: str = "platform-resource") -> Scope:
    return Scope.platform(reason=reason, authorization_id=authorization_id)
