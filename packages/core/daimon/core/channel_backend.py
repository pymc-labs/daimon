"""Per-channel backend configuration: which provider, profile and model a channel's turns use.

Off by default twice over. With `DAIMON_TURN__CHANNEL_BACKENDS` unset, admission
never reads it. With it set, a channel nobody configured has no revision and
admits exactly as before. A channel's configuration is a chain of immutable
`mux.contracts.config.ConfigRevision`s in `channel_config_revision`; the
newest one applies.

A configured channel is checked at admission, after the config cascade and
before any provider call: its profile must meet what the configuration
requires (`mux.contracts.admission.admit`), and this release must be able to
run it. Anthropic Managed Agents uses the agent's own model, per caller or
shared (`daimon.core.shared_threads`). Explicit OpenAI persistent-workspace
channels use gpt-6-luna per caller and require an injected native host runtime;
anything else is refused visibly as
`backend_unsupported` rather than quietly run on Anthropic.
"""

from __future__ import annotations

import hashlib
import inspect
import json
import re
import uuid
from collections.abc import Awaitable, Callable, Iterator, Mapping, Sequence
from dataclasses import dataclass, replace
from datetime import UTC, datetime
from decimal import Decimal
from functools import partial
from typing import TYPE_CHECKING, Final, Literal, NamedTuple, Protocol, cast, get_args

import structlog
from anthropic import AsyncAnthropic
from anthropic.types.beta import BetaManagedAgentsAgent
from daimon.core.access_policy import OPEN_ACCESS_POLICY
from daimon.core.authz import Action, Subject, authorize
from daimon.core.config import TurnSettings
from daimon.core.db_transient import database_failure_passes, sqlstate
from daimon.core.defaults.builtin_agent import (
    builtin_lookup_names,
    find_agent_or_builtin,
    resolve_builtin_agent_name,
)
from daimon.core.defaults.metadata import (
    MA_METADATA_KEY_MANAGED,
    MA_METADATA_KEY_NAME,
    MA_METADATA_KEY_SETUP_HIDDEN,
    MA_METADATA_KEY_TENANT,
)
from daimon.core.errors import DaimonError
from daimon.core.finer_drops import FINER_DROPS
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.model_presets import model_choice_id
from daimon.core.mux_backend import resource_scope
from daimon.core.mux_compat import source_agent_record
from daimon.core.neutral_resources import HostAgentView, NeutralResourceHost
from daimon.core.permissions import sealed_outside
from daimon.core.pricing import (
    MODEL_PRICING,
    ProviderPrice,
    list_price_preview,
    provider_price_expired_on,
    provider_prices,
    selfhosted_price_preview,
)
from daimon.core.stores import access_policy as policy_store
from daimon.core.stores import agent_backends, agent_owners, mux_state, security_audit
from daimon.core.stores.domain import (
    AgentBackendRevision,
    BackendAgent,
    CompatibilityItem,
    CompatibilityPreview,
    HostRule,
    ModelHost,
    TenantBackendPolicy,
)
from daimon.core.stores.identity import find_platform_principal
from daimon.core.stores.thread_sessions import get_thread_session_at
from mux.contracts.admission import Admission as BackendAdmission
from mux.contracts.admission import admit
from mux.contracts.config import (
    DEFAULT_BACKEND,
    BackendConfig,
    CapabilityRequirement,
    ConfigRevision,
    ResolvedBackend,
    ThreadMode,
    resolve_default,
)
from mux.contracts.ids import PROVIDERS, ChannelRef, ModelRef, Provider, ThreadRef
from mux.contracts.profile import SUPPORTED, Capability, Effort, Profile
from mux.contracts.resources import AgentSpec
from mux.errors import InvalidConfig, ScopeViolation, UnsupportedCapability
from mux.profiles import (
    INLINE_REUSE,
    MANAGED_AGENTS,
    PROFILES,
    RUNNABLE_PROFILES,
    backend_selection,
    fixed_default_model,
    get_profile,
    open_models,
    runnable_selection,
    selectable_models,
    shared_threads_available,
    tariff_gated,
    valid_model_id,
)
from mux.profiles.anthropic import MULTIAGENT_NAMESPACE
from mux.state.lease import Slot
from mux.state.store import ConfigRevisionConflict
from pydantic import JsonValue
from sqlalchemy import func, select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

if TYPE_CHECKING:
    from daimon.core.config import Settings
    from daimon.core.scope import DeploymentDefault
    from daimon.core.selfhosted_models import ModelOffer
    from daimon.core.stores.domain import SelfHostedModelRow

log = structlog.get_logger(__name__)
DEFAULT_BACKEND_LABEL = f"Use default ({DEFAULT_BACKEND.capitalize()})"


class BackendUnsupported(DaimonError):
    """The channel's backend configuration cannot run here.

    Admission turns it into `AdmissionDenied(reason="backend_unsupported")`.
    """


def channel_ref(tenant_id: uuid.UUID, platform: str, channel_id: str) -> ChannelRef:
    return ChannelRef(tenant_id=str(tenant_id), platform=platform, channel_id=channel_id)


async def current_backend(session: AsyncSession, channel: ChannelRef) -> ConfigRevision | None:
    """The channel's newest configuration revision, or None if it was never configured."""
    return await mux_state.latest_config_revision(session, channel, overrides_only=True)


async def is_selfhosted_channel(
    session: AsyncSession, *, tenant_id: uuid.UUID, platform: str, channel_id: str
) -> bool:
    """Whether this channel forbids auxiliary Anthropic calls, even while admission is off."""
    revision = await current_backend(session, channel_ref(tenant_id, platform, channel_id))
    return revision is not None and revision.backend == "selfhosted"


async def channel_provider(
    session: AsyncSession, *, tenant_id: uuid.UUID, platform: str, channel_id: str
) -> Provider | None:
    """The provider a channel is pinned to, or None when nobody configured it."""
    revision = await current_backend(session, channel_ref(tenant_id, platform, channel_id))
    return revision.backend if revision is not None else None


async def agent_native_provider(
    session: AsyncSession, *, tenant_id: uuid.UUID, agent_id: str, agent_name: str
) -> Provider | None:
    """The non-Anthropic provider an agent's preference puts it on, else None.

    Looked up by the saved id, then by name, since a routine's saved id can predate
    a recreate; a friendly name only ever refuses here, it never authorizes.
    """
    provider, _ = await agent_native_choice(
        session, tenant_id=tenant_id, agent_id=agent_id, agent_name=agent_name
    )
    return provider


async def agent_native_choice(
    session: AsyncSession, *, tenant_id: uuid.UUID, agent_id: str, agent_name: str
) -> tuple[Provider | None, AgentBackendRevision | None]:
    """Return the provider and its saved row, if the ID lookup found that row."""
    preference = await agent_backends.current(
        session, tenant_id, derive_agent_uuid(tenant_id=tenant_id, ma_agent_id=agent_id)
    )
    if preference is not None:
        return (preference.backend if preference.backend != DEFAULT_BACKEND else None), preference
    for provider in PROVIDERS:
        if provider != DEFAULT_BACKEND and await agent_backends.has_backend_preference_by_name(
            session, tenant_id=tenant_id, agent_name=agent_name, backend=provider
        ):
            return provider, None
    return None, None


@dataclass(frozen=True)
class ThreadFollow:
    """How this conversation followed its agent's model-provider switch (M03)."""

    kind: Literal["moved", "stays"]
    #: The agent's current selection: what a new conversation runs on.
    provider: Provider
    model: str | None


def effective_model(provider: Provider, model: str | None) -> str | None:
    """A provider default stored as None is that provider's default model."""
    return model or fixed_default_model(provider)


async def thread_follow(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    channel: ChannelRef,
    agent_id: uuid.UUID,
    bound_provider: Provider,
    bound_model: str | None,
    shared: bool,
    providers: tuple[Provider, ...],
    thread: ThreadBackend | None = None,
    retained_local: int | None = None,
) -> ThreadFollow | None:
    """Whether this conversation must follow its agent's switch (M03).

    The person's own slot of a conversation keeps the provider it started on until
    something moves it. A confirmed switch from chat moves it (`_move_this_thread`);
    every other switch (set_agent_backend, a setup panel, the CLI, a hand-over) used
    to leave it on the old provider while the agent said otherwise. So when the
    answering agent's current selection differs from the provider (or, off
    Anthropic, the effective model) this slot runs on, and that selection can run
    here, the slot moves on this message. `agent_id` is the Anthropic source
    agent's, never a provider's own agent. A shared conversation never moves
    ("stays"). Nothing is written here. Admission moves the message by this rule and
    `effective_thread_backend` answers by it, so a turn's guard matches the turn.

    `thread`, the conversation's own model choice, stands in for the agent's.
    A slot bound by an earlier choice (`retained_local`) that no longer holds
    (cleared, changed, or its consent replaced) moves even to the same model.
    """
    preference = (
        thread.consent
        if thread is not None
        else await current_agent_backend(session, tenant_id, agent_id)
    )
    provider: Provider = (
        preference.backend
        if preference is not None and preference.backend is not None
        else MANAGED_AGENTS.provider
    )
    model = effective_model(provider, preference.model if preference is not None else None)
    pin = (
        await mux_state.config_thread_pin(session, channel, retained_local)
        if retained_local
        else None
    )
    still_chosen = pin is None or (
        thread is not None
        and thread.consent is not None
        and pin == (thread.thread_id, thread.consent.digest)
    )
    if (
        still_chosen
        and bound_provider == provider
        and (
            provider == MANAGED_AGENTS.provider
            or effective_model(bound_provider, bound_model) == model
        )
    ):
        return None
    # Only toward a provider that can run here: an unavailable preference never
    # strands a conversation that still works where it is.
    try:
        check_backend(
            ConfigRevision.create(channel, 0, backend_selection(provider, model)),
            providers=providers,
        )
    except (BackendUnsupported, InvalidConfig):
        return None
    return ThreadFollow("stays" if shared else "moved", provider, model)


async def effective_thread_backend(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    platform: str,
    channel_id: str,
    thread_id: str | None,
    caller_id: str | None,
    agent_id: uuid.UUID | None = None,
    daimon_record: bool = False,
) -> Provider:
    """Honor the retained shared/caller binding before the current channel selection.

    Slot order and legacy-session fallback match admission. Only local facts
    are read, so deciding whether provider access is allowed cannot itself
    send conversation content to a provider. With `agent_id`, a revision kept for
    another agent is passed over, as admission passes it (`resolve_preference`),
    and a channel nobody pinned runs the conversation's pick (`thread_backend`, a
    Claude pick only for a Managed Agents record, not a `daimon_record`), else
    that agent's own choice of backend. A conversation kept for that agent runs where
    its next message moves it (`thread_follow`).
    """
    channel = channel_ref(tenant_id, platform, channel_id)
    latest, ever_shared = await current_backend_and_sharing(session, channel)
    kept = await _kept_backend(
        session,
        channel,
        latest,
        ever_shared,
        thread_id=thread_id,
        caller_id=caller_id,
        agent_id=agent_id,
    )
    pinned = latest is not None and (
        agent_id is None
        or await mux_state.config_origin(session, channel, latest.local) != "channel_clear"
    )
    if kept is not None and (agent_id is None or pinned or kept.shared):
        return kept.provider
    if latest is not None and pinned:
        return latest.backend
    if agent_id is None:
        return DEFAULT_BACKEND
    from daimon.core.stores.access_policy import configured_providers
    from daimon.core.thread_models import thread_backend

    picked = await thread_backend(
        session,
        tenant_id=tenant_id,
        platform=platform,
        conversation_id=thread_id or channel_id,
        agent_id=agent_id,
        daimon_record=daimon_record,
    )
    if kept is not None:
        follow = await thread_follow(
            session,
            tenant_id=tenant_id,
            channel=channel,
            agent_id=agent_id,
            bound_provider=kept.provider,
            bound_model=kept.model,
            shared=False,
            providers=await configured_providers(session, tenant_id=tenant_id),
            thread=picked,
            retained_local=kept.local,
        )
        return follow.provider if follow is not None else kept.provider
    revision = (
        picked.consent
        if picked is not None
        else await agent_backends.current(session, tenant_id, agent_id)
    )
    return revision.backend if revision is not None and revision.backend else DEFAULT_BACKEND


@dataclass(frozen=True)
class AnsweringAgent:
    """The agent whose turn a conversation runs, as `effective_thread_backend` weighs it."""

    agent_id: uuid.UUID
    daimon_record: bool

    @classmethod
    def of(cls, tenant_id: uuid.UUID, ma_agent_id: str) -> AnsweringAgent:
        from daimon.core.agent_record_ports import DAIMON_ID_PREFIXES

        return cls(
            derive_agent_uuid(tenant_id=tenant_id, ma_agent_id=ma_agent_id),
            ma_agent_id.startswith(DAIMON_ID_PREFIXES),
        )


async def answering_agent(
    sessionmaker: async_sessionmaker[AsyncSession],
    *,
    tenant_id: uuid.UUID,
    platform: str,
    channel_id: str,
    thread_id: str | None,
    default: DeploymentDefault,
) -> AnsweringAgent | None:
    """The agent that answers here, read locally as admission picks it: the thread's
    private copy or responder, else a Daimon record the name holds, else the name's own
    backend revision, else its consent to this thread's own model. None when no agent or
    none of these is found."""
    from daimon.core.defaults.owned import owned_scope
    from daimon.core.ma_resolver import named_record
    from daimon.core.scope import ScopeContext
    from daimon.core.stores.scoped_config_read import resolve
    from daimon.core.stores.thread_agent_bindings import get_binding
    from daimon.core.stores.thread_models import named_thread_consent

    async with sessionmaker() as session:
        binding = (
            await get_binding(
                session,
                tenant_id=tenant_id,
                platform=platform,
                parent_channel_id=channel_id,
                thread_id=thread_id,
            )
            if thread_id is not None
            else None
        )
        if binding is not None and binding.kind == "owner" and not binding.deleted:
            return AnsweringAgent.of(tenant_id, binding.responder_ma_agent_id)
        try:
            config = await resolve(
                session,
                context=ScopeContext(
                    tenant_id=tenant_id,
                    channel_id=channel_id,
                    platform=platform,
                    thread_id=thread_id,
                ),
                default=default,
            )
        except DaimonError:
            return None
        if config.responder_ma_agent_id is not None:
            return AnsweringAgent.of(tenant_id, config.responder_ma_agent_id)
        if config.agent_name is None:
            return None
        named = await agent_backends.current_by_name(
            session, tenant_id=tenant_id, agent_name=config.agent_name
        )
        if named is None and thread_id is not None:
            named = await named_thread_consent(
                session,
                tenant_id=tenant_id,
                platform=platform,
                thread_id=thread_id,
                agent_name=config.agent_name,
            )
    record = await named_record(
        sessionmaker, owned_scope(tenant_id, None), "agent", config.agent_name
    )
    if record is None:
        return AnsweringAgent(named.agent_id, daimon_record=False) if named else None
    return AnsweringAgent.of(tenant_id, record.ref.id)


async def kept_thread_backend(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    platform: str,
    channel_id: str,
    thread_id: str,
    caller_id: str | None,
    agent_id: uuid.UUID | None = None,
) -> Provider | None:
    """The provider the thread itself is on, else None. A routine posting there runs on
    it: only a message moves the thread (`thread_follow`)."""
    channel = channel_ref(tenant_id, platform, channel_id)
    latest, ever_shared = await current_backend_and_sharing(session, channel)
    kept = await _kept_backend(
        session,
        channel,
        latest,
        ever_shared,
        thread_id=thread_id,
        caller_id=caller_id,
        agent_id=agent_id,
    )
    return kept.provider if kept is not None else None


class _KeptBackend(NamedTuple):
    """What a thread's binding (or older Managed Agents session) keeps it on."""

    provider: Provider
    model: str | None = None
    #: The channel revision it is bound to; 0 for the default backend.
    local: int = 0
    shared: bool = False


async def _kept_backend(
    session: AsyncSession,
    channel: ChannelRef,
    latest: ConfigRevision | None,
    ever_shared: bool,
    *,
    thread_id: str | None,
    caller_id: str | None,
    agent_id: uuid.UUID | None,
) -> _KeptBackend | None:
    tenant_id, platform, channel_id = (
        uuid.UUID(channel.tenant_id),
        channel.platform,
        channel.channel_id,
    )
    if thread_id is not None:
        principal = (
            await find_platform_principal(
                session, tenant_id=tenant_id, platform=platform, external_id=caller_id
            )
            if caller_id is not None
            else None
        )
        from daimon.core.thread_release import release_pending

        thread = ThreadRef(channel=channel, thread_id=thread_id)
        slots = [Slot(thread=thread)] if ever_shared else []
        released = passed_own = False
        if principal is not None:
            slots.append(Slot(thread=thread, account_id=str(principal.account_id)))
            # A confirmed switch from this thread: its next turn selects afresh.
            released = await release_pending(session, slots[-1])
        for slot in slots:
            binding = await mux_state.get_binding(session, slot)
            if binding is None or (released and slot.account_id is not None):
                continue
            if binding.thread != slot.thread or binding.legacy_account_id != slot.account_id:
                raise ScopeViolation(binding.id, "selected binding differs from authorized thread")
            retained, _, _ = await resolve_turn_backend(
                session, channel, None, enabled=True, retained_revision=binding.config_revision
            )
            if binding.config_revision == 0:
                default = resolve_default(BackendConfig())
                if (binding.provider, binding.profile) != (default.backend, default.profile):
                    raise BackendUnsupported("retained_default_mismatch")
                return _KeptBackend(default.backend, shared=slot.account_id is None)
            if retained is None or (
                retained.channel != channel
                or retained.local != binding.config_revision
                or retained.backend != binding.provider
                or retained.profile != binding.profile
            ):
                raise BackendUnsupported("retained_binding_mismatch")
            # A channel's own pin keeps every thread's revision, as in admission.
            pinned = latest is not None and (
                await mux_state.config_origin(session, channel, latest.local) != "channel_clear"
            )
            owner = (
                await mux_state.config_agent_id(session, channel, binding.config_revision)
                if agent_id is not None and not pinned
                else None
            )
            if owner is None or owner == agent_id:
                return _KeptBackend(
                    retained.backend, retained.model, retained.local, slot.account_id is None
                )
            # Kept for another agent: the shared slot gives way to the caller's own,
            # and the caller's own to a fresh selection.
            passed_own = slot.account_id is not None
        if principal is not None and not released and not passed_own:
            previous = await get_thread_session_at(
                session,
                tenant_id=tenant_id,
                platform=platform,
                thread_id=thread_id,
                account_id=principal.account_id,
                at=datetime.now(UTC),
            )
            if previous is not None:
                if previous.channel_id not in (None, channel_id):
                    raise ScopeViolation(
                        previous.ma_session_id, "session history differs from authorized channel"
                    )
                return _KeptBackend(MANAGED_AGENTS.provider)
    return None


async def current_backend_and_sharing(
    session: AsyncSession, channel: ChannelRef
) -> tuple[ConfigRevision | None, bool]:
    """The newest revision and whether any revision ever shared threads, in one read."""
    return await mux_state.latest_config_revision_and_sharing(session, channel, overrides_only=True)


async def set_channel_backend(
    session: AsyncSession, channel: ChannelRef, config: BackendConfig
) -> ConfigRevision:
    """Record `config` as the channel's configuration (a new revision if it changed).

    Raises `InvalidConfig` for a selection that does not hold together (a
    profile of another backend, a non-default backend without a model), and
    `BackendUnsupported` for a tariff-gated model with no current price. Does
    not otherwise check that the profile meets it: that happens at admission,
    so a configuration can be written before the backend it names is runnable.
    """
    await policy_store.lock_policy_writes_exclusive(session, tenant_id=uuid.UUID(channel.tenant_id))
    resolved = resolve_default(config)
    get_profile(resolved.profile)
    require_current_tariff(ConfigRevision.create(channel, 0, resolved))
    latest = await current_backend(session, channel)
    if (
        latest is not None
        and latest.digest == resolved.content_digest()
        and await mux_state.config_origin(session, channel, latest.local) == "channel"
    ):
        return latest
    revision = ConfigRevision.create(
        channel, await mux_state.next_config_local(session, channel), resolved
    )
    return await mux_state.put_config_revision(session, revision)


async def clear_channel_backend(
    session: AsyncSession,
    channel: ChannelRef,
    *,
    actor: BackendActor | None = None,
    expected: ConfigRevision | None = None,
) -> ConfigRevision:
    """Clear the override while retaining an immutable default revision for thread pins.

    `expected` is the pin a confirmed preview showed: under the policy write lock
    the channel must still hold exactly that pin, else `AgentBackendRefused`.
    `actor` records who cleared which channel in the security audit.
    """
    await policy_store.lock_policy_writes_exclusive(session, tenant_id=uuid.UUID(channel.tenant_id))
    latest = await current_backend(session, channel)
    origin = await mux_state.config_origin(session, channel, latest.local) if latest else None
    if expected is not None and (
        latest is None
        or origin != "channel"
        or latest.local != expected.local
        or latest.digest != expected.digest
    ):
        raise AgentBackendRefused("stale_revision")
    if latest is not None and origin == "channel_clear":
        return latest
    revision = ConfigRevision.create(
        channel, await mux_state.next_config_local(session, channel), resolve_default(None)
    )
    cleared = await mux_state.put_config_revision(session, revision, origin="channel_clear")
    if actor is not None:
        await security_audit.append_event(
            session,
            tenant_id=uuid.UUID(channel.tenant_id),
            account_id=actor.account_id,
            agent_id=None,
            platform=channel.platform,
            platform_user_id=actor.subject.platform_user_id,
            tool_name="channel_backend",
            operation="clear_pin",
            outcome="allowed",
            reason="completed",
            target_channel_id=channel.channel_id,
            scope=(
                f"cleared {latest.backend} pin local {latest.local}"
                if latest is not None
                else "no pin"
            ),
        )
    return cleared


def require_current_tariff(revision: ConfigRevision) -> None:
    """Refuse a tariff-gated model unless the host holds a current price for it."""
    if not tariff_gated(revision) or revision.model is None:
        return
    if (revision.backend, revision.model) in provider_prices(revision.profile):
        return
    log_backend_unsupported("backend_runnable", reason="tariff_unavailable", revision=revision)
    ended = provider_price_expired_on(revision.profile, revision.backend, revision.model)
    if ended is not None:
        raise BackendUnsupported(
            f"{revision.model}'s price window ended on {ended.isoformat()}, so it can't run "
            "until a new price is published. Pick another model."
        )
    raise BackendUnsupported(f"{revision.model} has no current price here. Pick another model.")


def check_backend(
    revision: ConfigRevision,
    *,
    providers: tuple[Provider, ...] | None = None,
) -> BackendAdmission:
    """Admit `revision`, or raise `BackendUnsupported`. `providers`: those configured here."""
    if providers is not None and revision.backend not in providers:
        log_backend_unsupported(
            "workspace_policy", reason="provider_not_configured", revision=revision
        )
        raise BackendUnsupported("That model provider isn't set up here. Pick another.")
    try:
        admission = admit(revision, get_profile(revision.profile))
    except (UnsupportedCapability, InvalidConfig) as err:
        stage = (
            "backend_capabilities"
            if isinstance(err, UnsupportedCapability)
            else "backend_configuration"
        )
        log_backend_unsupported(stage, err, revision=revision)
        raise BackendUnsupported(str(err)) from err
    runnable = revision.profile in RUNNABLE_PROFILES and runnable_selection(revision)
    if not runnable:
        log_backend_unsupported(
            "backend_runnable", reason="profile_not_runnable", revision=revision
        )
        raise BackendUnsupported(f"{revision.profile} is not runnable in this release")
    require_current_tariff(revision)
    return admission


@dataclass(frozen=True)
class ThreadBackend:
    """A conversation's own model choice, between a channel pin and its agent.

    `consent` is this conversation's run of the agent on another provider
    (stored in `thread_model_consents`); None runs it on Claude, the agent's source.
    """

    thread_id: str
    consent: AgentBackendRevision | None


@dataclass(frozen=True)
class BackendActor:
    tenant_id: uuid.UUID
    account_id: uuid.UUID
    subject: Subject


#: Providers that run an agent as a named agent of their own, which takes no
#: per-conversation effort; the agent's effort stays unset there.
NAMED_AGENT_BACKENDS: Final = frozenset({INLINE_REUSE.provider})


@dataclass(frozen=True)
class AgentSettings:
    """What an agent states about how it runs; unset is its backend's default.

    `profile` must belong to the agent's backend, `requires` names the
    capabilities the agent needs (a channel pin may refuse a turn over them but
    never drops one), and `thread_mode="shared"` is the agent's intent to share
    threads, which a channel pin that keeps them per caller overrides. `hosts` is who may
    run its model: unset keeps the agent's rule, and only a rule for any host lifts it.
    """

    profile: str | None = None
    requires: Mapping[Capability, CapabilityRequirement] | None = None
    thread_mode: ThreadMode | None = None
    effort: Effort | None = None
    hosts: HostRule | None = None

    @classmethod
    def of(cls, revision: AgentBackendRevision | None) -> AgentSettings:
        if revision is None:
            return cls()
        return cls(
            revision.profile,
            revision.requires or None,
            revision.thread_mode,
            revision.effort,
            revision.hosts,
        )

    def is_default(self) -> bool:
        return (
            self.profile is None
            and not self.requires
            and self.thread_mode is None
            and self.effort is None
            and self.host_rule is None
        )

    @property
    def host_rule(self) -> HostRule | None:
        return None if self.hosts is None or self.hosts.any_host else self.hosts

    def keeping_hosts(self, current: AgentBackendRevision | None) -> AgentSettings:
        """With the agent's own host rule unless this states one, so no change drops it."""
        held = current.hosts if current is not None else None
        stated = self.host_rule if held is None else self.hosts
        return replace(self, hosts=held if stated is None else stated)

    def facts(self) -> dict[str, object]:
        """The set fields, as stored and hashed."""
        facts: dict[str, object] = {}
        if self.profile is not None:
            facts["profile"] = self.profile
        if self.requires:
            facts["requires"] = {
                cap: need.model_dump(mode="json") for cap, need in sorted(self.requires.items())
            }
        if self.thread_mode is not None:
            facts["thread_mode"] = self.thread_mode
        if self.effort is not None:
            facts["effort"] = self.effort
        if self.host_rule is not None:
            facts["hosts"] = self.host_rule.model_dump(mode="json")
        return facts

    def for_backend(
        self, backend: Provider | None, agent: BackendAgent | None = None
    ) -> AgentSettings:
        """Keep what still applies on `backend`: a profile belongs to one backend only, and
        the default one keeps its effort on the agent's own record, and a named agent takes none.
        With no effort set, an effort the `agent` states carries over where `backend` offers it."""
        from daimon.core.agent_catalog import provider_efforts

        drops_effort = backend in (None, DEFAULT_BACKEND, *NAMED_AGENT_BACKENDS)
        kept = replace(self, effort=None) if drops_effort else self
        if (
            backend is not None
            and kept.effort is None
            and agent is not None
            and (effort := claude_effort(agent)) in provider_efforts(backend)
        ):
            kept = replace(kept, effort=effort)
        if kept.profile is None or kept.profile.startswith(f"{backend or DEFAULT_BACKEND}."):
            return kept
        return replace(kept, profile=None)


def claude_effort(agent: BackendAgent) -> Effort | None:
    """The effort a Claude agent states in its model setting; None when it states none."""
    from mux.profiles.anthropic import MODEL_CONFIG_NAMESPACE

    spec = agent.effective_spec or (agent.source.spec if agent.source is not None else None)
    if spec is None or spec.model.provider != DEFAULT_BACKEND:
        return None
    for extension in spec.extensions or ():
        model = extension.value.get("model")
        if extension.namespace == MODEL_CONFIG_NAMESPACE and isinstance(model, dict):
            # Read raw: the preview refuses an invalid one; a caller keeps only offered ones.
            effort = model.get("effort")
            return cast("Effort | None", effort.get("type") if isinstance(effort, dict) else effort)
    return None


@dataclass(frozen=True)
class BackendSelectionState:
    agent: BackendAgent
    revision: AgentBackendRevision | None
    policy: TenantBackendPolicy
    preview: CompatibilityPreview


@dataclass(frozen=True)
class BackendResolution:
    source: Literal["channel", "agent", "default"]
    selection: ResolvedBackend
    revision: ConfigRevision | None = None
    agent_revision: int | None = None


class AgentBackendRefused(DaimonError):
    def __init__(
        self,
        reason: str,
        *,
        provider: Provider | None = None,
        missing: tuple[str, ...] = (),
        detail: str | None = None,
    ) -> None:
        self.reason = reason
        # The provider a `provider_not_configured` refusal names, for its copy.
        self.provider = provider
        # `source_unsupported`: what the target can't carry (closed obligation labels).
        self.missing = missing
        # `source_unavailable`: which permanent cause, if not a transient read failure.
        # Logged only from REFUSAL_DETAILS.
        self.detail = detail
        super().__init__(reason.replace("_", " "))


#: Why an agent held to hosts can't take a model: it is another provider's, nobody can say
#: who runs it, or none of the allowed hosts does.
HOST_REFUSALS: Final = ("hosts_other_provider", "hosts_unknown", "hosts_not_offered")

#: Closed `AgentBackendRefused.detail` labels a refusal log may carry.
REFUSAL_DETAILS: Final = frozenset({"environment", "identity", "place", "source"})


type BackendRefusalStage = Literal[
    "workspace_policy",
    "backend_capabilities",
    "backend_configuration",
    "backend_runnable",
    "admission_origin",
    "backend_origin",
    "retained_revision_lookup",
    "retained_default_mismatch",
    "retained_binding_mismatch",
    "retained_default_policy",
    "channel_policy",
    "preparation_counterpart",
    "source_agent_lookup",
    "agent_preference",
    "reauthorize_policy",
    "step_model",
]


#: The capability names our own code raises in UnsupportedCapability (never request
#: data), so a refusal log can name them. An explicit list: any other name, even a
#: plain lowercase one (a future path passing a skill or agent name without its
#: "kind:" prefix), stays redacted. A test scans the code for names missing here.
_RAISED_CAPABILITIES: frozenset[str] = frozenset(
    {
        "agent_archive",
        "agent_conditional_update",
        "agent_configuration",
        "agent_delete",
        "agent_filters",
        "agent_hard_delete",
        "agent_lifecycle_or_provider",
        "agent_list_order",
        "agent_metadata_size",
        "agent_options_or_extensions",
        "agent_revision_pin",
        "agent_tool",
        "artifact_input",
        "artifacts",
        "batched_inputs",
        "binary_inline_source",
        "caller_scoped_mcp_vault",
        "cancel",
        "cancel_target",
        "confidential_environment_sources",
        "conflicting_runtime_price",
        "conversation_only_workspace",
        "credential_https_mcp_destination",
        "credential_mcp_requires_https",
        "credentialed_mcp_requires_scoped_tools_resolver",
        "custom_tools_or_tool_permissions",
        "duplicate_mcp_server",
        "effort",
        "environment_archive",
        "environment_conditional_update",
        "environment_configuration",
        "environment_credential_destination_policy",
        "environment_execution_policy",
        "environment_filters",
        "environment_list_order",
        "environment_network",
        "environment_packages",
        "environment_sources",
        "environment_upload",
        "event_history",
        "expected_turn",
        "explicit_send_decision",
        "file_turn_or_order_filter",
        "function_error_content",
        "function_result_action",
        "host_approval_root_identity",
        "host_cancel_root_identity",
        "host_confirmation_call_identity",
        "host_deployment_authorization",
        "host_initial_input_batch",
        "host_input_content",
        "host_input_file",
        "host_input_image",
        "host_mcp_secret_resolver",
        "host_neutral_error_reducer",
        "host_one_root_per_turn",
        "host_origin_confirmation_identity",
        "host_output_content",
        "host_required_action_executor",
        "host_secret_resolver",
        "host_turn_backend",
        "host_turn_codec",
        "host_turn_input",
        "host_turn_input_batch",
        "hosted_builtin_tools",
        "hosted_container_size",
        "initial_steer",
        "input_content",
        "input_mode_precondition",
        "input_part",
        "legacy_event_codec",
        "mcp_allowed_tools",
        "mcp_credential_metadata_size",
        "mcp_credential_reference",
        "mcp_policy_or_transport",
        "mcp_required",
        "mcp_server_names_or_credential_references",
        "mcp_tool_policy",
        "mcp_tool_policy_scope",
        "mcp_tool_policy_widens_allowlist",
        "mcp_transport",
        "memory_list_order",
        "memory_store_list_order",
        "memory_update_by_path",
        "mixed_mcp_authentication",
        "model_controls",
        "model_deployment_mismatch",
        "model_discovery",
        "model_interaction_resources",
        "model_provider",
        "models",
        "native_authentication_action",
        "native_content_input",
        "native_counterpart",
        "native_event_replay",
        "native_input",
        "neutral_concrete_skill_pin",
        "neutral_resource_host_after_g2",
        "neutral_resource_host_profile",
        "neutral_resource_host_provider",
        "neutral_retained_skill_bundle",
        "neutral_retained_skill_ownership",
        "origin_approval_action",
        "pinned_inline_skill",
        "provider_file_size_limit",
        "published_artifact_mount",
        "reserved_mcp_credential",
        "reserved_skill_metadata",
        "self_hosted_environment",
        "self_hosted_skills",
        "selfhosted_environment_required",
        "session_add_non_file_resource",
        "session_archive",
        "session_conditional_update",
        "session_create_initial_message",
        "session_create_options",
        "session_delete",
        "session_export",
        "session_extension",
        "session_filters",
        "session_listing",
        "session_not_accepting_input",
        "session_reads",
        "session_resource",
        "session_restore",
        "session_skill_source",
        "session_metadata_size",
        "session_skills",
        "session_update_plan",
        "single_bound_mcp_server",
        "single_inline_skill",
        "skill_bundle_gcs_deployment",
        "skill_catalogue_or_version",
        "skill_display_title",
        "skill_list_order",
        "skill_metadata_size",
        "skill_size_limit",
        "skill_versions_order",
        "skills_bundle",
        "skills_versions",
        "snapshot_artifact_mount",
        "source_context",
        "source_definition",
        "source_drift",
        "source_representation",
        "steer",
        "steer_target",
        "stream_cursor",
        "tenant_environment_listing",
        "tenant_session_listing",
        "tenant_skill_listing",
        "thread_workspace_persistence",
        "tool_confirmation",
        "turn_input",
        "turn_skills_size_limit",
        "typed_provider_action_surface",
        "unbound_mcp_destination",
        "unbounded_url_skill",
        "unknown_cancel_root",
        "unknown_function_action",
        "unseeded_skill",
        "unseeded_skill_upload",
        "unseeded_usage",
        "usage",
        "vault_archive",
        "vault_conditional_or_native_credential",
        "vault_configuration_version",
        "vault_credential_conditional_update",
        "vault_list_order",
        "workspace_export_import",
        "workspace_source",
    }
)
#: Provider-specific names our code raises: "<provider>_<suffix>" for these suffixes
#: only (kept free of provider literals; the provider comes from the contract).
_RAISED_PROVIDER_SUFFIXES: frozenset[str] = frozenset(
    {
        "changed_admission",
        "durable_accounting",
        "durable_runtime",
        "explicit_runtime",
        "host_controls_and_durable_state",
        "host_deployment_policy",
        "host_flash_primary",
        "host_input",
        "host_model",
        "host_runtime",
        "native_message_display",
        "native_required_action",
        "native_tool_result_display",
        "pinned_deployment",
        "private_transport",
        "resource_catalog_transport",
        "turn_codec",
    }
)


def _raised_capability(item: str) -> bool:
    from mux.contracts.ids import Provider
    from mux.profiles import PROFILES

    if item in _RAISED_CAPABILITIES:
        return True
    provider, _, suffix = item.partition("_")
    if provider in get_args(Provider) and suffix in _RAISED_PROVIDER_SUFFIXES:
        return True
    # A native extension namespace a profile declares.
    return any(
        extension.namespace == item
        for profile in PROFILES.values()
        for extension in profile.extensions
    )


def exception_labels(error: BaseException) -> dict[str, object]:
    """Fixed, code-defined labels for any exception: never its message or args.

    `class` is the exception's module and qualified name (only for a class defined
    in code by that name); `frame` the innermost
    traceback frame in Daimon's or mux's own code (`module:function:line`);
    `sqlstate` a database error's five-character code, when it carries one.
    """
    kind = type(error)
    labels: dict[str, object] = {}
    # A class made at run time (or by a test) could carry any text in its name.
    if _importable_class(kind):
        labels["class"] = f"{kind.__module__}.{kind.__qualname__}"
    frame: str | None = None
    tb = error.__traceback__
    while tb is not None:
        module = tb.tb_frame.f_globals.get("__name__")
        if isinstance(module, str) and module.split(".", 1)[0] in ("daimon", "mux"):
            frame = f"{module}:{tb.tb_frame.f_code.co_name}:{tb.tb_lineno}"
        tb = tb.tb_next
    if frame is not None:
        labels["frame"] = frame
    sqlstate = _sqlstate(error)
    if sqlstate is not None:
        labels["sqlstate"] = sqlstate
    return labels


def _importable_class(kind: type[BaseException]) -> bool:
    """Whether a class is defined in code by that name: its module, read by its
    qualified name, gives this very class. A class made at run time (whose name
    could be any text) or one from a test module is not."""
    import sys

    module = sys.modules.get(kind.__module__)
    if module is None or "tests" in kind.__module__.split(".") or "<" in kind.__qualname__:
        return False
    found: object = module
    for part in kind.__qualname__.split("."):
        found = getattr(found, part, None)
    return found is kind


def _sqlstate(error: BaseException) -> str | None:
    """A database error's SQLSTATE, read off the driver error SQLAlchemy wraps."""
    from sqlalchemy.exc import DBAPIError

    return sqlstate(error) if isinstance(error, DBAPIError) else None


def _upstream_transient(error: BaseException) -> bool:
    """Whether a provider failure is one a retry can clear: a timeout or a lost
    connection, a 5xx or a 429, or a normalized provider error marked retryable.
    A 401/403/404 (a bad key, a missing resource) is not: retrying never fixes it,
    so its turn gives the reference instead of "busy, try again" forever."""
    import httpx
    from mux.errors import ProviderError

    pending: list[object] = [getattr(error, "cause", None), error.__cause__, error.__context__]
    seen: set[int] = set()
    while pending:
        current = pending.pop()
        if current is None or id(current) in seen:
            continue
        seen.add(id(current))
        if isinstance(current, (TimeoutError, ConnectionError, httpx.TransportError)):
            return True
        if isinstance(current, ProviderError) and current.retryable:
            return True
        status = getattr(current, "status_code", None)
        if isinstance(status, int) and (status >= 500 or status == 429):
            return True
        if isinstance(current, BaseException):
            pending.extend((current.__cause__, current.__context__))
    return False


def transient_failure(error: BaseException | None) -> bool:
    """Whether a failure, or any exception in its chain, is one a retry can clear:
    a timeout, a database pool timeout, a lost connection or server restart, a
    lock/serialization conflict, a busy session or policy write, or a provider
    connection lost mid-way. Its turn says "busy, try again", never "not set up".

    The chain is the one a traceback shows: an explicit `__cause__`, else the
    implicit `__context__` unless `raise ... from None` suppressed it.
    """
    from daimon.core.errors import TurnError
    from daimon.core.session_fence_retry import FenceUnavailable
    from daimon.core.stores.access_policy import PolicyBusyError
    from daimon.core.turn.errors import SessionBusyError
    from sqlalchemy.exc import InterfaceError
    from sqlalchemy.exc import TimeoutError as PoolTimeoutError

    seen: set[int] = set()
    while error is not None and id(error) not in seen:
        seen.add(id(error))
        if isinstance(
            error,
            (
                TimeoutError,
                PoolTimeoutError,
                InterfaceError,
                SessionBusyError,
                PolicyBusyError,
                FenceUnavailable,
            ),
        ):
            return True
        if isinstance(error, TurnError) and (
            error.kind == "connection_lost"
            or (error.kind == "upstream" and _upstream_transient(error))
        ):
            return True
        if database_failure_passes(error):
            return True
        error = (
            error.__cause__
            if error.__cause__ is not None
            else None
            if error.__suppress_context__
            else error.__context__
        )
    return False


_PROVIDER_LABEL = re.compile(r"^[A-Za-z0-9_.:-]{1,128}$")


def _provider_facts(error: BaseException) -> dict[str, object]:
    """Why a provider call failed: the fields mux already redacts, or an SDK status
    error's (an int `status_code`) status, type and request id. Never a raw body,
    URL or request text."""
    from mux.errors import ProviderError

    if isinstance(error, ProviderError):
        facts: dict[str, object] = {
            "category": error.category,
            "native_code": error.native_code,
            "native_error_code": error.native_error_code,
            "native_param": error.native_param,
            "native_message": error.native_message,
        }
        return {key: value for key, value in facts.items() if value is not None}
    if not isinstance(getattr(error, "status_code", None), int):
        return {}
    facts = {
        "status": getattr(error, "status_code", None),
        "error_type": getattr(error, "type", None),
        "request_id": getattr(error, "request_id", None),
    }
    return {
        key: value
        for key, value in facts.items()
        if isinstance(value, int) or (isinstance(value, str) and _PROVIDER_LABEL.match(value))
    }


def backend_refusal_causes(error: BaseException | None) -> list[dict[str, object]]:
    """One closed-label sanitizer for turn, provider and background failures: every
    failure point logs its cause chain through it (a `TurnError` via its `cause`)."""
    from daimon.core.turn.errors import AdmissionDenialReason, AdmissionDenied

    safe_types: dict[type[BaseException], str] = {
        AgentBackendRefused: "AgentBackendRefused",
        AdmissionDenied: "AdmissionDenied",
        BackendUnsupported: "BackendUnsupported",
        InvalidConfig: "InvalidConfig",
        UnsupportedCapability: "UnsupportedCapability",
        ScopeViolation: "ScopeViolation",
        RuntimeError: "RuntimeError",
        ValueError: "ValueError",
        LookupError: "LookupError",
    }
    safe_reasons = {
        "actor_not_found",
        "admin_required",
        "sealed_channel",
        "agent_identity_required",
        "agent_not_found",
        "provider_not_configured",
        "feature_disabled",
        "no_previous_revision",
        "owner_or_admin_required",
        "admin_required_for_shared_threads",
        "admin_required_for_hosts",
        "profile_not_selectable",
        "effort_not_offered",
        *HOST_REFUSALS,
        "channel_pin_lacks_capability",
        "revision_busy",
        "source_context_unavailable",
        "source_unavailable",
        "source_unsupported",
        "stale_revision",
        "tenant_mismatch",
        "backend_unsupported",
    }
    safe_reasons.update(get_args(AdmissionDenialReason))
    safe_missing = set(get_args(Capability)) | {
        "source_definition",
        "source_context",
        "source_drift",
        "native_counterpart",
        "instructions",
        "tools",
        "skills",
        "mcp",
        "memory",
        "environment",
        "sandbox",
        "credentials",
        "repository",
        "files",
        *FINER_DROPS,
    }
    causes: list[dict[str, object]] = []
    seen: set[int] = set()
    while error is not None and id(error) not in seen and len(causes) < 8:
        seen.add(id(error))
        cause: dict[str, object] = {"type": safe_types.get(type(error), "unlisted")}
        if type(error) not in safe_types:
            # An unlisted type is still named by code-defined labels, never text.
            cause.update(exception_labels(error))
        elif isinstance(error, (RuntimeError, ValueError, LookupError)):
            # A generic type says little on its own: add where it was raised.
            cause.update({k: v for k, v in exception_labels(error).items() if k != "class"})
        if isinstance(error, (AgentBackendRefused, AdmissionDenied)):
            cause["reason"] = error.reason if error.reason in safe_reasons else "redacted"
        if isinstance(error, AgentBackendRefused) and error.detail in REFUSAL_DETAILS:
            cause["detail"] = error.detail
        if isinstance(error, AdmissionDenied) and error.site is not None:
            cause["site"] = error.site  # Our own module.function:line, never request data.
        if isinstance(error, UnsupportedCapability):
            cause["missing"] = sorted(
                {
                    item if item in safe_missing or _raised_capability(item) else "redacted"
                    for item in error.missing
                }
            )
        cause.update(_provider_facts(error))
        causes.append(cause)
        carried: object = getattr(error, "cause", None)
        error = (
            carried if isinstance(carried, BaseException) else error.__cause__ or error.__context__
        )
    return causes


def log_backend_unsupported(
    stage: BackendRefusalStage,
    error: BaseException | None = None,
    *,
    reason: Literal[
        "provider_not_configured",
        "profile_not_runnable",
        "channel_only_model",
        "tariff_unavailable",
    ]
    | None = None,
    revision: ConfigRevision | None = None,
) -> None:
    """Log closed diagnostic labels, never provider messages or source payloads."""
    causes = backend_refusal_causes(error)
    fields: dict[str, object] = {}
    if reason is not None:
        fields["reason"] = (
            reason
            if reason
            in {
                "provider_not_configured",
                "profile_not_runnable",
                "channel_only_model",
                "tariff_unavailable",
            }
            else "redacted"
        )
    if revision is not None:
        fields.update(
            channel_id=revision.channel.channel_id,
            profile=revision.profile if revision.profile in PROFILES else "redacted",
        )
    log.info(
        "turn.backend_unsupported",
        stage=stage if stage in get_args(BackendRefusalStage.__value__) else "redacted",
        causes=causes,
        **fields,
    )


def _digest(facts: object) -> str:
    return hashlib.sha256(
        json.dumps(facts, sort_keys=True, separators=(",", ":"), default=str).encode()
    ).hexdigest()


def _revision_digest(
    agent: BackendAgent,
    backend: Provider | None,
    model: str | None = None,
    settings: AgentSettings | None = None,
) -> str:
    facts: dict[str, object] = {
        "tenant_id": agent.tenant_id,
        "agent_id": agent.agent_id,
        "backend": backend,
    }
    if model is not None:
        facts["model"] = model
    if settings is not None:
        # Only set fields are hashed, so a revision without them keeps its digest.
        facts.update(settings.facts())
    return _digest(facts)


def spec_compatibility_items(
    spec: AgentSpec | BetaManagedAgentsAgent, *, skill_providers: tuple[Provider, ...] = PROVIDERS
) -> tuple[Iterator[CompatibilityItem], Iterator[CompatibilityItem]]:
    """Map source skills and MCP requirements once for preview and target preparation."""
    if isinstance(spec, AgentSpec):
        skill_names = (pin.id for pin in spec.skills or ())
        servers = ((server.name, bool(server.credential_ref)) for server in spec.mcp_servers or ())
    else:
        skill_names = (pin.skill_id for pin in spec.skills or ())
        # The SDK does not expose vault credential intent; retain its conservative requirement.
        servers = ((server.name, True) for server in spec.mcp_servers or ())
    return (
        (
            CompatibilityItem(name=name, requires=("skills_bundle",), providers=skill_providers)
            for name in skill_names
        ),
        (
            CompatibilityItem(
                name=name,
                requires=("tool_loop", "required_actions", *(("vaults",) if credential else ())),
            )
            for name, credential in servers
        ),
    )


def compatibility_missing(
    item: CompatibilityItem, target_backend: Provider, profile: Profile
) -> bool:
    """One provider/capability predicate for preview and target preparation."""
    return target_backend not in item.providers or any(
        profile.support_for(cap) not in SUPPORTED for cap in item.requires
    )


def loss_names(agent: BackendAgent) -> dict[str, str]:
    """Each measured skill's name by id, from any of the agent's captured representations."""
    return {k: v for item in agent.representations for k, v in item.skill_names.items()}


async def _plan_change(
    session: AsyncSession,
    agent: BackendAgent,
    operation: Literal["set", "clear", "revert", "settings"],
    backend: Provider | None,
    model: str | None,
    settings: AgentSettings | None,
    expected_revision: int,
) -> tuple[
    AgentBackendRevision | None,
    AgentBackendRevision | None,
    AgentSettings,
    Provider | None,
    str | None,
    AgentSettings,
]:
    """A change's current and previous revisions, kept settings and target, read anew."""
    current = await agent_backends.current(session, agent.tenant_id, agent.agent_id)
    kept = AgentSettings.of(current)
    if operation == "settings":
        # A settings change keeps the provider and model and states the rest anew.
        backend = current.backend if current else None
        model = current.model if current else None
        settings = settings or AgentSettings()
    elif operation in ("set", "clear"):
        # Stated settings replace the agent's; otherwise those that still apply stay.
        settings = settings if settings is not None else kept.for_backend(backend, agent)
    else:
        settings = kept
    if (current.local if current else 0) != expected_revision:
        raise AgentBackendRefused("stale_revision")
    previous = None
    if operation == "revert":
        if current is None:
            raise AgentBackendRefused("no_previous_revision")
        previous = (
            await agent_backends.current(
                session, agent.tenant_id, agent.agent_id, local=current.previous_local
            )
            if current.previous_local
            else None
        )
        if current.previous_local is not None and previous is None:
            raise AgentBackendRefused("no_previous_revision")
        backend = previous.backend if previous else None
        model = previous.model if previous else None
        settings = AgentSettings.of(previous)
    return current, previous, kept, backend, model, settings.keeping_hosts(current)


def switch_losses(
    drops: Sequence[str], agent: BackendAgent, names: Mapping[str, str] | None = None
) -> tuple[tuple[str, ...], tuple[str, ...], tuple[str, ...]]:
    """A switch's unsupported skills, connections and capabilities: its declared drops.

    The one reading of what a real turn on the target loses, for every surface that
    lists them; a whole `skills` or `mcp` drop names each of the agent's own. A skill
    shows its name from `names`, else from the agent's captures, else its id.
    """
    from daimon.core.confirmation import loss_word

    names = loss_names(agent) if names is None else names
    skills: set[str] = set()
    mcps: set[str] = set()
    capabilities: set[str] = set()
    for drop in drops:
        if drop == "skills":
            skills.update(names.get(i.name, i.name) for i in agent.skills)
        elif drop.startswith("skill:"):
            skill = drop.removeprefix("skill:")
            skills.add(names.get(skill, skill))
        elif drop == "mcp":
            mcps.update(i.name for i in agent.mcps)
        elif drop.startswith("mcp_server:"):
            mcps.add(drop.removeprefix("mcp_server:"))
        else:
            capabilities.add(loss_word(drop))
    return tuple(sorted(skills)), tuple(sorted(mcps)), tuple(sorted(capabilities))


def _refuse_named_agent_effort(target: Provider, settings: AgentSettings | None) -> None:
    # Refused at save: such an agent would otherwise fail every message it is sent.
    if settings is not None and settings.effort is not None and target in NAMED_AGENT_BACKENDS:
        raise AgentBackendRefused("effort_not_offered", provider=target)


def compatibility_preview(
    agent: BackendAgent,
    target_backend: Provider,
    tenant: TenantBackendPolicy,
    *,
    setting_revision: int = 0,
    cost_line: str = "Cost preview pending",
    model: str | None = None,
    settings: AgentSettings | None = None,
    declared_drops: Sequence[str] | None = None,
) -> CompatibilityPreview:
    """Pure preview from host-resolved agent facts and declared profile metadata.

    `declared_drops`, from a captured source, are what a real turn loses: the
    unsupported lines then read them, not the profile's coarse predicate.
    """
    if agent.tenant_id != tenant.tenant_id:
        raise AgentBackendRefused("tenant_mismatch")
    _refuse_named_agent_effort(target_backend, settings)
    selection = agent_selection(target_backend, model, settings)
    profile = get_profile(selection.profile)
    from daimon.core.turn.runtime_manifest import source_translations

    translated = source_translations(agent, selection.profile)
    required = {
        c
        for c in _required(settings)
        if compatibility_missing(CompatibilityItem(name=c, requires=(c,)), target_backend, profile)
    }
    if declared_drops is not None:
        skills, mcps, capabilities = switch_losses(declared_drops, agent)
        capabilities = tuple(sorted({*capabilities, *(c.replace("_", " ") for c in required)}))
    else:
        skills = tuple(
            sorted(
                i.name for i in agent.skills if compatibility_missing(i, target_backend, profile)
            )
        )
        mcps = tuple(
            sorted(i.name for i in agent.mcps if compatibility_missing(i, target_backend, profile))
        )
        capabilities = tuple(
            sorted(
                {
                    c
                    for c in set(agent.required_capabilities) - set(translated)
                    if compatibility_missing(
                        CompatibilityItem(name=c, requires=(c,)), target_backend, profile
                    )
                }
                | required
            )
        )
    preview = CompatibilityPreview(
        digest="",
        tenant_id=agent.tenant_id,
        agent_id=agent.agent_id,
        target_backend=target_backend,
        setting_revision=setting_revision,
        policy_revision=tenant.revision,
        unsupported_skills=skills,
        unsupported_mcps=mcps,
        unsupported_capabilities=capabilities,
        shared_thread_limits=("Shared threads are unavailable on this selection.",)
        if not shared_threads_available(target_backend)
        else ("Shared threads stay per caller wherever a channel pins per-caller threads.",)
        if selection.thread_mode == "shared"
        else (),
        cost_line=cost_line,
        allowed=target_backend in tenant.providers,
        translated_capabilities=translated,
        skill_names={
            k: v for k, v in loss_names(agent).items() if f"skill:{k}" in (declared_drops or ())
        },
        declared_drops=tuple(declared_drops or ()),
        target_model=picked_model(target_backend, model),
        target_settings=cast(dict[str, JsonValue], settings.facts())
        if settings is not None and not settings.is_default()
        else None,
    )
    digest = _digest(
        {
            **preview.model_dump(mode="json"),
            "configuration_digest": agent.configuration_digest,
            "profile": profile.model_dump(mode="json"),
        }
    )
    return preview.model_copy(update={"digest": digest})


def resolve_agent_backend(
    channel: ConfigRevision | None, agent: AgentBackendRevision | None, *, enabled: bool = True
) -> ResolvedBackend:
    if not enabled:
        return resolve_default(None)
    if channel is not None:
        return ResolvedBackend.model_validate(
            channel.model_dump(include=set(ResolvedBackend.model_fields))
        )
    return revision_selection(agent) or resolve_default(None)


def backend_selection_enabled(settings: TurnSettings) -> bool:
    return settings.channel_backends


CaptureSource = Callable[[BackendAgent], Awaitable[BackendAgent]]


def _refuse_admin_only_settings(
    agent: BackendAgent,
    current: AgentBackendRevision | None,
    kept: AgentSettings,
    wanted: AgentSettings,
) -> None:
    """Refuse the settings an agent's owner may not change without being an admin."""
    if wanted.thread_mode == "shared" and kept.thread_mode != "shared":
        # Sharing applies in every channel the agent answers in unpinned, so
        # it stays an admin's call until a destination can consent to it.
        # TODO: a per-channel setting allowing shared threads, then owners too.
        raise AgentBackendRefused("admin_required_for_shared_threads")
    held = current.hosts if current is not None else None
    if agent.setup_hidden and held is not None and wanted.host_rule != held:
        # The copy holds instructions its owner may not read; the hosts it was given with
        # them are who else may.
        raise AgentBackendRefused("admin_required_for_hosts")


class _NoCapture:
    """The explicit marker of a read-only caller: it reads settings, it never switches."""

    __slots__ = ()

    def __repr__(self) -> str:
        return "NO_CAPTURE"


NO_CAPTURE: Final = _NoCapture()
SET_BACKEND_OPERATION: Final[Literal["set"]] = "set"


class AgentBackendService:
    """Agent preferences build through channel admission, policy and audit owners."""

    def __init__(
        self,
        sessionmaker: async_sessionmaker[AsyncSession],
        *,
        enabled: bool = False,
        cost_line: Callable[[BackendAgent, Provider], str] | None = None,
        capture_source: CaptureSource | None = None,
        read_only: bool = False,
        deployment: Settings | None = None,
    ) -> None:
        self._sessions = sessionmaker
        self._deployment = deployment
        self._capture_source = capture_source
        self._read_only = read_only
        self.enabled = enabled
        self._cost_line: Callable[[BackendAgent, Provider], str] = cost_line or _default_cost

    def _require_enabled(self) -> None:
        if not self.enabled:
            raise AgentBackendRefused("feature_disabled")

    def _check_actor(self, tenant_id: uuid.UUID, actor: BackendActor) -> None:
        self._require_enabled()
        if actor.tenant_id != tenant_id:
            raise AgentBackendRefused("tenant_mismatch")
        if not authorize(OPEN_ACCESS_POLICY, subject=actor.subject, action=Action.SET_AGENT_RULE):
            raise AgentBackendRefused("admin_required")

    async def _actor(
        self, session: AsyncSession, tenant_id: uuid.UUID, actor: BackendActor
    ) -> None:
        self._check_actor(tenant_id, actor)
        policy = await policy_store.load_access_policy(session, tenant_id=tenant_id)
        if not authorize(policy, subject=actor.subject, action=Action.SET_AGENT_RULE):
            raise AgentBackendRefused("admin_required")
        if not await agent_backends.actor_exists(session, tenant_id, actor.account_id):
            raise AgentBackendRefused("actor_not_found")

    def _check_editor(self, tenant_id: uuid.UUID, actor: BackendActor) -> None:
        """The cheap half of `_authorize_edit`, before any transaction opens."""
        self._require_enabled()
        if actor.tenant_id != tenant_id:
            raise AgentBackendRefused("tenant_mismatch")

    async def _authorize_edit(
        self, session: AsyncSession, agent: BackendAgent, actor: BackendActor
    ) -> bool:
        """Owner or current server admin, decided inside the write's transaction.

        The owner row is read locked, so an owner change cannot interleave with
        a write it no longer allows. An agent key or a client is never an owner.
        Tenant-wide settings (the provider allowlist) stay admin-only: they use
        `_actor`, never this. Returns whether the actor is a current admin.
        """
        self._check_editor(agent.tenant_id, actor)
        if not await agent_backends.actor_exists(session, agent.tenant_id, actor.account_id):
            raise AgentBackendRefused("actor_not_found")
        policy = await policy_store.load_access_policy(session, tenant_id=agent.tenant_id)
        # A private channel's own agent changes only from inside the channel, for admins too.
        if actor.subject.is_admin and sealed_outside(
            policy,
            actor.subject.inside,
            agent_names=(agent.name,),
            operator=actor.subject.operator,
        ):
            raise AgentBackendRefused("sealed_channel")
        if authorize(policy, subject=actor.subject, action=Action.SET_AGENT_RULE):
            return True
        if not await may_edit_as_owner(session, agent.tenant_id, agent.agent_id, actor):
            raise AgentBackendRefused("owner_or_admin_required")
        return False

    async def edit_refusal(self, agent: BackendAgent, actor: BackendActor) -> str | None:
        """Why `actor` may not change this agent now (a refusal code), or None: a read."""
        try:
            async with self._sessions() as session:
                await self._authorize_edit(session, agent, actor)
        except AgentBackendRefused as refused:
            return refused.reason
        return None

    async def may_edit(self, agent: BackendAgent, actor: BackendActor) -> bool:
        """Whether `actor` may change this agent now: a read for previews and cards."""
        return await self.edit_refusal(agent, actor) is None

    async def _policy(self, session: AsyncSession, tenant_id: uuid.UUID) -> TenantBackendPolicy:
        return await policy_store.load_backend_policy(session, tenant_id=tenant_id)

    async def tenant_policy(self, tenant_id: uuid.UUID) -> TenantBackendPolicy:
        async with self._sessions() as session:
            return await self._policy(session, tenant_id)

    async def selection_model(
        self, tenant_id: uuid.UUID, backend: Provider | None, model: str | None
    ) -> str | None:
        """`model` as a selection on `backend` stores it (see `_offered`)."""
        async with self._sessions() as session:
            return await _offered(session, tenant_id, backend, model, self._deployment)

    async def model_offer(self, tenant_id: uuid.UUID) -> ModelOffer:
        """What this tenant may pick now: every listing and pick reads it."""
        from daimon.core.selfhosted_models import load_model_offer

        async with self._sessions() as session:
            return await load_model_offer(
                session, tenant_id, settings=self._deployment, now=datetime.now(UTC)
            )

    async def selfhosted_catalog(self, tenant_id: uuid.UUID) -> tuple[SelfHostedModelRow, ...]:
        """Every model the tenant's harness lists, whatever the allowlist: an admin's choices."""
        from daimon.core.selfhosted_models import load_catalog

        async with self._sessions() as session:
            return await load_catalog(
                session, tenant_id, settings=self._deployment, now=datetime.now(UTC)
            )

    async def efforts(
        self, tenant_id: uuid.UUID, backend: Provider, model: str | None
    ) -> tuple[Effort, ...]:
        """The efforts `model` takes on `backend` for this tenant; a catalog entry decides."""
        from daimon.core.selfhosted_models import pickable_efforts

        return pickable_efforts(await self.model_offer(tenant_id), backend, model)

    async def hosts(
        self, tenant_id: uuid.UUID, backend: Provider, model: str | None
    ) -> tuple[ModelHost, ...] | None:
        """Who runs `model` on `backend` for this tenant; None when that can't be chosen."""
        from daimon.core.selfhosted_models import model_hosts_of

        return model_hosts_of(await self.model_offer(tenant_id), backend, model)

    async def current(self, agent: BackendAgent) -> AgentBackendRevision | None:
        if not self.enabled:
            return None
        async with self._sessions() as session:
            return await agent_backends.current(session, agent.tenant_id, agent.agent_id)

    async def revision(self, agent: BackendAgent, local: int) -> AgentBackendRevision | None:
        self._require_enabled()
        async with self._sessions() as session:
            return await agent_backends.current(
                session, agent.tenant_id, agent.agent_id, local=local
            )

    async def _preview(
        self,
        session: AsyncSession,
        agent: BackendAgent,
        target: Provider | None,
        model: str | None = None,
        settings: AgentSettings | None = None,
        captured: BackendAgent | None = None,
        *,
        may_capture: bool = True,
    ) -> CompatibilityPreview:
        """`may_capture` False: the caller holds the policy lock and captured beforehand."""
        capture = self._capture_source if target is not None else None
        if capture is not None and captured is None and not may_capture:
            # The revision changed since the capture's plan; the caller retries.
            raise AgentBackendRefused("stale_revision")
        current = await agent_backends.current(session, agent.tenant_id, agent.agent_id)
        original = agent
        if capture is not None:
            agent = captured if captured is not None else await capture(agent)
            if (agent.tenant_id, agent.agent_id) != (original.tenant_id, original.agent_id):
                raise AgentBackendRefused("tenant_mismatch")
        if settings is None:
            # A provider change keeps the agent's settings that still apply.
            settings = AgentSettings.of(current).for_backend(target, agent)
        settings = settings.keeping_hosts(current)
        target = target or DEFAULT_BACKEND
        await _check_hosts(
            session, agent.tenant_id, target, model, settings.host_rule, self._deployment
        )
        settings = await _checked_effort(
            session,
            agent.tenant_id,
            target,
            model,
            settings,
            carried=current.effort if current else None,
            deployment=self._deployment,
        )
        proposed = None
        if capture is not None:
            _refuse_named_agent_effort(target, settings)
            from daimon.core.turn.runtime_manifest import preview_source_drops

            selection = agent_selection(target, model, settings)
            try:
                proposed = preview_source_drops(
                    agent,
                    ModelRef(provider=selection.backend, id=selection.model or agent.model or ""),
                    effort=selection.effort,
                )
            except UnsupportedCapability as error:
                raise AgentBackendRefused(
                    "source_unsupported", provider=target, missing=tuple(error.missing)
                ) from error
        cost = await _selfhosted_cost(
            session, agent, target, model, settings.host_rule, self._deployment
        )
        if cost is None:
            cost = (
                self._cost_line(agent, target)
                if model is None
                else _default_cost(agent, target, model=model)
            )
        return compatibility_preview(
            agent,
            target,
            await self._policy(session, agent.tenant_id),
            setting_revision=current.local if current else 0,
            cost_line=cost,
            model=model,
            settings=settings,
            declared_drops=None if proposed is None else proposed.declared_drops,
        )

    async def preview(
        self,
        agent: BackendAgent,
        target_backend: Provider | None = None,
        model: str | None = None,
        settings: AgentSettings | None = None,
    ) -> CompatibilityPreview:
        """Preview a change. `settings` None keeps the agent's current ones that still apply."""
        self._require_enabled()
        model = picked_model(target_backend, model)
        async with self._sessions() as session:
            model = await _offered(
                session, agent.tenant_id, target_backend, model, self._deployment
            )
            return await self._preview(session, agent, target_backend, model, settings)

    async def preview_settings(
        self, agent: BackendAgent, settings: AgentSettings
    ) -> CompatibilityPreview:
        """Preview new settings on the agent's current provider and model."""
        self._require_enabled()
        async with self._sessions() as session:
            current = await agent_backends.current(session, agent.tenant_id, agent.agent_id)
            return await self._preview(
                session,
                agent,
                current.backend if current else None,
                current.model if current else None,
                settings,
            )

    async def thread_revision(
        self, agent: BackendAgent, target_backend: Provider | None, model: str | None
    ) -> tuple[AgentBackendRevision, CompatibilityPreview]:
        """One conversation's run of this agent on `target_backend`, and what it turns off.

        Not stored here: the caller decides who may pick and stores it with the
        conversation. Checked as an agent change is: the provider must be enabled.
        """
        self._require_enabled()
        if self._read_only:
            raise AgentBackendRefused("source_unavailable")
        target = None if target_backend == DEFAULT_BACKEND else target_backend
        picked = picked_model(target, model)
        capture = self._capture_source if target is not None else None
        captured = None if capture is None else await capture(agent)
        async with self._sessions() as session:
            current = await agent_backends.current(session, agent.tenant_id, agent.agent_id)
            settings = AgentSettings.of(current).for_backend(target, captured or agent)
            picked = await _offered(session, agent.tenant_id, target, picked, self._deployment)
            settings = await _checked_effort(
                session,
                agent.tenant_id,
                target,
                picked,
                settings,
                carried=settings.effort,
                deployment=self._deployment,
            )
            preview = await self._preview(session, agent, target, picked, settings, captured)
        if not preview.allowed:
            raise AgentBackendRefused("provider_not_configured", provider=target_backend)
        revision = AgentBackendRevision.model_validate(
            {
                "tenant_id": agent.tenant_id,
                "agent_id": agent.agent_id,
                "local": current.local if current else 1,
                "backend": target,
                "model": picked,
                "profile": settings.profile,
                "requires": settings.facts().get("requires"),
                "thread_mode": settings.thread_mode,
                "effort": settings.effort,
                "agent_name": agent.name,
                "preview_digest": preview.digest,
                "digest": _revision_digest(agent, target, picked, settings),
                "previous_local": None,
                "created_at": datetime.now(UTC),
            }
        )
        return revision, preview

    async def read_selection(
        self,
        client: AsyncAnthropic,
        *,
        tenant_id: uuid.UUID,
        agent_name: str,
        target_backend: Provider | None = None,
        resource_host: NeutralResourceHost | None = None,
    ) -> BackendSelectionState | None:
        """Read an optional panel selection, preserving strict mutation refusals."""
        if not self.enabled:
            return None
        try:
            agent = await load_backend_agent(
                client,
                self._sessions,
                tenant_id=tenant_id,
                agent_name=agent_name,
                resource_host=resource_host,
            )
            return BackendSelectionState(
                agent=agent,
                revision=await self.current(agent),
                policy=await self.tenant_policy(tenant_id),
                preview=await self.preview(agent, target_backend),
            )
        except AgentBackendRefused:
            return None

    async def plan_revision(
        self,
        session: AsyncSession,
        agent: BackendAgent,
        backend: Provider | None,
        expected_revision: int,
        operation: Literal["set", "clear", "revert", "settings"],
        *,
        model: str | None = None,
        settings: AgentSettings | None = None,
        captured: BackendAgent | None = None,
        preview_out: list[CompatibilityPreview] | None = None,
    ) -> AgentBackendRevision:
        """Build the exact revision the writer would save, without actor policy or a write."""
        if operation == "set" and backend is not None:
            model = picked_model(backend, model)
        current, _, _, backend, model, settings = await _plan_change(
            session, captured or agent, operation, backend, model, settings, expected_revision
        )
        model = await _offered(session, agent.tenant_id, backend, model, self._deployment)
        settings = await _checked_effort(
            session,
            agent.tenant_id,
            backend,
            model,
            settings,
            carried=current.effort if current else None,
            deployment=self._deployment,
        )
        preview = await self._preview(
            session, agent, backend, model, settings, captured, may_capture=False
        )
        if not preview.allowed:
            raise AgentBackendRefused("provider_not_configured")
        if preview_out is not None:
            preview_out.append(preview)
        if (
            operation == "set"
            and current is not None
            and (current.backend, current.model) == (backend, model)
            and AgentSettings.of(current) == settings
        ):
            return current
        check_backend(
            ConfigRevision.create(
                ChannelRef(tenant_id=str(agent.tenant_id), platform="cli", channel_id=agent.name),
                1,
                agent_selection(preview.target_backend, model, settings),
            )
        )
        created_at = await session.scalar(select(func.now()))
        assert isinstance(created_at, datetime)
        return AgentBackendRevision.model_validate(
            {
                "tenant_id": agent.tenant_id,
                "agent_id": agent.agent_id,
                "agent_name": agent.name,
                "local": (current.local if current else 0) + 1,
                "backend": backend,
                "previous_local": current.local if current else None,
                "digest": _revision_digest(agent, backend, model, settings),
                "preview_digest": preview.digest,
                "model": model,
                "profile": settings.profile,
                "requires": settings.facts().get("requires"),
                "thread_mode": settings.thread_mode,
                "effort": settings.effort,
                "hosts": settings.host_rule,
                "created_at": created_at,
            }
        )

    async def _change(
        self,
        agent: BackendAgent,
        backend: Provider | None,
        expected_revision: int,
        actor: BackendActor,
        operation: Literal[
            "set",
            "clear",
            "revert",
            "settings",
        ],
        *,
        model: str | None = None,
        settings: AgentSettings | None = None,
    ) -> AgentBackendRevision:
        self._check_editor(agent.tenant_id, actor)
        if self._read_only:
            # A service built without a source capture can't tell what a change turns off.
            raise AgentBackendRefused("source_unavailable")
        # Capture (slow: it may read every skill) before the lock; the lock only compares.
        # Refuse a disallowed actor first, so only an allowed edit pays for a capture.
        async with self._sessions() as session:
            admin = await self._authorize_edit(session, agent, actor)
            plan = await _plan_change(
                session, agent, operation, backend, model, settings, expected_revision
            )
        current, _, kept, _, _, wanted = plan
        if not admin:
            _refuse_admin_only_settings(agent, current, kept, wanted)
        captured = None
        if plan[3] is not None and self._capture_source is not None:
            captured = await self._capture_source(agent)
        async with policy_store.policy_write_transaction(
            self._sessions, tenant_id=agent.tenant_id
        ) as session:
            admin = await self._authorize_edit(session, agent, actor)
            stated_settings = settings
            # The captured source states the effort that carries over.
            plan = await _plan_change(
                session, captured or agent, operation, backend, model, settings, expected_revision
            )
            current, _, kept, _, _, settings = plan
            if not admin:
                _refuse_admin_only_settings(agent, current, kept, settings)
            previews: list[CompatibilityPreview] = []
            planned = await self.plan_revision(
                session,
                agent,
                backend,
                expected_revision,
                operation,
                model=model,
                settings=stated_settings,
                captured=captured,
                preview_out=previews,
            )
            if planned is current or planned == current:
                assert current is not None
                return current
            try:
                revision = await agent_backends.save_revision(session, planned)
            except IntegrityError:
                raise AgentBackendRefused("stale_revision") from None
            await security_audit.append_event(
                session,
                tenant_id=agent.tenant_id,
                account_id=actor.account_id,
                agent_id=agent.agent_id,
                platform=None,
                platform_user_id=None,
                tool_name="agent_backend",
                operation=operation,
                outcome="allowed",
                reason="completed"
                + (
                    "; declared_drops=" + ",".join(previews[0].declared_drops)
                    if previews[0].declared_drops
                    else ""
                ),
                scope=f"agent_backend:{agent.agent_id}:{revision.local}",
            )
            return revision

    async def set_backend(
        self,
        agent: BackendAgent,
        target_backend: Provider,
        expected_revision: int,
        actor: BackendActor,
        *,
        model: str | None = None,
        settings: AgentSettings | None = None,
    ) -> AgentBackendRevision:
        """Switch the provider. `settings` None keeps the agent's settings that still apply."""
        model = picked_model(target_backend, model)
        return await self._change(
            agent,
            target_backend,
            expected_revision,
            actor,
            SET_BACKEND_OPERATION,
            model=model,
            settings=settings,
        )

    async def clear_backend(
        self, agent: BackendAgent, expected_revision: int, actor: BackendActor
    ) -> AgentBackendRevision:
        return await self._change(agent, None, expected_revision, actor, "clear")

    async def set_settings(
        self,
        agent: BackendAgent,
        settings: AgentSettings,
        expected_revision: int,
        actor: BackendActor,
    ) -> AgentBackendRevision:
        """State the agent's profile, requirements, thread mode and effort.

        Provider and model stay.
        """
        return await self._change(
            agent, None, expected_revision, actor, "settings", settings=settings
        )

    async def revert(
        self, agent: BackendAgent, actor: BackendActor, *, expected_revision: int
    ) -> AgentBackendRevision:
        return await self._change(agent, None, expected_revision, actor, "revert")

    async def audit(
        self,
        tenant_id: uuid.UUID,
        *,
        agent_id: uuid.UUID | None = None,
        limit: int = 100,
        offset: int = 0,
    ) -> tuple[security_audit.SecurityAuditRow, ...]:
        self._require_enabled()
        async with self._sessions() as session:
            rows = await security_audit.list_events(
                session,
                tenant_id=tenant_id,
                agent_id=agent_id,
                tool_name="agent_backend",
                limit=limit,
                offset=offset,
            )
        return tuple(rows)

    async def set_selfhosted_models(
        self,
        tenant_id: uuid.UUID,
        patterns: tuple[str, ...] | None,
        expected_revision: str,
        actor: BackendActor,
        *,
        dry_run: bool = False,
    ) -> TenantBackendPolicy:
        """Save the admin's self-hosted model list; None offers every model, and an empty
        list is refused."""
        from daimon.core.selfhosted_models import allowlist_patterns

        self._check_actor(tenant_id, actor)
        listed = allowlist_patterns(patterns)
        async with policy_store.policy_write_transaction(
            self._sessions, tenant_id=tenant_id
        ) as session:
            await self._actor(session, tenant_id, actor)
            current = await self._policy(session, tenant_id)
            if current.revision != expected_revision:
                raise AgentBackendRefused("stale_revision")
            if dry_run:
                return current.model_copy(update={"selfhosted_models": listed})
            await policy_store.set_selfhosted_models(session, tenant_id=tenant_id, patterns=listed)
            await security_audit.append_event(
                session,
                tenant_id=tenant_id,
                account_id=actor.account_id,
                agent_id=None,
                platform=None,
                platform_user_id=None,
                tool_name="agent_backend",
                operation="allowlist",
                outcome="allowed",
                reason="selfhosted_models",
            )
            return await self._policy(session, tenant_id)

    async def resolve(
        self, channel: ChannelRef, agent: BackendAgent, *, retained_revision: int | None = None
    ) -> BackendResolution:
        if not self.enabled:
            return BackendResolution("default", resolve_default(None))
        from daimon.core.session_fence_retry import retry_fences

        # resolve_turn_backend's shared policy fence is one try-lock: a concurrent
        # policy writer is waited out (each miss rolls back and re-reads), never a failure.
        async def attempt() -> tuple[
            ConfigRevision | None, bool, Literal["channel", "agent", "default"]
        ]:
            async with self._sessions.begin() as session:
                return await resolve_turn_backend(
                    session,
                    channel,
                    agent,
                    enabled=self.enabled,
                    retained_revision=retained_revision,
                )

        revision, _shared, source = await retry_fences(
            attempt, busy_error=policy_store.PolicyBusyError
        )
        return BackendResolution(source, resolve_agent_backend(revision, None), revision)


def make_backend_service(
    sessionmaker: async_sessionmaker[AsyncSession],
    settings: TurnSettings,
    *,
    capture_source: CaptureSource | _NoCapture,
    cost_line: Callable[[BackendAgent, Provider], str] | None = None,
    prices: Mapping[str, ProviderPrice] | None = None,
    deployment: Settings | None = None,
) -> AgentBackendService:
    """A backend service. `capture_source` is required: every surface that can switch an
    agent reads its source to preview what a switch turns off; `NO_CAPTURE` marks a
    read-only one. `deployment` is the server's settings: with them a pick of a self-hosted
    model is refused while the `selfhosted_harness` feature is off."""

    def configured_cost(agent: BackendAgent, target: Provider) -> str:
        return _default_cost(agent, target, prices=prices)

    return AgentBackendService(
        sessionmaker,
        enabled=backend_selection_enabled(settings),
        cost_line=cost_line or configured_cost,
        capture_source=None if isinstance(capture_source, _NoCapture) else capture_source,
        read_only=isinstance(capture_source, _NoCapture),
        deployment=deployment,
    )


class _RevisionOriginValidator(Protocol):
    def __call__(
        self,
        selection: ResolvedBackend,
        origin: Literal["channel", "agent"],
        revision: ConfigRevision | None,
        /,
        *,
        agent_revision: AgentBackendRevision,
    ) -> Awaitable[None] | None: ...


type TurnBackendValidator = Callable[
    [ResolvedBackend, Literal["channel", "agent"], ConfigRevision | None],
    Awaitable[None] | None,
]


def _turn_backend_identity(
    channel: ChannelRef, agent: BackendAgent | None
) -> tuple[uuid.UUID, BackendAgent]:
    """Require a concrete agent in the channel's tenant before any selection read."""
    if not isinstance(agent, BackendAgent):
        raise AgentBackendRefused("agent_identity_required")
    tenant_id = uuid.UUID(channel.tenant_id)
    if agent.tenant_id != tenant_id:
        raise AgentBackendRefused("tenant_mismatch")
    return tenant_id, agent


@dataclass(frozen=True)
class TurnBackendDecision:
    """The read-only choice before an effective revision is recorded."""

    revision: ConfigRevision | None
    selection: ResolvedBackend | None
    ever_shared: bool
    source: Literal["channel", "agent", "default"]
    stored_origin: Literal["agent", "thread"] = "agent"
    thread_id: str | None = None
    linked: AgentBackendRevision | None = None
    validate_origin: TurnBackendValidator | None = None


async def decide_turn_backend(
    session: AsyncSession,
    channel: ChannelRef,
    agent: BackendAgent | None,
    *,
    validate_origin: TurnBackendValidator | None = None,
    thread: ThreadBackend | None = None,
) -> TurnBackendDecision:
    """Read the channel, conversation and agent choices without locking or writing."""
    tenant_id, agent = _turn_backend_identity(channel, agent)
    override, ever_shared = await current_backend_and_sharing(session, channel)
    setting: AgentBackendRevision | None = None
    setting = await agent_backends.current(session, tenant_id, agent.agent_id)
    if (
        override is not None
        and await mux_state.config_origin(session, channel, override.local) != "channel_clear"
    ):
        require_pin_meets_agent(override, setting)
        return TurnBackendDecision(override, None, ever_shared, "channel")
    stored_origin, thread_id = "agent", None
    if thread is not None:
        if thread.consent is None:
            return TurnBackendDecision(None, None, ever_shared, "default")
        if (thread.consent.tenant_id, thread.consent.agent_id) != (tenant_id, agent.agent_id):
            raise AgentBackendRefused("tenant_mismatch")
        setting, stored_origin, thread_id = thread.consent, "thread", thread.thread_id
    agent_choice = revision_selection(setting)
    if agent_choice is None:
        return TurnBackendDecision(None, None, ever_shared, "default")
    selection = agent_choice
    # A switch runs a target built from the agent's source each turn, so the turn's
    # check needs the revision; settings on Claude and a record born on its provider don't.
    linked = (
        setting
        if setting is not None and setting.backend is not None and not setting.born
        else None
    )
    if linked is not None:
        if validate_origin is None:
            raise AgentBackendRefused("source_unavailable")
        validate_origin = partial(
            cast(_RevisionOriginValidator, validate_origin), agent_revision=linked
        )
    if selection.backend not in await policy_store.configured_providers(
        session, tenant_id=tenant_id
    ):
        raise AgentBackendRefused("provider_not_configured", provider=selection.backend)
    if validate_origin is not None:
        checking = validate_origin(selection, "agent", None)
        if inspect.isawaitable(checking):
            await checking
    check_backend(
        ConfigRevision.create(channel, 1, selection),
    )
    return TurnBackendDecision(
        None,
        selection,
        ever_shared,
        "agent",
        stored_origin,
        thread_id,
        linked,
        validate_origin,
    )


async def _record_turn_backend(
    session: AsyncSession,
    channel: ChannelRef,
    decision: TurnBackendDecision,
    *,
    retained_revision: int | None = None,
) -> tuple[ConfigRevision | None, bool, Literal["channel", "agent", "default"]]:
    """Find or write the immutable revision for a previously decided selection."""
    if decision.selection is None:
        return decision.revision, decision.ever_shared, decision.source
    selection = decision.selection
    ever_shared = decision.ever_shared
    stored_origin = decision.stored_origin
    thread_id = decision.thread_id
    linked = decision.linked
    validate_origin = decision.validate_origin
    if retained_revision is not None:
        retained = await mux_state.get_config_revision(session, channel, retained_revision)
        if (
            retained is None
            or await mux_state.config_origin(session, channel, retained_revision) != stored_origin
            or retained.content_digest() != selection.content_digest()
        ):
            raise AgentBackendRefused("stale_revision")
        if validate_origin is not None:
            checking = validate_origin(selection, "agent", retained)
            if inspect.isawaitable(checking):
                await checking
        return retained, ever_shared, "agent"
    for _ in range(3):
        effective = await mux_state.effective_revision(
            session,
            channel,
            selection.content_digest(),
            stored_origin,
            agent_revision=linked,
            thread_id=thread_id,
        )
        if effective is not None:
            if validate_origin is not None:
                checking = validate_origin(selection, "agent", effective)
                if inspect.isawaitable(checking):
                    await checking
            return effective, ever_shared, "agent"
        effective = ConfigRevision.create(
            channel, await mux_state.next_config_local(session, channel), selection
        )
        if validate_origin is not None:
            checking = validate_origin(selection, "agent", effective)
            if inspect.isawaitable(checking):
                await checking
        try:
            await mux_state.put_config_revision(
                session,
                effective,
                origin=stored_origin,
                agent_revision=linked,
                thread_id=thread_id,
            )
        except ConfigRevisionConflict:
            continue
        return effective, ever_shared, "agent"
    raise AgentBackendRefused("revision_busy")


async def resolve_turn_backend(
    session: AsyncSession,
    channel: ChannelRef,
    agent: BackendAgent | None,
    *,
    enabled: bool,
    retained_revision: int | None = None,
    validate_origin: TurnBackendValidator | None = None,
    thread: ThreadBackend | None = None,
) -> tuple[ConfigRevision | None, bool, Literal["channel", "agent", "default"]]:
    """Resolve and retain through the existing immutable channel revision namespace.

    Channel pin > `thread` (a conversation's model choice) > agent. A thread's
    revision is stored with origin `thread` and runs as the agent's own ("agent").
    """
    if not enabled or retained_revision == 0:
        return None, False, "default"
    if retained_revision is not None:
        retained = await mux_state.get_config_revision(session, channel, retained_revision)
        origin = await mux_state.config_origin(session, channel, retained_revision)
        if retained is None or origin not in ("channel", "channel_clear", "agent", "thread"):
            raise AgentBackendRefused("stale_revision")
        source: Literal["channel", "agent"] = (
            "agent" if origin in ("agent", "thread") else "channel"
        )
        return retained, retained.thread_mode == "shared", source
    tenant_id, agent = _turn_backend_identity(channel, agent)
    await policy_store.lock_policy_writes_shared(session, tenant_id=tenant_id)
    decision = await decide_turn_backend(
        session,
        channel,
        agent,
        validate_origin=validate_origin,
        thread=thread,
    )
    return await _record_turn_backend(
        session, channel, decision, retained_revision=retained_revision
    )


async def answers_for_everyone(
    sessionmaker: async_sessionmaker[AsyncSession],
    agent: BackendAgent,
    *,
    default_agent_name: str | None,
) -> bool:
    """Whether switching `agent` changes it for everyone on the server.

    The built-in agent (defaults-managed, or the deployment's default) and the
    server's own default agent answer every channel that picks no other.
    """
    from daimon.core.agent_identity import is_builtin_agent
    from daimon.core.scope import TenantScopeRef
    from daimon.core.stores.scoped_config_read import get_scope

    metadata = agent.source.spec.metadata if agent.source is not None else None
    if is_builtin_agent(name=agent.name, metadata=metadata, default_agent_name=default_agent_name):
        return True
    async with sessionmaker() as session:
        tenant = await get_scope(session, scope=TenantScopeRef(tenant_id=agent.tenant_id))
    return tenant is not None and tenant.agent_name == agent.name


async def _find_legacy_builtin(
    host: NeutralResourceHost, tenant_id: uuid.UUID, agent_name: str
) -> HostAgentView | None:
    """The seeded agent under its old name when nothing holds the built-in name.

    Unlike the turn path, an explicit name that matches a workspace's own
    agent stays on that agent: an admin editing their `default` means it.
    """
    views: dict[str, HostAgentView] = {}
    for name in builtin_lookup_names(agent_name)[1:]:
        view = await host.find(name)
        if (
            view is not None
            and (view.revision.agent.spec.metadata or {}).get(MA_METADATA_KEY_MANAGED) == "true"
        ):
            views[name] = view
    target = resolve_builtin_agent_name(
        agent_name, views, tenant_id=tenant_id, surface="load_backend_agent"
    )
    return views.get(target)


async def load_backend_agent(
    anthropic: AsyncAnthropic,
    sessionmaker: async_sessionmaker[AsyncSession],
    *,
    tenant_id: uuid.UUID,
    agent_name: str,
    resource_host: NeutralResourceHost | None = None,
    actual_agent: BetaManagedAgentsAgent | None = None,
) -> BackendAgent:
    """Read actual tenant-scoped resources at the same edge used by skill edits."""
    if resource_host is not None:
        if resource_host.scope.tenant_id != str(tenant_id):
            raise AgentBackendRefused("tenant_mismatch")
        view = await resource_host.find(agent_name)
        if view is None:
            view = await _find_legacy_builtin(resource_host, tenant_id, agent_name)
        if view is None:
            raise AgentBackendRefused("agent_not_found")
        row = await resource_host.read(view.revision.catalog_id)
        actual = row.agent
        skills, mcps = (tuple(items) for items in spec_compatibility_items(actual.spec))
        facts = actual.spec.model_dump(mode="json")
        return BackendAgent(
            tenant_id=tenant_id,
            agent_id=derive_agent_uuid(
                tenant_id=tenant_id,
                ma_agent_id="catalog:"
                + json.dumps(
                    [
                        resource_host.scope.account_id,
                        resource_host.backend.capabilities().provider,
                        resource_host.workspace,
                        row.catalog_id,
                    ],
                    separators=(",", ":"),
                ),
            ),
            name=agent_name,
            model=actual.spec.model.id,
            configuration_digest=_digest(
                {
                    "ref": actual.ref.model_dump(mode="json"),
                    "revision": actual.revision.model_dump(mode="json"),
                    "spec": facts,
                }
            ),
            skills=skills,
            mcps=mcps,
            required_capabilities=_native_agent_requirements(actual.spec),
            setup_hidden=(actual.spec.metadata or {}).get(MA_METADATA_KEY_SETUP_HIDDEN) == "true",
            source=actual,
        )
    actual = actual_agent
    if actual is not None:
        metadata = actual.metadata or {}
        if metadata.get(MA_METADATA_KEY_TENANT) != str(tenant_id):
            raise AgentBackendRefused("tenant_mismatch")
        if metadata.get(MA_METADATA_KEY_NAME) != agent_name or actual.archived_at is not None:
            raise AgentBackendRefused("agent_not_found")
    else:
        # Miss only (see `_find_legacy_builtin`): the seeded agent not yet renamed.
        actual = await find_agent_or_builtin(
            anthropic,
            tenant_id=tenant_id,
            name=agent_name,
            records=sessionmaker,
            surface="load_backend_agent",
        )
    if actual is None:
        raise AgentBackendRefused("agent_not_found")
    # Native SDK projection is hashed only; neither credentials nor URLs leave this edge.
    facts = actual.model_dump(mode="json")
    skills, mcps = (tuple(items) for items in spec_compatibility_items(actual))
    return BackendAgent(
        tenant_id=tenant_id,
        agent_id=derive_agent_uuid(tenant_id=tenant_id, ma_agent_id=actual.id),
        name=agent_name,
        model=actual.model.id if not isinstance(actual.model, str) else actual.model,
        configuration_digest=_digest(facts),
        skills=skills,
        mcps=mcps,
        required_capabilities=("multiagent",) if actual.multiagent is not None else (),
        setup_hidden=(actual.metadata or {}).get(MA_METADATA_KEY_SETUP_HIDDEN) == "true",
        source=source_agent_record(actual, resource_scope(tenant_id=str(tenant_id))),
    )


def agent_selection(
    backend: Provider, model: str | None = None, settings: AgentSettings | None = None
) -> ResolvedBackend:
    """An agent's provider selection: a picked model or the provider default, and its settings.

    An open backend has no default: it needs a well-formed `model`, which the caller
    checked against the tenant's offer (`daimon.core.selfhosted_models.offered_model`).
    """
    if open_models(backend):
        if model is None or not valid_model_id(model):
            raise AgentBackendRefused("model_not_selectable")
        selection = backend_selection(backend, model)
    else:
        selection = backend_selection(backend)
    if model is not None and model != selection.model:
        if backend == DEFAULT_BACKEND or model not in selectable_models(backend):
            raise AgentBackendRefused("model_not_selectable")
        selection = selection.model_copy(update={"model": model})
    if settings is None or settings.is_default():
        return selection
    update: dict[str, object] = {}
    if settings.profile is not None and settings.profile != selection.profile:
        if not settings.profile.startswith(f"{backend}.") or settings.profile not in (
            RUNNABLE_PROFILES
        ):
            raise AgentBackendRefused("profile_not_selectable")
        update["profile"] = settings.profile
    if settings.requires:
        update["requires"] = dict(settings.requires)
    if settings.thread_mode is not None:
        update["thread_mode"] = settings.thread_mode
    if settings.effort is not None:
        update["effort"] = settings.effort
    try:
        return ResolvedBackend.model_validate({**dict(selection), **update})
    except (ValueError, InvalidConfig):
        raise AgentBackendRefused("profile_not_selectable") from None


def revision_selection(revision: AgentBackendRevision | None) -> ResolvedBackend | None:
    """The agent's own selection, or None when it states nothing (the legacy default path)."""
    if revision is None:
        return None
    settings = AgentSettings.of(revision)
    if revision.backend is None and settings.is_default():
        return None
    return agent_selection(revision.backend or DEFAULT_BACKEND, revision.model, settings)


def stored_revision_selection(revision: AgentBackendRevision | None) -> ResolvedBackend | None:
    """Read a saved selection without applying today's model-pick list to its old model."""
    if revision is None:
        return None
    settings = AgentSettings.of(revision)
    if revision.backend is None and settings.is_default() and revision.model is None:
        return None
    selected = backend_selection(revision.backend or DEFAULT_BACKEND, revision.model)
    values = selected.model_dump()
    if settings.profile is not None:
        values["profile"] = settings.profile
    if settings.requires:
        values["requires"] = dict(settings.requires)
    if settings.thread_mode is not None:
        values["thread_mode"] = settings.thread_mode
    if settings.effort is not None:
        values["effort"] = settings.effort
    return ResolvedBackend.model_validate(values)


def require_pin_meets_agent(pin: ConfigRevision, setting: AgentBackendRevision | None) -> None:
    """A channel pin may tighten an agent's settings, never drop a capability it requires.

    The turn is refused visibly instead of running without it.
    """
    if setting is None or not setting.requires:
        return
    profile = get_profile(pin.profile)
    if any(
        need.level == "required" and profile.support_for(cap) not in SUPPORTED
        for cap, need in setting.requires.items()
    ):
        log_backend_unsupported("channel_policy", revision=pin)
        raise AgentBackendRefused("channel_pin_lacks_capability")


async def may_edit_as_owner(
    session: AsyncSession, tenant_id: uuid.UUID, agent_id: uuid.UUID, actor: BackendActor
) -> bool:
    """Whether `actor` is a person who owns the agent. Agent keys and clients never are."""
    if actor.subject.via_agent_key or actor.subject.client:
        return False
    return await agent_owners.is_owner(session, tenant_id, agent_id, actor.account_id, lock=True)


def _required(settings: AgentSettings | None) -> tuple[Capability, ...]:
    if settings is None or not settings.requires:
        return ()
    return tuple(cap for cap, need in settings.requires.items() if need.level == "required")


def picked_model(backend: Provider | None, model: str | None) -> str | None:
    """`model` if it is a selectable non-default; None for the provider default.

    The default is stored and previewed as no model, as before models could be
    picked, so naming it changes no digest. An open backend has no default of its
    own, so its model is always stored.
    """
    if model is None or backend is None:
        return None
    return model if agent_selection(backend, model).model != fixed_default_model(backend) else None


async def _offered(
    session: AsyncSession,
    tenant_id: uuid.UUID,
    backend: Provider | None,
    model: str | None,
    deployment: Settings | None,
) -> str | None:
    """`model` checked against the tenant's offer; an open backend's default when None."""
    if backend is None or not open_models(backend):
        return model
    from daimon.core.selfhosted_models import load_model_offer, offered_model

    offer = await load_model_offer(session, tenant_id, settings=deployment, now=datetime.now(UTC))
    return offered_model(offer, backend, model)


async def _checked_effort(
    session: AsyncSession,
    tenant_id: uuid.UUID,
    backend: Provider | None,
    model: str | None,
    settings: AgentSettings,
    *,
    carried: Effort | None,
    deployment: Settings | None,
) -> AgentSettings:
    """`settings` with an effort the picked model takes: a self-hosted model's follow its
    catalog entry. One it does not take is dropped when it is `carried` over from the agent's
    earlier setting, refused when someone stated it."""
    if settings.effort is None or backend is None or not open_models(backend):
        return settings
    from daimon.core.selfhosted_models import load_model_offer, pickable_efforts

    offer = await load_model_offer(session, tenant_id, settings=deployment, now=datetime.now(UTC))
    if settings.effort in pickable_efforts(offer, backend, model):
        return settings
    if settings.effort != carried:
        raise AgentBackendRefused("effort_not_offered", provider=backend)
    return replace(settings, effort=None)


async def _check_hosts(
    session: AsyncSession,
    tenant_id: uuid.UUID,
    backend: Provider,
    model: str | None,
    rule: HostRule | None,
    deployment: Settings | None,
) -> None:
    """Refuse a model that an agent held to hosts could not run on them."""
    if rule is None:
        return
    if not open_models(backend):
        raise AgentBackendRefused("hosts_other_provider", provider=backend)
    from daimon.core.model_hosts import allowed_hosts
    from daimon.core.selfhosted_models import load_model_offer

    loaded = await load_model_offer(session, tenant_id, settings=deployment, now=datetime.now(UTC))
    offer = loaded.selfhosted
    listed = offer.get(model or offer.setup.default_model) if offer is not None else None
    if listed is None or listed.hosts is None:
        raise AgentBackendRefused("hosts_unknown", provider=backend)
    if not allowed_hosts(listed, rule):
        raise AgentBackendRefused("hosts_not_offered", provider=backend)


async def _selfhosted_cost(
    session: AsyncSession,
    agent: BackendAgent,
    target: Provider,
    model: str | None,
    rule: HostRule | None,
    deployment: Settings | None,
) -> str | None:
    """What a model of the team's own harness costs, by its catalog and setup; None for any
    other provider, or a model the harness does not offer now."""
    if not open_models(target):
        return None
    from daimon.core.model_hosts import hold_model
    from daimon.core.selfhosted_models import load_model_offer
    from daimon.core.selfhosted_usage import SelfhostedTariff

    loaded = await load_model_offer(
        session, agent.tenant_id, settings=deployment, now=datetime.now(UTC)
    )
    if (offer := loaded.selfhosted) is None:
        return None
    if (listed := offer.get(model or offer.setup.default_model)) is None:
        return None
    price = SelfhostedTariff.offered(hold_model(listed, rule)[0], offer.setup).price()
    return selfhosted_price_preview(
        price,
        request_usd=price.request + offer.setup.infrastructure_usd,
        limit=Decimal(offer.setup.reply_limit_cents) / 100,
    )


def _default_cost(
    agent: BackendAgent,
    target: Provider,
    *,
    prices: Mapping[str, ProviderPrice] | None = None,
    model: str | None = None,
) -> str:
    if model is not None:
        # An admin-picked model is priced from the provider tariff it runs on.
        tariff = provider_prices(agent_selection(target, model).profile).get((target, model))
        return list_price_preview(model, tariff or MODEL_PRICING.get(model))
    model = fixed_default_model(target) or agent.model
    if model is None:
        return "List price unavailable: agent model unknown. Worst case per reply: unknown."
    if target == DEFAULT_BACKEND and agent.source is not None:
        native_model = agent.source.spec.model
        if native_model.provider == DEFAULT_BACKEND and native_model.id == model:
            model = model_choice_id({"id": model, **dict(native_model.options)})
    rates = (prices or {}).get(model) or MODEL_PRICING.get(model)
    return list_price_preview(model, rates)


def _native_agent_requirements(spec: AgentSpec) -> tuple[Capability, ...]:
    required: list[Capability] = []
    if any(tool.permission == "ask" for tool in spec.tools or ()):
        required.append("tool_confirmation")
    if MULTIAGENT_NAMESPACE in (spec.extensions or {}):
        required.append("multiagent")
    return tuple(required)


async def current_agent_backend(
    session: AsyncSession, tenant_id: uuid.UUID, agent_id: uuid.UUID
) -> AgentBackendRevision | None:
    """Read the current preference for a host-resolved scoped resource identity."""
    if not isinstance(cast(object, agent_id), uuid.UUID):
        raise AgentBackendRefused("agent_identity_required")
    return await agent_backends.current(session, tenant_id, agent_id)


async def record_born_backend(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    record_id: str,
    agent_name: str,
    provider: Provider,
    model: str,
    follow: bool = False,
) -> AgentBackendRevision:
    """Give a Daimon record created on `provider` its first backend revision.

    It has no Claude source to switch from, so there is no preview; the revision
    only states where it runs. Idempotent per record; `follow` moves it to the record's
    new model, unless somebody has chosen the agent's backend since.
    """
    agent_id = derive_agent_uuid(tenant_id=tenant_id, ma_agent_id=record_id)
    existing = await agent_backends.current(session, tenant_id, agent_id)
    if existing is not None and (
        not follow or not existing.born or (existing.backend, existing.model) == (provider, model)
    ):
        return existing
    digest = _digest(
        {"tenant_id": tenant_id, "agent_id": agent_id, "backend": provider, "model": model}
    )
    return await agent_backends.put_revision(
        session,
        tenant_id=tenant_id,
        agent_id=agent_id,
        local=existing.local + 1 if existing is not None else 1,
        backend=provider,
        digest=digest,
        previous_local=existing.local if existing is not None else None,
        agent_name=agent_name,
        preview_digest=digest,
        model=model,
    )


async def copy_host_rule(
    session: AsyncSession, *, tenant_id: uuid.UUID, source_id: str, copy_id: str, copy_name: str
) -> None:
    """Start a copy of an agent held to hosts on its source's model, held to them too.

    Any other copy starts on its own record's model, as nothing was promised for it."""
    source, agent_id = (
        derive_agent_uuid(tenant_id=tenant_id, ma_agent_id=i) for i in (source_id, copy_id)
    )
    held = await agent_backends.current(session, tenant_id, source)
    if held is None or held.hosts is None:
        return
    current = await agent_backends.current(session, tenant_id, agent_id)
    settings = replace(AgentSettings.of(held), thread_mode=None)
    facts = {"tenant_id": tenant_id, "agent_id": agent_id, "backend": held.backend}
    await agent_backends.put_revision(
        session,
        tenant_id=tenant_id,
        agent_id=agent_id,
        local=current.local + 1 if current is not None else 1,
        backend=held.backend,
        digest=_digest({**facts, "model": held.model, **settings.facts()}),
        previous_local=current.local if current is not None else None,
        agent_name=copy_name,
        preview_digest=held.preview_digest,
        model=held.model,
        profile=settings.profile,
        requires=cast(JsonValue, settings.facts().get("requires")),
        effort=settings.effort,
        hosts=settings.hosts,
    )
