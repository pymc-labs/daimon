"""The setup panels' one model switch: pick a model and it applies.

Discord, Slack and Teams show the same select (`read_picker`) and the same pick
(`pick_or_refusal`), which writes through `change_model` like any model change. What the
new provider can't carry is off there and said once as information (`ModelChanged.lines`).
"""

from __future__ import annotations

import uuid
from collections.abc import Callable
from dataclasses import dataclass, replace
from typing import TYPE_CHECKING, Final

from daimon.core.agent_changes import ModelChanged, change_model
from daimon.core.agent_editing import AgentActor, AgentEditDeps, AgentEditError
from daimon.core.agent_model_names import model_name
from daimon.core.authz import Subject, Surface
from daimon.core.backend_refusals import RefusalAction, refusal_card, switch_back_to_claude
from daimon.core.channel_backend import (
    AgentBackendRefused,
    AgentBackendService,
    AgentSettings,
    BackendActor,
    BackendUnsupported,
    load_backend_agent,
)
from daimon.core.constants import DEFAULT_AGENT_MODEL
from daimon.core.model_hosts import HostOption, host_options, hosts_words, option_rule
from daimon.core.models_catalog import ModelChoice, catalog_model, list_model_choices
from daimon.core.selfhosted_models import model_hosts_of, pickable_efforts
from daimon.core.switch_card import switch_lines
from mux.contracts.config import DEFAULT_BACKEND
from mux.contracts.ids import ModelRef, Provider
from mux.contracts.profile import Effort
from mux.profiles import fixed_default_model

if TYPE_CHECKING:
    from anthropic import AsyncAnthropic
    from anthropic.types.beta import BetaManagedAgentsAgent
    from daimon.core.config import Settings
    from daimon.core.ma_resolver import ResolverCache
    from daimon.core.scope import DeploymentDefault
    from daimon.core.stores.domain import BackendAgent, CompatibilityPreview
    from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

#: Discord's select holds 25 options; every panel keeps the current model in them.
SELECT_LIMIT: Final = 25
#: The refusal card's buttons, worded the same on every panel.
CANCEL_LABEL: Final = "Cancel"
#: The button under what a pick turned off: back to the agent.
BACK_LABEL: Final = "Back"
SWITCH_BACK_LABEL: Final = "Switch back to Claude"
TRY_AGAIN_LABEL: Final = "Try again"


@dataclass(frozen=True)
class ModelPicker:
    """What a panel's model select shows: the catalog this tenant can run, and the current one."""

    choices: tuple[ModelChoice, ...]
    current: ModelRef
    #: The effort levels the current provider takes, empty on Claude (its own setting).
    efforts: tuple[Effort, ...] = ()
    #: The effort the agent states now, None for the provider's default.
    effort: Effort | None = None
    #: Who may run the model, as one select; empty where that can't be chosen.
    hosts: tuple[HostOption, ...] = ()
    #: The agent's rule now, in plain words.
    hosts_now: str = "any host"

    def limited(self, limit: int = SELECT_LIMIT, query: str = "") -> tuple[ModelChoice, ...]:
        """At most `limit` choices. A `query` keeps those whose label or id contains it
        (case aside) before the cap; without one the current model is always among them."""
        needle = query.strip().casefold()
        if needle:
            found = (
                c for c in self.choices if needle in c.label.casefold() or needle in c.id.casefold()
            )
            return tuple(found)[:limit]
        if len(self.choices) <= limit:
            return self.choices
        head = self.choices[:limit]
        if any(choice.model == self.current for choice in head):
            return head
        current = next((choice for choice in self.choices if choice.model == self.current), None)
        return (*head[: limit - 1], current) if current is not None else head


@dataclass(frozen=True)
class ModelSwitchPreview:
    """One pick, previewed: what would be off on the new provider."""

    model: ModelRef
    label: str
    #: The provider the agent runs on now.
    before: str
    #: None when provider choice is off here and the pick only edits the agent's record.
    preview: CompatibilityPreview | None

    @property
    def allowed(self) -> bool:
        return self.preview is None or self.preview.allowed

    def lines(self, *, escape: Callable[[str], str] = str) -> tuple[str, ...]:
        """What is off on the new provider; `escape` makes names safe for a surface's markup."""
        return switch_lines(self.preview, escape=escape) if self.preview is not None else ()


def panel_edit_deps(
    settings: Settings,
    *,
    client: AsyncAnthropic,
    session_factory: async_sessionmaker[AsyncSession],
    resolver_cache: ResolverCache,
    deployment_default: DeploymentDefault,
) -> AgentEditDeps:
    """The edit dependencies a chat app's panel writes a model with."""
    public_url = settings.mcp.public_url
    return AgentEditDeps(
        client=client,
        session_factory=session_factory,
        public_url=str(public_url) if public_url is not None else None,
        settings=settings,
        denied_tools=settings.tool_safety.denied,
        resolver_cache=resolver_cache,
        deployment_default=deployment_default,
    )


def panel_actor(*, tenant_id: uuid.UUID, account_id: uuid.UUID, subject: Subject) -> AgentActor:
    """The actor a panel's model write runs as."""
    return AgentActor(
        tenant_id=tenant_id, account_id=account_id, subject=subject, surface=Surface.CONFIG
    )


def current_model(agent: BackendAgent, backend: Provider | None, model: str | None) -> ModelRef:
    """The model an agent runs on, from its backend revision's provider and model."""
    if backend in (None, DEFAULT_BACKEND):
        return ModelRef(provider=DEFAULT_BACKEND, id=agent.model or DEFAULT_AGENT_MODEL)
    # An open backend's revision always names its model; an old one without reads as "".
    return ModelRef(provider=backend, id=model or fixed_default_model(backend) or "")


async def read_picker(
    service: AgentBackendService,
    *,
    client: AsyncAnthropic,
    session_factory: async_sessionmaker[AsyncSession],
    tenant_id: uuid.UUID,
    agent_name: str,
) -> ModelPicker | None:
    """The select for `agent_name`, or None when the agent can't be read."""
    try:
        agent = await load_backend_agent(
            client, session_factory, tenant_id=tenant_id, agent_name=agent_name
        )
    except AgentBackendRefused:
        return None
    revision = await service.current(agent)
    current = current_model(
        agent,
        revision.backend if revision is not None else None,
        revision.model if revision is not None else None,
    )
    offer = await service.model_offer(tenant_id) if service.enabled else None
    known = model_hosts_of(offer, current.provider, current.id)
    rule = revision.hosts if revision is not None else None
    return ModelPicker(
        choices=list_model_choices(offer=offer, default=current),
        current=current,
        efforts=(pickable_efforts(offer, current.provider, current.id) if service.enabled else ()),
        effort=revision.effort if revision is not None else None,
        hosts=host_options(known, rule),
        hosts_now=hosts_words(rule, known),
    )


async def preview_model_switch(
    service: AgentBackendService,
    edit: AgentEditDeps,
    *,
    actor: AgentActor,
    agent_name: str,
    value: str,
    actual_agent: BetaManagedAgentsAgent | None = None,
) -> ModelSwitchPreview:
    """What picking `value` (`provider:id`) would change. Refused as a write would be. A caller
    that knows the exact agent gives it as `actual_agent`, which no namesake can replace."""
    agent, backend = await _load(service, edit, actor, agent_name, actual_agent)
    return await _preview(service, agent, backend, await _resolve(service, agent, value))


async def _preview(
    service: AgentBackendService, agent: BackendAgent, backend: BackendActor, model: ModelRef
) -> ModelSwitchPreview:
    if service.enabled and not await service.may_edit(agent, backend):
        raise AgentBackendRefused("owner_or_admin_required", provider=model.provider)
    revision = await service.current(agent)
    before = revision.backend if revision is not None and revision.backend else DEFAULT_BACKEND
    claude = model.provider == DEFAULT_BACKEND
    preview = None
    if service.enabled and not (claude and before == DEFAULT_BACKEND):
        preview = await service.preview(
            agent, None if claude else model.provider, None if claude else model.id
        )
    return ModelSwitchPreview(model=model, label=model_name(model), before=before, preview=preview)


@dataclass(frozen=True)
class SwitchRefusal:
    """A pick that wasn't applied: the line to show and the one action to offer."""

    line: str
    action: RefusalAction | None
    reason: str


def refusal_of(
    error: AgentBackendRefused | BackendUnsupported | AgentEditError, *, admin: bool
) -> SwitchRefusal:
    """Words for a refused pick, from the one table every surface uses."""
    if isinstance(error, AgentEditError):
        return SwitchRefusal(str(error), None, error.kind)
    line, action = refusal_card(error, admin=admin)
    return SwitchRefusal(
        line, action, error.reason if isinstance(error, AgentBackendRefused) else "unsupported"
    )


async def preview_or_refusal(
    service: AgentBackendService,
    edit: AgentEditDeps,
    *,
    actor: AgentActor,
    agent_name: str,
    value: str,
    admin: bool,
    actual_agent: BetaManagedAgentsAgent | None = None,
) -> ModelSwitchPreview | SwitchRefusal:
    """`preview_model_switch`, with a refusal returned as the words a surface shows."""
    try:
        return await preview_model_switch(
            service,
            edit,
            actor=actor,
            agent_name=agent_name,
            value=value,
            actual_agent=actual_agent,
        )
    except (AgentBackendRefused, BackendUnsupported, AgentEditError) as error:
        return refusal_of(error, admin=admin)


async def pick_or_refusal(
    service: AgentBackendService,
    edit: AgentEditDeps,
    *,
    actor: AgentActor,
    agent_name: str,
    value: str,
    admin: bool,
    escape: Callable[[str], str] = str,
) -> ModelChanged | SwitchRefusal:
    """A panel's pick: applied at once, like any model change, or refused with why.

    Every panel calls this. The result's `lines` say what is off on the new provider;
    `escape` makes names in them safe for the panel's markup.
    """
    try:
        agent, backend = await _load(service, edit, actor, agent_name)
        shown = await _preview(service, agent, backend, await _resolve(service, agent, value))
        changed = await change_model(agent, shown.model, actor=actor, edit=edit, backends=service)
        return replace(changed, lines=shown.lines(escape=escape))
    except (AgentBackendRefused, BackendUnsupported, AgentEditError) as error:
        return refusal_of(error, admin=admin)


async def set_effort(
    service: AgentBackendService,
    edit: AgentEditDeps,
    *,
    actor: AgentActor,
    agent_name: str,
    effort: str,
    admin: bool,
) -> Effort | SwitchRefusal:
    """The effort select's one write: state `effort` on the agent's provider, or say why not.

    The provider and model stay; the fresh preview's revision guards the write.
    """
    try:
        agent, backend = await _load(service, edit, actor, agent_name)
        if not await service.may_edit(agent, backend):
            raise AgentBackendRefused("owner_or_admin_required")
        revision = await service.current(agent)
        provider = revision.backend if revision is not None else None
        offered: dict[str, Effort] = {
            e: e
            for e in await service.efforts(
                agent.tenant_id, provider or DEFAULT_BACKEND, revision.model if revision else None
            )
        }
        level = offered.get(effort)
        if level is None:
            raise AgentEditError("That effort isn't available for this model.", kind="invalid")
        await _state(service, agent, backend, replace(AgentSettings.of(revision), effort=level))
    except (AgentBackendRefused, BackendUnsupported, AgentEditError) as error:
        return refusal_of(error, admin=admin)
    return level


async def set_hosts(
    service: AgentBackendService,
    edit: AgentEditDeps,
    *,
    actor: AgentActor,
    agent_name: str,
    value: str,
    admin: bool,
) -> SwitchRefusal | None:
    """The host select's one write: who may run the agent's model from now on, or why not."""
    try:
        agent, backend = await _load(service, edit, actor, agent_name)
        if not await service.may_edit(agent, backend):
            raise AgentBackendRefused("owner_or_admin_required")
        revision = await service.current(agent)
        known = await service.hosts(
            agent.tenant_id,
            (revision.backend if revision else None) or DEFAULT_BACKEND,
            revision.model if revision else None,
        )
        rule = option_rule(value, known)
        if rule is None:
            raise AgentEditError("That host isn't available for this model.", kind="invalid")
        await _state(service, agent, backend, replace(AgentSettings.of(revision), hosts=rule))
    except (AgentBackendRefused, BackendUnsupported, AgentEditError) as error:
        return refusal_of(error, admin=admin)
    return None


async def _state(
    service: AgentBackendService,
    agent: BackendAgent,
    backend: BackendActor,
    settings: AgentSettings,
) -> None:
    preview = await service.preview_settings(agent, settings)
    if not preview.allowed:
        raise AgentBackendRefused("provider_not_configured", provider=preview.target_backend)
    await service.set_settings(agent, settings, preview.setting_revision, backend)


async def back_to_claude(
    service: AgentBackendService,
    edit: AgentEditDeps,
    *,
    actor: AgentActor,
    agent_name: str,
    platform: str,
    channel_id: str,
    admin: bool,
    actual_agent: BetaManagedAgentsAgent | None = None,
) -> str | SwitchRefusal:
    """The "Switch back to Claude" button: the line to show, or why it was refused. A caller
    that knows the exact agent gives it as `actual_agent`, which no namesake can replace."""
    try:
        agent, backend = await _load(service, edit, actor, agent_name, actual_agent)
        return await switch_back_to_claude(
            edit.session_factory,
            agent,
            tenant_id=actor.tenant_id,
            platform=platform,
            channel_id=channel_id,
            actor=actor,
            backend_actor=backend,
            edit=edit,
            backends=service,
        )
    except (AgentBackendRefused, BackendUnsupported, AgentEditError) as error:
        return refusal_of(error, admin=admin)


async def _load(
    service: AgentBackendService,
    edit: AgentEditDeps,
    actor: AgentActor,
    agent_name: str,
    actual_agent: BetaManagedAgentsAgent | None = None,
) -> tuple[BackendAgent, BackendActor]:
    agent = await load_backend_agent(
        edit.client,
        edit.session_factory,
        tenant_id=actor.tenant_id,
        agent_name=agent_name,
        actual_agent=actual_agent,
    )
    return agent, BackendActor(
        tenant_id=actor.tenant_id, account_id=actor.account_id, subject=actor.subject
    )


async def _resolve(service: AgentBackendService, agent: BackendAgent, value: str) -> ModelRef:
    offer = await service.model_offer(agent.tenant_id) if service.enabled else None
    return catalog_model(value, offer=offer)
