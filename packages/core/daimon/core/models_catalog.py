"""The model catalog surfaced to users picking an agent's model.

One source for every surface: `agent_catalog()` gives the priced, runnable
models, a tenant's provider allowlist and `check_backend` narrow it, and
`model_name()` names each entry. Self-hosted models are the tenant's offer
(`daimon.core.selfhosted_models.load_model_offer`). Claude's priced ids (fast
presets included) come from here too, so nothing else reads the raw id table.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

from daimon.core.agent_model_names import (
    AgentModel,
    AmbiguousModel,
    agent_catalog,
    catalog_order,
    model_name,
    resolve_model,
)
from daimon.core.channel_backend import (
    AgentBackendRefused,
    BackendUnsupported,
    agent_selection,
    backend_is_enabled,
    check_backend,
)
from daimon.core.constants import MODEL_DISPLAY_NAMES
from daimon.core.pricing import AGENT_MODEL_PRICING
from daimon.core.stores.domain import TenantBackendPolicy
from mux.contracts.config import DEFAULT_BACKEND, ConfigRevision
from mux.contracts.ids import PROVIDERS, ChannelRef, ModelRef, Provider
from mux.profiles.selfhosted import LOOP
from pydantic import BaseModel, ConfigDict

if TYPE_CHECKING:
    from daimon.core.selfhosted_models import ModelOffer, OfferedModel

SELFHOSTED: Provider = LOOP.provider

_DEFAULT_DESCRIPTION = "the default"


class ModelChoice(BaseModel):
    """One selectable model, as presented to a user."""

    model_config = ConfigDict(frozen=True)

    id: str
    label: str
    description: str | None
    is_default: bool
    provider: Provider = DEFAULT_BACKEND
    price: str | None = None

    @property
    def model(self) -> ModelRef:
        return ModelRef(provider=self.provider, id=self.id)

    @property
    def value(self) -> str:
        """`provider:id`, the form a select option or CLI flag carries."""
        return f"{self.provider}:{self.id}"


def priced_claude_ids() -> tuple[str, ...]:
    """Every Claude id an agent record may name, fast presets included."""
    return tuple(AGENT_MODEL_PRICING)


def is_priced_claude_model(model_id: str) -> bool:
    return model_id in AGENT_MODEL_PRICING


def claude_model_choices(*, default: str) -> tuple[ModelChoice, ...]:
    """Every Claude model an agent record may name, `default` flagged.

    Raises `ValueError` if `default` is not a priced Claude id.
    """
    if not is_priced_claude_model(default):
        raise ValueError(f"default model {default!r} is not one of {priced_claude_ids()}")
    choices = (
        ModelChoice(
            id=model_id,
            label=MODEL_DISPLAY_NAMES.get(model_id, model_id),
            description=_DEFAULT_DESCRIPTION if model_id == default else None,
            is_default=model_id == default,
        )
        for model_id in priced_claude_ids()
    )
    return tuple(
        catalog_order(
            tuple(choices),
            lambda choice: choice.model,
            lambda choice: AGENT_MODEL_PRICING[choice.id].output,
        )
    )


def _runnable(entry: AgentModel, tenant: TenantBackendPolicy | None) -> bool:
    provider = entry.model.provider
    if provider == DEFAULT_BACKEND:
        return True
    if tenant is None or not backend_is_enabled(provider, tenant.enabled_backends):
        return False
    channel = ChannelRef(tenant_id="catalog", platform="cli", channel_id="catalog")
    try:
        check_backend(
            ConfigRevision.create(channel, 1, agent_selection(provider, entry.model.id, None))
        )
    except (BackendUnsupported, AgentBackendRefused):
        return False
    return True


def _offered_choice(model: OfferedModel, default: ModelRef | None) -> ModelChoice:
    """A self-hosted model as listed: its catalog name, grouped by its upstream provider."""
    price = (
        "Free"
        if model.price_source == "free"
        else f"~${model.price.input:g} input / ${model.price.output:g} output per million tokens"
    )
    ref = ModelRef(provider=SELFHOSTED, id=model.id)
    return ModelChoice(
        id=model.id,
        label=model.name,
        description=f"{model.provider}, {price}",
        is_default=ref == default,
        provider=SELFHOSTED,
        price=price,
    )


def list_model_choices(
    *, offer: ModelOffer | None, default: ModelRef | None
) -> tuple[ModelChoice, ...]:
    """Every model this tenant's agents can run now, `default` flagged.

    `offer` None means provider choice is off here: Claude only. Unpriced,
    expired and unrunnable models are absent; self-hosted models are the offer's.
    """
    # The turn package imports thread_models, which imports this module.
    from daimon.core.turn.notices import provider_name

    tenant = offer.policy if offer is not None else None
    listed = tuple(
        ModelChoice(
            id=entry.model.id,
            label=model_name(entry.model),
            description=f"{provider_name(entry.model.provider)}, {entry.price}",
            is_default=entry.model == default,
            provider=entry.model.provider,
            price=entry.price,
        )
        for entry in catalog_order(agent_catalog(), lambda e: e.model, lambda e: e.output_usd)
        if _runnable(entry, tenant)
    )
    selfhosted = offer.selfhosted if offer is not None else None
    if selfhosted is None:
        return listed
    return (*listed, *(_offered_choice(model, default) for model in selfhosted.models))


def catalog_model(value: str, *, offer: ModelOffer | None) -> ModelRef:
    """The catalog model `value` names (`provider:id`, an id or a name).

    Raises `AgentBackendRefused("model_not_selectable")` for anything else, or
    `AmbiguousModel` when a name matches several.
    """
    choices = list_model_choices(offer=offer, default=None)
    available = [choice.model for choice in choices]
    provider, sep, model_id = value.strip().partition(":")
    if sep and provider in PROVIDERS:
        ref = next((m for m in available if (m.provider, m.id) == (provider, model_id)), None)
        if ref is None:
            raise AgentBackendRefused("model_not_selectable")
        return ref
    try:
        return resolve_model(value, available=available)
    except AmbiguousModel:
        raise
    except ValueError as err:
        raise AgentBackendRefused("model_not_selectable") from err
