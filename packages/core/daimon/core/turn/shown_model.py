"""The model a reply actually runs on, as every adapter's running card names it.

The agent's own record names a Claude model; a conversation or channel on another
provider runs the model of its backend revision, which a card must show instead
(`Admission.backend_revision`). One rule, so no adapter reads `agent.model.id`.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING

from daimon.core.model_presets import model_choice_id
from daimon.core.thread_models import model_label
from daimon.core.turn.notices import provider_name
from mux.contracts.ids import Provider
from mux.profiles import MANAGED_AGENTS, fixed_default_model, get_profile

if TYPE_CHECKING:
    from daimon.core.turn.admission import Admission


@dataclass(frozen=True)
class ShownModel:
    id: str
    """The model id the reply runs on; the key for Claude's own token pricing."""
    label: str
    """Its name on a card: "Opus 5.5", "GPT-6 Luna"."""
    provider: Provider
    provider_label: str
    """The provider as people say it: "Anthropic", "OpenAI"."""


def shown_model(admission: Admission) -> ShownModel:
    """The model and provider this admitted message runs on, never the agent's settings."""
    revision = admission.backend_revision
    provider = (
        get_profile(revision.profile).provider if revision is not None else MANAGED_AGENTS.provider
    )
    authored = admission.agent.model
    model = revision.model if revision is not None else None
    if provider == MANAGED_AGENTS.provider and model in (None, authored.id):
        model = model_choice_id(authored)  # the fast preset has its own name and price
    if model is None:
        model = fixed_default_model(provider) or authored.id
    return ShownModel(model, model_label(model), provider, provider_name(provider))
