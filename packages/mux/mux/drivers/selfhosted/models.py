"""Self-hosted models are open: any well-formed id; the host decides which are offered."""

from mux.contracts.ids import ModelRef, Provider, Scope
from mux.contracts.resources import ModelAdmission, ModelInfo
from mux.profiles import valid_model_id
from mux.profiles.selfhosted import LOOP


class SelfHostedModels:
    def __init__(self, model: str | None = None) -> None:
        self._model = model

    async def list(self, scope: Scope, provider: Provider) -> tuple[ModelInfo, ...]:
        """The admitted model only: the catalog of what a harness offers is the host's."""
        if provider != "selfhosted" or self._model is None:
            return ()
        return (ModelInfo(model=ModelRef(provider="selfhosted", id=self._model)),)

    async def validate(self, scope: Scope, model: ModelRef) -> ModelAdmission:
        effort = model.options.get("effort")
        allowed = (
            model.provider == "selfhosted"
            and valid_model_id(model.id)
            and not LOOP.undeclared_model_options(model.options)
            and (effort is None or effort in LOOP.effort_map)
        )
        return ModelAdmission(
            model=model, admitted=allowed, reason=None if allowed else "model_id_invalid"
        )
