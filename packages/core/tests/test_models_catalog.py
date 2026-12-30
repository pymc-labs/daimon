"""The model catalog: one source for every surface's model choices."""

from __future__ import annotations

import dataclasses
import uuid
from dataclasses import replace
from datetime import UTC, date, datetime
from decimal import Decimal

import pytest
from daimon.core import pricing
from daimon.core.agent_model_names import AmbiguousModel
from daimon.core.channel_backend import AgentBackendRefused
from daimon.core.constants import ALLOWED_MODEL_IDS, MODEL_DISPLAY_NAMES
from daimon.core.models_catalog import (
    OPTION_VALUE_LIMIT,
    catalog_model,
    claude_model_choices,
    editor_models,
    list_model_choices,
    names_to_pick,
    option_value,
    other_provider_value,
    priced_label,
)
from daimon.core.pricing import AGENT_MODEL_PRICING, ProviderPrice, WebSearchPrice
from daimon.core.selfhosted_models import ModelOffer, OfferedModel, SelfhostedOffer
from daimon.core.stores.domain import SelfHostedSetupRow, TenantBackendPolicy
from mux.contracts.ids import ModelRef


def test_every_priced_agent_model_has_a_display_name() -> None:
    for model_id in AGENT_MODEL_PRICING:
        assert model_id in MODEL_DISPLAY_NAMES, (
            f"{model_id} is priced as an agent model but has no display name"
        )


def test_claude_model_choices_marks_exactly_one_default() -> None:
    default = ALLOWED_MODEL_IDS[-1]
    choices = claude_model_choices(default=default)
    defaults = [choice for choice in choices if choice.is_default]
    assert len(defaults) == 1, "exactly one choice must be flagged default"
    assert defaults[0].id == default, "the flagged choice must be the requested default"
    assert defaults[0].description == "the default", "the default choice explains itself"
    for choice in choices:
        if choice.id != default:
            assert choice.description is None, "non-default choices carry no description"


def test_claude_model_choices_rejects_unknown_default() -> None:
    with pytest.raises(ValueError, match="not one of"):
        claude_model_choices(default="not-a-real-model")


def test_claude_model_choices_lists_every_allowed_model_id() -> None:
    choices = claude_model_choices(default=ALLOWED_MODEL_IDS[0])
    assert {choice.id for choice in choices} == set(ALLOWED_MODEL_IDS), (
        "choices must cover ALLOWED_MODEL_IDS"
    )


def test_claude_model_choices_labels_match_display_names() -> None:
    choices = claude_model_choices(default=ALLOWED_MODEL_IDS[0])
    for choice in choices:
        assert choice.label == MODEL_DISPLAY_NAMES.get(choice.id, choice.id), (
            "label must come from MODEL_DISPLAY_NAMES"
        )


def _offer(*enabled: str, models: tuple[str, ...] = ()) -> ModelOffer:
    """A tenant enabling `enabled`, whose harness offers `models` (self-hosted on when given)."""
    tenant_id = uuid.uuid4()
    setup = SelfHostedSetupRow(
        tenant_id=tenant_id,
        environment_id="sh_env_a",
        agent_id="sh_agent_a",
        harness_origin="https://harness.example",
        auth_ref="TOKEN",
        default_model=models[0] if models else "none",
    )
    offered = tuple(
        OfferedModel(
            id=model,
            name=f"Model {model}",
            provider="gateway",
            context_window=None,
            max_output_tokens=None,
            input=frozenset({"text"}),
            supports=frozenset({"tools"}),
            price=ProviderPrice(
                provider="selfhosted",
                model=model,
                checked_on=date(2026, 12, 17),
                input=Decimal(1),
                output=Decimal(2),
                cache_read=Decimal(0),
            ),
            request_usd=Decimal(0),
            price_source="reported",
            fetched_at=datetime(2026, 12, 17, tzinfo=UTC),
        )
        for model in models
    )
    policy = TenantBackendPolicy(
        tenant_id=tenant_id,
        revision="1",
        providers=("anthropic", *enabled, *(("selfhosted",) if models else ())),  # type: ignore[arg-type]
    )
    return ModelOffer(policy, SelfhostedOffer(setup, offered) if models else None)


def test_catalog_hides_a_provider_the_tenant_has_not_enabled() -> None:
    """A tenant allowing Gemini only sees Claude and Gemini, never OpenAI."""
    providers = {
        choice.provider for choice in list_model_choices(offer=_offer("gemini"), default=None)
    }
    assert providers == {"anthropic", "gemini"}, f"allowlist must hide OpenAI: {providers}"


def test_catalog_without_provider_choice_is_claude_only() -> None:
    """No tenant policy means provider choice is off: Claude models only."""
    providers = {choice.provider for choice in list_model_choices(offer=None, default=None)}
    assert providers == {"anthropic"}, f"no policy must mean Claude only: {providers}"


def test_catalog_hides_a_model_whose_price_expired(monkeypatch: pytest.MonkeyPatch) -> None:
    """A model whose only price window has closed is not offered."""
    expired = {
        profile: tuple(
            dataclasses.replace(row, checked_on=date(2025, 12, 1), valid_before=date(2026, 1, 1))
            if row.model == "gpt-6-astra"
            else row
            for row in rows
        )
        for profile, rows in pricing._PROVIDER_PRICING.items()  # pyright: ignore[reportPrivateUsage]
    }
    monkeypatch.setattr(pricing, "_PROVIDER_PRICING", expired)
    ids = {choice.id for choice in list_model_choices(offer=_offer("openai"), default=None)}
    assert "gpt-6-astra" not in ids, "an expired price must hide the model"
    assert "gpt-6-luna" in ids, "a current price keeps its model"


def test_catalog_labels_name_model_provider_and_price() -> None:
    """Each entry reads as the model's name, its provider in plain words and its price."""
    choice = next(
        c for c in list_model_choices(offer=_offer("openai"), default=None) if c.id == "gpt-6-luna"
    )
    assert choice.label == "GPT-6 Luna", f"label is the model's name: {choice.label}"
    assert choice.description is not None, "the description carries provider and price"
    assert choice.description.startswith("OpenAI, ~$"), f"provider then price: {choice.description}"
    assert choice.value == "openai:gpt-6-luna", "the value is provider:id"


def test_catalog_flags_only_the_requested_default() -> None:
    """Exactly the default model is flagged, across providers."""
    default = ModelRef(provider="openai", id="gpt-6-luna")
    flagged = [
        c.model for c in list_model_choices(offer=_offer("openai"), default=default) if c.is_default
    ]
    assert flagged == [default], f"only the default is flagged: {flagged}"


def test_catalog_model_reads_provider_and_id() -> None:
    """`provider:id`, a bare id and a name each pick a catalog model."""
    offer = _offer("openai")
    luna = ModelRef(provider="openai", id="gpt-6-luna")
    assert catalog_model("openai:gpt-6-luna", offer=offer) == luna, "provider:id"
    assert catalog_model("gpt-6-luna", offer=offer) == luna, "bare id"
    assert catalog_model("GPT-6 Luna", offer=offer) == luna, "display name"


def test_a_menu_posted_before_a_model_was_retired_picks_its_replacement() -> None:
    offer = _offer("gemini")
    carbon = ModelRef(provider="gemini", id="gemini-4-carbon")
    assert catalog_model("gemini:gemini-4-argon", offer=offer) == carbon
    ids = {choice.id for choice in list_model_choices(offer=offer, default=None)}
    assert "gemini-4-argon" not in ids and "gemini-4-carbon" in ids


@pytest.mark.parametrize("model_id", ["gemini-4-argon", "gw/google:gemini-4-argon"])
@pytest.mark.parametrize("include_carbon", [False, True])
def test_a_selfhosted_argon_pick_keeps_its_exact_model(model_id: str, include_carbon: bool) -> None:
    models = (model_id, "gemini-4-carbon") if include_carbon else (model_id,)
    offer = _offer(models=models)
    argon = ModelRef(provider="selfhosted", id=model_id)
    choice = next(c for c in list_model_choices(offer=offer, default=None) if c.model == argon)
    assert catalog_model(choice.value, offer=offer) == argon


def test_a_saved_selfhosted_argon_agent_keeps_its_exact_model() -> None:
    offer = _offer(models=("gemini-4-argon", "gemini-4-carbon"))
    saved = "selfhosted:gemini-4-argon"
    argon = ModelRef(provider="selfhosted", id="gemini-4-argon")
    flagged = [c.model for c in list_model_choices(offer=offer, default=argon) if c.is_default]
    assert flagged == [argon]
    assert other_provider_value(saved) == saved
    assert catalog_model(saved, offer=offer) == argon


@pytest.mark.parametrize("value", ["openai:gpt-6-luna", "gemini:gemini-4-argon", "nope"])
def test_catalog_model_refuses_what_the_tenant_cannot_run(value: str) -> None:
    """A model outside this tenant's catalog is refused as not selectable."""
    with pytest.raises(AgentBackendRefused) as refused:
        catalog_model(value, offer=None)
    assert refused.value.reason == "model_not_selectable", f"{value} is refused as not selectable"


def _offer_of(offer: ModelOffer, models: list[OfferedModel]) -> ModelOffer:
    assert offer.selfhosted is not None
    return ModelOffer(offer.policy, SelfhostedOffer(offer.selfhosted.setup, tuple(models)))


def test_a_short_list_names_every_offered_provider_and_counts_the_rest() -> None:
    choices = list_model_choices(
        offer=_offer("openai", models=tuple(f"gateway/{x}" for x in "abcdefgh")), default=None
    )
    said, _, rest = names_to_pick(choices).rpartition(" and ")
    assert said == (
        "Claude Fable 5.2, Claude Opus 5.6, Claude Sonnet 5.6, Claude Haiku 5.5, GPT-6.3 Astra, "
        "GPT-6.2 Sol, GPT-6 Luna, Model gateway/a, Model gateway/b, Model gateway/c, "
        "Model gateway/d"
    ), "the newest of each family, four of a provider at most, and none that isn't offered"
    assert rest == f"{len(choices) - 11} more"
    assert names_to_pick(choices[:1]) == "Claude Fable 5.2"


def test_catalog_lists_self_hosted_models_from_the_tenants_offer_only() -> None:
    """Self-hosted entries are exactly this tenant's offer; another tenant's are never listed."""
    mine = _offer(models=("gateway/a:free", "gateway/b"))
    theirs = _offer(models=("gateway/theirs",))
    default = ModelRef(provider="selfhosted", id="gateway/b")

    listed = [
        c for c in list_model_choices(offer=mine, default=default) if c.provider == "selfhosted"
    ]

    assert [c.id for c in listed] == ["gateway/a:free", "gateway/b"], "the offer, in its order"
    assert [c.id for c in listed if c.is_default] == ["gateway/b"], "the default is flagged"
    assert listed[0].description == "~$1 input / $2 output per million tokens"
    assert [(c.label, c.group) for c in listed][0] == (
        "Model gateway/a:free",
        "Self-hosted: gateway",
    ), "apart from a native provider's heading"
    assert {c.group for c in list_model_choices(offer=_offer(), default=None)} == {"Anthropic"}
    free = [replace(m, price_source="free") for m in mine.selfhosted.models]  # type: ignore[union-attr]
    shown = list_model_choices(offer=_offer_of(mine, free), default=None)
    assert {c.description for c in shown if c.provider == "selfhosted"} == {"Free"}
    assert all(
        c.provider != "selfhosted" for c in list_model_choices(offer=_offer(), default=None)
    ), "no offer, no self-hosted entry"
    assert catalog_model("selfhosted:gateway/a:free", offer=mine) == ModelRef(
        provider="selfhosted", id="gateway/a:free"
    ), "an id with a colon is picked whole"
    with pytest.raises(AgentBackendRefused):
        catalog_model("selfhosted:gateway/theirs", offer=mine)
    assert catalog_model("gateway/theirs", offer=theirs).id == "gateway/theirs"


def test_a_selfhosted_model_that_searches_the_web_says_so_wherever_it_is_listed() -> None:
    plain = _offer(models=("gateway/plain", "gateway/unpriced", "gateway/searches"))
    models = {m.id: m for m in plain.selfhosted.models}  # type: ignore[union-attr]
    searching = replace(
        models["gateway/searches"],
        supports=frozenset({"tools", "web_search"}),
        price=replace(models["gateway/searches"].price, web_search=WebSearchPrice(usd=Decimal(10))),
    )
    listed_without_price = replace(
        models["gateway/unpriced"], supports=frozenset({"tools", "web_search"})
    )
    offer = _offer_of(plain, [models["gateway/plain"], listed_without_price, searching])

    price = {c.id: c.price for c in list_model_choices(offer=offer, default=None)}
    assert price["gateway/searches"] == (
        "~$1 input / $2 output per million tokens, with web search"
    )
    assert price["gateway/plain"] == "~$1 input / $2 output per million tokens"
    assert price["gateway/unpriced"] == price["gateway/plain"], "a search with no price is not one"
    described = {c.id: c.description for c in list_model_choices(offer=offer, default=None)}
    assert described["gateway/searches"] == price["gateway/searches"], "the picker shows it too"
    edited = {m.id: m.web_search for m in editor_models(offer=offer, priced=())}
    assert edited["gateway/searches"] and not edited["gateway/plain"]


def test_a_long_selfhosted_id_is_picked_through_its_short_option_value() -> None:
    long_id = "openrouter/cognitivecomputations/" + "dolphin-mistral-" * 6 + "venice:free"
    mine = _offer(models=(long_id, "gateway/b"))
    [choice] = [c for c in list_model_choices(offer=mine, default=None) if c.id == long_id]
    key = option_value(choice.value)
    assert len(choice.value) > OPTION_VALUE_LIMIT >= len(key), "fits Slack and Discord"
    assert option_value("selfhosted:gateway/b") == "selfhosted:gateway/b", "a short one stays"
    assert catalog_model(key, offer=mine) == choice.model, "the key maps back to the model"
    with pytest.raises(AgentBackendRefused):
        catalog_model(key, offer=_offer(models=("gateway/b",)))


def test_the_editor_lists_only_the_offered_selfhosted_models_with_their_group() -> None:
    mine = _offer(models=("gateway/a",))
    listed = {(m.backend, m.id): m for m in editor_models(offer=mine, priced=())}
    assert listed[("selfhosted", "gateway/a")].group == "Self-hosted: gateway"
    assert ("selfhosted", "gateway/theirs") not in listed
    assert not any(m.backend == "selfhosted" for m in editor_models(offer=_offer(), priced=()))


def test_a_create_names_another_providers_model_only_by_its_own_id() -> None:
    assert other_provider_value("selfhosted:gateway/a") == "selfhosted:gateway/a"
    assert other_provider_value("claude-sonnet-4-6") is None
    for posted in ("gemini:gemini-4-argon", "gemini-4-argon"):  # a page opened before it retired
        assert other_provider_value(posted) == "gemini:gemini-4-carbon"
    assert other_provider_value(None) is None


def test_a_long_name_is_shortened_before_its_price_is_cut():
    price = "~$3 input / $15 output per million tokens, with web search"
    assert priced_label("Flash", price) == f"Flash ({price})"
    label = priced_label("Mistral: " + "Very Long Name " * 8, price)
    assert len(label) == 100 and label.endswith(f"… ({price})")


def _gateway(
    *named: tuple[str, str], enabled: tuple[str, ...] = ("gemini", "openai")
) -> ModelOffer:
    """An offer of these (id, name) gateway models beside the `enabled` providers."""
    offer = _offer(*enabled, models=tuple(model_id for model_id, _ in named))
    models = offer.selfhosted.models  # type: ignore[union-attr]
    return _offer_of(offer, [replace(m, name=n) for m, (_, n) in zip(models, named, strict=True)])


FLASH = ("openrouter/deepseek/deepseek-v4.1-flash-1214", "DeepSeek: DeepSeek V4.1 Flash 1214")
FREE = ("openrouter/deepseek/deepseek-v4.1-flash-1214:free", f"{FLASH[1]} (free)")
PLAIN = ("openrouter/deepseek/deepseek-v4.1", "DeepSeek: DeepSeek V4.1")
LUNA = ("openrouter/openai/gpt-6-luna", "OpenAI: GPT-6 Luna")


@pytest.mark.parametrize(
    ("said", "meant"),
    [
        (FLASH[0], FLASH),
        (FLASH[1], FLASH),
        ("deepseek v4.1 flash 1214", FLASH),
        ("deepseek-v4.1-flash-1214", FLASH),
        (FREE[0], FREE),
        ("deepseek flash free", FREE),
        ("deepseek v4-1 1214 free", FREE),
        ("deepseek 4 flash free", FREE),
        ("DeepSeek V4.1", PLAIN),
        (LUNA[1], LUNA),
    ],
)
def test_a_self_hosted_model_is_found_by_its_id_its_name_or_its_words(said, meant) -> None:
    offer = _gateway(FLASH, FREE, PLAIN, LUNA)
    assert catalog_model(said, offer=offer) == ModelRef(provider="selfhosted", id=meant[0])


@pytest.mark.parametrize("said", ["deepseek v4.4", "deepseek v1.4 flash", "deepseek 1 flash"])
def test_a_version_that_is_not_offered_is_not_another_one(said) -> None:
    with pytest.raises(AgentBackendRefused):
        catalog_model(said, offer=_gateway(FLASH))


def test_every_listed_name_means_the_model_it_is_listed_with() -> None:
    offer = _gateway(FLASH, FREE, PLAIN, LUNA)
    for choice in list_model_choices(offer=offer, default=None):
        assert catalog_model(choice.label, offer=offer) == choice.model, choice.label
        assert catalog_model(choice.id, offer=offer) == choice.model, choice.id


def test_words_a_built_in_model_fits_never_mean_a_self_hosted_one() -> None:
    offer = _gateway(FLASH, PLAIN, LUNA)
    assert catalog_model("flash", offer=offer).provider == "gemini"
    assert catalog_model("luna", offer=offer) == ModelRef(provider="openai", id="gpt-6-luna")


def test_a_word_several_self_hosted_models_share_names_them_and_picks_none() -> None:
    with pytest.raises(AmbiguousModel) as asked:
        catalog_model("deepseek", offer=_gateway(FLASH, PLAIN, LUNA))
    assert FLASH[1] in str(asked.value) and PLAIN[1] in str(asked.value)
    assert LUNA[1] not in str(asked.value)
    # With Gemini off, "flash" is no maker's latest: it asks instead of picking the highest number.
    many = tuple((f"gw/maker{n}/m{n}-flash", f"Maker {n}: M{n} Flash") for n in range(11))
    with pytest.raises(AmbiguousModel, match="and 3 more"):
        catalog_model("flash", offer=_gateway(*many, enabled=()))
