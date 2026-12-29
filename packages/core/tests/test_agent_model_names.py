"""Real catalog names resolve for agent config without granting runtime access."""

import pytest
from daimon.core.agent_model_names import resolve_model
from mux.contracts.ids import ModelRef
from mux.profiles.gemini import OPT_IN_MODELS, RETIRED_MODELS


@pytest.mark.parametrize(
    ("name", "model"),
    [
        ("opus 5.6", "claude-opus-5-6"),
        ("opus 5.5", "claude-opus-5-5"),
        ("CLAUDE OPUS", "claude-opus-5-6"),
        ("opus", "claude-opus-5-6"),
        ("sonnet", "claude-sonnet-5-6"),
        ("sonnet 5.5", "claude-sonnet-5-5"),
        ("haiku", "claude-haiku-5-5"),
        ("fable", "claude-fable-5-2"),
        ("fable 5.2", "claude-fable-5-2"),
        ("claude fable", "claude-fable-5-2"),
        ("cheapest claude", "claude-haiku-5-5"),
        ("cheap claude", "claude-haiku-5-5"),
        ("cheapest anthropic", "claude-haiku-5-5"),
        ("luna", "gpt-6-luna"),
        ("flash", "gemini-3.8-flash"),
        # Retired: its names mean the model Google answers with.
        ("argon", "gemini-4-carbon"),
        ("Gemini 4 Argon", "gemini-4-carbon"),
        ("gemini-4-argon", "gemini-4-carbon"),
        ("carbon", "gemini-4-carbon"),
        ("hydrogen", "gemini-4-hydrogen"),
        ("helium", "gemini-helium"),
        ("Gemini Helium", "gemini-helium"),
        ("neon", "gemini-4-neon"),
        ("gemini 4 neon", "gemini-4-neon"),
        ("gemini 4 carbon", "gemini-4-carbon"),
        ("Gemini 4 Hydrogen", "gemini-4-hydrogen"),
        ("lunaa", "gpt-6-luna"),
        ("astra", "gpt-6.3-astra"),
        ("gpt 6.2 astra", "gpt-6.2-astra"),
        ("gpt 6 astra", "gpt-6-astra"),
        ("sol", "gpt-6.2-sol"),
    ],
)
def test_natural_names_use_the_priced_runtime_catalog(name, model):
    assert resolve_model(name).id == model


@pytest.mark.parametrize("model", [m for m in OPT_IN_MODELS if m not in RETIRED_MODELS])
def test_every_opt_in_model_resolves_by_id_and_natural_name(model):
    from daimon.core.agent_model_names import model_name

    assert resolve_model(model).id == model
    family = model.split("-")[-1]
    assert resolve_model(family).id == model
    # Google dropped the version from Helium's name.
    version = "" if model == "gemini-helium" else "4 "
    assert model_name(ModelRef(provider="gemini", id=model)) == f"Gemini {version}{family.title()}"


def test_a_retired_name_keeps_a_listed_model_of_that_name():
    """A self-hosted harness may still serve it: never swap in another provider's model."""
    served = ModelRef(provider="selfhosted", id="google/gemini-4-argon")
    carbon = ModelRef(provider="gemini", id="gemini-4-carbon")
    assert resolve_model("argon", available=[carbon, served]) == served
    assert resolve_model("argon", available=[carbon]) == carbon


def test_a_bare_generation_never_picks_one_of_the_opt_in_models():
    with pytest.raises(ValueError, match="could mean") as error:
        resolve_model("gemini 4")
    for word in ("carbon", "hydrogen", "neon"):
        assert word in str(error.value).lower()
    assert "argon" not in str(error.value).lower(), "a retired model is no choice"


def test_cheapest_claude_is_the_current_haiku_not_the_older_row():
    """SMOKE 42591c55 J5: "cheapest Claude" must not pick claude-haiku-4-5."""
    chosen = resolve_model("cheapest Claude")
    assert chosen.id == "claude-haiku-5-5"
    assert chosen.id != "claude-haiku-4-5"
    # Bare "cheapest" could mean another provider: never guess.
    with pytest.raises(ValueError, match="isn't a known"):
        resolve_model("cheapest")


def test_ambiguous_provider_and_unknown_names_never_pick_a_model():
    choices = tuple(ModelRef(provider="openai", id="gpt-6-" + name) for name in ("luna", "astra"))
    with pytest.raises(ValueError, match="could mean") as error:
        resolve_model("gpt", available=choices)
    assert "luna" in str(error.value).lower() and "astra" in str(error.value).lower()
    with pytest.raises(ValueError, match="isn't a known"):
        resolve_model("nothing-like-a-model")
    for word in ("hydrogen", "helium"):  # known, but not offered here
        with pytest.raises(ValueError, match="isn't available for agents here yet"):
            resolve_model(word, available=choices)


@pytest.mark.parametrize("name", ["opuss", "sonnett", "sonet", "claud sonnet"])
@pytest.mark.parametrize("reverse", [False, True])
def test_real_family_typos_never_silently_choose_an_older_pricier_model(name, reverse):
    from daimon.core.agent_model_names import agent_catalog, model_name

    models = [entry.model for entry in agent_catalog()]
    if reverse:
        models.reverse()
    family = "opus" if "opuss" in name else "sonnet"
    latest = resolve_model(family, available=models)
    with pytest.raises(ValueError, match="could mean") as error:
        resolve_model(name, available=models)
    assert model_name(latest) in str(error.value)
    assert "Choose a model by name" in str(error.value)


@pytest.mark.parametrize(
    ("typo", "family"), [("opuss", "opus"), ("sonet", "sonnet"), ("lunaa", "luna")]
)
def test_unambiguous_typos_match_the_exact_family_selection(typo, family):
    latest = resolve_model(family)
    assert resolve_model(typo, available=(latest,)) == resolve_model(family, available=(latest,))


def test_typo_in_an_explicit_version_never_chooses_another_version():
    with pytest.raises(ValueError):
        resolve_model("opuss 4.9")


def test_family_shorthand_never_means_the_pricier_fast_preset():
    fast = ModelRef(provider="anthropic", id="claude-opus-5-5-fast")
    standard = ModelRef(provider="anthropic", id="claude-opus-5-5")
    # The preset is a local key, not a catalog model: it never resolves by default.
    with pytest.raises(ValueError):
        resolve_model("opus 5.5 fast")
    # Even where a list carries it, "opus" means the standard model.
    assert resolve_model("opus", available=(fast, standard)) == standard
    assert resolve_model("opus", available=(standard, fast)) == standard


@pytest.mark.parametrize(
    ("provider", "model_id", "name"),
    [
        ("anthropic", "claude-opus-5-6", "Claude Opus 5.6"),
        ("anthropic", "claude-sonnet-5-6", "Claude Sonnet 5.6"),
        ("anthropic", "claude-opus-5-5", "Claude Opus 5.5"),
        ("anthropic", "claude-fable-5-2", "Claude Fable 5.2"),
        ("anthropic", "claude-opus-5-5-fast", "Claude Opus 5.5 fast"),
        ("anthropic", "claude-opus-9-1", "Claude Opus 9.1"),
        ("openai", "gpt-6-astra", "GPT-6 Astra"),
        ("openai", "gpt-6.2-astra", "GPT-6.2 Astra"),
        ("openai", "gpt-6.3-astra", "GPT-6.3 Astra"),
        ("openai", "gpt-6.2-sol", "GPT-6.2 Sol"),
        ("openai", "gpt-6-luna", "GPT-6 Luna"),
        ("gemini", "gemini-4-argon", "Gemini 4 Argon"),
        ("gemini", "gemini-4-carbon", "Gemini 4 Carbon"),
        ("gemini", "gemini-4-hydrogen", "Gemini 4 Hydrogen"),
        ("gemini", "gemini-helium", "Gemini Helium"),
        ("gemini", "gemini-4-neon", "Gemini 4 Neon"),
        ("gemini", "gemini-3.8-flash", "Gemini 3.8 Flash"),
        ("selfhosted", "openrouter/z-ai/glm-5.3-flash", "GLM 5.3 Flash"),
        ("selfhosted", "openrouter/qwen/qwen3-30b-a3b", "Qwen3 30B A3B"),
        ("selfhosted", "openrouter/google/gemma-4-9b:free", "Gemma 4 9B (free)"),
        ("selfhosted", "openrouter/moonshotai/kimi-k3-0905", "Kimi K3 0905"),
    ],
)
def test_model_names_are_the_ones_people_say(provider, model_id, name):
    from daimon.core.agent_model_names import model_name

    assert model_name(ModelRef(provider=provider, id=model_id)) == name


def test_catalog_order_ranks_families_by_price_then_newest_version() -> None:
    """Every picker shares one order: provider, strongest family first, newest version first."""
    from daimon.core.agent_model_names import catalog_order
    from mux.contracts.ids import ModelRef

    priced = {  # (provider, id): output price, fixed here so the rule is date-independent
        ("gemini", "gemini-4-hydrogen"): 7.5,
        ("anthropic", "claude-haiku-4-5"): 5.0,
        ("openai", "gpt-6-luna"): 0.5,
        ("anthropic", "claude-sonnet-4-20250514"): 15.0,
        ("anthropic", "claude-opus-4-7"): 25.0,
        ("openai", "gpt-6-astra"): 50.0,
        ("anthropic", "claude-opus-5-5-fast"): 40.0,
        ("anthropic", "claude-opus-5-5"): 20.0,
        ("anthropic", "claude-fable-5-2"): 40.0,
        ("openai", "gpt-6.2-astra"): 40.0,
        ("openai", "gpt-7-astra"): 60.0,
        ("openai", "gpt-6.2-sol"): 10.0,
        ("gemini", "gemini-4-argon"): 10.0,
        ("gemini", "gemini-3.8-flash"): 7.5,
        ("selfhosted", "qwen3-coder-480b"): 1.0,
        ("selfhosted", "mystery"): 0.0,
    }
    refs = [ModelRef.model_validate({"provider": p, "id": i}) for p, i in priced]
    unpriced = {"mystery"}
    ordered = catalog_order(
        refs,
        lambda ref: ref,
        lambda ref: None if ref.id in unpriced else priced[(ref.provider, ref.id)],
    )
    assert [ref.id for ref in ordered] == [
        "claude-fable-5-2",
        "claude-opus-5-5",
        "claude-opus-5-5-fast",
        "claude-opus-4-7",
        "claude-sonnet-4-20250514",
        "claude-haiku-4-5",
        "gpt-7-astra",
        "gpt-6.2-astra",
        "gpt-6-astra",
        "gpt-6.2-sol",
        "gpt-6-luna",
        "gemini-4-argon",
        "gemini-4-hydrogen",
        "gemini-3.8-flash",
        "qwen3-coder-480b",
        "mystery",
    ], "providers in PROVIDERS order, families by price, ties by newer model, newest version first"
