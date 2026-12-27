"""list_models answers "what models can I use / what does luna cost?" (friction #30)."""

import uuid
from datetime import UTC, date, datetime
from decimal import Decimal

import pytest
from daimon.adapters.mcp.tools.models import _list_models_impl
from daimon.core.agent_model_names import resolve_model
from daimon.core.pricing import ProviderPrice
from daimon.core.selfhosted_models import ModelOffer, OfferedModel, SelfhostedOffer
from daimon.core.stores.domain import SelfHostedSetupRow, TenantBackendPolicy
from mux.contracts.ids import ModelRef


def _models(offer, **kwargs):
    return _list_models_impl(offer, **kwargs)["models"]


def _offer(*enabled):
    policy = TenantBackendPolicy(tenant_id=uuid.uuid4(), revision="1", enabled_backends=enabled)
    return ModelOffer(policy=policy, selfhosted=None)


def test_list_models_names_every_enabled_model_with_its_price_and_every_name_resolves():
    listed = _models(_offer("anthropic", "openai", "gemini"), limit=100)
    by_id = {row["id"]: row for row in listed}
    assert by_id["gpt-6-luna"]["name"] == "GPT-6 Luna" and "$" in str(by_id["gpt-6-luna"]["price"])
    for model_id in ("claude-opus-5-5", "gpt-6-astra", "gemini-4-carbon"):
        assert model_id in by_id
    assert "gemini-4-argon" not in by_id, "Google retired it"
    # The fast preset is a local key, not a model an agent or worker is set to by id.
    assert "claude-opus-5-5-fast" not in by_id
    for row in by_id.values():
        model = ModelRef(provider=row["provider"], id=row["id"])  # type: ignore[arg-type]
        assert resolve_model(str(row["name"])) == model


@pytest.mark.parametrize(
    ("enabled", "providers"),
    [
        (("anthropic",), {"anthropic"}),
        (("anthropic", "openai"), {"anthropic", "openai"}),
        (("anthropic", "gemini"), {"anthropic", "gemini"}),
    ],
)
def test_list_models_lists_only_the_tenants_enabled_providers(enabled, providers):
    listed = _models(_offer(*enabled), limit=100)
    assert {row["provider"] for row in listed} == providers


def test_list_models_lists_the_gateway_models_its_harness_offers_with_their_price():
    tenant_id = uuid.uuid4()
    setup = SelfHostedSetupRow(
        tenant_id=tenant_id,
        environment_id="sh_env_a",
        agent_id="sh_agent_a",
        harness_origin="https://harness.example",
        auth_ref="TOKEN",
        default_model="gw/flash",
    )
    flash = OfferedModel(
        id="gw/flash",
        name="Flash",
        provider="gateway",
        context_window=None,
        max_output_tokens=None,
        input=frozenset({"text"}),
        supports=frozenset({"tools"}),
        price=ProviderPrice(
            provider="selfhosted",
            model="gw/flash",
            checked_on=date(2026, 12, 17),
            input=Decimal(1),
            output=Decimal(2),
            cache_read=Decimal(0),
        ),
        request_usd=Decimal(0),
        price_source="reported",
        fetched_at=datetime(2026, 12, 17, tzinfo=UTC),
    )
    policy = TenantBackendPolicy(
        tenant_id=tenant_id, revision="1", enabled_backends=("anthropic", "selfhosted")
    )

    listed = _models(ModelOffer(policy, SelfhostedOffer(setup, (flash,))), limit=100)

    rows = [row for row in listed if row["provider"] == "selfhosted"]
    assert rows == [
        {
            "name": "Flash",
            "id": "gw/flash",
            "provider": "selfhosted",
            "price": "~$1 input / $2 output per million tokens",
        }
    ]


def test_list_models_narrows_by_query_and_says_how_many_more_it_left_out():
    offer = _offer("anthropic", "openai", "gemini")
    everything = _list_models_impl(offer, limit=100)
    total = len(everything["models"])
    assert total > 3 and everything["more"] == 0

    cut = _list_models_impl(offer, limit=3)
    assert len(cut["models"]) == 3 and cut["more"] == total - 3
    assert _list_models_impl(offer)["more"] == max(total - 25, 0)

    luna = _list_models_impl(offer, query="LUNA")
    assert [row["id"] for row in luna["models"]] == ["gpt-6-luna"] and luna["more"] == 0
