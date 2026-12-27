"""The self-hosted model catalog: refresh from a fake harness, staleness, isolation, the offer."""

from __future__ import annotations

import json
import uuid
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from typing import Any

import httpx
import pytest
from daimon.core import selfhosted_models
from daimon.core._models import SelfHostedEnvironmentRecord, TenantAccessPolicyRecord
from daimon.core.auxiliary_calls import AuxiliaryUnavailable
from daimon.core.config import Settings
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.selfhosted_models import (
    CATALOG_TTL,
    REFRESH_AFTER,
    SelfhostedSideCalls,
    catalog_row,
    default_model,
    load_model_offer,
    load_side_calls,
    load_turn_setup,
    open_side_calls,
    pickable_models,
    refresh_catalog,
    refresh_due_catalogs,
)
from daimon.core.stores import agent_backends, selfhosted_catalog
from daimon.core.stores.domain import HostRule, SelfHostedSetupRow
from daimon.core.turn.errors import AdmissionDenied
from daimon.testing.factories import make_tenant
from mux.contracts.errors import UnsupportedCapability
from mux.contracts.ids import Scope
from mux.drivers.selfhosted.wire import ModelEntry
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

NOW = datetime(2026, 12, 17, 12, tzinfo=UTC)
TOKEN_VAR = "DAIMON_SELFHOSTED__HARNESS_TOKEN_PRIMARY"
ENVIRON = {TOKEN_VAR: "harness-token"}
SCOPE = Scope.legacy_host_authorized(call_site="test")

# Rates cut from a public gateway model list, per million tokens.
ASTRA: dict[str, Any] = {
    "id": "openrouter/openai/gpt-6.3-astra",
    "provider": "openrouter",
    "name": "OpenAI: GPT-6.3 Astra",
    "context_window": 1050000,
    "input": ["text", "image", "hologram"],
    "supports": ["tools", "effort", "web_search"],
    "price": {
        "input": "8",
        "output": "40",
        "cache_read": "0.4",
        "cache_write": "10",
        "web_search": "0.01",
        "long_context": {
            "above_input_tokens": 272000,
            "input_multiplier": "2",
            "output_multiplier": "1.5",
        },
        "source": "reported",
        "as_of": "2026-12-17T11:00:00Z",
    },
}
FLASH: dict[str, Any] = {
    "id": "openrouter/mistralai/mistral-5-flash",
    "provider": "openrouter",
    "name": "Mistral: Mistral 5 Flash",
    "supports": ["tools"],
    "price": {
        "input": "0.105",
        "output": "0.3",
        "source": "reported",
        "as_of": "2026-12-17T11:00:00Z",
    },
}
LOCAL: dict[str, Any] = {
    "id": "local/qwen-coder",
    "provider": "local",
    "name": "Qwen Coder",
    "supports": ["tools"],
    "price": {"source": "free", "as_of": "2026-12-01T00:00:00Z"},
}


def _entry(base: dict[str, Any], **price: Any) -> dict[str, Any]:
    return {**base, "price": {**base["price"], **price}}


@pytest.mark.parametrize(
    ("entry", "reason"),
    [
        (ASTRA, None),
        (FLASH, None),
        (LOCAL, None),
        ({**FLASH, "id": "Open Router/flash"}, "id_invalid"),
        ({**FLASH, "id": "x" * 201}, "id_invalid"),
        ({**FLASH, "supports": ["effort"]}, "tools_unsupported"),
        ({**FLASH, "price": None}, "price_missing"),
        (_entry(FLASH, output=None), "price_missing"),
        (_entry(FLASH, input="1e6"), "rate_invalid"),
        (_entry(FLASH, as_of="2026-12-18T00:00:00Z"), "price_from_future"),
        (_entry(FLASH, source="table", input="0"), "table_rate_zero"),
        (_entry(LOCAL, request="0.001"), "free_with_rate"),
        (
            _entry(
                ASTRA, long_context={**ASTRA["price"]["long_context"], "above_input_tokens": 2**31}
            ),
            "long_context_invalid",
        ),
    ],
)
def test_a_listed_model_is_stored_only_when_it_can_be_priced_and_use_tools(
    entry: dict[str, Any], reason: str | None
) -> None:
    """Each skip rule refuses its case; good entries become rows."""
    tenant = uuid.uuid4()
    model = ModelEntry.model_validate(entry)
    if reason is None:
        row = catalog_row(model, tenant_id=tenant, environment_id="sh_env_a", now=NOW)
        assert row.model_id == entry["id"], "a good entry is stored under its own id"
        return
    with pytest.raises(ValueError, match=reason):
        catalog_row(model, tenant_id=tenant, environment_id="sh_env_a", now=NOW)


def test_skipped_catalog_entries_are_logged_once_with_a_count() -> None:
    """A long list with many unusable entries is one line, not one line each."""
    from daimon.core.selfhosted_models import catalog_rows
    from mux.drivers.selfhosted.wire import ModelsResponse
    from structlog.testing import capture_logs

    unusable = [{**FLASH, "id": f"openrouter/x/m{n}", "supports": []} for n in range(5)]
    listed = ModelsResponse.model_validate(
        {"models": [FLASH, *unusable], "fetched_at": "2026-12-17T12:00:00Z", "stale": False}
    )
    with capture_logs() as logged:
        rows = catalog_rows(listed, tenant_id=uuid.uuid4(), environment_id="e", now=NOW)
    assert list(rows) == [FLASH["id"]]
    said = [e for e in logged if e["log_level"] == "info"]
    assert [(e["event"], e["reasons"]) for e in said] == [
        ("selfhosted.catalog_items_skipped", {"tools_unsupported": 5})
    ]


def test_an_unpriced_cache_read_is_stored_at_the_input_rate() -> None:
    """A model with no cache-read rate is never billed below what a read can cost."""
    row = catalog_row(
        ModelEntry.model_validate(FLASH), tenant_id=uuid.uuid4(), environment_id="e", now=NOW
    )
    assert (row.price_cache_read, row.price_cache_write) == (Decimal("0.105"), None), (
        "cache reads fall back to the input rate; no cache-write stage is invented"
    )


class FakeHarness:
    """`GET /v0/models` for one origin; records what it was asked."""

    def __init__(
        self,
        models: list[dict[str, Any]],
        *,
        status: int = 200,
        stale: bool = False,
        hosts_pending: bool = False,
    ):
        self.models, self.status, self.stale = models, status, stale
        self.hosts_pending = hosts_pending
        self.requests: list[httpx.Request] = []

    def __call__(self, request: httpx.Request) -> httpx.Response:
        self.requests.append(request)
        if self.status != 200:
            return httpx.Response(self.status, json={"detail": "upstream failed"})
        body = {
            "models": self.models,
            "fetched_at": NOW.isoformat(),
            "stale": self.stale,
            "hosts_pending": self.hosts_pending,
        }
        return httpx.Response(200, content=json.dumps(body))

    def client(self) -> httpx.AsyncClient:
        return httpx.AsyncClient(transport=httpx.MockTransport(self))


async def selfhosted_setup(
    session: AsyncSession, *, origin: str = "https://harness.example"
) -> SelfHostedSetupRow:
    tenant = await make_tenant(session)
    environment_id = f"sh_env_{uuid.uuid4().hex[:8]}"
    session.add(
        SelfHostedEnvironmentRecord(
            id=environment_id,
            tenant_id=tenant.id,
            name="default",
            spec={
                "name": "default",
                "execution": "self_hosted",
                "native_config": {
                    "namespace": "selfhosted.environment",
                    "version": 1,
                    "value": {"harness_url": "https://harness.example/", "auth_ref": TOKEN_VAR},
                },
            },
        )
    )
    setup = SelfHostedSetupRow(
        tenant_id=tenant.id,
        environment_id=environment_id,
        agent_id="sh_agent_a",
        harness_origin=origin,
        auth_ref=TOKEN_VAR,
        default_model=FLASH["id"],
    )
    await selfhosted_catalog.upsert_setup(session, setup)
    await session.commit()
    return setup


async def _offered(session: AsyncSession, setup: SelfHostedSetupRow, now: datetime) -> list[str]:
    offer = await load_model_offer(session, setup.tenant_id, settings=None, now=now)
    return [] if offer.selfhosted is None else [m.id for m in offer.selfhosted.models]


async def test_one_refresh_serves_every_team_on_a_harness_and_no_other_harness(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    """The list is stored once per harness; another harness's row of the same id never
    offers here."""
    mine, peer = await selfhosted_setup(db_session), await selfhosted_setup(db_session)
    theirs = await selfhosted_setup(db_session, origin="https://theirs.example")
    other_row = catalog_row(
        ModelEntry.model_validate(_entry(ASTRA, input="0.01")),
        tenant_id=theirs.tenant_id,
        environment_id=theirs.environment_id,
        now=NOW,
    )
    async with db_session_factory() as session, session.begin():
        await selfhosted_catalog.replace_models(session, theirs, [other_row])
    harness = FakeHarness([ASTRA, FLASH, {**LOCAL, "supports": []}])
    async with harness.client() as http:
        stored = await refresh_catalog(
            db_session_factory, mine, http=http, environ=ENVIRON, now=NOW
        )

    assert stored == 2, "the model without tools is skipped"
    assert harness.requests[0].headers["Authorization"] == "Bearer harness-token", (
        "the harness is reached with the setup's token"
    )
    offer = await load_model_offer(db_session, mine.tenant_id, settings=None, now=NOW)
    assert offer.selfhosted is not None, "a setup with self-hosted enabled has an offer"
    astra = offer.selfhosted.get(ASTRA["id"])
    assert astra is not None and astra.price.input == Decimal(8), "my own price, not theirs"
    assert astra.input == frozenset({"text", "image"}), "unknown input kinds are dropped"
    assert (astra.price.max_priced_input_tokens, astra.price.long_context_multipliers) == (
        272000,
        (Decimal(2), Decimal("1.5")),
    ), "the size tier reaches the price"
    assert await _offered(db_session, theirs, NOW) == [ASTRA["id"]], "their catalog is untouched"
    assert await _offered(db_session, peer, NOW) == await _offered(db_session, mine, NOW) != []


async def test_a_list_whose_hosts_are_still_being_read_is_not_stored(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    """Stored, each model would read as one that no host can be chosen for until the next pass."""
    setup = await selfhosted_setup(db_session)
    for pending, expected in ((True, 0), (False, 1)):
        async with FakeHarness([FLASH], hosts_pending=pending).client() as http:
            stored = await refresh_catalog(
                db_session_factory, setup, http=http, environ=ENVIRON, now=NOW
            )
        assert stored == expected
        assert len(await selfhosted_catalog.load_models(db_session, setup)) == expected


async def test_models_are_offered_at_once_and_their_hosts_follow(
    db_session: AsyncSession, monkeypatch: pytest.MonkeyPatch
) -> None:
    """With nothing stored, a harness still reading hosts lists its models now. An agent held to
    hosts is refused while they are unknown, then runs once the harness has them."""
    setup = await selfhosted_setup(db_session)
    tenant = setup.tenant_id
    await agent_backends.put_revision(
        db_session,
        tenant_id=tenant,
        agent_id=derive_agent_uuid(tenant_id=tenant, ma_agent_id="sh_agent_a"),
        local=1,
        backend="selfhosted",
        digest="d",
        previous_local=None,
        agent_name="held",
        preview_digest="p",
        model=FLASH["id"],
        hosts=HostRule(no_retention=True),
    )
    await db_session.commit()
    harness = FakeHarness([FLASH], hosts_pending=True)
    client = httpx.AsyncClient

    def harness_client(**_: object) -> httpx.AsyncClient:
        return client(transport=httpx.MockTransport(harness))

    monkeypatch.setattr(httpx, "AsyncClient", harness_client)
    monkeypatch.setenv(TOKEN_VAR, "harness-token")
    monkeypatch.setattr(selfhosted_models, "_live", {})
    monkeypatch.setattr(selfhosted_models, "_LIVE_PENDING_FOR_S", 0.0)

    assert await _offered(db_session, setup, NOW) == [FLASH["id"]]
    with pytest.raises(AdmissionDenied) as refused:
        await load_turn_setup(
            db_session, tenant, FLASH["id"], agent_id="sh_agent_a", settings=None, now=NOW
        )
    assert refused.value.cause == "host_rule", "held to hosts, and nobody can say who runs it"

    harness.hosts_pending = False
    harness.models = [{**FLASH, "hosts": [{"slug": "none", "name": "None", "no_retention": True}]}]
    turn = await load_turn_setup(
        db_session, tenant, FLASH["id"], agent_id="sh_agent_a", settings=None, now=NOW
    )
    assert turn.hosts is not None and turn.hosts.only == ["none"]


@pytest.mark.parametrize(
    ("harness", "origin"),
    [
        (FakeHarness([FLASH], status=500), "https://harness.example"),
        (FakeHarness([FLASH], stale=True), "https://harness.example"),
        (FakeHarness([{"id": 1}]), "https://harness.example"),
        (FakeHarness([FLASH]), "https://elsewhere.example"),
    ],
    ids=["harness_error", "harness_stale", "malformed", "origin_mismatch"],
)
async def test_a_failed_refresh_keeps_the_previous_catalog(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    harness: FakeHarness,
    origin: str,
) -> None:
    """Nothing is written when the harness fails or cannot be trusted; old rows stay."""
    setup = await selfhosted_setup(db_session, origin=origin)
    row = catalog_row(
        ModelEntry.model_validate(ASTRA),
        tenant_id=setup.tenant_id,
        environment_id=setup.environment_id,
        now=NOW,
    )
    await selfhosted_catalog.replace_models(db_session, setup, [row])
    await db_session.commit()

    async with harness.client() as http:
        await refresh_due_catalogs(
            db_session_factory, http=http, environ=ENVIRON, now=NOW + REFRESH_AFTER * 2
        )

    assert await _offered(db_session, setup, NOW) == [ASTRA["id"]], "the old catalog remains"
    if origin != "https://harness.example":
        assert harness.requests == [], "a harness at another origin never gets the token"


async def test_rows_past_their_ttl_leave_the_offer_and_a_due_harness_is_asked_once(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    """A list is refreshed after REFRESH_AFTER, in one request however many teams use the
    harness, and stops offering after CATALOG_TTL."""
    setup, _peer = await selfhosted_setup(db_session), await selfhosted_setup(db_session)
    harness = FakeHarness([FLASH])
    async with harness.client() as http:
        for later, asked in ((timedelta(), 1), (REFRESH_AFTER, 1), (REFRESH_AFTER * 2, 2)):
            await refresh_due_catalogs(
                db_session_factory, http=http, environ=ENVIRON, now=NOW + later
            )
            assert len(harness.requests) == asked, f"requests after {later}"
    read = NOW + REFRESH_AFTER * 2
    assert await _offered(db_session, setup, read + CATALOG_TTL) == [FLASH["id"]], "fresh at TTL"
    assert await _offered(db_session, setup, read + CATALOG_TTL * 2) == [], "stale rows are hidden"


async def test_the_sweep_goes_on_past_a_failing_harness(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    """One harness's missing token does not stop another's refresh."""
    broken, working = await selfhosted_setup(db_session), await selfhosted_setup(db_session)
    await selfhosted_catalog.upsert_setup(
        db_session, broken.model_copy(update={"auth_ref": "DAIMON_SELFHOSTED__HARNESS_TOKEN_UNSET"})
    )
    await db_session.commit()
    async with FakeHarness([FLASH]).client() as http:
        await refresh_due_catalogs(db_session_factory, http=http, environ=ENVIRON, now=NOW)

    assert await _offered(db_session, broken, NOW) == [], (
        "a setup whose token is unset stores nothing"
    )
    assert await _offered(db_session, working, NOW) == [FLASH["id"]], "the next harness refreshes"


async def test_a_setup_naming_another_tenants_environment_is_refused(
    db_session: AsyncSession,
) -> None:
    from mux.errors import ScopeViolation

    mine, theirs = await selfhosted_setup(db_session), await selfhosted_setup(db_session)
    with pytest.raises(ScopeViolation):
        await selfhosted_catalog.upsert_setup(
            db_session, mine.model_copy(update={"environment_id": theirs.environment_id})
        )


async def test_the_offer_follows_the_model_list(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    """The admin's order, then name; the setup's default while it is offered."""
    setup = await selfhosted_setup(db_session)
    async with FakeHarness([ASTRA, FLASH, LOCAL]).client() as http:
        await refresh_catalog(db_session_factory, setup, http=http, environ=ENVIRON, now=NOW)

    offer = await load_model_offer(db_session, setup.tenant_id, settings=None, now=NOW)
    assert pickable_models(offer, "selfhosted") == (FLASH["id"], ASTRA["id"], LOCAL["id"]), (
        "no allowlist offers every model, by name"
    )
    assert default_model(offer, "selfhosted") == FLASH["id"], "the setup's default comes first"
    assert pickable_models(offer, "openai") == (), "a provider that isn't configured offers none"

    db_session.add(
        TenantAccessPolicyRecord(
            tenant_id=setup.tenant_id,
            policy={},
            selfhosted_models=["local/*", "openrouter/openai/*"],
        )
    )
    offer = await load_model_offer(db_session, setup.tenant_id, settings=None, now=NOW)
    assert pickable_models(offer, "selfhosted") == (LOCAL["id"], ASTRA["id"]), (
        "only allowed models, in allowlist order"
    )
    assert default_model(offer, "selfhosted") == LOCAL["id"], "a disallowed default falls back"


async def test_the_teams_default_model_leads_the_offer_whatever_its_name(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    setup = await selfhosted_setup(db_session)
    async with FakeHarness([ASTRA, FLASH, LOCAL]).client() as http:
        await refresh_catalog(db_session_factory, setup, http=http, environ=ENVIRON, now=NOW)
    await selfhosted_catalog.upsert_setup(
        db_session, setup.model_copy(update={"default_model": LOCAL["id"]})
    )

    offer = await load_model_offer(db_session, setup.tenant_id, settings=None, now=NOW)

    assert pickable_models(offer, "selfhosted") == (LOCAL["id"], FLASH["id"], ASTRA["id"])


async def test_a_turn_refuses_a_stale_or_missing_price(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    """A fresh row runs; a stale one has no price; a missing or disallowed one is gone."""
    setup = await selfhosted_setup(db_session)
    async with FakeHarness([ASTRA, FLASH]).client() as http:
        await refresh_catalog(db_session_factory, setup, http=http, environ=ENVIRON, now=NOW)
    tenant = setup.tenant_id

    turn = await load_turn_setup(
        db_session, tenant, FLASH["id"], agent_id=None, settings=None, now=NOW
    )
    assert (turn.setup, turn.model.id) == (setup, FLASH["id"]), "a fresh row runs"
    stale = await _offered(db_session, setup, NOW + CATALOG_TTL * 2)
    assert stale == [], "a stale row leaves the offer"
    with pytest.raises(AdmissionDenied) as refused:
        await load_turn_setup(
            db_session, tenant, FLASH["id"], agent_id=None, settings=None, now=NOW + CATALOG_TTL * 2
        )
    assert refused.value.reason == "provider_price_unavailable", "a stale row has no price"
    db_session.add(
        TenantAccessPolicyRecord(tenant_id=tenant, policy={}, selfhosted_models=[ASTRA["id"]])
    )
    for missing in ("openrouter/unknown", FLASH["id"]):
        with pytest.raises(AdmissionDenied) as refused:
            await load_turn_setup(
                db_session, tenant, missing, agent_id=None, settings=None, now=NOW
            )
        assert refused.value.cause == "model_unavailable", f"{missing} is not offered"
    off = Settings(
        database={"url": "postgresql+asyncpg://localhost/unused"},
        features={"selfhosted_harness": "off"},
    )
    for tenant_id, settings in ((tenant, off), ((await make_tenant(db_session)).id, None)):
        with pytest.raises(AdmissionDenied) as refused:
            await load_turn_setup(
                db_session, tenant_id, ASTRA["id"], agent_id=None, settings=settings, now=NOW
            )
        assert refused.value.cause == "provider_not_configured", "no harness, no turn"
        assert refused.value.provider == "selfhosted", "the refusal says which provider"


async def test_a_reader_without_settings_obeys_the_harness_switch(
    db_session: AsyncSession, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A conversation's effort choices read the switch from the process env: off, none."""
    from daimon.core.features.deployment import env_features
    from daimon.core.thread_models import thread_efforts

    setup = await selfhosted_setup(db_session)
    row = catalog_row(
        ModelEntry.model_validate(_entry(ASTRA)),
        tenant_id=setup.tenant_id,
        environment_id=setup.environment_id,
        now=datetime.now(UTC),
    )
    await selfhosted_catalog.replace_models(db_session, setup, [row])
    await db_session.commit()
    efforts = await thread_efforts(db_session, setup.tenant_id, "selfhosted", ASTRA["id"])
    assert efforts == ("low", "medium", "high"), "the model takes an effort"
    monkeypatch.setenv("DAIMON_FEATURES__SELFHOSTED_HARNESS", "off")
    env_features.cache_clear()
    try:
        efforts = await thread_efforts(db_session, setup.tenant_id, "selfhosted", ASTRA["id"])
    finally:
        monkeypatch.delenv("DAIMON_FEATURES__SELFHOSTED_HARNESS")
        env_features.cache_clear()
    assert efforts == (), "switched off, the harness offers nothing"


async def test_a_keyless_tenant_with_a_setup_defaults_to_its_selfhosted_model(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """No provider key: a setup turns self-hosted on in its tenant and puts new agents on its
    default model; a tenant without one is refused, never given another's."""
    from daimon.core.defaults.owned import NoKeyedProvider, keyless_model
    from daimon.core.provider_keys import DEFAULT_KEY_ENV
    from daimon.core.stores.access_policy import load_backend_policy
    from mux.contracts.ids import ModelRef

    for env in DEFAULT_KEY_ENV.values():
        monkeypatch.delenv(env, raising=False)
    setup = await selfhosted_setup(db_session)
    bare = await make_tenant(db_session)
    await db_session.commit()
    async with FakeHarness([ASTRA, FLASH]).client() as http:
        await refresh_catalog(
            db_session_factory, setup, http=http, environ=ENVIRON, now=datetime.now(UTC)
        )

    mine = await load_backend_policy(db_session, tenant_id=setup.tenant_id)
    theirs = await load_backend_policy(db_session, tenant_id=bare.id)
    assert mine.providers == ("anthropic", "selfhosted"), "the setup enables it"
    assert theirs.providers == ("anthropic",), "no setup, no self-hosted"
    assert await keyless_model(db_session_factory, setup.tenant_id) == ModelRef(
        provider="selfhosted", id=FLASH["id"]
    ), "new agents get the setup's default"
    with pytest.raises(NoKeyedProvider):
        await keyless_model(db_session_factory, bare.id)


async def test_side_calls_use_the_tenants_own_setup_harness_and_price(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    """The side-call model, else the default, at the tenant's own frozen price and harness."""
    mine, theirs = (
        await selfhosted_setup(db_session),
        await selfhosted_setup(db_session, origin="https://theirs.example"),
    )
    bare = await make_tenant(db_session)
    await db_session.commit()
    async with FakeHarness([ASTRA, FLASH]).client() as http:
        await refresh_catalog(db_session_factory, mine, http=http, environ=ENVIRON, now=NOW)
    cheap = catalog_row(
        ModelEntry.model_validate(_entry(ASTRA, input="0.01")),
        tenant_id=theirs.tenant_id,
        environment_id=theirs.environment_id,
        now=NOW,
    )
    await selfhosted_catalog.replace_models(db_session, theirs, [cheap])
    await db_session.commit()
    seen: list[httpx.Request] = []

    def harness(request: httpx.Request) -> httpx.Response:
        seen.append(request)
        return httpx.Response(200, json={"protocol": "daimon-harness/0", "version": "t"})

    async def side_calls(tenant_id: uuid.UUID) -> SelfhostedSideCalls | None:
        async with httpx.AsyncClient(transport=httpx.MockTransport(harness)) as http:
            calls = await load_side_calls(
                db_session_factory,
                tenant_id,
                agent_id=None,
                settings=None,
                http=http,
                now=NOW,
                environ=ENVIRON,
            )
            if calls is not None:
                with pytest.raises(UnsupportedCapability):
                    await calls.completions.complete(SCOPE, calls.price.model, "", "hi", 8)
            return calls

    default = await side_calls(mine.tenant_id)
    assert default is not None and default.price.model == FLASH["id"], "no side model: default"
    assert seen[0].url.host == "harness.example", "its own harness, with its own token"
    assert seen[0].headers["Authorization"] == "Bearer harness-token"
    await selfhosted_catalog.upsert_setup(
        db_session, mine.model_copy(update={"side_call_model": ASTRA["id"]})
    )
    await db_session.commit()
    chosen = await side_calls(mine.tenant_id)
    assert chosen is not None and chosen.price.model == ASTRA["id"]
    assert chosen.price.input == Decimal(8), "my price, not another tenant's for the same id"
    await selfhosted_catalog.upsert_setup(
        db_session, mine.model_copy(update={"side_call_model": "openrouter/unknown"})
    )
    await db_session.commit()
    assert await side_calls(mine.tenant_id) is None, "a side model not offered: no side calls"
    assert await side_calls(bare.id) is None, "no setup, no side calls"


async def test_a_held_agents_side_calls_go_to_its_hosts_or_nowhere(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    """Priced at the host they run on, never sent by a harness or a provider that can't hold
    them, and not made when no allowed host runs the side-call model."""
    setup = await selfhosted_setup(db_session)
    tenant = setup.tenant_id
    await agent_backends.put_revision(
        db_session,
        tenant_id=tenant,
        agent_id=derive_agent_uuid(tenant_id=tenant, ma_agent_id="sh_agent_a"),
        local=1,
        backend="selfhosted",
        digest="d",
        previous_local=None,
        agent_name="held",
        preview_digest="p",
        model=FLASH["id"],
        hosts=HostRule(no_retention=True),
    )
    await db_session.commit()

    def health(_: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json={"protocol": "daimon-harness/0", "version": "t"})

    async def side_calls(*hosts: dict[str, object]) -> SelfhostedSideCalls | None:
        async with FakeHarness([{**FLASH, "hosts": list(hosts)}]).client() as http:
            await refresh_catalog(db_session_factory, setup, http=http, environ=ENVIRON, now=NOW)
        async with httpx.AsyncClient(transport=httpx.MockTransport(health)) as http:
            calls = await load_side_calls(
                *(db_session_factory, tenant),
                agent_id="sh_agent_a",
                settings=None,
                http=http,
                now=NOW,
                environ=ENVIRON,
            )
            if calls is not None:
                with pytest.raises(UnsupportedCapability, match="hosts"):
                    await calls.completions.complete(SCOPE, FLASH["id"], "", "hi", 8)
            return calls

    keeps = {"slug": "keeps", "name": "Keeps"}
    private = {"slug": "none", "name": "None", "no_retention": True, "output_multiplier": "2"}
    held = await side_calls(keeps, private)
    assert held is not None and held.price.output == Decimal(FLASH["price"]["output"]) * 2
    assert await side_calls(keeps) is None, "no allowed host runs it"
    with pytest.raises(AuxiliaryUnavailable):
        async with open_side_calls(
            db_session_factory, tenant, None, agent_id="sh_agent_a", settings=None
        ):
            pass
