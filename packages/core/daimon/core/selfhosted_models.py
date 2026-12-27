"""The models a tenant's harness offers: catalog refresh, staleness and the offer.

The scheduler refreshes each harness's list from its `GET /v0/models`
(`refresh_due_catalogs`), once for every team on it; a reader that finds no fresh list asks
the harness itself (`_catalog`). A model is offered when its row is fresh and the admin
allowlist matches it; price and the `tools` feature are checked when the row is read off
the wire. Every pick and turn reads the same offer (`load_model_offer`), so what is listed
is what is admitted.
"""

from __future__ import annotations

import os
import re
import time
import uuid
from collections.abc import AsyncIterator, Iterable, Mapping, Sequence
from contextlib import asynccontextmanager
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from decimal import Decimal

import httpx
import structlog
from daimon.core.auxiliary_calls import AuxiliaryUnavailable
from daimon.core.channel_backend import AgentBackendRefused
from daimon.core.config import Settings
from daimon.core.errors import DaimonError
from daimon.core.model_hosts import agent_host_rule, hold_model
from daimon.core.pricing import ProviderPrice, WebSearchPrice
from daimon.core.selfhosted_setup import (
    DEPLOYMENT_TEAM,
    TOKEN_PREFIX,
    deployment_setup,
    harness_on,
    harness_origin,
    note_harness_read,
)
from daimon.core.stores import selfhosted_catalog
from daimon.core.stores.access_policy import load_backend_policy
from daimon.core.stores.domain import (
    ModelHost,
    PriceSource,
    SelfHostedModelRow,
    SelfHostedSetupRow,
    TenantBackendPolicy,
)
from daimon.core.turn.errors import AdmissionDenied
from mux.contracts.completions import Completions
from mux.contracts.ids import Provider
from mux.contracts.profile import Effort
from mux.drivers.selfhosted import DirectTransport, HarnessConfig, SelfHostedCompletions, wire
from mux.drivers.selfhosted.wire import HealthResponse, ModelEntry, ModelsResponse
from mux.errors import CERTIFICATE_UNVERIFIED, ProviderError
from mux.profiles import selectable_models, valid_model_id
from mux.profiles.selfhosted import LOOP
from pydantic import ValidationError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

log = structlog.get_logger(__name__)

REFRESH_AFTER = timedelta(minutes=15)
CATALOG_TTL = timedelta(hours=6)
"""A row older than this is not offered: its price may no longer hold."""

_SELFHOSTED: Provider = LOOP.provider
_INPUT_KINDS = frozenset({"text", "image", "file", "audio", "video"})
_INT_MAX = 2**31 - 1
_MAX_PATTERNS = 200
_MAX_RATE = Decimal(10**6)
_SIDE_CALL_TIMEOUT_S = 30.0
_LIVE_READ_TIMEOUT_S = 5.0
_LIVE_READ_FOR_S = 60.0
"""How long a process keeps the answer it asked the harness for itself, a failure too."""
_LIVE_PENDING_FOR_S = 5.0
"""The same for a list whose hosts the harness is still reading."""

_SUGGESTED_DEFAULTS = (
    r"/gpt-(\d+)(?:\.(\d+))?-mini$",
    r"/claude-haiku-(\d+)(?:\.(\d+))?$",
    r"/gemini-(\d+)(?:\.(\d+))?-flash$",
)
"""Capable models at a low price, for an operator who named no default."""


class CatalogRefreshFailed(DaimonError):
    """A refresh stored nothing; the catalog's rows age out at `CATALOG_TTL`."""

    def __init__(self, reason: str) -> None:
        super().__init__(reason)
        self.reason = reason


def _rate(value: str | None) -> Decimal | None:
    """The wire checked the string; an absurd rate would overflow the column."""
    if value is None:
        return None
    rate = Decimal(value)
    if rate >= _MAX_RATE:
        raise ValueError("rate_invalid")
    return rate


def _count(value: int | None) -> int | None:
    return value if value is not None and 0 < value <= _INT_MAX else None


def catalog_row(
    entry: ModelEntry, *, tenant_id: uuid.UUID, environment_id: str, now: datetime
) -> SelfHostedModelRow:
    """The stored row for one listed model; `ValueError(reason)` when it cannot be offered."""
    price = entry.price
    if not valid_model_id(entry.id):
        raise ValueError("id_invalid")
    if "tools" not in entry.supports:
        raise ValueError("tools_unsupported")
    if price is None:
        raise ValueError("price_missing")
    as_of = price.as_of.astimezone(UTC)
    if as_of.date() > now.astimezone(UTC).date():
        raise ValueError("price_from_future")
    input_rate, output_rate = _rate(price.input), _rate(price.output)
    cache_read, cache_write = _rate(price.cache_read), _rate(price.cache_write)
    web_search, request = _rate(price.web_search), _rate(price.request)
    if price.source == "free":
        if any((input_rate, output_rate, cache_read, cache_write, web_search, request)):
            raise ValueError("free_with_rate")
        input_rate = output_rate = Decimal(0)
    elif input_rate is None or output_rate is None:
        raise ValueError("price_missing")
    elif price.source == "table" and not (input_rate and output_rate):
        raise ValueError("table_rate_zero")
    above = multipliers = None
    if price.long_context is not None:
        multipliers = (
            _rate(price.long_context.input_multiplier),
            _rate(price.long_context.output_multiplier),
        )
        above = price.long_context.above_input_tokens
        if above > _INT_MAX:
            raise ValueError("long_context_invalid")
    return SelfHostedModelRow(
        tenant_id=tenant_id,
        environment_id=environment_id,
        model_id=entry.id,
        name=entry.name or entry.id,
        provider=entry.provider,
        context_window=_count(entry.context_window),
        max_output_tokens=_count(entry.max_output_tokens),
        input=tuple(kind for kind in dict.fromkeys(entry.input) if kind in _INPUT_KINDS),
        supports=tuple(dict.fromkeys(entry.supports)),
        price_input=input_rate,
        price_output=output_rate,
        # An unpriced cache read bills as uncached input: never below what it can cost.
        price_cache_read=input_rate if cache_read is None else cache_read,
        price_cache_write=cache_write,
        price_web_search=web_search,
        price_request=request or Decimal(0),
        long_context_above_tokens=above,
        long_context_input_multiplier=multipliers[0] if multipliers else None,
        long_context_output_multiplier=multipliers[1] if multipliers else None,
        price_source=price.source,
        price_as_of=as_of.date(),
        fetched_at=now,
        hosts=None
        if entry.hosts is None
        else tuple(ModelHost.model_validate(host.model_dump()) for host in entry.hosts),
    )


def harness_matches(config: HarnessConfig, setup: SelfHostedSetupRow) -> bool:
    """The record reaches the setup's own origin with the setup's own token variable."""
    return (
        config.transport == "direct"
        and config.auth_mode == "bearer_env"
        and not config.session_pool
        and harness_origin(config.harness_url) == setup.harness_origin
        and config.auth_ref == setup.auth_ref
        and setup.auth_ref.startswith(TOKEN_PREFIX)
    )


async def harness_transport(
    sessions: async_sessionmaker[AsyncSession],
    setup: SelfHostedSetupRow,
    http: httpx.AsyncClient,
    environ: Mapping[str, str],
) -> DirectTransport:
    """The setup's harness, reached only at its own origin with its own token variable."""
    async with sessions() as session:
        return await _transport(session, setup, http, environ)


async def _transport(
    session: AsyncSession,
    setup: SelfHostedSetupRow,
    http: httpx.AsyncClient,
    environ: Mapping[str, str],
) -> DirectTransport:
    try:
        config = await selfhosted_catalog.get_harness_config(
            session, tenant_id=setup.tenant_id, environment_id=setup.environment_id
        )
    except ValidationError:
        raise CatalogRefreshFailed("environment_invalid") from None
    if config is None:
        raise CatalogRefreshFailed("environment_missing")
    if not harness_matches(config, setup):
        raise CatalogRefreshFailed("harness_auth_refused")
    token = environ.get(setup.auth_ref, "")
    if not token.strip():
        raise CatalogRefreshFailed("harness_token_unset")
    try:
        return DirectTransport(
            http, base_url=config.harness_url, token=token, plain_http=config.allow_insecure_http
        )
    except ValueError:
        raise CatalogRefreshFailed("harness_auth_refused") from None


def harness_failed(error: ProviderError) -> CatalogRefreshFailed:
    """The refusal naming why the harness did not answer."""
    certificate = error.native_code == CERTIFICATE_UNVERIFIED
    return CatalogRefreshFailed(
        CERTIFICATE_UNVERIFIED if certificate else f"harness_{error.category}"
    )


async def read_health(transport: DirectTransport) -> HealthResponse:
    """The harness's health answer; `CatalogRefreshFailed` when it is not a harness we can use."""
    try:
        return HealthResponse.model_validate(
            await transport.request_sessionless("GET", "/v0/healthz")
        )
    except ProviderError as error:
        raise harness_failed(error) from error
    except ValidationError:
        raise CatalogRefreshFailed("health_malformed") from None


async def read_models(transport: DirectTransport) -> ModelsResponse:
    """The harness's current model list; `CatalogRefreshFailed` when it cannot serve a fresh one."""
    try:
        listed = ModelsResponse.model_validate(
            await transport.request_sessionless("GET", "/v0/models")
        )
    except ProviderError as error:
        raise harness_failed(error) from error
    except ValidationError:
        raise CatalogRefreshFailed("models_malformed") from None
    if listed.stale:
        raise CatalogRefreshFailed("models_stale")
    return listed


def catalog_rows(
    listed: ModelsResponse, *, tenant_id: uuid.UUID, environment_id: str, now: datetime
) -> dict[str, SelfHostedModelRow]:
    """The rows to store for a model list, by id; the entries that cannot be offered are
    logged once, as a count by reason."""
    rows: dict[str, SelfHostedModelRow] = {}
    skipped: dict[str, int] = {}
    for entry in listed.models:
        try:
            if entry.id in rows:
                raise ValueError("id_repeated")
            rows[entry.id] = catalog_row(
                entry, tenant_id=tenant_id, environment_id=environment_id, now=now
            )
        except ValueError as skipped_for:
            reason = str(skipped_for)
            skipped[reason] = skipped.get(reason, 0) + 1
            log.debug(
                "selfhosted.catalog_item_skipped",
                tenant_id=str(tenant_id),
                model_id=entry.id[:200],
                reason=reason,
            )
    if skipped:
        log.info("selfhosted.catalog_items_skipped", tenant_id=str(tenant_id), reasons=skipped)
    return rows


async def refresh_catalog(
    sessions: async_sessionmaker[AsyncSession],
    setup: SelfHostedSetupRow,
    *,
    http: httpx.AsyncClient,
    environ: Mapping[str, str],
    now: datetime,
) -> int:
    """Replace the list of the setup's harness with its current one; the rows stored.

    Raises `CatalogRefreshFailed`, having written nothing, when the harness cannot be
    reached safely, fails, or serves a list it could not refresh itself.
    """
    transport = await harness_transport(sessions, setup, http, environ)
    listed = await read_models(transport)
    if listed.hosts_pending:
        # Stored now, every model would read as one nobody can hold to hosts, until the next pass.
        return 0
    rows = catalog_rows(
        listed,
        tenant_id=setup.tenant_id,
        environment_id=setup.environment_id,
        now=now,
    )
    async with sessions() as session, session.begin():
        await selfhosted_catalog.replace_models(session, setup, list(rows.values()))
    return len(rows)


async def refresh_due_catalogs(
    sessions: async_sessionmaker[AsyncSession],
    *,
    http: httpx.AsyncClient,
    environ: Mapping[str, str],
    now: datetime,
) -> None:
    """Refresh each harness whose list is older than `REFRESH_AFTER`, one at a time and once
    for all its teams.

    One harness's failure is logged and never stops the others.
    """
    async with sessions() as session:
        own = await selfhosted_catalog.list_own_setups(session)
        shared = deployment_setup(DEPLOYMENT_TEAM) if harness_on(None) else None
        harnesses: dict[tuple[str, str], list[SelfHostedSetupRow]] = {}
        for setup in ([shared] if shared else []) + own:
            harnesses.setdefault((setup.harness_origin, setup.auth_ref), []).append(setup)
        due: list[list[SelfHostedSetupRow]] = []
        for setups in harnesses.values():
            fetched = await selfhosted_catalog.last_fetched(session, setups[0])
            if fetched is None or fetched < now - REFRESH_AFTER:
                due.append(setups)
            elif setups[0] is shared:
                note_harness_read("ok")
    for setups in due:
        failure = None
        for setup in setups:
            try:
                stored = await refresh_catalog(sessions, setup, http=http, environ=environ, now=now)
            except CatalogRefreshFailed as failed:
                failure = failed.reason
                if failure.startswith("environment_"):
                    continue  # that team's record is broken, not the harness
            else:
                failure = None
                log.info("selfhosted.catalog_refreshed", teams=len(setups), models=stored)
            break
        if failure is not None:
            log.warning("selfhosted.catalog_refresh_failed", teams=len(setups), reason=failure)
        if setups[0] is shared:
            note_harness_read(failure or "ok")


_live: dict[tuple[str, str], tuple[float, list[SelfHostedModelRow]]] = {}
"""By harness: when the answer it gave stops serving, and the models it listed."""


async def _catalog(
    session: AsyncSession, setup: SelfHostedSetupRow, now: datetime
) -> list[SelfHostedModelRow]:
    """The harness's list: the stored one, or, with none fresh, the harness's own answer, so
    nobody waits for the first refresh. Failing that, what is stored."""
    rows = await selfhosted_catalog.load_models(session, setup)
    if any(offered(row, None, now) for row in rows):
        return rows
    key = (setup.harness_origin, setup.auth_ref)
    asked = _live.get(key)
    if asked is None or time.monotonic() >= asked[0]:
        live: list[SelfHostedModelRow] = []
        keep = _LIVE_READ_FOR_S
        try:
            async with httpx.AsyncClient(timeout=_LIVE_READ_TIMEOUT_S) as http:
                transport = await _transport(session, setup, http, os.environ)
                listed = await read_models(transport)
            if listed.hosts_pending:
                keep = _LIVE_PENDING_FOR_S  # the models now; their hosts as soon as it has them
            live = list(
                catalog_rows(
                    listed,
                    tenant_id=setup.tenant_id,
                    environment_id=setup.environment_id,
                    now=now,
                ).values()
            )
        except CatalogRefreshFailed as failed:
            log.warning("selfhosted.catalog_refresh_failed", teams=1, reason=failed.reason)
        asked = _live[key] = (time.monotonic() + keep, live)
    stamp = {"tenant_id": setup.tenant_id, "environment_id": setup.environment_id}
    return [row.model_copy(update=stamp) for row in asked[1]] or rows


@dataclass(frozen=True, slots=True)
class OfferedModel:
    id: str
    name: str
    provider: str
    """The harness's provider id, used to group models."""
    context_window: int | None
    max_output_tokens: int | None
    input: frozenset[str]
    supports: frozenset[str]
    price: ProviderPrice
    request_usd: Decimal
    price_source: PriceSource
    fetched_at: datetime
    hosts: tuple[ModelHost, ...] | None = None
    """Who runs it; None when the harness can't say or can't hold a request to them."""

    @property
    def searches_web(self) -> bool:
        """It lists web search and prices it, as `ModelAbilities` reads it for a turn."""
        return "web_search" in self.supports and self.price.web_search is not None


@dataclass(frozen=True, slots=True)
class SelfhostedOffer:
    setup: SelfHostedSetupRow
    models: tuple[OfferedModel, ...]
    """The team's default model first, then in allowlist order, then by name."""

    def get(self, model_id: str) -> OfferedModel | None:
        return next((model for model in self.models if model.id == model_id), None)


@dataclass(frozen=True, slots=True)
class ModelOffer:
    policy: TenantBackendPolicy
    selfhosted: SelfhostedOffer | None
    """None: no harness, or self-hosted models are switched off."""


def _match(patterns: tuple[str, ...] | None, model_id: str) -> int | None:
    """The first allowlist glob (`*` only, case-sensitive) matching `model_id`, or None.

    No allowlist matches every model at 0."""
    if patterns is None:
        return 0
    for index, pattern in enumerate(patterns):
        if re.fullmatch(".*".join(map(re.escape, pattern.split("*"))), model_id, re.DOTALL):
            return index
    return None


def allows(patterns: tuple[str, ...] | None, model_id: str) -> bool:
    """Whether an admin's model list (None: every model) names `model_id`."""
    return _match(patterns, model_id) is not None


def allowlist_patterns(patterns: Iterable[str] | None) -> tuple[str, ...] | None:
    """An admin's model list as stored: trimmed, each a model id with `*` for any part, no
    repeats; None offers every model. An empty list, or anything else, is refused."""
    if patterns is None:
        return None
    listed = tuple(dict.fromkeys(p.strip() for p in patterns if p.strip()))
    if not listed:
        raise AgentBackendRefused("model_list_empty")
    if "all" in listed:
        # Only the plain choice offers every model; a pattern "all" names a model called that.
        raise AgentBackendRefused("model_list_all")
    if not all(valid_model_id(p.replace("*", "x")) for p in listed) or len(listed) > _MAX_PATTERNS:
        raise AgentBackendRefused("model_list_invalid")
    return listed


def offered(row: SelfHostedModelRow, patterns: tuple[str, ...] | None, now: datetime) -> bool:
    """Fresh and allowed; price and `tools` were checked when the row was stored."""
    return now - row.fetched_at <= CATALOG_TTL and _match(patterns, row.model_id) is not None


def _offered_model(row: SelfHostedModelRow) -> OfferedModel:
    above = row.long_context_above_tokens
    multipliers = (row.long_context_input_multiplier, row.long_context_output_multiplier)
    return OfferedModel(
        id=row.model_id,
        name=row.name,
        provider=row.provider,
        context_window=row.context_window,
        max_output_tokens=row.max_output_tokens,
        input=frozenset(row.input),
        supports=frozenset(row.supports),
        price=ProviderPrice(
            provider=_SELFHOSTED,
            model=row.model_id,
            checked_on=row.price_as_of,
            input=row.price_input,
            output=row.price_output,
            cache_read=row.price_cache_read,
            cache_write=row.price_cache_write,
            max_priced_input_tokens=above,
            long_context_multipliers=(
                (multipliers[0], multipliers[1])
                if above is not None and multipliers[0] is not None and multipliers[1] is not None
                else None
            ),
            web_search=None
            if row.price_web_search is None
            else WebSearchPrice(usd=row.price_web_search),
        ),
        request_usd=row.price_request,
        price_source=row.price_source,
        fetched_at=row.fetched_at,
        hosts=row.hosts,
    )


def _suggested(rows: Sequence[SelfHostedModelRow]) -> str:
    """The default where nobody set one: the newest version of the first suggestion offered,
    else the first model by name."""
    for pattern in _SUGGESTED_DEFAULTS:
        named = [
            (tuple(int(part or 0) for part in found.groups()), row.model_id)
            for row in rows
            if (found := re.search(pattern, row.model_id))
        ]
        if named:
            return max(named)[1]
    return min(rows, key=lambda row: (row.name.casefold(), row.model_id)).model_id


async def load_model_offer(
    session: AsyncSession, tenant_id: uuid.UUID, *, settings: Settings | None, now: datetime
) -> ModelOffer:
    """What this tenant may pick and run now."""
    policy = await load_backend_policy(session, tenant_id=tenant_id)
    setup = await selfhosted_catalog.get_setup(session, tenant_id=tenant_id)
    if setup is None or not harness_on(settings):
        return ModelOffer(policy=policy, selfhosted=None)
    patterns = policy.selfhosted_models
    fresh = [row for row in await _catalog(session, setup, now) if offered(row, patterns, now)]
    if not setup.default_model and fresh:
        setup = setup.model_copy(update={"default_model": _suggested(fresh)})
    kept = sorted(
        fresh,
        key=lambda row: (
            row.model_id != setup.default_model,
            _match(patterns, row.model_id),
            row.name.casefold(),
            row.model_id,
        ),
    )
    return ModelOffer(
        policy=policy,
        selfhosted=SelfhostedOffer(setup=setup, models=tuple(map(_offered_model, kept))),
    )


async def load_catalog(
    session: AsyncSession, tenant_id: uuid.UUID, *, settings: Settings | None, now: datetime
) -> tuple[SelfHostedModelRow, ...]:
    """Every fresh model the tenant's harness lists, the allowlist aside, by name: what an
    admin chooses from. Empty where the tenant has no self-hosted models to choose."""
    setup = await selfhosted_catalog.get_setup(session, tenant_id=tenant_id)
    if setup is None or not harness_on(settings):
        return ()
    fresh = (row for row in await _catalog(session, setup, now) if offered(row, None, now))
    return tuple(sorted(fresh, key=lambda row: (row.name.casefold(), row.model_id)))


@dataclass(frozen=True, slots=True)
class SelfhostedTurnSetup:
    """What a self-hosted turn runs on, read once as it is prepared."""

    setup: SelfHostedSetupRow
    model: OfferedModel
    hosts: wire.HostRule | None = None
    """What every request of the turn is held to; None for any host."""


async def load_turn_setup(
    session: AsyncSession,
    tenant_id: uuid.UUID,
    model_id: str,
    *,
    agent_id: str | None,
    settings: Settings | None,
    now: datetime,
) -> SelfhostedTurnSetup:
    """The tenant's setup and the offered `model_id`, or `AdmissionDenied` naming why not.

    `agent_id` is the record whose conversation the turn carries, for its host rule; None
    only where there is no agent."""
    setup = await selfhosted_catalog.get_setup(session, tenant_id=tenant_id)
    if setup is None or not harness_on(settings):
        raise AdmissionDenied(
            reason="backend_unsupported", cause="provider_not_configured", provider=_SELFHOSTED
        )
    policy = await load_backend_policy(session, tenant_id=tenant_id)
    rows = await _catalog(session, setup, now)
    row = next((row for row in rows if row.model_id == model_id), None)
    if row is None or _match(policy.selfhosted_models, model_id) is None:
        raise AdmissionDenied(reason="backend_unsupported", cause="model_unavailable")
    if not offered(row, policy.selfhosted_models, now):
        raise AdmissionDenied(reason="provider_price_unavailable", provider=model_id)
    model, hosts = hold_model(
        _offered_model(row), await agent_host_rule(session, tenant_id, agent_id)
    )
    return SelfhostedTurnSetup(setup=setup, model=model, hosts=hosts)


def model_hosts_of(
    offer: ModelOffer | None, backend: Provider, model: str | None
) -> tuple[ModelHost, ...] | None:
    """Who runs an offered self-hosted `model` (None: the default); None when none can be chosen."""
    if backend != _SELFHOSTED or offer is None or (own := offer.selfhosted) is None:
        return None
    listed = own.get(model or own.setup.default_model)
    return listed.hosts if listed is not None else None


def pickable_models(offer: ModelOffer, backend: Provider) -> tuple[str, ...]:
    """The model ids an agent on `backend` may pick now, the default first where one is."""
    if backend == _SELFHOSTED:
        return () if offer.selfhosted is None else tuple(m.id for m in offer.selfhosted.models)
    if backend not in offer.policy.providers:
        return ()
    return selectable_models(backend)


def pickable_efforts(
    offer: ModelOffer | None, backend: Provider, model: str | None
) -> tuple[Effort, ...]:
    """The effort levels a pick on `backend` and `model` may state, lowest first.

    A self-hosted model takes all three where its catalog entry lists `effort`, else none;
    every other backend takes its profile's."""
    if backend != _SELFHOSTED:
        from daimon.core.agent_catalog import provider_efforts

        return provider_efforts(backend)
    selfhosted = None if offer is None else offer.selfhosted
    found = None if selfhosted is None or model is None else selfhosted.get(model)
    if found is None or "effort" not in found.supports:
        return ()
    return tuple(level for level in ("low", "medium", "high") if level in LOOP.effort_map)


def default_model(offer: ModelOffer, backend: Provider) -> str | None:
    """The model a new selection on `backend` gets: the setup's default while it is offered,
    else the first offered; None when `backend` offers nothing here."""
    selfhosted = offer.selfhosted if backend == _SELFHOSTED else None
    if selfhosted is not None and selfhosted.get(selfhosted.setup.default_model) is not None:
        return selfhosted.setup.default_model
    return next(iter(pickable_models(offer, backend)), None)


def offered_model(offer: ModelOffer, backend: Provider, model: str | None) -> str:
    """The model a selection on the open `backend` stores: `model` while the offer has it,
    else, when none is named, the default; `AgentBackendRefused` when neither is offered."""
    picked = default_model(offer, backend) if model is None else model
    if picked is None or picked not in pickable_models(offer, backend):
        raise AgentBackendRefused("model_not_selectable")
    return picked


@dataclass(frozen=True, slots=True)
class SelfhostedSideCalls:
    """A self-hosted tenant's side calls (titles, the classifier, owner notices): its own
    harness, and the side-call model's price frozen as a turn's is at admission."""

    completions: Completions
    price: ProviderPrice
    infrastructure_usd: Decimal


async def load_side_calls(
    sessions: async_sessionmaker[AsyncSession],
    tenant_id: uuid.UUID,
    *,
    agent_id: str | uuid.UUID | None,
    settings: Settings | None,
    http: httpx.AsyncClient,
    now: datetime,
    environ: Mapping[str, str] = os.environ,
) -> SelfhostedSideCalls | None:
    """The tenant's side calls on its setup's side-call model (else its default), held to
    the hosts of the agent whose conversation they carry, or None when that model is not
    offered, none of those hosts runs it, or the harness cannot be reached safely."""
    from daimon.core.selfhosted_usage import SelfhostedTariff

    async with sessions() as session:
        offer = (await load_model_offer(session, tenant_id, settings=settings, now=now)).selfhosted
        rule = await agent_host_rule(session, tenant_id, agent_id)
    if offer is None:
        return None
    model = offer.get(offer.setup.side_call_model or offer.setup.default_model)
    if model is None:
        log.info("selfhosted.side_calls_unavailable", tenant_id=str(tenant_id), reason="model")
        return None
    try:
        model, hosts = hold_model(model, rule)
    except AdmissionDenied:
        log.info("selfhosted.side_calls_unavailable", tenant_id=str(tenant_id), reason="hosts")
        return None
    try:
        transport = await harness_transport(sessions, offer.setup, http, environ)
    except CatalogRefreshFailed as failed:
        log.warning(
            "selfhosted.side_calls_unavailable", tenant_id=str(tenant_id), reason=failed.reason
        )
        return None
    return SelfhostedSideCalls(
        completions=SelfHostedCompletions(transport, hosts),
        price=SelfhostedTariff.offered(model, offer.setup).price(admitted_on=now.date()),
        infrastructure_usd=offer.setup.infrastructure_usd,
    )


def _side_call_http() -> httpx.AsyncClient:
    return httpx.AsyncClient(timeout=_SIDE_CALL_TIMEOUT_S)


@asynccontextmanager
async def open_side_calls(
    sessions: async_sessionmaker[AsyncSession],
    tenant_id: uuid.UUID,
    provider: Provider | None,
    *,
    agent_id: str | uuid.UUID | None,
    settings: Settings | None,
) -> AsyncIterator[SelfhostedSideCalls | None]:
    """`load_side_calls` for a thread on `provider`, open for the block; None off self-hosted.

    Text of an agent held to hosts never goes to another provider: `AuxiliaryUnavailable`."""
    if provider != _SELFHOSTED:
        async with sessions() as session:
            if await agent_host_rule(session, tenant_id, agent_id) is not None:
                raise AuxiliaryUnavailable("This agent only runs on the hosts chosen for it.")
        yield None
        return
    async with _side_call_http() as http:
        yield await load_side_calls(
            sessions,
            tenant_id,
            agent_id=agent_id,
            settings=settings,
            http=http,
            now=datetime.now(UTC),
        )
