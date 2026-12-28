"""The provider registry: which model endpoints the harness may reach, and how a model id picks one.

Presets switch on from the environment alone; one optional TOML file (or JSON, by its
`.json` suffix, as the pool manager writes) adds or overrides providers. A key is only
ever named by the environment variable that holds it, never written in the file.
"""

from __future__ import annotations

import json
import logging
import re
import tomllib
from collections.abc import Mapping
from dataclasses import dataclass, field, replace
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Literal, Self

from mux.drivers.selfhosted.wire import LongContextPrice, ModelEntry, ModelPrice
from pydantic import BaseModel, ConfigDict, JsonValue, ValidationError, model_validator

logger = logging.getLogger("daimon_harness.providers")

ApiStyle = Literal["chat_completions", "responses", "messages"]
AuthStyle = Literal["bearer", "x_api_key", "api_key"]
PriceSource = Literal["reported", "table", "free"]
PROVIDER_ID = re.compile(r"[a-z0-9-]+")

# What a search costs when a model lists no price of its own. It has to be a ceiling:
# a frozen price below the real fee lets a search cost more than was admitted. The
# gateway's public docs put a flat search at $0.007 (Exa default) up to $0.015 (Exa
# deep reasoning) and its model lists show native search at up to $0.014.
GATEWAY_SEARCH_CEILING = "0.015"


class ProviderConfigError(ValueError):
    """The provider configuration is invalid; the harness refuses to start."""


class UnknownModelError(ValueError):
    """A model id names no enabled provider."""


class PriceTable(BaseModel):
    """Prices as written in the file: USD decimal strings, dated by `as_of`."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    input: str | None = None
    output: str | None = None
    cache_read: str | None = None
    cache_write: str | None = None
    web_search: str | None = None
    request: str | None = None
    long_context: LongContextPrice | None = None
    as_of: date | datetime | None = None


class ModelFields(BaseModel):
    """What the file may say about a model besides its id: a listed model's fields,
    and the defaults for discovered models that lack them."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    name: str | None = None
    context_window: int | None = None
    max_output_tokens: int | None = None
    input: list[str] | None = None
    supports: list[str] | None = None
    price: PriceTable | None = None


class ListedModel(ModelFields):
    id: str


@dataclass(frozen=True)
class Provider:
    id: str  # [a-z0-9-]+
    api: ApiStyle
    base_url: str
    key_env: str | None = None  # None: no auth (a local server)
    auth: AuthStyle = "bearer"
    headers: Mapping[str, str] = field(default_factory=dict[str, str])
    price: PriceSource = "table"
    models: Literal["discover"] | tuple[ModelEntry, ...] = "discover"
    defaults: ModelFields = ModelFields()
    web_search_tool: Mapping[str, JsonValue] | None = None  # appended to `tools` by the relay
    web_search_price: str | None = None  # USD per search for a model that lists none
    # Upstream model id -> the effort sent when nobody asks for one ("none": no thinking).
    quiet_efforts: Mapping[str, str] = field(default_factory=dict[str, str])
    # The path under `base_url` that answers `GET ?id=<generation id>` with what a request
    # cost, in OpenRouter's `/generation` shape: asked when a stream ends without usage.
    usage_lookup: str | None = None
    # It takes OpenRouter's `provider` field, which holds a request to chosen hosts, and lists
    # them at `/models/<id>/endpoints` and `/endpoints/zdr`; its `x-session-id` header keeps a
    # conversation on one of them.
    host_choice: bool = False


@dataclass(frozen=True)
class Resolved:
    provider: Provider
    upstream_id: str  # the id the provider's own API knows
    qualified_id: str  # `<provider id>/<upstream id>`


@dataclass(frozen=True)
class ProviderRegistry:
    providers: Mapping[str, Provider]
    default: str | None

    def resolve(self, model: str) -> Resolved:
        """Split on the first `/`; a bare id belongs to the default provider."""
        if "/" in model:
            provider_id, _, upstream = model.partition("/")
        elif self.default is not None:
            provider_id, upstream = self.default, model
        else:
            raise UnknownModelError("no default provider for a bare model id")
        provider = self.providers.get(provider_id)
        if provider is None or not upstream:
            raise UnknownModelError("unknown provider or model")
        return Resolved(provider, upstream, f"{provider_id}/{upstream}")


def openrouter() -> Provider:
    return Provider(
        id="openrouter",
        api="chat_completions",
        base_url="https://openrouter.ai/api/v1",
        key_env="OPENROUTER_API_KEY",
        price="reported",
        web_search_tool={"type": "openrouter:web_search"},
        web_search_price=GATEWAY_SEARCH_CEILING,
        usage_lookup="generation",
        host_choice=True,
    )


def azure(endpoint: str) -> Provider:
    return Provider(
        id="azure",
        api="responses",
        base_url=endpoint.rstrip("/") + "/openai/v1",
        key_env="AZURE_OPENAI_API_KEY",
        auth="api_key",
    )


class FileProvider(BaseModel):
    """One `[[provider]]` table. Unset keys keep the preset's value. A literal `key`
    is an unknown field and refused: the key is named by `key_env`."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    id: str
    api: ApiStyle | None = None
    base_url: str | None = None
    key_env: str | None = None
    auth: AuthStyle | None = None
    headers: dict[str, str] | None = None
    price: PriceSource | None = None
    models: Literal["discover"] | None = None
    model: list[ListedModel] | None = None
    defaults: ModelFields | None = None
    web_search_tool: dict[str, JsonValue] | None = None
    web_search_price: str | None = None
    host_choice: bool = False
    quiet_efforts: dict[str, str] | None = None

    @model_validator(mode="after")
    def one_model_source(self) -> Self:
        if self.models is not None and self.model is not None:
            raise ValueError("`models` and `[[provider.model]]` are exclusive")
        return self


class ProvidersFile(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    default: str | None = None
    provider: list[FileProvider] = []


def as_of_utc(value: date | datetime | None, fallback: datetime) -> datetime:
    if value is None:
        return fallback
    if isinstance(value, datetime):
        return value if value.tzinfo else value.replace(tzinfo=UTC)
    return datetime(value.year, value.month, value.day, tzinfo=UTC)


def make_price(
    source: PriceSource, table: PriceTable | None, now: datetime, search_price: str | None
) -> ModelPrice | None:
    """A model's price as the wire carries it, or None when nothing prices it.

    A `free` model carries no rates. A model that lists no per-search price takes
    the provider's `search_price`.
    """
    if source == "free":
        return ModelPrice(source="free", as_of=now)
    if table is None:
        return None
    rates = table.model_dump(exclude={"as_of"}, exclude_none=True)
    if search_price is not None:
        rates.setdefault("web_search", search_price)
    return ModelPrice.model_validate(
        {**rates, "source": source, "as_of": as_of_utc(table.as_of, now)}
    )


def provider_search_price(provider: Provider) -> str | None:
    return provider.web_search_price if provider.web_search_tool is not None else None


def carried_input(provider: Provider, inputs: list[str]) -> list[str]:
    """What of `inputs` a model of this provider gets: video only on a chat provider, the one
    style the relay attaches a clip to (`relay.with_videos`). Every model entry lists this."""
    return [m for m in inputs if m != "video" or provider.api == "chat_completions"]


def listed_entry(provider: Provider, model: ListedModel, now: datetime) -> ModelEntry:
    price = make_price(
        provider.price, model.price or provider.defaults.price, now, provider_search_price(provider)
    )
    supports = list(model.supports or provider.defaults.supports or [])
    if provider.web_search_tool is not None and "web_search" not in supports:
        supports.append("web_search")
    fields = model.model_dump(exclude={"id", "name", "price", "supports"}, exclude_none=True)
    if model.input is not None:
        fields["input"] = carried_input(provider, model.input) or ["text"]
    return ModelEntry(
        id=f"{provider.id}/{model.id}",
        provider=provider.id,
        name=model.name or model.id,
        supports=supports,
        price=price,
        **fields,
    )


def merge(base: Provider | None, entry: FileProvider, now: datetime) -> Provider:
    """The file's provider laid over its preset, or a new provider when there is none."""
    if base is None:
        if entry.api is None or entry.base_url is None:
            raise ProviderConfigError(f"provider {entry.id!r} needs `api` and `base_url`")
        base = Provider(id=entry.id, api=entry.api, base_url=entry.base_url)
    skipped = {"id", "model", "models"}
    merged = replace(
        base,
        **{name: getattr(entry, name) for name in entry.model_fields_set - skipped},
    )
    if entry.models is not None:
        merged = replace(merged, models="discover")
    if entry.model is not None:
        merged = replace(
            merged, models=tuple(listed_entry(merged, model, now) for model in entry.model)
        )
    return merged


def pick_default(
    providers: Mapping[str, Provider], environ: Mapping[str, str], file_default: str | None
) -> str | None:
    """The environment names it, else the file, else Azure when enabled, else the only provider."""
    named = environ.get("HARNESS_DEFAULT_PROVIDER") or file_default
    if named:
        if named not in providers:
            raise ProviderConfigError(f"default provider {named!r} is not enabled")
        return named
    if "azure" in providers:
        return "azure"
    return next(iter(providers)) if len(providers) == 1 else None


def load_registry(environ: Mapping[str, str], now: datetime | None = None) -> ProviderRegistry:
    """Build the registry from the environment's presets and `HARNESS_PROVIDERS_FILE`.

    A provider whose `key_env` is unset is skipped with a warning. An invalid file
    raises `ProviderConfigError`, so the harness never starts half-configured.
    """
    now = now or datetime.now(UTC)
    enabled: dict[str, Provider] = {}
    if environ.get("OPENROUTER_API_KEY"):
        enabled["openrouter"] = openrouter()
    if endpoint := environ.get("AZURE_OPENAI_ENDPOINT"):
        enabled["azure"] = azure(endpoint)
    file_default: str | None = None
    if path := environ.get("HARNESS_PROVIDERS_FILE"):
        try:
            text = Path(path).read_text("utf-8")
            raw = json.loads(text) if path.endswith(".json") else tomllib.loads(text)
            parsed = ProvidersFile.model_validate(raw)
        except ValidationError as exc:
            # Pydantic's own text quotes the input, which could be a literal key.
            problems = "; ".join(
                f"{'.'.join(map(str, e['loc']))}: {e['msg']}"
                for e in exc.errors(include_input=False, include_url=False, include_context=False)
            )
            raise ProviderConfigError(f"invalid providers file: {problems}") from None
        except (OSError, ValueError) as exc:  # the decoders' errors name a position, not text
            raise ProviderConfigError(f"invalid providers file: {exc}") from exc
        file_default = parsed.default
        seen: set[str] = set()
        for entry in parsed.provider:
            if entry.id in seen:
                raise ProviderConfigError(f"duplicate provider id {entry.id!r}")
            seen.add(entry.id)
            # A file entry may adjust a preset whose key is not set; it is then skipped below.
            base = enabled.get(entry.id) or (openrouter() if entry.id == "openrouter" else None)
            try:
                enabled[entry.id] = merge(base, entry, now)
            except ValidationError:
                raise ProviderConfigError(
                    f"provider {entry.id!r} has an invalid model price"
                ) from None
    providers: dict[str, Provider] = {}
    for provider_id, provider in enabled.items():
        if not PROVIDER_ID.fullmatch(provider_id):
            raise ProviderConfigError(f"provider id {provider_id!r} must match [a-z0-9-]+")
        if provider.key_env and not environ.get(provider.key_env):
            logger.warning("providers.skipped id=%s reason=key_unset", provider_id)
            continue
        providers[provider_id] = provider
    return ProviderRegistry(providers, pick_default(providers, environ, file_default))


def upstream_model(model: str) -> str:
    """The id a provider's own API knows: a qualified id without its provider prefix."""
    return model.partition("/")[2] if "/" in model else model


def auth_headers(provider: Provider, environ: Mapping[str, str]) -> dict[str, str]:
    """A provider's extra headers plus its key, in the provider's header style."""
    headers = dict(provider.headers)
    if key := environ.get(provider.key_env or ""):
        match provider.auth:
            case "bearer":
                headers["Authorization"] = f"Bearer {key}"
            case "x_api_key":
                headers["x-api-key"] = key
            case "api_key":
                headers["api-key"] = key
    return headers
