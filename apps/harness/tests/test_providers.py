"""The provider registry: file parsing, refusals, default choice and model id resolution."""

from __future__ import annotations

from datetime import UTC, datetime
from pathlib import Path

import pytest
from daimon_harness.providers import (
    ProviderConfigError,
    UnknownModelError,
    auth_headers,
    load_registry,
    upstream_model,
)

NOW = datetime(2026, 12, 17, tzinfo=UTC)

FILE = """
default = "local"
[[provider]]
id = "local"
api = "chat_completions"
base_url = "http://vllm:8000/v1"
price = "free"
defaults = { context_window = 8192, input = ["text"], supports = ["tools"] }
[[provider]]
id = "openrouter"
routing = { zdr = { provider = { zdr = true } } }
[[provider]]
id = "acme"
api = "responses"
base_url = "https://llm.example.com/v1"
key_env = "ACME_KEY"
[[provider.model]]
id = "acme-large"
context_window = 131072
supports = ["tools", "effort"]
price = { input = "0.10", output = "0.30", as_of = 2026-12-01 }
"""


def registry_from(tmp_path: Path, text: str, **environ: str) -> tuple[Path, dict[str, str]]:
    path = tmp_path / "providers.toml"
    path.write_text(text)
    return path, {"HARNESS_PROVIDERS_FILE": str(path), **environ}


def test_file_adds_and_overrides_providers(tmp_path: Path) -> None:
    _, environ = registry_from(tmp_path, FILE, OPENROUTER_API_KEY="k", ACME_KEY="a")
    registry = load_registry(environ, NOW)

    assert set(registry.providers) == {"local", "openrouter", "acme"}
    assert registry.default == "local", "the file's default wins over the lone-provider rule"
    openrouter = registry.providers["openrouter"]
    assert openrouter.base_url == "https://openrouter.ai/api/v1", "an override keeps preset keys"
    assert openrouter.price == "reported"
    assert openrouter.routing["zdr"] == {"provider": {"zdr": True}}
    local = registry.providers["local"]
    assert local.key_env is None and local.defaults.context_window == 8192
    (acme_large,) = registry.providers["acme"].models
    assert acme_large.id == "acme/acme-large"
    assert acme_large.supports == ["tools", "effort"]
    assert acme_large.price is not None
    assert (acme_large.price.input, acme_large.price.source) == ("0.10", "table")
    assert acme_large.price.as_of == datetime(2026, 12, 1, tzinfo=UTC)


def test_a_provider_without_its_key_is_skipped(tmp_path: Path) -> None:
    _, environ = registry_from(tmp_path, FILE, OPENROUTER_API_KEY="k")

    assert set(load_registry(environ, NOW).providers) == {"local", "openrouter"}


@pytest.mark.parametrize(
    "text",
    [
        '[[provider]]\nid = "a"\napi = "responses"\nbase_url = "http://a"\n'
        '[[provider]]\nid = "a"\napi = "responses"\nbase_url = "http://a"\n',
        '[[provider]]\nid = "a"\napi = "responses"\nbase_url = "http://a"\nkey = "sk-secret"\n',
        '[[provider]]\nid = "a"\n',
        '[[provider]]\nid = "A_b"\napi = "responses"\nbase_url = "http://a"\n',
        'default = "missing"\n[[provider]]\nid = "a"\napi = "responses"\nbase_url = "http://a"\n',
        '[[provider]]\nid = "a"\napi = "bogus"\nbase_url = "http://a"\n',
        "this is not toml",
    ],
    ids=[
        "duplicate",
        "inline-key",
        "no-base-url",
        "bad-id",
        "default-missing",
        "bad-api",
        "syntax",
    ],
)
def test_an_invalid_file_refuses_startup(tmp_path: Path, text: str) -> None:
    _, environ = registry_from(tmp_path, text)

    with pytest.raises(ProviderConfigError) as raised:
        load_registry(environ, NOW)
    assert "sk-secret" not in str(raised.value), "a literal key is never echoed"


@pytest.mark.parametrize(
    ("environ", "default"),
    [
        ({"OPENROUTER_API_KEY": "k"}, "openrouter"),
        (
            {
                "OPENROUTER_API_KEY": "k",
                "AZURE_OPENAI_ENDPOINT": "https://x",
                "AZURE_OPENAI_API_KEY": "a",
            },
            "azure",
        ),
        (
            {
                "OPENROUTER_API_KEY": "k",
                "AZURE_OPENAI_ENDPOINT": "https://x",
                "AZURE_OPENAI_API_KEY": "a",
                "HARNESS_DEFAULT_PROVIDER": "openrouter",
            },
            "openrouter",
        ),
        ({}, None),
    ],
    ids=["lone", "azure-first", "env-names-it", "none"],
)
def test_default_provider_choice(environ: dict[str, str], default: str | None) -> None:
    assert load_registry(environ, NOW).default == default


def test_resolve_splits_on_the_first_slash_and_bare_ids_use_the_default() -> None:
    registry = load_registry({"OPENROUTER_API_KEY": "k"}, NOW)

    nested = registry.resolve("openrouter/openai/gpt-x")
    assert (nested.upstream_id, nested.qualified_id) == ("openai/gpt-x", "openrouter/openai/gpt-x")
    bare = registry.resolve("some-deployment")
    assert (bare.provider.id, bare.qualified_id) == ("openrouter", "openrouter/some-deployment")
    for bad in ("nope/model", "openrouter/", "/model"):
        with pytest.raises(UnknownModelError):
            registry.resolve(bad)
    with pytest.raises(UnknownModelError):
        load_registry({}, NOW).resolve("bare")


def test_upstream_model_drops_only_the_provider_prefix() -> None:
    assert [upstream_model(m) for m in ("azure/gpt", "openrouter/a/b", "bare")] == [
        "gpt",
        "a/b",
        "bare",
    ]


def test_key_is_read_from_its_environment_variable_in_the_providers_header_style() -> None:
    environ = {
        "OPENROUTER_API_KEY": "k1",
        "AZURE_OPENAI_ENDPOINT": "https://x",
        "AZURE_OPENAI_API_KEY": "k2",
    }
    registry = load_registry(environ, NOW)

    assert auth_headers(registry.providers["openrouter"], environ) == {"Authorization": "Bearer k1"}
    assert auth_headers(registry.providers["azure"], environ) == {"api-key": "k2"}
