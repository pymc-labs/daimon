"""Web settings: env parsing and the checks that stop a bad sign-in setup booting."""

from __future__ import annotations

import json
import uuid

import pytest
from daimon.core.config import load_settings
from daimon.core.mcp_identity import encode_seed, generate_signing_key
from pydantic import ValidationError


@pytest.fixture(autouse=True)
def _base_env(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("DAIMON_DATABASE__URL", "postgresql+asyncpg://u:p@h:5432/d")
    monkeypatch.setenv("DAIMON_ANTHROPIC__API_KEY", "sk-test")


def test_web_block_is_unset_when_no_web_variable_is_set() -> None:
    assert load_settings(_env_file=None).web is None, "deployments without web must boot unchanged"


def test_lists_parse_from_comma_separated_env(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("DAIMON_WEB__PUBLIC_URL", "https://web.example.com")
    monkeypatch.setenv("DAIMON_WEB__MODULES", "chat, credits")
    web = load_settings(_env_file=None).web
    assert web is not None, "the web block should load"
    assert web.modules == ("chat", "credits"), "modules should split on commas"


def test_google_sign_in_needs_both_its_client_id_and_secret(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("DAIMON_WEB__PUBLIC_URL", "https://web.example.com")
    monkeypatch.setenv("DAIMON_WEB__GOOGLE_CLIENT_ID", "gid")
    with pytest.raises(ValidationError, match="go together"):
        load_settings(_env_file=None)
    monkeypatch.setenv("DAIMON_WEB__GOOGLE_CLIENT_SECRET", "gsecret")
    web = load_settings(_env_file=None).web
    assert web is not None and web.google_configured, "both set turns Google sign-in on"


def test_public_url_must_be_https_unless_dev(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("DAIMON_WEB__PUBLIC_URL", "http://localhost:5174")
    with pytest.raises(ValidationError, match="https"):
        load_settings(_env_file=None)
    monkeypatch.setenv("DAIMON_WEB__DEV", "true")
    web = load_settings(_env_file=None).web
    assert web is not None and web.dev, "dev allows a plain-http local address"


@pytest.mark.parametrize(
    "url", ["http://localhost:5174", "http://127.0.0.1:5174", "http://[::1]:5174"]
)
def test_dev_is_allowed_on_a_loopback_public_url(monkeypatch: pytest.MonkeyPatch, url: str) -> None:
    monkeypatch.setenv("DAIMON_WEB__PUBLIC_URL", url)
    monkeypatch.setenv("DAIMON_WEB__DEV", "true")
    web = load_settings(_env_file=None).web
    assert web is not None and web.dev, f"dev should be allowed on {url}"


@pytest.mark.parametrize(
    "url", ["https://web.example.com", "http://web.example.com", "https://localhost.example.com"]
)
def test_dev_is_refused_unless_the_public_url_is_loopback(
    monkeypatch: pytest.MonkeyPatch, url: str
) -> None:
    """The dev sign-in accepts anyone, so a reachable host must not enable it."""
    monkeypatch.setenv("DAIMON_WEB__PUBLIC_URL", url)
    monkeypatch.setenv("DAIMON_WEB__DEV", "true")
    with pytest.raises(ValidationError, match="loopback"):
        load_settings(_env_file=None)


_SERVER = {
    "name": "data",
    "url": "https://data.example.com/mcp",
    "issuer": "6f1b1d4e-0f3c-4a52-9a53-0d3a4a8e1f10",
    "audience": "https://data.example.com",
}
_NODE = {"IDENTITY_SERVER": "data", "CLIENT_ID": "c", "CLIENT_SECRET": "s"}
_NODE_PREFIX = "DAIMON_WEB__NODES__DATA_SERVER__"


def _node_env(monkeypatch: pytest.MonkeyPatch, *, node: dict[str, str], key: bool = True) -> None:
    monkeypatch.setenv("DAIMON_WEB__PUBLIC_URL", "https://web.example.com")
    monkeypatch.setenv("DAIMON_MCP_IDENTITY__SERVERS", json.dumps([_SERVER]))
    if key:
        monkeypatch.setenv("DAIMON_MCP_IDENTITY__SIGNING_KEY", encode_seed(generate_signing_key()))
    for name, value in node.items():
        monkeypatch.setenv(name if name.startswith("DAIMON_") else _NODE_PREFIX + name, value)


def test_a_node_loads_from_flat_env_vars(monkeypatch: pytest.MonkeyPatch) -> None:
    _node_env(monkeypatch, node={**_NODE, "SCOPE": "openid data"})
    web = load_settings(_env_file=None).web
    assert web is not None, "the web block should load"
    node = web.nodes.data_server
    assert node is not None, "the kind is the block the variables name"
    assert (node.identity_server, node.label, node.scope) == (
        "data",
        "Data server",
        "openid data",
    ), "the node keeps its server, a default label and its scope"
    assert node.client_secret.get_secret_value() == "s", "the secret is its own variable"
    assert list(web.nodes.configured()) == ["data_server"], "configured nodes are keyed by kind"


def test_no_node_is_configured_by_default(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("DAIMON_WEB__PUBLIC_URL", "https://web.example.com")
    web = load_settings(_env_file=None).web
    assert web is not None and web.nodes.configured() == {}, "nodes are opt-in"


def test_a_node_block_with_only_some_fields_loads(monkeypatch: pytest.MonkeyPatch) -> None:
    """Every process parses the web block, but only the web service gets all its node variables."""
    monkeypatch.setenv("DAIMON_WEB__PUBLIC_URL", "https://web.example.com")
    monkeypatch.setenv(_NODE_PREFIX + "CLIENT_SECRET", "s")
    web = load_settings(_env_file=None).web
    assert web is not None, "the web block should load"
    node = web.nodes.data_server
    assert node is not None and node.client_secret is not None, "the secret alone is a node block"
    assert node.identity_server is None and node.client_id is None, (
        "the rest is left to the web app"
    )


def test_a_node_of_an_unknown_kind_is_refused(monkeypatch: pytest.MonkeyPatch) -> None:
    _node_env(monkeypatch, node={"DAIMON_WEB__NODES__OTHER__CLIENT_ID": "c"})
    with pytest.raises(ValidationError, match="other"):
        load_settings(_env_file=None)


def test_a_node_error_never_echoes_its_client_secret(monkeypatch: pytest.MonkeyPatch) -> None:
    _node_env(monkeypatch, node={**_NODE, "CLIENT_SECRET": "s3cret-value", "EXTRA": "x"})
    with pytest.raises(ValidationError) as caught:
        load_settings(_env_file=None)
    assert "s3cret-value" not in str(caught.value), "settings errors hide their input"


@pytest.mark.parametrize(
    "url",
    [
        "https://pages.example.com",
        "https://pages.example.net",
        "https://{id}.app.example.com",
        "http://{id}.pages.example.net",
    ],
)
def test_page_content_is_one_host_per_page_off_the_apps_site(
    monkeypatch: pytest.MonkeyPatch, url: str
) -> None:
    monkeypatch.setenv("DAIMON_WEB__PUBLIC_URL", "https://app.example.com")
    monkeypatch.setenv("DAIMON_WEB__ARTIFACT_CONTENT_URL", url)
    with pytest.raises(ValidationError, match="ARTIFACT_CONTENT_URL"):
        load_settings(_env_file=None)


_ONE = "8d8ac610-566d-4ef0-9c22-186b2c5ed793"
_TWO = "0b0c3f5e-2f4b-4c8e-9a51-6f1a1b2c3d4e"


@pytest.mark.parametrize(
    ("workspaces", "url", "boots"),
    [
        (_ONE, "https://pages.example.com", True),
        (f"{_ONE},{_TWO}", "https://pages.example.net", True),
        (_ONE, "https://app.example.com", False),
        ("", "https://pages.example.com", False),
        ("*", "https://pages.example.com", False),
    ],
)
def test_a_shared_content_host_needs_its_switch_and_listed_workspaces(
    monkeypatch: pytest.MonkeyPatch, workspaces: str, url: str, boots: bool
) -> None:
    """With the switch, one plain host may serve every page, even on the app's own site, but
    only while the deployment names its workspaces one by one."""
    monkeypatch.setenv("DAIMON_WEB__PUBLIC_URL", "https://app.example.com")
    monkeypatch.setenv("DAIMON_WEB__ARTIFACT_CONTENT_URL", url)
    monkeypatch.setenv("DAIMON_WEB__ARTIFACT_CONTENT_SHARED_HOST", "true")
    monkeypatch.setenv("DAIMON_ARTIFACT_PAGES__WORKSPACES", workspaces)
    if not boots:
        with pytest.raises(ValidationError, match="ARTIFACT_CONTENT"):
            load_settings(_env_file=None)
        return
    settings = load_settings(_env_file=None)
    assert settings.web is not None and settings.web.artifact_content_url == url
    assert str(settings.artifact_pages.listed[0]) == _ONE, "the list parses"


@pytest.mark.parametrize(
    ("workspaces", "listed", "unlisted"),
    [("", False, False), ("*", True, True), (_ONE, True, False)],
)
def test_the_workspace_list_is_empty_for_none_and_star_for_all(
    monkeypatch: pytest.MonkeyPatch, workspaces: str, listed: bool, unlisted: bool
) -> None:
    monkeypatch.setenv("DAIMON_ARTIFACT_PAGES__WORKSPACES", workspaces)
    pages = load_settings(_env_file=None).artifact_pages
    assert pages.has_workspace(uuid.UUID(_ONE)) is listed, f"{workspaces!r}: the listed one"
    assert pages.has_workspace(uuid.UUID(_TWO)) is unlisted, f"{workspaces!r}: another"


_SITE_ENV = {
    "DAIMON_WEB__PUBLIC_URL": "https://app.example.com",
    "DAIMON_WEB__ARTIFACT_CONTENT_URL": "https://{id}.pages.example.net",
    "DAIMON_WEB__GOOGLE_CLIENT_ID": "gid",
    "DAIMON_WEB__GOOGLE_CLIENT_SECRET": "gsecret",
    "DAIMON_WEB__ARTIFACT_SITE_URL": "https://site.example.com",
    "DAIMON_ARTIFACT_PAGES__WORKSPACES": _ONE,
    "DAIMON_ARTIFACT_PAGES__ORG_DOMAINS": "example.com",
}


@pytest.mark.parametrize(
    ("changed", "error"),
    [
        ({}, None),
        # Every process links pages; only the web app needs the Google client.
        ({"DAIMON_WEB__GOOGLE_CLIENT_ID": "", "DAIMON_WEB__GOOGLE_CLIENT_SECRET": ""}, None),
        ({"DAIMON_WEB__ARTIFACT_SITE_URL": "https://app.example.com"}, "SITE"),
        ({"DAIMON_WEB__ARTIFACT_SITE_URL": "https://x.pages.example.net"}, "SITE"),
        ({"DAIMON_WEB__ARTIFACT_SITE_URL": ""}, "ORG_DOMAINS"),
        ({"DAIMON_ARTIFACT_PAGES__WORKSPACES": "*"}, "ORG_DOMAINS"),
    ],
)
def test_the_page_site_and_org_domains_check_what_they_need(
    monkeypatch: pytest.MonkeyPatch, changed: dict[str, str], error: str | None
) -> None:
    """The site needs a host of its own; org domains need the site and workspaces named one
    by one."""
    for name, value in {**_SITE_ENV, **changed}.items():
        monkeypatch.setenv(name, value)
    if error is not None:
        with pytest.raises(ValidationError, match=error):
            load_settings(_env_file=None)
        return
    web = load_settings(_env_file=None).web
    assert web is not None and web.pages_url == "https://site.example.com", "links name the site"


def test_a_content_host_and_asset_hosts_parse(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("DAIMON_WEB__PUBLIC_URL", "https://app.example.com")
    monkeypatch.setenv("DAIMON_WEB__ARTIFACT_CONTENT_URL", "https://{id}.pages.example.net")
    monkeypatch.setenv(
        "DAIMON_WEB__ARTIFACT_ASSET_HOSTS", "https://cdn.example.org, https://*.example.io"
    )
    web = load_settings(_env_file=None).web
    assert web is not None and web.artifact_asset_hosts == (
        "https://cdn.example.org",
        "https://*.example.io",
    )
    monkeypatch.setenv("DAIMON_WEB__ARTIFACT_ASSET_HOSTS", "cdn.example.org; img-src *")
    with pytest.raises(ValidationError, match="ASSET_HOSTS"):
        load_settings(_env_file=None)


def test_an_asset_source_may_be_one_path_of_a_host(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("DAIMON_WEB__PUBLIC_URL", "https://app.example.com")
    monkeypatch.setenv(
        "DAIMON_WEB__ARTIFACT_ASSET_HOSTS",
        "https://img.example.org/acct/image/upload/, https://cdn.example.org",
    )
    web = load_settings(_env_file=None).web
    assert web is not None and web.artifact_asset_hosts == (
        "https://img.example.org/acct/image/upload/",
        "https://cdn.example.org",
    ), "a path with its trailing slash is a CSP prefix source"


@pytest.mark.parametrize(
    "source",
    [
        "https://img.example.org/acct/image/upload",  # no trailing slash: one exact URL
        "https://img.example.org/",  # the whole host, as a path
        "https://*.example.org/acct/",  # a path on a wildcard host
        "https://img.example.org/acct/../fetch/",  # climbs out of the prefix
        "https://img.example.org/%2e%2e/fetch/",
        "https://img.example.org/acct/?q=1/",
        "http://img.example.org/acct/",
    ],
)
def test_an_asset_path_must_be_a_plain_prefix_of_an_exact_https_host(
    monkeypatch: pytest.MonkeyPatch, source: str
) -> None:
    monkeypatch.setenv("DAIMON_WEB__PUBLIC_URL", "https://app.example.com")
    monkeypatch.setenv("DAIMON_WEB__ARTIFACT_ASSET_HOSTS", source)
    with pytest.raises(ValidationError, match="ASSET_HOSTS"):
        load_settings(_env_file=None)
