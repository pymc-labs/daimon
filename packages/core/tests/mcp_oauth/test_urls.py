"""`daimon.core.mcp_oauth.urls`: which URLs daimon will contact at all."""

from __future__ import annotations

from ipaddress import ip_network

import pytest
from daimon.core.mcp_oauth.urls import McpUrlError, assert_public_host, assert_public_https_url
from hypothesis import given
from hypothesis import strategies as st
from mux.testing.ip_spellings import host_spellings

#: Blocks with no public address in them: this network, private, shared (CGNAT), loopback
#: and link-local, then IPv6 loopback, unique local and link-local.
_NOT_PUBLIC = tuple(
    ip_network(block)
    for block in (
        "0.0.0.0/8",
        "10.0.0.0/8",
        "100.64.0.0/10",
        "127.0.0.0/8",
        "169.254.0.0/16",
        "172.16.0.0/12",
        "192.168.0.0/16",
        "::1/128",
        "fc00::/7",
        "fe80::/10",
    )
)
#: Blocks of public addresses only.
_PUBLIC = tuple(
    ip_network(block) for block in ("1.0.0.0/8", "8.8.0.0/16", "93.184.0.0/16", "2606:4700::/32")
)
_PORTS = st.none() | st.integers(1, 65535)


@pytest.mark.parametrize(
    "url",
    [
        "https://10.0.0.5:6379/",
        "https://169.254.169.254/computeMetadata/v1/",
        "https://127.0.0.1/mcp",
        "https://[::1]/mcp",
        "https://[fd00::1]/mcp",
        "https://localhost/mcp",
        "https://db.internal/mcp",
        "https://printer.local/mcp",
        "https://user:pw@mcp.notion.com/mcp",
        "https:///mcp",
        "https://2130706433/",
        "https://0x7f000001/",
        "https://127.1/",
        "https://localhost./",
        "https://db.internal./",
    ],
)
def test_non_public_or_credentialed_urls_are_refused(url: str) -> None:
    with pytest.raises(McpUrlError):
        assert_public_host(url, what="mcp server url")


def test_a_public_https_url_passes_and_plain_http_does_not() -> None:
    assert assert_public_https_url("https://mcp.notion.com/mcp") == "https://mcp.notion.com/mcp"
    assert assert_public_host("http://mcp.notion.com/mcp"), "the host check alone allows http"
    with pytest.raises(McpUrlError, match="https"):
        assert_public_https_url("http://mcp.notion.com/mcp")


def _url(host: str, port: int | None, trailing_dot: bool) -> str:
    """An https URL to `host`; a trailing dot is a legal end of a dotted host only."""
    if trailing_dot and not host.startswith("["):
        host += "."
    return f"https://{host}{'' if port is None else f':{port}'}/mcp"


@given(host=host_spellings(_NOT_PUBLIC), port=_PORTS, trailing_dot=st.booleans())
def test_an_address_in_a_non_public_block_is_refused_however_it_is_spelled(
    host: str, port: int | None, trailing_dot: bool
) -> None:
    """Oracle: the block the address was drawn from, which holds no public address."""
    with pytest.raises(McpUrlError):
        assert_public_host(_url(host, port, trailing_dot), what="mcp server url")


@given(host=host_spellings(_PUBLIC), port=_PORTS, trailing_dot=st.booleans())
def test_an_address_in_a_public_block_passes_however_it_is_spelled(
    host: str, port: int | None, trailing_dot: bool
) -> None:
    """Oracle: the block the address was drawn from, which holds public addresses only."""
    url = _url(host, port, trailing_dot)
    assert assert_public_host(url, what="mcp server url") == url, "a public address passes"
