import pytest
from daimon.core.mcp_server_url import same_mcp_url, same_receiver_endpoint, valid_door_url

_MCP = "https://example.com/mcp"
_IDN = "https://xn--bcher-kva.example/mcp"


@pytest.mark.parametrize(
    ("url", "variants"),
    [
        (_MCP, ("HTTPS://EXAMPLE.COM/mcp", "https://example.com:443/mcp", _MCP + "/")),
        ("HTTPS://EXAMPLE.COM/mcp", (_MCP,)),
        ("https://example.com:443/mcp", (_MCP,)),
        ("https://example.com./mcp", (_MCP,)),
        ("https://example.com/a/../mcp", (_MCP,)),
        (_MCP + "/", (_MCP,)),
        ("https://example.com/", ("https://EXAMPLE.COM:443/",)),
        (_IDN, ("https://bücher.example/mcp",)),
        ("https://bücher.example/mcp", (_IDN,)),
        (" " + _MCP, None),
        (_MCP + " ", None),
        ("https://example.com/m cp", None),
        ("https://example.com/m\x85cp", None),
        (_MCP + "?a=1", None),
        (_MCP + "#x", None),
        (_MCP + "\\x", None),
        ("https://u@h/mcp", None),
        ("https://example.com", None),
        ("https://./mcp", None),
        ("https://../mcp", None),
        ("https://example.com:0/mcp", None),
        ("https://example.com:65536/mcp", None),
        ("http://example.com/mcp", None),
    ],
)
def test_a_valid_receiver_matches_itself_and_its_aliases(
    url: str, variants: tuple[str, ...] | None
) -> None:
    assert valid_door_url(url) is (variants is not None)
    if variants is not None:
        assert same_receiver_endpoint(url, url) is True
        for variant in variants:
            assert same_receiver_endpoint(url, variant) is True


@pytest.mark.parametrize(
    ("left", "right", "expected"),
    [
        (_MCP, "https://other.example/mcp", False),
        (_MCP, "https://example.com:8443/mcp", False),
        (_MCP, "https://example.com/tools", False),
        ("http://example.com/mcp", _MCP, False),
        (_MCP + "?a=1", _MCP, True),
        (_MCP + "?a=1", "https://other.example/mcp", False),
    ],
)
def test_receiver_comparison_distinguishes_destinations(
    left: str, right: str, expected: bool
) -> None:
    assert same_receiver_endpoint(left, right) is expected


@pytest.mark.parametrize(
    ("left", "right", "same"),
    [
        ("https://MCP.Example.com:443/mcp/", "https://mcp.example.com/mcp", True),
        ("http://mcp.example.com:80/mcp#frag", "http://mcp.example.com/mcp", True),
        ("https://mcp.example.com:8443/mcp", "https://mcp.example.com/mcp", False),
        ("https://mcp.example.com/MCP", "https://mcp.example.com/mcp", False),
    ],
)
def test_one_canonical_url_form(left: str, right: str, same: bool) -> None:
    assert same_mcp_url(left, right) is same
