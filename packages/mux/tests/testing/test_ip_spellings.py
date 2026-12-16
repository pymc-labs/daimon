"""The IP spelling strategy spells each address only as itself, in every form it promises."""

from __future__ import annotations

import socket
from ipaddress import IPv4Address, IPv6Address

from hypothesis import given
from hypothesis import strategies as st
from mux.testing.ip_spellings import Address, spellings


def _read_back(host: str, address: Address) -> Address:
    """The address a URL host names, read as the C resolver reads an IPv4 host, and as
    `ipaddress` reads a bracketed IPv6 one (the IPv4 address it maps, for an IPv4 source)."""
    if host.startswith("["):
        read = IPv6Address(host.removeprefix("[").removesuffix("]"))
        return read if isinstance(address, IPv6Address) else (read.ipv4_mapped or read)
    return IPv4Address(socket.inet_aton(host))


def test_loopback_is_spelled_every_way_an_address_check_must_read() -> None:
    assert spellings(IPv4Address("127.0.0.1")) == (
        "127.0.0.1",
        "2130706433",
        "0x7f000001",
        "0X7F000001",
        "0177.00.00.01",
        "127.1",
        "127.0.1",
        "[::ffff:127.0.0.1]",
        "[::ffff:7f00:1]",
    )
    assert spellings(IPv6Address("::1")) == ("[::1]", "[0000:0000:0000:0000:0000:0000:0000:0001]")


@given(st.ip_addresses())
def test_every_spelling_names_the_address_it_was_made_from(address: Address) -> None:
    spelled = spellings(address)
    assert all(_read_back(host, address) == address for host in spelled), spelled
