"""Hypothesis strategies for the many ways one IP address can be spelled as a URL's host.

An address check that parses only the dotted form lets `2130706433`, `0x7f000001`,
`0177.0.0.1`, `127.1` and `[::ffff:127.0.0.1]` through to the loopback address. A property
names the blocks an address is drawn from, which is its expected answer, and lets the
spelling vary.
"""

from __future__ import annotations

from ipaddress import IPv4Address, IPv4Network, IPv6Address, IPv6Network

from hypothesis import strategies as st

type Network = IPv4Network | IPv6Network
type Address = IPv4Address | IPv6Address


def _ipv4_spellings(address: IPv4Address) -> tuple[str, ...]:
    """Every spelling of `address` that the C resolver's `inet_aton` reads as it, and the
    IPv6 address that maps it.

    Dotted, one decimal integer, one hex integer (`0x` and `0X`), octal octets with a
    leading zero, the two shortened forms whose last part fills the remaining bytes
    (`127.1`, `10.0.258`), and `::ffff:` with the address dotted or in hex groups.
    """
    number = int(address)
    a, b, c, d = address.packed
    return (
        str(address),
        str(number),
        f"0x{number:x}",
        f"0X{number:X}",
        ".".join(f"0{octet:o}" for octet in (a, b, c, d)),
        f"{a}.{number & 0xFFFFFF}",
        f"{a}.{b}.{number & 0xFFFF}",
        f"[::ffff:{address}]",
        f"[::ffff:{number >> 16:x}:{number & 0xFFFF:x}]",
    )


def _ipv6_spellings(address: IPv6Address) -> tuple[str, ...]:
    """`address` in brackets as a URL carries it: compressed and written out in full."""
    return (f"[{address.compressed}]", f"[{address.exploded}]")


def spellings(address: Address) -> tuple[str, ...]:
    """Every spelling of `address` as a URL's host."""
    if isinstance(address, IPv4Address):
        return _ipv4_spellings(address)
    return _ipv6_spellings(address)


def _addresses_in(network: Network) -> st.SearchStrategy[Address]:
    """Any address in `network`, its first and last included."""
    first, last = int(network.network_address), int(network.broadcast_address)
    if isinstance(network, IPv4Network):
        return st.integers(first, last).map(IPv4Address)
    return st.integers(first, last).map(IPv6Address)


def host_spellings(networks: tuple[Network, ...]) -> st.SearchStrategy[str]:
    """A host naming an address in one of `networks`, in any spelling of that address."""
    return (
        st.sampled_from(networks)
        .flatmap(_addresses_in)
        .flatmap(lambda address: st.sampled_from(spellings(address)))
    )
