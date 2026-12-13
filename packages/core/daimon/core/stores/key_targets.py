"""Which rows of the two key tables are a built-in integration's key, not a tool server's.

`agent_mcp_credentials` and `connector_tokens` hold a tool server's keys and, under their
own target, a built-in integration's (`stores.space_keys`). Three rules, one per job:

- Written: the integration writers (`stores.space_keys`) take a registered integration's
  key and build its target themselves, exactly `daimon:integration/<key>`
  (`integration_registry.Integration.key_target`). No caller passes a target.
- Recognized: the key home reads a row as an integration's key only when its address
  equals that target exactly: no trimming, no case folding, no URL canonicalization.
- Left out: every tool server's read leaves out a row whose `normalized` address begins
  with `INTEGRATION_TARGET`, in Python (`is_integration_target`) and in SQL
  (`tool_servers_only`) alike. `normalized` trims only the ASCII whitespace in `TRIMMED`
  from both ends, then folds only `A`-`Z` to `a`-`z`; SQL does the same with `btrim` and
  `translate` and compares in the `C` collation, so neither depends on the database's
  locale. Nothing else is folded: no Unicode space, case or width.

Every exactly written target is left out, so a row the key home recognizes never reaches a
tool server's read. A tool server's writer refuses an address whose normalized form, or
whose `canonical_mcp_url` form, begins with the prefix (`reserved_address`). So
every new row is exactly an integration's target, from its writer, or no integration's
target under any of these rules.

`tests/test_space_reads.py` checks that Python and SQL agree on awkward addresses, and
finds every query that reads either table without leaving these rows out.
"""

from __future__ import annotations

from typing import Final

from daimon.core.mcp_server_url import canonical_mcp_url
from sqlalchemy import ColumnElement, func, literal
from sqlalchemy.orm import InstrumentedAttribute

#: How an integration's key target begins.
INTEGRATION_TARGET: Final = "daimon:integration/"

#: The ASCII whitespace `normalized` trims from both ends: space, tab, line feed, vertical
#: tab, form feed and carriage return. Nothing else.
TRIMMED: Final = " \t\n\x0b\x0c\r"
_UPPER: Final = "ABCDEFGHIJKLMNOPQRSTUVWXYZ"
_LOWER: Final = "abcdefghijklmnopqrstuvwxyz"
_FOLD: Final = str.maketrans(_UPPER, _LOWER)


def normalized(url: str) -> str:
    """`url` with `TRIMMED` trimmed from both ends and only `A`-`Z` folded to lower case."""
    return url.strip(TRIMMED).translate(_FOLD)


def is_integration_target(url: str) -> bool:
    """Whether a tool server's read leaves out a row at `url`."""
    return normalized(url).startswith(INTEGRATION_TARGET)


def tool_servers_only(column: InstrumentedAttribute[str]) -> ColumnElement[bool]:
    """The rows a tool server's read may see: not `is_integration_target`, in SQL."""
    folded = func.translate(func.btrim(column, TRIMMED), _UPPER, _LOWER)
    begins = func.left(folded, len(INTEGRATION_TARGET)).collate("C")
    return begins != literal(INTEGRATION_TARGET)


class IntegrationTargetRefused(ValueError):
    """A tool server's key written at an address kept for built-in integrations."""

    def __init__(self) -> None:
        super().__init__("A tool server's address can't name a built-in integration.")


def reserved_address(url: str) -> bool:
    """Whether a tool server may not be connected at `url`: its normalized form, or its
    `canonical_mcp_url` form, begins with an integration's target prefix."""
    return is_integration_target(url) or canonical_mcp_url(url).startswith(INTEGRATION_TARGET)


def refuse_integration_target(url: str) -> None:
    """Raise `IntegrationTargetRefused` when a tool server's key would be written at a
    `reserved_address`."""
    if reserved_address(url):
        raise IntegrationTargetRefused()


__all__ = [
    "INTEGRATION_TARGET",
    "TRIMMED",
    "IntegrationTargetRefused",
    "is_integration_target",
    "normalized",
    "refuse_integration_target",
    "reserved_address",
    "tool_servers_only",
]
