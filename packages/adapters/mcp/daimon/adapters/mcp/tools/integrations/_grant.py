"""Renewing a built-in integration's saved access token for one call: core's one rule
(`daimon.core.token_renewal`), bound to the call's key at its place and to the integration
boundary, its refusals as the tool's error.

The key is read and written at the place `begin` decided once for the call
(`_host.Use.ask`, `key_home.decided`), through the key home (`token_renewal.PlaceCopy`);
the vendor's renewal call goes through this package's boundary (`_vendor.boundary`), on its
`TRANSPORT`. Every rule of renewal (when a token is renewed, the save before use, the
reread before each call and the stop when the key is replaced by another connection's, the
lost race, the fallback to a token not yet expired) is core's; this module holds none.
"""

from __future__ import annotations

from daimon.adapters.mcp.runtime import McpRuntime
from daimon.adapters.mcp.tools.integrations import _host, _vendor
from daimon.core import token_renewal
from daimon.core.key_home import SavedKey
from daimon.core.token_renewal import EARLY, GRANT, Grant, Values, good, renewable


def _copy(grant: Grant, runtime: McpRuntime, use: _host.Use) -> token_renewal.PlaceCopy:
    return token_renewal.PlaceCopy(runtime.session_factory, use.ask, grant.integration)


async def current(grant: Grant, runtime: McpRuntime, use: _host.Use) -> tuple[SavedKey, Values]:
    """The saved copy and the values to call with, read again and renewed first when due
    (`token_renewal.current`); a refusal as the tool's error."""
    with _vendor.told():
        return await token_renewal.current(
            grant, _copy(grant, runtime, use), use.key, _vendor.boundary
        )


async def renew(
    grant: Grant, runtime: McpRuntime, use: _host.Use, sent: SavedKey
) -> tuple[SavedKey, Values]:
    """A token in place of `sent`'s, just refused by the vendor (`token_renewal.renew`); a
    refusal as the tool's error."""
    with _vendor.told():
        return await token_renewal.renew(grant, _copy(grant, runtime, use), sent, _vendor.boundary)


__all__ = ["EARLY", "GRANT", "Grant", "current", "good", "renew", "renewable"]
