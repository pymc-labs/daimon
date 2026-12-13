"""LinkedIn's key for one company page: core's (`daimon.core.token_renewal`, `LINKEDIN`),
which the history copy renews too, with its refusals as the tool's error.

The saved key holds `organization` (a number or `urn:li:organization:<n>`, read by
`token_renewal.linkedin_page`) and either `access_token` alone, used as it is until an
admin replaces it, or `client_id`, `client_secret` and `refresh_token`, with which Daimon
renews the access token itself (`expires_at`, epoch seconds). Every value is checked for its
shape before it is sent or used to hide text. When and how a renewal is saved and used is
the rule every renewing integration follows (`_grant`).
"""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any, Final

from daimon.adapters.mcp.runtime import McpRuntime
from daimon.adapters.mcp.tools.integrations import _grant, _host
from daimon.core import token_renewal
from daimon.core.key_home import SavedKey
from fastmcp.exceptions import ToolError

NAME: Final = token_renewal.LINKEDIN_NAME
GRANT: Final = token_renewal.GRANT
NOT_SET: Final = token_renewal.LINKEDIN_NOT_SET
RENEW: Final = token_renewal.LINKEDIN_ENDED
UNSAVED: Final = token_renewal.LINKEDIN_UNSAVED
CHANGED: Final = token_renewal.LINKEDIN_CHANGED
RENEWAL: Final = token_renewal.LINKEDIN


def organization(values: Mapping[str, Any]) -> str:
    """The page's organization URN, from a number or a URN (`token_renewal.linkedin_page`)."""
    page = token_renewal.linkedin_page(values)
    if page is None:
        raise ToolError(NOT_SET)
    return page


def secrets(values: Mapping[str, Any]) -> tuple[str, ...]:
    """Every secret in `values`, to hide from what LinkedIn says."""
    return token_renewal.linkedin_secrets(values)


async def current(runtime: McpRuntime, use: _host.Use) -> tuple[SavedKey, Mapping[str, Any]]:
    """The saved copy and the values to call with, renewed first when its token is due
    (`_grant.current`)."""
    return await _grant.current(RENEWAL, runtime, use)


async def renew(
    runtime: McpRuntime, use: _host.Use, sent: SavedKey
) -> tuple[SavedKey, Mapping[str, Any]]:
    """A token in place of `sent`'s, just refused (`_grant.renew`)."""
    return await _grant.renew(RENEWAL, runtime, use, sent)


__all__ = ["CHANGED", "NAME", "NOT_SET", "RENEW", "current", "organization", "renew", "secrets"]
