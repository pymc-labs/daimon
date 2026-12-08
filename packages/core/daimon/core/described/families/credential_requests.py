"""The tools `daimon.adapters.mcp.tools.credential_requests` registers."""

from typing import Final

from daimon.core.described.shape import Described

NAMES: Final[frozenset[str]] = frozenset(
    {
        "forget_watch_credential",
        "request_agent_key",
        "request_mcp_oauth",
        "request_mcp_token",
        "request_watch_credential",
    }
)
"""Every tool of this family, as the built servers register them."""

DESCRIPTIONS: Final[tuple[Described, ...]] = ()
"""One description per name in `NAMES`, written from a read of the tool's code."""

DONE: Final[bool] = False
"""True once every name in `NAMES` is described."""
