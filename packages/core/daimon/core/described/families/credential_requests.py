"""The tools `daimon.adapters.mcp.tools.credential_requests` registers."""

from typing import Final

from daimon.core.described.facts import Today
from daimon.core.described.shape import Described
from daimon.core.extend import NOT_UNDOABLE, OpDecl, ToolDecl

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


DESCRIPTIONS: Final[tuple[Described, ...]] = (
    Described(
        tool=ToolDecl(
            "forget_watch_credential",
            "Delete your own saved key for a service your watches check.",
            OpDecl("configure", "forget_watch_credential", NOT_UNDOABLE, destination="target"),
        ),
        family="credential_requests",
        today=Today(sealed_exempt="scheduled"),
        feature="watches",
    ),
    Described(
        tool=ToolDecl(
            "request_agent_key",
            "Ask the person, in a private form, for a key that gives an agent access to a service.",
            OpDecl(
                "configure",
                "request_agent_key",
                NOT_UNDOABLE,
                destination="target",
                opens_access=True,
            ),
        ),
        family="credential_requests",
        today=Today(setter=True, sealed_exempt="card"),
    ),
    Described(
        tool=ToolDecl(
            "request_mcp_oauth",
            "Ask the person to sign in, through a private link, to connect an agent to a service.",
            OpDecl(
                "configure",
                "request_mcp_oauth",
                NOT_UNDOABLE,
                destination="target",
                opens_access=True,
            ),
        ),
        family="credential_requests",
        today=Today(sealed_exempt="card"),
    ),
    Described(
        tool=ToolDecl(
            "request_mcp_token",
            "Ask the person, in a private form, for a token that connects an agent to a service.",
            OpDecl(
                "configure",
                "request_mcp_token",
                NOT_UNDOABLE,
                destination="target",
                opens_access=True,
            ),
        ),
        family="credential_requests",
        today=Today(sealed_exempt="card"),
    ),
    Described(
        tool=ToolDecl(
            "request_watch_credential",
            "Ask the person, in a private form, for their own key to a service their "
            "watches check.",
            OpDecl("configure", "request_watch_credential", NOT_UNDOABLE, destination="target"),
        ),
        family="credential_requests",
        today=Today(sealed_exempt="scheduled"),
        feature="watches",
    ),
)
"""One description per name in `NAMES`, written from a read of the tool's code."""
