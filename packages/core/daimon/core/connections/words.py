"""The words a person reads for a connection's settings. Chat tools and cards take them from
here; the web app shows the same ones."""

from __future__ import annotations

from typing import Final

from daimon.core.connections.manage import ConnectionStatus
from daimon.core.stores.connections import Level, SignIn, ToolKind

SIGN_IN: Final[dict[SignIn, str]] = {
    "none": "None",
    "key": "Shared key",
    "person": "Each person signs in",
    "signed": "Automatic",
}
#: Whose access a use has, as the card that approves it says it.
USES: Final[dict[SignIn, str]] = {
    "none": "It needs no sign-in.",
    "key": "Uses the shared key.",
    "person": "Uses your own sign-in.",
    "signed": "Daimon signs in as you.",
}
#: What a tool does, by the hints of its server or by its name.
KIND: Final[dict[ToolKind, str]] = {"read": "Reads", "change": "Changes things"}
LEVEL: Final[dict[Level, str]] = {"none": "No access", "ask": "Ask first", "full": "Full access"}
STATUS: Final[dict[ConnectionStatus, str]] = {
    "ready": "Ready",
    "needs_key": "Needs a key",
    "paused": "Paused",
    "withdrawn": "Not set up any more",
}
__all__ = ["KIND", "LEVEL", "SIGN_IN", "STATUS", "USES"]
