"""The words a person reads for a connection's settings. Chat tools and cards take them from
here; the web app shows the same ones."""

from __future__ import annotations

from typing import Final

from daimon.core.connections.inbox import LEVEL
from daimon.core.connections.requests import ConnectionStatus
from daimon.core.stores.connections import SignIn, SkillsMode, ToolKind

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
#: Instead of a level, while no admin has said what a tool may do.
WAITING: Final = "Waiting for an admin"
SKILLS: Final[dict[SkillsMode, str]] = {"review": "Wait for review", "free": "Flow freely"}
STATUS: Final[dict[ConnectionStatus, str]] = {
    "ready": "Ready",
    "needs_key": "Needs a key",
    "waiting": "Waiting",
    "review": "Needs review",
    "paused": "Paused",
    "withdrawn": "Not set up any more",
}
__all__ = ["KIND", "LEVEL", "SIGN_IN", "SKILLS", "STATUS", "USES", "WAITING"]
