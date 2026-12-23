"""The words a person reads for a connection's settings. Chat tools and cards take them from
here; the web app shows the same ones."""

from __future__ import annotations

from typing import Final

from daimon.core.connections.inbox import CHANGES_LABEL
from daimon.core.connections.requests import ConnectionStatus
from daimon.core.stores.connections import SignIn, SkillsMode

SIGN_IN: Final[dict[SignIn, str]] = {
    "none": "None",
    "key": "Shared key",
    "person": "Each person signs in",
    "signed": "Signed by Daimon",
}
#: Whose access a use has, as the card that approves it says it.
USES: Final[dict[SignIn, str]] = {
    "none": "It needs no sign-in.",
    "key": "Uses the workspace's shared key.",
    "person": "Uses your own sign-in.",
    "signed": "Daimon signs in as you.",
}
CHANGES: Final = CHANGES_LABEL
SKILLS: Final[dict[SkillsMode, str]] = {"review": "Wait for review", "free": "Flow freely"}
STATUS: Final[dict[ConnectionStatus, str]] = {
    "ready": "Ready",
    "waiting": "Waiting",
    "review": "Needs review",
    "paused": "Paused",
}
__all__ = ["CHANGES", "SIGN_IN", "SKILLS", "STATUS", "USES"]
