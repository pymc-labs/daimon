"""One decision for a request that uses the person's own GitHub access."""

from __future__ import annotations

from typing import Literal

PersonState = Literal["no_tie", "broken_sign_in", "unsettled", "settled"]
Level = Literal["none", "read", "write"]
RequestOutcome = Literal["person_wait", "ready", "admin_wait", "limit", "refused"]


def decide_request(
    *,
    person: PersonState,
    agent_has_repo: bool,
    workspace_limit: Literal["read", "write"],
    grant_ceiling: Literal["read", "write"],
    own_level: Level | None,
) -> RequestOutcome:
    """Decide from a current reach and a single, current repository read."""
    if person != "settled" or agent_has_repo and own_level is None:
        return "person_wait"
    if not agent_has_repo:
        return "admin_wait"
    if own_level != "write":
        return "refused"
    if workspace_limit == "read":
        return "limit"
    if grant_ceiling == "read":
        return "admin_wait"
    return "ready"
