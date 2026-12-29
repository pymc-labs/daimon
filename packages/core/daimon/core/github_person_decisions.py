"""One decision for a GitHub request and one for the GitHub entry view."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Literal

GitHubMode = Literal["off", "shadow", "on", "mixed"]
GitHubRole = Literal["member", "delegated_admin", "platform_admin"]
LinkState = Literal["unlinked", "broken", "waiting", "settled", "allowed", "denied"]
RequestOutcome = Literal["ready", "admin_wait", "person_wait"]


def decide_request(
    *, mode: GitHubMode, grant_covers: bool, link_state: LinkState
) -> RequestOutcome:
    """Choose the next gate without exposing grant state to an unlinked person."""
    if mode != "on":
        return "ready" if grant_covers and link_state == "allowed" else "admin_wait"
    if link_state == "settled":
        # A saved request continues even when the answer is a denial: the turn explains it.
        return "ready"
    if link_state != "allowed":
        return "person_wait"
    return "ready" if grant_covers else "admin_wait"


@dataclass(frozen=True)
class GitHubViewDecision:
    can_open: bool
    show_personal_link: bool
    show_admin_inventory: bool
    show_admin_notices: bool
    show_admin_buttons: bool


def decide_view(*, mode: GitHubMode, role: GitHubRole) -> GitHubViewDecision:
    """Keep member inventory and admin work behind the same role boundary."""
    platform_admin = role == "platform_admin"
    can_open = platform_admin or mode != "off"
    return GitHubViewDecision(
        can_open=can_open,
        show_personal_link=can_open,
        show_admin_inventory=platform_admin,
        show_admin_notices=platform_admin,
        show_admin_buttons=platform_admin,
    )
