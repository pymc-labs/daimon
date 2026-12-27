"""GitHub request wording for requester-bound Discord and ephemeral Slack cards."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Literal

from daimon.core.stores.github_access_requests import AccessRequest


@dataclass(frozen=True)
class RequestCard:
    text: str
    primary: str | None
    secondary: tuple[str, ...] = ()
    names_repos: bool = False


def slack_mrkdwn_escape(value: str) -> str:
    """Escape Slack mrkdwn control characters without HTML-escaping quotes."""
    return value.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")


def requester_card(
    request: AccessRequest,
    *,
    connected_names: tuple[str, ...],
    asker_is_admin: bool,
    needs_more_ability: bool = False,
    ability: Literal["read", "write"],
    admin_status: Literal["unseen", "recent", "unavailable"] | None = None,
) -> RequestCard:
    """A name is shown only after a caller proved it is connected here."""
    if request.status == "waiting_github":
        return RequestCard("Waiting for GitHub confirmation.", None, ("Cancel request",))
    if not asker_is_admin:
        if admin_status == "unseen":
            return RequestCard(
                "No admin can see this channel. Ask an admin to run /github.",
                None,
                ("Cancel request",),
            )
        if admin_status == "recent":
            return RequestCard(
                "An admin was already asked. You'll see it here when it's done.",
                None,
                ("Cancel request",),
            )
        if request.admin_notified_at is None:
            return RequestCard(
                "No admin is available. Ask an admin to run /github.",
                None,
                ("Cancel request",),
            )
        return RequestCard(
            "An admin has been asked to allow GitHub access.\n"
            "Your request continues when access is ready.",
            None,
            ("Cancel request",),
        )
    name = ", ".join(connected_names) if connected_names else "a repo that isn't connected yet"
    if needs_more_ability and connected_names:
        title = f"Let {request.agent_name} open issues and pull requests in {name}?"
        action = "Allow"
    else:
        title = f"Let {request.agent_name} use {name}?"
        action = (
            ("Add repos" if len(connected_names) > 1 else "Add repo")
            if connected_names
            else "Connect and add"
        )
    detail = "The agent can read and change the repo."
    if not connected_names:
        detail = "GitHub will ask someone who manages it to confirm.\n" + detail
    return RequestCard(
        f"{title}\n{detail}", action, ("Cancel request",), names_repos=bool(connected_names)
    )
