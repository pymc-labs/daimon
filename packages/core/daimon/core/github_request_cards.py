"""GitHub request wording for requester-bound Discord and ephemeral Slack cards."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Literal

from daimon.core.notice_facts import fact_lines
from daimon.core.stores.github_access_requests import AccessRequest, is_person_wait


@dataclass(frozen=True)
class RequestCard:
    text: str
    primary: str | None
    secondary: tuple[str, ...] = ()
    names_repos: bool = False


def dm_card_parts(text: str, *, server: str | None, repo_names: list[str]) -> tuple[str, str]:
    """A card's title and body in its asker's own direct message, which say the server and the
    repo it is about: its one reader asked for that repo."""
    title, _, detail = text.partition("\n")
    repos = ", ".join(repo_names)
    facts = fact_lines(("Server", server), ("Repo", None if repos in text else repos))
    return title, "\n\n".join(part for part in (facts, detail) if part)


def admin_step(request: AccessRequest) -> str:
    """What an asker in a direct message, where no admin is asked, can ask one to do."""
    where = (
        "of this server to run /github connect there"
        if request.platform == "discord"
        else "to run /github"
    )
    return (
        f"Ask an admin {where} and add {', '.join(request.repo_names)} to {request.agent_name}. "
        f"{request.agent_name} goes on here by itself once it is added."
    )


def dm_admin_step_card(request: AccessRequest, *, own_access: bool) -> RequestCard:
    """The same words whether or not the server has the repo, which its asker may not learn."""
    own = "\nYour own GitHub account needs access to the repo too." if own_access else ""
    return RequestCard(
        f"{request.agent_name} can't use this repo for you yet.\n"
        f"No admin was asked. {admin_step(request)}{own}",
        None,
        ("Cancel request",),
    )


def continuation_card_text(request: AccessRequest, *, reason: str) -> str:
    """Describe a recorded approval or saved outcome, never the current switch."""
    if is_person_wait(request):
        return f"✓ {request.agent_name} is continuing."
    if reason == "github_person_continuing" and request.approved_by_account_id is not None:
        return f"✓ An admin added this repo. {request.agent_name} is continuing."
    if reason == "github_person_continuing":
        return f"✓ {request.agent_name} is continuing."
    if request.approved_by_account_id is not None:
        return f"✓ GitHub access is ready. {request.agent_name} is continuing."
    return f"✓ {request.agent_name} is continuing."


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
    in_dm: bool = False,
) -> RequestCard:
    """A name is shown only after a caller proved it is connected here, or in the asker's own
    direct message."""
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
    shown = connected_names or (tuple(request.repo_names) if in_dm else ())
    name = ", ".join(shown) if shown else "a repo that isn't connected yet"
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
