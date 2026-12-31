"""GitHub request wording for requester-bound Discord and ephemeral Slack cards."""

from __future__ import annotations

import re
from collections.abc import Callable, Sequence
from dataclasses import dataclass, replace
from typing import Final, Literal

from daimon.core.github_connect_cards import ConnectCard
from daimon.core.notice_facts import fact_lines
from daimon.core.stores.github_access_requests import AccessRequest

_HEADED_SERVER: Final = re.compile(r"### .*\nServer: (.+)")
_FOOTER_SERVER: Final = re.compile(r"-# Server: (.+)")


#: What an asker reads when no admin was told of the request and no other reason is known.
NO_ADMIN_TEXT: Final = "No admin is available. Ask an admin to run /github."


@dataclass(frozen=True)
class RequestCard:
    text: str
    primary: str | None
    secondary: tuple[str, ...] = ()
    #: Whether `text` itself names the repos: whoever writes it says so.
    names_repos: bool = False


@dataclass(frozen=True)
class ShownServer:
    """A server's name as a posted card writes it, escapes and all: put back as it is."""

    text: str


def server_line(server: str | ShownServer | None, *, escape: Callable[[str], str] = str) -> str:
    """`Server: Acme`, or nothing when no name is known. The whole line is escaped, not the name
    alone, so that every card writes one name the same way."""
    if isinstance(server, ShownServer):
        return f"Server: {server.text}"
    return escape(fact_lines(("Server", server)))


def dm_card_parts(
    text: str,
    *,
    server: str | ShownServer | None,
    repo_names: list[str],
    escape: Callable[[str], str] = str,
) -> tuple[str, str]:
    """A card's title and body in its asker's own direct message, which say the server and the
    repo it is about: its one reader asked for that repo. `repo_names` is empty when `text` names
    the repo itself, which the caller knows. `escape` keeps the words literal."""
    title, _, detail = text.partition("\n")
    repo_line = escape(fact_lines(("Repo", ", ".join(repo_names) or None)))
    facts = "\n".join(line for line in (server_line(server, escape=escape), repo_line) if line)
    return escape(title), "\n\n".join(part for part in (facts, escape(detail.lstrip("\n"))) if part)


def slack_dm_card_text(text: str, *, server: str | None, repo_names: list[str]) -> str:
    """`dm_card_parts` as the one text of a Slack card, whose first line is its title. Every card
    of a request in a Slack direct message is written here, whatever the request waits for."""
    title, body = dm_card_parts(text, server=server, repo_names=repo_names)
    return f"{title}\n{body}" if body else title


def slack_dm_connect_card(
    card: ConnectCard, *, server: str | None, repo: str | None
) -> ConnectCard:
    """The Connect card of a request for `repo` in a Slack direct message; None when the card's
    own words name the repo."""
    names = [] if repo is None else [repo]
    words = slack_dm_card_text(card.description, server=server, repo_names=names)
    return replace(card, description=words)


def dm_card_repos(text: str) -> list[str]:
    """The repos `dm_card_parts` put on a card, read back from the posted card's text."""
    line = next((line for line in text.splitlines() if line.startswith("Repo: ")), "")
    # Discord cards escape markdown; no repo name holds a backslash.
    return [name for name in line.removeprefix("Repo: ").replace("\\", "").split(", ") if name]


def dm_card_server(blocks: Sequence[str]) -> ShownServer | None:
    """The server a Discord card in a direct message names, read back from the posted card.

    `blocks` are its text displays in order (`discord_card.component_text`). A request card has
    the server right below its heading, a sign-in card first in its footer, which is a text
    display of its own. Any other line may hold an agent's or a person's words."""
    if not blocks:
        return None
    found = _HEADED_SERVER.match(blocks[0]) or (
        _FOOTER_SERVER.match(blocks[-1]) if len(blocks) > 1 else None
    )
    return ShownServer(found[1]) if found else None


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
        names_repos=True,
    )


def continuation_card_text(request: AccessRequest, *, added_by_admin: bool) -> str:
    """Describe the approval recorded on the saved request. The account on it may be an agent's
    owner, so only `added_by_admin` (`github_access_requests.added_by_admin`) credits an admin."""
    if request.approved_by_account_id is not None:
        who = "An admin added this repo." if added_by_admin else "This repo was added."
        return f"✓ {who} {request.agent_name} is continuing."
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
                "The request was posted without notifying an admin.",
                None,
                ("Cancel request",),
            )
        if request.admin_notified_at is None:
            return RequestCard(
                NO_ADMIN_TEXT,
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
    return RequestCard(f"{title}\n{detail}", action, ("Cancel request",), names_repos=bool(shown))
