"""GitHub request wording for requester-bound Discord and ephemeral Slack cards."""

from __future__ import annotations

import re
from collections.abc import Callable, Sequence
from dataclasses import dataclass, replace
from typing import Final, Literal

from daimon.core.github_connect_cards import ConnectCard
from daimon.core.notice_facts import fact_lines
from daimon.core.stores.github_access_requests import AccessRequest
from daimon.core.stores.github_request_choices import WAITING_TEXT, AdminChoices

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

    @property
    def public_text(self) -> str:
        """What the card says in a Discord thread, where everyone reads it."""
        if self.names_repos:
            return "GitHub request\nOnly the requester can use this card."
        return self.text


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
    choices: AdminChoices | None,
    needs_more_ability: bool = False,
    admin_status: Literal["unseen", "recent", "unavailable"] | None = None,
    in_dm: bool = False,
) -> RequestCard:
    """The asker's own card. `choices` is what they can decide themselves; None for an asker who
    is no admin. A repo is named only where `choices` names it, or in their direct message."""
    cancel = ("Cancel request",)
    if request.status == "waiting_github":
        return RequestCard(WAITING_TEXT, None, cancel)
    if choices is not None:
        return _admin_card(request, choices, needs_more_ability=needs_more_ability, in_dm=in_dm)
    if admin_status == "unseen":
        text = "No admin can see this channel. Ask an admin to run /github."
    elif admin_status == "recent":
        text = "The request was posted without notifying an admin."
    elif request.admin_notified_at is None:
        text = NO_ADMIN_TEXT
    else:
        text = (
            "An admin has been asked to allow GitHub access.\n"
            "Your request continues when access is ready."
        )
    return RequestCard(text, None, cancel)


def _admin_card(
    request: AccessRequest, choices: AdminChoices, *, needs_more_ability: bool, in_dm: bool
) -> RequestCard:
    if choices.closed is not None:
        return RequestCard(choices.closed, None)
    if choices.adds is None and not in_dm:
        # Without the repo's name, so that a thread can show the reason too.
        text = f"{request.agent_name} needs GitHub access\n{choices.note}"
        return RequestCard(text, None, ("Cancel request",))
    shown = choices.names
    if in_dm and len(shown) < len(request.repo_names):
        shown = tuple(request.repo_names)
    parts = list(shown)
    if not in_dm and choices.unconnected:
        some = choices.unconnected
        parts.append(
            "a repo that isn't connected yet" if some == 1 else f"{some} repos not connected yet"
        )
    if not in_dm and choices.own_only:
        some = choices.own_only
        parts.append(f"{'a repo' if some == 1 else f'{some} repos'} connected for this agent only")
    name = ", ".join(parts) or "this repo"
    if choices.adds == "approve" and needs_more_ability:
        title = f"Let {request.agent_name} open issues and pull requests in {name}?"
        action = "Allow"
    else:
        title = f"Let {request.agent_name} use {name}?"
        action = {
            "approve": "Add repos" if len(choices.addable) > 1 else "Add repo",
            "connect": "Connect and add",
        }.get(choices.adds or "")
    detail = [choices.read_only_line] if choices.read_only_line else []
    if choices.adds == "connect":
        detail.append("GitHub will ask someone who manages it to confirm.")
    if action is None:
        detail.append(choices.note or "")
    elif not choices.read_only:
        detail.append("The agent can read and change the repo.")
    text = "\n".join([title, *detail])
    return RequestCard(text, action, ("Cancel request",), names_repos=bool(shown))
