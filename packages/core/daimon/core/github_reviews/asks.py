"""Read a GitHub comment event into an ask. Pure."""

from __future__ import annotations

import re
from collections.abc import Mapping
from dataclasses import asdict, dataclass
from typing import Final, Literal, cast

EVENTS: Final = frozenset({"issue_comment", "pull_request_review_comment"})
QUESTION_MAX: Final = 4000

type AskKind = Literal["review", "question", "stop"]

_REVIEW = re.compile(r"(?:please\s+)?review(?:\s+(?:this|it|again))*(?:\s+please)?[.!\s]*", re.I)
_STOP = re.compile(r"(?:please\s+)?stop[.!\s]*", re.I)


@dataclass(frozen=True)
class Ask:
    kind: AskKind
    comment_key: str
    """The event and comment id. GitHub may deliver one comment more than once."""
    installation_id: int
    repo_id: int
    repo_full_name: str
    pr_number: int
    asker_id: int
    asker_login: str
    question: str
    comment_path: str
    """The comment's API path under its repository, for the reaction."""
    reply_to: int | None
    """The first comment of the line thread the ask is in; None in the conversation."""


def _object(value: object) -> Mapping[str, object]:
    return cast(Mapping[str, object], value) if isinstance(value, Mapping) else {}


def _number(value: object) -> int:
    return value if isinstance(value, int) and not isinstance(value, bool) and value > 0 else 0


def read_words(body: str, slug: str) -> str | None:
    """What follows the tag, or None when the comment does not start with it.

    The tag must open the comment, so a quote or a mention in passing starts nothing."""
    tag = re.compile(rf"\s*@{re.escape(slug)}(?:\[bot\])?(?![\w-])[ \t:,]*(.*)", re.I | re.S)
    found = tag.match(body)
    return found[1].strip() if found else None


def read_kind(words: str) -> AskKind:
    if not words or _REVIEW.fullmatch(words):
        return "review"
    return "stop" if _STOP.fullmatch(words) else "question"


def read_ask(event: str, payload: Mapping[str, object], *, slug: str) -> Ask | None:
    """The ask in a comment event, or None when it holds none.

    Only a new comment on a pull request, written by the person who sent it, counts: never a
    bot's, never one written through an app, never an edit."""
    if event not in EVENTS or payload.get("action") != "created":
        return None
    comment, sender = _object(payload.get("comment")), _object(payload.get("sender"))
    author, repo = _object(comment.get("user")), _object(payload.get("repository"))
    if (
        sender.get("type") != "User"
        or author.get("id") != sender.get("id")
        or comment.get("performed_via_github_app")
    ):
        return None
    conversation = event == "issue_comment"
    place = _object(payload.get("issue" if conversation else "pull_request"))
    if conversation and "pull_request" not in place:
        return None
    body = comment.get("body")
    words = read_words(body, slug) if isinstance(body, str) else None
    if words is None:
        return None
    comment_id = _number(comment.get("id"))
    ids = (
        _number(_object(payload.get("installation")).get("id")),
        _number(repo.get("id")),
        _number(place.get("number")),
        _number(author.get("id")),
        comment_id,
    )
    name, login = repo.get("full_name"), author.get("login")
    if not all(ids) or not isinstance(name, str) or not isinstance(login, str):
        return None
    return Ask(
        kind=read_kind(words),
        comment_key=f"{event}:{comment_id}",
        installation_id=ids[0],
        repo_id=ids[1],
        repo_full_name=name,
        pr_number=ids[2],
        asker_id=ids[3],
        asker_login=login,
        question=words[:QUESTION_MAX],
        comment_path=f"{'issues' if conversation else 'pulls'}/comments/{comment_id}",
        reply_to=None if conversation else _number(comment.get("in_reply_to_id")) or comment_id,
    )


def row_values(ask: Ask) -> dict[str, object]:
    """The ask as `stores.github_asks.add` saves it."""
    return asdict(ask)
