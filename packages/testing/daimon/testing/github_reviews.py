"""GitHub as a pull request review meets it: the shared stand-in for `RepoClient`."""

from __future__ import annotations

import json
import re
from dataclasses import dataclass, field
from typing import Any

import httpx
from daimon.core.github_reviews.client import RepoFile, pack

SHA = "a" * 40
DIFF = "--- a/a.py\n+++ b/a.py\n@@ -1 +1,2 @@\n one\n+two\n"


def comment_event(
    body: str = "@example-daimon review",
    *,
    event: str = "issue_comment",
    repo: str = "acme/model",
    **changes: object,
) -> dict[str, Any]:
    """What GitHub sends when `ana` comments on pull request 12, or on a line of it.

    The keys and types are observed (deliveries to the staging App, 26 December 2026), cut to what
    says who, where and what; the names and numbers are synthetic."""
    user = {"id": 5, "login": "ana", "type": "User", "site_admin": False}
    comment: dict[str, Any] = {
        "id": 77,
        "body": body,
        "user": user,
        "author_association": "MEMBER",
    }
    payload: dict[str, Any] = {
        "action": "created",
        "comment": comment,
        "installation": {"id": 9, "node_id": "x"},
        "organization": {"id": 2, "login": repo.partition("/")[0]},
        "repository": {"id": 3, "full_name": repo, "private": True},
        "sender": user,
    }
    place: dict[str, Any] = {"id": 4, "number": 12, "state": "open", "draft": False}
    if event == "issue_comment":
        # Only here does a comment say whether an app wrote it.
        comment["performed_via_github_app"] = None
        url = f"https://api.github.com/repos/{repo}/pulls/12"
        payload["issue"] = {**place, "pull_request": {"url": url, "merged_at": None}}
    else:
        comment |= {"path": "a.py", "line": 1, "side": "RIGHT", "subject_type": "line"}
        payload["pull_request"] = place
    return payload | changes


@dataclass
class GitHub:
    """GitHub's REST API for pull request 12 of `acme/model`, where `ana` (5) and `bo` (6) may
    push and `eve` (8) may not. The shapes and statuses are observed
    (`probes/manual/github_pull_request.py`); the names, the numbers and the failures that a
    test switches on (`down`, `fail_*`, `limited_posts`) are synthetic."""

    pushers: dict[str, int] = field(default_factory=lambda: {"ana": 5, "bo": 6})
    author: str = "bo"
    diff_text: str = DIFF
    head: str = SHA
    head_after_diff: str | None = None
    archives_read: list[str] = field(default_factory=list[str])
    refuse_lines: bool = False
    refuse_commit: bool = False
    refuse_posts: bool = False
    """A documented permanent 403 on creating a review; synthetic test switch."""
    down: bool = False
    fail_posts: int = 0
    review_page_failure: int | None = None
    """How many review posts GitHub answers with 502 although it saved them."""
    limited_posts: int = 0
    """How many review posts GitHub refuses with its rate-limit 403."""
    fail_comments: int = 0
    """How many new comments GitHub answers with 502 without saving them."""
    head_owner: int | None = None
    """Whose fork holds the commits; None for a branch of the repository."""
    said: list[tuple[str, str]] = field(default_factory=list[tuple[str, str]])
    """The conversation so far: who, and what."""
    comments: dict[int, str] = field(default_factory=dict[int, str])
    reviews: list[dict[str, Any]] = field(default_factory=list[dict[str, Any]])
    changed_files: list[dict[str, Any]] = field(
        default_factory=lambda: [
            {"filename": "a.py", "status": "modified", "patch": "@@ -1 +1,2 @@\n one\n+two"}
        ]
    )
    archive_files: list[RepoFile] = field(
        default_factory=lambda: [RepoFile("top/a.py", b"one\ntwo\n")]
    )
    replies: list[tuple[str, str]] = field(default_factory=list[tuple[str, str]])
    reactions: list[str] = field(default_factory=list[str])
    token_bodies: list[dict[str, Any]] = field(default_factory=list[dict[str, Any]])

    def __call__(self, request: httpx.Request) -> httpx.Response:
        if self.down:
            return httpx.Response(503)
        method, path = request.method, request.url.path
        body: dict[str, Any] = (
            json.loads(request.content) if request.content and method != "GET" else {}
        )
        if path.endswith("/access_tokens"):
            self.token_bodies.append(body)
            return httpx.Response(201, json={"token": "t"})
        path = path.removeprefix("/repos/acme/model/")
        if found := re.fullmatch(r"collaborators/(.+)/permission", path):
            login = found[1]
            ids = {"ana": 5, "bo": 6, "eve": 8}
            level = "write" if login in self.pushers else "read"
            return httpx.Response(
                200,
                json={"permission": level, "user": {"id": self.pushers.get(login, ids[login])}},
            )
        if path == "pulls/12":
            if "diff" in request.headers["accept"]:
                if self.head_after_diff is not None:
                    self.head, self.head_after_diff = self.head_after_diff, None
                return httpx.Response(200, text=self.diff_text)
            ids = {"ana": 5, "bo": 6, "eve": 8}
            return httpx.Response(
                200,
                json={
                    "title": "T",
                    "body": None,
                    "head": {
                        "sha": self.head,
                        "repo": {
                            "id": 3 if self.head_owner is None else 4,
                            "owner": {"id": self.head_owner or 1},
                        },
                    },
                    "base": {
                        "ref": "main",
                        "repo": {"id": 3, "owner": {"id": 1}, "default_branch": "main"},
                    },
                    "user": {"id": ids[self.author], "login": self.author},
                },
            )
        if path == "pulls/12/files":
            page = int(request.url.params.get("page", "1"))
            size = int(request.url.params.get("per_page", "30"))
            return httpx.Response(200, json=self.changed_files[(page - 1) * size : page * size])
        if path.startswith("tarball/"):
            self.archives_read.append(path.removeprefix("tarball/"))
            return httpx.Response(200, content=pack(self.archive_files))
        if path.startswith("contents/"):
            return httpx.Response(404)
        if path.endswith("/reactions"):
            self.reactions.append(path)
            return httpx.Response(201, json={})
        if path == "pulls/12/reviews":
            if method == "GET":
                # GitHub's documented per_page/page contract; a full page needs another read.
                page = int(request.url.params.get("page", "1"))
                if page == self.review_page_failure:
                    return httpx.Response(503)
                size = int(request.url.params.get("per_page", "30"))
                return httpx.Response(200, json=self.reviews[(page - 1) * size : page * size])
            if self.limited_posts:
                self.limited_posts -= 1
                return httpx.Response(
                    403, headers={"x-ratelimit-remaining": "0", "x-ratelimit-reset": "0"}
                )
            if self.refuse_posts:
                return httpx.Response(403, json={"message": "Forbidden"})
            if self.refuse_lines and body["comments"]:
                return httpx.Response(422, json={"message": "Unprocessable Entity"})
            if self.refuse_commit and "commit_id" in body:
                return httpx.Response(422, json={"message": "Unprocessable Entity"})
            self.reviews.append(
                body
                | {"user": {"id": 1, "login": "example-daimon[bot]"}, "html_url": "https://r/1"}
            )
            if self.fail_posts:
                self.fail_posts -= 1
                return httpx.Response(502)
            return httpx.Response(200, json=self.reviews[-1])
        if found := re.fullmatch(r"pulls/12/comments/(\d+)/replies", path):
            self.replies.append((found[1], body["body"]))
            return httpx.Response(201, json={"html_url": "https://r/reply"})
        if path in ("issues/12/comments", "pulls/12/comments") and method == "GET":
            found = self.said if path.startswith("issues") else []
            return httpx.Response(
                200, json=[{"user": {"id": 1, "login": who}, "body": text} for who, text in found]
            )
        if path == "issues/12/comments":
            if self.fail_comments:
                self.fail_comments -= 1
                return httpx.Response(502)
            made = len(self.comments) + 100
            self.comments[made] = body["body"]
            return httpx.Response(201, json={"id": made, "html_url": "https://r/c"})
        if found := re.fullmatch(r"issues/comments/(\d+)", path):
            if method == "DELETE":
                del self.comments[int(found[1])]
                return httpx.Response(204)
            if int(found[1]) not in self.comments:
                # GitHub's documented 404 for editing a deleted issue comment.
                return httpx.Response(404, json={"message": "Not Found"})
            self.comments[int(found[1])] = body["body"]
            return httpx.Response(200, json={"html_url": "https://r/c"})
        raise AssertionError(f"unexpected call {method} {path}")
