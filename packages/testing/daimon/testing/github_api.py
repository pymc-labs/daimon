"""Observed GitHub App responses for personal repository access tests.

Permission shapes, weak ETags, listing fields and rate headers were observed in
read-only calls, including a 403 outside an installation. Retry-after, the scoped mint request
shape and its 422 response are documented. Token values are synthetic.
"""

from __future__ import annotations

import asyncio
import hashlib
import json
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from typing import Any

import httpx


@dataclass
class GitHubUsers:
    """The network edge for the App's permission and installation-listing calls."""

    logins: dict[int, str]
    installations: dict[int, dict[int, str]]
    permissions: dict[tuple[int, int], str]
    remaining: int = 12_500
    hour_limit: int = 12_500
    failed_paths: set[str] = field(default_factory=set[str])
    retry_after: str | None = None
    hour_reset_at: datetime = field(default_factory=lambda: datetime.now(UTC) + timedelta(hours=1))
    seen: list[tuple[str, str, str | None]] = field(
        default_factory=list[tuple[str, str, str | None]]
    )
    mints: list[tuple[int, tuple[int, ...], dict[str, str]]] = field(
        default_factory=list[tuple[int, tuple[int, ...], dict[str, str]]]
    )
    refused_mints: dict[int, int] = field(default_factory=dict[int, int])
    refused_repositories: dict[int, int] = field(default_factory=dict[int, int])
    in_flight: int = 0
    most_in_flight: int = 0
    release: asyncio.Event | None = None
    at_capacity: asyncio.Event | None = None
    permission_started: int = 0
    block_after: int = 0

    def _headers(self) -> dict[str, str]:
        return {
            "x-ratelimit-limit": str(self.hour_limit),
            "x-ratelimit-remaining": str(self.remaining),
            "x-ratelimit-reset": str(int(self.hour_reset_at.timestamp())),
        }

    def _answer(self, request: httpx.Request) -> httpx.Response:
        path = request.url.path
        etag = request.headers.get("if-none-match")
        self.seen.append((request.method, str(request.url), etag))
        if path in self.failed_paths:
            return httpx.Response(502, headers=self._headers())
        if self.retry_after is not None:
            return httpx.Response(429, headers={**self._headers(), "retry-after": self.retry_after})
        parts = path.strip("/").split("/")
        if (
            request.method == "POST"
            and len(parts) == 4
            and parts[:2] == ["app", "installations"]
            and parts[3] == "access_tokens"
        ):
            installation_id = int(parts[2])
            body = json.loads(request.content)
            if body == {"permissions": {"metadata": "read"}}:
                self.remaining -= 1
                return httpx.Response(
                    201, json={"token": f"token-{parts[2]}"}, headers=self._headers()
                )
            assert "repository_ids" in body and "permissions" in body
            if installation_id in self.refused_mints:
                return httpx.Response(self.refused_mints[installation_id], headers=self._headers())
            for repository_id in body["repository_ids"]:
                if repository_id in self.refused_repositories:
                    return httpx.Response(
                        self.refused_repositories[repository_id], headers=self._headers()
                    )
            self.mints.append((installation_id, tuple(body["repository_ids"]), body["permissions"]))
            return httpx.Response(
                201,
                json={"token": f"token-{installation_id}-{len(self.mints)}"},
                headers=self._headers(),
            )
        if request.method == "DELETE" and parts == ["installation", "token"]:
            return httpx.Response(204, headers=self._headers())
        if request.method == "GET" and len(parts) == 2 and parts[0] == "users":
            login = parts[1]
            found = next(
                (
                    (number, name)
                    for number, name in self.logins.items()
                    if name.casefold() == login.casefold()
                ),
                None,
            )
            return (
                httpx.Response(
                    200,
                    json={"id": found[0], "login": found[1], "type": "User"},
                    headers=self._headers(),
                )
                if found is not None
                else httpx.Response(404, json={"message": "Not Found"})
            )
        token = request.headers.get("authorization", "")
        if not token.startswith("Bearer token-"):
            return httpx.Response(401, headers=self._headers())
        installation_id = int(token.removeprefix("Bearer token-").split("-")[0])
        repositories = self.installations.get(installation_id, {})
        if len(parts) == 2 and parts[0] == "user":
            number = int(parts[1])
            login = self.logins.get(number)
            self.remaining -= 1
            return (
                httpx.Response(200, json={"id": number, "login": login}, headers=self._headers())
                if login is not None
                else httpx.Response(404, headers=self._headers())
            )
        if len(parts) == 5 and parts[0] == "repositories" and parts[2] == "collaborators":
            repo_id = int(parts[1])
            login = parts[3]
            if repo_id not in repositories:
                return httpx.Response(403, headers=self._headers())
            number = next(
                (
                    value
                    for value, name in self.logins.items()
                    if name.casefold() == login.casefold()
                ),
                None,
            )
            if number is None:
                return httpx.Response(404, headers=self._headers())
            level = self.permissions.get((repo_id, number), "none")
            body: dict[str, Any] = {
                "permission": level,
                "role_name": "" if level == "none" else level,
                "user": {"id": number},
            }
            return self._etagged(body, etag)
        if parts == ["installation", "repositories"]:
            page = int(request.url.params.get("page", "1"))
            listed = sorted(repositories.items())[(page - 1) * 100 : page * 100]
            body = {
                "total_count": len(repositories),
                "repositories": [
                    {"id": repo_id, "visibility": visibility, "private": visibility != "public"}
                    for repo_id, visibility in listed
                ],
            }
            return self._etagged(body, etag)
        return httpx.Response(404, headers=self._headers())

    def _etagged(self, body: dict[str, Any], etag: str | None) -> httpx.Response:
        value = 'W/"' + hashlib.sha256(json.dumps(body, sort_keys=True).encode()).hexdigest() + '"'
        if etag == value:
            return httpx.Response(304, headers={**self._headers(), "etag": value})
        self.remaining -= 1
        return httpx.Response(200, json=body, headers={**self._headers(), "etag": value})

    async def __call__(self, request: httpx.Request) -> httpx.Response:
        self.in_flight += 1
        self.most_in_flight = max(self.most_in_flight, self.in_flight)
        if "/collaborators/" in request.url.path:
            self.permission_started += 1
        if self.at_capacity is not None and self.in_flight == 10:
            self.at_capacity.set()
        try:
            if (
                self.release is not None
                and "/collaborators/" in request.url.path
                and self.permission_started > self.block_after
            ):
                await self.release.wait()
            return self._answer(request)
        finally:
            self.in_flight -= 1
