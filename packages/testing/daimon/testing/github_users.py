"""Observed GitHub username lookup at the HTTP boundary."""

from __future__ import annotations

import httpx


class GitHubUsers:
    def __init__(self, users: dict[str, int]) -> None:
        self.users = users

    def __call__(self, request: httpx.Request) -> httpx.Response:
        if request.method != "GET" or not request.url.path.startswith("/users/"):
            return httpx.Response(404)
        login = request.url.path.removeprefix("/users/")
        number = next(
            (value for name, value in self.users.items() if name.casefold() == login.casefold()),
            None,
        )
        if number is None:
            return httpx.Response(404, json={"message": "Not Found"})
        canonical = next(name for name, value in self.users.items() if value == number)
        return httpx.Response(200, json={"id": number, "login": canonical, "type": "User"})
