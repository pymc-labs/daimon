"""Probe GitHub's username-to-number lookup as an App.

Run with GITHUB_APP_ID, GITHUB_APP_PRIVATE_KEY, GITHUB_LOGIN, and an unknown
GITHUB_MISSING_LOGIN. Prints only statuses and response shape. The 200/404
shapes were observed in the 28 Dec 2026 identity probe.
"""

from __future__ import annotations

import asyncio
import os
import time

import httpx
from daimon.core.github_app_auth import build_app_jwt


async def main() -> None:
    token = build_app_jwt(
        os.environ["GITHUB_APP_PRIVATE_KEY"], os.environ["GITHUB_APP_ID"], now=int(time.time())
    )
    headers = {
        "Accept": "application/vnd.github+json",
        "X-GitHub-Api-Version": "2022-11-28",
        "Authorization": f"Bearer {token}",
    }
    async with httpx.AsyncClient() as http:
        for login, expected in (
            (os.environ["GITHUB_LOGIN"], 200),
            (os.environ["GITHUB_MISSING_LOGIN"], 404),
        ):
            response = await http.get(f"https://api.github.com/users/{login}", headers=headers)
            assert response.status_code == expected
            if expected == 200:
                body = response.json()
                assert isinstance(body.get("id"), int)
                assert isinstance(body.get("login"), str)
                assert body.get("type") == "User"
            print(f"status={response.status_code} numeric_id={expected == 200}")


if __name__ == "__main__":
    asyncio.run(main())
