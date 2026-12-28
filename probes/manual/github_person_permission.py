"""Read-only App probe for permission, listing, ETag and rate-limit shapes.

Run with a disposable installation and repository IDs. Prints no login, repository
name, token or response body. The metadata-only token is revoked in `finally`.
"""

from __future__ import annotations

import argparse
import asyncio
import json
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import httpx
from daimon.core.github_app_auth import build_app_jwt

API = "https://api.github.com"
HEADERS = {"Accept": "application/vnd.github+json", "X-GitHub-Api-Version": "2022-11-28"}


async def probe(args: argparse.Namespace) -> dict[str, Any]:
    jwt = build_app_jwt(
        Path(args.key_file).read_text(), args.app_id, now=int(datetime.now(UTC).timestamp())
    )
    async with httpx.AsyncClient(timeout=20, follow_redirects=False) as http:
        mint = await http.post(
            f"{API}/app/installations/{args.installation}/access_tokens",
            headers={**HEADERS, "Authorization": f"Bearer {jwt}"},
            json={"permissions": {"metadata": "read"}},
        )
        mint.raise_for_status()
        token = mint.json()["token"]
        headers = {**HEADERS, "Authorization": f"Bearer {token}"}
        results: dict[str, Any] = {}
        try:
            for name, repo_id, login in (
                ("owner_private", args.private_repo, args.owner),
                ("unrelated_private", args.private_repo, args.unrelated),
                ("unrelated_public", args.public_repo, args.unrelated),
                ("unknown_login", args.private_repo, args.unknown),
            ):
                path = f"/repositories/{repo_id}/collaborators/{login}/permission"
                response = await http.get(f"{API}{path}", headers=headers)
                body = response.json() if response.status_code == 200 else {}
                results[name] = {
                    "status": response.status_code,
                    "permission": body.get("permission"),
                    "role_name": body.get("role_name"),
                    "user_id_is_number": isinstance(body.get("user", {}).get("id"), int),
                    "weak_etag": response.headers.get("etag", "").startswith('W/"'),
                    "rate_headers": all(
                        key in response.headers
                        for key in (
                            "x-ratelimit-limit",
                            "x-ratelimit-remaining",
                            "x-ratelimit-reset",
                        )
                    ),
                }
                if name == "owner_private" and response.headers.get("etag"):
                    unchanged = await http.get(
                        f"{API}{path}",
                        headers={**headers, "If-None-Match": response.headers["etag"]},
                    )
                    results["unchanged_status"] = unchanged.status_code
            outside = await http.get(
                f"{API}/repositories/{args.outside_repo}/collaborators/{args.owner}/permission",
                headers=headers,
            )
            results["outside_installation_status"] = outside.status_code
            listing = await http.get(
                f"{API}/installation/repositories?per_page=100&page=1", headers=headers
            )
            listing.raise_for_status()
            listed = listing.json()
            results["listing"] = {
                "status": listing.status_code,
                "total_count_is_number": isinstance(listed.get("total_count"), int),
                "items_have_visibility_and_private": all(
                    item.get("visibility") in ("public", "private", "internal")
                    and isinstance(item.get("private"), bool)
                    for item in listed.get("repositories", [])
                ),
            }
        finally:
            revoke = await http.delete(f"{API}/installation/token", headers=headers)
            revoke.raise_for_status()
            results["revoke_status"] = revoke.status_code
        return results


def main() -> None:
    parser = argparse.ArgumentParser()
    for key in (
        "app-id",
        "key-file",
        "installation",
        "private-repo",
        "public-repo",
        "outside-repo",
        "owner",
        "unrelated",
        "unknown",
    ):
        parser.add_argument(f"--{key}", required=True)
    args = parser.parse_args()
    print(json.dumps(asyncio.run(probe(args)), indent=2, sort_keys=True))


if __name__ == "__main__":
    main()
