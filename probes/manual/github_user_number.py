"""Does GitHub's App-authenticated username lookup return a stable numeric identity?

Run with GITHUB_APP_ID, GITHUB_APP_PRIVATE_KEY, GITHUB_LOGIN, and
GITHUB_MISSING_LOGIN. The 200/404 statuses and body shape were observed on
28 Dec 2026. Only statuses and shapes are reported.
"""

from __future__ import annotations

import sys
import time
from pathlib import Path
from urllib.parse import quote

from daimon.core.github_app_auth import build_app_jwt

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import answer


def main() -> None:
    token = build_app_jwt(
        answer.key("GITHUB_APP_PRIVATE_KEY"), answer.key("GITHUB_APP_ID"), now=int(time.time())
    )
    headers = {
        "Accept": "application/vnd.github+json",
        "X-GitHub-Api-Version": "2022-11-28",
        "Authorization": f"Bearer {token}",
    }
    login = quote(answer.key("GITHUB_LOGIN"), safe="")
    missing = quote(answer.key("GITHUB_MISSING_LOGIN"), safe="")
    known_status, body = answer.get_json(f"https://api.github.com/users/{login}", headers)
    missing_status, _ = answer.get_json(f"https://api.github.com/users/{missing}", headers)
    known = body if isinstance(body, dict) else {}
    answer.compare(
        __file__,
        {
            "known login status": known_status,
            "known login has numeric id": isinstance(known.get("id"), int)
            and not isinstance(known.get("id"), bool),
            "known login has name": isinstance(known.get("login"), str),
            "known login is person": known.get("type") == "User",
            "missing login status": missing_status,
        },
    )


if __name__ == "__main__":
    main()
