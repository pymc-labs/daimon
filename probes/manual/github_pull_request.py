"""Does GitHub answer about a pull request in the shapes a review is built on?

Reads one pull request, and sends one review comment on a line that does not exist, which
GitHub refuses, so nothing is made. Needs GITHUB_TOKEN of someone who can push, and
GITHUB_REPO (owner/name) and GITHUB_PR of an open pull request there.
Run: uv run python probes/manual/github_pull_request.py

`core.github_reviews.client.RepoClient` rests on these facts.

The stale-commit facts in the JSON were observed by hand on 2026-12-26 using
unpublished draft reviews and a commit from another pull request's history.
The accepted variants would leave reviews behind, so this script skips them.
"""

import io
import os
import sys
import tarfile
from pathlib import Path

import httpx

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from answer import cannot_ask, compare, key


def ask(client: httpx.Client, method: str, path: str, **more: object) -> httpx.Response:
    answer = client.request(method, path, **more)  # type: ignore[arg-type]
    if answer.status_code in {401, 403, 407, 408, 429} or answer.status_code >= 500:
        cannot_ask(f"HTTP {answer.status_code}")
    return answer


def look(client: httpx.Client, number: str) -> dict[str, object]:
    me = ask(client, "GET", "https://api.github.com/user").json()
    level = ask(client, "GET", f"collaborators/{me['login']}/permission").json()
    pr = ask(client, "GET", f"pulls/{number}").json()
    diff = ask(
        client, "GET", f"pulls/{number}", headers={"Accept": "application/vnd.github.diff"}
    ).text
    archive = ask(client, "GET", f"tarball/{pr['head']['sha']}", follow_redirects=True).content
    with tarfile.open(fileobj=io.BytesIO(archive), mode="r:gz") as tar:
        tops = {member.name.partition("/")[0] for member in tar if member.isfile()}
    path = next(row[6:] for row in diff.splitlines() if row.startswith("+++ b/"))
    comment = {"path": path, "line": 9_999_999, "side": "RIGHT", "body": "probe"}
    refused = ask(
        client,
        "POST",
        f"pulls/{number}/reviews",
        json={
            "commit_id": pr["head"]["sha"],
            "event": "COMMENT",
            "body": "probe",
            "comments": [comment],
        },
    )
    return {
        "the permission answer names the account by number": level["user"]["id"] == me["id"],
        "the permission answer has a base permission and a role": {"permission", "role_name"}
        <= level.keys(),
        "the head names its repository and that repository's owner by number": isinstance(
            pr["head"]["repo"]["id"], int
        )
        and isinstance(pr["head"]["repo"]["owner"]["id"], int),
        "the diff comes as text": diff.startswith("diff --git "),
        "folders at the top of the archive": len(tops),
        "a comment on a line outside the diff is refused": refused.status_code,
    }


if __name__ == "__main__":
    token = key("GITHUB_TOKEN")
    repo, number = os.environ.get("GITHUB_REPO"), os.environ.get("GITHUB_PR")
    if not repo or not number:
        cannot_ask("GITHUB_REPO and GITHUB_PR are not set")
    try:
        with httpx.Client(
            base_url=f"https://api.github.com/repos/{repo}/",
            headers={"Authorization": f"Bearer {token}", "X-GitHub-Api-Version": "2022-11-28"},
            timeout=60,
        ) as client:
            seen = look(client, number)
    except httpx.TransportError as error:
        cannot_ask(type(error).__name__)
    compare(
        __file__,
        seen,
        skip={
            "a stale commit with a line comment is refused",
            "a stale commit without line comments is accepted",
            "a review without a commit is accepted",
        },
    )
