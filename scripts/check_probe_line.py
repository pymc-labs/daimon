"""Warn when a pull request description leaves its Probe: line empty."""

import json
import os
import re
from pathlib import Path


def said(body: str) -> bool:
    """Ignore the template's HTML comments, including an unclosed comment."""
    visible = re.sub(r"<!--.*?(?:-->|\Z)", "", body, flags=re.DOTALL)
    return any(line.startswith("Probe:") and line[6:].strip() for line in visible.splitlines())


def main() -> None:
    body = os.environ.get("PR_BODY")
    if body is None and (event := os.environ.get("GITHUB_EVENT_PATH")):
        payload = json.loads(Path(event).read_text(encoding="utf-8"))
        body = payload.get("pull_request", {}).get("body")
    if not said(body or ""):
        message = "Fill in the PR description's Probe: line. Use none: <why> if no probe applies."
        prefix = (
            "::warning title=Probe line::"
            if os.environ.get("GITHUB_ACTIONS") == "true"
            else "Advice: "
        )
        print(prefix + message)


if __name__ == "__main__":
    main()
