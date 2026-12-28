"""Read a unified diff. Pure."""

from __future__ import annotations

import re

_HUNK = re.compile(r"@@ -\d+(?:,(\d+))? \+(\d+)(?:,(\d+))? @@")


def _unquoted(name: str) -> str:
    """Git quotes a name with bytes outside ASCII, each as three octal digits."""
    if not (name.startswith('"') and name.endswith('"')):
        return name
    raw = name[1:-1].encode("latin-1", "replace").decode("unicode_escape")
    return raw.encode("latin-1", "replace").decode(errors="replace")


def diff_lines(diff: str) -> dict[str, set[int]]:
    """The new-side lines GitHub accepts a comment on, by file.

    Row counts come from each hunk's header, so a changed line that itself looks like a
    header ("+++ b/x") cannot move the count to another file."""
    lines: dict[str, set[int]] = {}
    path: str | None = None
    new = left = right = 0
    for row in diff.split("\n"):
        if left <= 0 and right <= 0:
            if row.startswith("+++ "):
                name = _unquoted(row[4:].rstrip("\t\r"))
                path = name[2:] if name.startswith("b/") else None
            elif hunk := _HUNK.match(row):
                left, new, right = int(hunk[1] or 1), int(hunk[2]), int(hunk[3] or 1)
            continue
        if row.startswith("\\"):
            continue
        if row.startswith("-"):
            left -= 1
            continue
        if path is not None:
            lines.setdefault(path, set()).add(new)
        new += 1
        right -= 1
        if not row.startswith("+"):
            left -= 1
    return lines
