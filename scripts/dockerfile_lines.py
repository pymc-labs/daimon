"""Read Dockerfile instructions with continuations and their source line numbers."""

from __future__ import annotations

from pathlib import Path


def logical_lines(path: Path) -> list[tuple[int, str]]:
    lines: list[tuple[int, str]] = []
    pending = ""
    continuing = False
    start = 1
    for number, line in enumerate(path.read_text().splitlines(), 1):
        if line.lstrip().startswith("#"):
            continue
        if not line.strip() and continuing:
            continue
        if not continuing:
            start = number
        content = line.lstrip() if continuing else line
        content = content.rstrip()
        if content.endswith("\\"):
            pending += content[:-1]
            continuing = True
            continue
        lines.append((start, pending + content))
        pending = ""
        continuing = False
    if continuing:
        lines.append((start, pending))
    return lines
