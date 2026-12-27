"""Read Dockerfile instructions with continuations and their source line numbers."""

from __future__ import annotations

from pathlib import Path


def logical_lines(path: Path) -> list[tuple[int, str]]:
    lines: list[tuple[int, str]] = []
    pending = ""
    start = 1
    for number, line in enumerate(path.read_text().splitlines(), 1):
        if not pending:
            start = number
        content = line.lstrip() if pending else line
        if content.endswith("\\"):
            pending += content[:-1]
            continue
        lines.append((start, pending + content))
        pending = ""
    if pending:
        lines.append((start, pending))
    return lines
