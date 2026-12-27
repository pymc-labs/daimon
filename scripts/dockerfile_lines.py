"""Read Dockerfile instructions with continuations and their source line numbers."""

from __future__ import annotations

import re
from pathlib import Path

DIRECTIVE = re.compile(r"^\s*#\s*([a-z][a-z0-9_-]*)\s*=\s*(.*?)\s*$", re.IGNORECASE)


def read_dockerfile(path: Path) -> tuple[list[tuple[int, str, str]], list[tuple[int, str]]]:
    text = path.read_text()
    directives: list[tuple[int, str, str]] = []
    for number, line in enumerate(text.splitlines(), 1):
        if match := DIRECTIVE.fullmatch(line):
            directives.append((number, match[1].lower(), match[2]))
        else:
            break

    lines: list[tuple[int, str]] = []
    pending = ""
    continuing = False
    start = 1
    for number, line in enumerate(text.splitlines(), 1):
        if line.lstrip().startswith("#"):
            continue
        if not line.strip() and continuing:
            continue
        if not continuing:
            start = number
        content = line.rstrip()
        if content.endswith("\\"):
            pending += content[:-1] + " "
            continuing = True
            continue
        lines.append((start, pending + content))
        pending = ""
        continuing = False
    if continuing:
        lines.append((start, pending))
    return directives, lines


def logical_lines(path: Path) -> list[tuple[int, str]]:
    return read_dockerfile(path)[1]
