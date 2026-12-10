"""One place answers a call to a tool the caller is not offered.

`middleware/not_offered.py` holds the answer (`NOT_OFFERED`), the refusal (`NotOffered`), the
one function that refuses (`not_offered`) and the middleware that turns a refusal into the
answer. Every other module of the MCP adapter refuses by calling `not_offered(...)`, and
neither the repo's scripts nor the demo (its code, its script and the operator's files) holds
the answer: the demo checks a refusal by its behaviour, not by its words. The scan reads each
file's text, so an alias, an attribute access or a copy of the words is caught as surely as a
plain use: an import line names the original even when it renames it. A script may handle an
SDK's own not-found error; only the MCP adapter refuses with one.
"""

from __future__ import annotations

import re
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path

import pytest
from daimon.adapters.mcp.middleware.not_offered import NOT_OFFERED

_REPO = Path(__file__).resolve().parents[4]
_MCP = "packages/adapters/mcp/daimon/adapters/mcp"
_HOME = f"{_MCP}/middleware/not_offered.py"
_THE_ANSWER = r"\bNOT_OFFERED\b|\bNotOffered\b|" + re.escape(NOT_OFFERED)
#: What only `not_offered.py` may hold: the answer, the refusal, the server's not-found error
#: a refusal is, and the answer's words.
_ONLY_THERE = re.compile(_THE_ANSWER + r"|\bNotFoundError\b")


@dataclass(frozen=True, slots=True)
class Area:
    """A folder the scan reads: the files it reads there, and what none of them may hold."""

    files: str
    holds_none_of: re.Pattern[str]


#: Where the scan reads, from the repo's root.
AREAS: Mapping[str, Area] = {
    _MCP: Area("*.py", _ONLY_THERE),
    "scripts": Area("*", re.compile(_THE_ANSWER)),
    "packages/testing/daimon/testing/demo": Area("*", re.compile(_THE_ANSWER)),
}
#: Lines elsewhere that name a not-found error without refusing anything, each with why.
_ALLOWED: Mapping[str, Mapping[str, str]] = {
    f"{_MCP}/middleware/mcp_identity.py": dict.fromkeys(
        (
            "from fastmcp.exceptions import AuthorizationError, NotFoundError, ToolError",
            "if isinstance(exc, (AuthorizationError, NotFoundError)):",
            "if isinstance(exc, (AuthorizationError, NotFoundError))",
        ),
        "the audit records a refusal as denied; it makes none",
    ),
    f"{_MCP}/watch_polling.py": dict.fromkeys(
        ("from anthropic import NotFoundError, PermissionDeniedError", "NotFoundError,"),
        "the Anthropic SDK's error for a missing session, not a refusal",
    ),
    f"{_MCP}/tools/agent_chat.py": {
        "except anthropic.NotFoundError as err:": "the Anthropic SDK's error, not a refusal",
    },
}


def answers_by_itself(
    source: str, allowed: Mapping[str, str] | None = None, pattern: re.Pattern[str] = _ONLY_THERE
) -> list[str]:
    """Each line of ``source`` that holds ``pattern`` (by default the answer, the refusal, a
    not-found error or the answer's words), by number; ``allowed`` lines aside."""
    return [
        f"{number}: {line.strip()}"
        for number, line in enumerate(source.splitlines(), start=1)
        if pattern.search(line) and line.strip() not in (allowed or {})
    ]


#: Ways a module might answer by itself, each of which the scan must catch.
BYPASSES: Mapping[str, str] = {
    "the answer by name": "return NOT_OFFERED",
    "the answer through its module": (
        "from daimon.adapters.mcp.middleware import not_offered as gate\nreturn gate.NOT_OFFERED"
    ),
    "the refusal under another name": (
        "from daimon.adapters.mcp.middleware.not_offered import NotOffered as Refused\n"
        "raise Refused('x')"
    ),
    "the server's error under another name": (
        "from fastmcp.exceptions import NotFoundError as Missing\nraise Missing('x')"
    ),
    "the server's error through its module": "raise fastmcp.exceptions.NotFoundError('x')",
    "a copy of the words": f"return {NOT_OFFERED!r}",
}


@pytest.mark.parametrize("bypass", list(BYPASSES))
def test_the_scan_catches_each_way_around_it(bypass: str) -> None:
    assert answers_by_itself(BYPASSES[bypass])


def test_the_scan_passes_the_one_way_to_refuse() -> None:
    """Calling `not_offered`, importing it, adding the middleware, and an error whose name
    only ends like the server's are not answers."""
    source = (
        "from daimon.adapters.mcp.middleware.not_offered import not_offered\n"
        "not_offered(tool.name)\n"
        "mcp.add_middleware(NotOfferedMiddleware())\n"
        "except ZoneInfoNotFoundError as err:\n"
    )
    assert answers_by_itself(source) == []


def answered_elsewhere(root: Path) -> dict[str, list[str]]:
    """Each file of ``AREAS`` under ``root``, but `not_offered.py` and compiled code, that
    answers by itself, with its lines."""
    return {
        relative: found
        for name, area in AREAS.items()
        for path in sorted((root / name).rglob(area.files))
        if path.is_file() and "__pycache__" not in path.parts
        if (relative := path.relative_to(root).as_posix()) != _HOME
        if (
            found := answers_by_itself(
                path.read_text(errors="replace"), _ALLOWED.get(relative), area.holds_none_of
            )
        )
    }


#: A line planted in a file of each area, and whether the scan finds it there.
PLANTED: Mapping[str, tuple[str, bool]] = {
    f"{_MCP}/tools/planted.py": (f"return {NOT_OFFERED!r}", True),
    f"{_MCP}/tools/missing.py": ("raise NotFoundError('x')", True),
    "scripts/planted.py": (f"print({NOT_OFFERED!r})", True),
    "scripts/ci/planted.sh": (f"echo '{NOT_OFFERED}'", True),
    "scripts/sdk.py": ("except anthropic.NotFoundError:", False),
    "packages/testing/daimon/testing/demo/driver.py": ("from x import NotOffered", True),
    "packages/testing/daimon/testing/demo/script.json": (f'{{"has": ["{NOT_OFFERED}"]}}', True),
    "packages/testing/daimon/testing/demo/files/first-1.yaml": (f"# {NOT_OFFERED}", True),
}


@pytest.mark.parametrize("planted", list(PLANTED))
def test_a_planted_line_is_found_where_it_answers(tmp_path: Path, planted: str) -> None:
    line, found = PLANTED[planted]
    (tmp_path / planted).parent.mkdir(parents=True)
    (tmp_path / planted).write_text(line + "\n")
    assert answered_elsewhere(tmp_path) == ({planted: [f"1: {line}"]} if found else {})


def test_only_the_not_offered_module_answers_a_tool_not_offered() -> None:
    assert answered_elsewhere(_REPO) == {}
    assert answers_by_itself((_REPO / _HOME).read_text()), "it is found where it is"
