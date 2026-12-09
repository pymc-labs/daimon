"""One place answers a call to a tool the caller is not offered.

`middleware/not_offered.py` holds the answer (`NOT_OFFERED`), the refusal (`NotOffered`), the
one function that refuses (`not_offered`) and the middleware that turns a refusal into the
answer. Every other module of the MCP adapter refuses by calling `not_offered(...)`. The scan
reads each module's text, so an alias, an attribute access or a copy of the words is caught
as surely as a plain use: an import line names the original even when it renames it.
"""

from __future__ import annotations

import re
from collections.abc import Mapping
from pathlib import Path

import pytest
from daimon.adapters.mcp.middleware.not_offered import NOT_OFFERED

_SRC = Path(__file__).resolve().parents[1] / "daimon" / "adapters" / "mcp"
_HOME = Path("middleware") / "not_offered.py"
#: What only `not_offered.py` may hold: the answer, the refusal, the server's not-found error
#: a refusal is, and the answer's words.
_ONLY_THERE = re.compile(
    r"\bNOT_OFFERED\b|\bNotOffered\b|\bNotFoundError\b|" + re.escape(NOT_OFFERED)
)
#: Lines elsewhere that name a not-found error without refusing anything, each with why.
_ALLOWED: Mapping[str, Mapping[str, str]] = {
    "middleware/mcp_identity.py": dict.fromkeys(
        (
            "from fastmcp.exceptions import AuthorizationError, NotFoundError, ToolError",
            "if isinstance(exc, (AuthorizationError, NotFoundError)):",
            "if isinstance(exc, (AuthorizationError, NotFoundError))",
        ),
        "the audit records a refusal as denied; it makes none",
    ),
    "watch_polling.py": dict.fromkeys(
        ("from anthropic import NotFoundError, PermissionDeniedError", "NotFoundError,"),
        "the Anthropic SDK's error for a missing session, not a refusal",
    ),
    "tools/agent_chat.py": {
        "except anthropic.NotFoundError as err:": "the Anthropic SDK's error, not a refusal",
    },
}


def answers_by_itself(source: str, allowed: Mapping[str, str] | None = None) -> list[str]:
    """Each line of ``source`` that names the answer, the refusal or a not-found error, or
    holds the answer's words, by number; ``allowed`` lines aside."""
    return [
        f"{number}: {line.strip()}"
        for number, line in enumerate(source.splitlines(), start=1)
        if _ONLY_THERE.search(line) and line.strip() not in (allowed or {})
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


def test_only_the_not_offered_module_answers_a_tool_not_offered() -> None:
    elsewhere = {
        str(relative): found
        for path in sorted(_SRC.rglob("*.py"))
        if (relative := path.relative_to(_SRC)) != _HOME
        if (found := answers_by_itself(path.read_text(), _ALLOWED.get(str(relative))))
    }
    assert elsewhere == {}
    assert answers_by_itself((_SRC / _HOME).read_text()), "it is found where it is"
