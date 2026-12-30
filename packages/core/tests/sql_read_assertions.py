"""Assertions for selection reads captured from the database engine."""

from __future__ import annotations

import re
from collections.abc import Sequence

_ROW_LOCK = re.compile(r"\bFOR\s+(?:(?:NO\s+KEY\s+)?UPDATE|(?:KEY\s+)?SHARE)\b", re.I)
_TABLE_LOCK = re.compile(r"\bLOCK\s+TABLE\b", re.I)


def assert_read_only_selects(statements: Sequence[str]) -> None:
    assert statements, "the read path issued no statements"
    for statement in statements:
        assert "advisory" not in statement.lower(), statement
        assert not _ROW_LOCK.search(statement), statement
        assert not _TABLE_LOCK.search(statement), statement
        assert re.match(r"\s*SELECT\b", statement, re.I), statement
