"""Assertions for selection reads captured from the database engine."""

from __future__ import annotations

from collections.abc import Sequence


def assert_read_only_selects(statements: Sequence[str]) -> None:
    assert statements, "the read path issued no statements"
    for statement in statements:
        normalized = " ".join(statement.lower().split())
        assert normalized.startswith("select"), statement
        for lock in (
            "pg_advisory",
            "for update",
            "for no key update",
            "for share",
            "for key share",
        ):
            assert lock not in normalized, statement
