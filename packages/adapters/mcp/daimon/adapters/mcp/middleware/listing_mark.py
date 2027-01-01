"""What a tool list says beside its tools: that the server could not decide them.

FastMCP's list middleware returns tools alone, so the gate leaves its word here and the server
class puts it in the result's `_meta`, which other clients ignore."""

from __future__ import annotations

from collections.abc import Iterator
from contextlib import contextmanager
from contextvars import ContextVar

from daimon.core.contained_run import Undecided

_MARKS: ContextVar[list[Undecided] | None] = ContextVar("listing_marks", default=None)


@contextmanager
def listing_marks() -> Iterator[list[Undecided]]:
    """The marks of the one list made inside."""
    marks: list[Undecided] = []
    token = _MARKS.set(marks)
    try:
        yield marks
    finally:
        _MARKS.reset(token)


def mark_undecided(reason: Undecided) -> None:
    if (marks := _MARKS.get()) is not None:
        marks.append(reason)
