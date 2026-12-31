"""One context mark shared by turn, tool, log, and error-reporting paths."""

from __future__ import annotations

import re
from collections.abc import Iterable, Iterator
from contextlib import contextmanager
from typing import Final
from uuid import UUID

import structlog
from mux.profiles import PROFILES

MARK: Final = "content_free"
WITHHELD: Final = "[content withheld]"
SAFE_DIAGNOSTICS: Final = frozenset(profile.provider for profile in PROFILES.values()) | frozenset(
    {
        "DEBUG",
        "INFO",
        "WARNING",
        "ERROR",
        "CRITICAL",
        "DEFAULT",
        "debug",
        "info",
        "warning",
        "error",
        "critical",
        "claude",
        "local",
        "retryable",
        "fatal",
        "session_lost",
        "daily_cap",
        "refused",
        "workflow.step_failed",
        "workflow.step.errored",
        "workflows.item.failed",
        "workflows.step.crashed",
        "workflow.run_failed",
        "turn.failed",
        "lead_intake.read_failed",
        "process.uncaught_exception",
        "mcp",
        "worker",
        "scheduler",
    }
)


_DECLARED: set[str] = set()
_DIAGNOSTIC_CODE: Final = re.compile(r"[a-z][a-z0-9_.]{2,63}")


def declare_safe(values: Iterable[str]) -> None:
    """Register fixed diagnostic codes from application source."""
    for value in values:
        if _DIAGNOSTIC_CODE.fullmatch(value) is None:
            raise ValueError(f"Invalid diagnostic code: {value!r}")
        _DECLARED.add(value)


def diagnostic_value(value: object) -> object:
    """Only closed shapes survive a marked diagnostic, regardless of field name."""
    if type(value) in (bool, int, float) or isinstance(value, UUID):
        return value
    if isinstance(value, str):
        if value in SAFE_DIAGNOSTICS or value in _DECLARED:
            return value
        try:
            identifier = UUID(value)
        except ValueError:
            return WITHHELD
        return value if str(identifier) == value else WITHHELD
    return WITHHELD


def declared_code(value: object) -> object:
    """A refusal code survives a marked diagnostic only as a declared member."""
    if isinstance(value, str) and (value in SAFE_DIAGNOSTICS or value in _DECLARED):
        return value
    return WITHHELD


def is_marked() -> bool:
    return structlog.contextvars.get_contextvars().get(MARK) is True


@contextmanager
def marked() -> Iterator[None]:
    """Keep the cut through this task and any tasks it starts; restore it on exit."""
    with structlog.contextvars.bound_contextvars(**{MARK: True}):
        yield
