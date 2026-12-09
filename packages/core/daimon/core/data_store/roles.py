"""The group roles the store runs as, by the name the store's migration gives them."""

from __future__ import annotations

import re
from collections.abc import Generator
from contextlib import contextmanager
from typing import Literal

from daimon.core.errors import DaimonError

__all__ = [
    "BadRolePrefix",
    "app_role",
    "reader_role",
    "role_prefix",
    "use_role_prefix",
    "view_owner_role",
    "writer_role",
]

_PREFIX = re.compile(r"[a-z][a-z0-9_]{0,24}")
_prefix = ""


class BadRolePrefix(DaimonError, ValueError):
    """A role prefix that is not lower-case letters, digits and underscores."""

    code: Literal["bad_role_prefix"] = "bad_role_prefix"


def use_role_prefix(prefix: str) -> None:
    """Name the roles with a prefix, as ``alembic -x role_prefix=<prefix>`` created them.

    For tests that share a server and own their roles; a deployment passes none.
    """
    global _prefix
    if prefix and not _PREFIX.fullmatch(prefix):
        raise BadRolePrefix(f"a role prefix is lower-case letters, digits and _: {prefix!r}")
    _prefix = prefix


@contextmanager
def role_prefix(prefix: str) -> Generator[None]:
    """Name the roles with ``prefix`` inside the block, and as before after it: for a step
    that runs in a process whose roles are named otherwise, such as a test's."""
    global _prefix
    before = _prefix
    use_role_prefix(prefix)
    try:
        yield
    finally:
        _prefix = before


def reader_role() -> str:
    """The NOLOGIN role every read switches to; it holds no table, only the views."""
    return f"{_prefix}daimon_data_read"


def app_role() -> str:
    """The group whose members read the tables of main's that the store's migration names."""
    return f"{_prefix}daimon_app"


def writer_role() -> str:
    """The group whose row rules let the application write the ``data`` schema."""
    return f"{_prefix}daimon_data_write"


def view_owner_role() -> str:
    """The NOLOGIN role that owns the views; their row rules are its."""
    return f"{_prefix}daimon_data_view_owner"
