"""Classify database failures by server code and connection failure type."""

from __future__ import annotations

import asyncio
import errno
import importlib
import socket
import sys

import asyncpg
import pytest
from daimon.core.db_transient import (
    database_failure_fields,
    database_failure_passes,
    is_database_io_failure,
    sqlstate,
)
from sqlalchemy import exc
from sqlalchemy.exc import DBAPIError, OperationalError, ProgrammingError
from sqlalchemy.exc import TimeoutError as PoolTimeoutError
from sqlalchemy.orm.exc import DetachedInstanceError


class ServerError(Exception):
    def __init__(self, sqlstate: str) -> None:
        super().__init__(sqlstate)
        self.sqlstate = sqlstate


@pytest.mark.parametrize(
    ("error", "retryable"),
    [
        (ConnectionRefusedError(), True),
        pytest.param(
            OSError(
                "Multiple exceptions: "
                f"[Errno {errno.ECONNREFUSED}] Connect call failed ('::1', 5432, 0, 0), "
                f"[Errno {errno.ECONNREFUSED}] Connect call failed ('192.0.2.1', 5432)"
            ),
            True,
            id="combined-refusal",
        ),
        pytest.param(
            OSError(
                "Multiple exceptions: "
                f"[Errno {errno.ECONNREFUSED}] Connect call failed ('192.0.2.1', 5432), "
                f"[Errno {errno.EACCES}] Permission denied"
            ),
            False,
            id="mixed-refusal-and-permission",
        ),
        pytest.param(
            OSError(
                "Multiple exceptions: "
                f"[Errno {errno.ECONNREFUSED}] Connect call failed ('192.0.2.1', 5432)"
            ),
            False,
            id="single-record-with-combined-prefix",
        ),
        pytest.param(
            ExceptionGroup(
                "create_connection failed",
                [
                    ConnectionRefusedError(errno.ECONNREFUSED, "refused"),
                    ConnectionRefusedError(errno.ECONNREFUSED, "refused"),
                ],
            ),
            True,
            id="structured-refusals",
        ),
        pytest.param(
            ExceptionGroup(
                "create_connection failed",
                [
                    ConnectionRefusedError(errno.ECONNREFUSED, "refused"),
                    PermissionError(errno.EACCES, "permission denied"),
                ],
            ),
            False,
            id="mixed-structured-errors",
        ),
        (TimeoutError(), True),
        (OSError(errno.ENETDOWN, "network down"), True),
        (OSError(errno.ENETUNREACH, "network unreachable"), True),
        (OSError(errno.EHOSTUNREACH, "host unreachable"), True),
        (socket.gaierror(socket.EAI_AGAIN, "temporary DNS failure"), True),
        (socket.gaierror(socket.EAI_NONAME, "unknown host"), False),
        (PermissionError(errno.EACCES, "permission denied"), False),
        (FileNotFoundError(errno.ENOENT, "missing file"), False),
        (OSError("unclassified failure"), False),
    ],
)
def test_only_network_errors_can_retry_during_database_io(
    error: Exception, retryable: bool
) -> None:
    assert database_failure_passes(error, during_database_io=True) is retryable
    assert database_failure_passes(error) is False


@pytest.mark.parametrize(
    ("error", "retryable"),
    [
        (OperationalError(None, None, ServerError("08P01")), False),
        (OperationalError(None, None, ServerError("55P03")), True),
        (OperationalError(None, None, ServerError("57014")), True),
        (OperationalError(None, None, ServerError("25P03")), True),
        (OperationalError(None, None, ServerError("53300")), True),
        (OperationalError(None, None, OSError()), True),
        (PoolTimeoutError(), True),
        (DBAPIError(None, None, ConnectionError(), connection_invalidated=True), True),
        (ProgrammingError(None, None, ValueError()), False),
    ],
)
def test_database_failures_keep_server_code_precedence(error: Exception, retryable: bool) -> None:
    assert database_failure_passes(error) is retryable


class FutureOSFailure(OSError):
    pass


def descendants(root):
    yield root
    for child in root.__subclasses__():
        yield from descendants(child)


def database_failures():
    for module in (
        "dbm",
        "gzip",
        "http.client",
        "http.cookiejar",
        "io",
        "shutil",
        "signal",
        "smtplib",
        "socket",
        "ssl",
        "urllib.error",
    ):
        importlib.import_module(module)

    classes = {
        cls
        for cls in descendants(OSError)
        if cls.__module__.partition(".")[0] in sys.stdlib_module_names
    }
    numbers = set(errno.errorcode) | {
        value for name, value in vars(errno).items() if name.startswith("E") and type(value) is int
    }
    for cls in classes:
        yield OSError.__new__(cls)
        for number in numbers:
            yield OSError.__new__(cls, number, "injected")

    driver_errors = {
        cls
        for cls in vars(asyncpg.exceptions).values()
        if isinstance(cls, type) and issubclass(cls, Exception) and not issubclass(cls, Warning)
    }
    for cls in driver_errors:
        yield cls("injected")

    yield FutureOSFailure(max(numbers) + 1, "opaque")

    linked = OSError("opaque")
    linked.__cause__ = ValueError("cause")
    linked.__context__ = RuntimeError("context")
    yield linked

    yield ProgrammingError("SELECT", {}, ServerError("42501"))
    yield ProgrammingError("SELECT", {}, ValueError("driver"))

    pending = exc.PendingRollbackError("transaction failed")
    assert sqlstate(pending) is None
    yield pending

    yield PoolTimeoutError("pool")
    yield exc.DisconnectionError("disconnect")
    yield exc.StatementError("wrapped", None, None, OSError("opaque"))
    yield ServerError("42501")

    yield ExceptionGroup(
        "opaque",
        [
            PermissionError(),
            ExceptionGroup("nested", [TimeoutError(), ConnectionRefusedError()]),
        ],
    )


def propagation_cases():
    class Empty(ExceptionGroup):
        @property
        def exceptions(self):
            return ()

    yield from (
        asyncio.CancelledError(),
        KeyboardInterrupt(),
        SystemExit(),
        GeneratorExit(),
        RuntimeError("bug"),
        TypeError("bug"),
        AssertionError("bug"),
        AttributeError("bug"),
        KeyError("bug"),
        ValueError("bug"),
        exc.ArgumentError("bug"),
        exc.CompileError("bug"),
        exc.InvalidRequestError("bug"),
        exc.MissingGreenlet("bug"),
        exc.IdentifierError("bug"),
        DetachedInstanceError("bug"),
        exc.NoResultFound("bug"),
        exc.StatementError("bind", None, None, TypeError("bug")),
        Empty("empty", [OSError()]),
        ExceptionGroup(
            "mixed",
            [OSError(), ExceptionGroup("inner", [RuntimeError("bug")])],
        ),
        BaseExceptionGroup("cancel", [OSError(), asyncio.CancelledError()]),
    )


def test_database_failure_families():
    for error in database_failures():
        assert is_database_io_failure(error), type(error)
        assert database_failure_fields(error)["error_type"] == type(error).__qualname__


def test_database_boundary_excludes_caller_errors():
    for error in propagation_cases():
        assert not is_database_io_failure(error), type(error)
    assert not is_database_io_failure(exc.MultipleResultsFound("bug"))


def test_database_diagnostics_are_structured_and_redacted():
    secret = "synthetic-private-input"
    permission = PermissionError(errno.EACCES, secret, "/private/ca.pem")
    wrapped = ProgrammingError("SELECT private", {}, ServerError("42501"))
    wrapped_os = OperationalError("SELECT private", {}, permission)

    assert database_failure_fields(permission) == {
        "error_type": "PermissionError",
        "errno": errno.EACCES,
    }
    assert database_failure_fields(wrapped) == {
        "error_type": "ProgrammingError",
        "sqlstate": "42501",
    }
    assert database_failure_fields(wrapped_os) == {
        "error_type": "OperationalError",
        "errno": errno.EACCES,
    }
    assert database_failure_fields(ServerError(secret)) == {"error_type": "ServerError"}
    assert database_failure_fields(asyncpg.InterfaceError(secret)) == {
        "error_type": "InterfaceError",
    }
    group = ExceptionGroup(secret, [permission, ExceptionGroup(secret, [wrapped])])
    assert database_failure_fields(group) == {
        "error_type": "ExceptionGroup",
        "members": [
            {"error_type": "PermissionError", "errno": errno.EACCES},
            {
                "error_type": "ExceptionGroup",
                "members": [{"error_type": "ProgrammingError", "sqlstate": "42501"}],
            },
        ],
    }


def test_database_failure_cycles():
    a = exc.StatementError("a", None, None, None)
    b = exc.StatementError("b", None, None, a)
    a.orig = b
    assert is_database_io_failure(a) is False

    group = ExceptionGroup("g", [a])
    a.orig = group
    assert is_database_io_failure(group) is False
    assert is_database_io_failure(a) is False


def unreadable_failure():
    class BrokenCode(Exception):
        @property
        def sqlstate(self):
            raise RuntimeError("private")

    return ExceptionGroup("g", [OSError(), OperationalError(None, None, BrokenCode())])


def test_diagnostic_fallback():
    assert database_failure_fields(unreadable_failure()) == {"error_type": "ExceptionGroup"}


def test_member_bound():
    error = OSError()
    for _ in range(1100):
        error = ExceptionGroup("g", [error])
    assert is_database_io_failure(error)
    expected = {"error_type": "ExceptionGroup"}
    for _ in range(31):
        expected = {"error_type": "ExceptionGroup", "members": [expected]}
    assert database_failure_fields(error) == expected
    wide = ExceptionGroup("g", [OSError() for _ in range(40)])
    assert database_failure_fields(wide)["members"] == [{"error_type": "OSError"}] * 31
