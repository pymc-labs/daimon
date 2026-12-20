"""Classify database failures by server code and connection failure type."""

from __future__ import annotations

import errno
import socket

import pytest
from daimon.core.db_transient import database_failure_passes
from sqlalchemy.exc import DBAPIError, OperationalError, ProgrammingError
from sqlalchemy.exc import TimeoutError as PoolTimeoutError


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
        (OperationalError(None, None, ServerError("53300")), True),
        (OperationalError(None, None, OSError()), True),
        (PoolTimeoutError(), True),
        (DBAPIError(None, None, ConnectionError(), connection_invalidated=True), True),
        (ProgrammingError(None, None, ValueError()), False),
    ],
)
def test_database_failures_keep_server_code_precedence(error: Exception, retryable: bool) -> None:
    assert database_failure_passes(error) is retryable
