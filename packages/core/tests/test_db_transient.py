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
def test_only_network_errors_can_retry_during_database_io(error: OSError, retryable: bool) -> None:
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
