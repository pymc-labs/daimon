"""Stdlib log records, shutdown flag and uncaught exceptions render as one JSON line each."""

from __future__ import annotations

import io
import json
import logging
import sys
import threading
from collections.abc import Iterator
from types import SimpleNamespace

import pytest
import structlog
from daimon.core.logging_setup import (
    ERROR_TEXT_LIMIT,
    clear_process_state,
    configure_log_level,
    configure_logging,
    install_excepthooks,
    json_line_formatter,
    mark_shutting_down,
)
from daimon.core.observability import install_log_redaction, set_unraisable_logger


@pytest.fixture(autouse=True)
def isolated_process_state(monkeypatch: pytest.MonkeyPatch) -> Iterator[None]:
    monkeypatch.setattr(sys, "excepthook", sys.excepthook)
    monkeypatch.setattr(threading, "excepthook", threading.excepthook)
    clear_process_state()
    yield
    clear_process_state()
    set_unraisable_logger(None)
    structlog.reset_defaults()


@pytest.fixture
def stdlib_lines() -> Iterator[tuple[logging.Logger, io.StringIO]]:
    """A logger whose handler renders like the one `configure_logging` installs."""
    install_log_redaction()
    stream = io.StringIO()
    handler = logging.StreamHandler(stream)
    handler.setFormatter(json_line_formatter())
    logger = logging.getLogger("daimon.test.stdlib_json")
    logger.addHandler(handler)
    logger.setLevel(logging.DEBUG)
    logger.propagate = False
    try:
        yield logger, stream
    finally:
        logger.removeHandler(handler)


def _only_line(stream: io.StringIO) -> dict[str, object]:
    lines = stream.getvalue().splitlines()
    assert len(lines) == 1, f"one record must be one line, got {lines!r}"
    return json.loads(lines[0])


def test_stdlib_record_is_one_json_line_with_contract_fields(
    stdlib_lines: tuple[logging.Logger, io.StringIO],
) -> None:
    logger, stream = stdlib_lines

    logger.warning("connection to %s dropped (100%% sure)", "gateway")

    record = _only_line(stream)
    assert record["event"] == "connection to gateway dropped (100% sure)"
    assert record["logger"] == "daimon.test.stdlib_json"
    assert record["level"] == "warning"
    assert record["severity"] == "WARNING"
    assert str(record["timestamp"]).endswith("Z")
    assert "exception" not in record
    assert "shutting_down" not in record


def test_a_long_error_field_is_capped_on_the_structlog_path(
    capsys: pytest.CaptureFixture[str],
) -> None:
    configure_log_level("INFO")
    structlog.get_logger().warning("job.failed", error="x" * 5000, reason="y" * 5000)

    line = json.loads(capsys.readouterr().out)
    assert len(line["error"]) <= ERROR_TEXT_LIMIT + 3, "error text is bounded"
    assert line["error"].startswith("x" * 100), "the start of the text is kept"
    assert len(line["reason"]) == 5000, "only the error field is capped"


def test_a_short_error_field_is_left_alone(capsys: pytest.CaptureFixture[str]) -> None:
    configure_log_level("INFO")
    structlog.get_logger().warning("job.failed", error="boom")

    assert json.loads(capsys.readouterr().out)["error"] == "boom"


@pytest.mark.parametrize(
    ("level", "severity"),
    [
        (logging.DEBUG, "DEBUG"),
        (logging.INFO, "INFO"),
        (logging.WARNING, "WARNING"),
        (logging.ERROR, "ERROR"),
        (logging.CRITICAL, "CRITICAL"),
    ],
)
def test_stdlib_severity_follows_the_level(
    stdlib_lines: tuple[logging.Logger, io.StringIO], level: int, severity: str
) -> None:
    logger, stream = stdlib_lines

    logger.log(level, "line")

    assert _only_line(stream)["severity"] == severity


def test_stdlib_exception_is_one_line_with_a_structured_exception(
    stdlib_lines: tuple[logging.Logger, io.StringIO],
) -> None:
    logger, stream = stdlib_lines

    try:
        raise ValueError("boom\nsecond line")
    except ValueError:
        logger.exception("task failed")

    rendered = stream.getvalue()
    assert rendered.count("\n") == 1, "a traceback must not spill onto more lines"
    assert "Traceback (most recent call last)" not in rendered
    record = json.loads(rendered)
    assert record["event"] == "task failed"
    assert record["severity"] == "ERROR"
    exception = record["exception"]
    assert isinstance(exception, list)
    assert exception[0]["exc_type"] == "ValueError"
    assert exception[0]["frames"], "stack locations stay available"
    assert not any(frame.get("locals") for frame in exception[0]["frames"])


def test_stdlib_exception_text_and_message_are_still_redacted(
    stdlib_lines: tuple[logging.Logger, io.StringIO],
) -> None:
    logger, stream = stdlib_lines
    secret = "sk-ant-api03-" + "a1B2c3D4e5F6" * 4

    try:
        raise RuntimeError(f"upstream said api_key={secret}")
    except RuntimeError:
        logger.exception("call failed with token=%s", secret)

    rendered = stream.getvalue()
    assert secret not in rendered
    assert rendered.count("\n") == 1
    json.loads(rendered)


def test_shutting_down_is_flagged_on_every_later_line(
    stdlib_lines: tuple[logging.Logger, io.StringIO], capsys: pytest.CaptureFixture[str]
) -> None:
    logger, stream = stdlib_lines
    configure_log_level("INFO")
    structlog.get_logger().info("before")
    logger.info("before")
    before = json.loads(capsys.readouterr().out)
    assert "shutting_down" not in before
    assert "shutting_down" not in _only_line(stream)

    mark_shutting_down()
    stream.seek(0)
    stream.truncate()
    structlog.get_logger().info("after")
    logger.info("after")

    assert json.loads(capsys.readouterr().out)["shutting_down"] is True
    assert _only_line(stream)["shutting_down"] is True


def test_uncaught_exception_in_the_main_thread_is_logged_critical(
    capsys: pytest.CaptureFixture[str],
) -> None:
    configure_log_level("INFO")
    install_excepthooks()

    try:
        raise RuntimeError("fatal")
    except RuntimeError:
        sys.excepthook(*sys.exc_info())  # pyright: ignore[reportArgumentType]

    (line,) = capsys.readouterr().out.splitlines()
    record = json.loads(line)
    assert record["event"] == "process.uncaught_exception"
    assert record["level"] == "critical"
    assert record["severity"] == "CRITICAL"
    assert record["exception"][0]["exc_type"] == "RuntimeError"


def test_uncaught_exception_in_a_thread_is_logged_but_system_exit_is_not(
    capsys: pytest.CaptureFixture[str],
) -> None:
    configure_log_level("INFO")
    install_excepthooks()

    def fail() -> None:
        raise KeyError("worker")

    def leave() -> None:
        raise SystemExit(0)

    for target in (fail, leave):
        worker = threading.Thread(target=target)
        worker.start()
        worker.join()

    (line,) = capsys.readouterr().out.splitlines()
    record = json.loads(line)
    assert record["event"] == "process.uncaught_exception"
    assert record["exception"][0]["exc_type"] == "KeyError"


def test_every_line_is_one_write_and_names_its_process(monkeypatch: pytest.MonkeyPatch) -> None:
    writes: list[str] = []

    class Output(io.StringIO):
        def write(self, text: str, /) -> int:
            writes.append(text)
            return len(text)

    root = logging.getLogger()
    saved_root = root.handlers[:]
    root.handlers.clear()  # as in a deployment: nothing else is attached yet
    monkeypatch.setattr(sys, "stdout", Output())
    monkeypatch.setattr(sys, "stderr", Output())
    try:
        # A forked service configures logging again, over what its parent set.
        for process in ("services", "slack"):
            configure_logging("INFO", process=process)
            structlog.get_logger().info("ours")
            structlog.get_logger().info("ours", process="own")
            logging.getLogger("library").warning("theirs")
    finally:
        root.handlers[:] = saved_root

    assert all(text.endswith("\n") for text in writes), "a line and its end go out together"
    assert [(line["event"], line["process"]) for line in map(json.loads, writes)] == [
        ("ours", "services"),
        ("ours", "own"),
        ("theirs", "services"),
        ("ours", "slack"),
        ("ours", "own"),
        ("theirs", "slack"),
    ], "each line names its process unless it names one itself"


def test_configure_logging_renders_library_output_and_uvicorn_as_json(
    capsys: pytest.CaptureFixture[str],
) -> None:
    root = logging.getLogger()
    access = logging.getLogger("uvicorn.access")
    saved_root, saved_access = root.handlers[:], access.handlers[:]
    saved_level = access.level
    access.setLevel(logging.INFO)  # uvicorn sets this when it configures logging
    uvicorn_stream = io.StringIO()
    access.addHandler(logging.StreamHandler(uvicorn_stream))
    root.handlers.clear()  # as in a deployment: nothing else is attached yet
    try:
        configure_logging("INFO", process="test")
        try:
            raise OSError("socket closed")
        except OSError:
            logging.getLogger("discord.client").exception("Attempting a reconnect")
        access.info(
            '%s - "%s %s HTTP/%s" %d',
            "203.0.113.7:5000",
            "GET",
            "/uploads/abcdefghijklmnopqrstuvwxyz0123456789",
            "1.1",
            200,
        )
    finally:
        added = [h for h in root.handlers if h not in saved_root]
        for handler in added:
            root.removeHandler(handler)
        root.handlers[:] = saved_root
        access.handlers[:] = saved_access
        access.setLevel(saved_level)

    (library_line,) = capsys.readouterr().err.splitlines()
    library = json.loads(library_line)
    assert library["event"] == "Attempting a reconnect"
    assert library["logger"] == "discord.client"
    assert library["exception"][0]["exc_type"] == "OSError"
    uvicorn_record = json.loads(uvicorn_stream.getvalue())
    assert uvicorn_record["logger"] == "uvicorn.access"
    assert uvicorn_record["severity"] == "INFO"
    assert "abcdefghijklmnopqrstuvwxyz0123456789" not in uvicorn_stream.getvalue()
    assert "203.0.113.7" not in uvicorn_stream.getvalue(), "no client address in the access line"
    assert "GET" in uvicorn_record["event"] and "200" in uvicorn_record["event"]


def _unraisable(
    exc_type: type[BaseException],
    exc: BaseException,
    tb: object,
    message: str,
    obj: object,
) -> sys.UnraisableHookArgs:
    return SimpleNamespace(  # pyright: ignore[reportReturnType]  # the real type cannot be built
        exc_type=exc_type, exc_value=exc, exc_traceback=tb, err_msg=message, object=obj
    )


def test_an_unraisable_exception_is_one_structured_line_with_a_redacted_where(
    capsys: pytest.CaptureFixture[str],
) -> None:
    install_log_redaction()
    configure_logging("INFO", process="test")
    secret = "sk-ant-api03-" + "a1B2c3D4e5F6" * 4

    class Holder:
        def __repr__(self) -> str:
            return f"<Holder api_key={secret}>"

    try:
        raise ValueError(f"cleanup failed, token={secret}")
    except ValueError as exc:
        sys.unraisablehook(
            _unraisable(*(type(exc), exc, exc.__traceback__, "Exception ignored in", Holder()))
        )

    captured = capsys.readouterr()
    (line,) = captured.out.splitlines()
    assert captured.err == ""
    record = json.loads(line)
    assert record["event"] == "process.unraisable_exception"
    assert record["level"] == "error"
    assert record["severity"] == "ERROR"
    assert str(record["where"]).startswith("Exception ignored in: <Holder")
    assert record["exception"][0]["exc_type"] == "ValueError"
    assert secret not in line


def test_the_unraisable_hook_prints_redacted_text_until_the_json_chain_is_configured(
    capfd: pytest.CaptureFixture[str],
) -> None:
    install_log_redaction()
    set_unraisable_logger(None)
    try:
        raise ValueError("cleanup failed")
    except ValueError as exc:
        sys.unraisablehook(
            _unraisable(*(type(exc), exc, exc.__traceback__, "Exception ignored in", None))
        )

    err = capfd.readouterr().err
    assert "Exception ignored in" in err and "ValueError" in err
    assert err.count("\n") > 1, "the console form stays multi-line"


def test_any_non_json_handler_on_the_fastmcp_logger_is_replaced(
    capsys: pytest.CaptureFixture[str],
) -> None:
    fastmcp_logger = logging.getLogger("fastmcp")
    saved, saved_propagate = fastmcp_logger.handlers[:], fastmcp_logger.propagate
    plain = logging.StreamHandler(io.StringIO())
    fastmcp_logger.handlers[:] = [plain]
    try:
        configure_logging("INFO", process="test")
        configure_logging("INFO", process="test")  # a second call leaves the JSON handler alone
        assert plain not in fastmcp_logger.handlers
        assert len(fastmcp_logger.handlers) == 1
        try:
            raise OSError("closed")
        except OSError:
            logging.getLogger("fastmcp.server.server").exception("Error calling tool 'x'")
    finally:
        fastmcp_logger.handlers[:] = saved
        fastmcp_logger.propagate = saved_propagate

    (line,) = capsys.readouterr().err.splitlines()
    record = json.loads(line)
    assert record["event"] == "Error calling tool 'x'"
    assert record["exception"][0]["exc_type"] == "OSError"
