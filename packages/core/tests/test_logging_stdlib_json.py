"""Stdlib log records, shutdown flag and uncaught exceptions render as one JSON line each."""

from __future__ import annotations

import asyncio
import io
import json
import logging
import re
import sys
import threading
from collections.abc import Iterable, Iterator
from datetime import UTC, datetime
from types import SimpleNamespace

import pytest
import structlog
from daimon.core import lead_intake_service
from daimon.core.content_free_logs import marked
from daimon.core.logging_setup import (
    ERROR_TEXT_LIMIT,
    clear_process_state,
    configure_log_level,
    configure_logging,
    cut_marked_content,
    install_excepthooks,
    json_line_formatter,
    mark_foreign_log,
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


def test_marked_structlog_and_stdlib_lines_cut_free_text(
    stdlib_lines: tuple[logging.Logger, io.StringIO],
    capsys: pytest.CaptureFixture[str],
) -> None:
    marker = "PRIVATE_MAIL_MARKER_90fa3"
    configure_log_level("INFO")
    logger, stdlib_stream = stdlib_lines
    with structlog.contextvars.bound_contextvars(content_free=True):
        try:
            raise RuntimeError(f"provider quoted {marker}")
        except RuntimeError:
            structlog.get_logger().exception(
                "turn.failed", error=f"provider quoted {marker}", kind="upstream", count=2
            )
            logger.exception("tool quoted %s", marker)

    rendered = capsys.readouterr().out + stdlib_stream.getvalue()
    assert marker not in rendered
    lines = [json.loads(line) for line in rendered.splitlines()]
    assert len(lines) == 2
    assert {line["event"] for line in lines} == {"turn.failed", "[content withheld]"}
    assert lines[1]["logger"] == "daimon.test.stdlib_json"
    assert lines[1]["exception"] == [
        {"exc_type": "RuntimeError", "exc_value": "[content withheld]"}
    ]
    assert lines[0]["error"] == "[content withheld]"
    assert all(str(line["timestamp"]).endswith("Z") for line in lines)
    assert lines[0]["kind"] == "[content withheld]" and lines[0]["count"] == 2
    assert all(marker not in json.dumps(line.get("exception")) for line in lines)


def test_unmarked_log_processors_leave_the_original_line_untouched(
    stdlib_lines: tuple[logging.Logger, io.StringIO],
    capsys: pytest.CaptureFixture[str],
) -> None:
    event = {"event": "turn.failed", "error": "ordinary words"}
    assert cut_marked_content(None, "warning", event) is event
    assert mark_foreign_log(None, "warning", event) is event
    assert event == {"event": "turn.failed", "error": "ordinary words"}

    configure_log_level("INFO")
    structlog.get_logger().warning("turn.failed", error="ordinary words")
    logger, stream = stdlib_lines
    logger.warning("connection to %s dropped", "gateway")
    structured = re.sub(r'"timestamp": "[^"]+"', '"timestamp": "<time>"', capsys.readouterr().out)
    standard = re.sub(r'"timestamp": "[^"]+"', '"timestamp": "<time>"', stream.getvalue())
    assert structured == (
        '{"error": "ordinary words", "event": "turn.failed", "level": "warning", '
        '"severity": "WARNING", "timestamp": "<time>"}\n'
    )
    assert standard == (
        '{"event": "connection to gateway dropped", "logger": "daimon.test.stdlib_json", '
        '"level": "warning", "severity": "WARNING", "timestamp": "<time>"}\n'
    )


async def test_mark_follows_a_child_task_after_its_parent_scope_exits(
    capsys: pytest.CaptureFixture[str],
) -> None:
    marker = "PRIVATE_MAIL_MARKER_b806d"
    ready = asyncio.Event()
    configure_log_level("INFO")

    async def later() -> None:
        await ready.wait()
        structlog.get_logger().warning("turn.failed", error=marker)

    with structlog.contextvars.bound_contextvars(content_free=True):
        task = asyncio.create_task(later())
    ready.set()
    await task
    assert marker not in capsys.readouterr().out


def test_an_unlisted_marked_log_field_cannot_emit_its_text(
    capsys: pytest.CaptureFixture[str],
) -> None:
    marker = "PRIVATE_MAIL_MARKER_298f3"
    configure_log_level("INFO")
    with structlog.contextvars.bound_contextvars(content_free=True):
        structlog.get_logger().warning("turn.unlisted", **{marker: marker})
    line = capsys.readouterr().out
    assert marker not in line
    assert json.loads(line)["withheld"] == "[content withheld]"


def test_marked_record_factory_cuts_make_log_record_and_dict_extra() -> None:
    marker = "PRIVATE_MAIL_MARKER_49df1"
    seen: list[dict[str, object]] = []

    class Collector(logging.Handler):
        def emit(self, record: logging.LogRecord) -> None:
            seen.append(dict(record.__dict__))

    install_log_redaction()
    logger = logging.getLogger("daimon.test.factory")
    handler = Collector()
    logger.addHandler(handler)
    try:
        with structlog.contextvars.bound_contextvars(content_free=True):
            logger.error("mail", extra={"__dict__": marker})
            logger.handle(
                logging.makeLogRecord(
                    {
                        "name": logger.name,
                        "levelno": logging.ERROR,
                        "msg": marker,
                        "custom": marker,
                        "created": marker,
                        "asctime": marker,
                    }
                )
            )
    finally:
        logger.removeHandler(handler)
    assert len(seen) == 2
    assert marker not in repr(seen)
    assert all(record["msg"] == "[content withheld]" for record in seen)
    assert re.fullmatch(r"\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2} UTC", str(seen[1]["asctime"]))


def test_marked_values_are_closed_shapes_even_under_trusted_field_names(
    stdlib_lines: tuple[logging.Logger, io.StringIO],
    capsys: pytest.CaptureFixture[str],
) -> None:
    marker = "PRIVATE_MAIL_MARKER_298f3"
    configure_log_level("INFO")
    logger, stream = stdlib_lines
    with structlog.contextvars.bound_contextvars(content_free=True):
        structlog.get_logger().error(
            "turn.failed",
            causes=[{"type": "RuntimeError", "reason": marker}],
            kind="contract.pdf",
            backend="acme.com",
            count=3,
        )
        logger.error("quoted %s", marker, extra={"cause": marker})
    structured = json.loads(capsys.readouterr().out)
    assert structured["causes"] == "[content withheld]"
    assert structured["kind"] == structured["backend"] == "[content withheld]"
    assert structured["count"] == 3
    assert marker not in stream.getvalue()
    assert stream.getvalue().strip()


def test_a_plain_handler_added_after_setup_receives_a_cut_record() -> None:
    marker = "PRIVATE_MAIL_MARKER_5d43c"
    install_log_redaction()
    stream = io.StringIO()
    handler = logging.StreamHandler(stream)
    handler.setFormatter(
        logging.Formatter(
            "%(asctime)s:%(name)s:%(levelname)s:%(pathname)s:%(lineno)d:%(cause)s:%(message)s"
        )
    )
    logger = logging.getLogger("daimon.test.late_handler")
    logger.addHandler(handler)
    logger.setLevel(logging.ERROR)
    try:
        with structlog.contextvars.bound_contextvars(content_free=True):
            logger.error("provider quoted %s", marker, extra={"cause": marker})
    finally:
        logger.removeHandler(handler)
    line = stream.getvalue()
    assert marker not in line and "[content withheld]" in line
    assert "daimon.test.late_handler:ERROR:" in line
    assert re.search(r"\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2} UTC", line)
    assert line.startswith(datetime.now(UTC).strftime("%Y-%m-%d"))
    assert "test_logging_stdlib_json.py" in line


def test_marked_record_cuts_unknown_extra_names_before_any_handler() -> None:
    marker = "PRIVATE_MAIL_MARKER_81f7a"
    install_log_redaction()
    seen: list[dict[str, object]] = []

    class Inspect(logging.Handler):
        def emit(self, record: logging.LogRecord) -> None:
            seen.append(dict(record.__dict__))

    logger = logging.getLogger("daimon.test.extra")
    handler = Inspect()
    logger.addHandler(handler)
    logger.setLevel(logging.ERROR)
    try:
        with structlog.contextvars.bound_contextvars(content_free=True):
            logger.error("quoted %s", marker, extra={marker: marker})
    finally:
        logger.removeHandler(handler)
    assert seen and marker not in repr(seen)
    assert seen[0]["withheld"] == "[content withheld]"


def test_marked_log_site_cannot_forge_the_exception_or_foreign_logger(
    capsys: pytest.CaptureFixture[str],
) -> None:
    marker = "PRIVATE_MAIL_MARKER_37cf9"
    configure_log_level("INFO")
    with structlog.contextvars.bound_contextvars(content_free=True):
        structlog.get_logger().error(
            "turn.failed",
            exception=[{"exc_type": marker, "exc_value": marker}],
            _content_free_exception_class=marker,
            _content_free_foreign=True,
            _content_free_foreign_logger=marker,
            logger=marker,
        )
    assert marker not in capsys.readouterr().out


def test_a_log_site_cannot_override_the_bound_mark(
    capsys: pytest.CaptureFixture[str],
) -> None:
    marker = "PRIVATE_MAIL_MARKER_298f3"
    configure_log_level("INFO")
    with structlog.contextvars.bound_contextvars(content_free=True):
        structlog.get_logger().warning("turn.failed", content_free=False, error=marker)
    line = capsys.readouterr().out
    assert marker not in line
    assert json.loads(line)["content_free"] is True


def test_a_marked_stdlib_event_that_looks_like_an_event_name_is_still_cut(
    stdlib_lines: tuple[logging.Logger, io.StringIO],
) -> None:
    logger, stream = stdlib_lines
    marker = "private.mail.marker"
    with structlog.contextvars.bound_contextvars(content_free=True):
        logger.warning(marker)
    assert marker not in stream.getvalue()
    assert _only_line(stream)["event"] == "[content withheld]"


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

    library_lines = capsys.readouterr().err.splitlines()
    assert len(library_lines) == 1, repr(library_lines)
    (library_line,) = library_lines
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


def test_marked_log_keeps_declared_mail_refusal_code(
    capsys: pytest.CaptureFixture[str],
) -> None:
    assert (
        lead_intake_service.SubmitRefused("classification_unknown").code == "classification_unknown"
    )
    configure_log_level("INFO")
    log = structlog.get_logger()
    with marked():
        for code in (
            "classification_unknown",
            "PRIVATE_MAIL_MARKER_93a8",
            "81b56d74-021c-4567-a38a-2ef7295ad731",
            404,
        ):
            log.warning(
                "lead_intake.submit_refused", code=code, fields=["thread_content"], frames="x"
            )
        log.info("lead_intake.step_read_failed", code="provider_http_404")
    known, unknown, undeclared_id, undeclared_number, read_failed = [
        json.loads(line) for line in capsys.readouterr().out.splitlines()
    ]
    assert undeclared_id["code"] == "[content withheld]"
    assert undeclared_number["code"] == "[content withheld]"
    assert known["event"] == "lead_intake.submit_refused"
    assert known["code"] == "classification_unknown"
    assert "fields" not in known and "frames" not in known
    assert unknown["code"] == "[content withheld]"
    assert read_failed["event"] == "lead_intake.step_read_failed"
    assert read_failed["code"] == "[content withheld]"


def _safe_declaration_sites(source: str) -> list[bool]:
    """Record whether every use is a direct, unaliased top-level call."""
    import ast

    module = ast.parse(source)
    top_level = {
        node.value.func
        for node in module.body
        if isinstance(node, ast.Expr)
        and isinstance(node.value, ast.Call)
        and isinstance(node.value.func, ast.Name)
    }
    sites: list[bool] = []
    for node in ast.walk(module):
        if isinstance(node, ast.Name) and node.id == "declare_safe":
            sites.append(node in top_level)
        elif (
            isinstance(node, ast.Attribute)
            and node.attr == "declare_safe"
            or isinstance(node, ast.alias)
            and node.name == "declare_safe"
            and node.asname
        ):
            sites.append(False)
    return sites


def test_safe_log_values_are_declared_only_by_lead_intake() -> None:
    from pathlib import Path

    from daimon.core.content_free_logs import declare_safe

    with pytest.raises(ValueError):
        declare_safe(["Has Space"])

    def sites_by_file(sources: Iterable[tuple[str, str]]) -> dict[str, list[bool]]:
        return {
            name: sites
            for name, source in sources
            if "declare_safe" in source and (sites := _safe_declaration_sites(source))
        }

    packages = Path(__file__).resolve().parents[2]
    sources = (
        (path.relative_to(packages).as_posix(), path.read_text())
        for path in packages.glob("**/daimon/**/*.py")
    )
    expected = {"core/daimon/core/lead_intake_service.py": [True]}
    assert sites_by_file(sources) == expected
    for source in (
        "from daimon.core.content_free_logs import declare_safe as add\nadd(['mail.text'])",
        "def add(text):\n    declare_safe([text])",
        "logs.declare_safe(['mail.text'])",
        "add = declare_safe\nadd(['mail.text'])",
    ):
        assert _safe_declaration_sites(source) == [False]
    other = "core/daimon/core/another_caller.py"
    assert sites_by_file([(other, "declare_safe(['mail.text'])")]) == {other: [True]}
