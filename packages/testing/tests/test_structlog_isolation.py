"""A test that reconfigures structlog leaves the next test's log capture working."""

from __future__ import annotations

import ast
import re
from pathlib import Path

import structlog
from daimon.core.logging_setup import configure_log_level
from daimon.testing.pytest_plugin import restoring_structlog_config

_ROOT = Path(__file__).resolve().parents[3]
_LOG_NAMES = {"log", "_log", "logger", "_logger"}
_LOG_METHODS = {
    "debug",
    "info",
    "warning",
    "warn",
    "error",
    "exception",
    "critical",
    "fatal",
    "msg",
    "log",
    "adebug",
    "ainfo",
    "awarning",
    "awarn",
    "aerror",
    "aexception",
    "acritical",
    "afatal",
    "amsg",
    "alog",
}
# Every target recognized below contains one of these names and a patch or setattr call.
# This condition is deliberately independent of spacing, keyword order, and string joins.
_LOGGER_NAME_PATTERN = re.compile(r"\b(?:_?log|_?logger)\b")
_TEST_ROOTS = ("packages", "apps", "tests", "qa")


def _final_name(node: ast.expr) -> str | None:
    if isinstance(node, ast.Name):
        return node.id
    if isinstance(node, ast.Attribute):
        return node.attr
    return None


def _patch_target(call: ast.Call) -> tuple[ast.expr | None, ast.expr | None]:
    """Return the target and attribute for setattr or patch.object spellings."""
    arguments = {keyword.arg: keyword.value for keyword in call.keywords}
    target = call.args[0] if call.args else arguments.get("target")
    attribute = call.args[1] if len(call.args) > 1 else arguments.get("name")
    if attribute is None:
        attribute = arguments.get("attribute")
    return target, attribute


def _patched_logger_method(call: ast.Call) -> str | None:
    function = _final_name(call.func)
    patch_object = (
        isinstance(call.func, ast.Attribute)
        and call.func.attr == "object"
        and _final_name(call.func.value) == "patch"
    )
    if function == "setattr" or patch_object:
        target, attribute = _patch_target(call)
        if isinstance(target, ast.Constant) and isinstance(target.value, str):
            parts = target.value.split(".")
            if len(parts) >= 2 and parts[-2] in _LOG_NAMES and parts[-1] in _LOG_METHODS:
                return target.value
            if (
                parts[-1] in _LOG_NAMES
                and isinstance(attribute, ast.Constant)
                and attribute.value in _LOG_METHODS
            ):
                return f"{target.value}.{attribute.value}"
        if (
            target is not None
            and _final_name(target) in _LOG_NAMES
            and isinstance(attribute, ast.Constant)
            and attribute.value in _LOG_METHODS
        ):
            return f"{ast.unparse(target)}.{attribute.value}"
    if function == "patch":
        target = (
            call.args[0]
            if call.args
            else next((keyword.value for keyword in call.keywords if keyword.arg == "target"), None)
        )
        if isinstance(target, ast.Constant) and isinstance(target.value, str):
            parts = target.value.split(".")
            if len(parts) >= 2 and parts[-2] in _LOG_NAMES and parts[-1] in _LOG_METHODS:
                return target.value
    return None


def _logger_method_patches(source: str, filename: str) -> list[tuple[int, str]]:
    if not _LOGGER_NAME_PATTERN.search(source) or not ("setattr" in source or "patch" in source):
        return []
    return [
        (node.lineno, target)
        for node in ast.walk(ast.parse(source, filename=filename))
        if isinstance(node, ast.Call) and (target := _patched_logger_method(node))
    ]


def test_tests_do_not_patch_lazy_logger_methods() -> None:
    """Restoring a method on a lazy logger leaves an old bound method on that proxy."""
    sites: list[str] = []
    paths = (
        path
        for root in _TEST_ROOTS
        for path in (_ROOT / root).rglob("*.py")
        if {"tests", "qa"} & (parts := set(path.relative_to(_ROOT).parts))
        and not {".venv", "node_modules"} & parts
    )
    for path in sorted(paths):
        source = path.read_text()
        for line, target in _logger_method_patches(source, str(path)):
            sites.append(f"{path.relative_to(_ROOT)}:{line} ({target})")
    assert not sites, (
        "Capture logs with structlog.testing.capture_logs; do not patch logger methods:\n"
        + "\n".join(sorted(sites))
    )


def test_logger_patch_guard_recognizes_supported_spellings() -> None:
    cases = (
        ("monkeypatch.setattr(module.log, 'error', fake)", "module.log.error"),
        ("patch.object(module.log, 'warning')", "module.log.warning"),
        ("mock.patch('pkg.mod.log.warning')", "pkg.mod.log.warning"),
        ("pytest.MonkeyPatch().setattr(module.log, 'error', fake)", "module.log.error"),
        (
            "monkeypatch.setattr(sys.modules['x'].log, 'error', fake)",
            "sys.modules['x'].log.error",
        ),
        ("monkeypatch.setattr(name='error', value=f, target=log)", "log.error"),
        ("patch('pkg.mod.' 'log.error')", "pkg.mod.log.error"),
        ("patch.object(target=module.log, attribute='warning')", "module.log.warning"),
        ("monkeypatch.setattr(module, 'log', fake)", None),
        ("monkeypatch.setattr(module, 'error', fake)", None),
    )
    for source, expected in cases:
        assert [target for _, target in _logger_method_patches(source, "<case>")] == (
            [] if expected is None else [expected]
        ), source
    for method in _LOG_METHODS:
        source = f"monkeypatch.setattr(module.log, {method!r}, fake)"
        assert [target for _, target in _logger_method_patches(source, "<method>")] == [
            f"module.log.{method}"
        ], method


def _captures_debug() -> bool:
    with structlog.testing.capture_logs() as logs:
        structlog.get_logger().debug("probe")
    return {"event": "probe", "log_level": "debug"} in logs


def test_production_logging_setup_does_not_outlive_its_test() -> None:
    assert _captures_debug()
    with restoring_structlog_config():
        configure_log_level("INFO")  # what create_mcp_app's configure_logging does
        assert not _captures_debug(), "the INFO filter drops debug events before capture"
    assert _captures_debug(), "the next test captures debug events again"


def test_a_configuration_set_before_the_test_is_kept() -> None:
    with restoring_structlog_config():
        structlog.configure(processors=[structlog.processors.KeyValueRenderer()])
        before = structlog.get_config()
        with restoring_structlog_config():
            configure_log_level("INFO")
        assert structlog.get_config() == before
