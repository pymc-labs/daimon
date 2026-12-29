"""Every live source time limit must have an explicit test policy or exception."""

from __future__ import annotations

import ast
import inspect
import re
from pathlib import Path

import pytest
from daimon.testing.time_limits import (
    ALIASES,
    CAPTURED_DEFAULTS,
    EXCEPTIONS,
    LIMITS,
    LONG_SECONDS,
    REAL_VALUE_EXCEPTIONS,
    SHORT_SECONDS,
)

pytest_plugins = ["pytester"]

ROOT = Path(__file__).resolve().parents[3]
SOURCE = (
    *(ROOT / "packages/core/daimon/core").rglob("*.py"),
    *(ROOT / "packages/adapters").glob("*/daimon/**/*.py"),
)
TIME_WORDS = (
    "TIMEOUT",
    "BUDGET",
    "INTERVAL",
    "QUIET",
    "POLL",
    "RETRY",
    "WAIT",
    "DELAY",
    "GRACE",
    "DEBOUNCE",
    "SETTLE",
    "DRAIN",
    "WINDOW",
    "FENCE",
    "CHECK",
    "GAP",
    "CEILING",
    "FOR",
    "SLEEP",
    "TTL",
    "KEEPALIVE",
)
STRING_TIME_WORDS = ("TIMEOUT", "WAIT", "LOCK", "INTERVAL", "POLL", "RETRY", "DELAY", "KEEPALIVE")
WAIT_CALLS = ("timeout", "wait_for", "sleep", "wait", "timeout_at", "wait_for_completion")
# This test file records the shipped cadence with an injected, non-waiting sleep.
REAL_VALUE_TESTS = {
    (
        "daimon.core.stores.audience_facts",
        "FACTS_WAIT_S",
    ): "packages/adapters/mcp/tests/test_personal_decision.py",
    (
        "daimon.core.discord_admission",
        "_SCAN_S",
    ): "packages/adapters/mcp/tests/test_personal_decision.py",
    (
        "daimon.core.fire.failure",
        "FIRE_ERROR_WRITE_TIMEOUT_S",
    ): "packages/adapters/mcp/tests/tools/test_routine_run.py",
    ("daimon.core.db", "_ROLE_TIMEOUTS"): "packages/core/tests/test_db_timeouts.py",
    (
        "daimon.adapters.discord.room_write_approval",
        "_EDIT_RETRY_DELAYS_S",
    ): "packages/adapters/discord/tests/test_room_write_approval.py",
    (
        "daimon.adapters.mcp.door_write_transport",
        "_IO_SECONDS",
    ): "packages/adapters/mcp/tests/test_door_write_transport.py",
    (
        "daimon.core.output_delivery",
        "_POLL_DELAYS_S",
    ): "packages/core/tests/test_output_delivery.py",
    ("daimon.core.output_delivery", "_MIN_SETTLE_S"): "packages/core/tests/test_output_delivery.py",
    (
        "daimon.core.place_decision",
        "SWITCH_STATEMENT_TIMEOUT_MS",
    ): "packages/adapters/mcp/tests/test_identity_relay_callers.py",
    (
        "daimon.core.turn.lifecycle",
        "CLEANUP_BUDGET_S",
    ): "packages/testing/daimon/testing/coordination.py",
}


def _duration_literal(value: ast.expr) -> bool:
    if isinstance(value, ast.Name):
        return True  # A dictionary can reuse another module constant.
    if isinstance(value, ast.Dict):
        return bool(value.values) and all(_duration_literal(item) for item in value.values)
    return isinstance(value, ast.Constant) and (
        isinstance(value.value, (int, float))
        or isinstance(value.value, str)
        and re.fullmatch(r"\d+(?:\.\d+)?(?:ms|s|m|h)?", value.value) is not None
    )


def _named_time_limits() -> tuple[
    dict[tuple[str, str], str],
    dict[tuple[str, str], tuple[str, str]],
    set[tuple[str, str, str, str]],
]:
    found: dict[tuple[str, str], str] = {}
    aliases: dict[tuple[str, str], tuple[str, str]] = {}
    defaults: set[tuple[str, str, str, str]] = set()
    for path in SOURCE:
        tree = ast.parse(path.read_text())
        module = "daimon." + str(path).split("/daimon/", 1)[1][:-3].replace("/", ".")
        module = module.removesuffix(".__init__")
        all_constants: dict[str, str] = {}
        for node in tree.body:
            if isinstance(node, ast.ImportFrom) and node.module:
                imported = node.module
                if node.level:
                    parts = module.split(".")[:-1]
                    imported = ".".join(parts[: len(parts) - node.level + 1] + [imported])
                for alias in node.names:
                    source = (imported, alias.name)
                    if source in LIMITS:
                        aliases[module, alias.asname or alias.name] = source
                continue
            if isinstance(node, ast.Assign):
                targets, value = node.targets, node.value
            elif isinstance(node, ast.AnnAssign):
                targets, value = (node.target,), node.value
            else:
                continue
            if value is None:
                continue
            for target in targets:
                if not isinstance(target, ast.Name) or not target.id.isupper():
                    continue
                name = target.id
                if (
                    isinstance(value, ast.Constant)
                    and isinstance(value.value, str)
                    and not (
                        name.endswith(("_S", "_SECONDS", "_MS"))
                        or any(word in name for word in STRING_TIME_WORDS)
                    )
                ):
                    continue
                if isinstance(value, (ast.Constant, ast.Dict)) and not _duration_literal(value):
                    continue
                if isinstance(value, ast.Call) and "timedelta" not in ast.unparse(value.func):
                    continue
                if isinstance(value, ast.Tuple) and not all(
                    isinstance(item, ast.Constant) and isinstance(item.value, (int, float))
                    for item in value.elts
                ):
                    continue
                if not isinstance(
                    value,
                    (
                        ast.Constant,
                        ast.Call,
                        ast.BinOp,
                        ast.Tuple,
                        ast.UnaryOp,
                        ast.Name,
                        ast.Attribute,
                        ast.Dict,
                    ),
                ):
                    continue
                location = f"{path.relative_to(ROOT)}:{node.lineno}"
                all_constants[name] = location
                if name.endswith(("_S", "_SECONDS", "_MS")) or any(
                    word in name for word in TIME_WORDS
                ):
                    found[module, name] = location

        for node in ast.walk(tree):
            if not isinstance(node, ast.Call):
                continue
            called = (
                node.func.attr
                if isinstance(node.func, ast.Attribute)
                else (node.func.id if isinstance(node.func, ast.Name) else None)
            )
            if called not in WAIT_CALLS:
                continue
            for name in {item.id for item in ast.walk(node) if isinstance(item, ast.Name)}:
                if name in all_constants:
                    found[module, name] = all_constants[name]

        def scan_defaults(
            body: list[ast.stmt], qualname: str = "", module_name: str = module
        ) -> None:
            for node in body:
                if isinstance(node, ast.ClassDef):
                    scan_defaults(node.body, qualname + node.name + ".", module_name)
                elif isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
                    if node.args.defaults:
                        args = node.args.posonlyargs + node.args.args
                        for param, value in zip(
                            args[-len(node.args.defaults) :], node.args.defaults, strict=True
                        ):
                            for item in ast.walk(value):
                                if isinstance(item, ast.Name) and (module_name, item.id) in LIMITS:
                                    assert isinstance(value, ast.Name), (
                                        f"Derived default: {module_name}.{node.name}"
                                    )
                                    defaults.add(
                                        (module_name, qualname + node.name, param.arg, item.id)
                                    )
                    for param, value in zip(
                        node.args.kwonlyargs, node.args.kw_defaults, strict=True
                    ):
                        if value is None:
                            continue
                        for item in ast.walk(value):
                            if isinstance(item, ast.Name) and (module_name, item.id) in LIMITS:
                                assert isinstance(value, ast.Name), (
                                    f"Derived default: {module_name}.{node.name}"
                                )
                                defaults.add(
                                    (module_name, qualname + node.name, param.arg, item.id)
                                )

        scan_defaults(tree.body)
    return found, aliases, defaults


def test_every_source_time_limit_has_a_test_policy_or_exception() -> None:
    found, aliases, defaults = _named_time_limits()
    registered = set(LIMITS)
    assert not registered & EXCEPTIONS
    assert set(REAL_VALUE_EXCEPTIONS) <= EXCEPTIONS
    assert set(REAL_VALUE_TESTS) <= registered
    assert registered | EXCEPTIONS == set(found), (
        "Unclassified source limits: "
        f"{[(key, found[key]) for key in sorted(set(found) - registered - EXCEPTIONS)]}; "
        f"stale entries: {sorted((registered | EXCEPTIONS) - set(found))}"
    )
    assert aliases == ALIASES
    assert defaults == set(CAPTURED_DEFAULTS)


def test_live_budgets_are_long_and_poll_intervals_short() -> None:
    assert LONG_SECONDS >= 60
    assert SHORT_SECONDS <= 0.01


def test_loaded_source_uses_test_budgets_and_intervals() -> None:
    from daimon.adapters.discord import room_write_approval
    from daimon.core import company_data_calls, compute_sessions, db, door_decision, erasure, purge
    from daimon.core.stores import audience_facts, discord_admission_kv

    budget = discord_admission_kv._DB_STEP_S  # pyright: ignore[reportPrivateUsage]
    assert isinstance(budget, (int, float)) and budget >= LONG_SECONDS
    assert room_write_approval._EDIT_BUDGET_S >= LONG_SECONDS  # pyright: ignore[reportPrivateUsage]
    assert door_decision.FACTS_WAIT_S == audience_facts.FACTS_WAIT_S  # pyright: ignore[reportPrivateImportUsage]
    polls = compute_sessions._INLINE_POLLS  # pyright: ignore[reportPrivateUsage]
    assert isinstance(polls, tuple) and max(polls) <= SHORT_SECONDS
    gather = inspect.signature(company_data_calls.CallLog.__init__).parameters["gather_s"].default
    assert isinstance(gather, (int, float)) and gather >= LONG_SECONDS
    assert int(db._WRITER_TIMEOUTS["lock_timeout"]) >= LONG_SECONDS * 1_000  # pyright: ignore[reportPrivateUsage]
    assert db._ROLE_TIMEOUTS["advisory_lock"]["statement_timeout"] == "0"  # pyright: ignore[reportPrivateUsage]
    assert purge.PURGE_LOCK_TIMEOUT == erasure.PURGE_LOCK_TIMEOUT  # pyright: ignore[reportPrivateImportUsage]


def test_nested_pytest_keeps_the_outer_test_policy(pytester: pytest.Pytester) -> None:
    pytester.makepyfile("def test_nested(): pass")  # pyright: ignore[reportUnknownMemberType]
    pytester.runpytest_inprocess("-q", "-p", "no:xdist").assert_outcomes(passed=1)
    from daimon.core.stores import discord_admission_kv

    assert discord_admission_kv._DB_STEP_S >= LONG_SECONDS  # pyright: ignore[reportPrivateUsage]
