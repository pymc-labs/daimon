"""Tests shorten registered production limits only through the shared fixture."""

from __future__ import annotations

import ast
import importlib
from pathlib import Path

import pytest
from daimon.testing.time_limits import ALIASES, DEFAULTS, LIMITS, shorten_time_limit

ROOT = Path(__file__).resolve().parents[3]
TEST_TREES = (ROOT / "packages", ROOT / "tests")
SOURCE_TREES = (
    ROOT / "packages/core/daimon/core",
    ROOT / "packages/adapters",
)
PRODUCTION_VALUES = {
    ("daimon.core.direct_messages", "_FENCE_CHECK_S"): 15.0,
    ("daimon.adapters.discord.room_write_approval", "_EDIT_BUDGET_S"): 2.0,
    ("daimon.adapters.mcp.door_write_transport", "_IO_SECONDS"): 30.0,
}


def _direct_patch(call: ast.Call) -> tuple[ast.expr, ast.expr] | None:
    """Return the name and replacement from monkeypatch or mock.patch."""
    name: ast.expr | None = None
    value: ast.expr | None = None
    if isinstance(call.func, ast.Attribute) and call.func.attr == "setattr":
        if len(call.args) >= 3:
            name, value = call.args[1:3]
        elif len(call.args) == 2:
            name, value = call.args
    elif (
        isinstance(call.func, ast.Attribute) and call.func.attr == "object" and len(call.args) >= 2
    ):
        name = call.args[1]
        value = call.args[2] if len(call.args) >= 3 else None
    elif (
        (isinstance(call.func, ast.Attribute) and call.func.attr == "patch")
        or (isinstance(call.func, ast.Name) and call.func.id == "patch")
    ) and call.args:
        name = call.args[0]
        value = call.args[1] if len(call.args) >= 2 else None
    if value is None:
        value = next((kw.value for kw in call.keywords if kw.arg == "new"), None)
    return (name, value) if name is not None and value is not None else None


def _shorter_direct_patches() -> list[str]:
    """Find direct monkeypatch/mock.patch calls that shorten a registered limit."""
    original = {key: getattr(importlib.import_module(key[0]), key[1]) for key in LIMITS}
    by_name = {name: value for (_, name), value in original.items()}
    violations: list[str] = []
    for root in TEST_TREES:
        for path in root.rglob("*.py"):
            if "tests" not in path.parts or path.name == "test_time_limits_contract.py":
                continue
            source = path.read_text()
            if not any(name in source for name in by_name):
                continue
            tree = ast.parse(source)
            for call in (node for node in ast.walk(tree) if isinstance(node, ast.Call)):
                patched = _direct_patch(call)
                if patched is None:
                    continue
                name, value = patched
                if not isinstance(name, ast.Constant) or not isinstance(name.value, str):
                    continue
                target = name.value.rsplit(".", 1)[-1]
                if target not in by_name:
                    continue
                if (
                    isinstance(value, ast.Constant)
                    and isinstance(value.value, (int, float))
                    and value.value < by_name[target]
                ):
                    violations.append(f"{path.relative_to(ROOT)}:{call.lineno} {target}")
    return violations


def test_registered_limits_are_shortened_only_through_the_shared_fixture() -> None:
    assert _shorter_direct_patches() == []


def test_unrequested_limits_keep_their_production_values() -> None:
    assert PRODUCTION_VALUES.keys() == LIMITS
    for (module_name, name), expected in PRODUCTION_VALUES.items():
        module = importlib.import_module(module_name)
        assert getattr(module, name) == expected


def test_registered_import_captures_are_accounted_for() -> None:
    """A new by-value import must be patched by the opt-in helper too."""
    found: dict[tuple[str, str], tuple[str, str]] = {}
    defaults: dict[tuple[str, str, str], tuple[str, str]] = {}
    class_fields: list[str] = []
    for root in SOURCE_TREES:
        for path in root.rglob("*.py"):
            if "/daimon/" not in str(path):
                continue
            source = path.read_text()
            if not any(name in source for _, name in LIMITS):
                continue
            module_name = "daimon." + str(path).split("/daimon/", 1)[1][:-3].replace("/", ".")
            names = {name for owner, name in LIMITS if owner == module_name}
            for node in ast.walk(ast.parse(source)):
                if isinstance(node, ast.ImportFrom) and node.module is not None:
                    for alias in node.names:
                        imported = (node.module, alias.name)
                        if imported in LIMITS:
                            found[module_name, alias.asname or alias.name] = imported
                elif isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
                    args = node.args.posonlyargs + node.args.args
                    bound = (
                        list(zip(args[-len(node.args.defaults) :], node.args.defaults, strict=True))
                        if node.args.defaults
                        else []
                    )
                    bound += [
                        (arg, value)
                        for arg, value in zip(
                            node.args.kwonlyargs, node.args.kw_defaults, strict=True
                        )
                        if value is not None
                    ]
                    for arg, value in bound:
                        if isinstance(value, ast.Name) and value.id in names:
                            defaults[module_name, node.name, arg.arg] = (module_name, value.id)
                elif isinstance(node, ast.ClassDef):
                    for field in node.body:
                        value = (
                            field.value if isinstance(field, (ast.Assign, ast.AnnAssign)) else None
                        )
                        if isinstance(value, ast.Name) and value.id in names:
                            class_fields.append(f"{module_name}.{node.name}:{field.lineno}")
    assert found == ALIASES
    assert defaults == DEFAULTS
    assert class_fields == []
    test_imports: list[str] = []
    for root in TEST_TREES:
        for path in root.rglob("*.py"):
            if "tests" not in path.parts:
                continue
            source = path.read_text()
            if not any(name in source for _, name in LIMITS):
                continue
            for node in ast.walk(ast.parse(source)):
                if isinstance(node, ast.ImportFrom) and node.module is not None:
                    for alias in node.names:
                        if (node.module, alias.name) in LIMITS:
                            test_imports.append(f"{path.relative_to(ROOT)}:{node.lineno}")
    assert test_imports == []


def test_shortening_restores_the_owner_and_import_time_default() -> None:
    module = importlib.import_module("daimon.adapters.mcp.door_write_transport")
    original = module._IO_SECONDS  # pyright: ignore[reportPrivateUsage]
    captured = module.exchange_guarded.__kwdefaults__["io_seconds"]
    assert captured == original
    with pytest.MonkeyPatch.context() as monkeypatch:
        shorten_time_limit(monkeypatch, module, "_IO_SECONDS", 0.02)
        assert module._IO_SECONDS == 0.02  # pyright: ignore[reportPrivateUsage]
        assert module.exchange_guarded.__kwdefaults__["io_seconds"] == 0.02
    assert original == module._IO_SECONDS  # pyright: ignore[reportPrivateUsage]
    assert module.exchange_guarded.__kwdefaults__["io_seconds"] == original
    assert DEFAULTS[(module.__name__, "exchange_guarded", "io_seconds")] == (
        module.__name__,
        "_IO_SECONDS",
    )


def test_shortening_rejects_longer_and_unregistered_values() -> None:
    module = importlib.import_module("daimon.core.direct_messages")
    original = module._FENCE_CHECK_S  # pyright: ignore[reportPrivateUsage]
    with pytest.MonkeyPatch.context() as monkeypatch:
        with pytest.raises(ValueError, match="shorter"):
            shorten_time_limit(monkeypatch, module, "_FENCE_CHECK_S", original + 1)
        with pytest.raises(ValueError, match="Unregistered"):
            shorten_time_limit(monkeypatch, module, "NOT_REGISTERED", 0.1)
    assert original == module._FENCE_CHECK_S  # pyright: ignore[reportPrivateUsage]
