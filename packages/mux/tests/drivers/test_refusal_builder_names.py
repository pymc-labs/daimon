"""Driver refusal builder names cannot also name unrelated production methods."""

from __future__ import annotations

import ast
from pathlib import Path

ROOT = Path(__file__).resolve().parents[4]
NAME = "missing_capability_error"
DRIVERS = {
    "packages/mux/mux/drivers/openai/_common.py",
    "packages/mux/mux/drivers/selfhosted/context.py",
}
TEST_DOUBLE = "packages/mux/mux/testing/drivers/openai/conformance_state.py"


def test_driver_refusal_builder_name_is_distinct() -> None:
    roots = [*ROOT.glob("packages/*/daimon"), ROOT / "packages/mux/mux", *ROOT.glob("apps/*/src")]
    definitions: list[str] = []
    for root in roots:
        for path in root.rglob("*.py"):
            relative = path.relative_to(ROOT).as_posix()
            tree = ast.parse(path.read_text())
            parents = {
                child: node for node in ast.walk(tree) for child in ast.iter_child_nodes(node)
            }
            for node in ast.walk(tree):
                if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)) and node.name == NAME:
                    assert relative in DRIVERS, (
                        f"unrelated function uses {NAME}: {relative}:{node.lineno}"
                    )
                    definitions.append(relative)
                elif isinstance(node, ast.Attribute) and node.attr == NAME:
                    assert (
                        any(
                            relative.startswith(driver.rsplit("/", 1)[0] + "/")
                            for driver in DRIVERS
                        )
                        or relative == TEST_DOUBLE
                    ), (
                        f"driver refusal builder called outside its package: {relative}:{node.lineno}"
                    )
                    assert isinstance(parents[node], ast.Call) and parents[node].func is node, (
                        f"driver refusal builder used outside a direct call: {relative}:{node.lineno}"
                    )
    assert sorted(definitions) == sorted(DRIVERS)
