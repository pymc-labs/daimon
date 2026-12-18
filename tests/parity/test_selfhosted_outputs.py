"""A self-hosted reply's output files are delivered wherever another backend's are."""

from __future__ import annotations

import ast
from pathlib import Path

PACKAGES = Path(__file__).resolve().parents[2] / "packages"
SELFHOSTED = ("selfhosted", "selfhosted.loop")


def _mentions(node: ast.AST, *, outputs: bool) -> bool:
    return any(
        (outputs and isinstance(n, ast.Attribute) and n.attr == "outputs")
        or (not outputs and isinstance(n, ast.Constant) and n.value in SELFHOSTED)
        for n in ast.walk(node)
    )


def test_no_path_that_delivers_outputs_leaves_self_hosted_out() -> None:
    files = [*PACKAGES.glob("core/daimon/**/*.py"), *PACKAGES.glob("adapters/*/daimon/**/*.py")]
    delivering: set[str] = set()
    for path in files:
        tree = ast.parse(path.read_text())
        if _mentions(tree, outputs=True):
            delivering.add(path.name)
        for node in ast.walk(tree):
            if (
                isinstance(node, ast.If | ast.IfExp)
                and _mentions(node.test, outputs=False)
                and _mentions(node, outputs=True)
            ):
                raise AssertionError(f"{path.name}:{node.lineno} sets self-hosted outputs apart")
    assert {"direct_messages.py", "turns.py"} <= delivering, "the DM and web paths are found"
