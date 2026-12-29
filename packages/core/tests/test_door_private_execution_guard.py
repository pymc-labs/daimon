"""The private read decisions remain visible to the existing test-patch guard."""

from __future__ import annotations

import importlib.util
import subprocess
import sys
from pathlib import Path

import pytest
from daimon.core.door_private_execution import HOSTED_PRIVATE_EXECUTION

ROOT = Path(__file__).resolve().parents[3]
SPEC = importlib.util.spec_from_file_location(
    "check_test_patches", ROOT / "scripts/check_test_patches.py"
)
assert SPEC is not None and SPEC.loader is not None
check = importlib.util.module_from_spec(SPEC)
sys.modules["check_test_patches"] = check
SPEC.loader.exec_module(check)

DECISIONS = (
    "daimon.core.door_private_execution.prepare_private_execution",
    "daimon.core.door_private_execution.read_private_execution_records",
    "daimon.core.door_comparison.private_memory_access_permitted",
)


def test_private_execution_decisions_are_registered() -> None:
    names = check.listed((ROOT / check.LIST).read_text())
    tree = check.Tree(ROOT, "HEAD")
    assert all(name in names and tree.defines(name) for name in DECISIONS)


def test_replacing_a_private_execution_decision_is_reported(tmp_path: Path) -> None:
    module = "packages/core/daimon/core/door_private_execution.py"
    test = "packages/core/tests/test_port.py"
    target = DECISIONS[0]
    prefix = "from daimon.core import door_private_execution\n\ndef test_read(monkeypatch):\n"
    subprocess.run(["git", "init", "-q", str(tmp_path)], check=True)
    path = tmp_path / module
    path.parent.mkdir(parents=True)
    path.write_text("def prepare_private_execution(): ...\n")
    path = tmp_path / test
    path.parent.mkdir(parents=True)
    path.write_text(prefix + "    pass\n")
    git = ["git", "-C", str(tmp_path), "-c", "user.name=t", "-c", "user.email=t@example.com"]
    subprocess.run([*git, "add", "-A"], check=True)
    subprocess.run([*git, "commit", "-qm", "base"], check=True)
    base = subprocess.check_output([*git, "rev-parse", "HEAD"], text=True).strip()
    path.write_text(
        prefix + '    monkeypatch.setattr(door_private_execution, "prepare_private_execution", '
        "lambda *_: True)\n"
    )
    subprocess.run([*git, "add", "-A"], check=True)
    subprocess.run([*git, "commit", "-qm", "patch"], check=True)
    head = subprocess.check_output([*git, "rev-parse", "HEAD"], text=True).strip()
    found, _ = check.added(tmp_path, base, head, {target})
    assert [(patch.target, patch.kind) for patch in found] == [(target, "supplies")]


def test_hosted_port_does_not_allow_instance_method_shadowing() -> None:
    with pytest.raises(AttributeError):
        HOSTED_PRIVATE_EXECUTION.prepare = None  # pyright: ignore[reportAttributeAccessIssue]
