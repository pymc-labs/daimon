"""The images build from a checkout made with umask 077, whose files only their owner reads."""

from __future__ import annotations

import re
from pathlib import Path

from scripts.dockerfile_lines import logical_lines

ROOT = Path(__file__).parents[1]


def _logical_lines(path: str) -> list[str]:
    return [line for _, line in logical_lines(ROOT / path)]


def test_a_non_root_build_step_mounts_nothing_straight_from_the_checkout() -> None:
    lines = _logical_lines("Dockerfile")
    after_user = lines[lines.index("USER daimon") :]
    mounts = [m for line in after_user for m in re.findall(r"--mount=type=bind\S*", line)]
    assert mounts and all(",from=" in mount for mount in mounts), mounts


def test_the_harness_image_ships_its_bytecode() -> None:
    """A conversation's service user cannot write any, so each start would compile it all."""
    lines = _logical_lines("apps/harness/Dockerfile")
    setting = next(i for i, line in enumerate(lines) if "UV_COMPILE_BYTECODE=1" in line)
    installs = [i for i, line in enumerate(lines) if re.search(r"uv pip (sync|install)", line)]
    stages = [i for i, line in enumerate(lines) if line.startswith("FROM ")]
    assert installs and all(setting < i < stages[-1] for i in installs)
    assert setting > stages[-2], "set in the stage that installs"
    assert any("compileall" in line and "/usr/local/lib/python3" in line for line in lines)


def test_the_harness_image_copies_checkout_files_readable() -> None:
    copies = [
        line
        for line in _logical_lines("apps/harness/Dockerfile")
        if line.startswith("COPY ") and "--from=" not in line
    ]
    assert copies and all("--chmod=644" in line for line in copies), copies


def test_the_eval_sandbox_image_copies_checkout_files_with_a_mode() -> None:
    copies = [
        line
        for line in _logical_lines("apps/eval-sandbox/Dockerfile")
        if line.startswith("COPY ") and "--from=" not in line and "image/agent-exec.c" not in line
    ]
    assert copies and all("--chmod=" in line for line in copies), copies
