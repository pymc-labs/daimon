"""The images build from a checkout made with umask 077, whose files only their owner reads."""

from __future__ import annotations

import re
from pathlib import Path

ROOT = Path(__file__).parents[1]


def _logical_lines(path: str) -> list[str]:
    return re.sub(r"\\\n\s*", "", (ROOT / path).read_text()).splitlines()


def test_a_non_root_build_step_mounts_nothing_straight_from_the_checkout() -> None:
    lines = _logical_lines("Dockerfile")
    after_user = lines[lines.index("USER daimon") :]
    mounts = [m for line in after_user for m in re.findall(r"--mount=type=bind\S*", line)]
    assert mounts and all(",from=" in mount for mount in mounts), mounts


def test_the_harness_image_copies_checkout_files_readable() -> None:
    copies = [
        line
        for line in _logical_lines("apps/harness/Dockerfile")
        if line.startswith("COPY ") and "--from=" not in line
    ]
    assert copies and all("--chmod=644" in line for line in copies), copies
