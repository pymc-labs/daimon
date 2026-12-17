"""The pi version pin refuses any binary that is not the pinned release."""

from __future__ import annotations

import os
import shutil
import stat
from pathlib import Path

import pytest
from daimon_harness.errors import HarnessError
from daimon_harness.pi_adapter import PI_VERSION, check_pi_version


def fake_pi(directory: Path, output: str) -> str:
    path = directory / "pi"
    path.write_text(f"#!/bin/sh\necho '{output}'\n")
    path.chmod(path.stat().st_mode | stat.S_IXUSR)
    return str(path)


async def test_pinned_version_passes(tmp_path):
    await check_pi_version(fake_pi(tmp_path, PI_VERSION))


@pytest.mark.parametrize("output", ["1.10.1", "pi 1.10.0", ""])
async def test_other_output_is_refused(tmp_path, output):
    with pytest.raises(HarnessError) as refused:
        await check_pi_version(fake_pi(tmp_path, output))
    assert refused.value.kind == "pi_version", "a wrong version must fail with the pi_version kind"


async def test_missing_binary_is_refused(tmp_path):
    with pytest.raises(HarnessError) as refused:
        await check_pi_version(str(tmp_path / "absent"))
    assert refused.value.kind == "pi_version", "a missing binary must fail with the pi_version kind"


async def test_real_binary_matches_the_pin():
    binary = os.environ.get("HARNESS_PI_BINARY", "pi")
    if shutil.which(binary) is None:
        pytest.skip(f"install pi {PI_VERSION} to run the real binary test")
    await check_pi_version(binary)
