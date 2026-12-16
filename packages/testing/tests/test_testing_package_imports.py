"""What the pytest plugin's package import loads into every pytest process, and the
Hypothesis profile it sets."""

from __future__ import annotations

import subprocess
import sys

from hypothesis import settings


def test_importing_the_pytest_plugin_does_not_load_the_orm_or_sdk_fixtures() -> None:
    """Every pytest process loads the plugin; one that builds no tenant must not pay for them."""
    program = """
import sys
import daimon.testing.pytest_plugin
import daimon.testing
assert "daimon.testing.factories" not in sys.modules
assert "daimon.testing.ma_models" not in sys.modules
make_tenant = daimon.testing.make_tenant  # resolved on first use
assert make_tenant is sys.modules["daimon.testing.factories"].make_tenant
assert daimon.testing.ma_agent is sys.modules["daimon.testing.ma_models"].ma_agent
"""
    subprocess.run([sys.executable, "-c", program], check=True, capture_output=True, timeout=60)


def test_the_plugin_runs_every_property_test_on_the_ci_profile_unless_told_full() -> None:
    profiles = {name: settings.get_profile(name) for name in ("ci", "full")}
    assert {n: (p.max_examples, p.deadline) for n, p in profiles.items()} == {
        "ci": (100, None),
        "full": (2_000, None),
    }
    program = "import daimon.testing.pytest_plugin; from hypothesis import settings; "
    program += "print(settings.get_current_profile_name())"
    shown = subprocess.run(
        [sys.executable, "-c", program], check=True, capture_output=True, text=True, timeout=60
    )
    assert shown.stdout.strip() == "ci"
