"""The Anthropic fake answers as the real API did in the saved live recordings."""

from __future__ import annotations

import json
from pathlib import Path

import httpx
from daimon.testing.sim.anthropic import AnthropicAPI
from daimon.testing.sim.script import Script

RECORDED = (
    Path(__file__).resolve().parents[2] / "packages/core/tests/fixtures/anthropic_live_root.json"
)


async def test_an_environment_comes_back_with_every_setting_it_left_out() -> None:
    """Recorded from the seeded environment, which names no network and two kinds of package."""
    recorded = json.loads(RECORDED.read_text())["environment"]["config"]
    packages = {kind: recorded["packages"][kind] for kind in ("type", "apt", "pip")}
    fake = AnthropicAPI(Script())
    answer = await fake.handle(
        httpx.Request(
            "POST",
            f"https://{fake.host}/v1/environments",
            json={"name": "recorded", "config": {"type": "cloud", "packages": packages}},
        )
    )
    assert answer.json()["config"] == recorded
