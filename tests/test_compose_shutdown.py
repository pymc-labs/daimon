from pathlib import Path

import pytest
import yaml


@pytest.mark.parametrize("service", ["discord", "slack", "teams", "scheduler"])
def test_compose_allows_time_to_drain(service: str) -> None:
    compose = Path(__file__).resolve().parents[1] / "docker-compose.yml"
    worker = yaml.safe_load(compose.read_text())["services"][service]
    assert worker.get("stop_grace_period") == "90s"
