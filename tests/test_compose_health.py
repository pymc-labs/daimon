from pathlib import Path
from unittest.mock import patch

import pytest
import yaml
from daimon.adapters.scheduler.settings import SchedulerSettings
from daimon.core.config import DiscordSettings, SlackSettings, TeamsSettings


@pytest.mark.parametrize(
    ("service", "setting", "default"),
    [
        (
            "discord",
            "DAIMON_DISCORD__HEALTH_PORT",
            DiscordSettings.model_fields["health_port"].default,
        ),
        ("slack", "DAIMON_SLACK__HEALTH_PORT", SlackSettings.model_fields["health_port"].default),
        (
            "scheduler",
            "DAIMON_SCHEDULER__HEALTH_PORT",
            SchedulerSettings.model_fields["health_port"].default,
        ),
        ("teams", "DAIMON_TEAMS__PORT", TeamsSettings.model_fields["port"].default),
    ],
)
def test_healthcheck_follows_listener_port(
    service: str, setting: str, default: int, monkeypatch: pytest.MonkeyPatch
) -> None:
    compose = Path(__file__).resolve().parents[1] / "docker-compose.yml"
    worker = yaml.safe_load(compose.read_text())["services"][service]
    mode, python, flag, probe, *args = worker["healthcheck"]["test"]
    assert (mode, python, flag) == ("CMD", "python", "-c")

    monkeypatch.setattr("sys.argv", ["-c", *args])
    monkeypatch.delenv(setting, raising=False)
    with patch("urllib.request.urlopen") as request:
        exec(probe, {})
        request.assert_called_once_with(f"http://127.0.0.1:{default}/healthz")
        monkeypatch.setenv(setting, "54321")
        request.side_effect = ConnectionRefusedError
        with pytest.raises(ConnectionRefusedError):
            exec(probe, {})
        request.assert_called_with("http://127.0.0.1:54321/healthz")
