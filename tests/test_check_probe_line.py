"""The PR template's Probe line is advisory."""

import json
import subprocess
import sys
from pathlib import Path

import pytest
import yaml

_ROOT = Path(__file__).resolve().parents[1]
_SCRIPT = _ROOT / "scripts/check_probe_line.py"


@pytest.mark.parametrize(
    ("body", "warns"),
    [
        (None, True),
        ("No line at all", True),
        ("Probe:  \r\nRisk: routine", True),
        ("Probe: <!-- template placeholder -->", True),
        ("<!-- unclosed\nProbe: hidden", True),
        ("Probe: 2 Teams calls", False),
        ("Probe: none: formatter only", False),
        pytest.param("界" * 60000 + "\r\nProbe: `read probe`", False, id="long-description"),
    ],
)
def test_the_probe_line_needs_an_answer(tmp_path, monkeypatch, body, warns):
    event = tmp_path / "event.json"
    event.write_text(json.dumps({"pull_request": {"body": body}}), encoding="utf-8")
    monkeypatch.delenv("PR_BODY", raising=False)
    monkeypatch.setenv("GITHUB_EVENT_PATH", str(event))
    monkeypatch.setenv("GITHUB_ACTIONS", "true")
    done = subprocess.run(
        [sys.executable, str(_SCRIPT)], capture_output=True, text=True, check=True
    )
    assert done.stdout == (
        "::warning title=Probe line::Fill in the PR description's Probe: line. "
        "Use none: <why> if no probe applies.\n"
        if warns
        else ""
    )


def test_probe_workflow_stays_advisory_when_the_description_is_edited():
    path = _ROOT / ".github/workflows/probe-line.yml"
    workflow = yaml.load(path.read_text(), Loader=yaml.BaseLoader)
    assert "edited" in workflow["on"]["pull_request"]["types"]
    checkout, probe = workflow["jobs"]["probe-line"]["steps"]
    assert checkout["continue-on-error"] == probe["continue-on-error"] == "true"
    assert probe["if"] == f"steps.{checkout['id']}.outcome == 'success'"
    assert probe["run"] == "python3 scripts/check_probe_line.py"
    assert "PR_BODY" not in probe.get("env", {})
