"""The starter workflows in `defaults/workflows/` validate and tell someone when they finish."""

from __future__ import annotations

from datetime import UTC, datetime
from pathlib import Path

from daimon.core.workflows.templates import IDS, list_templates, load_template
from daimon.core.workflows.triggers import map_inputs
from daimon.core.workflows.validate import validate_document

DEFAULTS = Path(__file__).resolve().parents[4] / "defaults"


def test_every_starter_validates_and_delivers_its_result() -> None:
    assert [t.id for t in list_templates(DEFAULTS)] == list(IDS), "every starter is listed"
    for template_id in IDS:
        spec = load_template(DEFAULTS, template_id)
        assert spec is not None, f"{template_id} loads"
        report = validate_document(spec)
        assert report.errors == [], f"{template_id} validates: {report.errors}"
        assert report.warnings == [], f"{template_id} publishes without warnings: {report.warnings}"
        delivered = [n for n in spec["nodes"].values() if n["kind"] == "finish" and "deliver" in n]
        assert delivered, f"{template_id} posts its result when it finishes"


def test_webhook_triage_takes_an_event_without_details() -> None:
    """The mapping guards the optional field, so an event with only a title still runs."""
    spec = load_template(DEFAULTS, "webhook_triage")
    assert spec is not None
    mapping = spec["triggers"][0]["inputs"]
    now = datetime(2026, 11, 20, tzinfo=UTC)
    given = map_inputs(mapping, {"payload": {"title": "Disk full"}}, now=now)
    assert given == {"title": "Disk full", "details": ""}, "a missing details becomes empty"
    given = map_inputs(mapping, {"payload": {"title": "t", "details": "d"}}, now=now)
    assert given["details"] == "d", "details pass through when sent"
