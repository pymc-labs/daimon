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


def test_the_lead_intake_workflow_holds_each_step_to_its_profile() -> None:
    """Not a starter: lead intake is opt-in, and the switch-over fills in its agent and what
    its decisions follow. Filled in, it publishes cleanly; its agent steps only decide a mail
    or research a lead, every step that acts is a Daimon action, and an admin approves the
    three actions and the two waivers once."""
    import yaml
    from daimon.core.lead_intake_workflow import decide_step_problems, research_step_problems
    from daimon.core.workflows.spec import ActionNode, AgentNode, ForEachNode, parse_spec

    assert "lead_intake" not in IDS
    text = (DEFAULTS / "workflows/lead_intake.yaml").read_text()
    filled = text.replace("<AGENT>", "sales").replace("<DECIDE>", "A consulting enquiry is a lead.")
    spec = yaml.safe_load(filled)
    report = validate_document(spec)
    assert report.errors == [] and report.warnings == [], report
    assert sorted((g.kind, g.node) for g in report.grants) == [
        ("unattended_write", "apply"),
        ("unattended_write", "research_due"),
        ("unattended_write", "scan"),
        ("untrusted_waiver", "each"),
        ("untrusted_waiver", "research"),
    ]
    parsed = parse_spec(spec)
    for node_id, node in parsed.nodes.items():
        inner = node.do if isinstance(node, ForEachNode) else node
        if isinstance(inner, AgentNode):
            held = (decide_step_problems(parsed, node_id), research_step_problems(parsed, node_id))
            assert [] in held, f"{node_id} decides a mail or researches a lead, nothing else"
        if isinstance(inner, ActionNode):
            assert inner.tool.startswith("daimon-actions/lead_intake_"), node_id
    # A test run's Actions send nothing and answer `result: null`: no mail or lead follows.
    from daimon.core.workflows.expressions import render

    now = datetime.now(UTC)
    for loop, action, field in (("each", "scan", "mails"), ("research", "research_due", "leads")):
        items = spec["nodes"][loop]["items"]
        test = {"steps": {action: {"output": {"sent": False, "result": None, "would_send": {}}}}}
        live = {"steps": {action: {"output": {"sent": True, "result": {field: [{"x": 1}]}}}}}
        assert render(items, test, now=now) == [] and render(items, live, now=now) == [{"x": 1}]
