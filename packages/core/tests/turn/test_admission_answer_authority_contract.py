"""Answer evidence cannot grant authority to start or run a turn."""

from __future__ import annotations

import ast
from pathlib import Path


def test_answer_evidence_is_used_only_to_build_the_answer_read() -> None:
    source = Path(__file__).parents[2] / "daimon/core/turn/admission.py"
    module = ast.parse(source.read_text())
    gates = next(
        node
        for node in module.body
        if isinstance(node, ast.AsyncFunctionDef) and node.name == "_admit_gates"
    )
    uses = [
        node
        for node in ast.walk(gates)
        if isinstance(node, ast.Name) and node.id == "asking_evidence"
    ]
    assert len(uses) == 2, "answer evidence may only be made and read for routing"
    reads = [
        node.attr
        for node in ast.walk(gates)
        if isinstance(node, ast.Attribute)
        and isinstance(node.value, ast.Name)
        and node.value.id == "asking_evidence"
    ]
    assert reads == ["person"]
    calls = {
        node.func.id: node.lineno
        for node in ast.walk(gates)
        if isinstance(node, ast.Call)
        and isinstance(node.func, ast.Name)
        and node.func.id in {"require_turn_start", "resolve_asking_person"}
    }
    assert calls["require_turn_start"] < calls["resolve_asking_person"]


def test_participation_gate_keeps_the_authorization_subject_separate() -> None:
    source = Path(__file__).parents[2] / "daimon/core/rule_views.py"
    module = ast.parse(source.read_text())
    gate = next(
        node
        for node in module.body
        if isinstance(node, ast.AsyncFunctionDef) and node.name == "is_thread_turn_refused"
    )
    authorize_call = next(
        node
        for node in ast.walk(gate)
        if isinstance(node, ast.Call)
        and isinstance(node.func, ast.Name)
        and node.func.id == "authorize"
    )
    subject = next(keyword.value for keyword in authorize_call.keywords if keyword.arg == "subject")
    assert isinstance(subject, ast.Call)
    assert isinstance(subject.func, ast.Name) and subject.func.id == "Subject"
    assert not subject.args and not subject.keywords
