"""Workflow defaults: workflows, their pages, mentions and polls are on; the rest ship off."""

from __future__ import annotations

import ast
import uuid
from decimal import Decimal
from pathlib import Path

from daimon.core.features.registry import FEATURES
from daimon.core.features.snapshot import FeaturePlace, FeatureSnapshot, resolve_one
from daimon.core.workflows import gate
from daimon.core.workflows.features import KEYS, WorkflowFeatures, workflow_features


def test_workflow_features_defaults() -> None:
    place = FeaturePlace(uuid.uuid4(), "web", backend="anthropic")
    keys = (*KEYS, "web.workflows")
    snapshot = FeatureSnapshot(
        place, 1, {k: resolve_one(FEATURES[k], None, place, []) for k in keys}
    )
    assert workflow_features(snapshot) == WorkflowFeatures(
        enabled=True,
        webhooks=True,
        code=True,
        mentions=True,
        messages=False,  # Discord's alone
        polls=True,
        scoped_writes=True,
        run_budget_usd=Decimal(5),
        retention_days=90,
    )
    assert snapshot.on("web.workflows"), "the web module is on too"


def test_features_are_read_at_home_through_one_helper() -> None:
    """D2: workflows read features through `gate.home_features`; only the mention check
    (its own channel) and `_budget`'s workspace-level list view read them elsewhere."""
    allowed = {("mentions.py", "claim_mention"), ("service.py", "_budget")}
    root = Path(gate.__file__).parent
    found: list[tuple[str, str]] = []
    for path in sorted(root.glob("*.py")):
        if path.name == "gate.py":
            continue
        for fn in ast.walk(ast.parse(path.read_text())):
            if not isinstance(fn, ast.FunctionDef | ast.AsyncFunctionDef):
                continue
            for call in ast.walk(fn):
                func = call.func if isinstance(call, ast.Call) else None
                name = func.attr if isinstance(func, ast.Attribute) else getattr(func, "id", None)
                if name in {"features_at", "resolve_features"}:
                    found.append((path.name, fn.name))
    assert set(found) <= allowed, f"read features with gate.home_features: {set(found) - allowed}"
