"""Executable record: every path that lists, checks or stores a model reads the tenant's offer.

Self-hosted models exist only in a tenant's offer (`daimon.core.selfhosted_models`), so a
static list (`selectable_models`, `agent_catalog`) never names one. A static call outside
the catalog modules is allowed only where it can never decide a self-hosted pick, with the
reason below. The count may only fall; a new call is a new pick path to route through the
offer (`list_model_choices`, `catalog_model`, `pickable_models` or `offered_model`).
"""

from __future__ import annotations

import ast
from collections import Counter
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
STATIC = {"selectable_models", "agent_catalog"}
# Where the static lists are defined and merged with the offer.
CATALOG = {
    "packages/core/daimon/core/agent_model_names.py",
    "packages/core/daimon/core/models_catalog.py",
    "packages/core/daimon/core/selfhosted_models.py",
}
# path -> (calls, why none of them decides a self-hosted pick)
ALLOWED: dict[str, tuple[int, str]] = {
    "packages/core/daimon/core/channel_backend.py": (1, "fixed backends only, after open ones"),
    "packages/core/daimon/core/mux_compat.py": (1, "names a record's OpenAI or Gemini model"),
    "packages/core/daimon/core/defaults/owned.py": (1, "a fixed backend's default"),
    "packages/core/daimon/core/turn/shown_model.py": (1, "a card label, no pick"),
    "packages/core/daimon/core/turn/openai_deployment.py": (2, "OpenAI's own turn"),
    "packages/core/daimon/core/turn/gemini_deployment.py": (3, "Gemini's own turn"),
    "packages/core/daimon/core/turn/runtime_defaults.py": (2, "OpenAI and Gemini defaults"),
    "packages/core/daimon/core/workflows/preflight.py": (1, "refuses self-hosted steps"),
    "packages/adapters/mcp/daimon/adapters/mcp/tools/agents.py": (2, "Claude list; fixed only"),
    "packages/adapters/web/daimon/adapters/web/agents.py": (2, "create form, no self-hosted"),
    "packages/adapters/cli/daimon/adapters/cli/commands/agents.py": (2, "fixed backends only"),
}


def _sources() -> list[Path]:
    roots = [ROOT / "packages/core/daimon", *sorted((ROOT / "packages/adapters").glob("*/daimon"))]
    return [path for root in roots for path in sorted(root.rglob("*.py"))]


def _calls(tree: ast.AST) -> list[ast.Call]:
    return [node for node in ast.walk(tree) if isinstance(node, ast.Call)]


def _name(call: ast.Call) -> str | None:
    func = call.func
    return func.id if isinstance(func, ast.Name) else getattr(func, "attr", None)


def test_static_model_lists_are_read_only_where_no_self_hosted_pick_is_decided() -> None:
    found: Counter[str] = Counter()
    for path in _sources():
        rel = path.relative_to(ROOT).as_posix()
        if rel in CATALOG:
            continue
        tree = ast.parse(path.read_text(), rel)
        found[rel] += sum(_name(call) in STATIC for call in _calls(tree))
    current = {rel: count for rel, count in found.items() if count}
    expected = {rel: count for rel, (count, _) in ALLOWED.items()}
    assert current == expected, (
        "A static model list is read on a new path: route it through the tenant's offer, "
        f"or lower its count here once a call is gone. Now: {current}"
    )


def test_every_catalog_lookup_passes_an_offer() -> None:
    """`list_model_choices` and `catalog_model` see self-hosted models only through `offer`."""
    bare: list[str] = []
    for path in _sources():
        rel = path.relative_to(ROOT).as_posix()
        for call in _calls(ast.parse(path.read_text(), rel)):
            if _name(call) not in {"list_model_choices", "catalog_model"}:
                continue
            offer = next((k.value for k in call.keywords if k.arg == "offer"), None)
            if offer is None or (isinstance(offer, ast.Constant) and offer.value is None):
                bare.append(f"{rel}:{call.lineno}")
    assert bare == [], f"a catalog lookup without the tenant's offer: {bare}"
