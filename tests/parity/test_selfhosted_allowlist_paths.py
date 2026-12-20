"""Executable record: the tenant's self-hosted model list decides every pick list and turn.

The list is read through `daimon.core.selfhosted_models` only: `load_model_offer` for what
is listed and picked, `load_turn_setup` for what a turn may run, both by the same
`offered` test. A path reading the field elsewhere, or building the service without the
deployment's settings (which carry the `selfhosted_harness` switch), is a new path to review.
"""

from __future__ import annotations

import ast
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
MODELS = "packages/core/daimon/core/selfhosted_models.py"
# path -> why it may read the raw list
READERS = {
    MODELS: "the offer and turn admission",
    "packages/core/daimon/core/stores/access_policy.py": "the store",
    "packages/core/daimon/core/agent_configuration.py": "a chat change's reference and digest",
    "packages/core/daimon/core/confirmation.py": "the card of that change",
    "packages/adapters/web/daimon/adapters/web/admin_settings.py": "the admin's own checklist",
    "packages/adapters/cli/daimon/adapters/cli/commands/tenants.py": "the operator's snapshot",
}
# path -> why an offer is loaded without the deployment's settings (the list still applies)
NO_SETTINGS = {
    "packages/core/daimon/core/defaults/owned.py": "the keyless default model",
    "packages/core/daimon/core/thread_models.py": "an effort list for a stored pick",
}


def _sources() -> list[Path]:
    roots = [ROOT / "packages/core/daimon", *sorted((ROOT / "packages/adapters").glob("*/daimon"))]
    return [path for root in roots for path in sorted(root.rglob("*.py"))]


def _calls(path: Path) -> list[ast.Call]:
    tree = ast.parse(path.read_text(), path.as_posix())
    return [node for node in ast.walk(tree) if isinstance(node, ast.Call)]


def _name(call: ast.Call) -> str | None:
    func = call.func
    return func.id if isinstance(func, ast.Name) else getattr(func, "attr", None)


def test_the_raw_list_is_read_only_where_the_offer_or_an_admin_needs_it() -> None:
    readers = set()
    for path in _sources():
        tree = ast.parse(path.read_text(), path.as_posix())
        if any(
            isinstance(n, ast.Attribute) and n.attr == "selfhosted_models" for n in ast.walk(tree)
        ):
            readers.add(path.relative_to(ROOT).as_posix())
    assert readers == set(READERS), f"the model list is read on a new path: {sorted(readers)}"


def test_listing_and_admission_apply_the_same_list() -> None:
    tree = ast.parse((ROOT / MODELS).read_text())
    funcs = {n.name: n for n in ast.walk(tree) if isinstance(n, ast.AsyncFunctionDef)}
    for name in ("load_model_offer", "load_turn_setup"):
        called = {_name(c) for c in ast.walk(funcs[name]) if isinstance(c, ast.Call)}
        assert "offered" in called, f"{name} must test a model against the list with `offered`"


def test_every_backend_service_gets_the_deployment_settings() -> None:
    bare = []
    for path in _sources():
        rel = path.relative_to(ROOT).as_posix()
        for call in _calls(path):
            if _name(call) in {"make_backend_service", "AgentBackendService"} and not any(
                k.arg == "deployment" for k in call.keywords
            ):
                bare.append(f"{rel}:{call.lineno}")
    assert bare == [], f"a backend service without `deployment=`: {bare}"


def test_an_offer_without_settings_is_loaded_only_where_recorded() -> None:
    found = set()
    for path in _sources():
        for call in _calls(path):
            kw = {k.arg: k.value for k in call.keywords}
            none = isinstance(kw.get("settings"), ast.Constant) and kw["settings"].value is None
            if _name(call) in {"load_model_offer", "load_turn_setup"} and none:
                found.add(path.relative_to(ROOT).as_posix())
    assert found == set(NO_SETTINGS), f"an offer loaded without settings: {sorted(found)}"
