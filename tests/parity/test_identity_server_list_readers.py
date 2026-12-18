"""Pin production server-list access by owner, receiver and operation."""

from __future__ import annotations

import ast
from collections import Counter
from pathlib import Path

_ROOT = Path(__file__).resolve().parents[2]
# path, enclosing function, receiver, AST access kind
_EXPECTED = Counter(
    {
        ("core/config.py", "McpIdentitySettings.model_post_init", "self", "load"): 1,
        ("core/config.py", "McpIdentitySettings.model_post_init", "self", "store"): 1,
        ("core/config.py", "McpIdentitySettings.ordinary_servers", "self", "load"): 1,
        ("core/integration_views.py", "load_mcp_catalogue", "a", "load"): 1,
        ("core/integration_views.py", "load_mcp_catalogue", "agent", "load"): 1,
        ("core/tool_safety.py", "annotation_use", "lookup", "load"): 1,
        ("adapters/web/integrations.py", "integrations_router.expiry", "a", "load"): 1,
        (
            "adapters/scheduler/daimon_actions.py",
            "DaimonActionsClient.server_url",
            "self",
            "load",
        ): 1,
        ("adapters/scheduler/daimon_actions.py", "DaimonActionsClient.call", "self", "load"): 1,
        ("adapters/cli/commands/cutover/names.py", "Table.__init__", "self", "store"): 1,
        ("adapters/cli/commands/cutover/names.py", "Table.__init__", "self", "load"): 1,
        ("adapters/cli/commands/cutover/names.py", "Table.document", "self", "load"): 1,
        ("adapters/cli/commands/cutover/names.py", "Table.renamed", "self", "load"): 2,
        ("adapters/cli/commands/cutover/names.py", "Table._references", "self", "load"): 1,
        (
            "adapters/discord/commands/cold_dm_views.py",
            "ServerSelector.__init__",
            "self",
            "store",
        ): 1,
        ("adapters/discord/commands/cold_dm_views.py", "ServerSelector._render", "self", "load"): 3,
        ("mux/drivers/openai/mcp_auth.py", "_decode_shared", "intent", "load"): 2,
        ("testing/headless_bindings.py", "serve_loopback", "server", "load"): 1,
        ("testing/qa_mcp_host.py", "serve", "server", "load"): 1,
    }
)


def _short_path(path: Path) -> str:
    parts = path.parts
    if "daimon" in parts:
        return "/".join(parts[parts.index("daimon") + 1 :])
    if "mux" in parts:
        return "/".join(parts[parts.index("mux") + 1 :])
    return str(path)


def _accesses(source: str, path: str) -> Counter[tuple[str, str, str, str]]:
    found: Counter[tuple[str, str, str, str]] = Counter()

    def visit(node: ast.AST, scope: tuple[str, ...]) -> None:
        if isinstance(node, (ast.ClassDef, ast.FunctionDef, ast.AsyncFunctionDef)):
            scope = (*scope, node.name)
        owner = ".".join(scope)
        if isinstance(node, ast.Attribute) and node.attr == "servers":
            found[path, owner, ast.unparse(node.value), type(node.ctx).__name__.lower()] += 1
        if (
            isinstance(node, ast.Call)
            and isinstance(node.func, ast.Name)
            and node.func.id in {"getattr", "setattr", "delattr", "hasattr"}
            and len(node.args) >= 2
            and isinstance(node.args[1], ast.Constant)
            and node.args[1].value == "servers"
        ):
            found[path, owner, ast.unparse(node.args[0]), node.func.id] += 1
        for child in ast.iter_child_nodes(node):
            visit(child, scope)

    visit(ast.parse(source), ())
    return found


def test_identity_server_list_readers_stay_in_validation_and_projection() -> None:
    found: Counter[tuple[str, str, str, str]] = Counter()
    for path in _ROOT.glob("packages/**/*.py"):
        if "tests" not in path.parts:
            found.update(_accesses(path.read_text(), _short_path(path.relative_to(_ROOT))))
    assert found == _EXPECTED, "a production server-list access needs review"


def test_inventory_detects_reflection_and_same_file_swap() -> None:
    path = "core/config.py"
    assert _accesses('def new(identity):\n    return getattr(identity, "servers")\n', path)
    source = "class McpIdentitySettings:\n    def replacement(self):\n        return self.servers\n"
    assert _accesses(source, path) != Counter(
        {key: value for key, value in _EXPECTED.items() if key[0] == path and key[3] == "load"}
    )
