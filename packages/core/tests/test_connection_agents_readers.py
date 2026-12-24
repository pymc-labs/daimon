"""Who reads which connections an agent was given: only `daimon.core.connections` and the store.

Everything else asks `agent_servers.usable_by` or `named`, so that what an agent has can come
from somewhere else later by changing one place. The readers are found in the store's own code:
every function that selects from the table, and the table's model.
"""

from __future__ import annotations

import ast
from pathlib import Path

PACKAGES = Path(__file__).resolve().parents[2]
STORE = PACKAGES / "core/daimon/core/stores/connections.py"
STORE_MODULE = "daimon.core.stores.connections"
MODEL = "ConnectionAgent"
ALLOWED = (
    "core/daimon/core/connections/",
    "core/daimon/core/stores/",
    "core/daimon/core/_models.py",
)


def _selects_the_table(function: ast.AsyncFunctionDef | ast.FunctionDef) -> bool:
    return any(
        isinstance(call, ast.Call)
        and isinstance(call.func, ast.Name)
        and call.func.id == "select"
        and any(isinstance(n, ast.Name) and n.id == MODEL for n in ast.walk(call))
        for call in ast.walk(function)
    )


def _store_readers() -> set[str]:
    tree = ast.parse(STORE.read_text())
    return {
        node.name
        for node in tree.body
        if isinstance(node, ast.AsyncFunctionDef | ast.FunctionDef) and _selects_the_table(node)
    }


def _reads(tree: ast.Module, readers: set[str]) -> bool:
    """Whether the module uses the table's model or a reader of the store, by any import."""
    aliases: set[str] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.ImportFrom):
            names = {a.name: a.asname or a.name for a in node.names}
            if node.module == "daimon.core.stores" and "connections" in names:
                aliases.add(names["connections"])
            if node.module == STORE_MODULE and names.keys() & (readers | {MODEL, f"{MODEL}Row"}):
                return True
            if node.module == "daimon.core._models" and MODEL in names:
                return True
        elif isinstance(node, ast.Import):
            aliases |= {a.asname for a in node.names if a.name == STORE_MODULE and a.asname}
    return any(
        isinstance(node, ast.Attribute)
        and node.attr in readers
        and isinstance(node.value, ast.Name)
        and node.value.id in aliases
        for node in ast.walk(tree)
    )


def test_the_store_reads_the_table_through_the_functions_this_test_finds() -> None:
    assert _store_readers() >= {"agent_connections", "list_agents"}, "the finder lost the readers"


def test_only_the_connections_package_and_the_store_read_what_was_given_to_agents() -> None:
    readers = _store_readers()
    found = {
        name
        for path in PACKAGES.rglob("daimon/**/*.py")
        if "/tests/" not in (name := path.relative_to(PACKAGES).as_posix())
        and not name.startswith("testing/")
        and not name.startswith(ALLOWED)
        and _reads(ast.parse(path.read_text()), readers)
    }
    assert not found, (
        f"{sorted(found)} read the connections given to an agent. Ask `agent_servers.usable_by` "
        "or `named`, or move the read into `daimon.core.connections`."
    )
