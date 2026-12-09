"""The made-up notes add-on imports nothing of Daimon's but `daimon.core.extend`.

Read from its source (the AST), so an import inside a function, or a module named as a
string to `importlib.import_module` or `__import__`, counts too. Daimon's own packages are
import-linter's root packages. This is a review aid, not a wall: an add-on runs in Daimon's
process and can reach what it holds.
"""

import ast
import tomllib
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[4]
NOTES = ROOT / "addons" / "notes"
#: What an add-on may import of Daimon's: the interface, and the checks its tests run.
ALLOWED = frozenset({"daimon.core.extend", "daimon.core.extend.conformance"})
_DYNAMIC = frozenset({"import_module", "__import__"})


def daimon_packages() -> frozenset[str]:
    settings = tomllib.loads((ROOT / "pyproject.toml").read_text())["tool"]["importlinter"]
    return frozenset(settings["root_packages"])


def imported(source: str) -> list[str]:
    """Every module the source imports, by name."""
    names: list[str] = []
    for node in ast.walk(ast.parse(source)):
        if isinstance(node, ast.Import):
            names += [alias.name for alias in node.names]
        elif isinstance(node, ast.ImportFrom) and node.level == 0 and node.module:
            names.append(node.module)
        elif isinstance(node, ast.Call) and _called(node.func) in _DYNAMIC and node.args:
            first = node.args[0]
            if isinstance(first, ast.Constant) and isinstance(first.value, str):
                names.append(first.value)
    return names


def _called(func: ast.expr) -> str:
    if isinstance(func, ast.Attribute):
        return func.attr
    return func.id if isinstance(func, ast.Name) else ""


def forbidden(folder: Path) -> list[str]:
    """`path: module` for each import of Daimon's that is not the interface."""
    ours = daimon_packages()
    return [
        f"{path.relative_to(folder)}: {name}"
        for path in sorted(folder.rglob("*.py"))
        for name in imported(path.read_text())
        if name.split(".")[0] in ours and name not in ALLOWED
    ]


def test_the_notes_add_on_imports_nothing_of_daimons_but_the_interface() -> None:
    sources = sorted(NOTES.rglob("*.py"))
    assert sources, "the notes add-on's source is where this test looks"
    assert forbidden(NOTES) == []


@pytest.mark.parametrize(
    "planted",
    [
        "from daimon.core.stores.addon_bindings import get_binding\n",
        "import daimon.core.db\n",
        "from daimon.core._models import AddonBinding\n",
        "from daimon.core.extend.addons import Item\n",
        "def later():\n    from mux.errors import MuxError\n",
        "import importlib\nimportlib.import_module('daimon.core.config')\n",
    ],
    ids=["store", "runtime", "orm", "inner-module", "in-a-function", "by-name"],
)
def test_a_planted_internal_import_fails_it(tmp_path: Path, planted: str) -> None:
    package = tmp_path / "daimon_addon_planted"
    package.mkdir()
    (package / "__init__.py").write_text(f"from daimon.core.extend import Item\n{planted}")
    assert len(forbidden(tmp_path)) == 1
