"""The import contracts of `daimon.core.changes`, proved on a made-up tree, and who calls
its runner, read from the repo.

The contracts are read from `pyproject.toml`, so the lines proved are the lines `lint-imports`
runs on the repo. Each case runs `lint-imports` once, a few tenths of a second.
"""

import ast
import tomllib
from collections.abc import Iterator
from pathlib import Path

import pytest
from daimon.testing.import_contracts import Contract, OptionValue, check_contracts

REPO = Path(__file__).resolve().parents[4]
PACKAGE = "daimon.core.changes"

#: Shaped like the repo: the runner imports the declarations, the journal and the audience; the
#: decision reads the tool descriptions; the tool safety check and server history's change
#: import the package.
TREE = {
    "daimon/core/errors.py": "class DaimonError(Exception):\n    pass\n",
    "daimon/core/audience/__init__.py": "import daimon.core.errors\n",
    "daimon/core/extend/__init__.py": "import daimon.core.errors\n",
    "daimon/core/described/__init__.py": "",
    "daimon/core/described/shape.py": "import daimon.core.errors\n",
    "daimon/core/changes/__init__.py": "from daimon.core.changes.run import run_change\n",
    "daimon/core/changes/decide.py": "import daimon.core.described.shape\nimport daimon.core.extend\n",
    "daimon/core/changes/journal.py": "import daimon.core.audience\n",
    "daimon/core/changes/run.py": (
        "import daimon.core.changes.decide\nimport daimon.core.changes.journal\n"
    ),
    "daimon/core/tool_safety.py": "from daimon.core import changes\n",
    "daimon/data/demo_edit.py": "from daimon.core.changes import Changed\n",
}


def _contracts() -> dict[str, Contract]:
    """The contracts in `pyproject.toml` that layer or protect the package, by kind; the one
    that layers the decision between the tool safety check and the descriptions is
    `decision`."""
    found: dict[str, Contract] = {}
    for raw in tomllib.loads((REPO / "pyproject.toml").read_text())["tool"]["importlinter"][
        "contracts"
    ]:
        options: dict[str, OptionValue] = {
            k: tuple(str(item) for item in v) if isinstance(v, list) else v
            for k, v in raw.items()
            if k not in ("name", "type")
        }
        named = (options.get(key, ()) for key in ("layers", "protected_modules"))
        names = (n for value in named if isinstance(value, tuple) for n in value)
        if any(name.startswith(PACKAGE) for name in names):
            layers = options.get("layers", ())
            decision = isinstance(layers, tuple) and "daimon.core.tool_safety" in layers
            key = "decision" if decision else raw["type"]
            assert key not in found, f"a second {key} contract for {PACKAGE}"
            found[key] = Contract(raw["name"], raw["type"], options)
    return found


@pytest.fixture(scope="module")
def contracts() -> dict[str, Contract]:
    found = _contracts()
    assert set(found) == {"layers", "protected", "decision"}, "two layers lines, one protected"
    inner = {
        f"{PACKAGE}.{path.stem}"
        for path in (REPO / "packages/core/daimon/core/changes").glob("*.py")
        if path.stem != "__init__"
    }
    protected = found["protected"].options["protected_modules"]
    assert isinstance(protected, tuple) and set(protected) == inner
    return found


@pytest.mark.parametrize(
    ("module", "planted", "breaks"),
    [
        (None, "", None),
        ("daimon/data/demo_edit.py", "from daimon.core.changes.run import Changed\n", "protected"),
        ("daimon/core/extend/__init__.py", "import daimon.core.changes\n", "layers"),
        ("daimon/core/audience/__init__.py", "import daimon.core.changes\n", "layers"),
        ("daimon/core/described/shape.py", "import daimon.core.changes\n", "decision"),
    ],
    ids=[
        "repo-shaped",
        "inner-module",
        "declarations-reach-up",
        "audience-reaches-up",
        "descriptions-reach-up",
    ],
)
def test_the_contracts_hold_and_one_planted_import_breaks_one(
    tmp_path: Path,
    contracts: dict[str, Contract],
    module: str | None,
    planted: str,
    breaks: str | None,
) -> None:
    tree = TREE if module is None else {**TREE, module: planted}
    results = check_contracts(tmp_path, tree, list(contracts.values()))
    assert results.broken == (() if breaks is None else (contracts[breaks].name,))


RUNNER = frozenset({"run_change", "undo_change"})
#: The package itself, and the MCP server, whose registered tools pass the tool safety check
#: before they run.
MAY_CALL = ("packages/core/daimon/core/changes/", "packages/adapters/mcp/daimon/adapters/mcp/")


def _runner_references(tree: ast.AST) -> Iterator[int]:
    """The lines that name the runner: a name, an attribute or an import of one."""
    for node in ast.walk(tree):
        if (
            (isinstance(node, ast.Name) and node.id in RUNNER)
            or (isinstance(node, ast.Attribute) and node.attr in RUNNER)
            or (isinstance(node, ast.ImportFrom) and any(a.name in RUNNER for a in node.names))
        ):
            yield node.lineno


def test_only_the_mcp_server_reaches_the_runner() -> None:
    """The runner decides nothing: its safety is that every call of it comes from a tool the
    MCP server registers, and every such call passes the tool safety check first. So outside
    the package, only `daimon.adapters.mcp` names `run_change` or `undo_change`, in product
    code (test support aside).

    This test fails the day a second caller appears. Whoever adds that caller also makes the
    decision carry its proof into the runner, and the runner check it before it acts. An
    exemption here is not the fix."""
    found = [
        f"{path.relative_to(REPO).as_posix()}:{line}"
        for path in sorted(REPO.glob("packages/**/*.py"))
        if "tests" not in path.relative_to(REPO).parts
        and not path.is_relative_to(REPO / "packages/testing")
        if any(name in (text := path.read_text()) for name in RUNNER)
        for line in _runner_references(ast.parse(text))
    ]
    outside = [where for where in found if not where.startswith(MAY_CALL)]
    assert outside == [], f"the runner reached past the tool safety check: {outside}"
    assert any(where.startswith(MAY_CALL[1]) for where in found), "the walk lost the server"
