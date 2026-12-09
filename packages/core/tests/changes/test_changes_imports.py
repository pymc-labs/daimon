"""The import contracts of `daimon.core.changes`, proved on a made-up tree.

The contracts are read from `pyproject.toml`, so the lines proved are the lines `lint-imports`
runs on the repo. Each case runs `lint-imports` once, a few tenths of a second.
"""

import tomllib
from pathlib import Path

import pytest
from daimon.testing.import_contracts import Contract, OptionValue, check_contracts

REPO = Path(__file__).resolve().parents[4]
PACKAGE = "daimon.core.changes"

#: Shaped like the repo: the runner imports the decision, the journal, the declarations and the
#: audience; the demo chat's change imports the package.
TREE = {
    "daimon/core/errors.py": "class DaimonError(Exception):\n    pass\n",
    "daimon/core/audience/__init__.py": "import daimon.core.errors\n",
    "daimon/core/extend/__init__.py": "import daimon.core.errors\n",
    "daimon/core/changes/__init__.py": "from daimon.core.changes.run import run_change\n",
    "daimon/core/changes/decide.py": "import daimon.core.extend\n",
    "daimon/core/changes/journal.py": "import daimon.core.audience\n",
    "daimon/core/changes/run.py": (
        "import daimon.core.changes.decide\nimport daimon.core.changes.journal\n"
    ),
    "daimon/data/demo_edit.py": "from daimon.core.changes import Changed\n",
}


def _contracts() -> dict[str, Contract]:
    """The package's contracts in `pyproject.toml`, by kind."""
    found: dict[str, Contract] = {}
    for raw in tomllib.loads((REPO / "pyproject.toml").read_text())["tool"]["importlinter"][
        "contracts"
    ]:
        options: dict[str, OptionValue] = {
            k: tuple(str(item) for item in v) if isinstance(v, list) else v
            for k, v in raw.items()
            if k not in ("name", "type")
        }
        names = (n for v in options.values() if isinstance(v, tuple) for n in v)
        if any(name.startswith(PACKAGE) for name in names):
            assert raw["type"] not in found, f"a second {raw['type']} contract for {PACKAGE}"
            found[raw["type"]] = Contract(raw["name"], raw["type"], options)
    return found


@pytest.fixture(scope="module")
def contracts() -> dict[str, Contract]:
    found = _contracts()
    assert set(found) == {"layers", "protected"}, "a layers line and a protected line"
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
    ],
    ids=["repo-shaped", "inner-module", "declarations-reach-up", "audience-reaches-up"],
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
