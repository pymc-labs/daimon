"""The import contracts of `daimon.testing.demo`, proved on a made-up tree.

The contracts are read from `pyproject.toml`, so the lines proved are the lines `lint-imports`
runs on the repo. Each case runs `lint-imports` once, a few tenths of a second.
"""

import tomllib
from pathlib import Path

import pytest
from daimon.testing.import_contracts import Contract, OptionValue, check_contracts

REPO = Path(__file__).resolve().parents[3]
DEMO = REPO / "packages/testing/daimon/testing/demo"
LAYERS = "The demo sits above the test world"
PROTECTED = "Only daimon.testing.demo imports its inner modules"

#: Shaped like the repo: the driver imports the script, its checks, the operator's steps, the
#: seed and the copy's side, the seed the script and the test world, and a test imports the
#: package.
TREE = {
    "daimon/testing/world/__init__.py": "",
    "daimon/testing/demo/__init__.py": "from daimon.testing.demo.driver import converse\n",
    "daimon/testing/demo/model.py": "",
    "daimon/testing/demo/checks.py": "",
    "daimon/testing/demo/operator_steps.py": (
        "import daimon.testing.demo.checks\nimport daimon.testing.demo.model\n"
        "import daimon.testing.demo.seeding\n"
    ),
    "daimon/testing/demo/seeding.py": "import daimon.testing.demo.model\nimport daimon.testing.world\n",
    "daimon/testing/demo/copy_side.py": "",
    "daimon/testing/demo/driver.py": (
        "import daimon.testing.demo.checks\nimport daimon.testing.demo.model\n"
        "import daimon.testing.demo.operator_steps\nimport daimon.testing.demo.seeding\n"
        "import daimon.testing.demo.copy_side\n"
    ),
    "daimon/testing/check.py": "from daimon.testing.demo import converse\n",
}


def _contract(name: str) -> Contract:
    raw = [
        c
        for c in tomllib.loads((REPO / "pyproject.toml").read_text())["tool"]["importlinter"][
            "contracts"
        ]
        if c["name"] == name
    ]
    assert len(raw) == 1, f"pyproject.toml has no import contract named {name!r}"
    options: dict[str, OptionValue] = {
        k: tuple(str(item) for item in v) if isinstance(v, list) else v
        for k, v in raw[0].items()
        if k not in ("name", "type")
    }
    return Contract(name, raw[0]["type"], options)


@pytest.fixture(scope="module")
def contracts() -> dict[str, Contract]:
    found = {name: _contract(name) for name in (LAYERS, PROTECTED)}
    inner = {
        f"daimon.testing.demo.{path.stem}"
        for path in DEMO.glob("*.py")
        if path.stem not in ("__init__", "__main__")
    }
    protected = found[PROTECTED].options["protected_modules"]
    assert isinstance(protected, tuple) and set(protected) == inner, "every inner module"
    return found


@pytest.mark.parametrize(
    ("module", "planted", "breaks"),
    [
        (None, "", None),
        ("daimon/testing/check.py", "import daimon.testing.demo.seeding\n", PROTECTED),
        ("daimon/testing/world/__init__.py", "import daimon.testing.demo\n", LAYERS),
    ],
    ids=["repo-shaped", "inner-module", "world-reaches-up"],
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
    assert results.broken == (() if breaks is None else (breaks,))
