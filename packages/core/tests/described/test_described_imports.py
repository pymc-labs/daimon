"""The import contracts of `daimon.core.described`, proved on a made-up tree.

The contracts are read from `pyproject.toml`, so the lines proved are the lines
`lint-imports` runs on the repo. The tree holds only the modules they name. Each case runs
`lint-imports` once, a few tenths of a second.
"""

import tomllib
from pathlib import Path

import pytest
from daimon.testing.import_contracts import Contract, OptionValue, check_contracts

PYPROJECT = Path(__file__).resolve().parents[4] / "pyproject.toml"
PACKAGE = "daimon.core.described"

#: Shaped like the repo: the table reads the family modules, and the tool safety check
#: reads the table.
TREE = {
    "daimon/core/described/__init__.py": "",
    "daimon/core/described/shape.py": "",
    "daimon/core/described/families/__init__.py": "from daimon.core.described.families import away\n",
    "daimon/core/described/families/away.py": "from daimon.core.described import shape\n",
    "daimon/core/described/table.py": "from daimon.core.described.families import away\n",
    "daimon/core/tool_safety.py": "from daimon.core.described import table\n",
}


def _option(value: object) -> OptionValue:
    if isinstance(value, list):
        return tuple(str(item) for item in value)
    assert isinstance(value, str | bool), value
    return value


def _names(options: dict[str, OptionValue]) -> set[str]:
    values = (v for v in options.values() if isinstance(v, tuple))
    return {name for value in values for name in value}


def _package_contracts() -> dict[str, Contract]:
    """The package's contracts in `pyproject.toml`, by kind."""
    found: dict[str, Contract] = {}
    for raw in tomllib.loads(PYPROJECT.read_text())["tool"]["importlinter"]["contracts"]:
        options = {k: _option(v) for k, v in raw.items() if k not in ("name", "type")}
        if any(name.startswith(PACKAGE) for name in _names(options)):
            assert raw["type"] not in found, f"a second {raw['type']} contract for {PACKAGE}"
            found[raw["type"]] = Contract(raw["name"], raw["type"], options)
    return found


@pytest.fixture(scope="module")
def contracts() -> dict[str, Contract]:
    found = _package_contracts()
    assert set(found) == {"layers", "protected"}, "a layers line and a protected line"
    return found


def test_the_package_contracts_hold_on_a_tree_shaped_like_the_repo(
    tmp_path: Path, contracts: dict[str, Contract]
) -> None:
    results = check_contracts(tmp_path, TREE, list(contracts.values()))
    assert results.broken == ()


def test_a_description_that_imports_the_tool_safety_check_breaks_one(
    tmp_path: Path, contracts: dict[str, Contract]
) -> None:
    planted = {
        **TREE,
        "daimon/core/described/shape.py": "import daimon.core.tool_safety\n",
        "daimon/core/tool_safety.py": "",
    }
    results = check_contracts(tmp_path, planted, list(contracts.values()))
    assert results.broken == (contracts["layers"].name,)


def test_an_import_of_a_family_module_from_outside_the_table_breaks_one(
    tmp_path: Path, contracts: dict[str, Contract]
) -> None:
    planted = {
        **TREE,
        "daimon/core/tool_safety.py": "from daimon.core.described.families import away\n",
    }
    results = check_contracts(tmp_path, planted, list(contracts.values()))
    assert results.broken == (contracts["protected"].name,)
