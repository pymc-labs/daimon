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

#: Shaped like the repo: the table reads the family modules, the views and the decision read
#: today's facts, and the tool safety check reads the table and the decision's package.
TREE = {
    "daimon/core/described/__init__.py": "",
    "daimon/core/described/facts.py": "",
    "daimon/core/described/shape.py": "from daimon.core.described import facts\n",
    "daimon/core/described/families/__init__.py": "from daimon.core.described.families import away\n",
    "daimon/core/described/families/away.py": ("from daimon.core.described import facts, shape\n"),
    "daimon/core/described/table.py": "from daimon.core.described.families import away\n",
    "daimon/core/described/views.py": "from daimon.core.described import facts, table\n",
    "daimon/core/changes/__init__.py": "from daimon.core.changes.decide import decide\n",
    "daimon/core/changes/decide.py": "from daimon.core.described import facts, views\n",
    "daimon/core/tool_safety.py": (
        "from daimon.core import changes\nfrom daimon.core.described import table\n"
    ),
}


def _option(value: object) -> OptionValue:
    if isinstance(value, list):
        return tuple(str(item) for item in value)
    assert isinstance(value, str | bool), value
    return value


def _names(options: dict[str, OptionValue]) -> set[str]:
    values = (v for v in options.values() if isinstance(v, tuple))
    return {name for value in values for name in value}


FACTS = f"{PACKAGE}.facts"
"""The module the second protected line guards: today's facts."""


def _package_contracts() -> dict[str, Contract]:
    """The package's contracts in `pyproject.toml`: the layers line, the protected line of
    the family modules (`protected`) and the protected line of today's facts (`facts`)."""
    found: dict[str, Contract] = {}
    for raw in tomllib.loads(PYPROJECT.read_text())["tool"]["importlinter"]["contracts"]:
        options = {k: _option(v) for k, v in raw.items() if k not in ("name", "type")}
        if any(name.startswith(PACKAGE) for name in _names(options)):
            key = "facts" if options.get("protected_modules") == (FACTS,) else raw["type"]
            assert key not in found, f"a second {key} contract for {PACKAGE}"
            found[key] = Contract(raw["name"], raw["type"], options)
    return found


@pytest.fixture(scope="module")
def contracts() -> dict[str, Contract]:
    found = _package_contracts()
    assert set(found) == {"layers", "protected", "facts"}, "a layers line, two protected lines"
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


def test_only_the_views_and_the_decision_read_todays_facts(
    tmp_path: Path, contracts: dict[str, Contract]
) -> None:
    """The same five modules `test_only_views_and_decide_read_todays_facts` allows."""
    allowed = contracts["facts"].options["allowed_importers"]
    assert isinstance(allowed, tuple)
    assert set(allowed) == {
        f"{PACKAGE}.table",
        f"{PACKAGE}.families",
        f"{PACKAGE}.views",
        f"{PACKAGE}.shape",
        "daimon.core.changes.decide",
    }
    planted = {
        **TREE,
        "daimon/core/tool_safety.py": "from daimon.core.described import facts, table\n",
    }
    results = check_contracts(tmp_path, planted, list(contracts.values()))
    assert results.broken == (contracts["facts"].name,)
