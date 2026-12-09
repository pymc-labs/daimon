"""The import contracts of `daimon.core.extend`, proved on a made-up tree.

The contracts are read from `pyproject.toml`, so the lines proved are the lines
`lint-imports` runs on the repo. The tree holds only the modules they name, a made-up
`sqlalchemy` among them. Each case runs `lint-imports` once, a few tenths of a second.
"""

import tomllib
from pathlib import Path

import pytest
from daimon.testing.import_contracts import Contract, OptionValue, check_contracts

PYPROJECT = Path(__file__).resolve().parents[4] / "pyproject.toml"
PACKAGE = "daimon.core.extend"

#: Shaped like the repo: the declarations import errors, the add-on interface imports the id
#: kit, the tool safety check and a store import from the package, and the runtime and the
#: stores the interface must not reach exist beside it.
TREE = {
    "daimon/core/errors.py": "class DaimonError(Exception):\n    pass\n",
    "daimon/core/ids.py": "from daimon.core.errors import DaimonError\n",
    "daimon/core/extend/__init__.py": (
        "from daimon.core.extend.decl import ToolDecl\n"
        "from daimon.core.extend.addons import FamilyDecl\n"
        "from daimon.core.extend.loader import installed\n"
    ),
    "daimon/core/extend/decl.py": "from daimon.core.errors import DaimonError\n",
    "daimon/core/extend/addons.py": "from daimon.core.ids import DaimonError\n",
    "daimon/core/extend/checks.py": "from daimon.core.extend.addons import DaimonError\n",
    "daimon/core/extend/loader.py": "from daimon.core.extend.checks import DaimonError\n",
    "daimon/core/extend/conformance.py": "from daimon.core.extend.checks import DaimonError\n",
    "daimon/core/tool_safety.py": "from daimon.core.extend import ToolDecl\n",
    "daimon/core/stores/addon_bindings.py": "from daimon.core.extend import FamilyDecl\n",
    "daimon/core/db.py": "import sqlalchemy\n",
    "daimon/data/__init__.py": "",
    "daimon/adapters/__init__.py": "",
    "sqlalchemy/__init__.py": "",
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
    assert set(found) == {"layers", "protected", "forbidden"}, "a line of each kind"
    return found


def test_the_package_contracts_hold_on_a_tree_shaped_like_the_repo(
    tmp_path: Path, contracts: dict[str, Contract]
) -> None:
    results = check_contracts(tmp_path, TREE, list(contracts.values()))
    assert results.broken == ()


@pytest.mark.parametrize("inner", ["decl", "addons", "checks", "loader"])
def test_an_import_of_an_inner_module_from_outside_the_package_breaks_one(
    tmp_path: Path, contracts: dict[str, Contract], inner: str
) -> None:
    planted = {**TREE, "daimon/core/tool_safety.py": f"import daimon.core.extend.{inner}\n"}
    results = check_contracts(tmp_path, planted, list(contracts.values()))
    assert results.broken == (contracts["protected"].name,)


@pytest.mark.parametrize(
    "reached",
    [
        "daimon.core.stores.addon_bindings",
        "daimon.core.db",
        "daimon.data",
        "daimon.adapters",
        "sqlalchemy",
    ],
)
def test_an_add_on_interface_that_imports_the_runtime_or_a_store_breaks_one(
    tmp_path: Path, contracts: dict[str, Contract], reached: str
) -> None:
    planted = {**TREE, "daimon/core/extend/loader.py": f"import {reached}\n"}
    results = check_contracts(tmp_path, planted, list(contracts.values()))
    assert contracts["forbidden"].name in results.broken


def test_a_declaration_that_imports_the_tool_safety_check_breaks_one(
    tmp_path: Path, contracts: dict[str, Contract]
) -> None:
    planted = {
        **TREE,
        "daimon/core/extend/decl.py": "import daimon.core.tool_safety\n",
        "daimon/core/tool_safety.py": "",
    }
    results = check_contracts(tmp_path, planted, list(contracts.values()))
    assert results.broken == (contracts["layers"].name,)
