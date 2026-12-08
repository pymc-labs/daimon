"""Import contracts for new packages, proved on a temporary package pair.

The repo commits a contract only for a package that exists; the change that creates a
package adds its lines to `[tool.importlinter]`. These tests prove the two shapes those
lines take, `layers` (a lower package never imports a higher one; here `data` may import
`core`, and `core` reaches `data` only through a Protocol) and `protected` (a package's
internal module is imported only from inside it), with `daimon.testing.import_contracts`,
which a later change uses for its own planted-import test. Each case runs `lint-imports`
once or twice, a few tenths of a second each.
"""

from pathlib import Path

import pytest
from daimon.testing.import_contracts import Contract, ContractsDidNotRun, check_contracts

LAYERS = Contract(
    "orchard data sits above orchard core", "layers", {"layers": ("orchard.data", "orchard.core")}
)
PROTECTED = Contract(
    "only orchard data reads its rows",
    "protected",
    {"protected_modules": ("orchard.data._rows",), "allowed_importers": ("orchard.data",)},
)
PAIR = {
    # core declares what it needs; data provides it, and is wired in at start
    "orchard/core/ports.py": "from typing import Protocol\n\n\nclass Rows(Protocol):\n    def count(self) -> int: ...\n",
    "orchard/data/_rows.py": "ROWS = (1, 2, 3)\n",
    "orchard/data/reader.py": "from orchard.core.ports import Rows\nfrom orchard.data._rows import ROWS\n",
    "orchard/web/page.py": "from orchard.core import ports\n",
}


def test_a_layers_contract_fails_an_import_from_the_lower_package_of_the_pair(
    tmp_path: Path,
) -> None:
    assert check_contracts(tmp_path / "kept", PAIR, [LAYERS]).broken == ()
    upward = {**PAIR, "orchard/core/wiring.py": "from orchard.data import reader\n"}
    assert check_contracts(tmp_path / "broken", upward, [LAYERS]).broken == (LAYERS.name,)


def test_a_protected_contract_fails_an_import_of_an_internal_module_from_outside(
    tmp_path: Path,
) -> None:
    results = check_contracts(tmp_path / "kept", PAIR, [LAYERS, PROTECTED])
    assert (results.kept, results.broken) == ((LAYERS.name, PROTECTED.name), ())
    outside = {**PAIR, "orchard/web/page.py": "from orchard.data._rows import ROWS\n"}
    assert check_contracts(tmp_path / "broken", outside, [PROTECTED]).broken == (PROTECTED.name,)


def test_a_contract_that_names_a_package_that_does_not_exist_does_not_run(
    tmp_path: Path,
) -> None:
    later = Contract(
        "names a later package", "layers", {"layers": ("orchard.policy", "orchard.core")}
    )
    with pytest.raises(ContractsDidNotRun, match="orchard.policy does not exist") as failed:
        check_contracts(tmp_path, PAIR, [later])
    assert failed.value.code == "contracts_did_not_run"
