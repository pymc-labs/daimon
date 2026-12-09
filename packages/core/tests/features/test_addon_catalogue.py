"""Exactly one function decides which add-on tools Daimon offers: `accepted`.

`installed()` is what the image declares, before any name Daimon has is taken out. Product
code reads it only where this test allows, each place with its reason; found by the syntax
tree of every product module, so a new reader fails here.
"""

from __future__ import annotations

import ast
from pathlib import Path

ROOT = Path(__file__).resolve().parents[4]
#: Every product package, beside the add-ons' own.
PRODUCT = (ROOT / "packages", ROOT / "apps")
#: The modules that may read `installed()`, and why.
READERS = {
    "packages/core/daimon/core/features/addon_catalogue.py": (
        "`accepted`: the one catalogue the server registers and the tool gate classes"
    ),
    "packages/adapters/cli/daimon/adapters/cli/commands/addons.py": (
        "`daimon addons check` and `bind` show and check what is declared, and never say "
        "what the server accepted: the command has no server's registered names"
    ),
}


def _reads_installed(source: str, path: Path) -> bool:
    if "installed" not in source:  # most modules: no need to parse them
        return False
    for node in ast.walk(ast.parse(source, str(path))):
        if (
            isinstance(node, ast.ImportFrom)
            and node.module == "daimon.core.extend"
            and any(alias.name == "installed" for alias in node.names)
        ):
            return True
        if isinstance(node, ast.Attribute) and node.attr == "installed":
            return True
    return False


def _product_modules() -> list[Path]:
    return [
        path
        for root in PRODUCT
        for path in sorted(root.rglob("*.py"))
        if "/tests/" not in path.as_posix()
        and "/daimon/testing/" not in path.as_posix()
        and ".venv" not in path.parts
    ]


def test_only_the_accepted_catalogue_and_the_declared_listing_read_installed() -> None:
    found = {
        path.relative_to(ROOT).as_posix()
        for path in _product_modules()
        if _reads_installed(path.read_text(), path)
    }
    assert found == set(READERS), sorted(found ^ set(READERS))
