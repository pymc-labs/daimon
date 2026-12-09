"""The directory's import contract bites: read from `pyproject.toml`, it is run on a made-up
tree that keeps it, then on the same tree with one import planted that breaks it.

The directory's inner modules (`audience`, `discord`, `marks`, `publish`, `read`) are imported from inside the
directory alone; everyone else goes through `daimon.core.directory`. Each case runs `lint-imports`
twice, a few tenths of a second each.
"""

from __future__ import annotations

import tomllib
from pathlib import Path

import pytest
from daimon.testing.import_contracts import Contract, OptionValue, check_contracts

REPO = Path(__file__).resolve().parents[3]
PROTECTED = "Only the directory imports its inner modules"
#: The directory with its inner modules, one importing the other, and its callers.
TREE = {
    "daimon/core/directory/__init__.py": "from daimon.core.directory import audience, publish\n",
    "daimon/core/directory/audience.py": "from daimon.core.directory.read import reach\n",
    "daimon/core/directory/discord.py": "from daimon.core.directory.publish import ORIGIN\n",
    "daimon/core/directory/marks.py": "",
    "daimon/core/directory/publish.py": "import daimon.core.ids\n",
    "daimon/core/directory/read.py": "from daimon.core.directory.publish import ORIGIN\n",
    "daimon/core/ids.py": "",
    "daimon/data/engine.py": "import daimon.core.directory\n",
    "daimon/testing/sources/chat_world.py": "from daimon.core.directory import reach\n",
}


def _contract() -> Contract:
    contracts = tomllib.loads((REPO / "pyproject.toml").read_text())["tool"]["importlinter"][
        "contracts"
    ]
    found = [c for c in contracts if c["name"] == PROTECTED]
    assert len(found) == 1, f"pyproject.toml has no import contract named {PROTECTED!r}"
    options: dict[str, OptionValue] = {
        key: tuple(value) if isinstance(value, list) else value
        for key, value in found[0].items()
        if key not in {"name", "type"}
    }
    return Contract(PROTECTED, found[0]["type"], options)


def test_the_contract_covers_every_inner_module_of_the_directory() -> None:
    inner = {
        f"daimon.core.directory.{path.stem}"
        for path in (REPO / "packages/core/daimon/core/directory").glob("*.py")
        if path.stem != "__init__"
    }
    options = _contract().options
    protected = options["protected_modules"]
    assert isinstance(protected, tuple), "protected_modules is a list of modules"
    assert set(protected) == inner
    assert options["allowed_importers"] == ("daimon.core.directory",)


@pytest.mark.parametrize(
    ("module", "planted"),
    [
        ("daimon/data/engine.py", "from daimon.core.directory.publish import publish_room\n"),
        ("daimon/testing/sources/chat_world.py", "import daimon.core.directory.read\n"),
    ],
)
def test_a_planted_import_of_an_inner_module_breaks_the_contract(
    tmp_path: Path, module: str, planted: str
) -> None:
    """The planted import is in a temporary tree, so no repo file is ever dirty."""
    contract = _contract()
    kept = check_contracts(tmp_path / "kept", TREE, [contract])
    assert kept.kept == (PROTECTED,), "the made-up tree keeps the contract"
    broken = check_contracts(tmp_path / "broken", {**TREE, module: planted}, [contract])
    assert broken.broken == (PROTECTED,), f"{planted.strip()} in {module} breaks it"
