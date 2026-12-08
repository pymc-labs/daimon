"""Import-linter contracts checked on a temporary package tree.

The repo's contracts live in `[tool.importlinter]` in `pyproject.toml`, and a contract
names only packages that exist. The change that creates a package adds its contract lines
there and proves them here: it writes a small made-up tree whose imports keep and break
the contract's shape, and `check_contracts` runs `lint-imports` on that tree alone.
"""

from __future__ import annotations

import json
import re
import shutil
import subprocess
import sys
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Literal

from daimon.core.errors import DaimonError

_ANSI = re.compile(r"\x1b\[[0-9;]*m")
_RESULT = re.compile(r"^(?P<name>.+?) (?P<result>KEPT|BROKEN)\b")

type ContractKind = Literal["forbidden", "independence", "layers", "protected", "acyclic_siblings"]
type OptionValue = str | bool | tuple[str, ...]


@dataclass(frozen=True, slots=True)
class Contract:
    """One contract as `pyproject.toml` writes it: its name, its `type`, and its options."""

    name: str
    kind: ContractKind
    options: Mapping[str, OptionValue]


@dataclass(frozen=True, slots=True)
class ContractResults:
    """The names of the contracts `lint-imports` kept and broke."""

    kept: tuple[str, ...]
    broken: tuple[str, ...]


class ContractsDidNotRun(DaimonError):
    """`lint-imports` did not report every contract: its configuration or the tree is wrong."""

    code: Literal["contracts_did_not_run"] = "contracts_did_not_run"


def write_tree(root: Path, modules: Mapping[str, str]) -> None:
    """Write each module (`"orchard/data/reader.py"` to its source) under `root`, with an
    empty `__init__.py` in every folder that has none."""
    for path, source in modules.items():
        target = root / path
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(source)
    for path in modules:
        for folder in Path(path).parents:
            init = root / folder / "__init__.py"
            if folder != Path(".") and not init.exists():
                init.write_text("")


def _toml_line(key: str, value: OptionValue) -> str:
    """One TOML line; JSON's strings, booleans and lists of strings are TOML's too."""
    return f"{key} = {json.dumps(list(value) if isinstance(value, tuple) else value)}"


def settings(root_packages: Sequence[str], contracts: Sequence[Contract]) -> str:
    """The `[tool.importlinter]` text of a `pyproject.toml` holding these contracts."""
    lines = ["[tool.importlinter]", _toml_line("root_packages", tuple(root_packages))]
    for contract in contracts:
        lines += ["", "[[tool.importlinter.contracts]]", _toml_line("name", contract.name)]
        lines.append(_toml_line("type", contract.kind))
        lines += [_toml_line(key, value) for key, value in contract.options.items()]
    return "\n".join(lines) + "\n"


def _lint_imports() -> str:
    beside = Path(sys.executable).parent / "lint-imports"
    return str(beside) if beside.exists() else shutil.which("lint-imports") or "lint-imports"


def check_contracts(
    root: Path, modules: Mapping[str, str], contracts: Sequence[Contract]
) -> ContractResults:
    """Write `modules` under the empty folder `root`, run `lint-imports` there with only
    `contracts`, and return which it kept and which it broke."""
    write_tree(root, modules)
    packages = sorted({Path(path).parts[0] for path in modules})
    (root / "pyproject.toml").write_text(settings(packages, contracts))
    run = subprocess.run(
        [_lint_imports(), "--no-cache"], cwd=root, capture_output=True, text=True, check=False
    )
    found = [m for line in run.stdout.splitlines() if (m := _RESULT.match(_ANSI.sub("", line)))]
    results = ContractResults(
        kept=tuple(m["name"] for m in found if m["result"] == "KEPT"),
        broken=tuple(m["name"] for m in found if m["result"] == "BROKEN"),
    )
    if sorted((*results.kept, *results.broken)) != sorted(c.name for c in contracts):
        said = [line for line in (run.stdout + run.stderr).splitlines() if line.strip()]
        raise ContractsDidNotRun(said[-1] if said else "lint-imports printed nothing")
    return results
