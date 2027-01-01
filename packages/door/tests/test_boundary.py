"""A company's own server installs this package alone: it imports nothing of Daimon, and nothing
beyond the standard library and its one declared dependency, the token library with its crypto
extra. The scan reads the installed package's modules, so it holds for the wheel too."""

from __future__ import annotations

import ast
import sys
from importlib.metadata import requires, version
from pathlib import Path

import daimon_door
from packaging.requirements import Requirement

INSTALLED = Path(daimon_door.__file__).parent
DECLARED = {"pyjwt": {"jwt"}, "pyjwt[crypto]": {"jwt", "cryptography"}}
"""The import names each allowed requirement brings."""


def imported_roots(source: str) -> set[str]:
    """The top-level names a module imports, relative imports left out."""
    roots: set[str] = set()
    for node in ast.walk(ast.parse(source)):
        if isinstance(node, ast.Import):
            roots |= {alias.name.split(".")[0] for alias in node.names}
        elif isinstance(node, ast.ImportFrom) and node.module and not node.level:
            roots.add(node.module.split(".")[0])
    return roots


def outside(source: str, allowed: set[str]) -> set[str]:
    """What `source` imports beyond the standard library and `allowed`."""
    return {
        root for root in imported_roots(source) if root not in sys.stdlib_module_names
    } - allowed


def _declared() -> set[str]:
    requirements = [Requirement(line) for line in requires("daimon-door") or []]
    assert all(not requirement.marker for requirement in requirements), "no optional dependency"
    names = {
        f"{r.name}[{','.join(sorted(r.extras))}]" if r.extras else r.name for r in requirements
    }
    assert names <= DECLARED.keys(), f"a dependency beyond the token library: {names}"
    return set().union(*(DECLARED[name] for name in names))


def test_every_module_imports_only_the_standard_library_and_the_declared_dependency() -> None:
    allowed = _declared() | {"daimon_door"}
    modules = sorted(INSTALLED.rglob("*.py"))
    assert modules, "the scan found the package's modules"
    found = {
        path.relative_to(INSTALLED).as_posix(): extra
        for path in modules
        if (extra := outside(path.read_text(encoding="utf-8"), allowed))
    }
    assert found == {}, "the package imports what a company's server would not have installed"


def test_the_scan_flags_daimon_and_passes_the_token_library() -> None:
    allowed = {"jwt", "cryptography", "daimon_door"}
    assert outside("import daimon.core.config\n", allowed) == {"daimon"}, "Daimon is flagged"
    assert outside("from mux.contracts import x\n", allowed) == {"mux"}, "so is mux"
    assert outside("import jwt\nfrom cryptography.x import y\nimport json\n", allowed) == set(), (
        "the token library and the standard library pass"
    )
    assert outside("from . import _door\nfrom ._document import Space\n", allowed) == set(), (
        "the package's own modules pass"
    )


PUBLIC = {
    # The receiver.
    "Door", "Identity", "Call", "Erasure", "SpentIds", "MemorySpentIds", "key_id",
    "write_result", "UNCONFIRMED", "ToolKind", "Refused", "Code", "Stage", "request_method",
    # The one model of audience document version 2, for Daimon's signer and a server's tests.
    "VERSION", "Document", "Caller", "LiveCaller", "PersonalCaller", "UnattendedCaller",
    "ObserverCaller", "AgentCaller", "Entry", "Person", "Operation", "Read", "OwnerRead", "CardWrite",
    "GateOff", "Place", "Off", "Unreadable", "Unplaced", "Placed", "PlaceKind", "Evidence",
    "Space", "History", "Own", "PrivateCoverage", "read_document", "document_text", "JsonValue",
    "__version__", "digest", "strict_json", "validate_tools",
    # One permission for one file, and what kind of proof each kind of tool takes.
    "FileGrantWrite", "FileFacts", "FILE_ID", "FILE_KEY", "read_file_facts", "is_write", "needs_exact_card",
    "may_run_under_sitting", "EFFECT", "Effect",
    # Document version 3: a contained workflow step, its one outcome and the question about it.
    "STEP_VERSION", "STEP_ITEM", "STEP_OUTCOME", "Step", "StepDocument", "StepProfile",
    "StepOutcome", "step_wire",
}  # fmt: skip
"""Every public name of the package, written out: one added or removed changes the release."""


def test_the_public_names_are_the_version_2_api_and_each_one_is_there() -> None:
    assert set(daimon_door.__all__) == PUBLIC, "the public names, and no other"
    assert len(daimon_door.__all__) == len(PUBLIC), "each listed once"
    missing = [name for name in PUBLIC if not hasattr(daimon_door, name)]
    assert missing == [], "every listed name imports"
    assert (daimon_door.VERSION, daimon_door.STEP_VERSION) == (2, 3), "the versions it reads"
    assert daimon_door.__version__ == version("daimon-door"), "the installed release"
