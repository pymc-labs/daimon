"""No code that runs inside a protected transaction can replace it unseen.

`door_execution` owns two PostgreSQL transactions per protected block (the locking
transaction and the read snapshot) and checks at each step that SQLAlchemy still holds
them. A rollback or commit below SQLAlchemy (the driver connection, `run_sync`, or raw
`ROLLBACK`/`COMMIT`/`SAVEPOINT` SQL) can end the real transaction while both handles stay
active, and the next statement silently starts a new one without the locks or the snapshot.
No such code exists, so instead of comparing PostgreSQL's transaction id at every check,
this test keeps it that way.

Scope, found from the code: `door_execution.py` itself, the production modules that open a
protected block (they name `locked_execution`, `locked_read`, `locked_personal_read` or
`run_proof_transaction`), and every first-party module either of those imports, which is
where each helper run under a block lives. Whole modules, so a new helper is covered
before anyone has to list it.
"""

from __future__ import annotations

import ast
import re
from pathlib import Path

_REPO = Path(__file__).resolve().parents[3]
_OWNER = _REPO / "packages/core/daimon/core/door_execution.py"
_ENTRIES = re.compile(
    r"\b(locked_execution|locked_read|locked_personal_read|run_proof_transaction)\b"
)

#: Attribute or name -> rule. Each reaches below SQLAlchemy's transaction bookkeeping.
_RAW = {
    "get_raw_connection": "raw driver connection",
    "driver_connection": "raw driver connection",
    "dbapi_connection": "raw driver connection",
    "run_sync": "run_sync",
    "greenlet_spawn": "run_sync",
}
_CONNECTIONS = {"connection", "driver_connection", "dbapi_connection"}
_ENDS = {"rollback", "commit"}
#: A transaction-control statement, at the start of a string or after `;`.
_CONTROL = (
    r"(?:^|;)\s*(BEGIN|START\s+TRANSACTION|COMMIT|END|ROLLBACK|ABORT|SAVEPOINT|RELEASE"
    r"|PREPARE\s+TRANSACTION|SET\s+TRANSACTION|SET\s+SESSION\s+CHARACTERISTICS)\b"
)
_SQL_UPPER = re.compile(_CONTROL)
_SQL_ANY = re.compile(_CONTROL, re.IGNORECASE)
_SQL_CALLS = {"text", "exec_driver_sql"}

_LOCKING = "SET TRANSACTION ISOLATION LEVEL READ COMMITTED, READ WRITE"
_SNAPSHOT = "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY"
_BEFORE_BEGIN = "before `_begin`, so no protected transaction exists yet"

#: (file name, function, name or SQL) -> why that use cannot replace a protected transaction.
_EXEMPT = {
    ("door_execution.py", "_Attempt.checkout", "greenlet_spawn"): _BEFORE_BEGIN,
    ("door_execution.py", "_Attempt.checkout", "dbapi_connection"): _BEFORE_BEGIN,
    ("door_execution.py", "_reserved_body.reserve", "dbapi_connection"): _BEFORE_BEGIN,
    # Reads idle state at checkout, and after the side's own session has ended.
    ("door_execution.py", "_Side.clean", "driver_connection"): "reads, outside a transaction",
    ("door_execution.py", "_Side.clean", "dbapi_connection"): "reads, outside a transaction",
    ("door_execution.py", "_Side.discard", "driver_connection"): "kills a discarded connection",
    # Each transaction's own first statement, which `_begin` runs.
    ("door_execution.py", "_reserved_body.reserve", _LOCKING): "starts the locking transaction",
    ("door_execution.py", "_ProtectedTransaction._snapshot_body", _SNAPSHOT): "starts the snapshot",
    ("door_execution.py", "_execution_body", "SET TRANSACTION ISOLATION LEVEL READ COMMITTED"): (
        "the release phase's cancellation read, on a new transaction after the commit"
    ),
    ("db.py", "read_only_snapshot", _SNAPSHOT): "starts its own fresh session, not a protected one",
}


def _module_file(name: str) -> Path | None:
    parts = name.split(".")
    if parts[0] == "mux":
        base = _REPO / "packages/mux"
    elif parts[:2] == ["daimon", "adapters"] and len(parts) > 2:
        base = _REPO / "packages/adapters" / parts[2]
    elif parts[0] == "daimon" and len(parts) > 1:
        base = _REPO / "packages" / parts[1]
    else:
        return None
    path = base.joinpath(*parts)
    for candidate in (path.with_suffix(".py"), path / "__init__.py"):
        if candidate.is_file():
            return candidate
    return None


def _first_party(name: str) -> bool:
    return name == "mux" or name.startswith(("mux.", "daimon."))


def _imports(tree: ast.AST) -> set[Path]:
    """Every first-party module a file imports, at any depth, lazily or for typing."""
    found: set[Path] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.ImportFrom) and node.module and node.level == 0:
            names = [node.module]
            subs = [f"{node.module}.{alias.name}" for alias in node.names]
        elif isinstance(node, ast.Import):
            names, subs = [alias.name for alias in node.names], []
        else:
            continue
        for name in names:
            path = _module_file(name)
            assert path is not None or not _first_party(name), f"cannot find module {name}"
            if path is not None:
                found.add(path)
        found.update(path for sub in subs if (path := _module_file(sub)) is not None)
    return found


def _scope() -> dict[Path, ast.Module]:
    openers = [
        path
        for path in sorted((_REPO / "packages").glob("**/daimon/**/*.py"))
        if path != _OWNER and "/tests/" not in str(path) and _ENTRIES.search(path.read_text())
    ]
    trees = {path: ast.parse(path.read_text()) for path in (_OWNER, *openers)}
    for path in [*trees]:
        for module in _imports(trees[path]):
            if module not in trees:
                trees[module] = ast.parse(module.read_text())
    return trees


def _name(node: ast.AST) -> str | None:
    if isinstance(node, ast.Attribute):
        return node.attr
    return node.id if isinstance(node, ast.Name) else None


def _findings(tree: ast.Module) -> list[tuple[str, str, int, str]]:
    """(function, rule, line, name or SQL) for each banned use in one module."""
    found: list[tuple[str, str, int, str]] = []

    def visit(node: ast.AST, func: str, in_sql: bool) -> None:
        for child in ast.iter_child_nodes(node):
            name, sql = func, in_sql
            if isinstance(child, ast.FunctionDef | ast.AsyncFunctionDef | ast.ClassDef):
                name = child.name if func == "<module>" else f"{func}.{child.name}"
            elif isinstance(child, ast.Expr) and isinstance(child.value, ast.Constant):
                continue  # a docstring
            elif isinstance(child, ast.Call):
                sql = sql or _name(child.func) in _SQL_CALLS
            elif isinstance(child, ast.Attribute | ast.Name) and (ident := _name(child)) in _RAW:
                found.append((name, _RAW[ident], child.lineno, ident))
            if (
                isinstance(child, ast.Attribute)
                and child.attr in _ENDS
                and _name(child.value) in _CONNECTIONS
            ):
                found.append((name, "driver commit/rollback", child.lineno, ast.unparse(child)))
            elif (
                isinstance(child, ast.Constant)
                and isinstance(child.value, str)
                and (_SQL_ANY if sql else _SQL_UPPER).search(child.value)
            ):
                found.append((name, "transaction-control SQL", child.lineno, child.value))
            visit(child, name, sql)

    visit(tree, "<module>", in_sql=False)
    return found


def test_nothing_under_a_protected_transaction_can_replace_it() -> None:
    trees = _scope()
    # Catch a scope that silently shrank (a moved module or a renamed entry point).
    assert {
        "door_decision.py",
        "personal_decision.py",
        "mux_erasure.py",
        "access_policy.py",
        "session_fence_retry.py",
        "thread_sessions.py",
        "identity.py",
        "turn_origins.py",
        "mux_state.py",
        "write_proofs.py",
        "personal_access.py",
    } <= {path.name for path in trees}

    used: set[tuple[str, str, str]] = set()
    banned: list[str] = []
    for path, tree in trees.items():
        for func, rule, line, what in _findings(tree):
            key = (path.name, func, what)
            if key in _EXEMPT:
                used.add(key)
            else:
                banned.append(f"{path.relative_to(_REPO)}:{line} in {func}: {rule} ({what[:60]!r})")
    assert not banned, (
        "code that runs inside a protected transaction must not reach below SQLAlchemy;"
        " use the session, or exempt with a reason why it cannot replace the transaction:\n"
        + "\n".join(banned)
    )
    assert set(_EXEMPT) <= used, f"a stale exemption: {set(_EXEMPT) - used}"
