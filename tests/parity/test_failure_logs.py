"""Code that handles copied content logs a failure by its type alone, through one helper.

An exception's message, its cause, its arguments and a failed statement's text can quote
copied words, and production's redaction catches credentials, not prose. So no module of
the data package, of the data store's low-level pieces, or of an adapter module that reads
or writes copied content passes a log call `exc_info`, calls `.exception()`, or hands it an
exception or anything worked out from one; nor does it print one, warn with one, or bind one
to a logger's context. A failure's own line is `daimon.core.data_store.failures.log_failure`:
a fixed event name, the error's type and ids, none of them worked out from the error. The
scan reads the code (the AST), so a new module in these places is checked as it lands.

A log call is a call of a logging method on a logger: a name with "log" in it, or a name or
attribute assigned a logger (`get_logger()`, `getLogger()`, another logger, or its `bind()`).
What the scan sees as an exception: an `except ... as name`, `sys.exception()` and
`sys.exc_info()`, a parameter annotated as an exception, and any name assigned from one of
those. A name that holds only the type (`type(err).__name__`) is not one: a summary line may
carry the class name it worked out.

The rule's known limit, which this scan does not follow and review must: an exception's text
kept on an attribute (`self.why = str(err)`) or in a container, or passed through another
function before it is logged; an id given to `log_failure` that holds copied words without
coming from an exception; and a library that logs an exception it is handed (FastMCP does:
`daimon.adapters.mcp.tools._copied_content` keeps server history tools' errors from it).
"""

from __future__ import annotations

import ast
from collections.abc import Iterator
from dataclasses import dataclass
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]

#: The packages scanned whole: the data package and the data store's low-level pieces.
PACKAGES = ("packages/data/daimon/data", "packages/core/daimon/core/data_store")
#: The adapter modules that read or write copied content.
ADAPTER_MODULES = (
    # Server history's read, rename and undo, their boundary, and the ports they call.
    "packages/adapters/mcp/daimon/adapters/mcp/tools/demo_workspace.py",
    "packages/adapters/mcp/daimon/adapters/mcp/tools/_copied_content.py",
    "packages/adapters/mcp/daimon/adapters/mcp/demo_ports.py",
    # The MCP server's store: its engine and the check before the first read.
    "packages/adapters/mcp/daimon/adapters/mcp/data_store.py",
    # Chat's directory writer and its mark writer.
    "packages/adapters/discord/daimon/adapters/discord/directory_store.py",
    "packages/adapters/discord/daimon/adapters/discord/data_changes.py",
    # The operator's source commands: status, retire, purge, word handling's rewrite.
    "packages/adapters/cli/daimon/adapters/cli/commands/sources.py",
)
HELPER = "log_failure"
#: A function allowed to log an exception it was given, and why.
ALLOWED: dict[tuple[str, str], str] = {
    ("packages/core/daimon/core/data_store/failures.py", HELPER): (
        "the helper itself: it logs the error's type and its SQLSTATE code, never its text"
    ),
}

_LOG_METHODS = frozenset(
    {"debug", "info", "warning", "warn", "error", "exception", "critical", "fatal", "msg"}
    | {"adebug", "ainfo", "awarning", "aerror", "aexception", "acritical"}
)
_EXCEPTION_ANNOTATIONS = ("BaseException", "Exception", "Error", "ExceptionGroup")
#: Calls that make a logger from nothing, or from another logger.
_MAKES_A_LOGGER = ("get_logger", "getLogger", ".bind", ".new", ".opt")
#: Calls that print or warn.
_PRINTS = frozenset({"print", "warnings.warn", "warn"})
#: Calls that bind a value to a logger's context for every later line.
_BINDS = frozenset({"bind", "new", "bind_contextvars"})


@dataclass(frozen=True)
class Site:
    path: str
    line: int
    function: str
    why: str

    def __str__(self) -> str:
        return f"{self.path}:{self.line} ({self.function}): {self.why}"


def _files() -> Iterator[Path]:
    for package in PACKAGES:
        yield from sorted((ROOT / package).rglob("*.py"))
    for module in ADAPTER_MODULES:
        yield ROOT / module


def _is_type_only(node: ast.AST) -> bool:
    """`type(x)` (so `type(x).__name__` too) or `x.__class__`."""
    if isinstance(node, ast.Call) and isinstance(node.func, ast.Name) and node.func.id == "type":
        return True
    return isinstance(node, ast.Attribute) and node.attr == "__class__"


def _names(node: ast.AST, *, type_only_counts: bool) -> set[str]:
    """The names `node` reads; below a type-only form only when `type_only_counts`."""
    if not type_only_counts and _is_type_only(node):
        return set()
    if isinstance(node, ast.Name):
        return {node.id}
    found: set[str] = set()
    for child in ast.iter_child_nodes(node):
        found |= _names(child, type_only_counts=type_only_counts)
    return found


def _annotated_as_exception(annotation: ast.expr | None) -> bool:
    if annotation is None:
        return False
    text = ast.unparse(annotation)
    return any(part.strip().endswith(_EXCEPTION_ANNOTATIONS) for part in text.split("|"))


def _is_exc_source(value: ast.expr) -> bool:
    """`sys.exception()` or `sys.exc_info()`, anywhere in `value`."""
    return any(
        isinstance(n, ast.Call) and ast.unparse(n.func) in {"sys.exception", "sys.exc_info"}
        for n in ast.walk(value)
    )


def _own_nodes(fn: ast.AST) -> Iterator[ast.AST]:
    """The nodes of `fn`'s body, not those of a function defined inside it."""
    stack = list(ast.iter_child_nodes(fn))
    while stack:
        node = stack.pop()
        yield node
        if not isinstance(node, ast.FunctionDef | ast.AsyncFunctionDef | ast.Lambda):
            stack.extend(ast.iter_child_nodes(node))


def _exception_names(fn: ast.AST, outer: frozenset[str]) -> frozenset[str]:
    """The names in `fn` that hold an exception or what was worked out from one."""
    held = set(outer)
    if isinstance(fn, ast.FunctionDef | ast.AsyncFunctionDef):
        args = fn.args
        for arg in [*args.posonlyargs, *args.args, *args.kwonlyargs]:
            if _annotated_as_exception(arg.annotation):
                held.add(arg.arg)
    nodes = list(_own_nodes(fn))
    for node in nodes:
        if isinstance(node, ast.ExceptHandler) and node.name:
            held.add(node.name)
    while True:  # what is assigned from them, until nothing more is
        before = len(held)
        for node in nodes:
            targets: list[ast.expr] = []
            value: ast.expr | None = None
            if isinstance(node, ast.Assign):
                targets, value = node.targets, node.value
            elif isinstance(node, ast.AnnAssign | ast.AugAssign | ast.NamedExpr):
                targets, value = [node.target], node.value
            if value is None:
                continue
            if _is_exc_source(value) or _names(value, type_only_counts=False) & held:
                held |= {t.id for t in targets if isinstance(t, ast.Name)}
        if len(held) == before:
            return frozenset(held)


def _loggers(tree: ast.AST) -> frozenset[str]:
    """What holds a logger in `tree`, as written (`out`, `self._say`): assigned one made by
    `_MAKES_A_LOGGER`, or another of these, until nothing more is."""
    found: set[str] = set()
    assigns = [n for n in ast.walk(tree) if isinstance(n, ast.Assign | ast.AnnAssign)]
    while True:
        before = len(found)
        for node in assigns:
            targets = node.targets if isinstance(node, ast.Assign) else [node.target]
            if node.value is not None and _is_logger(node.value, frozenset(found)):
                found |= {ast.unparse(t) for t in targets}
        if len(found) == before:
            return frozenset(found)


def _is_logger(node: ast.expr, loggers: frozenset[str]) -> bool:
    text = ast.unparse(node)
    if text in loggers or "log" in text.lower():
        return True
    return isinstance(node, ast.Call) and ast.unparse(node.func).endswith(_MAKES_A_LOGGER)


def _is_log_call(call: ast.Call, loggers: frozenset[str]) -> bool:
    func = call.func
    if not isinstance(func, ast.Attribute) or func.attr not in _LOG_METHODS:
        return False
    return _is_logger(func.value, loggers)


def _given(call: ast.Call, held: frozenset[str]) -> set[str]:
    """What of `held` the call's arguments read, its type included."""
    args = [*call.args, *(kw.value for kw in call.keywords)]
    return set[str]().union(*(_names(a, type_only_counts=True) for a in args)) & held


def _other_problem(call: ast.Call, held: frozenset[str]) -> str | None:
    """A print, a warning or a bound context given an exception."""
    func = ast.unparse(call.func)
    method = call.func.attr if isinstance(call.func, ast.Attribute) else func
    args = [*call.args, *(kw.value for kw in call.keywords)]
    if func not in _PRINTS and method not in _BINDS:
        return None
    if any(_is_exc_source(a) for a in args) or _given(call, held):
        what = "prints or warns" if func in _PRINTS else "binds to a logger's context"
        return f"{what} an exception or what was worked out from one"
    return None


def _log_call_problem(call: ast.Call, held: frozenset[str]) -> str | None:
    assert isinstance(call.func, ast.Attribute)
    if call.func.attr in {"exception", "aexception"}:
        return f"calls .{call.func.attr}(), which logs the message, cause and traceback"
    for kw in call.keywords:
        if kw.arg in {"exc_info", "stack_info"}:
            return f"passes {kw.arg}"
    args = [*call.args, *(kw.value for kw in call.keywords)]
    if any(_is_exc_source(a) for a in args):
        return "logs the exception being handled"
    if read := _given(call, held):
        return f"logs {', '.join(sorted(read))}, an exception or worked out from one"
    return None


def _helper_problem(call: ast.Call, held: frozenset[str]) -> str | None:
    if len(call.args) != 3:
        return f"{HELPER} takes the logger, a fixed event name and the error"
    event = call.args[1]
    if not (isinstance(event, ast.Constant) and isinstance(event.value, str)):
        return f"{HELPER}'s event name is not a fixed string"
    for kw in call.keywords:
        if kw.arg is None or _names(kw.value, type_only_counts=True) & held:
            return f"{HELPER} is given {kw.arg or '**'} worked out from the error"
    return None


def _problem(node: ast.AST, held: frozenset[str], loggers: frozenset[str]) -> str | None:
    if not isinstance(node, ast.Call):
        return None
    if isinstance(node.func, ast.Name) and node.func.id == HELPER:
        return _helper_problem(node, held)
    if _is_log_call(node, loggers):
        return _log_call_problem(node, held)
    return _other_problem(node, held)


def _scan(path: Path) -> Iterator[Site]:
    rel = path.relative_to(ROOT).as_posix()
    tree = ast.parse(path.read_text(), filename=rel)
    loggers = _loggers(tree)

    def visit(fn: ast.AST, name: str, outer: frozenset[str]) -> Iterator[Site]:
        held = _exception_names(fn, outer)
        for node in _own_nodes(fn):
            if isinstance(node, ast.FunctionDef | ast.AsyncFunctionDef):
                yield from visit(node, node.name, held)
            elif (rel, name) not in ALLOWED and (why := _problem(node, held, loggers)):
                yield Site(rel, getattr(node, "lineno", 0), name, why)

    yield from visit(tree, "<module>", frozenset())


def sites() -> list[Site]:
    return sorted((s for path in _files() for s in _scan(path)), key=lambda s: (s.path, s.line))


def test_code_that_handles_copied_content_logs_a_failure_by_its_type_alone() -> None:
    found = sites()
    assert not found, "\n".join(map(str, found))


def test_the_scan_reads_each_place_and_each_allowance_is_used() -> None:
    for module in ADAPTER_MODULES:
        assert (ROOT / module).is_file(), module
    for path, function in ALLOWED:
        tree = ast.parse((ROOT / path).read_text())
        names = {n.name for n in ast.walk(tree) if isinstance(n, ast.FunctionDef)}
        assert function in names, f"{path}: no {function} for its allowance"


def test_the_scan_finds_each_way_a_message_reaches_a_log() -> None:
    planted = """
import sys
def f(log, store):
    try:
        store()
    except Exception as err:
        log.exception("a")
        log.warning("b", exc_info=True)
        log.warning("c", error=str(err))
        log.warning("d", error=f"{err}")
        text = repr(err)
        log.warning("e", error=text)
        log.warning("f", error=type(err).__name__)
        log_failure(log, "g", err, detail=err.args)
        kind = type(err).__name__
        log.warning("h", kind=kind)
        log_failure(log, "i", err, guild="1")
        out = structlog.get_logger()
        say = out
        say.error("l", why=err.args)
        print("m", err)
        warnings.warn("n" + str(err))
        log.bind(tag="o", error=err)
        bind_contextvars(tag="p", error=repr(err))
        detail = str(err)
        log_failure(log, "q", err, detail=detail)
        print("r", kind)
def g(log, failure: ValueError | None):
    log.info("j", why=failure)
    log.info("k", why=sys.exception())
"""
    tree = ast.parse(planted)
    lines, loggers = planted.splitlines(), _loggers(tree)
    events = [
        lines[node.lineno - 1].split('"')[1]
        for fn in tree.body
        for node in ast.walk(fn)
        if isinstance(node, ast.Call) and _problem(node, _exception_names(fn, frozenset()), loggers)
    ]
    assert sorted(events) == [*"abcdefgjklmnopq"]
