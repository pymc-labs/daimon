"""What the ratchet measures in one Python module, read from its text alone.

`definitions` gives each function and method by qualified name (`f`, `Class.m`,
`f.<locals>.g`) with its length, complexity, parameters and its counts of `Any` in
annotations, `cast(` and suppressions. A name defined more than once is one definition per
variant: `C.x (setter)`, `f (overload 2)`, `f (2)` for a second alternative; each carries
its bare name, its kind and a fingerprint of its code, so the matching can pair variants by
content before order. A nested
function's size and counts are its outer function's, as ruff's C901 counts it; its signature
is its own. `file_counts` gives what is counted per file: loose dicts, `anthropic` imports,
string patches of `daimon.*`, and the `Any`, `cast(` and suppressions in code outside any
function. Complexity is ruff's C901 and nothing else: `complexities` reads it from one
ruff run. `scripts/ratchet.py` compares these between two commits.
"""

from __future__ import annotations

import ast
import contextlib
import hashlib
import io
import json
import re
import shutil
import subprocess
import sys
import tempfile
import tokenize
from collections import Counter
from collections.abc import Iterator, Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Literal, TypeGuard

FuncNode = ast.FunctionDef | ast.AsyncFunctionDef
ParamKind = Literal["posonly", "arg", "vararg", "kwonly", "kwarg"]
#: The two suppression forms; ruff's own comment is policed by RUF100, not counted.
SUPPRESSION = re.compile(r"#\s*(?:type:\s*ignore|pyright:\s*ignore)\b")
#: The SDKs whose types stop at the edge.
SDK_MODULES = frozenset(
    {"anthropic", "openai", "google", "discord", "slack_sdk", "microsoft_teams"}
)
#: What ruff uses for `lint.mccabe.max-complexity` when a repo sets none.
RUFF_DEFAULT_COMPLEXITY = 10
_C901 = re.compile(r"^`(?P<name>.+)` is too complex \((?P<n>\d+) > 0\)$")


@dataclass(frozen=True, slots=True)
class Param:
    kind: ParamKind
    name: str
    annotation: str
    default: bool


@dataclass(frozen=True, slots=True)
class SdkType:
    """A parameter (or the return) whose annotation names an SDK type, and those SDKs."""

    name: str
    annotation: str
    sdks: frozenset[str]

    def __str__(self) -> str:
        return f"{self.name}: {self.annotation}"


@dataclass(frozen=True, slots=True)
class Site:
    """Where a function sits: its qualified-name prefix, the outermost class, whether it is
    a method (in a class body) and whether it is nested in another function."""

    prefix: str
    cls: str
    method: bool
    nested: bool


_TOP = Site("", "", method=False, nested=False)


@dataclass(frozen=True, slots=True)
class Defn:
    """A function or method: where it is, its measures, and its signature."""

    path: str
    qualname: str  # the name and, for a second variant, its label: `f (overload 2)`
    name: str  # the qualified name without the label
    tag: str  # the variant's kind: "", "setter", "getter", "deleter" or "overload"
    shape: str  # a fingerprint of its code (its AST, positions left out)
    line: int
    span: tuple[int, int]  # its first line (a decorator's) and its last
    metrics: Mapping[str, int]
    cls: str  # the outermost class it sits in, or ""
    nested: bool  # inside another function, whose size and counts hold its own
    params: tuple[Param, ...]
    returns: str
    is_async: bool
    sdk: tuple[SdkType, ...]

    def signature(self) -> tuple[tuple[Param, ...], str, bool]:
        return self.params, self.returns, self.is_async


@dataclass(frozen=True, slots=True)
class Hit:
    """One counted thing in a file: its line, and that line's text to tell a new one."""

    line: int
    text: str


@dataclass(frozen=True, slots=True)
class FileCounts:
    loose_dicts: tuple[Hit, ...]
    anthropic: tuple[Hit, ...]
    patches: tuple[Hit, ...]
    module_any: tuple[Hit, ...]
    module_cast: tuple[Hit, ...]
    module_suppressions: tuple[Hit, ...]


# --- complexity -----------------------------------------------------------------------


def is_table(x: object) -> TypeGuard[Mapping[str, object]]:
    return isinstance(x, dict)


def is_rows(x: object) -> TypeGuard[list[object]]:
    return isinstance(x, list)


def dig(data: object, *keys: str) -> object:
    for k in keys:
        data = data.get(k) if is_table(data) else None
    return data


def ruff() -> str:
    beside = Path(sys.executable).parent / "ruff"
    return str(beside) if beside.exists() else shutil.which("ruff") or "ruff"


def complexities(sources: Mapping[str, str], target: str) -> dict[tuple[str, int, str], int]:
    """C901 of every function in `sources` ({key: text}), by (key, `def` line, name)."""
    if not sources:
        return {}
    with tempfile.TemporaryDirectory() as tmp:
        names: dict[str, str] = {}
        for i, (key, src) in enumerate(sources.items()):
            f = Path(tmp, f"m{i}.py")
            f.write_text(src)
            names[str(f)] = key
        cmd = [ruff(), "check", "--isolated", "--select", "C901"]
        cmd += ["--config", "lint.mccabe.max-complexity = 0", "--target-version", target]
        cmd += ["--ignore-noqa", "--no-cache", "--exit-zero", "--output-format", "json", *names]
        run = subprocess.run(cmd, check=True, capture_output=True, text=True)
        out: object = json.loads(run.stdout)
    got: dict[tuple[str, int, str], int] = {}
    for d in out if is_rows(out) else []:
        msg, fname, row = dig(d, "message"), dig(d, "filename"), dig(d, "location", "row")
        m = _C901.match(msg) if isinstance(msg, str) else None
        if m and isinstance(fname, str) and isinstance(row, int):
            got[(names[fname], row, m["name"])] = int(m["n"])
    return got


# --- types inside annotations ---------------------------------------------------------


def _is_any(node: ast.AST) -> bool:
    return (isinstance(node, ast.Name) and node.id == "Any") or (
        isinstance(node, ast.Attribute) and node.attr == "Any"
    )


def _named(node: ast.AST, *names: str) -> bool:
    return (isinstance(node, ast.Name) and node.id in names) or (
        isinstance(node, ast.Attribute) and node.attr in names
    )


def is_loose_dict(node: ast.AST) -> TypeGuard[ast.Subscript]:
    """`dict[str, Any]` or `dict[str, object]` (`typing.Dict` too)."""
    if not (isinstance(node, ast.Subscript) and _named(node.value, "dict", "Dict")):
        return False
    s = node.slice
    if not (isinstance(s, ast.Tuple) and len(s.elts) == 2 and _named(s.elts[0], "str")):
        return False
    return _is_any(s.elts[1]) or _named(s.elts[1], "object")


def _is_literal(node: ast.AST) -> bool:
    return isinstance(node, ast.Subscript) and _named(node.value, "Literal")


def _parse_type(text: str) -> ast.expr | None:
    with contextlib.suppress(SyntaxError):
        return ast.parse(text, mode="eval").body
    return None


def _as_type(parent: ast.AST, child: ast.AST) -> bool:
    """Is `child` the annotation (or alias value) of `parent`, read as a type?"""
    if isinstance(parent, ast.AnnAssign | ast.arg):
        return child is parent.annotation
    if isinstance(parent, FuncNode):
        return child is parent.returns
    return isinstance(parent, ast.TypeAlias) and child is parent.value


def _string_type(node: ast.AST, strings: bool) -> tuple[int, ast.expr] | None:
    """A string constant read as a type, with the string's own line."""
    if strings and isinstance(node, ast.Constant) and isinstance(node.value, str):
        parsed = _parse_type(node.value)
        return None if parsed is None else (node.lineno, parsed)
    return None


def any_lines(node: ast.AST, *, strings: bool, functions: bool) -> Iterator[int]:
    """The line of each `Any` under `node`, outside loose dicts and `Literal[...]`.

    With `strings`, a string constant is read as a type; without `functions`, a function
    is skipped whole (it is measured as a definition)."""
    if (isinstance(node, FuncNode) and not functions) or is_loose_dict(node) or _is_literal(node):
        return
    if (typed := _string_type(node, strings)) is not None:
        line, parsed = typed
        yield from (line for _ in any_lines(parsed, strings=True, functions=False))
        return
    if isinstance(node, ast.Name | ast.Attribute) and _is_any(node):
        yield node.lineno
    for child in ast.iter_child_nodes(node):
        yield from any_lines(child, strings=strings or _as_type(node, child), functions=functions)


def _loose_lines(node: ast.AST, *, strings: bool) -> Iterator[int]:
    if is_loose_dict(node):
        yield node.lineno
        return
    if (typed := _string_type(node, strings)) is not None:
        line, parsed = typed
        yield from (line for _ in _loose_lines(parsed, strings=True))
        return
    for child in ast.iter_child_nodes(node):
        yield from _loose_lines(child, strings=strings or _as_type(node, child))


def annotation_exprs(node: FuncNode) -> Iterator[ast.expr]:
    """Every annotation in a function, its nested functions' included."""
    for x in ast.walk(node):
        if isinstance(x, ast.arg | ast.AnnAssign) and x.annotation is not None:
            yield x.annotation
        elif isinstance(x, FuncNode) and x.returns is not None:
            yield x.returns


def _is_cast(node: ast.AST) -> TypeGuard[ast.Call]:
    return isinstance(node, ast.Call) and _named(node.func, "cast")


def outside_functions(node: ast.AST) -> Iterator[ast.AST]:
    for child in ast.iter_child_nodes(node):
        if not isinstance(child, FuncNode):
            yield child
            yield from outside_functions(child)


def _names(ann: ast.expr) -> set[str]:
    """Every name an annotation mentions (`a.b.C` gives `a` and `C`; strings are parsed)."""
    out: set[str] = set()
    for x in ast.walk(ann):
        if isinstance(x, ast.Name):
            out.add(x.id)
        elif isinstance(x, ast.Attribute):
            out.add(x.attr)
        elif (typed := _string_type(x, True)) is not None:
            out |= _names(typed[1])
    return out


def annotation_names(annotation: str) -> set[str]:
    parsed = _parse_type(annotation or "None")
    return _names(parsed) if parsed is not None else set()


# --- definitions ----------------------------------------------------------------------


def parsed(source: str) -> ast.Module | SyntaxError:
    """A module's tree, or the error that stops it parsing (a null byte's too)."""
    try:
        return ast.parse(source)
    except SyntaxError as e:
        return e
    except ValueError as e:
        return SyntaxError(str(e))


def decode(blob: bytes) -> str:
    """A module's text as Python reads it (PEP 263): in the encoding its coding line names,
    else UTF-8, a BOM dropped. Bytes that do not decode raise SyntaxError, as in Python."""
    try:
        encoding, _ = tokenize.detect_encoding(io.BytesIO(blob).readline)
        return blob.decode(encoding)
    except (LookupError, UnicodeDecodeError) as e:
        raise SyntaxError(f"it does not decode: {e}") from e


def suppressions(source: str) -> list[Hit]:
    """Each `# type: ignore` or `# pyright: ignore` comment (comments only, not strings)."""
    hits: list[Hit] = []
    with contextlib.suppress(tokenize.TokenError, SyntaxError):
        for tok in tokenize.generate_tokens(io.StringIO(source).readline):
            if tok.type == tokenize.COMMENT and SUPPRESSION.search(tok.string):
                hits.append(Hit(tok.start[0], tok.line.strip()))
    return hits


def _ann(node: ast.arg) -> str:
    return ast.unparse(node.annotation) if node.annotation else ""


def _params(node: FuncNode, method: bool) -> tuple[Param, ...]:
    a = node.args
    pos = [*a.posonlyargs, *a.args]
    static = any(_named(d, "staticmethod") for d in node.decorator_list)
    first_default = len(pos) - len(a.defaults)
    out: list[Param] = []
    for i, arg in enumerate(pos):
        kind: ParamKind = "posonly" if i < len(a.posonlyargs) else "arg"
        out.append(Param(kind, arg.arg, _ann(arg), i >= first_default))
    if a.vararg:
        out.append(Param("vararg", a.vararg.arg, _ann(a.vararg), False))
    for arg, d in zip(a.kwonlyargs, a.kw_defaults, strict=True):
        out.append(Param("kwonly", arg.arg, _ann(arg), d is not None))
    if a.kwarg:
        out.append(Param("kwarg", a.kwarg.arg, _ann(a.kwarg), False))
    return tuple(out[1:] if method and not static and pos else out)


def sdk_names(tree: ast.Module) -> dict[str, str]:
    """The names a module binds to an SDK module or a name imported from one, each with its
    SDK, wherever the import sits (a `TYPE_CHECKING` block counts)."""
    out: dict[str, str] = {}
    for x in ast.walk(tree):
        if isinstance(x, ast.Import):
            for a in x.names:
                if _sdk(a.name):
                    out[(a.asname or a.name).split(".")[0]] = a.name.split(".")[0]
        elif isinstance(x, ast.ImportFrom) and x.level == 0 and _sdk(x.module or ""):
            sdk = (x.module or "").split(".")[0]
            out.update({a.asname or a.name: sdk for a in x.names})
    return out


def _sdk(module: str) -> bool:
    return module.split(".")[0] in SDK_MODULES


def _sdk_in(node: FuncNode, sdk: Mapping[str, str]) -> tuple[SdkType, ...]:
    a = node.args
    args = (*a.posonlyargs, *a.args, *a.kwonlyargs, a.vararg, a.kwarg)
    typed = [(x.arg, x.annotation) for x in args if x is not None and x.annotation is not None]
    if node.returns is not None:
        typed.append(("return", node.returns))
    out: list[SdkType] = []
    for name, ann in typed:
        sdks = frozenset(sdk[n] for n in _names(ann) if n in sdk)
        if sdks:
            out.append(SdkType(name, ast.unparse(ann), sdks))
    return tuple(out)


def _held(st: ast.stmt) -> list[ast.stmt]:
    """The statements a compound statement holds, its `except` handlers' and `case`s' too."""
    out: list[ast.stmt] = []
    for x in ast.iter_child_nodes(st):
        if isinstance(x, ast.stmt):
            out.append(x)
        elif isinstance(x, ast.ExceptHandler | ast.match_case):
            out += x.body
    return out


def functions(body: list[ast.stmt], site: Site = _TOP) -> Iterator[tuple[Site, FuncNode]]:
    """Each function and method with where it sits: also those in compound statements (`if`,
    `try` and its handlers, `with`, `match` cases) and those nested in a function."""
    for st in body:
        if isinstance(st, ast.ClassDef):
            inner = Site(f"{site.prefix}{st.name}.", site.cls or st.name, True, site.nested)
            yield from functions(st.body, inner)
        elif isinstance(st, FuncNode):
            yield site, st
            yield from functions(
                st.body, Site(f"{site.prefix}{st.name}.<locals>.", site.cls, False, True)
            )
        else:
            yield from functions(_held(st), site)


def span(node: FuncNode) -> tuple[int, int]:
    first = min([node.lineno, *(d.lineno for d in node.decorator_list)])
    return first, node.end_lineno or node.lineno


def _variant(node: FuncNode) -> str:
    """What sets a definition apart from others of its name: a property's `setter`,
    `getter` or `deleter`, or `overload`; else nothing."""
    for d in node.decorator_list:
        if isinstance(d, ast.Attribute) and d.attr in ("setter", "getter", "deleter"):
            return d.attr
        if _named(d, "overload"):
            return "overload"
    return ""


def _metrics(
    st: FuncNode, params: int, cc: Mapping[tuple[int, str], int], comments: list[int]
) -> dict[str, int]:
    first, last = span(st)
    return {
        "length": last - first + 1,
        "complexity": cc.get((st.lineno, st.name), 1),
        "parameters": params,
        "any": sum(
            len(list(any_lines(a, strings=True, functions=False))) for a in annotation_exprs(st)
        ),
        "cast": sum(1 for x in ast.walk(st) if _is_cast(x)),
        "suppressions": sum(1 for line in comments if first <= line <= last),
    }


def definitions(
    path: str, source: str, cc: Mapping[tuple[int, str], int] | None = None
) -> dict[str, Defn]:
    """Every function and method of a module by qualified name, one per variant (in the
    order they appear, so the same between commits); `cc` gives C901 by (`def` line, name),
    and without it ruff is run on this one module."""
    if cc is None:
        cc = {
            (line, name): n for (_, line, name), n in complexities({path: source}, "py312").items()
        }
    tree = ast.parse(source)
    sdk = sdk_names(tree)
    comments = [h.line for h in suppressions(source)]
    seen: Counter[tuple[str, str]] = Counter()
    out: dict[str, Defn] = {}
    for site, st in functions(tree.body):
        name, tag = site.prefix + st.name, _variant(st)
        seen[(name, tag)] += 1
        n = seen[(name, tag)]
        label = " ".join(x for x in (tag, str(n) if n > 1 else "") if x)
        qualname = f"{name} ({label})" if label else name
        params = _params(st, site.method)
        metrics = _metrics(st, len(params), cc, comments)
        returns = ast.unparse(st.returns) if st.returns else ""
        is_async = isinstance(st, ast.AsyncFunctionDef)
        out[qualname] = Defn(
            path,
            qualname,
            name,
            tag,
            hashlib.blake2b(ast.dump(st).encode(), digest_size=16).hexdigest(),
            st.lineno,
            span(st),
            metrics,
            site.cls,
            site.nested,
            params,
            returns,
            is_async,
            _sdk_in(st, sdk),
        )
    return out


# --- per-file counts ------------------------------------------------------------------


def _patch_target(call: ast.Call) -> ast.expr | None:
    """The target of `patch(...)`, `@patch(...)` or `<fixture>.setattr(...)`, if any."""
    func = call.func
    if _named(func, "patch"):
        keyword = next((k.value for k in call.keywords if k.arg == "target"), None)
        return call.args[0] if call.args else keyword
    if isinstance(func, ast.Attribute) and func.attr == "setattr" and call.args:
        return call.args[0]
    return None


def _is_string_patch(node: ast.AST) -> TypeGuard[ast.Call]:
    if not isinstance(node, ast.Call):
        return False
    target = _patch_target(node)
    return isinstance(target, ast.Constant) and str(target.value).startswith("daimon.")


def _is_anthropic_import(node: ast.AST) -> TypeGuard[ast.Import | ast.ImportFrom]:
    if isinstance(node, ast.Import):
        return any(a.name.split(".")[0] == "anthropic" for a in node.names)
    if isinstance(node, ast.ImportFrom):
        return node.level == 0 and (node.module or "").split(".")[0] == "anthropic"
    return False


def provider_imports(source: str) -> dict[int, frozenset[str]]:
    """Each `anthropic` import outside any function, by line, with what it imports
    (`anthropic`, `anthropic as a`, `anthropic.types:Message`)."""
    out: dict[int, frozenset[str]] = {}
    for x in outside_functions(ast.parse(source)):
        if not _is_anthropic_import(x):
            continue
        if isinstance(x, ast.ImportFrom):
            names = {
                f"{x.module}:{a.name}" + (f" as {a.asname}" if a.asname else "") for a in x.names
            }
        else:
            names = {f"{a.name} as {a.asname}" if a.asname else a.name for a in x.names}
        out[x.lineno] = out.get(x.lineno, frozenset()) | names
    return out


def _hits(lines: list[str], numbers: list[int]) -> tuple[Hit, ...]:
    return tuple(Hit(n, lines[n - 1].strip() if 0 < n <= len(lines) else "") for n in numbers)


def file_counts(source: str) -> FileCounts:
    """What the ratchet counts per file (each a head-against-base count)."""
    tree = ast.parse(source)
    lines = source.splitlines()
    nodes = list(ast.walk(tree))
    spans = [span(st) for _, st in functions(tree.body)]
    outside = list(outside_functions(tree))
    return FileCounts(
        loose_dicts=_hits(lines, list(_loose_lines(tree, strings=False))),
        anthropic=_hits(lines, [x.lineno for x in nodes if _is_anthropic_import(x)]),
        patches=_hits(lines, [x.lineno for x in nodes if _is_string_patch(x)]),
        module_any=_hits(lines, list(any_lines(tree, strings=False, functions=False))),
        module_cast=_hits(lines, [x.lineno for x in outside if _is_cast(x)]),
        module_suppressions=tuple(
            h for h in suppressions(source) if not any(a <= h.line <= b for a, b in spans)
        ),
    )


def patch_counts(source: str) -> FileCounts:
    """A test file's counts: only its string patches are measured."""
    tree = ast.parse(source)
    lines = source.splitlines()
    patches = _hits(lines, [x.lineno for x in ast.walk(tree) if _is_string_patch(x)])
    return FileCounts((), (), patches, (), (), ())
