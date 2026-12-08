"""The ratchet's rules: which measured change breaks one (`scripts/ratchet.py`).

`_old` judges a head definition against its base one and `_new` one the base does not have
(`_ratchet_match.py` finds which); `file_findings` judges the per-file counts;
`ids_frozen` and `new_core_modules` the ids file and the modules directly in
`daimon/core/`. Each finding names its rule, its `file:line`, what was measured and the fix.
"""

from __future__ import annotations

import ast
import re
import sys
import tomllib
from collections import Counter
from collections.abc import Callable, Collection, Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import Literal

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(Path(__file__).resolve().parent))
from _ratchet_measure import (  # noqa: E402
    RUFF_DEFAULT_COMPLEXITY,
    Defn,
    FileCounts,
    Hit,
    Param,
    SdkType,
    annotation_names,
    definitions,
    dig,
    file_counts,
    parsed,
    patch_counts,
)
from daimon.testing.check import is_test_file  # noqa: E402

LENGTH_LIMIT = 80
PARAMETER_LIMIT = 6
FILE_LIMIT = 800
#: Lines an old function already over the length or complexity limit may grow by.
GROWTH_LINES = 5
#: Lines a carved part may add: its signature, its return and the call that replaces it.
CARVE_SLACK = 3
SIZE = ("length", "complexity")
ZERO = ("any", "cast", "suppressions")
#: The trees the ratchet reads; in `tests/` and `qa/` it counts only string patches.
SCOPE = ("packages", "apps", "tests", "qa")
PATCH_ONLY = ("tests/", "qa/")
MUX = "packages/mux/"
ADAPTERS = "packages/adapters/"
#: The SDK each adapter speaks for its platform; it names that SDK's types anywhere in it.
ADAPTER_SDKS: Mapping[str, frozenset[str]] = {
    "discord": frozenset({"discord"}),
    "slack": frozenset({"slack_sdk"}),
    "teams": frozenset({"microsoft_teams"}),
}
#: The two files whose SDK-client ports (and their fakes) may name SDK types until the
#: provider layer retypes them; the `anthropic` count and the parameter limit skip them.
SDK_PORTS_FILE = "packages/core/daimon/core/turn/sdk_ports.py"
SDK_FAKES_FILE = "packages/testing/daimon/testing/turn/sdk_fakes.py"
_RESOLVER = "packages/core/daimon/core/ma_resolver.py"
#: The ports that take an SDK client, by name, each method with the old function it
#: stands over. A class in the fakes file is a port's fake when its name holds the port's.
SDK_CLIENT_PORTS: Mapping[str, Mapping[str, str]] = {
    "AgentResolution": {
        "resolve_agent": f"{_RESOLVER}::resolve_agent",
        "resolve_environment": f"{_RESOLVER}::resolve_environment",
    },
    "SessionCreation": {"__call__": "packages/core/daimon/core/sessions.py::create_session"},
    "ModelCall": {"__call__": "packages/core/daimon/core/turn/driver.py::run_turn"},
}
#: Parameter names that take a closed set, never a bare `str`.
CLOSED_SETS = frozenset({"platform", "origin", "reason", "kind"})
_LOOSE_STR = frozenset({"str", "str | None", "None | str", "Optional[str]"})
CORE = "packages/core/daimon/core/"
IDS_FILE = CORE + "ids.py"
CORE_ALLOW = "scripts/core_module_allow.json"
MOVES_DIR = "scripts/codemods/moves/"

Rule = Literal[
    "length",
    "complexity",
    "parameters",
    "any",
    "cast",
    "suppressions",
    "file length",
    "loose dict",
    "anthropic import",
    "string patch",
    "module any",
    "module cast",
    "module suppressions",
    "typed id",
    "closed set",
    "sdk type",
    "carved length",
    "carved complexity",
    "ambiguous move",
    "move map",
    "ids frozen",
    "core module",
    "syntax",
]
FIXES: Mapping[Rule, str] = {
    "length": "split it into smaller functions (aim for 60 lines)",
    "complexity": "move branches into helpers or a lookup table (aim for 12)",
    "parameters": "pass a frozen request dataclass",
    "any": "name the real type: a Protocol, a model, or a TypedDict for a third party's payload",
    "cast": "narrow with isinstance, or parse with a model",
    "suppressions": "fix the type error, or add a stub in typings/ or a typed wrapper",
    "file length": "split it into modules, or make it a package",
    "loose dict": "parse it into a model or a frozen dataclass where it is read",
    "anthropic import": "reach the model through mux and take Daimon types",
    "string patch": "pass a fake through a port or a fixture instead of patching daimon.*",
    "module any": "name the real type",
    "module cast": "narrow with isinstance, or parse with a model",
    "module suppressions": "fix the type error, or add a stub in typings/",
    "typed id": "type it with the id from core/ids.py and wrap the raw value where it is parsed",
    "closed set": "use a Literal alias or a StrEnum defined in the package that owns it",
    "sdk type": "take and return Daimon types at this edge",
    "carved length": "keep the parts no larger than the function they came from",
    "carved complexity": "keep the parts no more complex than the function they came from",
    "ambiguous move": "name the base as path::name in the move map",
    "move map": "qualify the entry with its file, as path::name",
    "ids frozen": "add a new id; an existing id never changes",
    "core module": f"put it in its area's subpackage, or add its path to {CORE_ALLOW}",
    "syntax": "make the file parse",
}


@dataclass(frozen=True, slots=True)
class Finding:
    rule: Rule
    path: str
    line: int
    qualname: str
    detail: str

    def __str__(self) -> str:
        what = f"{self.qualname}: " if self.qualname else ""
        return f"{self.rule}, {self.path}:{self.line}, {what}{self.detail}. Fix: {FIXES[self.rule]}"


@dataclass(frozen=True, slots=True)
class Context:
    """What the judgment reads besides the two sets of files: the limits, the head's ids
    file, the named SDK-client ports, and the base and head sources of the old functions
    those ports stand over (`{"base": {path: text}, "head": {...}}`)."""

    limits: Mapping[str, int]
    ids: str | None = None
    ports: Mapping[str, Mapping[str, str]] = field(default_factory=lambda: SDK_CLIENT_PORTS)
    trees: Mapping[str, Mapping[str, str]] = field(default_factory=lambda: {})


# --- limits -----------------------------------------------------------------------------


def _ruff_setting(root: Path, *keys: str) -> object:
    path = root / "pyproject.toml"
    return dig(tomllib.loads(path.read_text()), "tool", "ruff", *keys) if path.exists() else None


def limits(root: Path = ROOT) -> dict[str, int]:
    """The function limits; the C901 one is the repo's ruff setting."""
    cc = _ruff_setting(root, "lint", "mccabe", "max-complexity")
    complexity = cc if isinstance(cc, int) else RUFF_DEFAULT_COMPLEXITY
    return {"length": LENGTH_LIMIT, "complexity": complexity, "parameters": PARAMETER_LIMIT}


def ruff_target(root: Path = ROOT) -> str:
    target = _ruff_setting(root, "target-version")
    return target if isinstance(target, str) else "py312"


def kind(path: str) -> Literal["source", "test"]:
    """A test file binds only the patch count; so does everything in `tests/` and `qa/`."""
    return "test" if is_test_file(path) or path.startswith(PATCH_ONLY) else "source"


# --- one definition ---------------------------------------------------------------------


def _over(v: int, limit: int, unit: str) -> str:
    return f"{v} {unit}, over the limit of {limit}"


_UNITS = {"length": "lines", "complexity": "complexity", "parameters": "parameters"}


def _old_size(d: Defn, bd: Defn, where: str, lim: Mapping[str, int]) -> list[Finding]:
    """Rule (b), crossing a limit, and rule (c), an over-limit function that grows."""
    out: list[Finding] = []
    over = any(bd.metrics[m] > lim[m] for m in SIZE)
    for m in SIZE:
        b, h, unit = bd.metrics[m], d.metrics[m], _UNITS[m]
        if b <= lim[m] < h:
            text = (
                f"{_over(h, lim[m], unit)} (it was {b} at its base, {where}): "
                "an old function may not cross a limit"
            )
            out.append(Finding(m, d.path, d.line, d.qualname, text))
        elif over and (h > b if m == "complexity" else h > b + GROWTH_LINES):
            how = (
                "in complexity"
                if m == "complexity"
                else f"by {h - b} lines, more than {GROWTH_LINES}"
            )
            text = (
                f"{h} {unit} against {b} at its base ({where}): "
                f"a function already over a limit grew {how}"
            )
            out.append(Finding(m, d.path, d.line, d.qualname, text))
    return out


def _signature_findings(
    d: Defn, params: Iterable[Param], ids: Mapping[str, str], why: str
) -> list[Finding]:
    out: list[Finding] = []
    for p in params:
        if p.name in ids and ids[p.name] not in annotation_names(p.annotation):
            text = f"`{p.name}: {p.annotation or '(none)'}`: {why} types its ids (`{ids[p.name]}`)"
            out.append(Finding("typed id", d.path, d.line, d.qualname, text))
        if p.name in CLOSED_SETS and p.annotation in _LOOSE_STR:
            text = f"`{p.name}: {p.annotation}`: {why} takes a closed set, not a bare `str`"
            out.append(Finding("closed set", d.path, d.line, d.qualname, text))
    return out


def _old_body(d: Defn, bd: Defn, where: str, lim: Mapping[str, int]) -> list[Finding]:
    """Rules (b) and (c) and the counts; a nested function's are its outer function's."""
    if d.nested:
        return []
    out = _old_size(d, bd, where, lim)
    for m in ZERO:
        if d.metrics[m] > bd.metrics[m]:
            text = f"{d.metrics[m]} against {bd.metrics[m]} at its base ({where})"
            out.append(Finding(m, d.path, d.line, d.qualname, text))
    return out


def old_findings(
    d: Defn, bd: Defn, where: str, ctx: Context, ids: Mapping[str, str]
) -> list[Finding]:
    """A definition the base has: its body against its base's, and what a change adds."""
    lim = ctx.limits
    out = _old_body(d, bd, where, lim)
    if d.signature() == bd.signature():
        return out
    b, h = bd.metrics["parameters"], d.metrics["parameters"]
    if b <= lim["parameters"] < h:
        text = (
            f"{_over(h, lim['parameters'], 'parameters')} (it was {b} at its base): "
            "a changed signature may not cross a limit"
        )
        out.append(Finding("parameters", d.path, d.line, d.qualname, text))
    known = {p.name for p in bd.params}
    added = [p for p in d.params if p.name not in known]
    why = "a parameter a change adds"
    names = {p.name for p in added}
    out += _sdk_findings(d, [u for u in d.sdk if u.name in names], ctx, why)
    return out + _signature_findings(d, added, ids, why)


def _port_of(d: Defn, ports: Mapping[str, Mapping[str, str]]) -> str | None:
    if d.path == SDK_PORTS_FILE:
        return d.cls if d.cls in ports else None
    if d.path == SDK_FAKES_FILE:
        return next((p for p in ports if p in d.cls), None)
    return None


def _sdk_allowed(d: Defn, use: SdkType, ports: Mapping[str, Mapping[str, str]]) -> bool:
    """mux is the provider layer, and an adapter names its own platform's SDK; elsewhere
    only the named SDK-client ports and their fakes name an SDK type."""
    if d.path.startswith(MUX) or _port_of(d, ports) is not None:
        return True
    adapter = d.path.removeprefix(ADAPTERS).split("/", 1)[0] if d.path.startswith(ADAPTERS) else ""
    return use.sdks <= ADAPTER_SDKS.get(adapter, frozenset())


def _sdk_findings(d: Defn, uses: Iterable[SdkType], ctx: Context, why: str) -> list[Finding]:
    bad = [str(u) for u in uses if not _sdk_allowed(d, u, ctx.ports)]
    if not bad:
        return []
    ports = ", ".join(sorted(ctx.ports))
    text = (
        f"{', '.join(bad)}: {why} names an SDK type, which only mux, an adapter for its own "
        f"platform and the named SDK-client ports ({ports}) do"
    )
    return [Finding("sdk type", d.path, d.line, d.qualname, text)]


def _stands_over(d: Defn, ctx: Context) -> tuple[str, str] | None:
    """For a named port's method: (the old function it stands over, "" if its signature
    repeats that function's unchanged, else the first difference). None for the rest."""
    port = _port_of(d, ctx.ports)
    method = d.qualname.rsplit(".", 1)[-1]
    if port is None or method not in ctx.ports[port]:
        return None
    ref = ctx.ports[port][method]
    path, _, name = ref.partition("::")
    old = {side: _old_function(ctx.trees.get(side, {}), path, name) for side in ("base", "head")}
    base, head = old["base"], old["head"]
    if head is None or base is None:
        return ref, "the old function is not in the base and the head"
    if base.signature() != head.signature():
        return ref, "the old function's own signature changed"
    if d.signature() == head.signature():
        return ref, ""
    diff = next(
        (f"`{a.name}`" for a, b in zip(d.params, head.params, strict=False) if a != b), None
    )
    if diff:
        return ref, f"parameter {diff}"
    if len(d.params) != len(head.params):
        return ref, f"{len(d.params)} parameters against {len(head.params)}"
    return ref, "the return or `async`"


def _old_function(tree: Mapping[str, str], path: str, name: str) -> Defn | None:
    return definitions(path, tree[path], {}).get(name) if path in tree else None


def _new_body(d: Defn, lim: Mapping[str, int]) -> list[Finding]:
    """Rule (a) and the counts; a nested function's are its outer function's."""
    if d.nested:
        return []
    out = [
        Finding(
            m,
            d.path,
            d.line,
            d.qualname,
            f"{_over(d.metrics[m], lim[m], _UNITS[m])}: new code meets the limits",
        )
        for m in SIZE
        if d.metrics[m] > lim[m]
    ]
    return out + [
        Finding(m, d.path, d.line, d.qualname, f"new code: {d.metrics[m]} (limit 0)")
        for m in ZERO
        if d.metrics[m]
    ]


def new_findings(d: Defn, ctx: Context, ids: Mapping[str, str]) -> list[Finding]:
    """Rule (a) and the signature rules for a definition the base does not have."""
    lim = ctx.limits
    out = _new_body(d, lim)
    over = _stands_over(d, ctx)
    if over is not None and not over[1]:
        return out  # an unchanged signature waits for its retyping piece
    why = "a new signature" + (f" (it differs from {over[0]}: {over[1]})" if over else "")
    if d.metrics["parameters"] > lim["parameters"] and d.path != SDK_FAKES_FILE:
        count = _over(d.metrics["parameters"], lim["parameters"], "parameters")
        text = f"{count}: {why} passes a request dataclass"
        out.append(Finding("parameters", d.path, d.line, d.qualname, text))
    out += _sdk_findings(d, d.sdk, ctx, why)
    return out + _signature_findings(d, d.params, ids, why)


# --- one file ---------------------------------------------------------------------------

_EMPTY = FileCounts((), (), (), (), (), ())
COUNTS: tuple[tuple[Rule, Callable[[FileCounts], tuple[Hit, ...]]], ...] = (
    ("loose dict", lambda c: c.loose_dicts),
    ("anthropic import", lambda c: c.anthropic),
    ("string patch", lambda c: c.patches),
    ("module any", lambda c: c.module_any),
    ("module cast", lambda c: c.module_cast),
    ("module suppressions", lambda c: c.module_suppressions),
)


#: The counts a definition moved from another file brings with it, not counted again.
CARRIED: tuple[Rule, ...] = ("loose dict", "anthropic import")


def _without(hits: Sequence[Hit], moved: Sequence[Hit]) -> list[Hit]:
    left = Counter(moved)
    kept: list[Hit] = []
    for h in hits:
        if left[h]:
            left[h] -= 1
        else:
            kept.append(h)
    return kept


def _count(
    path: str,
    rule: Rule,
    base: tuple[Hit, ...] | None,
    head: tuple[Hit, ...],
    moved: Sequence[Hit] = (),
) -> list[Finding]:
    """A file fails when its head count, less what moved in with a definition, is above its
    base count (a new file's is 0); the line given is the first one the base lacks."""
    was = base or ()
    kept = _without(head, moved)
    if len(kept) <= len(was):
        return []
    left = Counter(h.text for h in was)
    fresh: list[Hit] = []
    for h in kept:
        if left[h.text]:
            left[h.text] -= 1
        else:
            fresh.append(h)
    at = (fresh or kept)[0]
    came = len(head) - len(kept)
    note = f" ({came} moved in with a definition)" if came else ""
    text = (
        f"{len(head)}{note} against {len(was)} at the base"
        if base is not None
        else f"a new file has {len(head)}{note}, and may have none"
    )
    return [Finding(rule, path, at.line, "", text)]


def file_findings(
    path: str, base: str | None, head: str, moved: Mapping[Rule, Sequence[Hit]] | None = None
) -> list[Finding]:
    """The per-file rules: a new file's length and the six counts (a test file: patches).
    `moved` gives, per count, the head hits that moved in with a definition."""
    if kind(path) == "test":
        was = patch_counts(base).patches if base is not None else None
        return _count(path, "string patch", was, patch_counts(head).patches)
    out: list[Finding] = []
    n = len(head.splitlines())
    if base is None and n > FILE_LIMIT:
        out.append(
            Finding("file length", path, 1, "", f"a new file of {_over(n, FILE_LIMIT, 'lines')}")
        )
    b = file_counts(base) if base is not None else _EMPTY
    h = file_counts(head)
    skip_sdk = path.startswith(MUX) or path in (SDK_PORTS_FILE, SDK_FAKES_FILE)
    for rule, get in COUNTS:
        if not (rule == "anthropic import" and skip_sdk):
            came = (moved or {}).get(rule, ())
            out += _count(path, rule, get(b) if base is not None else None, get(h), came)
    return out


def unparsed(path: str, error: SyntaxError | ValueError) -> Finding:
    """A head file that does not parse (or decode): one finding, the rest of it unread."""
    line = error.lineno if isinstance(error, SyntaxError) and error.lineno else 1
    why = error.msg if isinstance(error, SyntaxError) else str(error)
    return Finding("syntax", path, line, "", f"the file does not parse: {why}")


# --- ids and core modules ----------------------------------------------------------------


def ids_by_parameter(source: str | None) -> dict[str, str]:
    """The ids an ids file defines (`TenantId = NewType(...)`), by the parameter name they
    type (`tenant_id`); none when it does not parse (that is its own syntax finding)."""
    tree = parsed(source or "")
    out: dict[str, str] = {}
    for st in [] if isinstance(tree, SyntaxError) else tree.body:
        if isinstance(st, ast.Assign):
            target, value = st.targets[0], st.value
        elif isinstance(st, ast.AnnAssign):
            target, value = st.target, st.value
        else:
            continue
        func = value.func if isinstance(value, ast.Call) else None
        name = (
            func.id
            if isinstance(func, ast.Name)
            else func.attr
            if isinstance(func, ast.Attribute)
            else ""
        )
        if isinstance(target, ast.Name) and name == "NewType":
            out[re.sub(r"(?<!^)(?=[A-Z])", "_", target.id).lower()] = target.id
    return out


def top_bindings(tree: ast.Module) -> dict[str, tuple[int, str]]:
    """Each top-level name an assignment or a type alias binds: its line and its value."""
    out: dict[str, tuple[int, str]] = {}
    for st in tree.body:
        if isinstance(st, ast.Assign) and len(st.targets) == 1:
            target, value = st.targets[0], st.value
        elif isinstance(st, ast.AnnAssign) and st.value is not None:
            target, value = st.target, st.value
        elif isinstance(st, ast.TypeAlias):
            target, value = st.name, st.value
        else:
            continue
        if isinstance(target, ast.Name):
            out[target.id] = (st.lineno, ast.unparse(value))
    return out


def ids_frozen(base: str, head: str, path: str = IDS_FILE) -> list[Finding]:
    """The ids file is open to additions; an id (a top-level binding) the base has never
    changes and is never removed. A side that does not parse is not compared: a head's is
    its syntax finding, and a base's leaves nothing to compare with."""
    trees = parsed(base), parsed(head)
    if isinstance(trees[0], SyntaxError) or isinstance(trees[1], SyntaxError):
        return []
    old, new = top_bindings(trees[0]), top_bindings(trees[1])
    out: list[Finding] = []
    for name, (line, value) in sorted(old.items()):
        if name not in new:
            out.append(Finding("ids frozen", path, line, name, "an existing id was removed"))
        elif new[name][1] != value:
            out.append(
                Finding(
                    "ids frozen", path, new[name][0], name, f"`{value}` became `{new[name][1]}`"
                )
            )
    return out


def new_core_modules(added: Iterable[str], allow: Collection[str]) -> list[Finding]:
    """A module the change adds directly in `daimon/core/` needs a line on the allow list."""
    return [
        Finding("core module", p, 1, "", "a new module directly in daimon/core/")
        for p in sorted(added)
        if p.startswith(CORE) and "/" not in p[len(CORE) :] and p.endswith(".py") and p not in allow
    ]
