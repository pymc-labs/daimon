"""Advice on tests that answer for our own permission checks (AGENTS.md "Tests").

`scripts/never_patch.txt` lists the functions that decide who may read, write or approve.
A new test line that replaces one with an answer of its own is reported, unless the line
says `# patch-ok: <reason>`. A replacement that only raises, or that calls the real
function, is allowed. A patch counts by the function it reaches and by what replaces it,
so a moved or renamed test is not new. Prints and exits 0. stdlib only.
Run: python3 scripts/check_test_patches.py --base REF
"""

from __future__ import annotations

import argparse
import ast
import os
import re
import subprocess
import sys
from collections import Counter
from dataclasses import dataclass
from functools import cache
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
LIST = "scripts/never_patch.txt"
_OK = re.compile(r"#\s*patch-ok:\s*\S")
_SOURCE = re.compile(r"^(?:packages/adapters/[^/]+|packages/[^/]+|apps/[^/]+/src)/(.+)\.py$")
_RAISES = re.compile(
    r"(?:Error|Exception|Timeout|Denied|Unavailable|Violation|Revoked|Refused|Unreadable)$"
)
_REAL = re.compile(r"^_*(?:real|original|orig)")


def is_test(path: str) -> bool:
    name = path.rsplit("/", 1)[-1]
    return path.endswith(".py") and (
        "/tests/" in f"/{path}" or "/testing/" in path or name.startswith("test_")
    )


@dataclass(frozen=True)
class Patch:
    target: str
    replacement: str
    kind: str  # supplies, allowed or unclear
    path: str
    line: int


class Tree:
    """The Python files of one commit, read when they are needed."""

    def __init__(self, root: Path, rev: str) -> None:
        self.root, self.rev = root, rev
        self.modules: dict[str, str] = {}
        for path in git(root, "ls-tree", "-r", "--name-only", rev).splitlines():
            if (found := _SOURCE.match(path)) and "/tests/" not in path:
                self.modules[found[1].replace("/", ".").removesuffix(".__init__")] = path
        self._read = cache(self._load)

    def text(self, path: str) -> str:
        done = subprocess.run(
            ["git", "-C", str(self.root), "show", f"{self.rev}:{path}"],
            capture_output=True,
            text=True,
            errors="replace",
        )
        return done.stdout if done.returncode == 0 else ""

    def _load(self, module: str) -> tuple[dict[str, str], set[str], dict[str, str]]:
        path = self.modules[module]
        defined: set[str] = set()
        instances: dict[str, str] = {}
        try:
            tree = ast.parse(self.text(path))
        except SyntaxError:  # the lint job says so
            return {}, defined, instances
        for node in tree.body:
            if isinstance(node, ast.FunctionDef | ast.AsyncFunctionDef | ast.ClassDef):
                defined.add(node.name)
            if isinstance(node, ast.ClassDef):
                defined.update(
                    f"{node.name}.{method.name}"
                    for method in node.body
                    if isinstance(method, ast.FunctionDef | ast.AsyncFunctionDef)
                )
            targets = node.targets if isinstance(node, ast.Assign) else []
            targets = [node.target] if isinstance(node, ast.AnnAssign) else targets
            defined.update(t.id for t in targets if isinstance(t, ast.Name))
            value = node.value if isinstance(node, ast.Assign | ast.AnnAssign) else None
            if isinstance(value, ast.Call) and (constructor := dotted(value.func)):
                for target in targets:
                    if isinstance(target, ast.Name):
                        instances[target.id] = constructor
        return imports(tree, module, path.endswith("/__init__.py")), defined, instances

    def home(self, name: str) -> str:
        """Follow re-exports: `a.app.bind_session` to the module that defines it."""
        for _ in range(12):
            parts = name.split(".")
            cut = next(
                (i for i in range(len(parts), 0, -1) if ".".join(parts[:i]) in self.modules), 0
            )
            if not cut or cut == len(parts):
                return name
            imported, defined, instances = self._read(".".join(parts[:cut]))
            if parts[cut] in instances:
                name = ".".join([*parts[:cut], instances[parts[cut]], *parts[cut + 1 :]])
                continue
            if parts[cut] in defined or parts[cut] not in imported:
                return name
            name = ".".join([imported[parts[cut]], *parts[cut + 1 :]])
        return name

    def defines(self, name: str) -> bool:
        parts = name.split(".")
        cut = next((i for i in range(len(parts), 0, -1) if ".".join(parts[:i]) in self.modules), 0)
        return bool(cut and ".".join(parts[cut:]) in self._read(".".join(parts[:cut]))[1])


def git(root: Path, *args: str) -> str:
    done = subprocess.run(["git", "-C", str(root), *args], capture_output=True, text=True)
    if done.returncode:
        sys.exit(f"git {' '.join(args)}: {done.stderr.strip()}")
    return done.stdout


def imports(tree: ast.AST, module: str, package: bool) -> dict[str, str]:
    found: dict[str, str] = {}
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                top = alias.name.split(".")[0]
                found[alias.asname or top] = alias.name if alias.asname else top
        elif isinstance(node, ast.ImportFrom):
            base = node.module or ""
            if node.level:
                parts = module.split(".") if package else module.split(".")[:-1]
                parts = parts[: len(parts) - (node.level - 1)]
                base = ".".join([*parts, *([node.module] if node.module else [])])
            for alias in node.names:
                found[alias.asname or alias.name] = f"{base}.{alias.name}"
    return found


def dotted(node: ast.AST | None) -> str:
    if isinstance(node, ast.Name):
        return node.id
    if isinstance(node, ast.Attribute) and (base := dotted(node.value)):
        return f"{base}.{node.attr}"
    return ""


def raises(node: ast.AST) -> bool:
    if isinstance(node, ast.List | ast.Tuple):
        return bool(node.elts) and all(raises(item) for item in node.elts)
    return bool(_RAISES.search(dotted(node.func if isinstance(node, ast.Call) else node)))


def never_returns(body: list[ast.stmt]) -> bool:
    """Whether the last statement always raises, so nobody is let through at the end."""
    last = body[-1]
    if isinstance(last, ast.With | ast.AsyncWith):
        return never_returns(last.body)
    if isinstance(last, ast.If):
        return bool(last.orelse) and never_returns(last.body) and never_returns(last.orelse)
    failed = isinstance(last, ast.Expr) and isinstance(last.value, ast.Call)
    return isinstance(last, ast.Raise) or (failed and dotted(last.value.func).endswith("fail"))


def kind_of(node: ast.AST | None, name: str, local: dict[str, list[ast.AST]], line: int) -> str:
    """Whether a replacement hands back its own answer."""
    if isinstance(node, ast.Call) and dotted(node.func).split(".")[-1].endswith("Mock"):
        given = {k.arg: k.value for k in node.keywords}
        if "wraps" in given:
            return "allowed"
        effect = given.get("side_effect")
        if effect is not None and raises(effect):
            return "allowed"
        if isinstance(effect, ast.Name):
            return kind_of(effect, name, local, line)
        return "supplies"
    if node is None or isinstance(node, ast.Constant):
        return "supplies"
    if raises(node):  # `refused = AdmissionDenied(...)`, handed to a mock by name
        return "allowed"
    if isinstance(node, ast.Attribute):
        return "allowed" if node.attr == name else "unclear"
    if isinstance(node, ast.Lambda):
        calls = [dotted(c.func) for c in ast.walk(node) if isinstance(c, ast.Call)]
        return "allowed" if any(c.split(".")[-1] == name for c in calls) else "supplies"
    if isinstance(node, ast.Name):
        if _REAL.match(node.id):
            return "allowed"
        before = [d for d in local.get(node.id, []) if getattr(d, "lineno", 0) < line]
        if not before:
            return "unclear"
        made = max(before, key=lambda d: getattr(d, "lineno", 0))
        if isinstance(made, ast.Assign):
            return kind_of(made.value, name, local, made.lineno)
        calls = [dotted(c.func).split(".")[-1] for c in ast.walk(made) if isinstance(c, ast.Call)]
        kept = {  # `admit = module.admit`, saved before the patch
            alias
            for alias, nodes in local.items()
            for d in nodes
            if isinstance(d, ast.Assign) and dotted(d.value).endswith(f".{name}")
        }
        if any(c == name or c in kept or _REAL.match(c) for c in calls):
            return "allowed"
        answers = any(
            isinstance(x, ast.Return | ast.Yield) and x.value is not None for x in ast.walk(made)
        )
        function = isinstance(made, ast.FunctionDef | ast.AsyncFunctionDef)
        return "allowed" if function and never_returns(made.body) and not answers else "supplies"
    return "unclear"


def patch_owner(
    owner: str, names: dict[str, str], local: dict[str, list[ast.AST]], line: int
) -> str:
    """Resolve an imported owner or a local alias of an instance or class."""
    for _ in range(8):
        head, _, tail = owner.partition(".")
        before = [
            node
            for node in local.get(head, [])
            if isinstance(node, ast.Assign) and node.lineno < line
        ]
        if before:
            assigned = max(before, key=lambda node: node.lineno)
            value = assigned.value
            alias = dotted(value.func if isinstance(value, ast.Call) else value)
            if alias and alias != head:
                owner = f"{alias}.{tail}" if tail else alias
                line = assigned.lineno
                continue
        if head in names:
            return names[head] + (f".{tail}" if tail else "")
        return ""
    return ""


def patches(tree: Tree, path: str, text: str) -> list[Patch]:
    """Each patch of a named attribute in one test file; `# patch-ok:` lines are left out."""
    try:
        parsed = ast.parse(text)
    except SyntaxError:
        return []
    lines = text.splitlines()
    names = imports(parsed, "", False)
    local: dict[str, list[ast.AST]] = {}
    for node in ast.walk(parsed):
        if isinstance(node, ast.FunctionDef | ast.AsyncFunctionDef):
            local.setdefault(node.name, []).append(node)
        elif isinstance(node, ast.Assign) and isinstance(node.targets[0], ast.Name):
            local.setdefault(node.targets[0].id, []).append(node)
    found: list[Patch] = []
    for call in ast.walk(parsed):
        if not isinstance(call, ast.Call):
            continue
        how, args = dotted(call.func), call.args
        first, _, others = how.partition(".")
        if names.get(first, "").startswith("unittest.mock"):  # also `patch as _patch`
            how = names[first] + (f".{others}" if others else "")
        given = {k.arg: k.value for k in call.keywords}
        literal = [a.value if isinstance(a, ast.Constant) else None for a in args]
        by_name = how in ("patch", "mock.patch", "unittest.mock.patch", "mocker.patch")
        if by_name or (how.endswith(".setattr") and literal and isinstance(literal[0], str)):
            target = str(literal[0]) if args and isinstance(literal[0], str) else ""
            rest = args[1:]
        elif how.endswith((".setattr", "patch.object")) and len(args) >= 2:
            owner = patch_owner(dotted(args[0]), names, local, call.lineno)
            target = f"{owner}.{literal[1]}" if owner and isinstance(literal[1], str) else ""
            rest = args[2:]
        else:
            continue
        span = lines[call.lineno - 1 : call.end_lineno]
        if not target or any(_OK.search(line) for line in span):
            continue
        new = rest[0] if rest else given.get("new", given.get("value"))
        if new is None and call.keywords:
            new = ast.Call(func=ast.Name("Mock"), args=[], keywords=call.keywords)
        home = tree.home(target)
        found.append(
            Patch(
                home,
                ast.unparse(new) if new is not None else "",
                kind_of(new, home.rsplit(".", 1)[-1], local, call.lineno),
                path,
                call.lineno,
            )
        )
    return found


def listed(text: str) -> list[str]:
    return [line.strip() for line in text.splitlines() if line.strip() and line[0] != "#"]


def added(root: Path, base: str, head: str, never: set[str]) -> tuple[list[Patch], int]:
    """The listed patches `head` has more of than `base`, and how many own names it patches more."""
    changed = git(root, "diff", "--name-only", "--no-renames", base, head).splitlines()
    files = [path for path in changed if is_test(path)]
    if not files:
        return [], 0
    before, after = Tree(root, base), Tree(root, head)
    old = [p for f in files for p in patches(after, f, before.text(f))]
    new = [p for f in files for p in patches(after, f, after.text(f))]
    # One that only raised and now answers is new.
    had = Counter((p.target, p.replacement) for p in old if p.kind != "allowed")
    found: list[Patch] = []
    for patch in new:
        if patch.kind == "allowed":
            continue
        key = (patch.target, patch.replacement)
        had[key] -= 1
        if had[key] < 0 and patch.target in never:
            found.append(patch)
    own = Counter(p.target for p in new if p.target.split(".")[0] in ("daimon", "mux"))
    own.subtract(Counter(p.target for p in old))
    return found, sum(1 for count in own.values() if count > 0)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=(__doc__ or "").split("\n\n")[0])
    parser.add_argument("--base", help="ref the change is measured against")
    parser.add_argument("--head", default="HEAD")
    args = parser.parse_args(argv)
    never = listed((ROOT / LIST).read_text())
    notes = []
    more = 0
    if args.base:
        found, more = added(ROOT, args.base, args.head, set(never))
        for patch in found:
            say = "replaces" if patch.kind == "supplies" else "may replace"
            notes.append(
                (
                    patch.path,
                    patch.line,
                    f"This test {say} {patch.target} with its own answer, so the real permission "
                    "check never runs. Set up real rows, or end the line with "
                    '`# patch-ok: <reason>`. See AGENTS.md "Tests".',
                )
            )
    for path, line, text in notes:
        if os.environ.get("GITHUB_ACTIONS") == "true":
            print(f"::warning file={path},line={line},title=test patches::{text}")
        else:
            print(f"advice: {path}:{line}: {text}")
    print(f"test patches: {len(notes)} finding(s); own names patched more than on the base: {more}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
