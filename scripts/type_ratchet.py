"""Test type errors against the base, with no baseline file.

    uv run python scripts/type_ratchet.py --base REV [--changed | --only FILE ...]

Exports HEAD and its merge base with REV from git, runs the type checker on each with the
head's tests settings file (`pyrightconfig.tests.json`, standard mode), and fails a test
file with more errors on HEAD than at the base, and a new test file with any. Each tree's
tests are checked against that tree's own packages: the run adds the workspace members to
the settings' `extraPaths`, so an import of `daimon.*` does not reach the working checkout.
`--changed` limits both runs to the test files the change adds or changes (what CI and
`daimon-check` run; with none it says so and exits 0), and `--only` to the named files.
With no `--base` it says it checked nothing and exits 0; it exits 1 on a finding and prints
each as one line: the rule, `file:line`, what it counted and how to fix it.
"""

from __future__ import annotations

import argparse
import glob
import io
import json
import os
import shutil
import subprocess
import sys
import tarfile
import tempfile
import tomllib
from collections.abc import Collection, Mapping, Sequence
from pathlib import Path
from typing import TypeGuard

from daimon.testing.check import TYPE_CHECKER, is_test_file

ROOT = Path(__file__).resolve().parents[1]
CONFIG = "pyrightconfig.tests.json"
FIX = "type the test (fakes typed as their Protocol, fixtures with their types)"


def findings(
    base: Mapping[str, Sequence[int]],
    head: Mapping[str, Sequence[int]],
    new_files: Collection[str],
) -> list[str]:
    """One line per test file that got worse; each maps a path to its error lines."""
    out: list[str] = []
    for path in sorted(head):
        h, b = len(head[path]), len(base.get(path, ()))
        at = f"{path}:{min(head[path], default=1)}"
        noun = "error" if h == 1 else "errors"
        if path in new_files and h:
            what = f"a new test file has {h} {noun} and may have none"
            out.append(f"test type errors, {at}, {what}. Fix: {FIX}")
        elif path not in new_files and h > b:
            out.append(f"test type errors, {at}, {h} {noun} against {b} at the base. Fix: {FIX}")
    return out


def _rows(x: object) -> TypeGuard[list[object]]:
    return isinstance(x, list)


def _table(x: object) -> TypeGuard[Mapping[str, object]]:
    return isinstance(x, dict)


def checker() -> str:
    beside = Path(sys.executable).parent / TYPE_CHECKER
    return str(beside) if beside.exists() else shutil.which(TYPE_CHECKER) or TYPE_CHECKER


def _error_line(d: object, tree: Path) -> tuple[str, int] | None:
    """(path relative to `tree`, line) of an error diagnostic, else None."""
    if not (_table(d) and d.get("severity") == "error"):
        return None
    file, start = d.get("file"), d.get("range")
    line = start.get("start") if _table(start) else None
    row = line.get("line") if _table(line) else 0
    if not isinstance(file, str):
        return None
    return str(Path(file).resolve().relative_to(tree.resolve())), (
        row if isinstance(row, int) else 0
    ) + 1


def count(tree: Path, config: str, only: Sequence[str] = ()) -> dict[str, list[int]]:
    """Error lines per file (relative to `tree`) from one run of the checker."""
    env = {**os.environ, "PYRIGHT_PYTHON_IGNORE_WARNINGS": "1"}
    cmd = [checker(), "--outputjson", "--pythonpath", sys.executable, "-p", config, *only]
    run = subprocess.run(cmd, cwd=tree, capture_output=True, text=True, env=env, check=False)
    if run.returncode > 1:
        raise SystemExit(
            f"type checker failed in {tree}: {run.stderr.strip() or run.stdout[-500:]}"
        )
    data: object = json.loads(run.stdout)
    diags = data.get("generalDiagnostics") if _table(data) else None
    got: dict[str, list[int]] = {}
    for d in diags if _rows(diags) else []:
        hit = _error_line(d, tree)
        if hit is not None:
            got.setdefault(hit[0], []).append(hit[1])
    return got


def _export(repo: Path, rev: str, into: Path) -> None:
    cmd = ["git", "-C", str(repo), "archive", "--format=tar", rev]
    blob = subprocess.run(cmd, check=True, capture_output=True).stdout
    with tarfile.open(fileobj=io.BytesIO(blob)) as tar:
        tar.extractall(into, filter="data")


def package_roots(tree: Path) -> list[str]:
    """Where each workspace member's packages sit in `tree` (`<member>/src` or `<member>`)."""
    pyproject = tree / "pyproject.toml"
    data: object = tomllib.loads(pyproject.read_text()) if pyproject.exists() else {}
    tool = data.get("tool") if _table(data) else None
    uv = tool.get("uv") if _table(tool) else None
    workspace = uv.get("workspace") if _table(uv) else None
    members = workspace.get("members") if _table(workspace) else None
    roots: list[str] = []
    for pattern in members if _rows(members) else []:
        for found in sorted(glob.glob(str(pattern), root_dir=tree)):
            src = Path(found, "src")
            roots.append(str(src) if (tree / src).is_dir() else found)
    return roots


def _settings(tree: Path, config: str, text: str) -> None:
    """The head's settings in `tree`, with the tree's own packages first on the path."""
    data: object = json.loads(text)
    settings = dict(data) if _table(data) else {}
    settings["extraPaths"] = package_roots(tree)
    (tree / config).write_text(json.dumps(settings, indent=2) + "\n")


def covered(text: str, files: Sequence[str]) -> list[str]:
    """The files a settings file's `include` covers and its `exclude` does not."""
    data: object = json.loads(text)
    include, exclude = (data.get(k) if _table(data) else None for k in ("include", "exclude"))

    def under(path: str, roots: object) -> bool:
        return any(
            path == str(r) or path.startswith(f"{r}/") for r in (roots if _rows(roots) else [])
        )

    return [f for f in files if under(f, include) and not under(f, exclude)]


def run(
    repo: Path, base: str, head: str, *, config: str = CONFIG, only: Sequence[str] = ()
) -> list[str]:
    """Export both commits, give both the head's settings, run the checker on each, compare."""
    diff = ["git", "-C", str(repo), "diff", "--name-only", "--diff-filter=A", base, head]
    added = set(subprocess.run(diff, check=True, capture_output=True, text=True).stdout.split())
    with tempfile.TemporaryDirectory() as tmp:
        trees = {side: Path(tmp, side) for side in ("base", "head")}
        _export(repo, base, trees["base"])
        _export(repo, head, trees["head"])
        text = (trees["head"] / config).read_text()
        wanted = covered(text, only)
        counts: dict[str, dict[str, list[int]]] = {}
        for side, tree in trees.items():
            _settings(tree, config, text)
            files = [f for f in wanted if (tree / f).is_file()]
            counts[side] = count(tree, config, files) if files or not only else {}
    return findings(counts["base"], counts["head"], added)


def changed_tests(repo: Path, base: str, head: str) -> list[str]:
    """The test files the change from `base` to `head` adds or changes."""
    diff = ["git", "-C", str(repo), "diff", "--name-only", "--no-renames", "--diff-filter=d"]
    out = subprocess.run([*diff, base, head], check=True, capture_output=True, text=True)
    return [f for f in out.stdout.split() if f.endswith(".py") and is_test_file(f)]


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=(__doc__ or "").splitlines()[0])
    ap.add_argument("--base", default="", help="compare HEAD with its merge base with this")
    ap.add_argument("--changed", action="store_true", help="check only the changed test files")
    ap.add_argument("--only", nargs="*", default=[], help="check only these test files")
    ap.add_argument("--config", default=CONFIG, help="the tests settings file")
    a = ap.parse_args(argv)
    rev: str = a.base
    if not rev:
        print("type ratchet: no --base given, so nothing was checked")
        return 0
    mb = subprocess.run(
        ["git", "-C", str(ROOT), "merge-base", rev, "HEAD"], capture_output=True, text=True
    )
    base = mb.stdout.strip() if mb.returncode == 0 and mb.stdout.strip() else rev
    only = changed_tests(ROOT, base, "HEAD") if a.changed else list[str](a.only)
    if a.changed and not only:
        print("type ratchet: no test file changed, so nothing was checked")
        return 0
    out = run(ROOT, base, "HEAD", config=str(a.config), only=only)
    for line in out:
        print(line)
    return 1 if out else 0


if __name__ == "__main__":
    sys.exit(main())
