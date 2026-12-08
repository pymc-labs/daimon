"""`daimon-check`: the fast check of only what a change touches, run before a push.

    uv run daimon-check [--base origin/main]

It takes the files that differ between committed HEAD and its merge base with `--base`
(those it adds, changes or deletes) and, for those files and their packages only, runs ruff
(lint and format), the configured type checker on each changed package's source folder,
`scripts/type_ratchet.py --changed`, import-linter, `scripts/ratchet.py`, the `--check` of
the generators that have one when their inputs change, and the tests for the changed paths.
The two ratchets read the commits; the other checks read the files on disk, and with
uncommitted changes to tracked files it says so in one notice line on stderr. Tests that
need the database skip here; CI runs them, and CI runs every check on everything. It prints
one line per finding (the rule, `file:line`, and how to fix it), a tool that does not run
being one, and exits 0 when clean and 1 on findings.
"""

from __future__ import annotations

import argparse
import glob
import json
import os
import platform
import re
import shutil
import subprocess
import sys
import tempfile
import tomllib
import xml.etree.ElementTree as ET
from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import TypeGuard

#: The type checker every check runs: this name, the binary beside the interpreter.
TYPE_CHECKER = "basedpyright"
#: The ordinary local test database: the shared database fixtures skip on it outside CI.
LOCAL_TEST_DATABASE = "postgresql+asyncpg://daimon:daimon@localhost:5432/daimon_test"
#: Said once on stderr when tracked files have uncommitted changes.
NOTICE = (
    "daimon-check: you have uncommitted changes. It checks the files your commits change; "
    "ruff, the type checker, the generator checks and the tests read them as they are on disk, "
    "and the ratchets read your last commit."
)
_ANSI = re.compile(r"\x1b\[[0-9;]*m")
_BROKEN = re.compile(r"^(?P<name>.+?) BROKEN\b")


def is_test_file(path: str) -> bool:
    """A test file has a `tests` folder in its path or is `test_*.py` or `conftest.py`."""
    parts = path.split("/")
    name = parts[-1]
    return "tests" in parts[:-1] or name.startswith("test_") or name == "conftest.py"


@dataclass(frozen=True, slots=True)
class Change:
    """The repo, the merge base, and the files HEAD adds, changes or deletes."""

    root: Path
    base: str
    files: tuple[str, ...]

    @property
    def python(self) -> list[str]:
        return [f for f in self.files if f.endswith(".py")]


@dataclass(frozen=True, slots=True)
class Generator:
    """A generator with a `--check`, the file it writes, and what its inputs are."""

    script: str
    output: str
    triggers: Callable[[Path], re.Pattern[str]]
    runs_here: Callable[[], bool] = lambda: True


def _line(rule: str, path: str, line: int, what: str, fix: str) -> str:
    return f"{rule}, {path}:{line}, {what}. Fix: {fix}"


def _did_not_run(
    tool: str, path: str, run: subprocess.CompletedProcess[str], *, last: bool = False
) -> str:
    """A tool run with no readable result is a finding: its first line on stderr (a Python
    script's last, its exception), else its exit status."""
    lines = [ln.strip() for ln in run.stderr.splitlines() if ln.strip()]
    why = (lines[-1] if last else lines[0]) if lines else f"exit status {run.returncode}"
    return _line(tool, path, 1, f"{tool} did not run: {why}", "run it by hand to see why")


def _json(text: str) -> object:
    try:
        return json.loads(text)
    except ValueError:
        return None


def _is_table(x: object) -> TypeGuard[Mapping[str, object]]:
    return isinstance(x, dict)


def _is_rows(x: object) -> TypeGuard[list[object]]:
    return isinstance(x, list)


def _dig(data: object, *keys: str) -> object:
    for k in keys:
        data = data.get(k) if _is_table(data) else None
    return data


def _tool(name: str) -> str:
    beside = Path(sys.executable).parent / name
    return str(beside) if beside.exists() else shutil.which(name) or name


def _run(
    cmd: Sequence[str], root: Path, env: dict[str, str] | None = None
) -> subprocess.CompletedProcess[str]:
    return subprocess.run(list(cmd), cwd=root, capture_output=True, text=True, check=False, env=env)


def _pyproject(root: Path) -> object:
    path = root / "pyproject.toml"
    return tomllib.loads(path.read_text()) if path.exists() else {}


def _relative(root: Path, file: str) -> str:
    path = Path(file).resolve()
    return str(path.relative_to(root.resolve())) if path.is_relative_to(root.resolve()) else file


# --- ruff -------------------------------------------------------------------------------


def _ruff_finding(root: Path, d: object) -> str | None:
    code, msg = _dig(d, "code"), _dig(d, "message")
    file, row = _dig(d, "filename"), _dig(d, "location", "row")
    if not (isinstance(file, str) and isinstance(msg, str) and isinstance(row, int)):
        return None
    path = _relative(root, file)
    fixable = _dig(d, "fix") is not None
    fix = f"run uv run ruff check --fix {path}" if fixable else f"edit the code (ruff rule {code})"
    return _line(f"ruff {code or 'syntax'}", path, row, msg.rstrip("."), fix)


def ruff_findings(change: Change) -> list[str]:
    files = [f for f in change.python if (change.root / f).is_file()]
    if not files:
        return []
    ruff = _tool("ruff")
    lint = _run([ruff, "check", "--force-exclude", "--output-format", "json", *files], change.root)
    data = _json(lint.stdout)
    if lint.returncode in (0, 1) and _is_rows(data):
        out = [x for d in data if (x := _ruff_finding(change.root, d))]
    else:
        out = [_did_not_run("ruff", files[0], lint)]
    fmt = _run([ruff, "format", "--check", "--force-exclude", *files], change.root)
    if fmt.returncode not in (0, 1):
        return [*out, _did_not_run("ruff format", files[0], fmt)]
    for line in fmt.stdout.splitlines():
        if line.startswith("Would reformat: "):
            path = line.removeprefix("Would reformat: ").strip()
            out.append(
                _line("ruff format", path, 1, "not formatted", f"run uv run ruff format {path}")
            )
    return out


# --- the type checker -------------------------------------------------------------------


def _under(path: str, roots: Iterable[str]) -> str | None:
    return next((r for r in roots if path == r or path.startswith(f"{r.rstrip('/')}/")), None)


def source_folders(root: Path, files: Iterable[str]) -> list[str]:
    """The type checker's `include` folders (from its `[tool.<TYPE_CHECKER>]` table) holding
    a changed source file: one run per changed package, on its source folder only."""
    data = _pyproject(root)
    include, exclude = (
        _dig(data, "tool", TYPE_CHECKER, "include"),
        _dig(data, "tool", TYPE_CHECKER, "exclude"),
    )
    roots = [str(r) for r in include] if _is_rows(include) else []
    skip = [str(r) for r in exclude] if _is_rows(exclude) else []
    found: list[str] = []
    for f in files:
        folder = _under(f, roots)
        if folder and folder not in found and not is_test_file(f) and not _under(f, skip):
            found.append(folder)
    return found


def _type_error(root: Path, d: object) -> str | None:
    file, msg, row = _dig(d, "file"), _dig(d, "message"), _dig(d, "range", "start", "line")
    if _dig(d, "severity") != "error" or not isinstance(file, str) or not isinstance(msg, str):
        return None
    rule = _dig(d, "rule")
    line = (row if isinstance(row, int) else 0) + 1
    what = msg.splitlines()[0] + (f" ({rule})" if isinstance(rule, str) else "")
    return _line(
        "type error", _relative(root, file), line, what, "type the code; add no suppression"
    )


def type_findings(change: Change) -> list[str]:
    out: list[str] = []
    env = {**os.environ, "PYRIGHT_PYTHON_IGNORE_WARNINGS": "1"}
    for folder in source_folders(change.root, change.python):
        cmd = [_tool(TYPE_CHECKER), "--outputjson", "--pythonpath", sys.executable, folder]
        run = _run(cmd, change.root, env)
        diags = _dig(_json(run.stdout), "generalDiagnostics")
        # In JSON mode the checker exits 0 when it cannot read its settings file: it says
        # so on stderr, which it writes nothing else to, and checks with its defaults.
        if run.returncode not in (0, 1) or not _is_rows(diags) or run.stderr.strip():
            out.append(_did_not_run(TYPE_CHECKER, folder, run))
            continue
        out += [x for d in diags if (x := _type_error(change.root, d))]
    script = change.root / "scripts/type_ratchet.py"
    if script.is_file() and any(is_test_file(f) for f in change.python):
        cmd = [sys.executable, str(script), "--base", change.base, "--changed"]
        out += _passed_through(_run(cmd, change.root), "type ratchet")
    return out


def _passed_through(run: subprocess.CompletedProcess[str], tool: str) -> list[str]:
    """A tool that prints its own findings: its lines, or one line when it did not run."""
    lines = [ln for ln in run.stdout.splitlines() if ln.strip()]
    if run.returncode not in (0, 1) or (run.returncode == 1 and not lines):
        return [_did_not_run(tool, "scripts", run, last=True)]
    return lines if run.returncode == 1 else []


# --- import-linter, the ratchet and the generators ---------------------------------------


def import_findings(change: Change) -> list[str]:
    if not change.python or _dig(_pyproject(change.root), "tool", "importlinter") is None:
        return []
    run = _run([_tool("lint-imports")], change.root)
    if run.returncode == 0:
        return []
    text = (change.root / "pyproject.toml").read_text().splitlines()
    out: list[str] = []
    for raw in run.stdout.splitlines():
        m = _BROKEN.match(_ANSI.sub("", raw))
        if m:
            name = m["name"]
            line = next((i for i, t in enumerate(text, 1) if f'"{name}"' in t), 1)
            fix = "run uv run lint-imports to see the import chain, then remove it"
            out.append(_line("import contract", "pyproject.toml", line, f"{name} is broken", fix))
    return out or [
        _line(
            "import contract", "pyproject.toml", 1, "lint-imports failed", "run uv run lint-imports"
        )
    ]


def ratchet_findings(change: Change) -> list[str]:
    script = change.root / "scripts/ratchet.py"
    if not script.is_file():
        return []
    run = _run([sys.executable, str(script), "--base", change.base, "--quiet"], change.root)
    return _passed_through(run, "ratchet")


def hook_files(root: Path, hook: str) -> re.Pattern[str]:
    """The `files:` pattern of a pre-commit hook, so a generator's inputs live in one place."""
    config = root / ".pre-commit-config.yaml"
    text = config.read_text() if config.is_file() else ""
    body = (
        text.split(f"- id: {hook}\n", 1)[1].split("- id:", 1)[0]
        if f"- id: {hook}\n" in text
        else ""
    )
    m = re.search(r"^\s*files:\s*(\S+)\s*$", body, re.M)
    return re.compile(m[1] if m else r"(?!)")


def _linux_x64() -> bool:
    return platform.system() == "Linux" and platform.machine() in {"x86_64", "AMD64"}


GENERATORS = (
    Generator(
        "scripts/generate_env_example.py",
        ".env.example",
        lambda r: hook_files(r, "env-example-check"),
    ),
    Generator(
        "scripts/generate_web_css.py",
        "packages/adapters/mcp/daimon/adapters/mcp/static/web.css",
        lambda _: re.compile(
            r"^(packages/adapters/mcp/daimon/adapters/mcp/|scripts/generate_web_css\.py$)"
        ),
        _linux_x64,  # the script's pinned Tailwind binary is Linux x64 only; CI runs it
    ),
    Generator(
        "scripts/generate_architecture.py",
        "architecture.toml",
        # Any module may be an area's package or a file `start_at` names; the check is fast.
        lambda _: re.compile(
            r"^(architecture\.toml|scripts/generate_architecture\.py"
            r"|(packages|apps)/.+\.py)$|/(AGENTS|CLAUDE)\.md$"
        ),
    ),
)


def generator_findings(change: Change) -> list[str]:
    out: list[str] = []
    for gen in GENERATORS:
        script = change.root / gen.script
        pattern = gen.triggers(change.root)
        if not (
            script.is_file() and gen.runs_here() and any(pattern.search(f) for f in change.files)
        ):
            continue
        run = _run([sys.executable, str(script), "--check"], change.root)
        if run.returncode != 0:
            out.append(
                _line(
                    "generated file",
                    gen.output,
                    1,
                    "out of date",
                    f"run uv run python {gen.script}",
                )
            )
    return out


# --- tests ------------------------------------------------------------------------------


def _members(root: Path) -> list[str]:
    members = _dig(_pyproject(root), "tool", "uv", "workspace", "members")
    return [
        m
        for p in (members if _is_rows(members) else [])
        for m in sorted(glob.glob(str(p), root_dir=root))
    ]


def related_tests(root: Path, files: Iterable[str]) -> list[str]:
    """The changed test files, and `test_<module>.py` anywhere under the tests folder of the
    package a changed module is in (the root `tests/` for a file outside every package)."""
    members = _members(root)
    found: list[str] = []
    for f in files:
        name = f.rsplit("/", 1)[-1]
        if is_test_file(f):
            hits = [f] if name.startswith("test_") and (root / f).is_file() else []
        elif name == "__init__.py":
            hits = []
        else:
            package = _under(f, members)
            tests = root / (f"{package}/tests" if package else "tests")
            hits = [_relative(root, str(p)) for p in sorted(tests.rglob(f"test_{name}"))]
        found += [h for h in hits if h not in found]
    return found


def _test_failure(case: ET.Element) -> str | None:
    bad = next((c for c in case if c.tag in ("failure", "error")), None)
    if bad is None:
        return None
    file, line = case.get("file", "tests"), int(case.get("line", "0")) + 1
    first = (bad.get("message") or "").splitlines()[:1]
    what = f"{case.get('name', 'a test')} failed" + (f": {first[0]}" if first else "")
    return _line("test", file, line, what, f"make it pass (uv run pytest {file})")


def failing_tests(change: Change) -> list[str]:
    files = related_tests(change.root, change.python)
    if not files:
        return []
    env = {**os.environ, "DAIMON_DATABASE__TEST_URL": LOCAL_TEST_DATABASE}
    with tempfile.TemporaryDirectory() as tmp:
        report = Path(tmp, "junit.xml")
        cmd = [
            sys.executable,
            "-m",
            "pytest",
            "-q",
            "-p",
            "no:cacheprovider",
            "-o",
            "junit_family=xunit1",
        ]
        run = _run([*cmd, f"--junitxml={report}", *files], change.root, env)
        cases = list(ET.parse(report).getroot().iter("testcase")) if report.is_file() else []
    out = [x for case in cases if (x := _test_failure(case))]
    if run.returncode not in (0, 1, 5) or (run.returncode == 1 and not out):
        tail = (run.stdout.strip().splitlines() or ["no output"])[-1]
        out.append(
            _line(
                "test",
                files[0],
                1,
                f"the tests could not run: {tail}",
                "run them with uv run pytest",
            )
        )
    return out


# --- the command ------------------------------------------------------------------------

CHECKS: tuple[Callable[[Change], list[str]], ...] = (
    ruff_findings,
    type_findings,
    import_findings,
    ratchet_findings,
    generator_findings,
    failing_tests,
)


def changed(root: Path, base: str) -> Change | str:
    """The change from the merge base of `base` and HEAD, or why there is none."""
    mb = _run(["git", "merge-base", base, "HEAD"], root)
    if mb.returncode != 0:
        return _line(
            "daimon-check", ".", 1, f"no merge base of HEAD and {base}", "run git fetch origin"
        )
    merge_base = mb.stdout.strip()
    diff = _run(["git", "diff", "--name-only", "--no-renames", merge_base, "HEAD"], root)
    return Change(root, merge_base, tuple(diff.stdout.split()))


def uncommitted(root: Path) -> bool:
    """Whether tracked files differ from HEAD (staged or not); untracked files do not count."""
    return bool(_run(["git", "status", "--porcelain", "--untracked-files=no"], root).stdout.strip())


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(prog="daimon-check", description=(__doc__ or "").splitlines()[0])
    ap.add_argument(
        "--base",
        default="origin/main",
        help="check what HEAD changes since its merge base with this",
    )
    a = ap.parse_args(argv)
    top = _run(["git", "rev-parse", "--show-toplevel"], Path.cwd())
    root = Path(top.stdout.strip()) if top.returncode == 0 else Path.cwd()
    change = changed(root, str(a.base))
    if isinstance(change, str):
        print(change)
        return 1
    if uncommitted(root):
        print(NOTICE, file=sys.stderr)
    findings = [line for check in CHECKS for line in check(change)]
    for line in findings:
        print(line)
    return 1 if findings else 0
