#!/usr/bin/env python3
"""What a pull request does to the tests that were there before it. It reports and never blocks.

    tests_changed.py list --rows FILE   find the rows, from the two versions of the files
    tests_changed.py run --rows FILE    run each listed test's old version on the new code
    tests_changed.py show --rows FILE   write the table to the job's summary

`list` finds a row for each removed test, each test with fewer checks, each new skip, and each
sentence of the product that a changed test file named and no test names any more. `run` puts the
old files with listed tests back for a moment and runs those tests. The pull request's text is
read from $PR_BODY. Stdlib only: `list` and `show` run without any setup.

Collection uses the repository defaults (`test_*.py`, `*_test.py`,
`Test` classes and `test` functions). The scan checks literal `__test__ = False`
and constructors defined in the class. Inherited or dynamically assigned
attributes, unittest collection, pytest hooks and custom rules require pytest.
Skip counts are static. Aliases, indirect calls and dynamic marks can be missed.
Conditions, reachability and selection overrides passed on the command line are not evaluated.
"""

from __future__ import annotations

import argparse
import ast
import difflib
import json
import os
import re
import subprocess
import sys
import tempfile
import tomllib
import xml.etree.ElementTree as ET
from collections import Counter, defaultdict
from collections.abc import Iterator
from pathlib import Path
from typing import Any, NamedTuple

_ROOT = Path(__file__).resolve().parents[2]
_SKIP_MARKS = {"skip", "skipif", "xfail"}
#: Adjacent string literals are one sentence: "it can ask, " "but not here".
_JOINED = re.compile(r"""["']\s*[rRuUfF]?["']""")
_MOST_ROWS = 40


def _git(*args: str) -> str:
    done = subprocess.run(
        ["git", *args], cwd=_ROOT, capture_output=True, text=True, errors="replace", check=True
    )
    return done.stdout


def _is_test_file(path: str) -> bool:
    name = path.rsplit("/", 1)[-1]
    return name.endswith(".py") and (name.startswith("test_") or name.endswith("_test.py"))


def _is_test_code(path: str) -> bool:
    return _is_test_file(path) or bool(re.search(r"(^|/)(tests?|testing)/", path))


def _is_check(node: ast.AST) -> bool:
    if isinstance(node, ast.Assert):
        return True
    if not isinstance(node, ast.Call):
        return False
    called = node.func
    name = called.attr if isinstance(called, ast.Attribute) else getattr(called, "id", "")
    return name == "raises" or name.lstrip("_").startswith("assert")


class _Test(NamedTuple):
    checks: int
    lines: list[str]
    skips: int


def _assigned(body: list[ast.stmt], name: str) -> ast.expr | None:
    for node in reversed(body):
        if isinstance(node, ast.Assign):
            if any(isinstance(target, ast.Name) and target.id == name for target in node.targets):
                return node.value
        elif (
            isinstance(node, ast.AnnAssign)
            and node.value is not None
            and isinstance(node.target, ast.Name)
            and node.target.id == name
        ):
            return node.value
    return None


def _disabled(body: list[ast.stmt]) -> bool:
    value = _assigned(body, "__test__")
    return isinstance(value, ast.Constant) and value.value is False


def _deselected_marks() -> set[str]:
    path = _ROOT / "pyproject.toml"
    if not path.is_file():
        return set()
    options = tomllib.loads(path.read_text())
    addopts = options.get("tool", {}).get("pytest", {}).get("ini_options", {}).get("addopts", "")
    if isinstance(addopts, list):
        addopts = " ".join(addopts)
    # The default marker expression is a conjunction of `not MARK` terms.
    return set(re.findall(r"\bnot (\w+)", addopts))


def _skip_mark(node: ast.AST, marks: set[str]) -> bool:
    if not isinstance(node, ast.Attribute) or node.attr not in marks:
        return False
    owner = node.value
    return (
        isinstance(owner, ast.Attribute)
        and owner.attr == "mark"
        and isinstance(owner.value, ast.Name)
        and owner.value.id == "pytest"
    ) or (isinstance(owner, ast.Name) and owner.id == "mark")


def _mark_skips(expressions: list[ast.expr], marks: set[str]) -> int:
    return sum(_skip_mark(node, marks) for expr in expressions for node in ast.walk(expr))


def _import_nodes(node: ast.AST) -> Iterator[ast.AST]:
    """What runs at import: class bodies and decorators do, function bodies don't."""
    if isinstance(node, ast.Lambda):
        return
    yield node
    function = isinstance(node, ast.FunctionDef | ast.AsyncFunctionDef)
    for child in node.decorator_list if function else ast.iter_child_nodes(node):
        yield from _import_nodes(child)


def _skip_call(node: ast.AST, *, in_test: bool = False) -> bool:
    if not (
        isinstance(node, ast.Call)
        and isinstance(node.func, ast.Attribute)
        and isinstance(node.func.value, ast.Name)
        and node.func.value.id == "pytest"
    ):
        return False
    if node.func.attr == "importorskip":
        return True
    if in_test:
        return node.func.attr in {"skip", "xfail"}
    return node.func.attr == "skip" and any(
        kw.arg == "allow_module_level"
        and isinstance(kw.value, ast.Constant)
        and kw.value.value is True
        for kw in node.keywords
    )


def _fixture(decorator: ast.expr) -> bool:
    node = decorator.func if isinstance(decorator, ast.Call) else decorator
    return (isinstance(node, ast.Name) and node.id == "fixture") or (
        isinstance(node, ast.Attribute) and node.attr == "fixture"
    )


def _tests(source: str, deselected: set[str]) -> dict[str, _Test]:
    """Collect test names, check counts, bodies for matching, and skip counts."""
    found: dict[str, _Test] = {}
    marks = _SKIP_MARKS | deselected

    def walk(body: list[ast.stmt], prefix: str, inherited_skips: int) -> None:
        if _disabled(body):
            return
        scope_skips = inherited_skips
        if scope_marks := _assigned(body, "pytestmark"):
            scope_skips += _mark_skips([scope_marks], marks)
        for node in body:
            if isinstance(node, ast.ClassDef) and node.name.startswith("Test"):
                if not any(
                    isinstance(member, ast.FunctionDef | ast.AsyncFunctionDef)
                    and member.name in {"__init__", "__new__"}
                    for member in node.body
                ):
                    walk(
                        node.body,
                        f"{prefix}{node.name}::",
                        scope_skips + _mark_skips(node.decorator_list, marks),
                    )
            elif (
                isinstance(node, ast.FunctionDef | ast.AsyncFunctionDef)
                and node.name.startswith("test")
                and not any(map(_fixture, node.decorator_list))
            ):
                lines = "\n".join(ast.unparse(part) for part in node.body).splitlines()
                skips = scope_skips + _mark_skips(node.decorator_list, marks)
                skips += sum(
                    _skip_call(child, in_test=True)
                    for part in node.body
                    for child in ast.walk(part)
                )
                found[prefix + node.name] = _Test(sum(map(_is_check, ast.walk(node))), lines, skips)

    # A module-level skip skips the whole file, from wherever it runs.
    tree = ast.parse(source)
    walk(tree.body, "", sum(map(_skip_call, _import_nodes(tree))))
    return found


def _sentences(source: str) -> set[str]:
    """The texts of three words or more in a file, its docstrings left out."""
    tree = ast.parse(source)
    alone = {id(node.value) for node in ast.walk(tree) if isinstance(node, ast.Expr)}
    return {
        node.value.strip()
        for node in ast.walk(tree)
        if isinstance(node, ast.Constant)
        and isinstance(node.value, str)
        and id(node) not in alone
        and "\n" not in node.value
        and len(node.value.split()) >= 3
    }


def _unguarded(lost: set[str]) -> list[str]:
    """Those the product can still say and no test names: comments and docstrings are not said."""
    code: dict[bool, list[str]] = {True: [], False: []}
    for path in _git("ls-files", "*.py").splitlines():
        if (_ROOT / path).is_file():
            code[_is_test_code(path)].append((_ROOT / path).read_text(errors="replace"))
    tests = "\n".join(code[True])
    joined_tests = _JOINED.sub("", tests)
    left = {sentence for sentence in lost if sentence not in tests and sentence not in joined_tests}
    said: set[str] = set()
    for source in code[False]:
        joined = _JOINED.sub("", source)
        if near := {
            sentence for sentence in left - said if sentence in source or sentence in joined
        }:
            texts = _sentences(source)
            said |= {sentence for sentence in near if any(sentence in text for text in texts)}
    return sorted(said)


def _successor(
    name: str, body: list[str], file: str, added: dict[tuple[tuple[str, str], str], list[str]]
) -> tuple[tuple[str, str], str] | None:
    """The new test that a gone one became: moved, renamed, or reworded in place."""
    short = name.rsplit("::", 1)[-1]
    for key in added:
        if key[1].rsplit("::", 1)[-1] == short:
            return key
    best, nearest = 0.6, None
    for key, lines in added.items():
        matcher = difflib.SequenceMatcher(None, body, lines, autojunk=False)
        if matcher.real_quick_ratio() >= best and matcher.quick_ratio() >= best:
            ratio = matcher.ratio()
            if ratio >= best:
                best, nearest = ratio, key
    if nearest:
        return nearest
    words = set(short.split("_")) - {"test", "the", "a", "an"}
    if not words:
        return None
    for key in added:
        others = set(key[1].rsplit("::", 1)[-1].split("_")) - {"test", "the", "a", "an"}
        if key[0][0] == file and len(words & others) >= 0.6 * len(words | others):
            return key
    return None


def rows(base: str, said: str) -> list[dict[str, Any]]:
    """Every row of the table. `tests` names those whose old version can run."""
    parts = iter(_git("diff", "--name-status", "-z", "-M50%", base, "HEAD").split("\0"))
    files: list[tuple[str, str, str, str]] = []  # old path, new path, old text, new text
    for status in parts:
        if not status:
            break
        old = next(parts)
        new = next(parts) if status[0] in "RC" else old
        before = _git("show", f"{base}:{old}") if status[0] in "MDR" and _is_test_file(old) else ""
        after = _git("show", f"HEAD:{new}") if status[0] != "D" and _is_test_file(new) else ""
        if before or after:
            files.append((old, new, before, after))

    deselected = _deselected_marks()
    old_tests = {(old, new): _tests(before, deselected) for old, new, before, _ in files}
    new_tests = {(old, new): _tests(after, deselected) for old, new, _, after in files}
    added = {
        (paths, name): test.lines
        for paths, tests in new_tests.items()
        for name, test in tests.items()
        if name not in old_tests[paths]
    }
    found: list[dict[str, Any]] = []

    def row(what: str, file: str, named: bool, **more: object) -> None:
        found.append({"what": what, "file": file, "named": named, **more})

    named_lost: set[str] = set()
    kept: set[str] = set()
    for old, new, before, after in files:
        paths = (old, new)
        current = new_tests[paths]
        in_text = old.rsplit("/", 1)[-1] in said
        gone: list[str] = []
        new_skips: list[tuple[str, str, int]] = []
        for name, previous in old_tests[paths].items():
            current_paths, current_name = paths, name
            if name in current:
                now = current[name]
            elif successor := _successor(name, previous.lines, old, added):
                del added[successor]
                current_paths, current_name = successor
                now = new_tests[current_paths][current_name]
            else:
                gone.append(name)
                continue
            if now.checks < previous.checks:
                explained = in_text or name.rsplit("::", 1)[-1] in said
                row(
                    f"{previous.checks} checks, now {now.checks}",
                    old,
                    explained,
                    tests=[name],
                    at=new if after else old,
                )
            if now.skips > previous.skips:
                new_skips.append((current_paths[1], current_name, now.skips - previous.skips))
        if before and not after and gone:
            what = f"file deleted, with {len(gone)} test{'' if len(gone) == 1 else 's'}"
            row(what, old, in_text, tests=gone, at=old, blocks=True)
        else:
            for name in gone:
                explained = in_text or name.rsplit("::", 1)[-1] in said
                row("removed", old, explained, tests=[name], at=new, blocks=True)
        for file, name, skips in new_skips:
            explained = (
                in_text or file.rsplit("/", 1)[-1] in said or name.rsplit("::", 1)[-1] in said
            )
            row(f"{skips} new skip or xfail", file, explained, skipped_test=name, blocks=True)
        if before:
            named_lost |= _sentences(before)
        if after:
            kept |= _sentences(after)
    if lost := named_lost - kept:
        for sentence in _unguarded(lost):
            row("still in the product, in no test", "", sentence in said, sentence=sentence)
    # The table on the summary page is cut, so what matters most comes first.
    return sorted(found, key=lambda one: 0 if "sentence" in one else 1 if one.get("blocks") else 2)


def _cell(text: str) -> str:
    return " ".join(text.split()).replace("|", "/").replace("`", "'")[:160]


def table(found: list[dict[str, Any]], most: int) -> str:
    if not found:
        return "### Tests changed\n\nNo test was removed, weakened or skipped.\n"
    lines = [
        "### Tests changed",
        "",
        "This is a report. It blocks nothing. For each row, say in the pull request which test "
        "covers it now, or which promise ended.",
        "",
        "| Test or sentence | What happened | Old version on the new code | In the PR text? |",
        "|---|---|---|---|",
    ]
    for one in found[:most]:
        tests = one.get("tests", [])
        subject = (
            one.get("sentence")
            or one.get("skipped_test")
            or (tests[0] if len(tests) == 1 else "")
            or one["file"]
        )
        where = f" in `{_cell(one['file'])}`" if one["file"] not in ("", subject) else ""
        answer = "yes" if one["named"] else "**no**" if one.get("blocks") else "no"
        result = _cell(one.get("result", ""))
        lines.append(f"| `{_cell(subject)}`{where} | {one['what']} | {result} | {answer} |")
    if len(found) > most:
        lines.append(f"\n{len(found) - most} more rows are in this step's log.")
    lines.append(
        "\n**no** in bold is a removed test or a new skip that the text does not name. "
        "That is the only kind of row that could block a merge later."
    )
    return "\n".join(lines) + "\n"


def _suite(path: str) -> str:
    """Every `tests` package has the same name, so each runs in a process of its own, as in CI."""
    found = re.match(r"(.*?\btests)/", path)
    return found[1] if found and (_ROOT / found[1] / "__init__.py").exists() else ""


def run(base: str, found: list[dict[str, Any]]) -> None:
    """Fill in `result` for each row with a test. The files are put back afterwards."""
    asked: dict[str, dict[str, list[dict[str, Any]]]] = defaultdict(lambda: defaultdict(list))
    for one in found:
        if one.get("tests"):
            asked[_suite(one["at"])][one["at"]].append(one)
    targets = [at for files in asked.values() for at in files]
    if not targets:
        return
    dirty = _git(
        "--literal-pathspecs",
        "status",
        "--porcelain",
        "--untracked-files=all",
        "--ignored",
        "--",
        *targets,
    )
    if dirty:
        raise SystemExit(
            f"Cannot run old tests with local changes at these paths:\n{dirty.rstrip()}"
        )
    tracked = set(_git("--literal-pathspecs", "ls-files", "-z", "--", *targets).split("\0"))

    for files in asked.values():
        touched: list[str] = []
        created_dirs: list[Path] = []
        try:
            for at, those in files.items():
                source = _git("show", f"{base}:{those[0]['file']}")
                path = _ROOT / at
                for parent in reversed(path.parents):
                    if not parent.exists():
                        parent.mkdir()
                        created_dirs.append(parent)
                touched.append(at)
                path.unlink(missing_ok=True)
                path.write_text(source)
            with tempfile.TemporaryDirectory() as folder:
                report = Path(folder) / "junit.xml"
                command = [sys.executable, "-m", "pytest", "-q", "-p", "no:cacheprovider"]
                command += ["-n", os.environ.get("TESTS_CHANGED_WORKERS", "2"), "--timeout=60"]
                command += ["--tb=short", "--continue-on-collection-errors"]
                command += [f"--junitxml={report}"]
                wanted = [one for those in files.values() for one in those]
                names = {test.rsplit("::", 1)[-1] for one in wanted for test in one["tests"]}
                command += ["-k", " or ".join(sorted(names)), "--", *files]
                env = {**os.environ, "PYTHONDONTWRITEBYTECODE": "1"}
                subprocess.run(command, cwd=_ROOT, env=env, check=False)
                cases = list(ET.parse(report).iter("testcase")) if report.exists() else []
        finally:
            for at in touched:
                if at not in tracked:
                    (_ROOT / at).unlink(missing_ok=True)
            for parent in reversed(created_dirs):
                if parent.is_dir() and not any(parent.iterdir()):
                    parent.rmdir()
            restore = [at for at in touched if at in tracked]
            if restore:
                _git(
                    "--literal-pathspecs", "restore", "--source=HEAD", "--worktree", "--", *restore
                )
        for at, those in files.items():
            module = at.removesuffix(".py").replace("/", ".")
            for one in those:
                results = Counter(_result(cases, module, test) for test in one["tests"])
                one["result"] = "; ".join(
                    text if len(one["tests"]) == 1 else f"{count}: {text}"
                    for text, count in results.most_common(3)
                )


def _result(cases: list[ET.Element], module: str, test: str) -> str:
    *classes, short = test.split("::")
    owner = ".".join([module, *classes])
    seen: set[str] = set()
    for case in cases:
        name, group = case.get("name") or "", case.get("classname") or ""
        problem = case.find("failure")
        if problem is None:
            problem = case.find("error")
        if problem is not None and module in (name, f"{group}.{name}"):
            return f"the old file does not load: {_reason(problem)}"
        if group != owner or name.split("[", 1)[0] != short:
            continue
        if problem is not None:
            return f"fails: {_reason(problem)}"
        seen.add("skipped" if case.find("skipped") is not None else "still passes")
    return max(seen, default="did not run")


def _reason(problem: ET.Element) -> str:
    said = re.findall(r"^E\s+(\S.*)$", problem.text or "", re.M)
    return said[0] if said else (problem.get("message") or "no reason given")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("step", choices=["list", "run", "show"])
    parser.add_argument("--base", default="HEAD^1")
    parser.add_argument("--rows", type=Path, required=True, help="the rows, as JSON")
    args = parser.parse_args()
    if args.step == "list":
        found = rows(args.base, os.environ.get("PR_BODY", ""))
        if output := os.environ.get("GITHUB_OUTPUT"):
            old_tests = any(one.get("tests") for one in found)
            with open(output, "a") as handle:
                handle.write(f"old-tests={str(old_tests).lower()}\n")
    else:
        found = json.loads(args.rows.read_text())
    if args.step == "run":
        run(args.base, found)
    if args.step == "show":
        with open(os.environ.get("GITHUB_STEP_SUMMARY", os.devnull), "a") as handle:
            handle.write(table(found, _MOST_ROWS))
        print(table(found, len(found)))
    else:
        args.rows.write_text(json.dumps(found))


if __name__ == "__main__":
    main()
