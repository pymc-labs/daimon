"""The `conventions` CI job: fail on any breach of the delivery-flow rules.

Checks the pull request's merge result against its base (CLAUDE.md "Changelog",
"Migrations", "Documentation"; CONTRIBUTING.md). Every failure says what broke,
why the rule exists, how to fix it and which section to read on latest main.
The fragment, chain and marker checks are the existing scripts, run as they are.
stdlib-only. Run: python3 scripts/check_conventions.py [--base REF | --staged]
"""

from __future__ import annotations

import argparse
import ast
import os
import re
import subprocess
import sys
import tomllib
from collections import Counter
from dataclasses import dataclass
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
_BLOB = "https://github.com/pymc-labs/daimon/blob/main"
VERSIONS = "packages/core/alembic/versions/"
HEAD_FILE = "packages/core/alembic/head.txt"
_FRAGMENT = re.compile(r"^changes/(?!README\.md$)[^/]+\.md$")
_REVISION = re.compile(r"^(\d+[a-z]?|[0-9a-f]{12})_[^/]*\.py$")
GENERATED = (
    "docs/configuration.md",
    "docs/features.md",
    "docs/mcp-tools.md",
    "docs/llms.txt",
)


@dataclass(frozen=True)
class Rule:
    what: str
    why: str
    fix: str
    read: str  # "CLAUDE.md" or "CONTRIBUTING.md", then the section

    def text(self, detail: str = "") -> str:
        doc, _, section = self.read.partition(" ")
        slug = section.strip('"').lower().replace(" ", "-")
        head = f"{self.what} ({detail})" if detail else self.what
        return (
            f"{head}\nWhy: {self.why}\nFix: {self.fix}\n"
            f"Read: {doc} section {section} on latest main: {_BLOB}/{doc}#{slug}"
        )


RULES = {
    "changelog-edit": Rule(
        "CHANGELOG.md is edited directly.",
        "two branches that both added a line there conflicted on every merge.",
        "restore it (git checkout <base> -- CHANGELOG.md) and put the entry in "
        "changes/<topic>.md as one '- **Bold lead.**' paragraph; only "
        "`scripts/changelog.py fold` edits CHANGELOG.md, deleting the fragments it folds.",
        'CLAUDE.md "Changelog"',
    ),
    "generated-page": Rule(
        "A generated docs page is committed.",
        "the docs workflow builds it from the code, so a committed copy goes stale "
        "and conflicts between branches.",
        "git rm --cached {path}; it is gitignored. Change the setting description, "
        "tool docstring or feature registry instead.",
        'CLAUDE.md "Documentation"',
    ),
    "snapshot-ambr": Rule(
        "An .ambr snapshot is committed under the MCP tests.",
        "each MCP tool schema is its own JSON file under __snapshots__/ so two changes "
        "to different tools never conflict; one shared .ambr conflicted on every merge.",
        "git rm {path}, then regenerate: uv run pytest "
        "packages/adapters/mcp/tests/test_tool_schema_snapshot.py --snapshot-update "
        "(without -n auto) and commit the JSON files.",
        'CONTRIBUTING.md "Quality gates"',
    ),
    "orm-contract": Rule(
        "pyproject.toml lists the ORM import-linter contract again.",
        "the enumerated source_modules list conflicted whenever two branches added a "
        "core module; the rule is derived from the import graph instead.",
        "delete the contract (forbidden_modules daimon.core._models) from pyproject.toml; "
        "packages/core/tests/test_orm_import_contract.py enforces it with no list to edit.",
        'CONTRIBUTING.md "Repo tour"',
    ),
    "agent-creation-lock": Rule(
        "An agent create or copy takes its own name lock.",
        "a caller can bypass the shared transaction or leave an unfinished provider agent.",
        "use agent_lifecycle.agent_creation and the records bound to its transaction.",
        'CLAUDE.md "One rule, every path"',
    ),
    "migration-edit": Rule(
        "A migration that is on the base branch is edited, renamed or deleted.",
        "deployed databases already ran it, so changing it makes the chain diverge from "
        "what production applied.",
        "restore it (git checkout <base> -- {path}); fix forward with a new migration "
        "and run scripts/rechain_migrations.py.",
        'CLAUDE.md "Migrations"',
    ),
    "changelog-fragment": Rule(
        "A changelog fragment in changes/ is malformed.",
        "`scripts/changelog.py fold` splices fragments into CHANGELOG.md verbatim, so a "
        "malformed one corrupts the release notes.",
        "make it one '- **Bold lead.**' paragraph, no blank lines, wrapped lines "
        "indented two spaces, ending in a newline; re-run: python3 scripts/changelog.py check",
        'CLAUDE.md "Changelog"',
    ),
    "migration-chain": Rule(
        "The migration chain or head.txt is stale or broken.",
        "migrations form one linear chain and head.txt names its head, so two branches "
        "that add one conflict in git instead of breaking main at deploy.",
        "merge main, run scripts/rechain_migrations.py (add --base upstream/main from a "
        "fork) and commit the result; if head.txt conflicts take main's copy, finish the "
        "merge, then run it.",
        'CLAUDE.md "Migrations"',
    ),
    "migration-markers": Rule(
        "A migration misdeclares its 'downgrade:' or 'schema:' marker.",
        "the markers say whether a deploy can roll back and whether old and new code "
        "both run on the schema (expand) or it must keep what the previous release uses "
        "(contract).",
        "set both docstring lines to the true value (alembic writes TODO-declare "
        "placeholders); re-run: python3 scripts/lint_migrations.py",
        'CLAUDE.md "Migrations"',
    ),
}

SCRIPTS = (
    ("changelog-fragment", ["scripts/changelog.py", "check"], "changes"),
    ("migration-chain", ["scripts/rechain_migrations.py", "--check"], HEAD_FILE),
    ("migration-markers", ["scripts/lint_migrations.py"], VERSIONS.rstrip("/")),
)


@dataclass(frozen=True)
class Violation:
    rule: str
    file: str
    detail: str = ""
    output: str = ""

    def message(self) -> str:
        path = self.file
        text = RULES[self.rule].text(self.detail).replace("{path}", path)
        return f"{text}\nOutput:\n{self.output}" if self.output else text


def _git(*args: str, root: Path) -> str:
    done = subprocess.run(["git", "-C", str(root), *args], capture_output=True, text=True)
    if done.returncode:
        sys.exit(f"git {' '.join(args)}: {done.stderr.strip()}")
    return done.stdout


def diff_args(root: Path, base: str | None, staged: bool) -> list[str] | None:
    """The `git diff` arguments for the change being checked; None when it is not checkable."""
    if staged:
        # The index of a merge in progress holds main's own commits, fold included.
        merging = subprocess.run(
            ["git", "-C", str(root), "rev-parse", "-q", "--verify", "MERGE_HEAD"],
            capture_output=True,
        )
        return None if merging.returncode == 0 else ["diff", "--cached"]
    return ["diff", base, "HEAD"] if base else None


def changed(root: Path, args: list[str] | None) -> list[tuple[str, str]]:
    """(status, path) per file the change touches; renames count as delete + add."""
    if args is None:
        return []
    out = _git(*args, "--name-status", "--no-renames", root=root)
    return [(line[0], line[2:]) for line in out.splitlines() if line]


def _fold_stray(root: Path, args: list[str], files: list[tuple[str, str]]) -> str | None:
    """The first line added to CHANGELOG.md that no deleted fragment holds, else None.

    `changelog.py fold` writes fragment text and nothing else, so a fold adds exactly
    the lines of the fragments it deletes.
    """
    before = "HEAD" if args[-1] == "--cached" else args[1]
    allowed: Counter[str] = Counter()
    for status, path in files:
        if status == "D" and _FRAGMENT.match(path):
            allowed.update(_git("show", f"{before}:{path}", root=root).splitlines())
    patch = _git(*args, "-U0", "--", "CHANGELOG.md", root=root)
    for line in patch.splitlines():
        if line.startswith("+") and not line.startswith("+++") and line[1:].strip():
            if allowed[line[1:]] <= 0:
                return line[1:]
            allowed[line[1:]] -= 1
    return None


def _cuts_release(root: Path, args: list[str]) -> bool:
    """Whether the change sets a new version in the root pyproject.toml.

    A release cut names its section and writes its upgrade notes in CHANGELOG.md by
    hand, so it is the one change the fold rule does not bind.
    """
    patch = _git(*args, "-U0", "--", "pyproject.toml", root=root)
    return any(line.startswith('+version = "') for line in patch.splitlines())


def check_diff(root: Path, args: list[str] | None) -> list[Violation]:
    files = changed(root, args)
    found: list[Violation] = []
    paths = {p for _, p in files}
    if args is not None and "CHANGELOG.md" in paths and not _cuts_release(root, args):
        stray = _fold_stray(root, args, files)
        if stray is not None:
            found.append(
                Violation("changelog-edit", "CHANGELOG.md", detail=f"added: {stray[:60]!r}")
            )
    if (
        args is not None and args[-1] != "--cached"
    ):  # a staged edit may be to a migration this branch added
        found += [
            Violation("migration-edit", p)
            for s, p in files
            if s in "MD" and p.startswith(VERSIONS) and _REVISION.match(p[len(VERSIONS) :])
        ]
    return found


_CORE = "packages/core/daimon/core/"
_AGENT_CREATES = {
    "copy_agent",
    "create_agent",
    "create_blank_agent",
    "create_owned_agent",
    "create_owned_record",
    "create_user_agent",
    "fork_agent",
    "fork_host_agent",
    "reconcile_agent",
}
_PYTHON_SCOPES = (ast.Module, ast.ClassDef, ast.FunctionDef, ast.AsyncFunctionDef, ast.Lambda)


def _scope_calls(node: ast.AST) -> list[ast.Call]:
    calls: list[ast.Call] = []
    for child in ast.iter_child_nodes(node):
        if isinstance(child, _PYTHON_SCOPES):
            continue
        if isinstance(child, ast.Call):
            calls.append(child)
        calls.extend(_scope_calls(child))
    return calls


def _call_name(call: ast.Call, aliases: dict[str, str]) -> str:
    target = call.func
    if isinstance(target, ast.Name):
        return aliases.get(target.id, target.id)
    if isinstance(target, ast.Attribute):
        if (
            target.attr == "create"
            and isinstance(target.value, (ast.Name, ast.Attribute))
            and (target.value.id if isinstance(target.value, ast.Name) else target.value.attr)
            == "agents"
        ):
            return "create_agent"
        return target.attr
    return ""


def _check_agent_creation(root: Path, tracked: list[str]) -> list[Violation]:
    found: list[Violation] = []
    for path in tracked:
        if not path.endswith(".py") or path == _CORE + "agent_lifecycle.py":
            continue
        file = root / path
        if not file.is_file():
            continue
        source = file.read_bytes()
        if b"agent_name_lock" not in source:
            continue
        tree = ast.parse(source, filename=path)
        aliases = {
            alias.asname: alias.name
            for node in ast.walk(tree)
            if isinstance(node, ast.ImportFrom)
            for alias in node.names
            if alias.asname and alias.name in _AGENT_CREATES | {"agent_name_lock"}
        }
        for node in ast.walk(tree):
            if not isinstance(node, _PYTHON_SCOPES):
                continue
            # Conversion resumes by ID after rows move. Generic cleanup could
            # archive the replacement that owns those rows.
            if (
                path == _CORE + "agent_convert.py"
                and isinstance(node, ast.AsyncFunctionDef)
                and node.name in {"convert_agent_to_anthropic", "convert_agent_to_daimon"}
            ):
                continue
            names = {_call_name(call, aliases): call.lineno for call in _scope_calls(node)}
            if "agent_name_lock" in names and names.keys() & _AGENT_CREATES:
                found.append(
                    Violation("agent-creation-lock", path, f"line {names['agent_name_lock']}")
                )
    return found


def check_tree(root: Path) -> list[Violation]:
    tracked = _git("ls-files", root=root).splitlines()
    found = [Violation("generated-page", p) for p in tracked if p in GENERATED]
    found += [
        Violation("snapshot-ambr", p)
        for p in tracked
        if p.startswith("packages/adapters/mcp/") and p.endswith(".ambr")
    ]
    config = tomllib.loads((root / "pyproject.toml").read_text())
    contracts = config.get("tool", {}).get("importlinter", {}).get("contracts", [])
    found += [
        Violation("orm-contract", "pyproject.toml", detail=f"contract {c.get('name')!r}")
        for c in contracts
        if "daimon.core._models" in c.get("forbidden_modules", [])
    ]
    return found + _check_agent_creation(root, tracked)


def _locate(root: Path, output: str, default: str) -> str:
    """The first file the script's output names, else `default`."""
    for line in output.splitlines():
        name = re.split(r":\d+:|: ", line, maxsplit=1)[0].strip()
        for candidate in (name, VERSIONS + name):
            if name and (root / candidate).is_file():
                return candidate
    return default


def check_scripts(root: Path) -> list[Violation]:
    found: list[Violation] = []
    for rule, command, default in SCRIPTS:
        done = subprocess.run([sys.executable, *command], cwd=root, capture_output=True, text=True)
        if done.returncode:
            output = "\n".join((done.stdout + done.stderr).strip().splitlines()[:40])
            found.append(Violation(rule, _locate(root, output, default), output=output))
    return found


def _escape(text: str, *, prop: bool = False) -> str:
    text = text.replace("%", "%25").replace("\r", "%0D").replace("\n", "%0A")
    return text.replace(":", "%3A").replace(",", "%2C") if prop else text


def report(violations: list[Violation]) -> None:
    actions = os.environ.get("GITHUB_ACTIONS") == "true"
    for v in violations:
        if actions:
            title = _escape(f"conventions: {v.rule}", prop=True)
            print(
                f"::error file={_escape(v.file, prop=True)},title={title}::{_escape(v.message())}"
            )
        else:
            print(f"error: {v.file}: {v.message()}\n", file=sys.stderr)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=(__doc__ or "").split("\n\n")[0])
    where = parser.add_mutually_exclusive_group()
    where.add_argument(
        "--base", help="ref the change is measured against (CI: HEAD^1 of the merge ref)"
    )
    where.add_argument(
        "--staged", action="store_true", help="measure the staged change (pre-commit)"
    )
    args = parser.parse_args(argv)
    violations = [
        *check_diff(ROOT, diff_args(ROOT, args.base, args.staged)),
        *check_tree(ROOT),
        *check_scripts(ROOT),
    ]
    report(violations)
    if violations:
        print(
            f"conventions: {len(violations)} violation(s); read each message and its section.",
            file=sys.stderr,
        )
    return 1 if violations else 0


if __name__ == "__main__":
    sys.exit(main())
