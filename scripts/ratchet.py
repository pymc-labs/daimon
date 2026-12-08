"""The ratchet: new code against old code, measured from two commits and nothing else.

    uv run python scripts/ratchet.py --base REV [--moves MAP.json] [--quiet]

It compares committed HEAD with its merge base with REV (an uncommitted edit is not read),
reading only the Python files the change touches under `packages/`, `apps/`, `tests/` and
`qa/`. With no `--base` it says it checked nothing and exits 0. It exits 1 on a finding and
prints each as one line: the rule, `file:line`, what it measured and how to fix it.

A source file's functions and methods fail when a new one is over 80 lines, over the C901
limit (`[tool.ruff.lint.mccabe] max-complexity`) or over 6 parameters; when an old one at or
under a limit goes over it; or when an old one already over the length or complexity limit
grows in complexity at all or by more than 5 lines. `Any` in an annotation, `cast(` and
suppressions fail in a new definition, and in an old one that has more than at its base.
Per file: a new file over 800 lines fails, and so does a file with more loose dicts,
`anthropic` imports (outside `mux` and the two SDK-port files), string patches of
`daimon.*` or module-level `Any`, `cast(` and suppressions than its base. A test file
binds only the string patch count. New signatures, and the parameters a change adds,
follow the typed-id, closed-set and SDK-type rules; SDK types belong to mux, an adapter for
its own platform, and the named SDK-client ports. A new module directly in `daimon/core/`
needs a line in `scripts/core_module_allow.json`, and an id in `core/ids.py` never changes.
A definition the base has is measured against its base: paired in its own file (variants
of one name by identical code, then in order), or in another through a split's move map
(`scripts/codemods/moves/*.json`, keys `name` or `path::name`) or when it is gone from that
file. Files are decoded as their coding line says (PEP 263).

The measuring is in `_ratchet_measure.py`, the rules in `_ratchet_rules.py` and the
matching in `_ratchet_match.py`.
"""

from __future__ import annotations

import argparse
import json
import subprocess
import sys
from collections.abc import Iterable
from dataclasses import dataclass, field
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(Path(__file__).resolve().parent))
from _ratchet_match import measure  # noqa: E402
from _ratchet_measure import (  # noqa: E402
    RUFF_DEFAULT_COMPLEXITY,
    decode,
    definitions,
    is_rows,
    is_table,
    parsed,
)
from _ratchet_rules import (  # noqa: E402
    CORE_ALLOW,
    FILE_LIMIT,
    IDS_FILE,
    MOVES_DIR,
    SCOPE,
    SDK_CLIENT_PORTS,
    Context,
    Finding,
    ids_frozen,
    limits,
    new_core_modules,
    unparsed,
)

__all__ = [
    "FILE_LIMIT",
    "RUFF_DEFAULT_COMPLEXITY",
    "SDK_CLIENT_PORTS",
    "Context",
    "Finding",
    "check",
    "definitions",
    "ids_frozen",
    "limits",
    "main",
    "measure",
    "new_core_modules",
]

# --- the command ----------------------------------------------------------------------------


def _git(*args: str) -> str:
    return subprocess.run(
        ["git", *args], cwd=ROOT, check=True, capture_output=True, text=True
    ).stdout


def _blob(rev: str, path: str, *, check: bool = True) -> bytes | None:
    r = subprocess.run(["git", "show", f"{rev}:{path}"], cwd=ROOT, capture_output=True, check=check)
    return r.stdout if r.returncode == 0 else None


def _decoded(blob: bytes) -> str | SyntaxError:
    """A Python file's text, decoded as PEP 263 says, or why it does not decode."""
    try:
        return decode(blob)
    except SyntaxError as e:
        return e


def _text(rev: str, path: str) -> str | SyntaxError:
    return _decoded(_blob(rev, path) or b"")


def _show(rev: str, path: str) -> str | None:
    """A file's text at `rev`, or None when it is not there or does not decode."""
    blob = _blob(rev, path, check=False)
    text = _decoded(blob) if blob is not None else None
    return text if isinstance(text, str) else None


def merge_base(rev: str) -> str:
    r = subprocess.run(
        ["git", "merge-base", rev, "HEAD"], cwd=ROOT, capture_output=True, text=True, check=False
    )
    return r.stdout.strip() if r.returncode == 0 and r.stdout.strip() else rev


@dataclass(slots=True)
class Diff:
    """The base text of the Python files a change deletes or changes, the head text of
    those it adds or changes, the paths it adds, a finding for each head file that does not
    decode, and the head files whose base does not."""

    old: dict[str, str] = field(default_factory=lambda: {})
    new: dict[str, str] = field(default_factory=lambda: {})
    added: list[str] = field(default_factory=lambda: [])
    broken: list[Finding] = field(default_factory=lambda: [])
    no_base: list[str] = field(default_factory=lambda: [])


def changes(base: str, head: str) -> Diff:
    diff = Diff()
    for line in _git(
        "diff", "--no-renames", "--name-status", base, head, "--", *SCOPE
    ).splitlines():
        status, path = line.split("\t", 1)
        if not path.endswith(".py"):
            continue
        if status in ("D", "M"):
            was = _text(base, path)
            if isinstance(was, str):
                diff.old[path] = was
            else:
                diff.no_base.append(path)
        if status in ("A", "M"):
            now = _text(head, path)
            if isinstance(now, str):
                diff.new[path] = now
            else:
                diff.broken.append(unparsed(path, now))
        if status == "A":
            diff.added.append(path)
    return diff


def _json_map(text: str | None) -> dict[str, str]:
    data: object = json.loads(text) if text else {}
    return {k: str(v) for k, v in data.items()} if is_table(data) else {}


def moves(base: str, head: str, extra: Iterable[str]) -> dict[str, str]:
    """The move maps the change adds or edits under `scripts/codemods/moves/`, and any named."""
    out: dict[str, str] = {}
    for path in _git(
        "diff", "--name-only", "--diff-filter=AM", base, head, "--", MOVES_DIR
    ).split():
        if path.endswith(".json"):
            out |= _json_map(_show(head, path))
    for path in extra:
        out |= _json_map(Path(path).read_text())
    return out


def _allow(head: str) -> list[str]:
    text = _show(head, CORE_ALLOW)
    data: object = json.loads(text) if text else []
    return [str(x) for x in data] if is_rows(data) else []


def _port_trees(base: str, head: str) -> dict[str, dict[str, str]]:
    trees: dict[str, dict[str, str]] = {"base": {}, "head": {}}
    for ref in (r for methods in SDK_CLIENT_PORTS.values() for r in methods.values()):
        path = ref.partition("::")[0]
        for side, rev in (("base", base), ("head", head)):
            text = _show(rev, path)
            if text is not None:
                trees[side][path] = text
    return trees


def check(
    base: str, head: str = "HEAD", extra_moves: Iterable[str] = ()
) -> tuple[list[Finding], str, list[str]]:
    """Every finding of the change from `base` to `head`, a one-line summary, and notes on
    what could not be compared."""
    diff = changes(base, head)
    notes: list[str] = []
    head_ids, base_ids = _show(head, IDS_FILE), _show(base, IDS_FILE)
    ctx = Context(limits(), ids=head_ids, trees=_port_trees(base, head))
    found, judged = measure(
        diff.old, diff.new, moves(base, head, extra_moves), context=ctx, no_base=diff.no_base
    )
    findings = diff.broken + found
    if base_ids != head_ids:
        if isinstance(parsed(base_ids or ""), SyntaxError):
            notes.append("the ids file at the base does not parse, so no id was compared with it")
        findings += ids_frozen(base_ids or "", head_ids or "")
    findings += new_core_modules(diff.added, _allow(head))
    kept = sum(1 for v in judged.values() if v != "new")
    summary = (
        f"ratchet against {base[:12]}: {len(diff.old)} base files, {len(diff.new)} head files; "
        f"{kept} definitions kept or moved, {len(judged) - kept} new; {len(findings)} findings"
    )
    return findings, summary, notes


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=(__doc__ or "").splitlines()[0])
    ap.add_argument("--base", default="", help="compare HEAD with its merge base with this")
    ap.add_argument("--moves", action="append", default=[], help="another move map to read")
    ap.add_argument("--quiet", action="store_true", help="print only the findings")
    a = ap.parse_args(argv)
    rev: str = a.base
    if not rev:
        print("ratchet: no --base given, so nothing was checked")
        return 0
    findings, summary, notes = check(merge_base(rev), "HEAD", list[str](a.moves))
    for note in notes:
        print(f"ratchet: {note}", file=sys.stderr)
    if not a.quiet:
        print(summary)
    for f in findings:
        print(f)
    return 1 if findings else 0


if __name__ == "__main__":
    sys.exit(main())
