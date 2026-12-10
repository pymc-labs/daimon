#!/usr/bin/env python3
"""Write each area's guide and the code map from architecture.toml.

    generate_architecture.py          write every AGENTS.md, its CLAUDE.md link, and
                                      docs/code-map.md
    generate_architecture.py --check  write nothing; fail when a guide or link differs

`architecture.toml` at the repository root lists the areas of the code (folder, purpose,
layer, public API, test seam, glossary terms, own rules, where to start a change) and the
glossary. Each area's folder gets a generated `AGENTS.md` and a `CLAUDE.md` beside it that
is a relative link to it; both are committed. `docs/code-map.md` holds the "where does
this go" table, where to start a change and the glossary; the docs workflow and the image
build it, and it is never committed. The repo root is not an area: its `CLAUDE.md` is
hand-written and never touched here. Links and line endings are the same on every OS.

It also fails a subpackage directly in `daimon/core/` that no entry names, an entry whose
folder does not exist, a `start_at` file that does not exist or is a test (the image builds
the guides, and `.dockerignore` leaves the tests out), and a `terms` key the glossary lacks.
It prints one line per finding (the rule, `file:line`, the fix) and exits 1 on any, 0 when
clean. Stdlib only.
"""

from __future__ import annotations

import argparse
import os
import re
import sys
import tomllib
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from pathlib import Path, PurePosixPath
from typing import TypeGuard

# The siblings below import the same way run as a script or loaded by a test.
sys.path.insert(0, str(Path(__file__).resolve().parent))
from _knowledge import web_only

ROOT = Path(__file__).resolve().parent.parent
SOURCE = "architecture.toml"
GUIDE = "AGENTS.md"
LINK = "CLAUDE.md"
PAGE = "docs/code-map.md"
RULES_RECORD = "decisions/0001-rules-for-new-code.md"
BLOB = "https://github.com/pymc-labs/daimon/blob/main"
CORE = "packages/core/daimon/core"
#: The packages whose import order was measured; `layer` is documentation only.
LAYERS = ("extend", "identity", "reading_switch", "policy")
#: The web app's area: its row is shown only where the web app is on (scripts/_knowledge.py).
WEB_AREA = "daimon.adapters.web"
MARK = "<!-- Generated from architecture.toml by scripts/generate_architecture.py. Do not edit. -->"
RUN = "uv run python scripts/generate_architecture.py"
_AREA_FIELDS = {"path", "purpose", "layer", "api", "seam", "terms", "rules", "start_at"}
_TERM_FIELDS = {"code", "text", "note", "avoid"}
_LIST_FIELDS = {"terms", "rules", "avoid"}
_HEADER = re.compile(r'^\[\s*(area|glossary)\s*\.\s*"?([^"\]]+?)"?\s*\]\s*(?:#.*)?$')


@dataclass(frozen=True, slots=True)
class Finding:
    """One problem: the rule, where, what is wrong and how to fix it."""

    rule: str
    path: str
    line: int
    what: str
    fix: str

    def __str__(self) -> str:
        return f"{self.rule}, {self.path}:{self.line}, {self.what}. Fix: {self.fix}"


@dataclass(frozen=True, slots=True)
class Term:
    """A glossary term: its one name in code, its word for a person (if any), and a note."""

    key: str
    code: str
    text: str
    note: str
    avoid: tuple[str, ...]


@dataclass(frozen=True, slots=True)
class Start:
    """Where to start a change: the job, and its files from the repo root."""

    change: str
    files: tuple[str, ...]


@dataclass(frozen=True, slots=True)
class Area:
    key: str
    path: str
    purpose: str
    line: int
    layer: str = ""
    api: str = ""
    seam: str = ""
    terms: tuple[str, ...] = ()
    rules: tuple[str, ...] = ()
    start_at: tuple[Start, ...] = ()


@dataclass(frozen=True, slots=True)
class Architecture:
    """The parsed file, areas in folder order, and what was wrong with it."""

    areas: tuple[Area, ...]
    glossary: tuple[Term, ...]
    findings: tuple[Finding, ...]
    #: False when the file is missing or does not parse: nothing in it can be checked.
    parsed: bool = True


# --- reading ----------------------------------------------------------------------------


def _is_table(value: object) -> TypeGuard[Mapping[str, object]]:
    return isinstance(value, dict)


def _is_list(value: object) -> TypeGuard[list[object]]:
    return isinstance(value, list)


def _strings(value: object) -> tuple[str, ...] | None:
    if not _is_list(value):
        return None
    items = tuple(item for item in value if isinstance(item, str))
    return items if len(items) == len(value) else None


def _header_lines(text: str) -> dict[tuple[str, str], int]:
    """The line each `[area."key"]` and `[glossary.key]` table starts on."""
    found: dict[tuple[str, str], int] = {}
    for number, line in enumerate(text.splitlines(), 1):
        if match := _HEADER.match(line.strip()):
            found.setdefault((match[1], match[2]), number)
    return found


def _starts(value: object) -> tuple[Start, ...] | None:
    """`start_at`: a list of `{ change = "...", files = ["..."] }`; None when malformed."""
    if not _is_list(value):
        return None
    starts: list[Start] = []
    for item in value:
        if not _is_table(item) or set(item) != {"change", "files"}:
            return None
        change, files = item["change"], _strings(item["files"])
        if not (isinstance(change, str) and change and files):
            return None
        starts.append(Start(change, files))
    return tuple(starts)


def _field_problems(table: Mapping[str, object], fields: set[str]) -> list[str]:
    problems = [f"unknown field `{name}`" for name in sorted(set(table) - fields)]
    for name in sorted(fields & set(table)):
        value = table[name]
        if name == "start_at":
            if _starts(value) is None:
                problems.append('`start_at` is not a list of { change = "...", files = [...] }')
        elif name in _LIST_FIELDS and _strings(value) is None:
            problems.append(f"`{name}` is not a list of strings")
        elif name not in _LIST_FIELDS and not (isinstance(value, str) and value):
            problems.append(f"`{name}` is not a non-empty string")
    return problems


def _text_field(table: Mapping[str, object], name: str) -> str:
    value = table.get(name, "")
    return value if isinstance(value, str) else ""


def _list_field(table: Mapping[str, object], name: str) -> tuple[str, ...]:
    return _strings(table.get(name, [])) or ()


def _bad_entry(what: str, line: int) -> Finding:
    return Finding("architecture entry", SOURCE, line, what, f"correct it in {SOURCE}")


def _area(key: str, table: object, line: int) -> tuple[Area | None, list[Finding]]:
    if not _is_table(table):
        return None, [_bad_entry(f'[area."{key}"] is not a table', line)]
    problems = _field_problems(table, _AREA_FIELDS)
    problems += [f"needs `{name}`" for name in ("path", "purpose") if name not in table]
    layer = _text_field(table, "layer")
    if layer and layer not in LAYERS:
        problems.append(f"layer `{layer}` is not one of {', '.join(LAYERS)}")
    if problems:
        return None, [_bad_entry(f'[area."{key}"]: {problem}', line) for problem in problems]
    area = Area(
        key=key,
        path=_text_field(table, "path").rstrip("/"),
        purpose=_text_field(table, "purpose"),
        line=line,
        layer=layer,
        api=_text_field(table, "api"),
        seam=_text_field(table, "seam"),
        terms=_list_field(table, "terms"),
        rules=_list_field(table, "rules"),
        start_at=_starts(table.get("start_at", [])) or (),
    )
    return area, []


def _term(key: str, table: object, line: int) -> tuple[Term | None, list[Finding]]:
    if not _is_table(table):
        return None, [_bad_entry(f"[glossary.{key}] is not a table", line)]
    problems = _field_problems(table, _TERM_FIELDS)
    problems += ["needs `code`"] if "code" not in table else []
    if "text" not in table and "note" not in table:
        problems.append("needs `text`, or a `note` saying what a person reads instead")
    if problems:
        return None, [_bad_entry(f"[glossary.{key}]: {problem}", line) for problem in problems]
    code, text, note = (_text_field(table, name) for name in ("code", "text", "note"))
    return Term(key, code, text, note, _list_field(table, "avoid")), []


def _tables(data: Mapping[str, object], name: str) -> Mapping[str, object]:
    value = data.get(name, {})
    return value if _is_table(value) else {}


def read(root: Path) -> Architecture:
    """Parse `architecture.toml`; a malformed file or entry is a finding, not an error."""
    path = root / SOURCE
    if not path.is_file():
        return Architecture((), (), (_bad_entry(f"{SOURCE} is missing", 1),), parsed=False)
    text = path.read_text(encoding="utf-8")
    try:
        data: object = tomllib.loads(text)
    except tomllib.TOMLDecodeError as error:
        return Architecture((), (), (_bad_entry(f"not valid TOML: {error}", 1),), parsed=False)
    if not _is_table(data):
        return Architecture((), (), (_bad_entry("not a table", 1),), parsed=False)
    lines = _header_lines(text)
    unknown = sorted(set(data) - {"area", "glossary"})
    findings = [_bad_entry(f"unknown top-level table `{name}`", 1) for name in unknown]
    areas: list[Area] = []
    for key, table in _tables(data, "area").items():
        area, problems = _area(key, table, lines.get(("area", key), 1))
        findings += problems
        areas += [area] if area else []
    terms: list[Term] = []
    for key, table in _tables(data, "glossary").items():
        term, problems = _term(key, table, lines.get(("glossary", key), 1))
        findings += problems
        terms += [term] if term else []
    ordered = tuple(sorted(areas, key=lambda area: area.path))
    return Architecture(ordered, tuple(terms), tuple(findings))


# --- checking the file against the tree --------------------------------------------------


def _area_findings(root: Path, area: Area, glossary: set[str]) -> list[Finding]:
    found: list[Finding] = []
    folder = root / area.path
    if not folder.is_dir():
        what = f'[area."{area.key}"] names `{area.path}`, which does not exist'
        found.append(Finding("area path", SOURCE, area.line, what, "correct `path` or remove it"))
    elif not area.path.endswith(area.key.replace(".", "/")):
        what = f'[area."{area.key}"] is keyed by a module that `{area.path}` does not hold'
        fix = "key the entry by the folder's dotted module name"
        found.append(Finding("area path", SOURCE, area.line, what, fix))
    for term in area.terms:
        if term not in glossary:
            what = f'[area."{area.key}"] owns the term `{term}`, which the glossary lacks'
            fix = f"add [glossary.{term}] or remove it from `terms`"
            found.append(Finding("glossary term", SOURCE, area.line, what, fix))
    for name in (name for start in area.start_at for name in start.files):
        if not (root / name).is_file():
            what = f'[area."{area.key}"] starts a change at `{name}`, which does not exist'
            fix = "correct the path in `start_at`, from the repo root"
            found.append(Finding("start file", SOURCE, area.line, what, fix))
        elif "tests" in Path(name).parts:
            what = f'[area."{area.key}"] starts a change at `{name}`, a test the image leaves out'
            fix = "start at the code it tests: the image builds the guides and holds no tests"
            found.append(Finding("start file", SOURCE, area.line, what, fix))
    return found


def _core_findings(root: Path, keys: set[str]) -> list[Finding]:
    """Each subpackage directly in `daimon/core/` needs an entry."""
    found: list[Finding] = []
    for init in sorted((root / CORE).glob("*/__init__.py")):
        key = "daimon.core." + init.parent.name
        if key not in keys:
            where = init.relative_to(root).as_posix()
            what = f"`{key}` is a subpackage of core that no area names"
            fix = f'add [area."{key}"] with its path and purpose to {SOURCE}'
            found.append(Finding("unlisted area", where, 1, what, fix))
    return found


def validate(root: Path, architecture: Architecture) -> list[Finding]:
    """What is wrong with the file, its entries' folders and core's subpackages."""
    glossary = {term.key for term in architecture.glossary}
    found = list(architecture.findings)
    for area in architecture.areas:
        found += _area_findings(root, area, glossary)
    if architecture.parsed:
        found += _core_findings(root, {area.key for area in architecture.areas})
    return found


# --- rendering ----------------------------------------------------------------------------


def _code(value: str) -> str:
    return f"`{value}`" if value else "none"


def _plain(value: str) -> str:
    """Text for a table cell: `<platform>` would read as an HTML tag."""
    return value.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")


def _avoid(term: Term) -> str:
    return ", ".join(f"`{name}`" for name in term.avoid) or "none"


def _glossary_rows(terms: Iterable[Term]) -> list[str]:
    rows = [
        "| Concept | In code | In text a person reads | Note | Not in new code |",
        "| --- | --- | --- | --- | --- |",
    ]
    for term in terms:
        concept, text = term.key.replace("_", " "), _plain(term.text) or "none"
        rows.append(f"| {concept} | `{term.code}` | {text} | {term.note} | {_avoid(term)} |")
    return rows


def _files(start: Start) -> str:
    return ", ".join(f"`{name}`" for name in start.files)


def _children(area: Area, areas: Iterable[Area]) -> list[Area]:
    return [other for other in areas if other.key.startswith(area.key + ".")]


def relative_link(target: str, folder: str) -> str:
    """`target`, a path from the repo root, as a link from `folder`: always `/`, on any OS."""
    return "../" * len(PurePosixPath(folder).parts) + target


def render_guide(area: Area, architecture: Architecture) -> str:
    """The `AGENTS.md` for one area."""
    record = relative_link(RULES_RECORD, area.path)
    source = relative_link(SOURCE, area.path)
    owned = [term for term in architecture.glossary if term.key in area.terms]
    lines = [
        MARK,
        "",
        f"# {area.key}",
        "",
        area.purpose,
        "",
        "| | |",
        "| --- | --- |",
        f"| Folder | `{area.path}/` |",
        f"| Public API | {_code(area.api)} |",
        f"| Test seam | {_code(area.seam)} |",
        f"| Layer | {_code(area.layer)} |",
        f"| Glossary terms | {', '.join(f'`{t.key}`' for t in owned) or 'none'} |",
        "",
    ]
    if area.start_at:
        lines += ["## Where to start a change", ""]
        lines += [f"- {start.change}: {_files(start)}" for start in area.start_at]
        lines += [""]
    lines += [
        "## Rules",
        "",
        *(f"- {rule}" for rule in area.rules),
        f"- Follow the [rules for new code]({record}): where a file goes, imports, ids, "
        "closed sets, shapes, SDK types, typing, errors, size and tests.",
        f"- Use one name per concept, the one in the glossary in [{SOURCE}]({source}).",
    ]
    if owned:
        lines += ["", "## Glossary terms", "", *_glossary_rows(owned)]
    if children := _children(area, architecture.areas):
        lines += ["", "## Areas inside this one", ""]
        lines += [f"- `{c.key}` (`{c.path}/`): {c.purpose}" for c in children]
    lines += [
        "",
        "## This file",
        "",
        f"Generated from `{SOURCE}` by `scripts/generate_architecture.py`; `{LINK}` beside it",
        f"is a link to it. To change it, edit the area's entry in `{SOURCE}` and run `{RUN}`.",
    ]
    return "\n".join(lines) + "\n"


_PAGE_INTRO = f"""# Code map

Where each part of Daimon's code lives, what it owns, and the one name the code uses for
each concept. This page is built from [`{SOURCE}`]({BLOB}/{SOURCE}), which also writes a
guide, `{GUIDE}`, into each area's folder for the people and coding agents who work there.

## Where does this go

Put a new file in the area that owns its job. If no area fits, add one to `{SOURCE}` in
the same change; a subpackage of `daimon.core` with no entry fails the check. The
[rules for new code]({BLOB}/{RULES_RECORD}) cover the rest.
"""

_START_INTRO = """## Where to start a change

The files to open first for a common change, from the repo root.
"""

_GLOSSARY_INTRO = """## Glossary

One concept, one name. Code uses the name in the second column, and text a person reads
uses the third; where that says none, the note says what a person reads instead. New code
does not use the names in the last column for that concept.
"""


def _area_rows(areas: Iterable[Area]) -> list[str]:
    rows = ["| Area | Folder | Owns |", "| --- | --- | --- |"]
    rows += [f"| `{area.key}` | `{area.path}/` | {area.purpose} |" for area in areas]
    return rows


def _start_rows(areas: Iterable[Area]) -> list[str]:
    rows = [
        f"| {start.change} | {_files(start)} | `{area.key}` |"
        for area in areas
        for start in area.start_at
    ]
    return ["| To change | Start at | Area |", "| --- | --- | --- |", *rows] if rows else []


def _web_split(rows: list[str]) -> list[str]:
    return [*web_only(["", *rows, ""]), ""] if rows else []


def code_map(architecture: Architecture) -> str:
    """The `docs/code-map.md` page: the area table, where to start a change, the glossary."""
    shared = [area for area in architecture.areas if area.key != WEB_AREA]
    web = [area for area in architecture.areas if area.key == WEB_AREA]
    parts = [_PAGE_INTRO, *_area_rows(shared), "", *_web_split(_area_rows(web) if web else [])]
    if any(area.start_at for area in architecture.areas):
        parts += [_START_INTRO, *_start_rows(shared), "", *_web_split(_start_rows(web))]
    parts += [_GLOSSARY_INTRO, *_glossary_rows(architecture.glossary)]
    return "\n".join(parts) + "\n"


def render_code_map() -> str:
    """The code map from this repository's `architecture.toml`."""
    return code_map(read(ROOT))


# --- writing and comparing ---------------------------------------------------------------


def _guides(root: Path, architecture: Architecture) -> dict[Path, str]:
    return {
        root / area.path / GUIDE: render_guide(area, architecture)
        for area in architecture.areas
        if (root / area.path).is_dir()
    }


def _is_ours(path: Path) -> bool:
    with path.open(encoding="utf-8") as handle:
        return handle.readline().rstrip("\n") == MARK


def _orphans(root: Path, guides: Mapping[Path, str]) -> list[Path]:
    """Generated guides left in a folder that is no longer an area."""
    found = [p for top in ("packages", "apps") for p in (root / top).rglob(GUIDE)]
    return sorted(p for p in found if p not in guides and p.is_file() and _is_ours(p))


def _is_link(path: Path) -> bool:
    return path.is_symlink() and os.readlink(path) == GUIDE


def compare(root: Path, architecture: Architecture, *, orphans: bool = True) -> list[Finding]:
    """Each guide or link that differs from what `write` would leave.

    Orphans are named only for a sound file: a mistyped `path` would otherwise call its
    area's own guide an orphan that `write`, which refuses a broken file, cannot remove.
    """
    found: list[Finding] = []
    guides = _guides(root, architecture)
    for guide, text in guides.items():
        where = guide.relative_to(root).as_posix()
        if not guide.is_file():
            found.append(Finding("missing guide", where, 1, "the area has no guide", f"run {RUN}"))
        elif guide.read_text(encoding="utf-8") != text:
            what = f"differs from {SOURCE}; it is generated"
            found.append(Finding("stale guide", where, 1, what, f"edit {SOURCE}, then run {RUN}"))
        link = guide.with_name(LINK)
        if not _is_link(link):
            what = f"is not a link to {GUIDE}"
            fix = f"run {RUN}, which replaces it with the link"
            found.append(Finding("guide link", link.relative_to(root).as_posix(), 1, what, fix))
    for orphan in _orphans(root, guides) if orphans else []:
        what = "a generated guide in a folder no area names"
        fix = f"run {RUN}, which removes it"
        found.append(Finding("orphan guide", orphan.relative_to(root).as_posix(), 1, what, fix))
    return found


def _write_if_changed(path: Path, text: str) -> None:
    if not path.is_file() or path.read_text(encoding="utf-8") != text:
        path.write_text(text, encoding="utf-8", newline="\n")


def write(root: Path, architecture: Architecture) -> None:
    """Write every guide and link, remove orphaned guides, and build the code map."""
    guides = _guides(root, architecture)
    for guide, text in guides.items():
        _write_if_changed(guide, text)
        link = guide.with_name(LINK)
        if not _is_link(link):
            link.unlink(missing_ok=True)
            link.symlink_to(GUIDE)
    for orphan in _orphans(root, guides):
        if _is_link(orphan.with_name(LINK)):
            orphan.with_name(LINK).unlink()
        orphan.unlink()
    (root / PAGE).parent.mkdir(parents=True, exist_ok=True)
    _write_if_changed(root / PAGE, code_map(architecture))


def run(root: Path, *, check: bool) -> list[Finding]:
    """The findings for `root`; without `check`, also write when the file is sound."""
    architecture = read(root)
    findings = validate(root, architecture)
    if check:
        return findings + compare(root, architecture, orphans=not findings)
    if not findings:
        write(root, architecture)
    return findings


class _Options(argparse.Namespace):
    check: bool = False


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=(__doc__ or "").splitlines()[0])
    parser.add_argument(
        "--check", action="store_true", help="write nothing; fail when a guide or link differs"
    )
    options = parser.parse_args(argv, namespace=_Options())
    findings = run(ROOT, check=options.check)
    for finding in findings:
        print(finding)
    return 1 if findings else 0


if __name__ == "__main__":
    raise SystemExit(main())
