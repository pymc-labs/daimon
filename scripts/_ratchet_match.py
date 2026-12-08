"""Which base definition each head definition is measured against (`scripts/ratchet.py`).

A head definition is paired in its own file first: among the variants of one name and kind,
identical code pairs first and the rest in order of appearance, and an unpaired head variant
is new code. Then a move map (`{new qualified name or path::name: base qualified name or
path::name}`) names its base in another file; an unqualified entry that could mean several
head definitions is a finding, applied to none. Then a definition gone from its base file at
the head, a real move, is found by name; anything else is new code.

A definition moved from another file brings its loose dicts and `anthropic` imports with it,
each occurrence at its base crediting at most one in the head, and a new file keeps a
module-level `anthropic` import that a definition moved in through the map had at its base
file (string patches count where they are). A head file that does not parse is one finding;
a base file that does not parse is no base, and its head is measured as new code.
"""

from __future__ import annotations

import sys
from collections import Counter
from collections.abc import Collection, Mapping, Sequence
from dataclasses import dataclass, field, replace
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from _ratchet_measure import (
    Defn,
    FileCounts,
    Hit,
    complexities,
    definitions,
    file_counts,
    parsed,
    provider_imports,
)
from _ratchet_rules import (
    CARRIED,
    CARVE_SLACK,
    COUNTS,
    GROWTH_LINES,
    SIZE,
    Context,
    Finding,
    Rule,
    file_findings,
    ids_by_parameter,
    kind,
    limits,
    new_findings,
    old_findings,
    ruff_target,
    unparsed,
)

Defs = Mapping[str, Mapping[str, Defn]]
NO_BASE = "its base does not parse, so it is measured as new code"


@dataclass(frozen=True, slots=True)
class _Move:
    """A head definition matched to a base one in another file, and whether a move-map
    entry named it."""

    head: Defn
    base: Defn
    mapped: bool


@dataclass(frozen=True, slots=True)
class _Defs:
    """Both sides' definitions by file, and the pairs made within each file."""

    base: Defs
    head: Defs
    same: Mapping[tuple[str, str], Defn]  # (head path, qualified name): its base variant
    kept: frozenset[tuple[str, str]]  # (base path, qualified name) of each paired base


@dataclass(slots=True)
class _Judged:
    """The running result of one comparison, and the ids it types parameters with."""

    ids: Mapping[str, str]
    findings: list[Finding] = field(default_factory=lambda: [])
    judged: dict[str, str] = field(default_factory=lambda: {})
    parts: dict[tuple[str, str], list[Defn]] = field(default_factory=lambda: {})
    moved: list[_Move] = field(default_factory=lambda: [])


# --- pairing -------------------------------------------------------------------------------


def pair(base: Mapping[str, Defn], head: Mapping[str, Defn]) -> dict[str, Defn]:
    """The base variant each head definition of one file is, by name and kind: identical
    code first, then what is left in order of appearance."""
    olds: dict[tuple[str, str], list[Defn]] = {}
    for d in base.values():
        olds.setdefault((d.name, d.tag), []).append(d)
    out: dict[str, Defn] = {}
    rest: list[Defn] = []
    for d in head.values():
        pool = olds.get((d.name, d.tag), [])
        same = next((b for b in pool if b.shape == d.shape), None)
        if same is None:
            rest.append(d)
        else:
            out[d.qualname] = same
            pool.remove(same)
    for d in rest:
        pool = olds.get((d.name, d.tag), [])
        if pool:
            out[d.qualname] = pool.pop(0)
    return out


def _paired(base: Defs, head: Defs) -> _Defs:
    same: dict[tuple[str, str], Defn] = {}
    for path, ds in head.items():
        for q, b in pair(base.get(path, {}), ds).items():
            same[(path, q)] = b
    kept = frozenset((b.path, b.qualname) for b in same.values())
    return _Defs(base, head, same, kept)


def _ambiguous(d: Defn, name: str, found: Sequence[Defn]) -> Finding:
    where = ", ".join(b.path for b in found)
    text = f"`{name}` is in {len(found)} base files ({where})"
    return Finding("ambiguous move", d.path, d.line, d.qualname, text)


def _mapped(d: Defn, want: str, base: Defs) -> Defn | Finding | None:
    """The base a move map names: `path::name`, or a name in one base file (its own first)."""
    bpath, _, bname = want.rpartition("::") if "::" in want else ("", "", want)
    found = [ds[bname] for p, ds in base.items() if bname in ds and (not bpath or p == bpath)]
    same = [b for b in found if b.path == d.path]
    if len(found) > 1 and not same:
        return _ambiguous(d, bname, found)
    return (same or found)[0] if found else None


def _gone(d: Defn, defs: _Defs) -> Defn | Finding | None:
    """A base definition of the same name and kind gone from another file: a real move."""
    gone = [
        b
        for p, ds in defs.base.items()
        if p != d.path
        for b in ds.values()
        if (b.name, b.tag) == (d.name, d.tag) and (p, b.qualname) not in defs.kept
    ]
    alike = [b for b in gone if b.shape == d.shape]
    gone = alike if len(alike) == 1 else gone
    if len(gone) > 1:
        return _ambiguous(d, d.qualname, gone)
    return gone[0] if gone else None


def _match(d: Defn, moves: Mapping[str, str], defs: _Defs) -> tuple[Defn, bool] | Finding | None:
    """The base `d` is measured against and whether the move map named it: in its own file,
    through the map, or gone from another file; a finding when that is several."""
    own = defs.same.get((d.path, d.qualname))
    if own is not None:
        return own, False
    entry = moves.get(f"{d.path}::{d.qualname}", moves.get(d.qualname))
    hit = _mapped(d, entry, defs.base) if entry is not None else _gone(d, defs)
    return (hit, entry is not None) if isinstance(hit, Defn) else hit


def _map_findings(moves: Mapping[str, str], defs: _Defs) -> tuple[list[Finding], dict[str, str]]:
    """A finding for each unqualified entry that could mean several head definitions without
    a base in their own file, and the entries left to apply."""
    open_heads = [
        d for ds in defs.head.values() for d in ds.values() if (d.path, d.qualname) not in defs.same
    ]
    named = Counter(d.qualname for d in open_heads)
    out: list[Finding] = []
    left = dict(moves)
    for key in sorted(k for k in moves if "::" not in k and named[k] > 1):
        heads = sorted((d for d in open_heads if d.qualname == key), key=lambda d: d.path)
        text = f"ambiguous move-map entry `{key}`: it could mean the one in each of " + ", ".join(
            d.path for d in heads
        )
        out.append(Finding("move map", heads[0].path, heads[0].line, key, text))
        del left[key]
    return out, left


def _judge(d: Defn, moves: Mapping[str, str], defs: _Defs, ctx: Context, run: _Judged) -> None:
    hit = _match(d, moves, defs)
    key = f"{d.path}::{d.qualname}"
    if isinstance(hit, Finding):
        run.findings.append(hit)
        return
    if hit is None:
        run.judged[key] = "new"
        run.findings += new_findings(d, ctx, run.ids)
        return
    bd, mapped = hit
    where = f"{bd.path}::{bd.qualname}"
    run.judged[key] = f"moved from {where}"
    if not d.nested:
        run.parts.setdefault((bd.path, bd.qualname), []).append(d)
    if bd.path != d.path:
        run.moved.append(_Move(d, bd, mapped))
    run.findings += old_findings(d, bd, where, ctx, run.ids)


def _carves(run: _Judged, base_defs: Defs, lim: Mapping[str, int]) -> None:
    """A carve's parts taken together follow rule (c), when the base was over a limit."""
    for (bp, bq), ds in sorted(run.parts.items()):
        bd = base_defs[bp][bq]
        if len(ds) < 2 or not any(bd.metrics[m] > lim[m] for m in SIZE):
            continue
        total = sum(d.metrics["length"] for d in ds)
        allowed = bd.metrics["length"] + CARVE_SLACK * (len(ds) - 1) + GROWTH_LINES
        first = ds[0]
        if total > allowed:
            text = (
                f"its {len(ds)} parts hold {total} lines against {allowed} (the base's, "
                f"{CARVE_SLACK} a part and {GROWTH_LINES}): the carve grew"
            )
            run.findings.append(Finding("carved length", first.path, first.line, bq, text))
        joined = sum(d.metrics["complexity"] for d in ds) - (len(ds) - 1)
        if joined > bd.metrics["complexity"]:
            was = bd.metrics["complexity"]
            text = f"its {len(ds)} parts hold complexity {joined} against {was}: the carve grew"
            run.findings.append(Finding("carved complexity", first.path, first.line, bq, text))


# --- what a move brings --------------------------------------------------------------------

Credit = dict[str, dict[Rule, list[Hit]]]  # head path: per count, the hits not counted


def _inside(h: Hit, d: Defn) -> bool:
    return d.span[0] <= h.line <= d.span[1]


def _carried(
    moved: Sequence[_Move], base: Mapping[str, FileCounts], head: Mapping[str, FileCounts]
) -> Credit:
    """The hits a moved definition brought: each occurrence at the base credits at most one
    in the head, across destinations, carved parts and nested definitions."""
    get = dict(COUNTS)
    out: Credit = {}
    for rule in CARRIED:
        used: set[tuple[str, int]] = set()
        taken: set[tuple[str, int]] = set()
        for m in sorted(moved, key=lambda m: (m.head.path, m.head.span[0], m.head.qualname)):
            hits = get[rule](head[m.head.path])
            had = [
                (m.base.path, i)
                for i, h in enumerate(get[rule](base[m.base.path]))
                if _inside(h, m.base) and (m.base.path, i) not in used
            ]
            now = [
                (m.head.path, i)
                for i, h in enumerate(hits)
                if _inside(h, m.head) and (m.head.path, i) not in taken
            ]
            n = min(len(had), len(now))
            used.update(had[:n])
            taken.update(now[:n])
            out.setdefault(m.head.path, {}).setdefault(rule, []).extend(hits[i] for _, i in now[:n])
    return out


def _provider_kept(
    moved: Sequence[_Move], base: Mapping[str, str], head: Mapping[str, str], credit: Credit
) -> None:
    """A new file keeps each module-level `anthropic` import that the base file of a
    definition moved in through the move map had: the same import, nothing else."""
    for path in sorted({m.head.path for m in moved if m.mapped and m.head.path not in base}):
        had: set[str] = set()
        for src in {m.base.path for m in moved if m.mapped and m.head.path == path}:
            had.update(*provider_imports(base[src]).values())
        lines = {n for n, names in provider_imports(head[path]).items() if names <= had}
        kept = [h for h in file_counts(head[path]).anthropic if h.line in lines]
        credit.setdefault(path, {}).setdefault("anthropic import", []).extend(kept)


# --- the change ----------------------------------------------------------------------------


def _parsed(files: Mapping[str, str]) -> tuple[dict[str, str], dict[str, SyntaxError]]:
    ok: dict[str, str] = {}
    bad: dict[str, SyntaxError] = {}
    for path, text in files.items():
        tree = parsed(text)
        if isinstance(tree, SyntaxError):
            bad[path] = tree
        else:
            ok[path] = text
    return ok, bad


def _defs(files: Mapping[str, str]) -> dict[str, dict[str, Defn]]:
    """The definitions of the source files, with C901 from one ruff run over all of them."""
    sources = {p: text for p, text in files.items() if kind(p) == "source"}
    cc: dict[str, dict[tuple[int, str], int]] = {}
    for (key, line, name), n in complexities(sources, ruff_target()).items():
        cc.setdefault(key, {})[(line, name)] = n
    return {p: definitions(p, text, cc.get(p, {})) for p, text in sources.items()}


def _brought(run: _Judged, base: Mapping[str, str], head: Mapping[str, str]) -> Credit:
    bc = {m.base.path: file_counts(base[m.base.path]) for m in run.moved}
    hc = {m.head.path: file_counts(head[m.head.path]) for m in run.moved}
    credit = _carried(run.moved, bc, hc)
    _provider_kept(run.moved, base, head, credit)
    return credit


def measure(
    base: Mapping[str, str],
    head: Mapping[str, str],
    moves: Mapping[str, str] | None = None,
    *,
    context: Context | None = None,
    no_base: Collection[str] = (),
) -> tuple[list[Finding], dict[str, str]]:
    """Findings for the files in `head` (added or changed) against those in `base` (deleted
    or changed), and how each head definition was judged (`moved from path::name` or
    `new`). `moves` is the move map; `no_base` names head files whose base could not be
    read."""
    ctx = context or Context(limits())
    base_ok, base_bad = _parsed(base)
    head_ok, head_bad = _parsed(head)
    defs = _paired(_defs(base_ok), _defs(head_ok))
    run = _Judged(ids_by_parameter(ctx.ids))
    run.findings, entries = _map_findings(moves or {}, defs)
    for path in sorted(defs.head):
        for d in defs.head[path].values():
            _judge(d, entries, defs, ctx, run)
    _carves(run, defs.base, ctx.limits)
    credit = _brought(run, base_ok, head_ok)
    for path, text in head_ok.items():
        run.findings += file_findings(path, base_ok.get(path), text, credit.get(path))
    none = {*base_bad, *no_base}
    found = [unparsed(p, e) for p, e in head_bad.items()]
    found += [
        replace(f, detail=f"{f.detail} ({NO_BASE})") if f.path in none else f for f in run.findings
    ]
    return sorted(found, key=lambda f: (f.path, f.line, f.rule, f.qualname)), run.judged
