"""Find the installed add-ons by entry point and decide which families load.

Loading is deterministic. Entry points are taken in (distribution, name) order, and a whole
family is checked before any of its tools counts. A family is refused by
`conformance.check_family` and by nothing of the loader's own, so a rule added there is a rule
the loader refuses by. A family whose
key or tool name another family also claims is refused, every claimant alike, so the result
does not depend on which was installed first. A family that claims a name Daimon has is
refused too. A broken add-on is refused with its reason and the rest load: the server starts.
"""

from __future__ import annotations

from collections.abc import Callable, Iterable, Sequence
from dataclasses import dataclass
from functools import cache
from importlib.metadata import EntryPoint, entry_points
from types import MappingProxyType

from daimon.core.extend import conformance
from daimon.core.extend.addons import GROUP, FamilyDecl, Loaded, Refusal


@dataclass(frozen=True, slots=True)
class _Candidate:
    source: str
    decl: FamilyDecl


def load(reserved: Iterable[str], found: Sequence[EntryPoint] | None = None) -> Loaded:
    """The families to offer, and every refusal with its reason.

    `reserved` holds the tool names Daimon has. `found` stands in for the installed entry
    points, so a test needs no installed package; by default they are read from `GROUP`.
    """
    points = sorted(entry_points(group=GROUP) if found is None else found, key=_order)
    refusals: list[Refusal] = []
    candidates: list[_Candidate] = []
    for point in points:
        source = _source(point)
        decl, why = _family(point)
        if decl is None:
            refusals.append(Refusal(source, why))
        else:
            candidates.append(_Candidate(source, decl))
    return _without_clashes(candidates, frozenset(reserved), refusals)


@cache
def installed() -> Loaded:
    """The loader's result for this process, computed once from the installed entry points.

    Every caller of one process gets the same families, and every process of one image finds
    the same entry points. Daimon's own tool names are not known here (`load` takes them).
    """
    return load(())


def _order(point: EntryPoint) -> tuple[str, str]:
    return (point.dist.name if point.dist is not None else "", point.name)


def _source(point: EntryPoint) -> str:
    owner = point.dist.name if point.dist is not None else point.module
    return f"{owner}:{point.name}"


def _family(point: EntryPoint) -> tuple[FamilyDecl | None, str]:
    """The entry point's family, or None and why it is refused."""
    # `EntryPoint.load` is typed to return anything; what it returns is checked below.
    load_point: Callable[[], object] = point.load
    try:
        found = load_point()
    # An add-on's import runs code Daimon does not own; whatever it raises refuses that
    # add-on alone, and the process goes on starting.
    except Exception as error:
        return None, f"did not import: {type(error).__name__}"
    if not isinstance(found, FamilyDecl):
        return None, "not a FamilyDecl"
    # A frozen dataclass checks no types, so a declaration may hold anything, and a rule may
    # raise on it. That refuses this add-on alone, without the exception's own words.
    try:
        problems = conformance.check_family(found)
    except Exception as error:
        return None, f"the declaration could not be checked ({type(error).__name__})"
    if problems:
        return None, "; ".join(problems)
    return found, ""


def _without_clashes(
    candidates: Sequence[_Candidate], reserved: frozenset[str], refusals: list[Refusal]
) -> Loaded:
    tools: dict[str, list[str]] = {}
    keys: dict[str, list[str]] = {}
    for candidate in candidates:
        keys.setdefault(candidate.decl.key, []).append(candidate.source)
        for tool in candidate.decl.tools:
            tools.setdefault(tool.name, []).append(candidate.source)
    families: list[FamilyDecl] = []
    owners: dict[str, str] = {}
    for candidate in candidates:
        names = {tool.name for tool in candidate.decl.tools}
        why = _clash(candidate.decl.key, names, tools, keys, reserved)
        if why:
            refusals.append(Refusal(candidate.source, why))
            continue
        families.append(candidate.decl)
        owners.update(dict.fromkeys(sorted(names), candidate.decl.key))
    return Loaded(tuple(families), tuple(refusals), MappingProxyType(owners))


def _clash(
    key: str,
    names: set[str],
    tools: dict[str, list[str]],
    keys: dict[str, list[str]],
    reserved: frozenset[str],
) -> str:
    """Why a family that holds on its own is refused beside the others, or ''."""
    reasons: list[str] = []
    shared = sorted(name for name in names if len(tools[name]) > 1)
    if shared:
        reasons.append(f"another add-on claims {', '.join(shared)}")
    if len(keys[key]) > 1:
        reasons.append(f"another add-on has the key {key}")
    taken = sorted(names & reserved)
    if taken:
        reasons.append(f"Daimon has {', '.join(taken)}")
    return "; ".join(reasons)
