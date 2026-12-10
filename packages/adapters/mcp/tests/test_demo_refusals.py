"""Every reason server history's tools answer without copied content is classed, found from
the code, and no answer that waiting will not change says to try again.

The refusals are found by walking what the tools call, resolved through each function's own
module: every `ToolError` (a `ToolFailedForNow` included) and every `Answer` the tools can
reach, the shared policy readers among them, each notice they return as it is or answer with
when they cannot build (`Built`), and every refusal the capability gate returns. An answer's
reason is a constant or a local name, whose every assignment gives its values. An add-on's read
is walked too, since it shares the caller's build and the receipt; its own words are listed
apart (`ADDON_OWN`).
"""

from __future__ import annotations

import ast
import dataclasses
import importlib
import inspect
import itertools
import re
import textwrap
import types
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import Literal, NamedTuple, TypeAliasType, get_args, get_origin

import pytest
from daimon.adapters.mcp.demo_ports import DemoPorts
from daimon.adapters.mcp.middleware import capability_gate
from daimon.adapters.mcp.tools import addons, demo_refusals, demo_workspace
from daimon.adapters.mcp.tools.demo_refusals import CLASSES, WORDS, Reason, refused
from daimon.adapters.mcp.tools.demo_workspace import READ_TOOL, Answer, Built
from daimon.data.copy.stop import Credentials, CredentialStopped, stop_of
from daimon.data.read_tool import copy_state
from daimon.data.store import Cause
from daimon.data.store.write import Publication
from fastmcp.exceptions import ToolError

_PACKAGE = "daimon.adapters.mcp."
_TOOLS = (
    demo_workspace.register_demo_workspace_tools,
    demo_workspace.read_for_caller,
    demo_workspace.rename_for_caller,
    demo_workspace.undo_for_caller,
    addons.read_addon,
)
_PORTS = {f.name: getattr(DemoPorts(), f.name) for f in dataclasses.fields(DemoPorts)}

#: Each refusal the tools can reach, by `module.function: its words`, and its reason.
SITES: dict[str, Reason] = {
    "_channel_policy.refuse_unreadable: _UNREADABLE_MSG": "policy_unreadable",
    "_channel_policy._held_origin: _AMBIGUOUS_HOLD_MSG": "held_unclear",
    "_copied_content.copied_content_tool: FAILED": "failed",
}
#: Errors the tools can reach that are no refusal of their own, and why.
PASSED_ON = {
    "demo_workspace.caller_of: refused": "the switch's refusal, classed from the gate below",
    "_ctx._auth: 'internal: missing auth context'": (
        "a server without its identity middleware: no call reaches a tool so"
    ),
}
#: The capability gate's refusals (`_refusal_for`), by their words, and their reasons.
GATE: dict[str, Reason] = {
    "_unset_refusal(tool, key)": "not_set_up",
    "_UNREADABLE": "switch_unreadable",
    "off_refusal(tool, key)": "switch_off",
    "_elsewhere_refusal(tool, key)": "elsewhere",
}
#: Each notice a tool returns as it is, by `module.function: its name`, and its reason.
RETURNED: dict[str, Reason] = {
    "demo_workspace.read_for_caller: SEARCH_TOO_WIDE": "too_wide",
    "receipted.receipted: NOT_RECORDED": "not_recorded",
    "addons.read_addon: ADDON_APP": "app",
    "addons.read_addon: ADDON_POLICY_UNREADABLE": "policy_unreadable",
    "addons.read_addon: ADDON_NO_ROLES": "no_roles",
    "addons.read_addon: ADDON_LASTING": "lasting",
    # The words for each of main's facts still changing (moved, withdrawn, lapsed, no_state,
    # no_mark): one reason stands for the five, whose words are the same.
    "addons.read_addon: ADDON_REFRESHING": "moved",
    "demo_workspace.read_for_caller: NOT_A_PERIOD": "not_a_period",
}
#: The fields of `Built` that hold the words a call answers with when it cannot build.
_BUILT_WORDS = {f.name for f in dataclasses.fields(Built)} - {"tool", "reads", "gated"}
#: Copied history's words in `Built`, the defaults a call answers with when it cannot build,
#: by field, and their reasons (``moved`` stands for every change of main's facts).
BUILT_DEFAULTS: dict[str, Reason] = {
    "refused": "no_caller",
    "exhausted": "stale",
    "app": "app",
    "unreadable": "policy_unreadable",
    "no_roles": "no_roles",
    "lasting": "lasting",
    "refreshing": "moved",
}
#: Notices returned as they are that refuse no read, and why.
NOT_A_READ = {
    "demo_workspace.rename_for_caller: NOT_FOUND": "a rename's answer for a day it cannot find",
    "demo_workspace.undo_for_caller: NO_SUCH": "an undo's answer for a change it cannot find",
}
#: An add-on read's own answers and refusals, and why each stays out of the table: the table
#: classes what copied history answers; an add-on read shares its caller's build and receipt
#: (`as_caller`, `receipted`) and answers in its own words (`addons`).
ADDON_OWN = {
    "addons._read: CHANGED": "who may read the add-on's items changed during the fetch",
    "addons.read_addon: CHANGED": "the same, once the builds ran out",
    "addons.read_addon: NOTHING_HERE": "no caller, or nothing the add-on found is readable here",
    'addons._arguments: f"{tool.name} can\'t take these arguments: {problems}."': (
        "the agent's arguments the add-on's tool cannot take, which the agent repairs"
    ),
}
#: An `Answer`'s reason that is neither a constant nor a local name, and where its values
#: are checked.
REASON_FROM = {
    "demo_workspace.read_for_caller: found.copy": "where the copy stands: each `copy_state`",
}
#: Why the copy stops that no Server history read can give, and why: none is a `Reason`, and no
#: function the tools reach names it (`STOPS_NO_READ_NAMES`).
NO_READ_GIVES = {
    CredentialStopped.code: (
        "a stopped bot credential stops the copy and the server's planning, never a read: the "
        "read reads no stop, and answers from what was copied, a copy cut short as still "
        "being copied (test_read_fence: a stopped credential changes no read)"
    ),
}
#: What says the copy's credential is stopped, which no function the tools reach may name.
STOPS_NO_READ_NAMES: tuple[object, ...] = (CredentialStopped, Credentials, stop_of)
#: Words that keep a code name, and why.
CODE_NAMES_KEPT: dict[Reason, str] = {
    "switch_off": "the gate's words for every gated tool name the tool; older than this table",
    "not_set_up": "the same",
    "elsewhere": "the same",
}
#: The one answer that sends to a person and may still say to try again: an error the tool
#: did not expect most often passes, and one that keeps failing needs whoever runs Daimon.
TRIES_AND_TELLS: frozenset[Reason] = frozenset({"failed"})

TRY_AGAIN = re.compile(r"\b(try|retry)\b.*\bagain\b|\btry again\b", re.IGNORECASE)
TO_A_PERSON = re.compile(r"whoever runs Daimon|a server admin|an admin", re.IGNORECASE)


def _flat(kind: object) -> set[str]:
    if isinstance(kind, TypeAliasType):
        return _flat(kind.__value__)
    if get_origin(kind) is Literal:
        return {str(arg) for arg in get_args(kind)}
    return {name for arg in get_args(kind) for name in _flat(arg)}


class _Reached(NamedTuple):
    """A function of this package the tools reach: its module, its name, its syntax, and what
    a name in it names (its own imports first, then its module's)."""

    module: str
    name: str
    tree: ast.AST
    names: dict[str, object]

    def key(self, expr: ast.expr) -> str:
        return f"{self.module.rsplit('.', 1)[1]}.{self.name}: {ast.unparse(expr)}"


def _resolve(node: ast.expr, at: _Reached) -> list[object]:
    """What a name or an attribute in ``at`` names: from its own imports, its module, a
    module or class it names, a port of server history, or a method of its module's classes."""
    if isinstance(node, ast.Name):
        found = at.names.get(node.id)
        return [] if found is None else [found]
    if not isinstance(node, ast.Attribute):
        return []
    bases = _resolve(node.value, at)
    named = [
        getattr(b, node.attr)
        for b in bases
        if isinstance(b, types.ModuleType | type) and hasattr(b, node.attr)
    ]
    if named:
        return named
    if node.attr in _PORTS:
        return [_PORTS[node.attr]]
    module = importlib.import_module(at.module)
    return [
        getattr(vars(c)[node.attr], "__func__", vars(c)[node.attr])
        for c in vars(module).values()
        if isinstance(c, type) and c.__module__ == module.__name__ and node.attr in vars(c)
    ]


def _imports(tree: ast.AST) -> dict[str, object]:
    local: dict[str, object] = {}
    for node in ast.walk(tree):
        if isinstance(node, ast.ImportFrom) and node.module:
            module = importlib.import_module(node.module)
            for alias in node.names:
                if hasattr(module, alias.name):
                    local[alias.asname or alias.name] = getattr(module, alias.name)
    return local


def _functions() -> Iterator[_Reached]:
    """Each function of this package the tools reach, by what each one names."""
    seen: set[types.FunctionType] = set()
    todo: list[object] = list(_TOOLS)
    while todo:
        fn = todo.pop()
        fn = inspect.unwrap(fn) if callable(fn) else fn
        if not isinstance(fn, types.FunctionType) or fn in seen:
            continue
        if not fn.__module__.startswith(_PACKAGE):
            continue
        seen.add(fn)
        tree = ast.parse(textwrap.dedent(inspect.getsource(fn)))
        reached = _Reached(fn.__module__, fn.__name__, tree, {**fn.__globals__, **_imports(tree)})
        yield reached
        for node in ast.walk(tree):
            if isinstance(node, ast.Name | ast.Attribute):
                todo += [t for t in _resolve(node, reached) if not isinstance(t, type)]


def _reached() -> Iterator[tuple[_Reached, ast.Call, type]]:
    """Each call of an error or an answer in the functions of this package the tools reach."""
    for at in _functions():
        for call in ast.walk(at.tree):
            if not isinstance(call, ast.Call):
                continue
            for made in _resolve(call.func, at):
                if isinstance(made, type) and (issubclass(made, ToolError) or made is Answer):
                    yield at, call, made


def _returned() -> dict[str, str]:
    """Each notice the tools return as it is, by `module.function: its name`, and its words:
    a name or an attribute that names a string, alone or as a branch of the value returned, or
    given to `Built` as the words for a call that cannot build."""
    found: dict[str, str] = {}
    for at in _functions():
        for node in ast.walk(at.tree):
            if isinstance(node, ast.Call) and Built in _resolve(node.func, at):
                # The words a call answers with when it cannot build (`Built`).
                for kw in node.keywords:
                    if kw.arg in _BUILT_WORDS:
                        for words in _resolve(kw.value, at):
                            if isinstance(words, str):
                                found[at.key(kw.value)] = words
            if not isinstance(node, ast.Return) or node.value is None:
                continue
            for part in _branches(node.value):
                for words in _resolve(part, at):
                    if isinstance(words, str):
                        found[at.key(part)] = words
    return found


def _branches(expr: ast.expr) -> Iterator[ast.expr]:
    """What ``expr`` may be: itself, or each branch of a conditional or an ``or``."""
    if isinstance(expr, ast.IfExp):
        yield from _branches(expr.body)
        yield from _branches(expr.orelse)
    elif isinstance(expr, ast.BoolOp):
        for value in expr.values:
            yield from _branches(value)
    else:
        yield expr


def _reason_of(at: _Reached, call: ast.Call) -> tuple[str, set[object]]:
    """An `Answer`'s reason: the expression, and each constant it may be, its local name's
    assignments in the function included; none when the reason is no constant or local name."""
    reason = call.args[1] if len(call.args) > 1 else None
    reason = next((k.value for k in call.keywords if k.arg == "reason"), reason)
    if reason is None:
        return "None", {None}
    values = [reason]
    if isinstance(reason, ast.Name):
        values = [
            node.value
            for node in ast.walk(at.tree)
            if isinstance(node, ast.Assign | ast.AnnAssign)
            and node.value is not None
            and any(
                isinstance(t, ast.Name) and t.id == reason.id
                for t in (node.targets if isinstance(node, ast.Assign) else [node.target])
            )
        ]
    parts = [part for value in values for part in _branches(value)]
    if not parts or not all(isinstance(part, ast.Constant) for part in parts):
        return at.key(reason), set()
    return at.key(reason), {part.value for part in parts if isinstance(part, ast.Constant)}


def _errors() -> dict[str, tuple[str, ast.expr]]:
    """Each error the tools can reach, by `module.function: its words`; one that passes on
    another's words (`*err.args`) is that one."""
    return {
        at.key(call.args[0]): (at.module, call.args[0])
        for at, call, made in _reached()
        if made is not Answer and call.args and not isinstance(call.args[0], ast.Starred)
    }


def _answers() -> set[str]:
    """The reasons the tools' `Answer`s give, a constant or a local name's every value, and
    each cause the read logs. A reason that is neither must be one `REASON_FROM` lists."""
    found: set[object] = set()
    unlisted: set[str] = set()
    for at, call, made in _reached():
        if made is not Answer:
            continue
        expr, reasons = _reason_of(at, call)
        if reasons:
            found |= reasons
        elif expr not in REASON_FROM:
            unlisted.add(expr)
    assert not unlisted, f"an answer's reason that is no constant: {unlisted}"
    tree = ast.parse(Path(str(demo_workspace.__file__)).read_text())
    for node in ast.walk(tree):
        targets = [ast.unparse(t) for t in getattr(node, "targets", ())]
        if isinstance(node, ast.Assign) and any("self.tally.cause" in t for t in targets):
            found |= {c.value for c in ast.walk(node.value) if isinstance(c, ast.Constant)}
    return {str(reason) for reason in found if isinstance(reason, str)}


def _words(expr: ast.expr, module: types.ModuleType) -> str:
    """The words ``expr`` makes in ``module``: a constant, a name, or a call of a function
    there on the read tool and Server history's key."""
    if isinstance(expr, ast.Constant):
        return str(expr.value)
    if isinstance(expr, ast.Name):
        return str(getattr(module, expr.id))
    assert isinstance(expr, ast.Call) and isinstance(expr.func, ast.Name), ast.unparse(expr)
    make: Callable[..., str] = getattr(module, expr.func.id)
    return make(READ_TOOL, "server_history")


def _gate() -> dict[str, str]:
    """The capability gate's refusals, by the expression that words each, and their words."""
    tree = ast.parse(inspect.getsource(capability_gate._refusal_for))  # pyright: ignore[reportPrivateUsage]
    return {
        ast.unparse(node.value.elts[0]): _words(node.value.elts[0], capability_gate)
        for node in ast.walk(tree)
        if isinstance(node, ast.Return) and isinstance(node.value, ast.Tuple)
    }


def _said(reason: Reason) -> list[str]:
    """Every wording of ``reason``: the table's, each error that refuses for it, the gate's."""
    errors = _errors()
    sites = [
        _words(expr, importlib.import_module(module))
        for key, (module, expr) in errors.items()
        if SITES.get(key) == reason and reason not in WORDS
    ]
    gate = [words for expr, words in _gate().items() if GATE.get(expr) == reason]
    return [*WORDS.get(reason, ()), *sites, *gate]


def test_every_reason_the_code_gives_is_classed_and_every_notice_belongs_to_one() -> None:
    """The fence's causes and each of them past the limit, each copy state any mix of a
    server's sources gives, the tools' own answers, every error they can reach and the gate's
    refusals: each is a `Reason` and classed. Each notice the table holds is a reason's words."""
    causes = set(get_args(Cause))
    publications = get_args(Publication)
    states = {
        copy_state(mix)
        for size in range(len(publications) + 1)
        for mix in itertools.combinations(publications, size)
    }
    lasting = {refused(c, lasting=True) for c in causes}  # type: ignore[arg-type]
    errors = set(_errors())
    own = set(ADDON_OWN)
    assert errors - own == set(SITES) | set(PASSED_ON), "class each error the tools can reach"
    returned = _returned()
    assert set(returned) - own == set(RETURNED) | set(NOT_A_READ), "class each notice returned"
    assert own <= errors | set(returned), "an add-on's own words the code no longer has"
    for key, reason in RETURNED.items():
        assert returned[key] in WORDS[reason], f"{key} is not {reason}'s words"
    defaults = {f.name: f.default for f in dataclasses.fields(Built) if isinstance(f.default, str)}
    assert defaults.keys() - {"tool"} == BUILT_DEFAULTS.keys(), "class each word of `Built`"
    for name, reason in BUILT_DEFAULTS.items():
        assert defaults[name] in WORDS[reason], f"Built.{name} is not {reason}'s words"
    assert set(_gate()) == set(GATE), "class each refusal of the capability gate"
    named = {
        id(target)
        for at in _functions()
        for node in ast.walk(at.tree)
        if isinstance(node, ast.Name | ast.Attribute)
        for target in _resolve(node, at)
    }
    assert not [n for n in STOPS_NO_READ_NAMES if id(n) in named], "a read gives a copy stop"
    assert not set(NO_READ_GIVES) & _flat(Reason), "a copy stop no read gives is no Reason"
    found = causes | states | lasting | _answers() | set(SITES.values()) | set(GATE.values())
    found |= set(RETURNED.values()) | set(BUILT_DEFAULTS.values())
    assert found <= _flat(Reason), f"not a Reason: {found - _flat(Reason)}"
    assert set(CLASSES) == _flat(Reason), "class each reason, and only reasons"
    worded = {w for words in WORDS.values() for w in words}
    unworded = {
        name
        for name, value in vars(demo_refusals).items()
        if name.isupper() and isinstance(value, str) and value not in worded
    }
    assert not unworded, f"notices no reason says: {unworded}"


@pytest.mark.parametrize("reason", sorted(CLASSES))
def test_an_answer_waiting_will_not_change_never_says_to_try_again(reason: Reason) -> None:
    """Only a reason that passes by itself may say to try again, never "shortly", and an
    answer that sends to a person never does, but for an error the tool did not expect. The
    words name no code (a tool, an argument, a setting key) but where listed, and say
    'whoever runs Daimon' and 'a server admin', not other names."""
    words = _said(reason)
    assert words or reason == "kept", f"{reason} has no words"
    for said in words:
        assert "shortly" not in said, said
        if CLASSES[reason] != "passes":
            assert not TRY_AGAIN.search(said), said
        if TO_A_PERSON.search(said) and reason not in TRIES_AND_TELLS:
            assert not TRY_AGAIN.search(said), said
        if reason not in CODE_NAMES_KEPT:
            assert not re.search(r"\b\w+_\w+\b|\boperator\b|\badministrator\b", said), said
