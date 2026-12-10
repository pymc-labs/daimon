"""Every reason the demo chat's tools answer without copied content is classed, found from
the code, and no answer that waiting will not change says to try again."""

from __future__ import annotations

import ast
import itertools
import re
from pathlib import Path
from typing import Literal, TypeAliasType, get_args, get_origin

import pytest
from daimon.adapters.mcp.middleware import capability_gate as gate
from daimon.adapters.mcp.tools import demo_refusals, demo_workspace
from daimon.adapters.mcp.tools._copied_content import FAILED
from daimon.adapters.mcp.tools.demo_refusals import CLASSES, WORDS, Reason, refused
from daimon.adapters.mcp.tools.demo_workspace import READ_TOOL
from daimon.data.read_tool import copy_state
from daimon.data.store import Cause
from daimon.data.store.write import Publication

#: The capability gate's answers for Demo chat's switch, worded where they are decided.
GATE: dict[Reason, str] = {
    "switch_unreadable": gate._UNREADABLE,  # pyright: ignore[reportPrivateUsage]
    "switch_off": gate._refusal(READ_TOOL, "demo_workspace"),  # pyright: ignore[reportPrivateUsage]
    "not_set_up": gate._unset_refusal(READ_TOOL, "demo_workspace"),  # pyright: ignore[reportPrivateUsage]
    "failed": FAILED,
}
TRY_AGAIN = re.compile(r"\b(try|retry|again)\b", re.IGNORECASE)


def _flat(kind: object) -> set[str]:
    if isinstance(kind, TypeAliasType):
        return _flat(kind.__value__)
    if get_origin(kind) is Literal:
        return {str(arg) for arg in get_args(kind)}
    return {name for arg in get_args(kind) for name in _flat(arg)}


def _said_by_the_tool() -> set[str]:
    """The reasons the read tool gives an answer: each ``Answer``'s and each cause it logs."""
    tree = ast.parse(Path(str(demo_workspace.__file__)).read_text())
    found: list[ast.AST] = []
    for node in ast.walk(tree):
        if isinstance(node, ast.Call) and getattr(node.func, "id", "") == "Answer":
            found += node.args[1:]
        if isinstance(node, ast.Assign) and any(
            ast.unparse(t) == "self.tally.cause" for t in node.targets
        ):
            found += ast.walk(node.value)
    return {c.value for c in found if isinstance(c, ast.Constant) and isinstance(c.value, str)}


def _notices() -> dict[str, str]:
    """Each notice `demo_refusals` holds, by its name."""
    return {
        name: value
        for name, value in vars(demo_refusals).items()
        if name.isupper() and isinstance(value, str)
    }


def test_every_reason_the_code_gives_is_classed_and_every_notice_belongs_to_one() -> None:
    """The fence's causes and each of them past the limit, each copy state any mix of the
    workspace's sources gives, the tool's own reasons and the switch's refusals: each is a
    `Reason` and classed. Each notice the table holds is the words of a classed reason."""
    causes = set(get_args(Cause))
    publications = get_args(Publication)
    states = {
        copy_state(mix)
        for size in range(len(publications) + 1)
        for mix in itertools.combinations(publications, size)
    }
    lasting = {refused(c, lasting=True) for c in causes}  # type: ignore[arg-type]
    found = causes | states | lasting | _said_by_the_tool() | set(GATE)
    assert found <= _flat(Reason), f"not a Reason: {found - _flat(Reason)}"
    assert set(CLASSES) == _flat(Reason), "class each reason, and only reasons"
    worded = {w for words in WORDS.values() for w in words}
    unworded = {n for n, v in _notices().items() if v not in worded}
    assert not unworded, f"notices no reason says: {unworded}"


@pytest.mark.parametrize("reason", sorted(CLASSES))
def test_an_answer_waiting_will_not_change_never_says_to_try_again(reason: Reason) -> None:
    """Only a reason that passes by itself may say to try again. The tool's own words name no
    code (a tool, an argument, a setting key) and never 'whoever runs Daimon' and 'a server
    admin' by other names."""
    words = [*WORDS.get(reason, ()), *([GATE[reason]] if reason in GATE else [])]
    assert words or reason == "kept", f"{reason} has no words"
    if CLASSES[reason] != "passes":
        assert not [w for w in words if TRY_AGAIN.search(w)], reason
    for said in WORDS.get(reason, ()):
        if reason != "not_a_period":  # the agent's own arguments, named for the agent
            assert not re.search(r"\b\w+_\w+\b|\boperator\b|\badministrator\b", said), said
