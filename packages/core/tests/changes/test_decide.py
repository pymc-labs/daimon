"""`ask_classes`: what the owner's rule asks a person about; `Declarations`: the tools the
runner takes; `strictest`: the part a call of a tool with parts decides as when its arguments
cannot tell. The decision itself is proved through the tool safety check, its one caller
(`packages/core/tests/described/test_one_decision.py`)."""

from dataclasses import replace

import pytest
from daimon.core.changes import (
    CHANGES_ACCESS,
    LEAVES_COMPANY,
    OWNER_RULE,
    Declarations,
    Undeclared,
    ask_classes,
    strictest,
)
from daimon.core.described.shape import Part
from daimon.core.described.table import TABLE
from daimon.core.extend import (
    NOT_UNDOABLE,
    OpDecl,
    OpDestination,
    OpEffect,
    ToolDecl,
    UndoDecl,
)

_CHANGES: tuple[OpEffect, ...] = ("write", "send", "publish", "configure")


def test_a_read_asks_nothing() -> None:
    assert ask_classes(OpDecl("read", "look")) == frozenset()


@pytest.mark.parametrize("effect", _CHANGES)
def test_a_change_that_stays_inside_and_opens_nothing_asks_nothing(effect: OpEffect) -> None:
    assert ask_classes(OpDecl(effect, "change", NOT_UNDOABLE, destination="target")) == frozenset()


@pytest.mark.parametrize("effect", _CHANGES)
@pytest.mark.parametrize("destination", ["recipients", "anyone"])
def test_a_change_that_leaves_the_company_asks(
    effect: OpEffect, destination: OpDestination
) -> None:
    op = OpDecl(effect, "change", NOT_UNDOABLE, destination=destination)
    assert ask_classes(op) == {LEAVES_COMPANY}


@pytest.mark.parametrize("effect", _CHANGES)
def test_a_change_that_opens_access_asks_whatever_its_effect(effect: OpEffect) -> None:
    op = OpDecl(effect, "change", NOT_UNDOABLE, destination="target", opens_access=True)
    assert ask_classes(op) == {CHANGES_ACCESS}


def test_both_classes_are_found_together_and_are_the_whole_rule() -> None:
    op = OpDecl("publish", "change", NOT_UNDOABLE, destination="anyone", opens_access=True)
    assert ask_classes(op) == OWNER_RULE


EDIT = ToolDecl(
    "edit_note", "Edit a note.", OpDecl("write", "edit", UndoDecl("restore"), destination="target")
)


def test_a_tool_is_declared_once_by_its_name() -> None:
    """Declaring the same tool again is harmless; another declaration under its name is
    refused, the first stays, and only the tool as declared is taken."""
    declared = Declarations()
    assert declared.declare(EDIT) is EDIT and declared.declare(EDIT) is EDIT
    other = replace(EDIT, op=replace(EDIT.op, destination="anyone"))
    with pytest.raises(Undeclared):
        declared.declare(other)
    assert dict(declared.by_name()) == {EDIT.name: EDIT}
    declared.require(EDIT)
    with pytest.raises(Undeclared):
        declared.require(other)


def test_every_tool_with_parts_repeats_its_strictest_part() -> None:
    """A tool's own op is its strictest part's (`strictest`), so a reader that forgets the
    parts errs towards asking."""
    wrong = {
        name: (description.tool.op.code, strictest(description.parts).op.code)
        for name, description in sorted(TABLE.items())
        if description.parts and description.tool.op is not strictest(description.parts).op
    }
    assert wrong == {}


def test_the_strictest_part_puts_the_owners_ask_first() -> None:
    """Strictest: a part the owner's rule asks on, then anyone, recipients and target, then
    publish, send, configure, write and read. Of equally strict parts it is the first listed,
    so the table reads the same on every run."""
    quiet = Part("quiet", OpDecl("publish", "quiet", NOT_UNDOABLE, destination="target"))
    opens = Part(
        "opens", OpDecl("write", "opens", NOT_UNDOABLE, destination="target", opens_access=True)
    )
    wide = Part("wide", OpDecl("write", "wide", NOT_UNDOABLE, destination="anyone"))
    assert strictest((quiet, opens)) == opens
    assert strictest((quiet, wide)) == wide
    assert strictest((replace(quiet, name="first"), quiet)).name == "first"
