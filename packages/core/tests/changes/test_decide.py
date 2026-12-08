"""`ask_classes`: what the owner's rule asks a person about."""

import pytest
from daimon.core.changes.decide import CHANGES_ACCESS, LEAVES_COMPANY, OWNER_RULE, ask_classes
from daimon.core.extend import NOT_UNDOABLE, OpDecl, OpDestination, OpEffect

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
