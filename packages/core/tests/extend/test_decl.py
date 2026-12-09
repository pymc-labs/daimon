"""The declaration types on their own: frozen, their defaults, and what a declaration refuses."""

from dataclasses import FrozenInstanceError, fields
from typing import get_args, get_type_hints

import daimon.core.extend as extend
import pytest
from daimon.core.extend import (
    NOT_UNDOABLE,
    DeclarationRefused,
    OpDecl,
    OpEffect,
    ToolDecl,
    UndoDecl,
    UndoHow,
)

CHANGES: tuple[OpEffect, ...] = tuple(e for e in get_args(OpEffect) if e != "read")
EDIT = OpDecl("write", "edit_note", UndoDecl("restore"), destination="target")
TOOL = ToolDecl("edit_note", "Give a note new words.", EDIT)


@pytest.mark.parametrize("decl", [UndoDecl("restore"), EDIT, TOOL], ids=lambda d: type(d).__name__)
def test_a_declaration_cannot_be_changed_once_made(decl: UndoDecl | OpDecl | ToolDecl) -> None:
    for field in fields(decl):
        with pytest.raises(FrozenInstanceError):
            setattr(decl, field.name, None)


def test_a_read_needs_no_undo_and_defaults_to_no_destination_and_no_access_opened() -> None:
    op = OpDecl("read", "look")
    assert (op.undo, op.destination, op.opens_access) == (None, "none", False)
    assert not op.changes


@pytest.mark.parametrize("effect", CHANGES)
def test_every_effect_but_read_is_a_change(effect: OpEffect) -> None:
    op = OpDecl(effect, "act", NOT_UNDOABLE, destination="target")
    assert op.changes and not op.opens_access


@pytest.mark.parametrize("effect", CHANGES)
def test_a_change_that_declares_no_undo_is_refused(effect: OpEffect) -> None:
    with pytest.raises(DeclarationRefused) as refused:
        OpDecl(effect, "act", destination="target")
    assert refused.value.code == "change_without_undo"


@pytest.mark.parametrize("effect", CHANGES)
def test_a_change_with_no_destination_is_refused(effect: OpEffect) -> None:
    with pytest.raises(DeclarationRefused) as refused:
        OpDecl(effect, "act", NOT_UNDOABLE)
    assert refused.value.code == "change_without_destination"


@pytest.mark.parametrize("code", ["Rename", "rename day", "rename-day", "1st_rename", ""])
def test_an_operation_code_that_is_not_a_lowercase_code_is_refused(code: str) -> None:
    with pytest.raises(DeclarationRefused) as refused:
        OpDecl("read", code)
    assert refused.value.code == "code_malformed"


def test_an_operation_code_of_lowercase_letters_digits_and_underscores_is_kept() -> None:
    assert OpDecl("read", "rename_day_2").code == "rename_day_2"


def test_a_tool_carries_a_name_a_summary_and_one_operation_with_its_code() -> None:
    assert [f.name for f in fields(ToolDecl)] == ["name", "summary", "op"]
    assert [f.name for f in fields(OpDecl)] == [
        "effect", "code", "undo", "destination", "opens_access",
    ]  # fmt: skip
    assert (TOOL.summary, TOOL.op.code) == ("Give a note new words.", "edit_note")


def test_not_undoable_declares_the_undo_how_none() -> None:
    assert NOT_UNDOABLE.how == "none"
    assert UndoDecl("none") == NOT_UNDOABLE, "one value, not a second kind of undo"


def test_the_package_exports_undo_how_as_the_type_of_an_undo() -> None:
    assert "UndoHow" in extend.__all__
    assert get_args(UndoHow) == ("restore", "none", "take_down")
    assert get_type_hints(UndoDecl)["how"] == UndoHow
