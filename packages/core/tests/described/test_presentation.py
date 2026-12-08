"""Every card the owner's rule asks with is worded by an authored presentation, never a fallback.

The real table's parts on the owner's rule (the notebook family's) each have one; a made-up
table shows the check finds a part left unworded. Exact words are asserted per family: the
notebook cards in `packages/adapters/mcp/tests/test_notebook_approval.py`.
"""

import ast
from collections.abc import Iterator, Mapping
from pathlib import Path

from daimon.core.described.facts import Today
from daimon.core.described.presentation import PRESENTATIONS, Presentation, presentation_for
from daimon.core.described.shape import Args, Described, Part
from daimon.core.described.table import TABLE
from daimon.core.extend import NOT_UNDOABLE, OpDecl, ToolDecl

PRESENTATION = Path(__file__).resolve().parents[2] / "daimon/core/described/presentation.py"
Presentations = Mapping[tuple[str, str | None], Presentation]


def _owner_parts(table: Mapping[str, Described]) -> Iterator[tuple[str, str | None]]:
    """Every part, and every tool with no parts, that can be on the owner's rule."""
    for name, described in sorted(table.items()):
        if not described.parts and described.rule == "owner":
            yield name, None
        for part in described.parts:
            if part.rule == "owner":
                yield name, part.name


def _unworded(table: Mapping[str, Described], presentations: Presentations) -> list[str]:
    """What has no presentation, or one that gives no title or no line on a sample."""
    found: list[str] = []
    for name, part in _owner_parts(table):
        presentation = presentation_for(name, part, presentations=presentations)
        if presentation is None:
            found.append(f"{name}/{part}: no presentation")
            continue
        described = table[name]
        samples = [
            s for s in described.samples if (p := described.picked(s)) is None or p.name == part
        ]
        if not samples:
            found.append(f"{name}/{part}: no sample to word")
        for sample in samples:
            if not presentation.title(sample) or not presentation.lines(sample):
                found.append(f"{name}/{part}: no title or no line for {dict(sample)}")
    return found


def _send(code: str) -> OpDecl:
    return OpDecl("send", code, NOT_UNDOABLE, destination="recipients")


def _to(arguments: Args) -> str:
    return "outside" if arguments.get("to") != "inside" else "inside"


MADE_UP = Described(
    tool=ToolDecl("share_made_up", "Share a note.", _send("note_out")),
    family="made_up",
    today=Today(),
    owner_feature="made_up_owner_rule",
    parts=(
        Part("inside", OpDecl("send", "note_in", NOT_UNDOABLE, destination="target")),
        Part("outside", _send("note_out"), rule="owner"),
    ),
    pick=_to,
    samples=({"to": "inside"}, {"to": "partner@example.org"}),
)


def _title(arguments: Args) -> str:
    return f"Share a note with {arguments.get('to')}?"


def _lines(arguments: Args) -> tuple[str, ...]:
    return ("It leaves the company.", f"To: {arguments.get('to')}")


def test_every_owner_part_has_an_authored_presentation() -> None:
    """Every part on the owner's rule, and every tool with no parts on it, has a
    `PRESENTATIONS` entry that words each of its samples with a title and a line."""
    assert _unworded(TABLE, PRESENTATIONS) == []

    worded: Presentations = {("share_made_up", "outside"): Presentation(title=_title, lines=_lines)}
    assert _unworded({"share_made_up": MADE_UP}, {}) == ["share_made_up/outside: no presentation"]
    assert _unworded({"share_made_up": MADE_UP}, worded) == [], "the inside part asks nobody"
    empty: Presentations = {
        ("share_made_up", "outside"): Presentation(title=_title, lines=lambda _: ())
    }
    assert _unworded({"share_made_up": MADE_UP}, empty) == [
        "share_made_up/outside: no title or no line for {'to': 'partner@example.org'}"
    ]


def test_presentations_use_no_fallback_words() -> None:
    """The presentation module reads neither the in-turn card's prompt nor its generic
    details, whose labels come from argument names, and so cannot reach the generic title
    made from a tool's name: it imports nothing from `daimon.core.confirmation`."""
    tree = ast.parse(PRESENTATION.read_text())
    called = {
        node.func.id if isinstance(node.func, ast.Name) else getattr(node.func, "attr", "")
        for node in ast.walk(tree)
        if isinstance(node, ast.Call)
    }
    imported = {
        node.module
        for node in ast.walk(tree)
        if isinstance(node, ast.ImportFrom) and node.module is not None
    } | {
        alias.name
        for node in ast.walk(tree)
        if isinstance(node, ast.Import)
        for alias in node.names
    }
    assert not called & {"prompt_for_tool_call", "_generic_details"}
    assert not any(module.startswith("daimon.core.confirmation") for module in imported)
