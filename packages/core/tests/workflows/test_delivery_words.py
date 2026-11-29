"""Every note a workflow post can settle with has words, and an ask keeps to its platform's limits."""

from __future__ import annotations

import ast
import re
from pathlib import Path

import pytest
from daimon.core.delivery import (
    FILES_FAILED,
    NOT_SENT,
    NOTE_WORDS,
    PLATFORM_LIMITS,
    REFUSALS,
    fit,
    not_posted,
    note_words,
)

ROOT = Path(__file__).resolve().parents[4]
ADAPTERS = ROOT / "packages" / "adapters"
POSTERS = [
    *ADAPTERS.glob("*/daimon/adapters/*/workflow_delivery.py"),
    ROOT / "packages/core/daimon/core/workflows/delivery.py",
]
NOTE = re.compile(r"[a-z]+(_[a-z]+)+")


def _notes(path: Path) -> set[str]:
    """The note-shaped literals a poster returns, passes as `note=` or hands `_skipped`."""
    found: set[str] = set()
    for node in ast.walk(ast.parse(path.read_text())):
        literal: ast.expr | None = None
        if isinstance(node, ast.Return) or isinstance(node, ast.keyword) and node.arg == "note":
            literal = node.value
        elif isinstance(node, ast.Call) and getattr(node.func, "id", "") == "_skipped":
            literal = node.args[0] if node.args else None
        if (
            isinstance(literal, ast.Constant)
            and isinstance(literal.value, str)
            and NOTE.fullmatch(literal.value)
        ):
            found.add(literal.value)
    return found


def test_every_note_a_post_can_settle_with_has_words() -> None:
    named = {*REFUSALS, NOT_SENT, FILES_FAILED, "post_failed", "tenant_archived"}
    found = {n for path in POSTERS for n in _notes(path)}
    assert len(POSTERS) == 4, "Discord, Slack, Teams and the core rules are all read"
    missing = sorted((named | found) - set(NOTE_WORDS))
    assert not missing, f"notes with no words in NOTE_WORDS: {missing}"


def test_a_note_reads_as_words_and_an_unknown_one_still_reads() -> None:
    assert note_words("creator_cannot_post") == "the person the run runs as cannot post there"
    assert note_words("invoker_not_allowed", who="Sam") == (
        "Sam is no longer allowed to use Daimon in this workspace"
    ), "the speaker who left is named"
    assert not_posted("dm_disabled") == "The post did not go: direct messages are off here."
    assert not_posted("never_heard_of_it") == "The post did not go."


def test_no_ask_cuts_its_buttons_fields_or_choices_by_a_literal() -> None:
    """The caps are `PLATFORM_LIMITS`, read through `fit`, so a cut is logged and keeps the primary."""
    counted = {"fields", "choices", "buttons", "elements", "routes"}
    for path in ADAPTERS.glob("*/daimon/adapters/*/workflow_asks.py"):
        for node in ast.walk(ast.parse(path.read_text())):
            if not (isinstance(node, ast.Subscript) and isinstance(node.slice, ast.Slice)):
                continue
            upper, base = node.slice.upper, node.value
            base = base.func if isinstance(base, ast.Call) else base  # `answers.buttons(ask)[:5]`
            name = getattr(base, "attr", getattr(base, "id", ""))
            literal = isinstance(upper, ast.Constant) and isinstance(upper.value, int)
            assert not (literal and name in counted), (
                f"{path.name}:{node.lineno} cuts `{name}` by a literal; use PLATFORM_LIMITS and fit"
            )


@pytest.mark.parametrize("platform", ["discord", "slack", "teams"])
def test_every_platform_has_limits(platform: str) -> None:
    assert PLATFORM_LIMITS[platform].text > 0


def test_a_cut_of_buttons_keeps_the_primary_last() -> None:
    routes = ["a", "b", "c", "d", "e", "f", "primary"]
    kept = fit(routes, 5, what="routes", platform="discord", keep_last=True)
    assert kept == ["a", "b", "c", "d", "primary"], "the primary is the last button and stays"
    assert fit(["x"], 5, what="routes", platform="discord") == ["x"]
