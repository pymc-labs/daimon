"""The canary reads Daimon's reply in each shape Daimon posts it."""

from __future__ import annotations

import importlib.util
import sys
from pathlib import Path
from types import ModuleType

import pytest


def _canary() -> ModuleType:
    path = Path(__file__).resolve().parents[1] / "scripts" / "canary.py"
    spec = importlib.util.spec_from_file_location("canary_script", path)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module  # its dataclass looks itself up here
    spec.loader.exec_module(module)
    return module


canary = _canary()
GAP = "  "


@pytest.mark.parametrize(
    "text",
    [
        "done",
        "Done.",
        f"done\n-# qa-chadmin{GAP}20s{GAP}$0.003 used",
        f"-# Research\ndone\n-# Research{GAP}3s",
    ],
    ids=["bare", "punctuated", "summary-line", "name-line"],
)
def test_the_answer_counts_with_or_without_its_small_lines(text: str) -> None:
    assert canary.answered(text)
    assert not canary.in_progress(text)


@pytest.mark.parametrize(
    "text",
    [
        f"**Thinking**{GAP}0s\n-# Haiku 5.5{GAP}/model to change",
        f"-# Research\n**Working on it…**{GAP}12s\n> drafting",
        "Thinking…",
        "**Queued — waiting for a free slot…**",
    ],
    ids=["plain-card", "plain-card-name-line", "old-placeholder", "queued"],
)
def test_the_working_card_is_skipped_not_judged(text: str) -> None:
    assert canary.in_progress(text)


def test_a_card_is_read_from_its_components() -> None:
    card = {
        "content": "",
        "flags": 1 << 15,
        "components": [
            {"type": 17, "components": [{"type": 10, "content": "Daimon couldn't do it.\nRef X"}]}
        ],
    }
    text = canary.words(card)
    assert text == "Daimon couldn't do it.\nRef X", "an error card is a reply, not silence"
    assert not canary.answered(text)


def test_the_working_card_as_a_card_is_skipped_not_judged() -> None:
    """The working card is a card: its text and Stop sit in a container, with no content."""
    stop = {"type": 1, "components": [{"type": 2, "style": 2, "label": "Stop", "custom_id": "x"}]}
    text = {"type": 10, "content": f"**Working on it…**{GAP}12s\n> drafting\n-# Haiku 5.5"}
    card = {
        "content": "",
        "flags": 1 << 15,
        "components": [{"type": 17, "components": [text, {"type": 14}, stop]}],
    }
    words = canary.words(card)
    assert "Stop" not in words, "a button's label is not the card's words"
    assert canary.in_progress(words)
    assert not canary.answered(words)
