"""The canary reads Daimon's reply in each shape Daimon posts it."""

from __future__ import annotations

import importlib.util
import sys
from pathlib import Path
from types import ModuleType
from typing import Any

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
    assert not canary.working({"content": text})
    assert not canary.finishing({"content": text})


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
    assert canary.working({"content": text})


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
    assert canary.working(card)
    assert not canary.answered(words)


def _box(text: str) -> dict[str, object]:
    block = {"type": 10, "content": text}
    return {"content": "", "flags": 1 << 15, "components": [{"type": 17, "components": [block]}]}


DONE_BOX = _box("Done.")
SUMMARY = {"content": f"-# qa-openai{GAP}12s{GAP}$146.28 left"}


def test_a_finished_card_is_not_an_answer() -> None:
    assert canary.finishing(DONE_BOX) and canary.finishing(SUMMARY)
    assert not canary.working(DONE_BOX)


class _Clock:
    def __init__(self) -> None:
        self.now = 1000.0

    def time(self) -> float:
        return self.now

    def sleep(self, seconds: float) -> None:
        self.now += seconds


class _Thread:
    """A Discord thread whose messages change on each poll (newest first, as Discord sends)."""

    def __init__(self, polls: list[list[dict[str, Any]]]) -> None:
        self.polls = polls

    def call(self, method: str, path: str, payload: object = None) -> object:
        if method == "POST":
            return {"id": "1"}
        shown = self.polls.pop(0) if len(self.polls) > 1 else self.polls[0]
        return [{"author": {"id": canary.DAIMON_BOT}, **m} for m in reversed(shown)]


def _ask(polls: list[list[dict[str, Any]]], monkeypatch: pytest.MonkeyPatch) -> Any:
    clock = _Clock()
    monkeypatch.setattr(canary, "time", clock)
    check = canary.Check("anthropic", "9")
    canary.ask(_Thread(polls), check, "t", wait_s=180)
    return check


def test_the_answer_after_a_finished_card_is_judged(monkeypatch: pytest.MonkeyPatch) -> None:
    answer = {"content": f"done\n-# qa{GAP}2s"}
    check = _ask([[DONE_BOX], [SUMMARY], [DONE_BOX, answer]], monkeypatch)
    assert check.problem is None and check.reply == answer["content"]


@pytest.mark.parametrize("card", [DONE_BOX, SUMMARY], ids=["done-box", "bare-summary"])
def test_a_finished_card_alone_is_judged_after_the_grace(
    card: dict[str, object], monkeypatch: pytest.MonkeyPatch
) -> None:
    check = _ask([[card]], monkeypatch)
    assert check.problem == "Daimon finished without posting an answer"
    assert check.seconds is not None and check.seconds < 60, "fails well before the timeout"


def test_an_error_card_fails_at_once(monkeypatch: pytest.MonkeyPatch) -> None:
    check = _ask([[_box("Daimon couldn't do it.\nRef X")]], monkeypatch)
    assert check.problem and check.seconds == 5
