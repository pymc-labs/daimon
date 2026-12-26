"""One rule for a turn that died with its process: read the card and the finished text first.

`daimon.core.turn.orphan_card.decide_orphan_card` answers "leave the card alone",
"put the finished answer on it" or "mark it cut off". Every adapter whose boot
sweep edits a card calls it; none holds its own copy of the reader.
"""

from __future__ import annotations

import ast
from pathlib import Path

import pytest

_ROOT = Path(__file__).resolve().parents[2] / "packages" / "adapters"

#: Adapters that edit a turn's card after a restart, and where.
_CALLERS = {
    "discord": _ROOT / "discord/daimon/adapters/discord/bot.py",
    "slack": _ROOT / "slack/daimon/adapters/slack/boot_sweep.py",
}

#: Deliberate differences. Teams cannot read a 1:1 chat back, so its sweep cannot
#: look at a card first (`test_teams_deliberate_gaps.py`); the web app keeps no card.
_NO_CARD_READ = {
    "teams": _ROOT / "teams/daimon/adapters/teams/boot_sweep.py",
    "web": _ROOT / "web/daimon/adapters/web/boot_sweep.py",
}


def _names(path: Path) -> set[str]:
    tree = ast.parse(path.read_text())
    return {n.id for n in ast.walk(tree) if isinstance(n, ast.Name)} | {
        n.attr for n in ast.walk(tree) if isinstance(n, ast.Attribute)
    }


@pytest.mark.parametrize("platform", sorted(_CALLERS))
def test_the_sweep_asks_the_shared_rule(platform: str) -> None:
    assert "decide_orphan_card" in _names(_CALLERS[platform])


def test_no_adapter_keeps_its_own_reader_of_the_finished_text() -> None:
    for path in _ROOT.glob("*/daimon/adapters/*/*.py"):
        defined = {
            n.name
            for n in ast.walk(ast.parse(path.read_text()))
            if isinstance(n, ast.FunctionDef | ast.AsyncFunctionDef)
        }
        assert "completed_orphan_text" not in defined, path


@pytest.mark.parametrize("platform", sorted(_NO_CARD_READ))
def test_the_platforms_that_cannot_read_a_card_are_listed(platform: str) -> None:
    assert "decide_orphan_card" not in _names(_NO_CARD_READ[platform])
