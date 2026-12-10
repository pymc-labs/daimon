"""Every place a person deletes their account says the same about copied Discord history, from
one helper each: `copied_history_lines` before (through `delete_scope_lines`) and
`copied_history_done` after. Only an account with copied history sees them."""

from __future__ import annotations

import ast
import json
import uuid
from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest
from daimon.adapters.discord.privacy_panel.cascade import build_cascade_preview_container
from daimon.adapters.discord.privacy_panel.embeds import build_post_delete_container
from daimon.adapters.slack.privacy_panel.views import build_delete_modal, build_post_delete_view
from daimon.adapters.teams.privacy_card import confirm_card, post_delete_card
from daimon.adapters.web.profile import delete_preview_out, deleted_out
from daimon.core.privacy import (
    PurgePreview,
    PurgePreviewRow,
    copied_history_done,
    copied_history_lines,
)
from daimon.core.purge import AccountPurgeResult, PurgeReport

ROOT = Path(__file__).resolve().parents[2]
BOT = "daimon"
_ID = uuid.UUID(int=1)


def _text(rendered: Any) -> str:
    """Every string a renderer's output carries, joined: a Discord view's text, a Block Kit
    view's or a card's JSON, or the web's model."""
    if hasattr(rendered, "walk_children"):
        return "\n".join(str(getattr(c, "content", "")) for c in rendered.walk_children())
    if hasattr(rendered, "model_dump"):
        rendered = rendered.model_dump(mode="json", by_alias=True, exclude_none=True)
    return json.dumps(rendered, ensure_ascii=False).replace("\\n", "\n")


def _preview(copied: int) -> PurgePreview:
    row = PurgePreviewRow(count=0, example=None)
    values = dict.fromkeys(PurgePreview.model_fields, row)
    return PurgePreview(**{**values, "copied_history": PurgePreviewRow(count=copied, example=None)})


PATHS: dict[str, tuple[Callable[[PurgePreview], Any], Callable[[AccountPurgeResult], Any]]] = {
    "discord": (
        lambda p: build_cascade_preview_container(p, bot_display_name=BOT),
        lambda r: build_post_delete_container(r, bot_display_name=BOT),
    ),
    "slack": (
        lambda p: build_delete_modal(p, account_id=_ID, user_name="mara", view_id="v"),
        lambda r: build_post_delete_view(r, display_name=BOT),
    ),
    "teams": (
        lambda p: confirm_card(p, account_id=_ID, name="mara", bot=BOT),
        lambda r: post_delete_card(r, bot=BOT),
    ),
    "web": (lambda p: delete_preview_out(p, (), enabled=True), deleted_out),
}


@pytest.mark.parametrize("platform", sorted(PATHS))
def test_each_delete_path_says_what_happens_to_copied_history(platform: str) -> None:
    before, after = PATHS[platform]
    shown = _text(before(_preview(1)))
    name = "Daimon" if platform == "web" else BOT
    assert all(line in shown for line in copied_history_lines(name)), shown
    [done] = copied_history_done(True)
    assert done in _text(after(AccountPurgeResult(db=PurgeReport(), copied_history=True)))

    assert "Discord" not in _text(before(_preview(0)))
    assert "Discord" not in _text(after(AccountPurgeResult(db=PurgeReport())))


def test_every_path_that_deletes_an_account_is_checked_here() -> None:
    """The modules outside tests that call `purge_account` are the four places above."""
    callers = {
        path.relative_to(ROOT).parts[2]
        for path in (ROOT / "packages").rglob("*.py")
        if "tests" not in path.parts
        and "purge_account" in (source := path.read_text())
        and any(
            isinstance(node, ast.Call)
            and getattr(node.func, "id", getattr(node.func, "attr", None)) == "purge_account"
            for node in ast.walk(ast.parse(source))
        )
    }
    assert callers == set(PATHS)
