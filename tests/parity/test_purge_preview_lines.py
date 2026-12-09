"""Every place that shows a person what deleting their data removes shows their accounts at
other tools.

The adapters' functions that take a `PurgePreview` are found from the source: each is a
renderer listed in `RENDERERS`, or in `NOT_RENDERERS` with the reason it shows nothing of its
own. Each renderer is then given a preview holding only accounts at other tools, and must
show them counted in a person's words. The web app's dialog gets the core's lines verbatim
(`held_lines`); `packages/adapters/web/tests/test_profile_routes.py` reads them through its
route.
"""

from __future__ import annotations

import ast
import json
import re
import uuid
from collections.abc import Callable
from pathlib import Path

import discord
import pytest
from daimon.adapters.discord.privacy_panel.cascade import build_cascade_preview_container
from daimon.adapters.slack.privacy_panel.views import build_delete_modal, build_export_result_view
from daimon.adapters.teams.privacy_card import confirm_card, export_card
from daimon.core.privacy import PurgePreview, PurgePreviewRow, held_lines, summary_line

_REPO = Path(__file__).resolve().parents[2]
_ADAPTERS = _REPO / "packages" / "adapters"


def _discord(preview: PurgePreview) -> str:
    container = build_cascade_preview_container(preview)
    return "\n".join(c.content for c in container.children if isinstance(c, discord.ui.TextDisplay))


#: (file, function) -> how to render a preview with it, as text.
RENDERERS: dict[tuple[str, str], Callable[[PurgePreview], str]] = {
    (
        "discord/daimon/adapters/discord/privacy_panel/cascade.py",
        "build_cascade_preview_container",
    ): (_discord),
    ("slack/daimon/adapters/slack/privacy_panel/views.py", "build_delete_modal"): lambda p: (
        json.dumps(build_delete_modal(p, account_id=uuid.uuid4(), user_name="ada", view_id="V"))
    ),
    ("teams/daimon/adapters/teams/privacy_card.py", "confirm_card"): lambda p: confirm_card(
        p, account_id=uuid.uuid4(), name="ada"
    ).model_dump_json(),
    ("teams/daimon/adapters/teams/privacy_card.py", "export_card"): lambda p: export_card(
        p, bot="daimon"
    ).model_dump_json(),
}
#: The Slack panel's export modal shows `summary_line`, built in its action handler.
SUMMARIES: dict[str, Callable[[PurgePreview], str]] = {
    "slack export": lambda p: json.dumps(build_export_result_view(summary=summary_line(p))),
    "web app delete dialog": lambda p: "\n".join(held_lines(p)),
}
#: Functions that take a preview and show none of its held data themselves, and why.
NOT_RENDERERS: dict[tuple[str, str], str] = {
    ("discord/daimon/adapters/discord/privacy_panel/cascade.py", "__init__"): (
        "the view around build_cascade_preview_container, which renders the preview"
    ),
    ("slack/daimon/adapters/slack/privacy_panel/views.py", "_cascade_blocks"): (
        "build_delete_modal's own blocks, rendered through it"
    ),
    ("teams/daimon/adapters/teams/privacy_card.py", "_will_happen"): (
        "confirm_card's lines, rendered through it"
    ),
    ("web/daimon/adapters/web/profile.py", "_kept"): (
        "what stays after deleting; the held lines are held_lines, checked in SUMMARIES"
    ),
}


def _takes_a_preview(fn: ast.FunctionDef | ast.AsyncFunctionDef) -> bool:
    params = [*fn.args.posonlyargs, *fn.args.args, *fn.args.kwonlyargs]
    return any(
        p.annotation is not None and ast.unparse(p.annotation) == "PurgePreview" for p in params
    )


def _found() -> set[tuple[str, str]]:
    found: set[tuple[str, str]] = set()
    for path in _ADAPTERS.glob("*/daimon/**/*.py"):
        source = path.read_text(encoding="utf-8")
        if "PurgePreview" not in source:
            continue
        for node in ast.walk(ast.parse(source)):
            if isinstance(node, ast.FunctionDef | ast.AsyncFunctionDef) and _takes_a_preview(node):
                found.add((path.relative_to(_ADAPTERS).as_posix(), node.name))
    return found


def test_every_function_that_takes_a_preview_is_checked_or_has_a_reason() -> None:
    found, listed = _found(), {*RENDERERS, *NOT_RENDERERS}
    assert found - listed == set(), "a new renderer of PurgePreview: add it to RENDERERS"
    assert listed - found == set(), "a listed function no longer takes a PurgePreview"


def _preview(count: int) -> PurgePreview:
    none = PurgePreviewRow(count=0, example=None)
    rows = {name: none for name in PurgePreview.model_fields}
    return PurgePreview(**rows | {"outside_accounts": PurgePreviewRow(count=count, example=None)})


@pytest.mark.parametrize("name", [*(f"{f}:{fn}" for f, fn in RENDERERS), *SUMMARIES])
@pytest.mark.parametrize(
    ("count", "words"), [(1, "1 account at another tool"), (2, "2 accounts at other tools")]
)
def test_each_renderer_shows_accounts_at_other_tools(name: str, count: int, words: str) -> None:
    by_name = {f"{f}:{fn}": render for (f, fn), render in RENDERERS.items()} | SUMMARIES
    text = re.sub(r"[*_`]", "", by_name[name](_preview(count)))

    assert words in text, f"{name} must show the person's accounts at other tools: {text}"
