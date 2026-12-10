"""Every place that shows a person what deleting their data removes, or what it removed,
shows their accounts at other tools.

The adapters' functions that take a `PurgePreview` (before a delete) or an
`AccountPurgeResult` (after it) are found from the source: each is a renderer listed in
`RENDERERS` or `AFTER_DELETE`, or in `NOT_RENDERERS` with the reason it shows nothing of its
own. Each renderer is then given only accounts at other tools, and must show them counted in
a person's words. The web app's dialog is checked as the model its route returns;
`packages/adapters/web/tests/test_profile_routes.py` reads it through the route. After a
delete the web app shows no counts: only what happens to copied Discord history, when there is
some (`tests/parity/test_copied_history_paths.py`), then it signs the person out.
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
from daimon.adapters.discord.privacy_panel.embeds import build_post_delete_container
from daimon.adapters.slack.privacy_panel.views import (
    build_delete_modal,
    build_export_result_view,
    build_post_delete_view,
)
from daimon.adapters.teams.privacy_card import confirm_card, export_card, post_delete_card
from daimon.adapters.web.profile import delete_preview_out
from daimon.core.privacy import PurgePreview, PurgePreviewRow, summary_line
from daimon.core.purge import AccountPurgeResult, PurgeReport

_REPO = Path(__file__).resolve().parents[2]
_ADAPTERS = _REPO / "packages" / "adapters"


def _text(container: discord.ui.Container[discord.ui.LayoutView]) -> str:
    return "\n".join(c.content for c in container.children if isinstance(c, discord.ui.TextDisplay))


def _discord(preview: PurgePreview) -> str:
    return _text(build_cascade_preview_container(preview))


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
    ("web/daimon/adapters/web/profile.py", "delete_preview_out"): lambda p: delete_preview_out(
        p, (), enabled=True
    ).model_dump_json(),
}
#: The Slack panel's export modal shows `summary_line`, built in its action handler.
SUMMARIES: dict[str, Callable[[PurgePreview], str]] = {
    "slack export": lambda p: json.dumps(build_export_result_view(summary=summary_line(p))),
}
#: (file, function) -> how to render what a delete removed with it, as text.
AFTER_DELETE: dict[tuple[str, str], Callable[[AccountPurgeResult], str]] = {
    ("discord/daimon/adapters/discord/privacy_panel/embeds.py", "build_post_delete_container"): (
        lambda r: _text(build_post_delete_container(r))
    ),
    ("slack/daimon/adapters/slack/privacy_panel/views.py", "build_post_delete_view"): lambda r: (
        json.dumps(build_post_delete_view(r))
    ),
    ("teams/daimon/adapters/teams/privacy_card.py", "post_delete_card"): lambda r: post_delete_card(
        r, bot="daimon"
    ).model_dump_json(),
}
#: Functions that take a preview or a result and show none of it themselves, and why.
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
        "what stays after deleting, a part of delete_preview_out, rendered through it"
    ),
    ("web/daimon/adapters/web/profile.py", "deleted_out"): (
        "no counts: only copied_history_done before the sign-out, checked on every path in "
        "tests/parity/test_copied_history_paths.py"
    ),
}


_SHOWN = ("PurgePreview", "AccountPurgeResult")


def _takes_what_is_shown(fn: ast.FunctionDef | ast.AsyncFunctionDef) -> bool:
    params = [*fn.args.posonlyargs, *fn.args.args, *fn.args.kwonlyargs]
    return any(p.annotation is not None and ast.unparse(p.annotation) in _SHOWN for p in params)


def _found() -> set[tuple[str, str]]:
    found: set[tuple[str, str]] = set()
    for path in _ADAPTERS.glob("*/daimon/**/*.py"):
        source = path.read_text(encoding="utf-8")
        if not any(name in source for name in _SHOWN):
            continue
        for node in ast.walk(ast.parse(source)):
            if isinstance(node, ast.FunctionDef | ast.AsyncFunctionDef) and _takes_what_is_shown(
                node
            ):
                found.add((path.relative_to(_ADAPTERS).as_posix(), node.name))
    return found


def test_every_function_that_takes_a_preview_or_a_result_is_checked_or_has_a_reason() -> None:
    found, listed = _found(), {*RENDERERS, *AFTER_DELETE, *NOT_RENDERERS}
    assert found - listed == set(), "a new renderer: add it to RENDERERS or AFTER_DELETE"
    assert listed - found == set(), "a listed function no longer takes a preview or a result"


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


@pytest.mark.parametrize("name", [f"{f}:{fn}" for f, fn in AFTER_DELETE])
@pytest.mark.parametrize(
    ("count", "words"), [(1, "1 account at another tool"), (2, "2 accounts at other tools")]
)
def test_each_message_after_a_delete_shows_accounts_at_other_tools(
    name: str, count: int, words: str
) -> None:
    by_name = {f"{f}:{fn}": render for (f, fn), render in AFTER_DELETE.items()}
    result = AccountPurgeResult(db=PurgeReport(outside_accounts=count))
    text = re.sub(r"[*_`]", "", by_name[name](result))

    assert words in text, f"{name} must say the person's accounts at other tools went: {text}"
