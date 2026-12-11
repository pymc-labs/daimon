"""No Daimon message in Discord draws a coloured stripe down its side.

Derick decided (2026-12-10) that Daimon's Discord cards are boxes with no
stripe: a Components V2 container without an accent colour, built by
`daimon.adapters.discord.card` (bot) and `daimon.adapters.mcp.tools.discord._card`
(MCP server) from `daimon.core.discord_card`. An embed always draws a stripe,
and a container's accent colour is one. This test reads every Discord path's
source and fails on an embed, an accent colour, or a raw payload that would
bring either back. Answers stay plain messages, so their link previews work.
"""

from __future__ import annotations

import ast
from pathlib import Path

from daimon.core.discord_card import (
    COMPONENTS_V2_FLAG,
    card_blocks,
    card_message_body,
    component_text,
)

_ROOT = Path(__file__).resolve().parents[2]

#: Every package whose code can put a message in Discord.
_SOURCES = (
    _ROOT / "packages/adapters/discord/daimon",
    _ROOT / "packages/adapters/mcp/daimon",
    _ROOT / "packages/core/daimon",
)

_ACCENT_KEYWORDS = frozenset({"accent_colour", "accent_color"})
_ACCENT_KEYS = frozenset({"accent_color", "accent_colour"})


def _python_files() -> list[Path]:
    files = [path for root in _SOURCES for path in root.rglob("*.py")]
    assert len(files) > 100, "the scan found too few files to prove anything"
    return files


def _offences(tree: ast.AST) -> list[tuple[int, str]]:
    found: list[tuple[int, str]] = []
    for node in ast.walk(tree):
        if isinstance(node, ast.Call):
            func = node.func
            name = func.attr if isinstance(func, ast.Attribute) else getattr(func, "id", "")
            owner = func.value if isinstance(func, ast.Attribute) else None
            if name == "Embed" or (
                name == "from_dict"
                and isinstance(owner, ast.Attribute | ast.Name)
                and (getattr(owner, "attr", None) or getattr(owner, "id", None)) == "Embed"
            ):
                found.append((node.lineno, "builds a Discord embed"))
            for keyword in node.keywords:
                if keyword.arg in _ACCENT_KEYWORDS and not (
                    isinstance(keyword.value, ast.Constant) and keyword.value.value is None
                ):
                    found.append((node.lineno, f"sets {keyword.arg}"))
        elif isinstance(node, ast.Dict):
            keys = {
                key.value: value
                for key, value in zip(node.keys, node.values, strict=True)
                if isinstance(key, ast.Constant)
            }
            for key in keys.keys() & _ACCENT_KEYS:
                found.append((node.lineno, f"puts {key} in a payload"))
            embeds = keys.get("embeds")
            if isinstance(embeds, ast.List) and embeds.elts:
                found.append((node.lineno, "puts an embed in a payload"))
            if "color" in keys and keys.keys() & {"title", "description", "footer"}:
                found.append((node.lineno, "builds a raw embed"))
    return found


def test_no_discord_path_draws_a_stripe() -> None:
    problems = [
        f"{path.relative_to(_ROOT)}:{line}: {what}"
        for path in _python_files()
        for line, what in _offences(ast.parse(path.read_text(), filename=str(path)))
    ]
    assert not problems, (
        "Daimon's Discord cards have no stripe: use daimon.adapters.discord.card "
        "(or the MCP copy) instead.\n" + "\n".join(problems)
    )


def test_the_scan_catches_each_kind_of_stripe() -> None:
    """A positive control: each banned shape is reported."""
    source = "\n".join(
        [
            "discord.Embed(title='x', color=1)",
            "Embed(description='y')",
            "discord.Embed.from_dict(payload)",
            "discord.ui.Container(text, accent_colour=theme.RED)",
            "body = {'type': 17, 'accent_color': 0xFF0000}",
            "discord.ui.Container(text, accent_colour=None)",
            "body = {'embeds': [embed]}",
            "embed = {'title': 't', 'color': 0xFF0000}",
            "body = {'embeds': []}",
        ]
    )
    lines = sorted({line for line, _ in _offences(ast.parse(source))})
    assert lines == [1, 2, 3, 4, 5, 7, 8]


def test_a_card_is_a_box_without_a_stripe() -> None:
    body = card_message_body(
        "Daimon can now read the repos you picked.",
        title="GitHub is connected",
        footer="Expires 15:42.",
    )
    assert body["flags"] == COMPONENTS_V2_FLAG
    assert body["content"] is None and body["embeds"] == []
    (container,) = body["components"]
    assert container["type"] == 17 and "accent_color" not in container
    assert component_text(body["components"]) == [
        "### GitHub is connected\nDaimon can now read the repos you picked.",
        "-# Expires 15:42.",
    ]


def test_a_long_card_keeps_its_title_and_footer() -> None:
    blocks = card_blocks(
        "x" * 10_000, title="Title", fields=[("Field", "y" * 10_000)], footer="f" * 5_000
    )
    assert blocks[0].startswith("### Title") and blocks[-1].startswith("-# f")
    assert len(blocks) <= 3 and sum(map(len, blocks)) <= 3800
