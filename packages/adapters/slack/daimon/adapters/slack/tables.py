"""Slack native table blocks, bounded by the shared parser's cell/row limits."""

from __future__ import annotations

from typing import Any

from daimon.core.slack_mrkdwn import answer_chunks, escape_markdown_block
from daimon.core.tables import MarkdownTable, render_tables


async def table_block(table: MarkdownTable) -> dict[str, Any]:
    return {
        "type": "table",
        "rows": [
            [{"type": "raw_text", "text": cell} for cell in row]
            for row in (table.headers, *table.rows)
        ],
        "column_settings": [{"align": align, "is_wrapped": True} for align in table.alignments],
    }


async def render_slack_tables(
    text: str, *, enabled: bool = False, ping_people: bool = True
) -> list[tuple[str, dict[str, Any]]]:
    """*text* as the messages to send, in order.

    With *ping_people* off, channel links stay live and a mention of a person
    still in *text* is shown as written, so the messages ping nobody.
    """

    async def hook(table: MarkdownTable) -> tuple[str, dict[str, Any]]:
        return escape_markdown_block(table.raw, preserve_mentions=False), await table_block(table)

    output: list[tuple[str, dict[str, Any]]] = []
    parts = await render_tables(text, hook=hook if enabled else None)
    if all(isinstance(part, str) for part in parts):
        return [
            (chunk, {"type": "markdown", "text": chunk})
            for chunk in answer_chunks(text, ping_people=ping_people)
        ]
    for part in parts:
        if isinstance(part, str):
            if not part.strip():
                continue
            for chunk in answer_chunks(part, ping_people=ping_people):
                output.append((chunk, {"type": "markdown", "text": chunk}))
        else:
            # Each table gets its own message, keeping the 10,000-cell-character
            # budget per message and preserving order with surrounding prose.
            output.append(part)
    return output
