"""Show links to sandbox files as plain labels in chat answers."""

import re

from daimon.core.sandbox_paths import CLAUDE, CLAUDE_SCRATCH, CLAUDE_UPLOADS, WORKSPACE

_FOLDERS = "|".join(
    re.escape(path)
    for path in (CLAUDE.outputs, CLAUDE.work, CLAUDE_UPLOADS, CLAUDE_SCRATCH, WORKSPACE.work)
)
_CODE_OR_LINK = re.compile(
    r"^[ \t>]*(?P<fence>`{3,})[^`\n]*(?:\n|\Z).*?(?:^[ \t>]*(?P=fence)`*[ \t]*\r?$|\Z)"
    r"|^[ \t>]*(?P<tilde>~{3,})[^\n]*(?:\n|\Z).*?(?:^[ \t>]*(?P=tilde)~*[ \t]*\r?$|\Z)"
    # Consume runs of non-closing backticks whole, and stop at a blank line.
    r"|(?<!`)(?P<ticks>`{1,2})(?!`)(?:[^`\n]++|\n(?![ \t\r]*\n)|(?!(?P=ticks)(?!`))`++)*+"
    r"(?P=ticks)(?!`)"
    rf"|!?\[(?P<label>[^\[\]\r\n]*)\]\((?P<angle><)?(?:{_FOLDERS})"
    r"(?:/(?(angle)[^<>\r\n]*|[^\s()<>]*))?(?(angle)>)\)",
    re.MULTILINE | re.DOTALL,
)


def display_reply_links(text: str) -> str:
    """Replace sandbox links while preserving inline code and fenced blocks."""
    if "](/" not in text and "](</" not in text:
        return text
    return _CODE_OR_LINK.sub(
        lambda match: match[0] if match["label"] is None else match["label"], text
    )
