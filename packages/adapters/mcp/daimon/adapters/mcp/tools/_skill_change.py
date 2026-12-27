"""One path for the tools that change what an agent's skills say.

Each shows a plan first and writes only on the call that names the plan's hash, which a
person approves on a card. The plan is read again at the write, and a plan that changed
since it was shown writes nothing.
"""

from __future__ import annotations

import hashlib
from dataclasses import dataclass

from daimon.adapters.mcp.auth.resolver import AuthIdentity
from daimon.adapters.mcp.runtime import McpRuntime
from daimon.adapters.mcp.tools._card import CARDS_OFF, require_card
from fastmcp.exceptions import ToolError


@dataclass(frozen=True)
class Plan:
    """What a change would do, in words a person reads, and the hash that names it."""

    text: str
    hash: str


async def is_confirmed_write(
    runtime: McpRuntime,
    auth: AuthIdentity,
    *,
    tool: str,
    content_hash: str | None,
    origin_context_id: str | None,
) -> str | None:
    """For a write, require the card. For a preview, None when a person can approve it on a
    card here, else why not and where to do it instead.

    A preview is refused at once when cards are off, since the write could not follow.
    """
    if content_hash is None:
        if not runtime.settings.tool_safety.enabled:
            raise ToolError(CARDS_OFF)
        from daimon.adapters.mcp.tools.skill_uploads import no_card_step  # it imports skills

        return await no_card_step(
            runtime, auth, tool_name=tool, origin_context_id=origin_context_id
        )
    await require_card(runtime, auth, tool_name=tool, origin_context_id=origin_context_id)
    return None


def refuse_if_changed(
    tool: str, plan: Plan, *, content_hash: str | None, preview: str | None
) -> None:
    """Raise unless `plan` is exactly the one the person was shown and approved."""
    if plan.hash != content_hash or plan.text != preview:
        raise ToolError(changed_message(tool))


def changed_message(tool: str) -> str:
    """One refusal for a change that went stale before it was written."""
    return (
        f"This changed since it was shown, so nothing was changed. Call {tool} "
        "without content_hash to see it again."
    )


def next_step(tool: str, plan: Plan) -> str:
    """What the agent says and does after a preview."""
    return (
        f"Nothing is changed yet. {plan.text} Show this to the person. Only after they say "
        f"yes, call {tool} again with the same arguments, content_hash='{plan.hash}', "
        "preview set to the plan above unchanged, and your origin_context_id; they approve "
        "it once more on a card."
    )


def files_hash(files: dict[str, str | None]) -> str:
    """A hash of every file's path and text; a null file (kept as it is) differs from empty."""
    body = hashlib.sha256()
    for path in sorted(files):
        text = files[path]
        body.update(path.encode())
        body.update(b"\0" if text is None else b"\1" + text.encode())
        body.update(b"\2")
    return body.hexdigest()


def files_text(files: dict[str, str | None]) -> str:
    """The files of an edit in words: totals first, then the ones written and the ones kept."""
    written = sorted(path for path, text in files.items() if text is not None)
    kept = sorted(path for path, text in files.items() if text is None)

    def count(names: list[str]) -> str:
        return f"{len(names)} file{'' if len(names) == 1 else 's'}"

    totals = f"Writes {count(written)}" + (f", keeps {count(kept)} as before" if kept else "")
    return f"{totals}. Written: {', '.join(written) or 'none'}." + (
        f" Kept: {', '.join(kept)}." if kept else ""
    )
