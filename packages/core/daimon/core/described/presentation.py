"""The words of the owner's card: one authored presentation per tool part on the owner's rule.

A card asked under the owner's rule (a version-2 card, `daimon.core.host_calls`) is worded
only from here. There is no fallback: a part on the owner's rule with no presentation is
refused before any card is made, so no card is ever worded from a tool's name or its
argument names.

A family's words that Daimon's in-turn card shows too are written here once
(`notebook_words`), and the in-turn card reads them, so the two cards cannot drift.
"""

from __future__ import annotations

from collections.abc import Callable, Mapping
from dataclasses import dataclass
from types import MappingProxyType
from typing import Final

from daimon.core.described.shape import Args

_NOTEBOOK_TOOL: Final = "create_notebook_upload_url"
_ATTACHMENT_TOOL: Final = "create_attachment_upload_url"


@dataclass(frozen=True, slots=True)
class Presentation:
    """How a card for one part of a tool reads, from the call's arguments."""

    title: Callable[[Args], str]
    """What is about to happen, as the card's headline."""
    lines: Callable[[Args], tuple[str, ...]]
    """The consequence first, then the facts a person needs to decide; one line each."""
    after: str | None = None
    """The wake's first words to the agent once the approved call ran; None for the
    words every approved card wakes with (`host_calls.WAKE_SEED`)."""


@dataclass(frozen=True, slots=True)
class NotebookWords:
    """What a card asking to publish a notebook, or a file in one, says."""

    title: str
    """The headline: what is about to happen, as a question."""
    action: str
    """What is about to happen, as the in-turn card's button names it."""
    denied_action: str
    """What did not happen, after Deny."""
    consequence: str
    """Who can open it once it is published."""
    detail_lines: tuple[str, ...]
    """The facts a person needs to decide, one line each."""


def _short(value: object, *, limit: int = 80) -> str:
    text = str(value)
    return text if len(text) <= limit else text[: limit - 1] + "…"


def _in_days(days: object) -> str:
    return f"in {days} day" if days == 1 else f"in {days} days"


def notebook_words(old_tool: str, data: Mapping[str, object]) -> NotebookWords | None:
    """The words of a card for `old_tool` called with `data`: publishing a notebook
    (`create_notebook_upload_url`) or a file in one (`create_attachment_upload_url`).
    None for any other tool. `publish` reads them for the older tool its `what` stands for."""
    slug = str(data.get("slug") or "")
    notebook = f'notebook "{slug}"' if slug else "notebook"
    if old_tool == _NOTEBOOK_TOOL:
        action = f"Publish {notebook}"
        days = data.get("ttl_days") or data.get("keep_days") or 1
        return NotebookWords(
            title=f"{action}?",
            action=action,
            denied_action=f"{notebook[0].upper()}{notebook[1:]} not published",
            consequence=(
                "Anyone with the link can open and edit it."
                if data.get("editable")
                else "Anyone with the link can open it."
            ),
            detail_lines=(
                f"Notebook: {slug or 'New notebook'}",
                f"Link expires: {'Never' if data.get('permanent') else _in_days(days)}",
                f"Editable: {'Yes' if data.get('editable') else 'No'}",
            ),
        )
    if old_tool == _ATTACHMENT_TOOL:
        name = str(data.get("name") or "")
        action = f'Upload "{name}" to {notebook}'
        return NotebookWords(
            title=f"{action}?",
            action=action,
            denied_action=f'"{name}" not uploaded',
            consequence="Anyone with the notebook's link can open this file.",
            detail_lines=(f"File: {_short(name)}", f"Notebook: {_short(slug)}"),
        )
    return None


NOTEBOOK_AFTER: Final[str] = (
    "Approved on the card. The result above is an upload link, not a published notebook. "
    "Upload the file to upload_url now: the link stops working at upload_expires_at. When "
    "the upload answers with the notebook's url, give the person that url. If the result "
    "above is an error, or the file is gone, no upload was made and nothing was published. "
    "If the host refused the upload or it came too late, nothing was published either. Then "
    'tell the person: "Nothing was published, so there is no link. Ask me again to publish '
    'it, and approve the new card." If the upload was sent but its answer never came, say '
    "you can't tell yet whether it was published. Only a person's read-only publish has an "
    "Undo, where Daimon has its data store; a routine's or a key's has none. If the result "
    "has undo_note, tell the person its words; keep change to yourself for undo_change, "
    "never show it. Undo does not stop a data upload already made. Do not share upload_url, "
    "and do not call it again unless the person asks."
)
"""To the agent, first in the wake after an approved notebook publish ran: making the upload
link is not publishing, a failed upload is not retried behind the person's back, and an
upload whose answer was lost may have published. Only a person's read-only publication is
journaled, so only its result carries `change`; an editable one's `undo_note` says it has no
Undo."""

ATTACHMENT_AFTER: Final[str] = (
    "Approved on the card. The result above is an upload link, not a file in the notebook "
    "yet. Upload the file to upload_url now: the link stops working at upload_expires_at. "
    "When the upload succeeds, tell the person the file is in the notebook. If the result "
    "above is an error, the file is gone, or the upload is refused or too late, nothing was "
    'added. Tell the person: "Nothing was added to the notebook. Ask me again to upload the '
    'file, and approve the new card." Do not share upload_url, and do not call it again '
    "unless the person asks."
)
"""`NOTEBOOK_AFTER` for a file put in a notebook."""


def _notebook(old_tool: str, after: str) -> Presentation:
    """The card for publishing as `old_tool` does, in the in-turn card's words."""

    def words(arguments: Args) -> NotebookWords:
        found = notebook_words(old_tool, arguments)
        assert found is not None, old_tool  # `old_tool` is one `notebook_words` words
        return found

    return Presentation(
        title=lambda arguments: words(arguments).title,
        lines=lambda arguments: (
            words(arguments).consequence,
            *words(arguments).detail_lines,
        ),
        after=after,
    )


_PUBLISH_NOTEBOOK: Final = _notebook(_NOTEBOOK_TOOL, NOTEBOOK_AFTER)
_PUBLISH_ATTACHMENT: Final = _notebook(_ATTACHMENT_TOOL, ATTACHMENT_AFTER)

PRESENTATIONS: Final[Mapping[tuple[str, str | None], Presentation]] = MappingProxyType(
    {
        (_NOTEBOOK_TOOL, "notebook"): _PUBLISH_NOTEBOOK,
        (_NOTEBOOK_TOOL, "editable_notebook"): _PUBLISH_NOTEBOOK,
        (_ATTACHMENT_TOOL, None): _PUBLISH_ATTACHMENT,
        # `publish` reads as the older tool its `what` stands for (`PUBLISHED_PARTS`).
        ("publish", "notebook"): _PUBLISH_NOTEBOOK,
        ("publish", "editable_notebook"): _PUBLISH_NOTEBOOK,
        ("publish", "attachment"): _PUBLISH_ATTACHMENT,
    }
)
"""Every authored presentation, by the tool's name and the part's name (None for a tool
with no parts)."""


def presentation_for(
    tool: str,
    part: str | None,
    *,
    presentations: Mapping[tuple[str, str | None], Presentation] = PRESENTATIONS,
) -> Presentation | None:
    """The presentation of `part` of `tool`; None when none is authored.

    `presentations` is where they are looked up; only a test passes its own, beside a
    made-up table (`HostCallGate`)."""
    return presentations.get((tool, part))
