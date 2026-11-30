"""One current copy of each document in a conversation: which delivered file replaces which.

Every file a turn's output sweep delivers is recorded (`stores.delivered_files`). On
Discord, when the `document_versions` feature is on and a person started the turn, a
newer version of a document takes the older copy's file off its message; the older
message keeps its text and gets a link to the newer copy and a button that hands the
older version back privately.

"The same document" is decided from the file name alone (`document_key`): version marks
at the end of the name are dropped, dates and words inside the name are kept, and the
extension stays part of the key. A missed match costs nothing (each copy stays, as
without the feature); a wrong match hides a file behind a button, so every rule here
errs toward missing:

- a generic name (one word, or only words like "report" or "chart", numbers aside) is
  no identity;
- only a copy delivered in the last 14 days is replaced;
- only when it is the one current copy with that key, from an earlier delivery and an
  earlier message: a fold never goes backward;
- only a file small enough that the button can always hand it back.

A fold claims the older copy (`folding`) in one short transaction and finishes it in
another; no transaction stays open across the platform's network calls. A claim older
than `CLAIM_STALE_AFTER` was abandoned, and the next fold of that document settles it
from the message itself.
"""

from __future__ import annotations

import re
import uuid
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Final, Literal

FEATURE: Final = "document_versions"
"""The per-workspace switch (`daimon.core.features.registry`); off by default."""

FOLD_WINDOW: Final = timedelta(days=14)
"""A copy older than this is never replaced: a later file of that name is a new issue."""

FOLD_MAX_BYTES: Final = 10 * 1024 * 1024
"""Discord's default upload limit, which a private reply to a button can always carry. A
larger file stays on its message, so the button never offers a file it cannot give."""

CURRENT_KEPT: Final = FOLD_WINDOW + timedelta(days=1)
"""A copy nothing replaced is never pruned younger than this: a fold may still need its
record. One day past the window covers a sweep that settles late."""

CLAIM_STALE_AFTER: Final = timedelta(minutes=10)
"""A fold that held its claim this long was cut off (a restart, a lost task)."""

FoldState = Literal["none", "folding", "folded", "failed"]

GENERIC_WORDS: Final = frozenset(
    {
        "report",
        "output",
        "document",
        "doc",
        "summary",
        "draft",
        "slides",
        "deck",
        "chart",
        "figure",
        "plot",
        "image",
        "data",
        "results",
        "notes",
        "file",
        "untitled",
        "export",
        "analysis",
    }
)
"""Words that name a kind of file, not a document. A name made only of them never folds."""

# One version mark at the very end of a name, after a separator. `clean`, `copy`, `fixed`
# and `latest` are not marks: a clean copy and a redline are two deliverables.
_MARK = re.compile(
    r"""(?ix)
    (?:
        [\s._-]* \( \d{1,2} \)                          # (1), a download's copy number
      | [\s._\-(\[]+
        (?: v (?:ersion)? [\s._-]? \d+ (?:[._]\d+)* [a-z]?   # v2, v1.3, version 4
          | r (?:ev (?:ision)?)? [\s._-]? \d+               # rev3, r2
          | draft [\s._-]? \d*                               # draft, draft2
          | final | updated | revised
        )
        [)\]]?
    )
    $
    """
)
_SEPARATORS = re.compile(r"[\s._-]+")


def _split_extension(filename: str) -> tuple[str, str]:
    stem, dot, extension = filename.rpartition(".")
    if not dot or not stem:
        return filename, ""
    return stem, extension


def normalized_key(filename: str) -> str:
    """The name with version marks at its end dropped, folded to one spelling.

    Lower case; each run of spaces, dots, underscores and hyphens is one hyphen; the
    extension stays. Marks are dropped only at the end, again and again
    (`acme-sow-draft-v2` is `acme-sow`), so a date or a word inside the name is kept.
    """
    stem, extension = _split_extension(filename.strip())
    stem = stem.lower()
    previous = None
    while previous != stem:
        previous = stem
        stem = _MARK.sub("", stem)
    stem = _SEPARATORS.sub("-", stem).strip("-")
    return f"{stem}.{extension.lower()}" if extension else stem


def document_key(filename: str) -> str | None:
    """The document a file is a version of, or None when its name names no document.

    A name of one word, or only of `GENERIC_WORDS`, is shared by unrelated files, so it
    never makes two files one document. Numbers do not count as words: `figure-1.png`
    and `report 3.pdf` are as generic as `figure.png` and `report.pdf`.
    """
    key = normalized_key(filename)
    name, _extension = _split_extension(key)
    words = [word for word in name.split("-") if word and not word.isdigit()]
    if len(words) <= 1 or all(word in GENERIC_WORDS for word in words):
        return None
    return key


def delivered_document_key(filename: str, shown: str) -> str | None:
    """`document_key` of a delivered file: the name the agent gave it, else the name shown.

    The shown name replaces brackets and spaces (`acme sow (1).pdf` shows as
    `acme_sow_1_.pdf`), which would hide a mark, so the given name is used when it
    already carries the extension people see.
    """
    _stem, extension = _split_extension(filename)
    if extension and shown.lower().endswith(f".{extension.lower()}"):
        return document_key(filename)
    return document_key(shown)


@dataclass(frozen=True)
class DeliveredCopy:
    """What the fold rules read of one recorded delivery."""

    id: uuid.UUID
    delivery_batch: uuid.UUID
    document_key: str | None
    message_id: str | None
    attachment_id: str | None
    size_bytes: int
    delivered_at: datetime
    superseded_at: datetime | None


def fold_target(
    new: DeliveredCopy, current: Sequence[DeliveredCopy], *, now: datetime
) -> DeliveredCopy | None:
    """The older copy `new` replaces, from the conversation's `current` copies; None for none.

    `current` holds the copies with `new`'s key that no newer copy replaced. Only those
    delivered within `FOLD_WINDOW` count. There must be exactly one, from another
    delivery and an earlier message: two copies with one key from one turn both stay,
    and a later file with that key then replaces neither.

    "Earlier" is the message id, which grows with time on Discord, never `delivered_at`:
    that is when a sweep settled, and a sweep that delivered first may settle last.
    """
    if new.document_key is None:
        return None
    recent = [
        copy
        for copy in current
        if copy.id != new.id
        and copy.superseded_at is None
        and copy.document_key == new.document_key
        and copy.delivered_at >= now - FOLD_WINDOW
    ]
    if len(recent) != 1:
        return None
    [old] = recent
    if (
        old.delivery_batch == new.delivery_batch
        or old.message_id is None
        or old.attachment_id is None
        or new.message_id is None
        or not _earlier(old.message_id, new.message_id)
        or old.size_bytes > FOLD_MAX_BYTES
    ):
        return None
    return old


def _earlier(old: str, new: str) -> bool:
    """Whether message `old` was posted before `new`; ids that are not numbers never are."""
    return old.isdigit() and new.isdigit() and int(old) < int(new)
