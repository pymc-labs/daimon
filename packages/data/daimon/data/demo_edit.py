"""The demo chat's one built-in change: give a saved day a new title.

It is the smallest real change the store's data allows: a day the person may read where they
ask gets a title of their choosing. The tool is declared once here (`RENAME_DAY`); the
decision, the journal and the undo are the core's (`daimon.core.changes`). `RenameDay` asks
the store's read entry under the person's audience whether they may read the day, before
anything is locked; then its capture holds main's per-room rule (`hold_room_rule`), locks the
day, holds what says who may read it (`hold_readers`) and asks again, in the change's own
transaction, and so does an undo's. The write asks once more after it is made, so it stands
only while the audience is fresh: one that expired meanwhile rolls the whole change back.

A person's title is the record's `title_override`, which the source's next read never
touches. Every write of it takes a new `title_version`, and a rename or its undo writes only
while the title is still at the version it expects: an undo never overwrites a later rename,
even one that put the same words back, and a new message on the day never blocks an undo. A
rename changes nobody's access, so it neither holds nor moves the content epoch. A rename to
the title the day already shows writes and journals nothing, so a retried call makes no second
change and an undo still reaches the first.

A rename, its undo and a rename that changed nothing each answer with the day's title, so the
call's read receipt is written in the change's own transaction, after its rows
(`RenameDay.record_and_commit`): `released`, naming the day by its access expression, under the
read decision the act took last.
"""

from __future__ import annotations

import unicodedata
from dataclasses import dataclass
from typing import Annotated, Final, Literal

from daimon.core.audience import AudienceContext
from daimon.core.changes import DECLARED, Changed
from daimon.core.errors import DaimonError
from daimon.core.extend import OpDecl, ToolDecl, UndoDecl
from daimon.core.ids import RecordId, SourceId, TenantId
from daimon.data.store import (
    RECORDS_VIEW,
    CallReceipt,
    Epochs,
    ReceiptItem,
    ReceiptNotWritten,
    StaleRead,
    commit_with_receipt,
    hold_readers,
    hold_room_rule,
    open_for,
    stale_reads,
    write_read_receipt,
)
from pydantic import AfterValidator, BaseModel, ConfigDict
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncConnection

__all__ = [
    "MAX_TITLE",
    "RENAME_DAY",
    "RENAME_NOUN",
    "TITLE_REFUSED",
    "NewTitle",
    "RenameDay",
    "TitleRefused",
    "TitleState",
    "clean_title",
]

MAX_TITLE: Final = 120
"""The longest title a day may be given, in characters."""

RENAME_DAY: Final = DECLARED.declare(
    ToolDecl(
        name="rename_demo_record",
        summary="Give a saved day of the demo chat a new title.",
        op=OpDecl("write", "rename", UndoDecl("restore"), destination="target"),
    )
)
"""The rename: it writes a title everyone who may read the day reads, and puts the old one
back on undo."""
RENAME_NOUN: Final = "rename"
"""The person's word for one rename, which the undo's answers use ("that rename")."""

TITLE_REFUSED: Final = (
    f"A day's title is plain text of 1 to {MAX_TITLE} characters. Give a title like that and "
    "I'll rename the day."
)
#: The joiners a person types inside a word or an emoji sequence (zero-width non-joiner and
#: joiner): format characters, allowed only between two characters that show.
_JOINERS: Final = frozenset("\u200c\u200d")
#: Letters and symbols that show nothing: a combining grapheme joiner, the Hangul fillers, the
#: Khmer inherent vowels and the blank Braille pattern.
_BLANK: Final = frozenset("\u034f\u115f\u1160\u17b4\u17b5\u3164\uffa0\u2800")


class TitleRefused(DaimonError, ValueError):
    """A title the store does not take (`TITLE_REFUSED` says which titles it takes)."""

    code: Literal["title_refused"] = "title_refused"


def _selector(char: str) -> bool:
    """A variation selector, which picks how the character before it is drawn (an emoji's)."""
    code = ord(char)
    return 0xFE00 <= code <= 0xFE0F or 0xE0100 <= code <= 0xE01EF or 0x180B <= code <= 0x180F


def _shows(char: str) -> bool:
    """A character that shows something by itself: not a space, a control or format
    character, a mark, a selector or a blank (`_BLANK`)."""
    return unicodedata.category(char)[0] not in "ZCM" and char not in _BLANK


def _attaches(char: str) -> bool:
    """What a mark, a selector or a joiner may follow: a character that shows, or a mark or
    selector on one."""
    return _shows(char) or unicodedata.category(char)[0] == "M"


def _reads_as_typed(title: str) -> bool:
    """Whether ``title`` shows what it holds. At least one character shows; a mark or a
    selector follows what it marks; a joiner sits between two characters that show; and there
    is no blank, control character, lone surrogate or other format character (a direction
    override, a zero-width space), which would make a title read other than it is."""
    if not any(_shows(char) for char in title):
        return False
    for at, char in enumerate(title):
        before, after = title[at - 1 : at], title[at + 1 : at + 2]
        kind = unicodedata.category(char)[0]
        if char in _JOINERS:
            fits = _attaches(before) if before else False
            if not (fits and after and _shows(after)):
                return False
        elif char in _BLANK or kind == "C":
            return False
        elif _selector(char):
            if not (before and _shows(before)):
                return False
        elif kind == "M" and not (before and _attaches(before)):
            return False
    return True


def clean_title(raw: str) -> str:
    """The title as stored: its words on one line, single-spaced. Refused (`TitleRefused`)
    when it is longer than `MAX_TITLE` or does not show what it holds (`_reads_as_typed`),
    which an empty title does not."""
    title = " ".join(raw.split())
    if len(title) > MAX_TITLE or not _reads_as_typed(title):
        raise TitleRefused(TITLE_REFUSED)
    return title


class NewTitle(BaseModel):
    """A rename's intent: the title the person gave, as stored (`clean_title`)."""

    model_config = ConfigDict(frozen=True)

    title: Annotated[str, AfterValidator(clean_title)]

    @staticmethod
    def of(raw: str) -> NewTitle:
        """The intent of renaming a day to `raw`; raises `TitleRefused`."""
        return NewTitle(title=clean_title(raw))


class TitleState(BaseModel):
    """A day's title as a rename finds and leaves it: the title shown, a person's title over
    the source's own (None: none), and that title's version."""

    model_config = ConfigDict(frozen=True)

    title: str
    override: str | None
    version: int


class _Locked(BaseModel):
    model_config = ConfigDict(frozen=True)

    title_override: str | None
    title_version: int
    source_id: SourceId


class _Shown(BaseModel):
    model_config = ConfigDict(frozen=True)

    title: str
    acl: int


@dataclass(frozen=True, slots=True)
class _Seen:
    """A read decision the act took: the day it let the person read, by its access expression,
    and the epochs and workspace file revision it was taken under."""

    day: RecordId
    acl: int
    epochs: Epochs
    file_revision: int | None


_LOCK = text(
    "SELECT title_override, title_version, source_id FROM data.records "
    "WHERE tenant_id = :t AND id = :i FOR UPDATE"
)
_SHOWN = text(f"SELECT title, acl FROM {RECORDS_VIEW} WHERE id = :i")
# Writes only while the title is at the version expected; the records' trigger gives the
# title a new version.
_SET = text(
    "UPDATE data.records SET title_override = :o "
    "WHERE tenant_id = :t AND id = :i AND title_version = :v "
    "RETURNING coalesce(title_override, title) AS title, title_override AS override, "
    "title_version AS version"
)


class RenameDay:
    """`ToolAct` for `RENAME_DAY`, for the person and the place `audience` holds."""

    def __init__(self, audience: AudienceContext) -> None:
        self._audience = audience
        self._seen: _Seen | None = None

    @property
    def state_model(self) -> type[TitleState]:
        return TitleState

    @property
    def noun(self) -> str:
        return RENAME_NOUN

    async def _shown(self, conn: AsyncConnection, tenant_id: TenantId, day: RecordId) -> str | None:
        """The day's title through the store's read entry under the audience, or None; ends
        with the connection back at the login's own role. A day it finds is the act's latest
        read decision, which the call's receipt records."""
        if tenant_id != self._audience.tenant_id:
            return None
        async with stale_reads():
            facts, epochs = await open_for(conn, self._audience, now=self._audience.use_time())
            found = (await conn.execute(_SHOWN, {"i": day})).first()
        await conn.execute(text("RESET ROLE"))
        if found is None:
            return None
        shown = _Shown.model_validate(found, from_attributes=True)
        self._seen = _Seen(day, shown.acl, epochs, facts.revision)
        return shown.title

    async def record_and_commit(self, conn: AsyncConnection, call: CallReceipt) -> None:
        """`RecordAndCommit` for the call (bind ``call``): its receipt, last in the change's
        transaction, says ``released`` and names the day of the act's latest read decision,
        with that decision's epochs and file revision; then the commit of the change and the
        receipt together. Raises `ReceiptNotWritten`, which rolls the change back."""
        seen = self._seen
        if seen is None:
            raise ReceiptNotWritten("the change took no read decision to record")
        await write_read_receipt(
            conn,
            call,
            outcome="released",
            items=[ReceiptItem(str(seen.day), "expression", expr_id=seen.acl)],
            epochs=seen.epochs,
            file_revision=seen.file_revision,
        )
        await commit_with_receipt(conn, call)

    async def readable(self, conn: AsyncConnection, tenant_id: TenantId, target: RecordId) -> bool:
        return await self._shown(conn, tenant_id, target) is not None

    async def capture(
        self, conn: AsyncConnection, tenant_id: TenantId, target: RecordId
    ) -> TitleState | None:
        if tenant_id != self._audience.tenant_id:
            return None
        if self._audience.room_rule is not None:
            await hold_room_rule(conn, tenant_id)
        row = (await conn.execute(_LOCK, {"t": tenant_id, "i": target})).first()
        if row is None:
            return None
        locked = _Locked.model_validate(row, from_attributes=True)
        if not await hold_readers(conn, tenant_id, source_id=locked.source_id):
            return None
        title = await self._shown(conn, tenant_id, target)
        if title is None:
            return None
        return TitleState(title=title, override=locked.title_override, version=locked.title_version)

    async def apply(
        self,
        conn: AsyncConnection,
        tenant_id: TenantId,
        target: RecordId,
        intent: NewTitle,
        before: TitleState,
    ) -> TitleState:
        return await self._write(conn, tenant_id, target, intent.title, before.version)

    async def restore(
        self,
        conn: AsyncConnection,
        tenant_id: TenantId,
        target: RecordId,
        before: TitleState,
        after: TitleState,
    ) -> TitleState:
        return await self._write(conn, tenant_id, target, before.override, after.version)

    def unchanged(self, before: TitleState, intent: NewTitle) -> str | None:
        if intent.title != before.title:
            return None
        return f'That day is already called "{before.title}". Nothing changed.'

    def words(self, before: TitleState, after: TitleState, *, undone: bool) -> str:
        if undone:
            return f'Put the title back to "{after.title}".'
        return f'Renamed "{before.title}" to "{after.title}".'

    async def _write(
        self,
        conn: AsyncConnection,
        tenant_id: TenantId,
        day: RecordId,
        override: str | None,
        version: int,
    ) -> TitleState:
        """Give the day the person's title `override` (None: the source's own) while its title
        is at `version`, then ask again whether the person may read it here. Raises `Changed`
        when the title moved, and `StaleRead` when the audience expired or the day can no
        longer be read; either rolls the write back with the change."""
        found = await conn.execute(_SET, {"o": override, "t": tenant_id, "i": day, "v": version})
        row = found.first()
        if row is None:
            raise Changed(f"day {day} is no longer at title version {version}")
        if await self._shown(conn, tenant_id, day) is None:
            raise StaleRead("the day can no longer be read where the person asks")
        return TitleState.model_validate(row, from_attributes=True)
