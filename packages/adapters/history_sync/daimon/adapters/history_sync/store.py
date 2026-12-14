"""The worker's writes to the history store, as its own login (`sync_writer`).

That login may run only the store's write functions, never read or write a table. Every
write proves the session holds its source's lock exclusively for the workspace, so the
worker takes that lock for a whole pass on one connection (`Writer.hold`) and writes
through that connection only. The meaning vectors take a lock of their own (`Vectors`), so
copying goes on while a meaning pass waits for the embeddings provider. The engine must not
pool connections: closing one ends its session, and with it the lock, whatever state it was
left in.
"""

from __future__ import annotations

import json
import uuid
from collections.abc import AsyncIterator, Mapping, Sequence
from contextlib import asynccontextmanager
from dataclasses import dataclass
from datetime import datetime
from typing import Any, Literal

import structlog
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine, create_async_engine
from sqlalchemy.pool import NullPool

log = structlog.get_logger(__name__)

PROTOCOL = 1
"""The store's writer protocol this worker speaks (`history.protocol`)."""

SCHEMA = "history"
REBUILD_BATCH = 200


@dataclass(frozen=True, slots=True)
class ChatMessage:
    """One chat message as the store keeps it. `unit` is the room whose readers decide who
    may read it, `room` where it was said, `part` its search window."""

    id: str
    unit: str
    room: str
    thread: str | None
    sent_at: datetime
    author: str
    author_is_bot: bool
    mentions: tuple[str, ...]
    text: str
    edited_at: datetime | None
    deleted: bool
    part: uuid.UUID
    title: str
    attachments: tuple[str, ...]
    thread_type: int | None


MEETINGS = "meetings"
"""The meeting recorder's origin in the store."""
PART_CHARS = 1000
"""About how long one searched part of a meeting is: whole lines, cut at this length. A
line longer than a part is first cut at a sentence's or a word's end (`cut_lines`)."""


def meetings_unit(collection: str) -> str:
    """The store's unit of a recorder collection: who may read a meeting follows it."""
    return f"{MEETINGS}:{collection}"


@dataclass(frozen=True, slots=True)
class Meeting:
    """One meeting of a recorder collection, as the store keeps it."""

    id: str
    """The recorder's id of the meeting."""
    collection: str
    title: str
    at: datetime
    people: tuple[tuple[str, str], ...]
    """Who the recorder lists for it: (person key `email::<address>`, name)."""
    lines: tuple[tuple[str, str], ...]
    """Its notes and transcript, in order: (speaker, text); notes have no speaker."""
    uploader: str = ""
    """For a recording in no collection (`collection` is `PERSONAL`), and only for one: who
    uploaded it (a person key). With `shared`, the only people it is ever shown to; when
    they are erased, the recording is removed whole and never copied again."""
    shared: tuple[str, ...] = ()
    """For a recording in no collection only: the people it is shared with (person keys)."""


PERSONAL = ""
"""The collection a recording in no collection is kept under: its unit is the listing's,
`meetings_unit("")`, which no Space holds, so no room reaches it."""

POSTS = "posts"
"""The company page's origin in the store."""


@dataclass(frozen=True, slots=True)
class Post:
    """One public post of the company page, as the store keeps it."""

    id: str
    """The post, as `urn:li:share:<number>` or `urn:li:ugcPost:<number>`."""
    at: datetime
    """When it was published."""
    title: str
    """The title of the article it shares; empty when it shares none."""
    text: str


DRIVE = "drive"
"""The Drive folders' origin in the store."""


def drive_unit(folder: str) -> str:
    """The store's unit of a Drive folder a Space holds: its listing and its state."""
    return f"{DRIVE}:{folder}"


@dataclass(frozen=True, slots=True)
class DriveFile:
    """One file as a listing of a Drive folder shows it."""

    id: str
    name: str
    mime: str
    modified_at: datetime
    version: int
    """Drive's version of the file: it grows with every change to it."""
    size: int | None
    """Its size in bytes, for a file Drive stores as it is; None for a Google file."""
    trashed: bool
    by: str | None
    """Who last changed it, as a person key (`email::<address>`); None when Drive says
    no address."""
    by_name: str | None
    """Their name as Drive shows it."""


@dataclass(frozen=True, slots=True)
class DriveDue:
    """A copied Drive file whose sharing, or text too, is due a read."""

    id: str
    mime: str
    version: int
    size: int | None
    text_due: bool
    """Its text changed since it was read, or was never read."""


@dataclass(frozen=True, slots=True)
class Stored:
    """What the store keeps of one meeting the recorder lists."""

    collection: str | None
    """The collection it is stored under; None for one an erasure keeps out whole."""
    read_at: datetime | None
    """When it was last read from the recorder."""

    @property
    def erased(self) -> bool:
        return self.collection is None


def cut_lines(lines: Sequence[tuple[str, str]]) -> list[tuple[str, str]]:
    """`lines` with each one too long for a part cut into pieces that fit, each with its
    speaker: at the last sentence's end in the piece, else its last space, else anywhere."""
    out: list[tuple[str, str]] = []
    for speaker, line in lines:
        room = max(PART_CHARS - len(speaker) - 2, 100)
        rest = line
        while len(rest) > room:
            head = rest[:room]
            at = max(head.rfind(mark) for mark in (". ", "! ", "? ", "\n"))
            if at < room // 2:
                at = head.rfind(" ")
            at = at + 1 if at >= room // 2 else room
            out.append((speaker, rest[:at].rstrip()))
            rest = rest[at:].lstrip()
        if rest or not line:
            out.append((speaker, rest))
    return out


def meeting_parts(lines: Sequence[tuple[str, str]]) -> list[int]:
    """Which part each of `lines` (already cut, `cut_lines`) goes in: whole lines, a part
    ending once it holds about `PART_CHARS` characters."""
    parts: list[int] = []
    part, size = 0, 0
    for speaker, line in lines:
        if size and size + len(speaker) + len(line) > PART_CHARS:
            part, size = part + 1, 0
        parts.append(part)
        size += len(speaker) + len(line) + 2
    return parts


def doc_parts(text: str) -> list[str]:
    """A document's text in searched parts of about `PART_CHARS` characters: whole lines
    where they fit (`cut_lines`, `meeting_parts`); one empty part for a document with no
    text, so its name is still found."""
    lines = cut_lines([("", line) for line in text.split("\n")])
    parts: list[list[str]] = []
    for (_, line), part in zip(lines, meeting_parts(lines), strict=True):
        if part == len(parts):
            parts.append([])
        parts[part].append(line)
    joined = ["\n".join(lines).strip() for lines in parts]
    return [p for p in joined if p] or [""]


def writer_engine(url: str) -> AsyncEngine:
    """The engine of the worker's own login. Unpooled, so closing a connection ends its
    session and a pass's lock never outlives it. Its errors never carry the values bound to
    a statement: those are people's messages and file names."""
    return create_async_engine(url, poolclass=NullPool, hide_parameters=True)


@dataclass(frozen=True, slots=True)
class Read:
    """A range of a room's ids read whole from Discord: (`after`, `through`], no upper end
    when `through` is None, asked for at `at`. Search shows a copied message without asking
    Discord again only while such a range covers it recently enough (`history.put_read`)."""

    room: str
    after: str
    through: str | None
    at: datetime | None = None


@dataclass(frozen=True, slots=True)
class Seen:
    """A range of a room's ids read again whole: (`after`, `through`], no upper end when
    `through` is None, the ids Discord returned in it, and when it was asked for."""

    room: str
    after: str
    through: str | None
    ids: tuple[str, ...]
    at: datetime | None = None

    @property
    def read(self) -> Read:
        return Read(self.room, self.after, self.through, self.at)


@dataclass(frozen=True, slots=True)
class Unembedded:
    """A built window with no meaning vector yet: its room's name and text, as `body`."""

    id: uuid.UUID
    version: int
    body: str


MarkWhy = Literal["gone", "no_access"]
DropWhy = Literal["gone", "no_access", "left_out"]


class Writer:
    """One source's writes for one workspace, on the connection that holds its lock."""

    def __init__(
        self, conn: AsyncConnection, tenant_id: uuid.UUID, origin: str, schema: str
    ) -> None:
        self._conn = conn
        self.tenant_id = tenant_id
        self.origin = origin
        self._s = schema

    @classmethod
    @asynccontextmanager
    async def hold(
        cls, engine: AsyncEngine, tenant_id: uuid.UUID, origin: str, *, schema: str = SCHEMA
    ) -> AsyncIterator[Writer | None]:
        """The source's lock for the workspace, held until the block ends; None when another
        session holds it."""
        async with _locked(engine, tenant_id, origin, schema) as conn:
            yield None if conn is None else cls(conn, tenant_id, origin, schema)

    async def stamp(self) -> int:
        async with self._conn.begin():
            return (await self._conn.execute(text(f"SELECT {self._s}.next_stamp()"))).scalar_one()

    async def cursors(self) -> dict[str, dict[str, Any]]:
        """Each unit's state as the source left it (where its copy reached, and the like)."""
        async with self._conn.begin():
            rows = await self._conn.execute(
                text(f"SELECT unit_key, token FROM {self._s}.cursors(CAST(:t AS uuid), :o)"),
                {"t": self.tenant_id, "o": self.origin},
            )
            return {unit: json.loads(token) for unit, token in rows}

    async def write_page(
        self,
        messages: Sequence[ChatMessage],
        *,
        unit: str,
        cursor: Mapping[str, Any],
        stamp: int,
        seen: Seen | None = None,
        read: Read | None = None,
    ) -> int:
        """A page of messages, the stored ones of its range it did not return removed
        (`seen`), the range it read whole recorded (`seen`, else `read`), and the unit's
        state past them, in one transaction; how many messages changed the store."""
        changed = 0
        read = seen.read if seen is not None else read
        async with self._conn.begin():
            for m in messages:
                changed += bool(
                    (
                        await self._conn.execute(
                            text(
                                f"SELECT {self._s}.put_message(CAST(:t AS uuid), :id, :unit,"
                                " :room, :thread, :sent, :author, :bot, CAST(:mentions AS text[]),"
                                " :text, :edited, :deleted, :stamp, CAST(:part AS uuid), :title,"
                                " CAST(:files AS text[]), CAST(:thread_type AS smallint))"
                            ),
                            {
                                "t": self.tenant_id,
                                "id": m.id,
                                "unit": m.unit,
                                "room": m.room,
                                "thread": m.thread,
                                "sent": m.sent_at,
                                "author": m.author,
                                "bot": m.author_is_bot,
                                "mentions": list(m.mentions),
                                "text": m.text,
                                "edited": m.edited_at,
                                "deleted": m.deleted,
                                "stamp": stamp,
                                "part": m.part,
                                "title": m.title,
                                "files": list(m.attachments),
                                "thread_type": m.thread_type,
                            },
                        )
                    ).scalar_one()
                )
            if seen is not None:
                changed += (
                    await self._conn.execute(
                        text(
                            f"SELECT {self._s}.put_seen(CAST(:t AS uuid), :room, :after,"
                            " :through, CAST(:ids AS text[]), :stamp)"
                        ),
                        {
                            "t": self.tenant_id,
                            "room": seen.room,
                            "after": seen.after,
                            "through": seen.through,
                            "ids": list(seen.ids),
                            "stamp": stamp,
                        },
                    )
                ).scalar_one()
            if read is not None:
                await self._conn.execute(
                    text(
                        f"SELECT {self._s}.put_read(CAST(:t AS uuid), :room, :after, :through, :at)"
                    ),
                    {
                        "t": self.tenant_id,
                        "room": read.room,
                        "after": read.after,
                        "through": read.through,
                        "at": read.at,
                    },
                )
            await self._put_state(unit, cursor, stamp)
        return changed

    async def save_state(self, unit: str, state: Mapping[str, Any]) -> None:
        """The unit's state alone, at a new stamp."""
        stamp = await self.stamp()
        async with self._conn.begin():
            await self._put_state(unit, state, stamp)

    async def _put_state(self, unit: str, state: Mapping[str, Any], stamp: int) -> None:
        await self._conn.execute(
            text(f"SELECT {self._s}.put_cursor(CAST(:t AS uuid), :o, :unit, :token, :stamp)"),
            {
                "t": self.tenant_id,
                "o": self.origin,
                "unit": unit,
                "token": json.dumps(dict(state), sort_keys=True),
                "stamp": stamp,
            },
        )

    async def drop_room(self, room: str) -> int:
        """A thread that is gone: its messages and windows; how many messages went."""
        return await self._call(f"SELECT {self._s}.drop_room(CAST(:t AS uuid), :room)", room=room)

    async def mark_unit(self, unit: str, *, why: MarkWhy) -> bool:
        """Hide a room's copy and keep it, on a first sign that it is gone or unreadable;
        whether it was shown until now."""
        return await self._call(
            f"SELECT {self._s}.mark_unit(CAST(:t AS uuid), :o, :unit, :why)", unit=unit, why=why
        )

    async def drop_unit(self, unit: str, *, why: DropWhy) -> int:
        """A room's whole copy, with its threads; how many messages went. `gone`: marked,
        never copied again. `no_access`: marked until it is copied again to its end.
        `left_out`: forgotten."""
        return await self._call(
            f"SELECT {self._s}.drop_unit(CAST(:t AS uuid), :o, :unit, :why)", unit=unit, why=why
        )

    async def clear_marks(self, unit: str) -> bool:
        """The room reads again: its kept copy shows again, or it was copied again to its
        end after its copy was removed."""
        return await self._call(
            f"SELECT {self._s}.clear_marks(CAST(:t AS uuid), :o, :unit)", unit=unit
        )

    async def _call(self, sql: str, **params: Any) -> Any:  # noqa: ANN401  (each function's own)
        async with self._conn.begin():
            return (
                await self._conn.execute(
                    text(sql), {"t": self.tenant_id, "o": self.origin, **params}
                )
            ).scalar_one()

    async def rebuild(self) -> int:
        """Rebuild every search window changed since it was built; how many were. A window
        whose rebuild is refused (someone it names was erased) waits for the erasure to
        remove those messages."""
        rebuilt = 0
        while True:
            async with self._conn.begin():
                ids = [
                    row[0]
                    for row in await self._conn.execute(
                        text(f"SELECT id FROM {self._s}.dirty_parts(CAST(:t AS uuid), :o, :n)"),
                        {"t": self.tenant_id, "o": self.origin, "n": REBUILD_BATCH},
                    )
                ]
                landed = 0
                for part in ids:
                    need, body, keys = (
                        await self._conn.execute(
                            text(
                                f"SELECT need, body, mentions FROM {self._s}.part_inputs("
                                "CAST(:t AS uuid), :o, CAST(:p AS uuid))"
                            ),
                            {"t": self.tenant_id, "o": self.origin, "p": part},
                        )
                    ).one()
                    landed += bool(
                        (
                            await self._conn.execute(
                                text(
                                    f"SELECT {self._s}.put_part(CAST(:t AS uuid), :o,"
                                    " CAST(:p AS uuid), :body, NULL, :v, CAST(:keys AS text[]))"
                                ),
                                {
                                    "t": self.tenant_id,
                                    "o": self.origin,
                                    "p": part,
                                    "body": body,
                                    "v": need,
                                    "keys": list(keys),
                                },
                            )
                        ).scalar_one()
                    )
            rebuilt += landed
            if len(ids) < REBUILD_BATCH or not landed:
                return rebuilt

    async def end_pass(
        self, unit: str, *, pass_stamp: int, complete: bool, started: datetime, note: str | None
    ) -> None:
        async with self._conn.begin():
            await self._conn.execute(
                text(
                    f"SELECT {self._s}.end_pass(CAST(:t AS uuid), :o, :unit, :pass,"
                    " :complete, :started, :note)"
                ),
                {
                    "t": self.tenant_id,
                    "o": self.origin,
                    "unit": unit,
                    "pass": pass_stamp,
                    "complete": complete,
                    "started": started,
                    "note": note,
                },
            )

    # ---- meetings -----------------------------------------------------------------------

    async def put_meeting(self, meeting: Meeting) -> bool:
        """Store one meeting of a collection, or a recording in no collection with the people
        it is for, whole, replacing what was stored of it (in this or another collection);
        whether the store changed. Its parts are rebuilt by `rebuild`. An erasure recorded
        for the meeting is applied first: the erased person's lines and name never land, or
        the meeting is not stored at all; an erased person is never among those it is for."""
        stamp = await self.stamp()
        lines = cut_lines(meeting.lines)
        async with self._conn.begin():
            return bool(
                (
                    await self._conn.execute(
                        text(
                            f"SELECT {self._s}.put_meeting(CAST(:t AS uuid), :id, :collection,"
                            " :title, :at, CAST(:keys AS text[]), CAST(:names AS text[]),"
                            " CAST(:speakers AS text[]), CAST(:lines AS text[]),"
                            " CAST(:parts AS integer[]), :stamp, :uploader,"
                            " CAST(:shared AS text[]))"
                        ),
                        {
                            "t": self.tenant_id,
                            "id": meeting.id,
                            "collection": meeting.collection,
                            "title": meeting.title,
                            "at": meeting.at,
                            "keys": [k for k, _ in meeting.people],
                            "names": [n for _, n in meeting.people],
                            "speakers": [s for s, _ in lines],
                            "lines": [line for _, line in lines],
                            "parts": meeting_parts(lines),
                            "stamp": stamp,
                            "uploader": meeting.uploader or None,
                            "shared": list(meeting.shared),
                        },
                    )
                ).scalar_one()
            )

    async def drop_meeting(self, meeting_id: str) -> bool:
        """A meeting deleted or withdrawn at the recorder, or in no collection a Space
        holds: removed with its parts; whether one was stored."""
        return bool(
            await self._call(f"SELECT {self._s}.drop_meeting(CAST(:t AS uuid), :id)", id=meeting_id)
        )

    async def stored_meetings(self, meeting_ids: Sequence[str]) -> dict[str, Stored]:
        """Of `meeting_ids`, the stored ones and those an erasure keeps out whole."""
        async with self._conn.begin():
            rows = await self._conn.execute(
                text(
                    f"SELECT id, collection, read_at FROM {self._s}.stored_meetings("
                    "CAST(:t AS uuid), CAST(:ids AS text[])) ORDER BY erased"
                ),
                {"t": self.tenant_id, "ids": list(meeting_ids)},
            )
            found: dict[str, Stored] = {}
            for meeting, collection, read_at in rows:
                found[meeting] = Stored(collection, read_at)
            return found

    async def meeting_units(self) -> list[str]:
        """The collections the store keeps a copy of, by unit (`meetings_unit`)."""
        async with self._conn.begin():
            rows = await self._conn.execute(
                text(f"SELECT unit FROM {self._s}.meeting_units(CAST(:t AS uuid))"),
                {"t": self.tenant_id},
            )
            return [row[0] for row in rows]

    async def listed(self, collection: str, meeting_ids: Sequence[str]) -> None:
        """Meetings the recorder's whole listing under way showed in `collection`, kept
        across passes until the listing ends (`sweep`)."""
        await self._call(
            f"SELECT {self._s}.put_listed(CAST(:t AS uuid), :unit, CAST(:ids AS text[]))",
            unit=meetings_unit(collection),
            ids=list(meeting_ids),
        )

    async def sweep(self, collection: str) -> int:
        """The recorder's whole listing ended: the stored meetings of `collection` it did not
        show are removed (deleted, withdrawn or moved out at the recorder); how many."""
        return await self._call(
            f"SELECT {self._s}.sweep_listed(CAST(:t AS uuid), :unit)",
            unit=meetings_unit(collection),
        )

    async def drop_personal(self) -> int:
        """Every recording in no collection is removed, with what the listing under way saw
        of them: their copy stops. How many were."""
        return int(await self._call(f"SELECT {self._s}.drop_personal(CAST(:t AS uuid))"))

    async def put_collections(self, names: Mapping[str, str]) -> None:
        """The recorder's collections as its last listing showed them, by id with names."""
        await self._call(
            f"SELECT {self._s}.put_collections(CAST(:t AS uuid), CAST(:ids AS text[]),"
            " CAST(:names AS text[]))",
            ids=list(names),
            names=list(names.values()),
        )

    async def meeting_changes(self, limit: int) -> list[tuple[str, str, datetime]]:
        """Unread deliveries of the recorder's webhook (`note_meeting`), oldest first, at
        most `limit`: (delivery, meeting, when it came)."""
        async with self._conn.begin():
            rows = await self._conn.execute(
                text(
                    f"SELECT delivery, meeting, received_at FROM {self._s}.meeting_changes("
                    "CAST(:t AS uuid), :n)"
                ),
                {"t": self.tenant_id, "n": limit},
            )
            return [(delivery, meeting, at) for delivery, meeting, at in rows]

    async def changes_read(self, deliveries: Sequence[str]) -> None:
        """These deliveries were dealt with: exactly these, never one taken after them."""
        await self._call(
            f"SELECT {self._s}.changes_read(CAST(:t AS uuid), CAST(:ids AS text[]))",
            ids=list(deliveries),
        )

    # ---- company posts ------------------------------------------------------------------

    async def put_post(self, unit: str, post: Post) -> bool:
        """Store one public post of the page whole, replacing what was stored of it; whether
        the store changed. An edit takes the new text at once and empties its vector."""
        stamp = await self.stamp()
        return bool(
            await self._call(
                f"SELECT {self._s}.put_post(CAST(:t AS uuid), :unit, :id, :at, :title, :text,"
                " :stamp)",
                unit=unit,
                id=post.id,
                at=post.at,
                title=post.title,
                text=post.text,
                stamp=stamp,
            )
        )

    async def drop_post(self, post_id: str) -> bool:
        """A post deleted at the page or no longer public: removed; whether it was stored."""
        return bool(
            await self._call(f"SELECT {self._s}.drop_post(CAST(:t AS uuid), :id)", id=post_id)
        )

    async def posts_kept(self, unit: str) -> int:
        """How many posts the copy holds."""
        return int(
            await self._call(f"SELECT {self._s}.posts_kept(CAST(:t AS uuid), :unit)", unit=unit)
        )

    async def posts_listed(self, unit: str, post_ids: Sequence[str], *, fresh: bool) -> None:
        """Public posts the page's whole listing under way showed, kept across passes until
        the listing ends (`sweep_posts`); `fresh` on its first page forgets what an earlier
        listing that never ended showed."""
        await self._call(
            f"SELECT {self._s}.put_posts_listed(CAST(:t AS uuid), :unit, CAST(:ids AS text[]),"
            " :fresh)",
            unit=unit,
            ids=list(post_ids),
            fresh=fresh,
        )

    async def sweep_posts(self, unit: str) -> int:
        """The page's whole listing ended: the stored posts it did not show as public are
        removed; how many."""
        return int(
            await self._call(f"SELECT {self._s}.sweep_posts(CAST(:t AS uuid), :unit)", unit=unit)
        )

    # ---- Drive folders ------------------------------------------------------------------

    async def drive_units(self) -> set[str]:
        """Every Drive folder unit the copy holds anything of: files it reaches, or state."""
        async with self._conn.begin():
            rows = await self._conn.execute(
                text(f"SELECT {self._s}.drive_units(CAST(:t AS uuid))"), {"t": self.tenant_id}
            )
            return {unit for (unit,) in rows}

    async def drive_listed(self, unit: str, files: Sequence[DriveFile], *, fresh: bool) -> int:
        """One page of the folder's whole listing under way: each file's facts, that the
        folder reaches it, and that the listing saw it; a stored file's new name and its
        trash apply at once. `fresh` on its first page forgets what an earlier listing that
        never ended saw. How many stored files changed."""
        rows = [
            {
                "id": f.id,
                "name": f.name,
                "mime": f.mime,
                "modified": f.modified_at.isoformat(),
                "version": f.version,
                "size": f.size,
                "trashed": f.trashed,
                "by": f.by,
                "by_name": f.by_name,
            }
            for f in files
        ]
        return int(
            await self._call(
                f"SELECT {self._s}.put_drive_listed(CAST(:t AS uuid), :unit,"
                " CAST(:files AS jsonb), :fresh)",
                unit=unit,
                files=json.dumps(rows),
                fresh=fresh,
            )
        )

    async def drive_kept(self, unit: str) -> int:
        """How many files the folder reaches."""
        return int(
            await self._call(f"SELECT {self._s}.drive_kept(CAST(:t AS uuid), :unit)", unit=unit)
        )

    async def sweep_drive(self, unit: str) -> int:
        """The folder's whole listing ended: what it did not show leaves the folder, and each
        file no folder reaches is removed; how many were."""
        return int(
            await self._call(f"SELECT {self._s}.sweep_drive(CAST(:t AS uuid), :unit)", unit=unit)
        )

    async def drop_drive_root(self, unit: str) -> int:
        """A folder no Space holds: it reaches nothing, each file no other folder reaches is
        removed, and its state is forgotten; how many files were removed."""
        return int(
            await self._call(
                f"SELECT {self._s}.drop_drive_root(CAST(:t AS uuid), :unit)", unit=unit
            )
        )

    async def drive_due(self, limit: int) -> list[DriveDue]:
        """At most `limit` files whose sharing, or text too, is due a read."""
        async with self._conn.begin():
            rows = await self._conn.execute(
                text(
                    "SELECT ext_id, mime, version, size, text_due"
                    f" FROM {self._s}.drive_due(CAST(:t AS uuid), :n)"
                ),
                {"t": self.tenant_id, "n": limit},
            )
            return [DriveDue(i, m, v, s, d) for i, m, v, s, d in rows]

    async def put_drive_file(
        self,
        file_id: str,
        version: int,
        *,
        everyone: bool,
        people: Sequence[str],
        texts: Sequence[str] | None,
    ) -> bool:
        """One file's sharing, whole, and its text in parts when given (None keeps the
        stored text), as read at `version`; whether the store changed."""
        stamp = await self.stamp()
        return bool(
            await self._call(
                f"SELECT {self._s}.put_drive_file(CAST(:t AS uuid), :id, :version, :everyone,"
                " CAST(:people AS text[]), CAST(:texts AS text[]), :stamp)",
                id=file_id,
                version=version,
                everyone=everyone,
                people=list(people),
                texts=None if texts is None else list(texts),
                stamp=stamp,
            )
        )

    async def drive_tried(self, file_id: str) -> None:
        """A read of the file failed: other files go first for an hour."""
        await self._call(f"SELECT {self._s}.drive_tried(CAST(:t AS uuid), :id)::text", id=file_id)

    async def hold_drive_file(self, file_id: str) -> bool:
        """Drive answered that the file is gone or not the reader's: hidden and kept until a
        listing shows it again; whether it was shown until now."""
        return bool(
            await self._call(f"SELECT {self._s}.hold_drive_file(CAST(:t AS uuid), :id)", id=file_id)
        )


@asynccontextmanager
async def _locked(
    engine: AsyncEngine, tenant_id: uuid.UUID, lock: str, schema: str
) -> AsyncIterator[AsyncConnection | None]:
    """A connection whose session holds the workspace's lock `lock`, speaking the store's
    protocol, until the block ends; None when another session holds the lock."""
    async with engine.connect() as conn:
        async with conn.begin():
            await conn.execute(
                text("SELECT set_config('daimon.history_sync_protocol', :v, false)"),
                {"v": str(PROTOCOL)},
            )
            got = (
                await conn.execute(
                    text(f"SELECT pg_try_advisory_lock({schema}.lock_key(CAST(:t AS uuid), :o))"),
                    {"t": tenant_id, "o": lock},
                )
            ).scalar_one()
        if not got:
            yield None
            return
        try:
            yield conn
        finally:
            # Closing the unpooled connection releases the lock in any case; this only
            # releases it sooner on a healthy one.
            try:
                if conn.in_transaction():
                    await conn.rollback()
                async with conn.begin():
                    await conn.execute(
                        text(f"SELECT pg_advisory_unlock({schema}.lock_key(CAST(:t AS uuid), :o))"),
                        {"t": tenant_id, "o": lock},
                    )
            except Exception:
                log.warning("history_sync.unlock_failed", lock=lock, exc_info=True)


class Vectors:
    """One source's meaning vectors for one workspace, under the source's meaning lock
    (`<origin>/meaning`) rather than its copy lock: copying the workspace goes on while the
    provider is waited for, and two workers never send the same windows."""

    def __init__(
        self, conn: AsyncConnection, tenant_id: uuid.UUID, origin: str, schema: str
    ) -> None:
        self._conn = conn
        self.tenant_id = tenant_id
        self.origin = origin
        self._s = schema

    @classmethod
    @asynccontextmanager
    async def hold(
        cls, engine: AsyncEngine, tenant_id: uuid.UUID, origin: str, *, schema: str = SCHEMA
    ) -> AsyncIterator[Vectors | None]:
        """The source's meaning lock for the workspace, held until the block ends; None
        when another session holds it."""
        async with _locked(engine, tenant_id, f"{origin}/meaning", schema) as conn:
            yield None if conn is None else cls(conn, tenant_id, origin, schema)

    async def unembedded(self, limit: int) -> list[Unembedded]:
        """Built windows with text and no meaning vector yet, newest first, at most `limit`."""
        async with self._conn.begin():
            rows = await self._conn.execute(
                text(
                    f"SELECT id, version, body FROM {self._s}.unembedded(CAST(:t AS uuid), :o, :n)"
                ),
                {"t": self.tenant_id, "o": self.origin, "n": limit},
            )
            return [Unembedded(part, version, body) for part, version, body in rows]

    async def put_vectors(self, vectors: Sequence[tuple[Unembedded, Sequence[float]]]) -> int:
        """Each window's vector, in one transaction; how many landed. One whose text changed
        or went since it was read is left for the next pass."""
        landed = 0
        async with self._conn.begin():
            for window, vector in vectors:
                landed += bool(
                    (
                        await self._conn.execute(
                            text(
                                f"SELECT {self._s}.put_vector(CAST(:t AS uuid), :o,"
                                " CAST(:p AS uuid), :v, CAST(:e AS real[]))"
                            ),
                            {
                                "t": self.tenant_id,
                                "o": self.origin,
                                "p": window.id,
                                "v": window.version,
                                "e": list(vector),
                            },
                        )
                    ).scalar_one()
                )
        return landed

    async def refuse(self, window: Unembedded) -> bool:
        """The provider refused this text of the window on its own: it is not sent again
        until the window is rebuilt with other text."""
        async with self._conn.begin():
            return bool(
                (
                    await self._conn.execute(
                        text(
                            f"SELECT {self._s}.refuse_vector(CAST(:t AS uuid), :o,"
                            " CAST(:p AS uuid), :v)"
                        ),
                        {
                            "t": self.tenant_id,
                            "o": self.origin,
                            "p": window.id,
                            "v": window.version,
                        },
                    )
                ).scalar_one()
            )
