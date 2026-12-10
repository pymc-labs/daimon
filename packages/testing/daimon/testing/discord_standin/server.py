"""The made-up server's state, its controls and the oracle of what a reader sees."""

from __future__ import annotations

import json
import random
import time
from collections.abc import Callable, Collection, Iterable, Mapping
from dataclasses import dataclass, field, replace
from datetime import UTC, date, datetime, timedelta
from typing import Final

from daimon.core.ids import RoomKey, discord_room
from daimon.data.marks import DISCORD_EPOCH_MS
from daimon.testing.world import WORLD

VIEW: Final = 1 << 10
READ: Final = 1 << 16
GUILD: Final = WORLD.guild
#: The Daimon bot's user id, and the bot that owns the server.
BOT: Final = "900000000000000999"
OWNER_BOT: Final = "900000000000000998"
FINANCE_ROLE: Final = "906"
_BOT_ROLE: Final = "990"
#: Where an attachment's file is: the copy never keeps it.
CDN: Final = "https://cdn.discordapp.com/attachments"
#: The archived thread in #general and the private thread in #team.
OLD_THREAD: Final = "302"
PRIVATE_THREAD: Final = "303"
#: The word only #finance holds, in one message on its last day: who finds it reads #finance.
FORBIDDEN_WORD: Final = "ZEBRAQUARTZ"
FINANCE: Final = "204"
_WORDS: Final = (
    "deploy",
    "staging",
    "budget",
    "invoice",
    "model",
    "forecast",
    "notebook",
    "review",
    "merge",
    "offsite",
    "roadmap",
    "churn",
    "cohort",
    "retention",
    "pricing",
    "sprint",
    "backlog",
    "incident",
    "dashboard",
)


@dataclass(frozen=True)
class Answer:
    """A canned answer in place of a route's own: its status, body and media type."""

    status: int
    body: bytes
    media: str = "application/json"


def _error(status: int, code: int, message: str) -> Answer:
    return Answer(status, json.dumps({"message": message, "code": code}).encode())


#: The answers a test names in place of a route's: each refusal Discord gives, by its own
#: words. No refusal is the stand-in's default: a channel the bot may not read answers only
#: what the test named for it.
GENERIC_403: Final = _error(403, 0, "403: Forbidden")
HTML_403: Final = Answer(403, b"<html><body>403 Forbidden</body></html>", "text/html")
NO_CODE_403: Final = Answer(403, b'{"message": "403: Forbidden"}')
MISSING_ACCESS: Final = _error(403, 50001, "Missing Access")
MISSING_PERMISSIONS: Final = _error(403, 50013, "Missing Permissions")
NOT_FOUND: Final = _error(404, 0, "404: Not Found")
UNKNOWN_CHANNEL: Final = _error(404, 10003, "Unknown Channel")
MALFORMED: Final = Answer(200, b"{}")
#: The named answers `/control` may set, by name.
ANSWERS: Final[Mapping[str, Answer]] = {
    "generic_403": GENERIC_403,
    "html_403": HTML_403,
    "no_code_403": NO_CODE_403,
    "missing_access": MISSING_ACCESS,
    "missing_permissions": MISSING_PERMISSIONS,
    "not_found": NOT_FOUND,
    "unknown_channel": UNKNOWN_CHANNEL,
    "malformed": MALFORMED,
}


def snowflake(at: datetime, seq: int = 0) -> int:
    """A snowflake of `at`, as Discord makes message ids."""
    return ((int(at.timestamp() * 1000) - DISCORD_EPOCH_MS) << 22) | (seq & 0x3FFFFF)


def day_of_id(snow: str) -> date:
    return datetime.fromtimestamp(((int(snow) >> 22) + DISCORD_EPOCH_MS) / 1000, UTC).date()


@dataclass
class Overwrite:
    id: str
    type: int
    allow: str = "0"
    deny: str = "0"


@dataclass
class Author:
    id: str
    username: str
    bot: bool = False
    global_name: str | None = None


@dataclass
class Attachment:
    id: str
    filename: str
    url: str


@dataclass
class MessageRow:
    id: str
    channel_id: str
    content: str
    author: Author
    timestamp: str
    type: int = 0
    edited_timestamp: str | None = None
    mentions: list[Author] = field(default_factory=list[Author])
    attachments: list[Attachment] = field(default_factory=list[Attachment])


@dataclass
class ChannelRow:
    id: str
    type: int
    name: str
    permission_overwrites: list[Overwrite]
    parent_id: str | None = None
    position: int = 0
    last_message_id: str | None = None


@dataclass
class ThreadMeta:
    archived: bool
    archive_timestamp: str


@dataclass
class ThreadRow:
    id: str
    type: int
    name: str
    parent_id: str
    thread_metadata: ThreadMeta
    last_message_id: str | None = None


@dataclass
class MemberRow:
    user: Author
    roles: list[str]
    communication_disabled_until: str | None = None


def _ow(target: str, *, member: bool, allow: int = 0, deny: int = 0) -> Overwrite:
    return Overwrite(target, int(member), str(allow), str(deny))


@dataclass(frozen=True)
class Extra:
    """What a message carries beyond its text: its Discord type, the logins it mentions and
    the names of its files."""

    type: int = 0
    mentions: tuple[str, ...] = ()
    files: tuple[str, ...] = ()


#: How the copy writes a scrubbed person, for `expected`.
_REMOVED: Final = "name removed"
#: A default message: kept (type 0), no mentions, no files.
PLAIN: Final = Extra()


@dataclass
class WorldServer:
    """The world's server: `days` days of `per_day` made-up messages in each room, ending at
    `end`; with `rooms`, only those channels (and their threads). `guild` is its server id: a
    route for any other server answers Unknown Guild. `clock` is the 429 windows'
    (monotonic) clock."""

    days: int = 30
    per_day: int = 20
    end: datetime = field(default_factory=lambda: datetime(2026, 12, 1, tzinfo=UTC))
    seed: int = 7
    rooms: Collection[str] | None = None
    guild: str = GUILD
    clock: Callable[[], float] = time.monotonic
    roles: dict[str, int] = field(default_factory=dict[str, int])
    members: dict[str, MemberRow] = field(default_factory=dict[str, MemberRow])
    channels: list[ChannelRow] = field(default_factory=list[ChannelRow])
    threads: list[ThreadRow] = field(default_factory=list[ThreadRow])
    archived: dict[str, list[ThreadRow]] = field(default_factory=dict[str, list[ThreadRow]])
    messages: dict[str, list[MessageRow]] = field(default_factory=dict[str, list[MessageRow]])
    last_id: dict[str, str | None] = field(default_factory=dict[str, str | None])
    answers: dict[str, Answer] = field(default_factory=dict[str, Answer])
    """What a test named in place of a route's answer: by route (`messages:<id>`,
    `archived:<id>`, `channel:<id>`, `members`, `guild`, `channels`, `threads`, `users/@me`)
    or by channel id for every route about it."""
    global_429_until: float = 0.0
    global_429_next: int = 0
    """The next this many requests answer a global 429."""
    global_by_header: bool = False
    """A global 429 says so only by `X-RateLimit-Scope`, not in its body."""
    route_429: dict[str, int] = field(default_factory=dict[str, int])
    repeat_page: set[str] = field(default_factory=set[str])
    unlisted: set[str] = field(default_factory=set[str])
    archive_behind: timedelta = timedelta(0)
    log: list[tuple[float, str, int]] = field(default_factory=list[tuple[float, str, int]])
    credentials: set[str] = field(default_factory=set[str])
    """Every `Authorization` value a request carried: the stand-in's own credential only."""
    refused_tokens: set[str] = field(default_factory=set[str])
    """Bot tokens Discord refuses with a 401, as it does once a token was reset."""
    servers: set[str] = field(default_factory=set[str])
    """Every server id a request named, this server's or not."""
    _rnd: random.Random = field(default_factory=random.Random)

    def __post_init__(self) -> None:
        self._rnd.seed(self.seed)
        self.roles = {
            r: 0 for r in (self.guild, "901", "902", "903", "905", FINANCE_ROLE, _BOT_ROLE)
        }
        for login, p in WORLD.people.items():
            extra = [FINANCE_ROLE] if login in ("bob", "fiona") else []
            self.members[p.discord_id] = MemberRow(
                Author(p.discord_id, login), [*p.role_ids, *extra]
            )
        self.members[BOT] = MemberRow(Author(BOT, "daimon", bot=True), [_BOT_ROLE])
        self.members[OWNER_BOT] = MemberRow(Author(OWNER_BOT, "owner-bot", bot=True), [])
        self._world_rooms()
        half = (self.end - timedelta(days=self.days // 2)).isoformat()
        self.archived["202"] = [
            ThreadRow(OLD_THREAD, 11, "old-thread", "202", ThreadMeta(True, half))
        ]
        self.threads.append(
            ThreadRow(PRIVATE_THREAD, 12, "private-thread", "201", ThreadMeta(False, half))
        )
        self._make_messages()
        last_day = self.end - timedelta(hours=12)
        self.add_message(FINANCE, last_day, f"the vendor code is {FORBIDDEN_WORD}", "bob")
        if self.rooms is not None:
            self._keep(set(self.rooms))

    def _keep(self, rooms: set[str]) -> None:
        self.channels = [c for c in self.channels if c.id in rooms]
        self.threads = [t for t in self.threads if t.parent_id in rooms]
        self.archived = {p: ts for p, ts in self.archived.items() if p in rooms}
        kept = rooms | {t.id for t in self._all_threads()}
        self.messages = {c: ms for c, ms in self.messages.items() if c in kept}
        self.last_id = {c: h for c, h in self.last_id.items() if c in kept}

    def _world_rooms(self) -> None:
        for key, room in WORLD.rooms.items():
            channel = key.split(":")[2]
            if room.parent is not None:
                parent, thread = channel.split("/")
                meta = ThreadMeta(False, self.end.isoformat())
                self.threads.append(ThreadRow(thread, 11, room.name, parent, meta))
                continue
            ows = [_ow(self.guild, member=False, deny=VIEW)]
            if key in WORLD.unlisted:
                ows = [_ow(self.guild, member=False, allow=VIEW | READ)]
            elif room.name == "finance":
                ows.append(_ow(FINANCE_ROLE, member=False, allow=VIEW | READ))
            else:
                for login in room.readers:
                    late = room.name == "late-joiners" and login == "carol"
                    bits = VIEW if late else VIEW | READ
                    ows.append(_ow(WORLD.people[login].discord_id, member=True, allow=bits))
            if room.name == "staffonly":  # listed for the bot, its history denied
                ows.append(_ow(BOT, member=True, allow=VIEW, deny=READ))
            else:
                ows.append(_ow(BOT, member=True, allow=VIEW | READ))
            self.channels.append(ChannelRow(channel, 0, room.name, ows))

    def _make_messages(self) -> None:
        authors = {key.split(":")[2].split("/")[-1]: r.readers for key, r in WORLD.rooms.items()}
        authors[OLD_THREAD] = authors["202"]
        authors[PRIVATE_THREAD] = ("alice", "bob")
        start = self.end - timedelta(days=self.days)
        for cid, who in authors.items():
            self.messages[cid] = []
            for d in range(self.days):
                for i in range(self.per_day):
                    minutes = int(i * 1440 / self.per_day) + self._rnd.randint(0, 10)
                    at = start + timedelta(days=d, minutes=minutes)
                    words = " ".join(
                        self._rnd.choice(_WORDS) for _ in range(self._rnd.randint(6, 20))
                    )
                    self.add_message(cid, at, f"{cid}-{d}-{i} {words}", self._rnd.choice(who))

    # --- changes the copy must follow -------------------------------------------------

    def add_message(
        self, cid: str, at: datetime, content: str, login: str = "alice", extra: Extra = PLAIN
    ) -> str:
        """A message at `at` by `login`, with `extra`'s type, mentions and files."""
        type, mentions, files = extra.type, extra.mentions, extra.files
        mid = str(snowflake(at, self._rnd.randint(0, 4000)))
        person = WORLD.people[login]
        tagged = [Author(WORLD.people[m].discord_id, m) for m in mentions]
        attached = [
            Attachment(f"{mid}{n}", name, f"{CDN}/{cid}/{mid}/{name}")
            for n, name in enumerate(files)
        ]
        message = MessageRow(
            mid,
            cid,
            content,
            Author(person.discord_id, login),
            at.isoformat(),
            type,
            None,
            tagged,
            attached,
        )
        self.messages.setdefault(cid, []).append(message)
        self.messages[cid].sort(key=lambda m: int(m.id))
        if type in (0, 19, 20, 23):
            self.last_id[cid] = max(self.last_id.get(cid) or "0", mid, key=int)
        return mid

    def edit(self, cid: str, mid: str, content: str) -> None:
        m = next(m for m in self.messages[cid] if m.id == mid)
        m.content = content
        m.edited_timestamp = datetime.now(UTC).isoformat()

    def delete_message(self, cid: str, mid: str) -> None:
        self.messages[cid] = [m for m in self.messages[cid] if m.id != mid]

    def delete_channel(self, cid: str) -> None:
        self.messages.pop(cid, None)
        self.channels = [c for c in self.channels if c.id != cid]
        self.threads = [t for t in self.threads if t.id != cid]
        for parent in self.archived:
            self.archived[parent] = [t for t in self.archived[parent] if t.id != cid]

    def add_archived_thread(
        self,
        parent: str,
        tid: str,
        name: str,
        archived_at: datetime,
        messages: Iterable[tuple[datetime, str]] = (),
    ) -> None:
        meta = ThreadMeta(True, archived_at.isoformat())
        self.archived.setdefault(parent, []).append(ThreadRow(tid, 11, name, parent, meta))
        self.messages[tid] = []
        for at, content in messages:
            self.add_message(tid, at, content)

    def add_thread(self, parent: str, tid: str, name: str, *, private: bool = False) -> None:
        """An active thread: public, or private (never copied)."""
        meta = ThreadMeta(False, self.end.isoformat())
        self.threads.append(ThreadRow(tid, 12 if private else 11, name, parent, meta))
        self.messages.setdefault(tid, [])

    def archive_now(self) -> datetime:
        """Discord's clock for archive times: the real one, less `archive_behind`."""
        return datetime.now(UTC) - self.archive_behind

    def rearchive(self, tid: str, at: datetime | None = None) -> None:
        """Archive a thread again, at `at` or now by Discord's archive clock."""
        t = next(t for ts in self.archived.values() for t in ts if t.id == tid)
        t.thread_metadata.archive_timestamp = (at or self.archive_now()).isoformat()

    def unarchive(self, tid: str) -> None:
        """An archived thread is active again, as a message posted in it makes it."""
        for threads in self.archived.values():
            for t in threads:
                if t.id == tid:
                    threads.remove(t)
                    t.thread_metadata.archived = False
                    self.threads.append(t)
                    return
        raise KeyError(tid)

    def hide_from_bot(self, cid: str, refusal: Answer, *, listed: bool = False) -> None:
        """The bot loses the channel (and so its threads): its overwrite denies it, so the
        server's channel list leaves it out, and asked by id it answers `refusal`. `listed`:
        the bot keeps View Channel and loses only the history, so the list still holds it."""
        self._bot_overwrite(cid, allow=VIEW if listed else 0, deny=READ if listed else VIEW | READ)
        self.answers[cid] = refusal

    def show_to_bot(self, cid: str) -> None:
        self._bot_overwrite(cid, allow=VIEW | READ, deny=0)
        _ = self.answers.pop(cid, None)

    def remove_role(self, login: str, role: str) -> None:
        """A person of the world loses a role, as an admin removes it in Discord."""
        member = self.members[WORLD.people[login].discord_id]
        member.roles = [r for r in member.roles if r != role]

    def _bot_overwrite(self, cid: str, *, allow: int, deny: int) -> None:
        c = next(c for c in self.channels if c.id == cid)
        c.permission_overwrites = [o for o in c.permission_overwrites if o.id != BOT]
        c.permission_overwrites.append(_ow(BOT, member=True, allow=allow, deny=deny))

    def add_forum(self, cid: str, name: str, *, media: bool = False, hidden: bool = True) -> None:
        """A forum (or media) channel: posts are its threads, it has no messages of its own.
        Hidden from the bot until `show_to_bot` unless `hidden` is False."""
        everyone = _ow(self.guild, member=False, deny=VIEW)
        self.channels.append(ChannelRow(cid, 16 if media else 15, name, [everyone]))
        self._bot_overwrite(
            cid, allow=0 if hidden else VIEW | READ, deny=VIEW | READ if hidden else 0
        )
        self.last_id[cid] = None

    # --- what the bot may read --------------------------------------------------------

    def find_channel(self, cid: str) -> ChannelRow | ThreadRow | None:
        found = next((c for c in self.channels if c.id == cid), None)
        if found is not None:
            return replace(found, last_message_id=self.last_id.get(cid))
        thread = next((t for t in self._all_threads() if t.id == cid), None)
        return None if thread is None else replace(thread, last_message_id=self.last_id.get(cid))

    def _all_threads(self) -> list[ThreadRow]:
        return [*self.threads, *(t for ts in self.archived.values() for t in ts)]

    def bot_reads(self, cid: str) -> bool:
        base = next((c for c in self.channels if c.id == cid), None)
        if base is None:
            thread = next((t for t in self._all_threads() if t.id == cid), None)
            if thread is None or thread.type == 12:
                return False
            base = next((c for c in self.channels if c.id == thread.parent_id), None)
            if base is None:
                return False
        return self._bot_bits(base) & (VIEW | READ) == VIEW | READ

    def bot_views(self) -> list[ChannelRow]:
        """The channels the bot may view: the only ones Discord lists for it."""
        return [c for c in self.channels if self._bot_bits(c) & VIEW]

    def _bot_bits(self, channel: ChannelRow) -> int:
        bits = 0
        for o in channel.permission_overwrites:
            if (o.type == 1 and o.id == BOT) or (o.type == 0 and o.id == self.guild):
                bits = (bits & ~int(o.deny)) | int(o.allow)
        return bits

    def expected(
        self, excluded: Iterable[str] = (), scrubbed: Iterable[str] = ()
    ) -> dict[str, str]:
        """What a reader of every room the bot may read sees now, by room key and day, in the
        copy's words: `HH:MM UTC name: text`, mentions by name, files by name and message link;
        each login in `scrubbed` reads `name removed`, as author and as mention."""
        left = set(excluded)
        gone = {WORLD.people[login].discord_id for login in scrubbed}
        parents = {
            c.id: c
            for c in self.channels
            if c.type in (0, 5, 15, 16) and c.id not in left and c.name not in left
        }
        rooms: dict[str, RoomKey] = {
            c.id: discord_room(self.guild, c.id) for c in parents.values() if c.type in (0, 5)
        }
        for t in self._all_threads():
            if t.type in (10, 11) and t.parent_id in parents:
                rooms[t.id] = discord_room(self.guild, t.parent_id, t.id)
        out: dict[str, str] = {}
        for cid, key in rooms.items():
            if not self.bot_reads(cid):
                continue
            by_day: dict[str, list[str]] = {}
            for m in sorted(self.messages.get(cid, []), key=lambda m: int(m.id)):
                if m.type in (0, 19, 20, 23):
                    day = day_of_id(m.id).isoformat()
                    by_day.setdefault(day, []).append(self.line(m, gone) + "\n")
            for day, lines in by_day.items():
                out[f"{key}@{day}"] = "".join(lines)
        return out

    def line(self, m: MessageRow, gone: Collection[str] = ()) -> str:
        """A message in the copy's words; a user id in `gone` reads `name removed`, and a
        message that names one, as author or mention, has no link."""
        text = m.content
        named = {m.author.id, *(u.id for u in m.mentions)}
        for u in m.mentions:
            text = text.replace(f"<@{u.id}>", _REMOVED if u.id in gone else f"@{u.username}")
        for user in gone:
            named |= {user} if f"<@{user}>" in text else set()
            text = text.replace(f"<@{user}>", _REMOVED)
        if m.attachments:
            parts = [f"[file: {a.filename}]" for a in m.attachments]
            if not named & set(gone):
                parts.append(f"https://discord.com/channels/{self.guild}/{m.channel_id}/{m.id}")
            text = " ".join([*([text] if text else []), *parts])
        at = datetime.fromisoformat(m.timestamp).astimezone(UTC)
        author = _REMOVED if m.author.id in gone else m.author.username
        return f"{at:%H:%M} UTC {author}: {text}"
