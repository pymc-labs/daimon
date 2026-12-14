"""The one contract every history tool runs through.

A tool's first step is `begin`, with its own name. It decides, in this order, and no read of
the copied history runs before all of it passes:

1. The workspace's `history_search` switch is On (`switch_on`). The capability gate refuses
   the call first; this holds for any path that reaches the tool another way.
2. This Daimon has the history search's own database login (`DAIMON_DATABASE__READER_URL`).
3. Where the call is and for whom (`call_place`). An unknown place reads nothing.

With the embeddings key set, a search also ranks by meaning: its words, as the person wrote
them, go to the embeddings provider (`daimon.core.history_meaning`); without it nothing is
sent and search ranks by words alone.

What is read, and what may show at the place, is `daimon.core.history_search`'s: the one
place decision, checked again before release, inside the store's read functions. The live
check of a copied Drive file (`DriveFiles`) opens it in Drive as the person asking, with
their own token, which goes to Drive's API alone; the check of one of the person's own
meetings (`RecorderMeetings`) opens it at the meeting recorder the same way, with the
person's own saved sign-in (`history_copy.recorder_person`), renewed within the check's time
when the database's clock says it is due. The person's Drive token comes through the
workspace's Google binding (`history_copy.drive_person`). A person without their own
recorder sign-in sees none of their own meetings.

Results are other people's messages, marked as such (`Answer`). A tool that left something
out because others read the place says so in `held_back` (`held_back`). Errors are a `ToolError`
with one sentence on what happened and one on what the person can do, in their words;
anything only the agent needs is a separate sentence for it alone (`refusal`).
"""

from __future__ import annotations

import asyncio
import hashlib
import re
import time
import uuid
from collections.abc import Callable, Sequence
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING, Final, cast

import httpx
import structlog
from daimon.adapters.mcp.history_connections import Waits
from daimon.adapters.mcp.runtime import McpRuntime
from daimon.adapters.mcp.tools._call_place import call_place
from daimon.adapters.mcp.tools._ctx import _auth  # pyright: ignore[reportPrivateUsage]
from daimon.adapters.mcp.tools._untrusted import UntrustedResult
from daimon.core.call_place import CallPlace
from daimon.core.features.registry import FEATURES
from daimon.core.features.staged import switch_on
from daimon.core.features.surface import ask_to_turn_on
from daimon.core.history_copy import FOLDER_ID, PersonDrive, PersonRecorder
from daimon.core.history_search import CHECK_PAGE, Asking, CheckFailed, Connect
from daimon.core.private_answer import record_withheld
from daimon.core.recorder_api import RECORDER_URL, Connection, RecorderError, SignInRefused
from daimon.core.recorder_sign_in import RENEW_BEFORE, Renewal, person_sign_in
from daimon.core.staged_tools.history_search import HISTORY_SEARCH_TOOLS
from fastmcp import Context
from fastmcp.exceptions import ToolError
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncSession, async_sessionmaker

from mcp.types import ToolAnnotations

if TYPE_CHECKING:
    from collections.abc import AsyncIterator

log = structlog.get_logger(__name__)

DISCORD_API: Final = "https://discord.com/api/v10"
DRIVE_FILES: Final = "https://www.googleapis.com/drive/v3/files"
"""Drive's API for one file, the only address a person's Drive token is sent to."""
DRIVE_HOST: Final = "www.googleapis.com"
READ: Final = ToolAnnotations(readOnlyHint=True, destructiveHint=False, openWorldHint=False)


class Answer(UntrustedResult):
    """What every history tool returns: the messages are other people's text."""

    note: str | None = None
    """What the person should know about this answer: nothing found, rooms still being
    copied, or older messages left out."""
    held_back: str | None = None
    """Set when the tool left something out because others read this place: say so, and
    never guess what was left out."""


FOR_AGENT: Final = "For you, not to pass on:"
"""Starts the part of a refusal meant for the agent alone (`refusal`)."""
HELD_BACK: Final = (
    "Some results were left out because other people can read this conversation. Say that "
    "some were left out, without guessing what they say."
)
OFF: Final = "History search is turned off here, so nothing was searched. " + ask_to_turn_on(
    FEATURES["history_search"]
)
NOT_SET_UP: Final = (
    "History search isn't set up on this Daimon yet, so nothing was searched. Ask whoever "
    "runs Daimon to finish setting it up."
)
UNPLACED: Final = (
    "Daimon couldn't tell where this request comes from, so it searched nothing. Ask again "
    "in a chat with Daimon."
)
UNKNOWN_HERE: Final = (
    "Daimon can't tell right now who can read this conversation, so it showed nothing. Try "
    "again in a few minutes, or ask in a private chat with Daimon."
)

_said_off: list[bool] = []


def refusal(person: str, *, agent: str | None = None) -> str:
    """A refusal's text. `person` is what happened and the person's next step, in their
    words, for the agent to pass on; `agent` is a separate sentence for the agent alone,
    which may name the tool to call next."""
    return person if agent is None else f"{person} {FOR_AGENT} {agent}"


async def begin(runtime: McpRuntime, ctx: Context, tool: str) -> Asking:
    """Every check before a read, in the module's order; who asks where, and how."""
    if tool not in HISTORY_SEARCH_TOOLS:
        raise RuntimeError(f"{tool} is not named in HISTORY_SEARCH_TOOLS")
    auth = await _auth(ctx)
    async with runtime.session_factory() as session:
        if not await switch_on(session, auth.tenant_id, "history_search"):
            raise ToolError(OFF)
    connect = reader(runtime)
    if connect is None:
        raise ToolError(NOT_SET_UP)
    place = await call_place(runtime, auth)
    if not place.known:
        raise ToolError(UNPLACED)
    discord = runtime.settings.discord
    settings = runtime.settings.history_search
    return Asking(
        sessions=runtime.session_factory,
        connect=connect,
        place=place,
        tool=tool,
        check=None
        if discord is None
        else DiscordMessages(
            discord.bot_token.get_secret_value(),
            client=runtime.history.client(),
            waits=runtime.history.waits,
        ),
        within=timedelta(minutes=settings.seen_within_minutes),
        checks=settings.discord_checks_per_call,
        budget=timedelta(seconds=settings.discord_check_seconds),
        meaning=None
        if settings.embeddings_key is None
        else runtime.history.embedder(settings.embeddings_key.get_secret_value()).query,
        drive=DriveFiles(runtime.history.client()),
        recorder=RecorderMeetings(
            runtime.history.client(),
            sessions=runtime.session_factory,
            budget=timedelta(seconds=settings.live_check_seconds),
        ),
        live_budget=timedelta(seconds=settings.live_check_seconds),
        live_checks=settings.live_checks_per_call,
    )


def reader(runtime: McpRuntime) -> Connect | None:
    """A transaction of the `reader` login, or None without its URL (logged once). Its
    engine belongs to the application (`runtime.history`), which disposes of it at
    shutdown."""
    url = runtime.settings.database.reader_url
    if url is None:
        if not _said_off:
            _said_off.append(True)
            log.warning(
                "history_search.off",
                reason="DAIMON_DATABASE__READER_URL is unset; the history tools search nothing",
            )
        return None
    engine = runtime.history.engine(url.get_secret_value())

    @asynccontextmanager
    async def connect() -> AsyncIterator[AsyncConnection]:
        async with engine.begin() as conn:
            yield conn

    return connect


class DiscordMessages:
    """Discord's messages as they are now, for the release's check of older ones
    (`history_search.DiscordCheck`): one read of a channel's messages after an id.

    Every check of the application shares its HTTP client and its record of Discord's
    waits (`HistoryConnections`), by bot token: while Discord has asked this bot to wait,
    globally or for a channel, a check returns `"limited"` without asking. The Discord
    adapter and the copy worker keep waits of their own."""

    def __init__(
        self,
        token: str,
        *,
        client: httpx.AsyncClient,
        waits: Waits,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self._token = token
        self._bot = hashlib.sha256(token.encode()).hexdigest()[:16]
        self._client = client
        self._waits = waits
        self._clock = clock

    async def __call__(
        self, channel_id: str, after: str
    ) -> Sequence[tuple[str, datetime | None]] | CheckFailed:
        now = self._clock()
        if self._waits.until(self._bot, channel_id, now) > now:
            return "limited"
        try:
            response = await self._client.get(
                f"{DISCORD_API}/channels/{channel_id}/messages",
                params={"after": after, "limit": CHECK_PAGE},
                headers={"Authorization": f"Bot {self._token}"},
            )
        except httpx.HTTPError:
            return "failed"
        if response.status_code == 429:
            self._wait(response, channel_id, limited=True)
            return "limited"
        if response.status_code in (403, 404):
            return "denied"  # no longer readable, or gone
        if response.status_code != 200:
            return "failed"
        self._wait(response, channel_id, limited=False)
        try:
            rows = response.json()
            return [
                (
                    str(row["id"]),
                    None
                    if row.get("edited_timestamp") is None
                    else datetime.fromisoformat(str(row["edited_timestamp"])),
                )
                for row in rows
            ]
        except (ValueError, KeyError, TypeError, AttributeError):
            return "failed"

    def _wait(self, response: httpx.Response, channel_id: str, *, limited: bool) -> None:
        """Keep the wait Discord asks for: after a 429 (`retry_after`, for every channel
        when it is global), or once a channel's allowance is used up."""
        headers = response.headers
        if limited:
            body = _object(response)
            seconds = _seconds(body.get("retry_after"), headers.get("Retry-After"))
            every = bool(body.get("global")) or headers.get("X-RateLimit-Global") == "true"
        elif headers.get("X-RateLimit-Remaining") == "0":
            seconds = _seconds(headers.get("X-RateLimit-Reset-After"), None)
            every = False
        else:
            return
        now = self._clock()
        self._waits.hold(self._bot, "*" if every else channel_id, now + seconds, now)


_TOKEN: Final = re.compile(r"[A-Za-z0-9._~+/=-]{20,4096}")


class DriveFiles:
    """Drive as it is now, for the live check (`history_search.DriveCheck`): one read of a
    file's id and trash, as the person, with their own token.

    The token goes to Drive's API alone: `DRIVE_FILES` is fixed in code, and each request is
    checked to be HTTPS to `DRIVE_HOST`, on the default port and with no user name, before
    the token is put on it. Redirects are never followed. No request is sent with a token
    past its expiry. Anything but Drive answering with the file, out of the trash, is
    False."""

    def __init__(
        self,
        client: httpx.AsyncClient,
        *,
        clock: Callable[[], datetime] = lambda: datetime.now(UTC),
    ) -> None:
        self._client = client
        self._clock = clock

    async def __call__(self, person: PersonDrive, file_id: str) -> bool:
        url = _drive_file(file_id)
        if url is None or not _TOKEN.fullmatch(person.token):
            return False
        if self._clock() >= person.expires_at:
            return False
        try:
            response = await self._client.get(
                url,
                params={"fields": "id,trashed", "supportsAllDrives": "true"},
                headers={"Authorization": f"Bearer {person.token}"},
                follow_redirects=False,
            )
        except httpx.HTTPError:
            return False
        if response.status_code != 200:
            return False
        body = _object(response)
        return body.get("id") == file_id and body.get("trashed") is False


_MEETING_ID: Final = re.compile(r"[A-Za-z0-9._:-]{1,200}")

RECORDER_CHECK_SECONDS: Final = 5.0
"""Most seconds one call to the recorder takes in the live check; the call's own deadline
(`Asking.live_budget`) usually ends it first."""


class RecorderMeetings:
    """The meeting recorder as it is now, for the live check
    (`history_search.RecorderCheck`): the meeting read as the person, with their own token,
    in a session of its own (`recorder_api.Connection`).

    The token goes to the recorder alone: `RECORDER_URL` is fixed in code, and the
    connection checks each request is HTTPS to the recorder's domain before the token is
    put on it (`recorder_api.recorder_address`). Redirects are never followed. The token is
    checked before every request, the session's opening requests included, and a token the
    recorder refuses is not tried again. Only the recorder's documented answer for that
    meeting opens it (`recorder_api.proves_meeting`); anything else is False.

    The person's token is had from their saved sign-in, once per call for all its checks
    (`recorder_sign_in.person_sign_in`): the database's clock decides whether it is due,
    never this host's, and a due one is renewed claim first. A renewal under way elsewhere
    is waited for within the call's `budget`, then its token is used. A renewal this call
    started runs to its end even when the call's checks are cut off, so its answer is saved,
    never left half done. The token had has more than `RENEW_BEFORE` left by the database's
    clock, and is used for at most that long by this host's elapsed time (`elapsed`), so
    the host's own date and time judge nothing.

    A wait the recorder asks for (`RateLimited`) fails the check: nothing opens. The check
    neither keeps that wait nor reads the one the copy worker keeps; it runs with the
    history store's reader login alone. A token with no saved sign-in behind it (no
    `sessions`, or no person ids) is used as given, until its expiry by `clock`."""

    def __init__(
        self,
        client: httpx.AsyncClient,
        *,
        sessions: async_sessionmaker[AsyncSession] | None = None,
        budget: timedelta = timedelta(seconds=3),
        clock: Callable[[], datetime] = lambda: datetime.now(UTC),
        elapsed: Callable[[], float] = time.monotonic,
    ) -> None:
        """`clock` is this host's date and time, for the call's own deadline (`budget`)
        alone; `elapsed` is its steady clock, for how long a token had stays in use."""
        if client.follow_redirects:
            raise ValueError("the recorder's client must not follow redirects")
        self._client = client
        self._sessions = sessions
        self._budget = budget
        self._clock = clock
        self._elapsed = elapsed
        self._had: dict[tuple[uuid.UUID, uuid.UUID], asyncio.Task[tuple[str, float]]] = {}

    async def __call__(self, person: PersonRecorder, meeting_id: str) -> bool:
        if not _MEETING_ID.fullmatch(meeting_id):
            return False
        token = await self._token(person)
        if token is None:
            return False
        session = Connection(self._client, RECORDER_URL, token, RECORDER_CHECK_SECONDS)
        try:
            return await session.meeting_opens(meeting_id)
        except RecorderError:
            return False

    async def _token(self, person: PersonRecorder) -> _OneToken | None:
        """The person's one token for this call; None when it cannot be had."""
        tenant_id, account_id = person.tenant_id, person.account_id
        if self._sessions is None or tenant_id is None or account_id is None:
            if not _TOKEN.fullmatch(person.token):
                return None
            ends, clock = person.expires_at, self._clock
            return _OneToken(person.token, lambda: clock() < ends)
        key = (tenant_id, account_id)
        had = self._had.get(key)
        if had is None:
            until = self._clock() + self._budget
            sign_in = person_sign_in(
                self._sessions,
                key[0],
                key[1],
                self._client,
                clock=self._clock,
                wait_until=lambda: until,
            )
            had = asyncio.ensure_future(self._have(sign_in))
            self._had[key] = had
            _UNDER_WAY.add(had)
            had.add_done_callback(_settled)
        try:
            token, began = await asyncio.shield(had)
        except RecorderError:
            return None
        if not _TOKEN.fullmatch(token):
            return None
        last, elapsed = began + RENEW_BEFORE.total_seconds(), self._elapsed
        return _OneToken(token, lambda: elapsed() < last)

    async def _have(self, sign_in: Renewal) -> tuple[str, float]:
        """The saved token, renewed first when the database's clock says it is due, and when
        it was asked for by this host's steady clock: it has more than `RENEW_BEFORE` left
        from then."""
        began = self._elapsed()
        return await sign_in.access(), began


_UNDER_WAY: set[asyncio.Task[tuple[str, float]]] = set()
"""Renewals that outlive the call that started them, held until they end."""


def _settled(task: asyncio.Task[tuple[str, float]]) -> None:
    """A renewal ended: let it go, its failure taken (the checks waiting on it saw it)."""
    _UNDER_WAY.discard(task)
    if not task.cancelled():
        task.exception()


class _OneToken:
    """A person's one token, as `recorder_api.Access`: checked with `usable` on every
    request, refused once, never renewed."""

    def __init__(self, token: str, usable: Callable[[], bool]) -> None:
        self._token = token
        self._usable = usable

    async def access(self, *, stale: str | None = None) -> str:
        if stale is not None:
            raise SignInRefused("the recorder refused the person's token")
        if not self._usable():
            raise SignInRefused("the person's token has expired")
        return self._token


def _drive_file(file_id: str) -> httpx.URL | None:
    """The file's address at Drive's API, only when it is HTTPS to `DRIVE_HOST` on the
    default port with no user name, and the id is a Drive id; None otherwise."""
    if not FOLDER_ID.fullmatch(file_id):
        return None
    url = httpx.URL(f"{DRIVE_FILES}/{file_id}")
    if (
        url.scheme != "https"
        or url.host != DRIVE_HOST
        or url.port not in (None, 443)
        or url.userinfo
    ):
        return None
    return url


def _object(response: httpx.Response) -> dict[str, object]:
    """The response's JSON object; empty when it is none."""
    try:
        body: object = response.json()
    except ValueError:
        return {}
    return cast(dict[str, object], body) if isinstance(body, dict) else {}


def _seconds(*given: object) -> float:
    """The first of `given` that reads as seconds; one second when none does."""
    for value in given:
        try:
            seconds = float(str(value))
        except ValueError:
            continue
        if seconds >= 0:
            return seconds
    return 1.0


async def held_back(runtime: McpRuntime, place: CallPlace) -> str:
    """The tool left content out at `place` for its asker: the sentence for
    `Answer.held_back`. It is also noted for the offer the room shows its asker after the
    turn (`private_answer.record_withheld`); the agent's sentence offers nothing itself."""
    async with runtime.session_factory() as session, session.begin():
        await record_withheld(session, place)
    return HELD_BACK


__all__ = [
    "FOR_AGENT",
    "READ",
    "Answer",
    "DiscordMessages",
    "DriveFiles",
    "RecorderMeetings",
    "begin",
    "held_back",
    "reader",
    "refusal",
]
