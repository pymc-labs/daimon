"""The meeting recorder's API, and the workspace's sign-in to it.

The recorder is an MCP server over HTTP: JSON-RPC 2.0 calls, each answered as plain JSON or
as an event stream carrying one message. A `Connection` is one workspace's session with it:
it opens the session on its first call, keeps the session id, and asks `SignIn` for a bearer
token before every call.

The saved sign-in is the workspace's copy key `RECORDER_KEY` (`daimon.core.key_home.
copy_key`): held for the copy, read by the workspace alone, never by a call or a place. Its
secrets go to the recorder alone: the bearer token to `RECORDER_URL`, fixed in code, and the
refresh token to the sign-in's saved `token_url`. Each request is checked to be HTTPS to a
host of `RECORDER_DOMAIN` before a secret is put on it, and redirects are never followed; a
saved `token_url` anywhere else is a sign-in Daimon can't use.

Its refresh token rotates on every renewal and the recorder refuses one used twice, so every
user of the sign-in goes through one mark saved with it, never a lock in one process:

1. A renewal first saves "renewal under way" over the key (`replace_copy_key`, compare and
   swap) and commits, then calls the recorder. Anyone who finds a fresh mark leaves the pass
   (`RenewalBusy`) and tries next pass.
2. The answer is saved, and committed, before the new access token is used, and clears the
   mark. When that save loses to another writer, the saved copy is read again and its token
   used, or the pass stops; an answer is never used unsaved. A refusal (400 or 401) saves
   "connect again" instead (`ReconnectNeeded`): copying stops quietly until an admin
   connects the recorder again, and nothing retries it.
3. A mark older than the lease means a renewal was cut off (a crash, or an answer that never
   came or never got saved), so the saved refresh token may be spent. The renewal is tried
   once more, and the mark records that this once is used: a refusal, or a second cut-off,
   saves "connect again". A replacement token the recorder sent but that was never saved is
   lost this way; the sign-in then needs connecting again.

The recorder's rate limit (429, on a renewal as on any call) is kept whole as asked, up to
a year (`RETRY_MOST_S`). Neither a token nor the saved values nor an answer's body is ever
logged or put in an error.
"""

from __future__ import annotations

import asyncio
import json
import math
import uuid
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from email.utils import parsedate_to_datetime
from typing import Any, Final, NoReturn, cast

import httpx
import structlog
from daimon.core import key_home
from daimon.core.history_copy import RECORDER_KEY
from daimon.core.key_home import NoKey, SavedKey
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

log = structlog.get_logger(__name__)

GET_MEETING = "get_meeting"
LIST_MEETINGS = "list_meetings"
LIST_COLLECTIONS = "list_collections"
PAGE_SIZE = 16
"""The most meetings the recorder lists in one page."""
PROTOCOL = "2025-03-26"
RENEW_BEFORE = timedelta(seconds=60)
RECORDER_URL: Final = "https://app.bluedothq.com/api/v1/mcp"
"""The recorder's MCP endpoint, the only address its bearer token is sent to."""
RECORDER_DOMAIN: Final = "bluedothq.com"
"""The recorder's own domain: its endpoint's and its sign-in's hosts are this or under it."""
RETRY_DEFAULT_S = 30 * 60.0
"""How long to wait after a 429 that says no time."""
RETRY_MOST_S = 365 * 24 * 60 * 60.0
"""The longest wait a 429 is taken at: a year. A wait above it is capped at it."""
RENEWING = "renewing"
"""The saved mark of a renewal under way: when it began."""
RECONNECT = "reconnect"
"""The saved mark of a sign-in the recorder refused: an admin connects it again."""


class RecorderError(Exception):
    """The recorder did not answer usefully. The text never carries an answer's body."""


class RateLimited(RecorderError):
    """The recorder asked for no calls for `retry_after` seconds."""

    def __init__(self, retry_after: float) -> None:
        super().__init__("the recorder's rate limit was reached")
        self.retry_after = retry_after


class NotFound(RecorderError):
    """The recorder has no such meeting (deleted)."""


class SignInMissing(RecorderError):
    """The workspace has no usable saved sign-in to the recorder."""


class SignInRefused(RecorderError):
    """The recorder refused the sign-in or its renewal."""


class ReconnectNeeded(SignInRefused):
    """The saved sign-in is marked to be connected again: copying stops until it is."""


class RenewalBusy(RecorderError):
    """Another user of the sign-in is renewing it now: try next pass."""


@dataclass(frozen=True, slots=True)
class Row:
    """One meeting of the recorder's listing."""

    id: str
    collection: str | None
    """None for a personal recording, in no collection."""
    created: datetime | None


@dataclass(frozen=True, slots=True)
class Page:
    rows: tuple[Row, ...]
    last: bool


@dataclass(frozen=True, slots=True)
class Detail:
    """One meeting as the recorder returns it, without its collection."""

    title: str
    at: datetime | None
    people: tuple[tuple[str, str], ...]
    """(person key `email::<lowercased address>`, name)."""
    lines: tuple[tuple[str, str], ...]
    """Notes first (no speaker), then the transcript: (speaker, text)."""


def _now() -> datetime:
    return datetime.now(UTC)


def _obj(value: object) -> dict[str, Any]:
    return cast("dict[str, Any]", value) if isinstance(value, dict) else {}


def _items(value: object) -> list[Any]:
    return cast("list[Any]", value) if isinstance(value, list) else []


def _ident(value: object) -> str | None:
    """An identifier as the recorder sends it: a non-empty string, or a whole number that is
    not a boolean (Python counts `True` as 1). None for anything else."""
    if isinstance(value, bool) or not isinstance(value, (str, int)):
        return None
    return str(value) or None


def _text(value: object) -> str:
    return value.strip() if isinstance(value, str) else ""


def _when(value: object) -> datetime | None:
    if not isinstance(value, str) or not value:
        return None
    try:
        when = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return None
    return when if when.tzinfo is not None else when.replace(tzinfo=UTC)


def _listing_page(answer: Mapping[str, Any], page: int, size: int) -> Page:
    """`answer` as one page of the listing, checked whole (see `Connection.list_meetings`).
    The page is the last when the pagination says so, or, when it says nothing, when the
    recorder sent fewer items than asked."""
    sent = answer.get("items")
    if not isinstance(sent, list):
        raise RecorderError("the recorder's listing had no list of meetings")
    items = cast("list[Any]", sent)
    rows: list[Row] = []
    for raw in items:
        if not isinstance(raw, dict):
            raise RecorderError("the recorder's listing had a meeting that is not an object")
        row = cast("dict[str, Any]", raw)
        ident, named = _ident(row.get("id")), row.get("collectionId")
        if ident is None:
            raise RecorderError("the recorder's listing had a meeting without an id")
        collection = None if named is None or named == "" else _ident(named)
        if named not in (None, "") and collection is None:
            raise RecorderError(
                "the recorder's listing had a meeting with an unreadable collection"
            )
        rows.append(
            Row(
                ident,
                collection,
                _when(row.get("createdAt")),
            )
        )
    paging = answer.get("pagination", {})
    if not isinstance(paging, dict):
        raise RecorderError("the recorder's listing had unreadable pagination")
    said: list[bool] = []
    for key in ("totalPages", "pageCount", "totalPageCount"):
        total = cast("dict[str, Any]", paging).get(key)
        if total is None:
            continue
        if isinstance(total, bool) or not isinstance(total, int) or total < 0:
            raise RecorderError("the recorder's listing had an unreadable page count")
        said.append(page >= total)
    for key in ("hasNextPage", "hasMore", "hasNext"):
        more = cast("dict[str, Any]", paging).get(key)
        if more is None:
            continue
        if not isinstance(more, bool):
            raise RecorderError("the recorder's listing had an unreadable next-page flag")
        said.append(not more)
    if said and len(set(said)) > 1:
        raise RecorderError("the recorder's listing's pagination disagreed with itself")
    last = said[0] if said else len(items) < size
    if not items and not last:
        raise RecorderError("the recorder's listing sent an empty page before its end")
    return Page(tuple(rows), last)


class SignIn:
    """One workspace's access token, renewed through its copy key (see the module)."""

    def __init__(
        self,
        sessions: async_sessionmaker[AsyncSession],
        tenant_id: uuid.UUID,
        http: httpx.AsyncClient,
        *,
        timeout_s: float,
        clock: Callable[[], datetime] = _now,
    ) -> None:
        self._sessions = sessions
        self.tenant_id = tenant_id
        self._http = http
        self._timeout = timeout_s
        self.clock = clock
        self.lease = timedelta(seconds=max(2 * timeout_s, 60.0))
        """How long a renewal's mark holds others off: past it, the renewal was cut off."""

    async def _saved(self, session: AsyncSession) -> SavedKey:
        found = await key_home.copy_key(session, self.tenant_id, RECORDER_KEY)
        if isinstance(found, NoKey):
            raise SignInMissing("no saved sign-in to the recorder")
        if found.values.get(RECONNECT):
            raise ReconnectNeeded("the recorder's sign-in needs connecting again")
        return found

    async def access(self, *, stale: str | None = None) -> str:
        """A bearer token that is not near its end. `stale` is one the recorder just
        refused: it is never returned, the key is renewed instead."""
        async with self._sessions() as session:
            for _ in range(3):
                found = await self._saved(session)
                values = found.values
                usable = self._usable(values)
                if usable is not None and usable != stale:
                    return usable
                mark = _obj(values.get(RENEWING))
                began = _when(mark.get("at"))
                if began is not None and self.clock() - began < self.lease:
                    raise RenewalBusy("the recorder's sign-in is being renewed")
                if began is not None and mark.get("retry"):
                    # The one try after a renewal cut off was cut off too.
                    await self._reconnect(session, found)
                marked = {
                    **values,
                    RENEWING: {"at": self.clock().isoformat(), "retry": began is not None},
                }
                if not await self._swap(session, found, marked):
                    continue
                claimed = await self._saved(session)
                if claimed.values.get(RENEWING) != marked[RENEWING]:
                    continue
                return await self._renew(session, claimed)
            raise RecorderError("the saved sign-in kept changing under the renewal")

    def _usable(self, values: Mapping[str, Any]) -> str | None:
        token = values.get("access_token")
        expires = _when(values.get("expires_at"))
        if not isinstance(token, str) or not token or expires is None:
            return None
        return token if expires - self.clock() > RENEW_BEFORE else None

    async def _swap(self, session: AsyncSession, old: SavedKey, values: Mapping[str, Any]) -> bool:
        """Save `values` over `old` and commit; False when another writer saved first."""
        won = await key_home.replace_copy_key(session, self.tenant_id, RECORDER_KEY, old, values)
        await session.commit()
        return won

    async def _reconnect(
        self, session: AsyncSession, found: SavedKey, why: str = "the recorder refused to renew it"
    ) -> NoReturn:
        values = {k: v for k, v in found.values.items() if k != RENEWING}
        await self._swap(session, found, {**values, RECONNECT: True})
        log.warning(
            "history_sync.recorder_reconnect_needed", tenant_id=str(self.tenant_id), why=why
        )
        raise ReconnectNeeded(f"the recorder's sign-in needs connecting again: {why}")

    async def _renew(self, session: AsyncSession, claimed: SavedKey) -> str:
        """Renew the key `claimed` (marked as being renewed by this call), save the answer,
        and use only the token that was saved."""
        values = {k: v for k, v in claimed.values.items() if k != RENEWING}
        refresh, url, client = (
            values.get("refresh_token"),
            values.get("token_url"),
            values.get("client_id"),
        )
        if not (isinstance(refresh, str) and isinstance(url, str) and isinstance(client, str)):
            await self._swap(session, claimed, values)
            raise SignInMissing("the saved sign-in to the recorder is incomplete")
        try:
            address = recorder_address(url)
        except RecorderError:
            # Not the recorder's: nothing is sent, and the sign-in is marked as needing
            # connecting again, so the status says so and no later pass claims it.
            await self._reconnect(session, claimed, "its saved address is not the recorder's")
        try:
            resp = await self._http.post(
                address,
                data={"grant_type": "refresh_token", "refresh_token": refresh, "client_id": client},
                headers={"Accept": "application/json"},
                timeout=self._timeout,
            )
        except httpx.HTTPError as err:
            # The answer never came: the refresh token may be spent. The mark stays: the
            # next try waits out the lease, then renews once more, or, if this was that
            # once, saves "connect again".
            raise RecorderError("the recorder's sign-in did not answer") from err
        if resp.status_code == 429:
            await self._swap(session, claimed, values)
            raise RateLimited(_retry_after(resp, self.clock))
        if resp.status_code in (400, 401):
            await self._reconnect(session, claimed)
        if resp.status_code != 200:
            raise RecorderError(f"the recorder's sign-in answered {resp.status_code}")
        try:
            body = _obj(resp.json())
        except ValueError as err:
            raise RecorderError("the recorder's sign-in answer was not readable") from err
        access, rotated = body.get("access_token"), body.get("refresh_token")
        expires_in = body.get("expires_in")
        if not isinstance(access, str) or not access:
            raise RecorderError("the recorder's sign-in answer had no access token")
        seconds = float(expires_in) if isinstance(expires_in, (int, float)) else 900.0
        renewed = {
            **values,
            "access_token": access,
            "refresh_token": rotated if isinstance(rotated, str) and rotated else refresh,
            "expires_at": (self.clock() + timedelta(seconds=seconds)).isoformat(),
        }
        if await self._swap(session, claimed, renewed):
            return access
        # Another writer judged this renewal cut off and wrote over its mark: its copy is
        # the saved one, so use that or stop; this answer is never used unsaved.
        log.warning("history_sync.recorder_renewal_unsaved", tenant_id=str(self.tenant_id))
        winner = self._usable((await self._saved(session)).values)
        if winner is None:
            raise RecorderError("another renewal of the recorder's sign-in won")
        return winner


@dataclass(slots=True)
class Connection:
    """One workspace's session with the recorder."""

    http: httpx.AsyncClient
    url: str
    signin: SignIn
    timeout_s: float
    clock: Callable[[], datetime] = _now
    _session_id: str | None = field(default=None, init=False)
    _ids: int = field(default=0, init=False)

    async def list_collections(self) -> dict[str, str]:
        """The recorder's collections, by id with names."""
        answer = await self._tool(LIST_COLLECTIONS, {})
        rows = _items(answer.get("collections") or answer.get("items"))
        names: dict[str, str] = {}
        for raw in rows:
            row = _obj(raw)
            ident = _ident(row.get("id"))
            if ident is not None:
                names[ident] = _text(row.get("name"))
        return names

    async def list_meetings(self, page: int, size: int = PAGE_SIZE) -> Page:
        """One page of the listing, from page 1. A page whose envelope or any row is not as
        expected raises `RecorderError`: a page read wrong must never end a listing, since
        the end of one removes what it did not show."""
        answer = await self._tool(LIST_MEETINGS, {"pageNumber": page, "pageSize": size})
        return _listing_page(answer, page, size)

    async def get_meeting(self, meeting_id: str) -> Detail:
        """One meeting with its notes, transcript and people. `NotFound` when it is gone."""
        answer = await self._tool(GET_MEETING, {"id": meeting_id}, missing_ok=True)
        people: dict[str, str] = {}
        for raw in _items(answer.get("meetingParticipants")):
            person = _obj(raw)
            email = _text(person.get("email")).lower()
            if email and f"email::{email}" not in people:
                people[f"email::{email}"] = _text(person.get("name"))
        lines: list[tuple[str, str]] = []
        for raw in _items(_obj(answer.get("summary")).get("entries")):
            entry = _obj(raw)
            body = _flatten(entry.get("blocks"))
            head = _text(entry.get("name"))
            note = f"{head}\n{body}" if head and body else head or body
            if note:
                lines.append(("", note))
        for raw in _items(answer.get("transcription")):
            said = _obj(raw)
            words = _text(said.get("text"))
            if words:
                tag = said.get("speakerTag")
                speaker = "" if tag is None or tag == "" else _ident(tag)
                if speaker is None:
                    raise RecorderError("the recorder's meeting had an unreadable speaker")
                lines.append((speaker, words))
        return Detail(
            _text(answer.get("title")),
            _when(answer.get("dateCreated")),
            tuple(people.items()),
            tuple(lines),
        )

    async def _tool(
        self, name: str, arguments: Mapping[str, Any], *, missing_ok: bool = False
    ) -> dict[str, Any]:
        await self._open()
        message = await self._rpc("tools/call", {"name": name, "arguments": dict(arguments)})
        result = _obj(message.get("result"))
        content = _items(result.get("content"))
        if result.get("isError"):
            said = _text(_obj(content[0]).get("text")).lower() if content else ""
            if missing_ok and "not found" in said:
                raise NotFound("the recorder has no such meeting")
            raise RecorderError(f"the recorder refused {name}")
        structured = result.get("structuredContent")
        if isinstance(structured, dict):
            return cast("dict[str, Any]", structured)
        if content:
            try:
                return _obj(json.loads(_text(_obj(content[0]).get("text"))))
            except ValueError as err:
                raise RecorderError(f"the recorder's {name} answer was not readable") from err
        raise RecorderError(f"the recorder's {name} answer was empty")

    async def _open(self) -> None:
        if self._session_id is not None:
            return
        await self._rpc(
            "initialize",
            {
                "protocolVersion": PROTOCOL,
                "capabilities": {},
                "clientInfo": {"name": "daimon", "version": "1"},
            },
        )
        await self._rpc("notifications/initialized", None, notify=True)

    async def _rpc(
        self, method: str, params: Mapping[str, Any] | None, *, notify: bool = False
    ) -> dict[str, Any]:
        message: dict[str, Any] = {"jsonrpc": "2.0", "method": method}
        if params is not None:
            message["params"] = dict(params)
        if not notify:
            self._ids += 1
            message["id"] = self._ids
        token = await self.signin.access()
        resp = await self._send(message, token)
        if resp.status_code == 401:
            token = await self.signin.access(stale=token)
            resp = await self._send(message, token)
        if resp.status_code == 401:
            raise SignInRefused("the recorder refused the sign-in")
        if resp.status_code == 429:
            raise RateLimited(_retry_after(resp, self.clock))
        if resp.status_code >= 400:
            raise RecorderError(f"the recorder answered {resp.status_code}")
        if method == "initialize":
            self._session_id = resp.headers.get("mcp-session-id") or ""
        if notify:
            return {}
        answer = _message(resp)
        if "error" in answer:
            raise RecorderError(f"the recorder refused {method}")
        return answer

    async def _send(self, message: dict[str, Any], token: str) -> httpx.Response:
        address = recorder_address(self.url)
        headers = {
            "Authorization": f"Bearer {token}",
            "Accept": "application/json, text/event-stream",
        }
        if self._session_id:
            headers["Mcp-Session-Id"] = self._session_id
        try:
            async with asyncio.timeout(self.timeout_s):
                return await self.http.post(
                    address, json=message, headers=headers, timeout=self.timeout_s
                )
        except (httpx.HTTPError, TimeoutError) as err:
            raise RecorderError("the recorder did not answer") from err


def recorder_address(address: str) -> httpx.URL:
    """`address`, only when it is HTTPS to the recorder's domain (`RECORDER_DOMAIN` or a host
    under it); `RecorderError` before any secret is put on a request to anywhere else."""
    try:
        url = httpx.URL(address)
    except httpx.InvalidURL:
        raise RecorderError("the address is not the recorder's") from None
    host = url.host
    ours = host == RECORDER_DOMAIN or host.endswith("." + RECORDER_DOMAIN)
    if url.scheme != "https" or not ours or url.port not in (None, 443) or url.userinfo:
        raise RecorderError("the address is not the recorder's")
    return url


def _retry_after(resp: httpx.Response, clock: Callable[[], datetime]) -> float:
    """The seconds a 429 asks for, as seconds or as a date, whole up to `RETRY_MOST_S`; half
    an hour when it says none that can be read."""
    said = resp.headers.get("retry-after", "").strip()
    try:
        wait = float(said)
    except ValueError:
        try:
            when = cast("datetime", parsedate_to_datetime(said))
        except (TypeError, ValueError, IndexError):
            return RETRY_DEFAULT_S
        if when.tzinfo is None:
            when = when.replace(tzinfo=UTC)
        wait = (when - clock()).total_seconds()
    if math.isnan(wait):
        return RETRY_DEFAULT_S
    return min(max(wait, 0.0), RETRY_MOST_S)


def _message(resp: httpx.Response) -> dict[str, Any]:
    """The JSON-RPC message of an answer sent as JSON or as an event stream."""
    try:
        if "text/event-stream" not in resp.headers.get("content-type", ""):
            return _obj(resp.json())
        for block in resp.text.replace("\r\n", "\n").split("\n\n"):
            data = "\n".join(
                line[5:].removeprefix(" ") for line in block.split("\n") if line.startswith("data:")
            )
            if not data:
                continue
            found = _obj(json.loads(data))
            if "result" in found or "error" in found:
                return found
    except ValueError as err:
        raise RecorderError("the recorder's answer was not readable") from err
    raise RecorderError("the recorder's answer had no message")


def _flatten(blocks: object) -> str:
    """A summary entry's blocks (text, or a list of strings or nested blocks) as text."""
    if isinstance(blocks, str):
        return blocks.strip()
    if isinstance(blocks, dict):
        found = cast("dict[str, Any]", blocks)
        return _flatten(found.get("text") or found.get("items") or found.get("content"))
    parts = [_flatten(b) for b in _items(blocks)]
    return "\n".join(p for p in parts if p)


class Recorders:
    """The worker's one recorder client; `connect` gives a workspace its own session."""

    def __init__(
        self,
        sessions: async_sessionmaker[AsyncSession],
        http: httpx.AsyncClient,
        *,
        timeout_s: float,
        clock: Callable[[], datetime] = _now,
    ) -> None:
        if http.follow_redirects:
            raise ValueError("the recorder's client must not follow redirects")
        self._sessions = sessions
        self._http = http
        self._url = RECORDER_URL
        self._timeout = timeout_s
        self._clock = clock

    def connect(self, tenant_id: uuid.UUID) -> Connection:
        signin = SignIn(
            self._sessions, tenant_id, self._http, timeout_s=self._timeout, clock=self._clock
        )
        return Connection(self._http, self._url, signin, self._timeout, self._clock)
