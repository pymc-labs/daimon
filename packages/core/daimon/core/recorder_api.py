"""The meeting recorder's API: one session with it, as whoever's bearer token it is given.

The recorder is an MCP server over HTTP: JSON-RPC 2.0 calls, each answered as plain JSON or
as an event stream carrying one message. A `Connection` is one session with it: it opens the
session on its first call, keeps the session id, and asks its `Access` for a bearer token
before every call. The history copy's worker gives it the workspace's sign-in
(`daimon.adapters.history_sync.recorder.SignIn`); the history search's live check gives it
a person's own token.

A bearer token goes to `RECORDER_URL` alone, fixed in code: each request is checked to be
HTTPS to a host of `RECORDER_DOMAIN` (`recorder_address`) before the token is put on it, and
redirects are never followed (the caller's client must not follow them). Neither a token
nor an answer's body is ever logged or put in an error.
"""

from __future__ import annotations

import asyncio
import json
import math
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from datetime import UTC, datetime
from email.utils import parsedate_to_datetime
from typing import Any, Final, Protocol, cast

import httpx

GET_MEETING = "get_meeting"
LIST_MEETINGS = "list_meetings"
LIST_COLLECTIONS = "list_collections"
GET_CURRENT_USER = "get_current_user"
PAGE_SIZE = 16
"""The most meetings the recorder lists in one page."""
PROTOCOL = "2025-03-26"
RECORDER_URL: Final = "https://app.bluedothq.com/api/v1/mcp"
"""The recorder's MCP endpoint, the only address its bearer token is sent to."""
RECORDER_DOMAIN: Final = "bluedothq.com"
"""The recorder's own domain: its endpoint's and its sign-in's hosts are this or under it."""
RETRY_DEFAULT_S = 30 * 60.0
"""How long to wait after a 429 that says no time."""
RETRY_MOST_S = 365 * 24 * 60 * 60.0
"""The longest wait a 429 is taken at: a year. A wait above it is capped at it."""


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
    uploader: str | None = None
    """Who uploaded the recording, as the recorder says (`uploadedBy.email`), as a person key
    (`email::<lowercased address>`); None when it names no one."""
    shared: tuple[str, ...] = ()
    """The people the recorder says the recording is shared with, as sorted person keys,
    never its participants. Only a recording in no collection is kept for its uploader and
    these alone."""


def _now() -> datetime:
    return datetime.now(UTC)


def _person_key(raw: object) -> str | None:
    """An address, or an object with `email`, as a person key; None for anything else."""
    email = _text(raw if isinstance(raw, str) else _obj(raw).get("email")).strip().lower()
    return f"email::{email}" if email else None


def _shared(answer: dict[str, Any]) -> tuple[str, ...]:
    """The people the recording is shared with (`sharedWithUsers`, each an address or an
    object with `email`), as sorted person keys. Anything else counts for no one."""
    keys = (_person_key(raw) for raw in _items(answer.get("sharedWithUsers")))
    return tuple(sorted({k for k in keys if k is not None}))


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


class Access(Protocol):
    """Who a session's calls are made as: a bearer token before every call."""

    async def access(self, *, stale: str | None = None) -> str:
        """A bearer token. `stale` is one the recorder just refused: never returned again;
        a new one, or `SignInRefused`."""
        ...


@dataclass(slots=True)
class Connection:
    """One workspace's session with the recorder."""

    http: httpx.AsyncClient
    url: str
    signin: Access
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
        answer = await self._read_meeting(meeting_id)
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
            _person_key(_obj(answer.get("uploadedBy"))),
            _shared(answer),
        )

    async def current_email(self) -> str | None:
        """The address of the person this session's token belongs to, as the recorder says
        (`get_current_user`), trimmed and in lower case; None when the answer gives none."""
        answer = await self._tool(GET_CURRENT_USER, {})
        for found in (answer.get("email"), _obj(answer.get("user")).get("email")):
            email = _text(found).strip().lower()
            if email:
                return email
        return None

    async def meeting_opens(self, meeting_id: str) -> bool:
        """Whether the recorder opens `meeting_id` to this session's caller now: only its
        documented answer for that meeting counts (`proves_meeting`). `NotFound` when it is
        gone; any other failure raises `RecorderError`."""
        answer = await self._read_meeting(meeting_id)
        return proves_meeting(answer, meeting_id)

    async def _read_meeting(self, meeting_id: str) -> dict[str, Any]:
        """The recorder's answer for one meeting: the one read of a meeting, which names it by
        `videoId`, as the recorder's tool declares. `NotFound` when it is gone."""
        return await self._tool(GET_MEETING, {"videoId": meeting_id}, missing_ok=True)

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
            raise RateLimited(retry_after(resp, self.clock))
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


def proves_meeting(answer: Mapping[str, Any], meeting_id: str) -> bool:
    """Whether `answer` is the recorder's successful read of `meeting_id`: its `id` is that
    meeting's, it has a title and a creation time, it carries no error, and its status, when
    given, is active. Anything else, an empty or partial answer included, proves nothing."""
    if "error" in answer or answer.get("id") != meeting_id:
        return False
    if not isinstance(answer.get("title"), str) or _when(answer.get("dateCreated")) is None:
        return False
    status = answer.get("status")
    return status is None or _obj(status).get("value") == "active"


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


def retry_after(resp: httpx.Response, clock: Callable[[], datetime]) -> float:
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


__all__ = [
    "GET_CURRENT_USER",
    "GET_MEETING",
    "LIST_COLLECTIONS",
    "LIST_MEETINGS",
    "PAGE_SIZE",
    "PROTOCOL",
    "RECORDER_DOMAIN",
    "RECORDER_URL",
    "RETRY_DEFAULT_S",
    "RETRY_MOST_S",
    "Access",
    "Connection",
    "Detail",
    "NotFound",
    "Page",
    "RateLimited",
    "ReconnectNeeded",
    "RecorderError",
    "RenewalBusy",
    "Row",
    "SignInMissing",
    "SignInRefused",
    "proves_meeting",
    "recorder_address",
    "retry_after",
]
