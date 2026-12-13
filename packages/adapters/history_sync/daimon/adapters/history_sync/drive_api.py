"""Drive's API, as the Drive copy reads it: as the workspace's one reader (`DriveAccess`).

Six calls, each a GET to `DRIVE_URL`:

- `folder`: a named folder (`files/<id>`), before each whole listing of it.
- `children`: one page of a folder's files and folders (`files?q='<id>' in parents`), in
  every shared drive and My Drive, files in the trash included.
- `permissions`: a file's sharing, every page (`files/<id>/permissions`).
- `export`: a Google Doc's or Slides' text, or a Sheet's first tab as CSV
  (`files/<id>/export`), at most `EXPORT_CAP` bytes.
- `download`: a plain text or Markdown file (`files/<id>?alt=media`), at most
  `DOWNLOAD_CAP` bytes.

Past its cap, or when Drive withholds it (too large to export, downloads turned off), a
file's text is None and only its name is kept.
- `about`: whether Drive answers the reader at all, asked right after a 404.

Each answer is checked whole before any of it is used: one that is not as the API documents
it, a listing Drive says is incomplete, or one that names a file twice, raises `DriveError`
and nothing of it is used. A 429, or a 403 for a rate limit, raises `RateLimited` with the
wait asked for, kept whole up to a year; a 401 raises `Refused`; a 404 raises `NotFound`.
No request is sent once the reader's token has expired (`DriveAccess.expires_at`, by the
client's clock): it raises `Expired` instead, so a pass ends between any two requests.

The reader's token goes to Drive's API alone: its address is `DRIVE_URL`, fixed in code,
and each request is checked to be HTTPS to `DRIVE_HOST`, on the default port and with no
user name, before the token is put on it. Redirects are never followed. Neither a token
nor an answer's body is ever logged or put in an error.
"""

from __future__ import annotations

import json
import re
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any, Final, cast

import httpx
from daimon.adapters.history_sync.company_page import retry_after
from daimon.adapters.history_sync.store import DriveFile
from daimon.core.history_copy import FOLDER_ID, DriveAccess

DRIVE_URL: Final = "https://www.googleapis.com/drive/v3"
"""Drive's API, the only address the reader's token is sent to."""
DRIVE_HOST: Final = "www.googleapis.com"
PAGE_SIZE = 1000
"""The most files and folders one page of a folder's listing holds."""
PERMISSION_PAGES = 20
"""The most pages of 100 a file's sharing may take; past them it is refused as unreadable."""
EXPORT_CAP = 10 * 1024 * 1024
"""The most bytes of a Google file's exported text read; past it, only its name is kept.
Drive itself refuses to export more."""
DOWNLOAD_CAP = 20 * 1024 * 1024
"""The most bytes of a plain text file read; past it, only its name is kept."""
ANSWER_CAP = 10 * 1024 * 1024
"""The most bytes of any other answer read; past it, the answer is refused."""
RETRY_DEFAULT_S = 60.0
"""How long to wait after a rate limit that says no time."""

FOLDER: Final = "application/vnd.google-apps.folder"
EXPORTS: Final[Mapping[str, str]] = {
    "application/vnd.google-apps.document": "text/plain",
    "application/vnd.google-apps.presentation": "text/plain",
    "application/vnd.google-apps.spreadsheet": "text/csv",
}
"""Google files whose text Drive exports, and as what."""
DOWNLOADS: Final = frozenset({"text/plain", "text/markdown"})
"""Files whose bytes are their text."""
NAME_ONLY: Final = frozenset(
    {
        "application/pdf",
        "application/vnd.openxmlformats-officedocument.wordprocessingml.document",
        "application/vnd.openxmlformats-officedocument.presentationml.presentation",
        "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
    }
)
"""Files copied by their name alone: their text needs a parser of its own."""
COPIED: Final = frozenset({*EXPORTS, *DOWNLOADS, *NAME_ONLY})
"""Every type of file the copy keeps; any other is passed over."""

_LIST_FIELDS = (
    "nextPageToken,incompleteSearch,files(id,name,mimeType,modifiedTime,version,size,"
    "trashed,lastModifyingUser(displayName,emailAddress))"
)
_PERMISSION_FIELDS = (
    "nextPageToken,permissions(id,type,role,emailAddress,domain,allowFileDiscovery,deleted,"
    "expirationTime)"
)
_RATE_REASONS = frozenset({"rateLimitExceeded", "userRateLimitExceeded", "dailyLimitExceeded"})
_NO_TEXT = frozenset({"exportSizeLimitExceeded", "cannotExportFile", "cannotDownloadFile"})
_TOKEN = re.compile(r"[A-Za-z0-9._~+/=-]{20,4096}")
_PAGE_TOKEN = re.compile(r"[\x21-\x7e]{1,4096}")
_WHOLE = re.compile(r"[0-9]{1,19}")
_EMAIL = re.compile(r"[^@\s]{1,64}@[^@\s]{1,255}")


class DriveError(Exception):
    """Drive could not be read, or an answer did not check out. The text never carries an
    answer's body."""


class RateLimited(DriveError):
    """Drive asked for no calls for `retry_after` seconds."""

    def __init__(self, retry_after: float) -> None:
        super().__init__("Drive's rate limit was reached")
        self.retry_after = retry_after


class Refused(DriveError):
    """Drive refused the reader's token (401)."""


class Expired(DriveError):
    """The reader's token has expired; no request was sent."""


class NotFound(DriveError):
    """Drive answered that the file does not exist, or is not the reader's (404): the two
    look the same."""


class _NoText(DriveError):
    """Drive will not give the file's text: it is over its export size, or its owner
    turned off downloads."""


@dataclass(frozen=True, slots=True)
class Folder:
    """A named folder, as Drive answers for it."""

    folder: bool
    """It is a folder, not a file."""
    trashed: bool


@dataclass(frozen=True, slots=True)
class Children:
    """One page of a folder's listing."""

    folders: tuple[str, ...]
    files: tuple[DriveFile, ...]
    """The files on it the copy keeps (`COPIED`); others are passed over."""
    next: str | None
    """The page that follows, or None at the folder's end."""


class DriveApi:
    """Drive's API, for every workspace's reader."""

    def __init__(
        self, http: httpx.AsyncClient, *, clock: Callable[[], datetime] = lambda: datetime.now(UTC)
    ) -> None:
        if http.follow_redirects:
            raise ValueError("the Drive client must not follow redirects")
        self._http = http
        self._clock = clock

    async def folder(self, access: DriveAccess, folder_id: str) -> Folder:
        found = await self._json(
            access,
            f"files/{_id(folder_id)}",
            {"fields": "id,mimeType,trashed", "supportsAllDrives": "true"},
        )
        if found.get("id") != folder_id or not isinstance(found.get("mimeType"), str):
            raise DriveError("Drive answered for another file")
        trashed = found.get("trashed", False)
        if not isinstance(trashed, bool):
            raise DriveError("a folder's trash is not true or false")
        return Folder(found["mimeType"] == FOLDER, trashed)

    async def children(self, access: DriveAccess, folder_id: str, token: str | None) -> Children:
        params = {
            "q": f"'{_id(folder_id)}' in parents",
            "fields": _LIST_FIELDS,
            "pageSize": str(PAGE_SIZE),
            "corpora": "allDrives",
            "includeItemsFromAllDrives": "true",
            "supportsAllDrives": "true",
            "spaces": "drive",
        }
        if token is not None:
            params["pageToken"] = _page_token(token)
        return children(await self._json(access, "files", params))

    async def permissions(self, access: DriveAccess, file_id: str) -> list[dict[str, Any]]:
        """Every entry of the file's sharing."""
        out: list[dict[str, Any]] = []
        token: str | None = None
        for _ in range(PERMISSION_PAGES):
            params = {"fields": _PERMISSION_FIELDS, "pageSize": "100", "supportsAllDrives": "true"}
            if token is not None:
                params["pageToken"] = token
            page = await self._json(access, f"files/{_id(file_id)}/permissions", params)
            out.extend(_permissions(page.get("permissions")))
            token = _next(page)
            if token is None:
                return out
        raise DriveError("a file's sharing is longer than the copy reads")

    async def export(self, access: DriveAccess, file_id: str, mime: str) -> str | None:
        """The Google file's text as `mime`; None when it is too large to export."""
        try:
            body = await self._get(
                access,
                f"files/{_id(file_id)}/export",
                {"mimeType": mime},
                cap=EXPORT_CAP,
                export=True,
            )
        except _NoText:
            return None
        return None if body is None else _text(body)

    async def download(self, access: DriveAccess, file_id: str) -> str | None:
        """The file's bytes as text; None when they are over `DOWNLOAD_CAP`."""
        try:
            body = await self._get(
                access,
                f"files/{_id(file_id)}",
                {"alt": "media", "supportsAllDrives": "true"},
                cap=DOWNLOAD_CAP,
                export=True,
            )
        except _NoText:
            return None
        return None if body is None else _text(body)

    async def about(self, access: DriveAccess) -> bool:
        """Whether Drive answers the reader now. Any other failure is a no; a rate limit, a
        refused or an expired token is raised as it is, to end the pass."""
        try:
            found = await self._json(access, "about", {"fields": "user"})
        except (RateLimited, Refused, Expired):
            raise
        except DriveError:
            return False
        return isinstance(found.get("user"), dict)

    async def _json(
        self, access: DriveAccess, path: str, params: Mapping[str, str]
    ) -> dict[str, Any]:
        body = await self._get(access, path, params, cap=ANSWER_CAP)
        if body is None:
            raise DriveError("Drive's answer is too long")
        try:
            found = json.loads(body)
        except ValueError:
            raise DriveError("Drive's answer is not JSON") from None
        if not isinstance(found, dict):
            raise DriveError("Drive's answer is not an object")
        return cast("dict[str, Any]", found)

    async def _get(
        self,
        access: DriveAccess,
        path: str,
        params: Mapping[str, str],
        *,
        cap: int,
        export: bool = False,
    ) -> bytes | None:
        """The answer's body, or None when it is over `cap` bytes. `export`: a 403 that
        withholds the file's text raises `_NoText`."""
        url = _drive(f"{DRIVE_URL}/{path}")
        if not _TOKEN.fullmatch(access.token):
            raise DriveError("the reader's token is not a token")
        if self._clock() >= access.expires_at:
            raise Expired("the reader's token has expired")
        try:
            async with self._http.stream(
                "GET",
                url,
                params=dict(params),
                headers={"Authorization": f"Bearer {access.token}"},
                follow_redirects=False,
            ) as resp:
                if resp.status_code != 200:
                    await resp.aread()
                    raise self._failed(resp, export=export)
                body = bytearray()
                async for chunk in resp.aiter_bytes():
                    body.extend(chunk)
                    if len(body) > cap:
                        return None
                return bytes(body)
        except httpx.HTTPError as err:
            raise DriveError("Drive did not answer") from err

    def _failed(self, resp: httpx.Response, *, export: bool) -> DriveError:
        status = resp.status_code
        reasons = _reasons(resp) if status == 403 else frozenset[str]()
        if status == 429 or reasons & _RATE_REASONS:
            return RateLimited(retry_after(resp, self._clock, RETRY_DEFAULT_S))
        if status == 401:
            return Refused("Drive refused the reader's token")
        if status == 404:
            return NotFound("Drive does not show the file")
        if export and reasons & _NO_TEXT:
            return _NoText("Drive withholds the file's text")
        return DriveError(f"Drive answered {status}")


def _drive(address: str) -> httpx.URL:
    """`address`, only when it is HTTPS to Drive's API host on the default port with no
    user name; `DriveError` before any token is put on a request to anywhere else."""
    url = httpx.URL(address)
    if (
        url.scheme != "https"
        or url.host != DRIVE_HOST
        or url.port not in (None, 443)
        or url.userinfo
    ):
        raise DriveError("the Drive address is not Drive's API")
    return url


def _id(found: str) -> str:
    if not FOLDER_ID.fullmatch(found):
        raise DriveError("not a Drive id")
    return found


def _page_token(token: str) -> str:
    if not _PAGE_TOKEN.fullmatch(token):
        raise DriveError("not a page token")
    return token


def _next(page: Mapping[str, Any]) -> str | None:
    token = page.get("nextPageToken")
    if token is None:
        return None
    if not isinstance(token, str):
        raise DriveError("a page token is not text")
    return _page_token(token)


def _reasons(resp: httpx.Response) -> frozenset[str]:
    """The reasons a Drive error answer gives, from either of its documented shapes."""
    try:
        found = resp.json()
    except ValueError:
        return frozenset()
    error = cast("dict[str, Any]", found).get("error") if isinstance(found, dict) else None
    if not isinstance(error, dict):
        return frozenset()
    out: set[str] = set()
    for key in ("errors", "details"):
        items = cast("dict[str, Any]", error).get(key)
        for item in cast("list[Any]", items) if isinstance(items, list) else []:
            reason = cast("dict[str, Any]", item).get("reason") if isinstance(item, dict) else None
            if isinstance(reason, str):
                out.add(reason)
    return frozenset(out)


def children(page: Mapping[str, Any]) -> Children:
    """One page of a folder's listing, checked whole; raises `DriveError` when any of it is
    not as the API documents it, or Drive says the listing is incomplete."""
    if page.get("incompleteSearch") is True:
        raise DriveError("Drive's listing is incomplete")
    rows = page.get("files")
    if not isinstance(rows, list):
        raise DriveError("the page has no list of files")
    folders: list[str] = []
    files: list[DriveFile] = []
    seen: set[str] = set()
    for row in cast("list[Any]", rows):
        if not isinstance(row, dict):
            raise DriveError("a file is not an object")
        found = cast("dict[str, Any]", row)
        file_id, mime = found.get("id"), found.get("mimeType")
        if not isinstance(file_id, str) or not FOLDER_ID.fullmatch(file_id):
            raise DriveError("a file has no id")
        if not isinstance(mime, str):
            raise DriveError("a file has no type")
        if file_id in seen:
            raise DriveError("the page lists a file twice")
        seen.add(file_id)
        if mime == FOLDER:
            folders.append(file_id)
        elif mime in COPIED:
            files.append(_file(found, file_id, mime))
    return Children(tuple(folders), tuple(files), _next(page))


def _file(found: Mapping[str, Any], file_id: str, mime: str) -> DriveFile:
    name, modified, trashed = found.get("name"), found.get("modifiedTime"), found.get("trashed")
    if not isinstance(name, str) or not isinstance(modified, str) or not isinstance(trashed, bool):
        raise DriveError("a file's name, time or trash is not as documented")
    try:
        at = datetime.fromisoformat(modified)
    except ValueError:
        raise DriveError("a file's time is not a time") from None
    if at.tzinfo is None:
        raise DriveError("a file's time has no zone")
    version = _whole(found.get("version"))
    if version is None:
        raise DriveError("a file has no version")
    size = _whole(found.get("size"))
    if found.get("size") is not None and size is None:
        raise DriveError("a file's size is not a number")
    by, by_name = _person(found.get("lastModifyingUser"))
    return DriveFile(
        file_id, name.replace("\x00", ""), mime, at, version, size, trashed, by, by_name
    )


def _whole(value: object) -> int | None:
    """A whole number Drive gives as text (or, leniently, as a number)."""
    if isinstance(value, int) and not isinstance(value, bool) and value >= 0:
        return value
    if isinstance(value, str) and _WHOLE.fullmatch(value):
        return int(value)
    return None


def _person(found: object) -> tuple[str | None, str | None]:
    """Who last changed a file, as a person key and a name; none when Drive gives no
    address."""
    if found is None:
        return None, None
    if not isinstance(found, dict):
        raise DriveError("a file's last changer is not an object")
    user = cast("dict[str, Any]", found)
    email, name = user.get("emailAddress"), user.get("displayName")
    if email is not None and not isinstance(email, str):
        raise DriveError("a person's address is not text")
    if name is not None and not isinstance(name, str):
        raise DriveError("a person's name is not text")
    if email is None or not _EMAIL.fullmatch(email.strip()):
        return None, None
    return f"email::{email.strip().lower()}", name


def _permissions(found: object) -> list[dict[str, Any]]:
    if not isinstance(found, list):
        raise DriveError("the page has no list of sharing")
    out: list[dict[str, Any]] = []
    for row in cast("list[Any]", found):
        if not isinstance(row, dict):
            raise DriveError("a sharing entry is not an object")
        entry = cast("dict[str, Any]", row)
        if not isinstance(entry.get("type"), str):
            raise DriveError("a sharing entry has no type")
        for key in ("emailAddress", "domain", "role", "expirationTime"):
            if entry.get(key) is not None and not isinstance(entry.get(key), str):
                raise DriveError(f"a sharing entry's {key} is not text")
        for key in ("allowFileDiscovery", "deleted"):
            if entry.get(key) is not None and not isinstance(entry.get(key), bool):
                raise DriveError(f"a sharing entry's {key} is not true or false")
        out.append(entry)
    return out


def _text(body: bytes) -> str:
    return body.decode("utf-8", errors="replace").lstrip("﻿").replace("\x00", "")


__all__ = [
    "COPIED",
    "DOWNLOADS",
    "DOWNLOAD_CAP",
    "DRIVE_HOST",
    "DRIVE_URL",
    "EXPORTS",
    "EXPORT_CAP",
    "FOLDER",
    "NAME_ONLY",
    "PAGE_SIZE",
    "Children",
    "DriveApi",
    "DriveError",
    "Expired",
    "Folder",
    "NotFound",
    "RateLimited",
    "Refused",
    "children",
]
