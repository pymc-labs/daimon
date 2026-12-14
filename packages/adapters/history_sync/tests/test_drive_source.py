"""The Drive pass and Drive's client, against the real history store as the worker's own
login, and a fake Drive at the HTTP boundary (`httpx.MockTransport`). The pass is given its
reader; the worker reads it through `history_copy.drive_access` (its answers are tested in
`packages/core/tests/test_google_access.py`). Nothing waits; the clock is injected."""

from __future__ import annotations

# pyright: reportPrivateUsage=false
import ast
import asyncio
import uuid
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import httpx
import pytest
from cryptography.fernet import Fernet
from daimon.adapters.history_sync import drive_api as drive_api_module
from daimon.adapters.history_sync import drive_source as drive_source_module
from daimon.adapters.history_sync import worker as worker_module
from daimon.adapters.history_sync.company_page import RETRY_MOST_S
from daimon.adapters.history_sync.drive_api import FOLDER, DriveApi, DriveError
from daimon.adapters.history_sync.drive_source import (
    RELIST_AFTER,
    WAIT_UNIT,
    Budget,
    Result,
    copy_drive,
)
from daimon.adapters.history_sync.store import DRIVE, Writer, doc_parts
from daimon.core import google_access, spaces
from daimon.core._models import AgentMcpCredential
from daimon.core.access_policy import TenantAccessPolicy
from daimon.core.config import GoogleDelegation
from daimon.core.history_copy import (
    DRIVE_KEY,
    DriveAccess,
    DriveAccessMissing,
    drive_access,
    held_folders,
)
from daimon.core.stores import space_keys
from daimon.core.stores.access_policy import set_access_policy
from sqlalchemy import text, update
from sqlalchemy.ext.asyncio import AsyncSession
from structlog.testing import capture_logs

from . import test_history_sync as chat
from .test_history_sync import DRIVE as MIGRATION
from .test_history_sync import World, _run

world = chat.world  # the worker's store, as the chat copy's tests use it
NOW = datetime(2026, 4, 1, 9, 0, tzinfo=UTC)
ACCESS = DriveAccess("reader-token-0123456789", NOW + timedelta(days=30), "all@example.test", ("example.test",))  # fmt: skip
ROOT, ROOT2, SUB, AWAY = "rootfolder01", "rootfolder02", "subfolder001", "awayfolder01"
DOC, SHEET, NOTE, PDF, DOC2 = "docfile00001", "sheetfile001", "notefile0001", "pdffile00001", "docfile00002"  # fmt: skip
GDOC = "application/vnd.google-apps.document"
ANA = "email::ana@example.test"
READER = "drive-reader@example-project.iam.gserviceaccount.com"


def entry(
    file_id: str,
    name: str,
    mime: str = GDOC,
    *,
    version: int = 1,
    trashed: bool = False,
    size: int | None = None,
    by: str | None = "ana@example.test",
) -> dict[str, Any]:
    """One file as Drive's listing shows it."""
    found: dict[str, Any] = {
        "id": file_id,
        "name": name,
        "mimeType": mime,
        "modifiedTime": "2026-03-30T10:00:00.000Z",
        "version": str(version),
        "trashed": trashed,
    }
    if by is not None:
        found["lastModifyingUser"] = {"displayName": "Ana Diaz", "emailAddress": by}
    if size is not None:
        found["size"] = str(size)
    return found


def folder(folder_id: str) -> dict[str, Any]:
    return entry(folder_id, "a folder", FOLDER)


def _tree() -> dict[str, list[dict[str, Any]]]:
    return {
        ROOT: [
            entry(DOC, "Budget"),
            entry(SHEET, "Numbers", "application/vnd.google-apps.spreadsheet"),
            entry(NOTE, "notes.txt", "text/plain", size=20),
            entry(PDF, "Paper.pdf", "application/pdf", size=900),
            entry("shortcut0001", "A shortcut", "application/vnd.google-apps.shortcut"),
            folder(SUB),
        ],
        SUB: [entry(DOC2, "Long plan")],
    }


def _perms() -> dict[str, list[dict[str, Any]]]:
    return {
        DOC: [
            {"type": "user", "role": "writer", "emailAddress": "Ana@Example.test"},
            {"type": "user", "role": "reader", "emailAddress": "out@elsewhere.test"},
            {
                "type": "domain",
                "role": "reader",
                "domain": "example.test",
                "allowFileDiscovery": False,
            },  # fmt: skip
        ],
        SHEET: [{"type": "group", "role": "reader", "emailAddress": "all@example.test"}],
        NOTE: [{"type": "anyone", "role": "reader", "allowFileDiscovery": False}],
        PDF: [
            {
                "type": "domain",
                "role": "reader",
                "domain": "example.test",
                "allowFileDiscovery": True,
            }
        ],  # fmt: skip
        DOC2: [
            {
                "type": "user",
                "role": "reader",
                "emailAddress": "ben@example.test",
                "expirationTime": "2027-01-01T00:00:00Z",
            },  # fmt: skip
            {
                "type": "user",
                "role": "reader",
                "emailAddress": "cy@example.test",
                "deleted": True,
            },  # fmt: skip
            {"type": "anyone", "role": "reader", "allowFileDiscovery": True},
        ],
    }


@dataclass
class FakeDrive:
    tree: dict[str, list[dict[str, Any]]] = field(default_factory=_tree)
    perms: dict[str, list[dict[str, Any]]] = field(default_factory=_perms)
    texts: dict[str, str] = field(
        default_factory=lambda: {
            DOC: "Budget\nThe offsite budget is approved.",
            SHEET: "a,b\n1,2",
            NOTE: "Notes to self.",
            DOC2: ("A plan line that goes on. " * 4 + "\n") * 25,
        }
    )
    gone: set[str] = field(default_factory=set[str])
    """Files and folders Drive answers 404 for, but still lists."""
    page: int = 1000
    about_ok: bool = True
    failing: list[tuple[str, httpx.Response | Exception]] = field(
        default_factory=list[tuple[str, httpx.Response | Exception]]
    )
    """Answers given once, before any other, to the first call of their kind."""
    calls: list[httpx.Request] = field(default_factory=list[httpx.Request])

    def kinds(self) -> list[str]:
        return [_kind(r) for r in self.calls]

    def handle(self, request: httpx.Request) -> httpx.Response:
        self.calls.append(request)
        kind = _kind(request)
        for n, (failing, answer) in enumerate(self.failing):
            if failing == kind:
                del self.failing[n]
                if isinstance(answer, Exception):
                    raise answer
                return answer
        if kind == "about":
            return httpx.Response(200 if self.about_ok else 500, json={"user": {"kind": "u"}})
        if kind == "list":
            parent = request.url.params["q"].split("'")[1]
            start = int(request.url.params.get("pageToken", "0"))
            rows = self.tree.get(parent, [])
            body: dict[str, Any] = {"files": rows[start : start + self.page]}
            if start + self.page < len(rows):
                body["nextPageToken"] = str(start + self.page)
            return httpx.Response(200, json=body)
        file_id = request.url.path.split("/")[4]
        if file_id in self.gone:
            return httpx.Response(404, json={"error": {"code": 404}})
        if kind == "permissions":
            return httpx.Response(200, json={"permissions": self.perms.get(file_id, [])})
        if kind in ("export", "media"):
            return httpx.Response(200, content=self.texts.get(file_id, "").encode())
        mime = FOLDER if file_id in self.tree else GDOC
        return httpx.Response(200, json={"id": file_id, "mimeType": mime, "trashed": False})


def _kind(request: httpx.Request) -> str:
    parts = request.url.path.removeprefix("/drive/v3/").split("/")
    if parts == ["about"]:
        return "about"
    if parts == ["files"]:
        return "list"
    if len(parts) == 3:
        return parts[2]
    return "media" if request.url.params.get("alt") == "media" else "get"


def _api(fake: FakeDrive, clock: Callable[[], datetime] = lambda: NOW) -> DriveApi:
    return DriveApi(httpx.AsyncClient(transport=httpx.MockTransport(fake.handle)), clock=clock)


async def _pass(
    world: World,
    fake: FakeDrive,
    access: DriveAccess | DriveAccessMissing = ACCESS,
    folders: frozenset[str] = frozenset({ROOT}),
    *,
    pages: int = 20,
    reads: int = 50,
    at: datetime = NOW,
    stop: asyncio.Event | None = None,
    clock: Callable[[], datetime] | None = None,
) -> Result:
    """One pass at `at`, or by `clock` for the pass and Drive's client both."""
    clock = clock or (lambda: at)
    async with Writer.hold(world.writer, world.tenant_id, DRIVE, schema=world.schema) as writer:
        assert writer is not None
        return await copy_drive(
            writer,
            _api(fake, clock),
            access,
            folders,
            budget=Budget(pages, reads),
            stop=stop or asyncio.Event(),
            clock=clock,
        )


async def _files(world: World) -> dict[str, tuple[str, str]]:
    """Each stored file's name and state."""
    rows = await world.rows("SELECT ext_id, title, state FROM {s}.items WHERE origin = 'drive'")
    return {i: (t, s) for i, t, s in rows}


async def _texts(world: World) -> dict[str, list[str]]:
    """Each stored file's shown parts, in order."""
    rows = await world.rows(
        "SELECT i.ext_id, p.text FROM {s}.items i JOIN {s}.parts p ON p.item_id = i.id"
        " WHERE i.origin = 'drive' AND NOT p.hidden ORDER BY i.ext_id, p.ord"
    )
    out: dict[str, list[str]] = {}
    for file_id, body in rows:
        out.setdefault(file_id, []).append(body)
    return out


async def _grants(world: World) -> dict[str, list[str]]:
    rows = await world.rows(
        "SELECT read_key, kind || ':' || who FROM {s}.grants ORDER BY read_key, 2"
    )
    out: dict[str, list[str]] = {}
    for key, grant in rows:
        out.setdefault(key.removeprefix("gfile:"), []).append(grant)
    return out


async def _roots(world: World) -> set[tuple[str, str]]:
    return {(f, r) for f, r in await world.rows("SELECT ext_id, root FROM {s}.drive_roots")}


async def _copied(world: World, fake: FakeDrive | None = None) -> FakeDrive:
    fake = fake or FakeDrive()
    result = await _pass(world, fake)
    assert result.complete == 1 and result.failed is None and result.read == 5
    return fake


async def test_a_listing_copies_the_folder_tree_its_text_and_who_it_is_open_to(
    world: World,
) -> None:
    """Every kept file under the folder, at any depth, lands once with its name, its text in
    parts, and its sharing: everyone for the all-members group, a discoverable own-domain
    share or a discoverable anyone share; each own-domain person by address; nothing for an
    outsider, a link-only share, an expiring or deleted entry. A PDF keeps its name only; a
    shortcut is passed over. Every call goes to Drive's API with the reader's token."""
    fake = await _copied(world)
    assert await _files(world) == {
        DOC: ("Budget", "shown"),
        SHEET: ("Numbers", "shown"),
        NOTE: ("notes.txt", "shown"),
        PDF: ("Paper.pdf", "shown"),
        DOC2: ("Long plan", "shown"),
    }
    texts = await _texts(world)
    assert texts[DOC] == ["Budget\nThe offsite budget is approved."]
    assert texts[SHEET] == ["a,b\n1,2"] and texts[NOTE] == ["Notes to self."]
    assert texts[PDF] == [""] and len(texts[DOC2]) == 3
    assert all(len(p) <= 1000 for p in texts[DOC2])
    assert await _grants(world) == {
        DOC: [f"identity:{ANA}"],
        SHEET: ["everyone:"],
        PDF: ["everyone:"],
        DOC2: ["everyone:"],
    }
    rows = await world.rows(
        f"SELECT ext_id, unit, read_key, live, named FROM {{s}}.items WHERE ext_id = '{DOC}'"
    )
    assert rows == [(DOC, f"gfile:{DOC}", f"gfile:{DOC}", True, [ANA])]
    assert await _roots(world) == {(f, ROOT) for f in (DOC, SHEET, NOTE, PDF, DOC2)}
    passes = await world.rows(
        "SELECT unit, complete_at IS NOT NULL, note FROM {s}.passes WHERE origin = 'drive'"
    )
    assert passes == [(f"drive:{ROOT}", True, None)]
    assert all(str(c.url).startswith("https://www.googleapis.com/drive/v3/") for c in fake.calls)
    assert {c.headers["authorization"] for c in fake.calls} == {f"Bearer {ACCESS.token}"}
    (first, *_) = (c for c in fake.calls if _kind(c) == "list")
    assert first.url.params["q"] == f"'{ROOT}' in parents"
    assert (first.url.params["supportsAllDrives"], first.url.params["corpora"]) == ("true", "allDrives")  # fmt: skip
    exports = {c.url.path.split("/")[4]: c.url.params["mimeType"] for c in fake.calls if _kind(c) == "export"}  # fmt: skip
    assert exports == {DOC: "text/plain", SHEET: "text/csv", DOC2: "text/plain"}
    assert [c.url.path.split("/")[4] for c in fake.calls if _kind(c) == "media"] == [NOTE]


async def test_a_new_name_and_the_trash_apply_at_once_and_a_whole_listing_removes(
    world: World,
) -> None:
    """The listing gives a stored file its new name, and hides a file in the trash, before
    any read, even when the reads then fail. A changed file's text is read again. A file the
    whole listing no longer shows (deleted, or moved out of every named folder) is removed
    with its grants; one taken out of the trash shows again."""
    fake = await _copied(world)
    fake.tree[ROOT][0] = entry(DOC, "Budget 2027", version=2)
    fake.tree[ROOT][1] = entry(SHEET, "Numbers", "application/vnd.google-apps.spreadsheet", version=2, trashed=True)  # fmt: skip
    del fake.tree[ROOT][2]  # the note is deleted
    fake.tree[SUB] = []
    fake.tree[AWAY] = [entry(DOC2, "Long plan")]  # moved out of every named folder
    fake.texts[DOC] = "The budget moved to spring."
    fake.failing.append(("permissions", httpx.Response(500)))
    later = NOW + RELIST_AFTER
    result = await _pass(world, fake, at=later)
    assert result.failed == "drive_failed" and result.changed == 2 and result.swept == 2
    files = await _files(world)
    assert files == {DOC: ("Budget 2027", "shown"), SHEET: ("Numbers", "held"), PDF: ("Paper.pdf", "shown")}  # fmt: skip
    assert SHEET not in await _texts(world)
    assert set(await _grants(world)) == {DOC, SHEET, PDF}, "the removed files' grants went"
    assert await world.rows("SELECT count(*) FROM {s}.keys WHERE read_key LIKE 'gfile:%'") == [(3,)]  # fmt: skip

    fake.tree[ROOT][1] = entry(SHEET, "Numbers", "application/vnd.google-apps.spreadsheet", version=3)  # fmt: skip
    async with world.sessions.begin() as s:  # the failed read waits an hour; not this test's
        await s.execute(text(f"UPDATE {world.schema}.drive_files SET tried_at = NULL"))
    result = await _pass(world, fake, at=later + RELIST_AFTER)
    assert result.failed is None and (await _files(world))[SHEET] == ("Numbers", "shown")
    assert (await _texts(world))[DOC] == ["The budget moved to spring."]


async def test_a_file_in_two_named_folders_is_stored_once_and_leaves_with_the_last(
    world: World,
) -> None:
    """One copy whatever folders reach it. A folder no Space holds leaves first, before any
    call, taking only the files no other named folder reaches."""
    fake = FakeDrive()
    fake.tree[ROOT2] = [entry(DOC, "Budget")]
    await _pass(world, fake, folders=frozenset({ROOT, ROOT2}))
    assert await world.rows(f"SELECT count(*) FROM {{s}}.items WHERE ext_id = '{DOC}'") == [(1,)]
    assert (DOC, ROOT2) in await _roots(world)

    calls = len(fake.calls)
    result = await _pass(world, fake, folders=frozenset({ROOT2}), at=NOW + timedelta(minutes=1))
    assert result.removed == 4 and len(fake.calls) == calls
    assert set(await _files(world)) == {DOC} and await _roots(world) == {(DOC, ROOT2)}
    units = await world.rows("SELECT unit FROM {s}.passes WHERE origin = 'drive'")
    assert units == [(f"drive:{ROOT2}",)]


@pytest.mark.parametrize(
    ("answer", "failed"),
    [
        (httpx.Response(200, json={"files": [], "incompleteSearch": True}), "drive_failed"),
        (httpx.Response(500), "drive_failed"),
        (httpx.Response(200, json={"files": "none"}), "drive_failed"),
        (httpx.Response(200, json={"files": [entry(DOC, "a"), entry(DOC, "b")]}), "drive_failed"),
        (httpx.Response(200, json={"files": []}), "empty"),
        (httpx.ReadTimeout("slow"), "drive_failed"),
        (httpx.Response(401), "refused"),
        (httpx.Response(200, json={"files": [entry("x' or '1", "a")]}), "drive_failed"),
    ],
    ids=["incomplete", "500", "wrong-body", "twice", "empty", "timeout", "401", "bad-id"],
)
async def test_a_partial_or_contradictory_listing_removes_nothing(
    world: World, answer: httpx.Response | Exception, failed: str
) -> None:
    fake = await _copied(world)
    before = (await _files(world), await _texts(world), await _grants(world), await _roots(world))
    fake.failing.append(("list", answer))
    if failed == "empty":
        fake.tree = {ROOT: []}
    result = await _pass(world, fake, at=NOW + RELIST_AFTER)
    assert result.failed == failed and result.complete == 0
    after = (await _files(world), await _texts(world), await _grants(world), await _roots(world))
    assert after == before


async def test_a_long_listing_goes_on_over_passes_and_removes_only_at_its_end(
    world: World,
) -> None:
    """One page a pass, the listing goes on where it stopped, through the folders below;
    a file it no longer shows stays until the listing's last page."""
    fake = await _copied(world)
    fake.page = 2
    del fake.tree[ROOT][2]  # the note goes
    later = NOW + RELIST_AFTER
    for n in range(4):
        result = await _pass(world, fake, pages=1, reads=0, at=later + timedelta(minutes=n))
        assert result.pages == 1 and result.complete == 0
        assert NOTE in await _files(world)
    pages = [c.url.params.get("pageToken") for c in fake.calls[-4:]]
    assert pages == [None, None, "2", "4"], "the folder's check, then its pages"
    result = await _pass(world, fake, pages=1, reads=0, at=later + timedelta(minutes=5))
    assert result.complete == 1 and result.swept == 1 and NOTE not in await _files(world)
    assert fake.calls[-1].url.params["q"] == f"'{SUB}' in parents"


async def test_a_file_drive_no_longer_shows_is_held_only_once_drive_answers_the_reader(
    world: World,
) -> None:
    """A 404 holds the file (hidden, kept) only when Drive answers the reader right after;
    otherwise nothing changes. A listing that shows it again shows it again."""
    fake = await _copied(world)
    fake.tree[ROOT][0] = entry(DOC, "Budget", version=2)
    fake.gone = {DOC}
    fake.about_ok = False
    later = NOW + RELIST_AFTER
    result = await _pass(world, fake, at=later)
    assert result.failed == "drive_failed" and (await _files(world))[DOC] == ("Budget", "shown")

    fake.about_ok = True
    result = await _pass(world, fake, at=later + timedelta(minutes=1))
    assert result.held == 1 and (await _files(world))[DOC] == ("Budget", "held")
    assert DOC not in await _texts(world)

    fake.gone = set()
    fake.tree[ROOT][0] = entry(DOC, "Budget", version=3)
    await _pass(world, fake, at=later + 2 * RELIST_AFTER)
    assert (await _files(world))[DOC] == ("Budget", "shown") and DOC in await _texts(world)


@pytest.mark.parametrize("lost", ["gone", "not a folder"])
async def test_a_named_folder_drive_no_longer_shows_is_marked_and_kept(
    world: World, lost: str
) -> None:
    """Marked `no_access` and kept, asked again an hour later, and cleared by a whole
    listing."""
    fake = await _copied(world)
    if lost == "gone":
        fake.gone = {ROOT}
    else:
        fake.tree = {ROOT2: fake.tree[ROOT], SUB: fake.tree[SUB]}  # ROOT is now a file
    later = NOW + RELIST_AFTER
    result = await _pass(world, fake, at=later)
    assert result.failed is None and len(await _files(world)) == 5
    marked = "SELECT no_access_since IS NOT NULL FROM {s}.passes WHERE origin = 'drive'"
    assert await world.rows(marked) == [(True,)]
    calls = len(fake.calls)
    await _pass(world, fake, at=later + timedelta(minutes=59))
    assert len(fake.calls) == calls, "asked again an hour later"

    fake.gone, fake.tree = set(), _tree()
    result = await _pass(world, fake, at=later + RELIST_AFTER)
    assert result.complete == 1 and await world.rows(marked) == [(False,)]


async def test_sharing_is_read_again_by_age_and_text_only_when_it_changed(world: World) -> None:
    """A file changed this week is read again after an hour, one changed up to 90 days ago
    after a day, an older one after a week; their text is not read again."""
    fake = await _copied(world)
    async with world.sessions.begin() as s:
        for file_id, modified, read in (
            (DOC, "1 day", "2 hours"),
            (SHEET, "30 days", "25 hours"),
            (PDF, "200 days", "8 days"),
            (NOTE, "1 day", "30 minutes"),
            (DOC2, "200 days", "6 days"),
        ):
            await s.execute(
                text(
                    f"UPDATE {world.schema}.drive_files SET modified_at = now() - interval"
                    f" '{modified}', read_at = now() - interval '{read}' WHERE ext_id = :f"
                ),
                {"f": file_id},
            )
    for file_id in (DOC, SHEET, PDF, NOTE, DOC2):
        fake.perms[file_id] = []
    calls = len(fake.calls)
    result = await _pass(world, fake, at=NOW + timedelta(minutes=1))
    assert result.read == 3
    assert set(await _grants(world)) == {DOC2}, "the files read again lost their sharing"
    asked = [c.url.path.split("/")[4] for c in fake.calls[calls:]]
    assert sorted(asked) == sorted([DOC, SHEET, PDF]) and set(fake.kinds()[calls:]) == {"permissions"}  # fmt: skip


@pytest.mark.parametrize(
    ("kind", "answer", "wait"),
    [
        ("get", httpx.Response(429, headers={"retry-after": str(10**9)}), RETRY_MOST_S),
        (
            "get",
            httpx.Response(403, json={"error": {"errors": [{"reason": "userRateLimitExceeded"}]}}),
            60.0,
        ),
        ("about", httpx.Response(429, headers={"retry-after": "120"}), 120.0),
    ],
    ids=["429-past-a-year", "403-rate", "429-on-the-check-after-a-404"],
)
async def test_drive_s_wait_is_kept_whole_apart_from_the_copy_and_checked_first(
    world: World, kind: str, answer: httpx.Response, wait: float
) -> None:
    """Whichever call meets it, the check after a 404 included."""
    fake = await _copied(world)
    if kind == "about":
        fake.gone = {ROOT}
    fake.failing.append((kind, answer))
    later = NOW + RELIST_AFTER
    result = await _pass(world, fake, at=later)
    assert (result.failed, result.retry_after) == ("rate_limited", wait)
    until = later + timedelta(seconds=wait)
    calls = len(fake.calls)
    result = await _pass(world, fake, at=until - timedelta(seconds=1))
    assert result.waiting_until == until and len(fake.calls) == calls

    result = await _pass(world, fake, "no_access", at=later)
    assert result.removed == 5
    rows = await world.rows("SELECT unit FROM {s}.passes WHERE origin = 'drive'")
    assert rows == [(WAIT_UNIT,)], "removing the copy keeps the wait"
    result = await _pass(world, fake, at=until - timedelta(seconds=1))
    assert result.waiting_until == until and len(fake.calls) == calls


async def test_no_reader_removes_the_copy_and_sign_in_keeps_it_without_a_call(
    world: World,
) -> None:
    fake = await _copied(world)
    calls = len(fake.calls)
    later = NOW + RELIST_AFTER
    result = await _pass(world, fake, "sign_in", frozenset({ROOT, ROOT2}), at=later)
    assert (result.failed, result.idle) == ("sign_in", False) and len(fake.calls) == calls
    assert len(await _files(world)) == 5
    notes = await world.rows("SELECT unit, note FROM {s}.passes WHERE origin = 'drive' ORDER BY unit")  # fmt: skip
    assert notes == [(f"drive:{ROOT}", "sign_in"), (f"drive:{ROOT2}", "sign_in")]
    result = await _pass(world, fake, "sign_in", frozenset({ROOT, ROOT2}), at=later)
    assert result.idle

    result = await _pass(world, fake, at=later)
    notes = await world.rows("SELECT note FROM {s}.passes WHERE origin = 'drive'")
    assert result.failed is None and set(notes) == {(None,)}, "a reader clears the note"

    result = await _pass(world, fake, "no_access", at=later)
    assert result.removed == 5 and not result.idle
    assert await _files(world) == {} and await _grants(world) == {} and await _roots(world) == set()  # fmt: skip
    calls = len(fake.calls)
    result = await _pass(world, fake, "no_access", at=later)
    assert result.idle and len(fake.calls) == calls


@pytest.mark.parametrize(
    ("answer", "failed", "tried"),
    [
        (httpx.Response(401), "refused", False),
        (httpx.Response(500), "drive_failed", True),
        (httpx.ReadTimeout("slow"), "drive_failed", True),
        (httpx.Response(200, json={"permissions": "none"}), "drive_failed", True),
    ],
    ids=["401", "500", "timeout", "wrong-body"],
)
async def test_a_failed_read_changes_nothing(
    world: World, answer: httpx.Response | Exception, failed: str, tried: bool
) -> None:
    """The file keeps its text and grants; a failure of the file's own read lets the other
    files go first for an hour, a refused token does not."""
    fake = await _copied(world)
    fake.tree[ROOT][0] = entry(DOC, "Budget", version=2)
    fake.texts[DOC] = "New words."
    fake.perms[DOC] = []
    fake.failing.append(("permissions", answer))
    result = await _pass(world, fake, at=NOW + RELIST_AFTER)
    assert result.failed == failed and result.read == 0
    assert (await _texts(world))[DOC] == ["Budget\nThe offsite budget is approved."]
    assert (await _grants(world))[DOC] == [f"identity:{ANA}"]
    marked = await world.rows("SELECT ext_id FROM {s}.drive_files WHERE tried_at IS NOT NULL")
    assert marked == ([(DOC,)] if tried else [])


async def test_text_past_its_caps_or_withheld_keeps_the_name_only(
    world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(drive_api_module, "EXPORT_CAP", 10)
    monkeypatch.setattr(drive_source_module, "DOWNLOAD_CAP", 10)
    monkeypatch.setattr(drive_source_module, "TEXT_CHARS", 3)
    fake = FakeDrive()
    fake.texts[SHEET] = "a,b"
    fake.failing.append(
        (
            "export",
            httpx.Response(403, json={"error": {"errors": [{"reason": "cannotExportFile"}]}}),
        )  # fmt: skip
    )
    await _pass(world, fake)
    texts = await _texts(world)
    assert {f: texts[f] for f in (DOC, NOTE, DOC2)} == {DOC: [""], NOTE: [""], DOC2: [""]}
    assert texts[SHEET] == ["a,b"]
    assert "media" not in fake.kinds(), "a file over the download cap is not downloaded"


async def test_erasure_reaches_the_grants_and_last_changed_by_for_good(world: World) -> None:
    fake = await _copied(world)
    assert await _preview(world, ANA) == 5
    await _erase(world, ANA)
    assert ANA not in str(await _grants(world))
    people = await world.rows(
        "SELECT count(*) FROM {s}.drive_files WHERE modified_by IS NOT NULL OR modified_by_name IS NOT NULL"  # fmt: skip
    )
    assert people == [(0,)]
    assert await world.rows("SELECT DISTINCT named FROM {s}.items") == [([],)]
    assert await _preview(world, ANA) == 0

    fake.tree[ROOT][0] = entry(DOC, "Budget", version=2)
    await _pass(world, fake, at=NOW + RELIST_AFTER)
    assert ANA not in str(await _grants(world))
    assert await world.rows("SELECT count(*) FROM {s}.drive_files WHERE modified_by IS NOT NULL") == [(0,)]  # fmt: skip
    assert await world.rows("SELECT DISTINCT named FROM {s}.items") == [([],)]


async def _erase(world: World, *keys: str) -> int:
    async with world.sessions.begin() as s:
        found = await s.execute(
            text(f"SELECT {world.schema}.erase_person(CAST(:t AS uuid), CAST(:k AS text[]), NULL)"),
            {"t": world.tenant_id, "k": list(keys)},
        )
        return found.scalar_one()


async def _preview(world: World, *keys: str) -> int:
    async with world.sessions.begin() as s:
        found = await s.execute(
            text(f"SELECT {world.schema}.erase_preview(CAST(:t AS uuid), CAST(:k AS text[]))"),
            {"t": world.tenant_id, "k": list(keys)},
        )
        return found.scalar_one()


async def test_a_stop_or_an_expired_token_ends_the_pass_before_a_call(world: World) -> None:
    fake = FakeDrive()
    stop = asyncio.Event()
    stop.set()
    assert (await _pass(world, fake, stop=stop)).stopped
    result = await _pass(world, fake, at=ACCESS.expires_at)
    assert result.failed == "expired" and fake.calls == []


@pytest.mark.parametrize(
    ("expires_after", "next_kind"),
    [("permissions", "permissions"), ("permissions", "export"), ("get", "about")],
    ids=["between-sharing-pages", "before-the-export", "before-the-check-after-a-404"],
)
async def test_a_token_that_expires_mid_pass_sends_no_further_request(
    world: World, expires_after: str, next_kind: str
) -> None:
    """Expiry is checked before each request, not each file: the token expires once Drive
    has answered the first `expires_after` call, and the `next_kind` request it would send
    next is never sent. Nothing is marked: not the file, not the folder."""
    fake = FakeDrive(tree={ROOT: [entry(DOC, "Budget")]})
    if next_kind == "permissions":
        page: dict[str, Any] = {"permissions": [], "nextPageToken": "page2"}
        fake.failing.append(("permissions", httpx.Response(200, json=page)))
    if next_kind == "about":
        fake.gone = {ROOT}
    now = NOW
    handle = fake.handle

    def expiring(request: httpx.Request) -> httpx.Response:
        nonlocal now
        answer = handle(request)
        if _kind(request) == expires_after:
            now = ACCESS.expires_at
        return answer

    fake.handle = expiring  # type: ignore[method-assign]
    result = await _pass(world, fake, clock=lambda: now)
    assert result.failed == "expired" and result.read == 0
    assert fake.kinds()[-1] == expires_after and fake.kinds().count(next_kind) == (next_kind == "permissions")  # fmt: skip
    marks = "SELECT count(*) FROM {s}.drive_files WHERE tried_at IS NOT NULL OR held_at IS NOT NULL"  # fmt: skip
    assert await world.rows(marks) == [(0,)]
    no_access = "SELECT count(*) FROM {s}.passes WHERE origin = 'drive' AND no_access_since IS NOT NULL"  # fmt: skip
    assert await world.rows(no_access) == [(0,)]


# --- the client -----------------------------------------------------------------------


@pytest.mark.parametrize(
    "address",
    [
        "http://www.googleapis.com/drive/v3",
        "https://drive.example.test/drive/v3",
        "https://www.googleapis.com.example.test/drive/v3",
        "https://www.googleapis.com:8443/drive/v3",
        "https://user@www.googleapis.com/drive/v3",
    ],
    ids=["plain-http", "another-host", "suffixed-host", "another-port", "userinfo"],
)
async def test_the_token_goes_to_drive_s_https_api_alone(
    monkeypatch: pytest.MonkeyPatch, address: str
) -> None:
    """A request anywhere but HTTPS to Drive's API host, on its default port and with no
    user name, is refused before the token is put on it, and nothing is sent. A client that
    follows redirects is refused outright, and a redirect is never followed."""
    fake = FakeDrive()
    monkeypatch.setattr(drive_api_module, "DRIVE_URL", address)
    with pytest.raises(DriveError):
        await _api(fake).folder(ACCESS, ROOT)
    assert fake.calls == []
    with pytest.raises(ValueError):
        DriveApi(httpx.AsyncClient(follow_redirects=True))


async def test_a_redirect_is_not_followed() -> None:
    fake = FakeDrive()
    fake.failing.append(("get", httpx.Response(302, headers={"location": "https://drive.example.test/x"})))  # fmt: skip
    with pytest.raises(DriveError):
        await _api(fake).folder(ACCESS, ROOT)
    assert len(fake.calls) == 1


def test_a_document_is_cut_into_parts_of_whole_lines() -> None:
    assert doc_parts("") == [""] and doc_parts("\n\n") == [""]
    parts = doc_parts("\n".join(f"Line {n} " + "word " * 30 for n in range(20)))
    assert len(parts) == 4 and all(len(p) <= 1000 for p in parts)
    assert parts[1].startswith("Line 6 ")


# --- the worker -----------------------------------------------------------------------


@dataclass
class _Reader:
    answer: DriveAccess | DriveAccessMissing | Exception = ACCESS
    asked: int = 0

    async def __call__(self, session: AsyncSession, tenant_id: Any) -> DriveAccess | DriveAccessMissing:  # fmt: skip
        del session, tenant_id
        self.asked += 1
        if isinstance(self.answer, Exception):
            raise self.answer
        return self.answer


async def test_drive_is_read_only_while_history_search_is_report_only_or_on(
    world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    """With folders held and a reader, the folders are copied. A reader that cannot be read
    removes only the folders no Space holds now, which leave before it is asked. Off: the
    reader is not asked, Drive is not called, and the copy goes; later passes find nothing
    to do. Today's reader answers no access for every workspace, so nothing of Drive is
    called at all."""
    holding = {ROOT, ROOT2}

    async def held(*_args: Any) -> frozenset[str]:
        return frozenset(holding)

    monkeypatch.setattr(worker_module, "held_folders", held)
    fake = FakeDrive()
    fake.tree[ROOT2] = [entry("docfile00003", "Minutes")]
    reader = _Reader()
    await world.switch("spaces", "on")
    await world.switch("history_search", "shadow")
    await world.worker(at=NOW, drive=_api(fake), reader=reader).pass_once()
    assert len(await _files(world)) == 6 and reader.asked == 1

    holding.discard(ROOT2)
    reader.answer = RuntimeError("the token service is down")
    await world.worker(at=NOW + RELIST_AFTER, drive=_api(fake), reader=reader).pass_once()
    assert reader.asked == 2 and "docfile00003" not in await _files(world)
    assert len(await _files(world)) == 5 and {r for _, r in await _roots(world)} == {ROOT}

    await world.switch("history_search", "off")
    reader.answer = ACCESS
    calls, asked = len(fake.calls), reader.asked
    worker = world.worker(at=NOW + RELIST_AFTER, drive=_api(fake), reader=reader)
    await worker.pass_once()
    assert (len(fake.calls), reader.asked) == (calls, asked)
    assert await _files(world) == {} and await _roots(world) == set()

    await world.switch("history_search", "on")
    await world.worker(at=NOW + 2 * RELIST_AFTER, drive=_api(fake)).pass_once()
    assert len(fake.calls) == calls and await _files(world) == {}


@pytest.mark.parametrize("stored", ["another-encryption-key", "not-one-object", "none"])
async def test_a_saved_connection_that_cannot_be_opened_keeps_the_copy(
    world: World, monkeypatch: pytest.MonkeyPatch, stored: str
) -> None:
    """The worker's own reader (`history_copy.drive_access`), with the workspace bound: a
    Drive connection saved that can't be opened, by another encryption key or as something
    other than one JSON object, raises, so the pass keeps every file and the folders' sync
    state as they were. With none saved, the copy is removed, as for no access."""
    monkeypatch.setattr(worker_module, "held_folders", _held(ROOT))
    await world.switch("spaces", "on")
    await world.switch("history_search", "on")
    fake = FakeDrive()
    await world.worker(at=NOW, drive=_api(fake), reader=_Reader()).pass_once()
    assert len(await _files(world)) == 5
    synced = "SELECT unit, complete_at, note FROM {s}.passes WHERE origin = 'drive' ORDER BY unit"
    before = await world.rows(synced)

    key = Fernet.generate_key().decode()
    if stored != "none":
        async with world.sessions.begin() as s:
            s.info["crypto_keys"] = (key,)
            await space_keys.save_copy_key(
                s, tenant_id=world.tenant_id, name=DRIVE_KEY, values={"account": str(uuid.uuid4())}
            )
            if stored == "not-one-object":
                await s.execute(
                    update(AgentMcpCredential)
                    .where(AgentMcpCredential.tenant_id == world.tenant_id)
                    .values(encrypted_token=Fernet(key).encrypt(b'["a list"]'))
                )
    opens_with = Fernet.generate_key().decode() if stored == "another-encryption-key" else key
    bound = {world.tenant_id: GoogleDelegation(reader=READER, domains=("example.test",))}
    monkeypatch.setattr(google_access, "_operator", [lambda: bound])

    async def reader(session: AsyncSession, tenant_id: uuid.UUID) -> object:
        session.info["crypto_keys"] = (opens_with,)
        return await drive_access(session, tenant_id)

    with capture_logs() as logs:
        await world.worker(at=NOW + RELIST_AFTER, drive=_api(fake), reader=reader).pass_once()  # type: ignore[arg-type]
    if stored == "none":
        assert await _files(world) == {} and await world.rows(synced) == []
        return
    assert len(await _files(world)) == 5 and await world.rows(synced) == before
    failed = [e for e in logs if e["event"] == "history_sync.pass_failed"]
    assert [e["err_type"] for e in failed] == ["CopyKeyUnreadable"]


def _held(*folders: str) -> Callable[..., Any]:
    async def held(*_args: Any) -> frozenset[str]:
        return frozenset(folders)

    return held


async def test_the_folders_are_those_the_spaces_hold_with_well_formed_ids(world: World) -> None:
    """Read from the Spaces' policy: each Space's `drive.folders`, once; an id that is not
    a Drive id is left out and never sent."""
    compiled = spaces.from_yaml_spaces(
        {
            "team": {"member_roles": ["740000000000000100"], "drive": {"folders": [ROOT, "short"]}},
            "lab": {"member_roles": ["740000000000000101"], "drive": {"folders": [ROOT, ROOT2]}},
        }
    )
    async with world.sessions.begin() as s:
        await set_access_policy(
            s, tenant_id=world.tenant_id, policy=TenantAccessPolicy.model_validate(compiled)
        )
    async with world.sessions() as s:
        assert await held_folders(s, world.tenant_id) == {ROOT, ROOT2}


async def test_the_migration_undoes_and_redoes_cleanly(world: World) -> None:
    await _copied(world)
    schema = world.schema
    erases = f"SELECT prosrc LIKE '%drive_files%' FROM pg_proc WHERE oid = CAST('{schema}._erase_person(uuid,text[],uuid)' AS regprocedure)"  # fmt: skip
    assert await world.rows(erases) == [(True,)]
    callers = await world.rows("SELECT count(*) FROM {s}.callers")
    async with world.sessions.begin() as s:
        conn = await s.connection()
        await conn.run_sync(_run(lambda: MIGRATION.uninstall(schema, world.roles)))
    assert await world.rows(erases) == [(False,)]
    assert await world.rows("SELECT to_regclass('{s}.drive_files') IS NULL") == [(True,)]
    assert await world.rows("SELECT count(*) FROM {s}.items WHERE origin = 'drive'") == [(0,)]
    async with world.sessions.begin() as s:
        conn = await s.connection()
        await conn.run_sync(_run(lambda: MIGRATION.install(schema, world.roles)))
    assert await world.rows(erases) == [(True,)]
    assert await world.rows("SELECT count(*) FROM {s}.callers") == callers


#: Who names the Drive reader and the held folders, other than where they are defined.
DRIVE_READ_CALLERS: dict[str, set[str]] = {
    "drive_access": {"daimon.adapters.history_sync.worker"},
    "held_folders": {"daimon.adapters.history_sync.worker"},
    "drive_person": {"daimon.core.history_search"},
}


def test_only_the_drive_worker_reads_the_drive_reader() -> None:
    """Found from the code: the Drive reader and the held folders are read by the worker
    alone, and a person's way into Drive by the history search alone."""
    root = Path(__file__).parents[3]
    found: dict[str, set[str]] = {name: set() for name in DRIVE_READ_CALLERS}
    for path in sorted(root.rglob("daimon/**/*.py")):
        parts = path.relative_to(root).with_suffix("").parts
        source = path.read_text()
        if "tests" in parts or not any(name in source for name in found):
            continue
        module = ".".join(parts[parts.index("daimon") :])
        for node in ast.walk(ast.parse(source)):
            names = (
                [node.attr] if isinstance(node, ast.Attribute)
                else [node.id] if isinstance(node, ast.Name)
                else [a.name for a in node.names] if isinstance(node, ast.ImportFrom)
                else []
            )  # fmt: skip
            for name in names:
                if name in found and module != "daimon.core.history_copy":
                    found[name].add(module)
    assert found == DRIVE_READ_CALLERS
