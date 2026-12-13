"""Copying the Drive folders a workspace's Spaces hold into the history store.

Each folder a Space holds is a unit (`drive:<folder>`) that keeps its listing's state:
which of its folders are still to be listed, where in one of them the listing is, when it
started, and when its last whole listing ended. A file is stored once, whatever folders
reach it; the store keeps which do. Drive's rate limit is the reader's, not a folder's: its
deadline is kept apart, in the unit `WAIT_UNIT`, which removing a folder never touches.

Each pass, first and whatever else happens, removes each folder no Space holds now (with
each file no other folder reaches). Then, by what the reader read (`drive_access`) answered:

- No reader: every folder is removed; nothing is read.
- Sign in: the copy is kept and each folder notes `sign_in`, until a pass has a reader
  again; nothing is read.
- A reader: no call is made before Drive's wait, nor once the reader's token has expired.
  Each folder due a listing (none ended, or the last ended `RELIST_AFTER` ago) is listed
  whole, folder by folder below it, at most `Budget.pages` pages a pass; the next pass goes
  on where this one stopped. Each page's files are recorded at once: a new name, and the
  trash (hidden, kept) or its end, apply to a stored file at once. When the folder's whole
  listing ends, the files it did not show leave it, and a file no folder reaches is
  removed. Then at most `Budget.reads` files due a read (`drive_due`) are read: their
  sharing, and their text when they changed (`drive_api`). Sharing is read again by age:
  every hour for a file changed this week, every day up to 90 days, else every week. A
  file is shown to nobody until its sharing is read.

What changes nothing: a page that does not check out, a listing Drive says is incomplete,
a refused token, a timeout and any other failure. A listing that shows no file while files
are stored, one that runs past `MOST_FOLDERS` folders, and one in which a folder it showed
has gone (partial) remove nothing too, and the next listing of that folder starts an hour
later. A named folder Drive no longer shows the reader (a 404, and Drive answering the
reader right after), or a named id that is not a folder, marks that folder's copy
`no_access` and keeps it, until a whole listing of it ends. A file Drive no longer shows is
held (hidden and kept) on the same proof, until a listing shows it again or no folder
reaches it; a file whose own read fails lets the others go first for an hour. Drive's rate
limit ends the pass at once; the time to wait is kept in the store, whole up to a year, and
no call is made for the workspace before then, by this worker or another.
"""

from __future__ import annotations

import asyncio
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Any, Protocol, cast

from daimon.adapters.history_sync.drive_api import (
    DOWNLOAD_CAP,
    DOWNLOADS,
    EXPORTS,
    Children,
    DriveError,
    Expired,
    Folder,
    NotFound,
    RateLimited,
    Refused,
)
from daimon.adapters.history_sync.store import DRIVE, DriveDue, DriveFile, doc_parts, drive_unit
from daimon.core.history_copy import FOLDER_ID, DriveAccess, DriveAccessMissing
from daimon.core.spaces import EVERYONE, drive_share

WAIT_UNIT = f"{DRIVE}:"
"""The unit that keeps only the reader's Drive deadline (`until`): no file is stored under
it, no read names it, and removing a folder leaves it."""
RELIST_AFTER = timedelta(hours=1)
"""How long after a folder's whole listing ends the next one starts."""
MOST_FOLDERS = 5000
"""The most folders one whole listing of a named folder lists; past them it removes nothing
and starts again."""
TEXT_CHARS = 200_000
"""The most characters of a file's text kept."""


class Api(Protocol):
    """What the pass asks Drive (`drive_api.DriveApi`)."""

    async def folder(self, access: DriveAccess, folder_id: str) -> Folder: ...

    async def children(
        self, access: DriveAccess, folder_id: str, token: str | None
    ) -> Children: ...

    async def permissions(self, access: DriveAccess, file_id: str) -> list[dict[str, Any]]: ...

    async def export(self, access: DriveAccess, file_id: str, mime: str) -> str | None: ...

    async def download(self, access: DriveAccess, file_id: str) -> str | None: ...

    async def about(self, access: DriveAccess) -> bool: ...


class Store(Protocol):
    """What the pass asks the store (`store.Writer`, holding the Drive lock)."""

    async def stamp(self) -> int: ...

    async def cursors(self) -> dict[str, dict[str, Any]]: ...

    async def save_state(self, unit: str, state: Mapping[str, Any]) -> None: ...

    async def end_pass(
        self, unit: str, *, pass_stamp: int, complete: bool, started: datetime, note: str | None
    ) -> None: ...

    async def mark_unit(self, unit: str, *, why: Any) -> bool: ...  # noqa: ANN401

    async def clear_marks(self, unit: str) -> bool: ...

    async def drive_units(self) -> set[str]: ...

    async def drive_listed(self, unit: str, files: Sequence[DriveFile], *, fresh: bool) -> int: ...

    async def drive_kept(self, unit: str) -> int: ...

    async def sweep_drive(self, unit: str) -> int: ...

    async def drop_drive_root(self, unit: str) -> int: ...

    async def drive_due(self, limit: int) -> list[DriveDue]: ...

    async def put_drive_file(
        self,
        file_id: str,
        version: int,
        *,
        everyone: bool,
        people: Sequence[str],
        texts: Sequence[str] | None,
    ) -> bool: ...

    async def drive_tried(self, file_id: str) -> None: ...

    async def hold_drive_file(self, file_id: str) -> bool: ...


@dataclass(slots=True)
class Budget:
    """What one pass may read for one workspace."""

    pages: int
    reads: int
    used: int = 0
    read: int = 0


@dataclass(slots=True)
class Result:
    pages: int = 0
    listed: int = 0
    """Files the listings showed."""
    changed: int = 0
    """Stored files whose name or trash changed at once."""
    read: int = 0
    """Files whose sharing (and text) were read and stored."""
    held: int = 0
    """Files Drive no longer shows, hidden and kept."""
    swept: int = 0
    """Files removed because no whole listing reaches them now."""
    removed: int = 0
    """Files removed with a folder no Space holds, or with the whole copy."""
    complete: int = 0
    """Folders whose whole listing ended in this pass."""
    stopped: bool = False
    failed: str | None = None
    retry_after: float | None = None
    """Set with `failed == "rate_limited"`: seconds to make no call for the workspace."""
    waiting_until: datetime | None = None
    """Set when the pass made no call because Drive asked to wait until then."""
    idle: bool = False
    """With no reader: the pass found nothing to change, so another pass with the same
    answer and the same folders has nothing to do."""


class _Halt(Exception):
    """The pass ends here, for a reason already in the result."""


@dataclass(slots=True)
class _Walk:
    """A whole listing of a named folder under way: the folders still to list (the first
    from `token`, its next page), when it started, and what it has seen."""

    queue: list[str]
    token: str | None
    started: datetime
    seen: int = 0
    """Files it has shown."""
    folders: int = 1
    """Folders it has found, the named one included."""
    pages: int = 0

    def saved(self) -> dict[str, Any]:
        return {
            "queue": list(self.queue),
            "token": self.token,
            "started": self.started.isoformat(),
            "seen": self.seen,
            "folders": self.folders,
            "pages": self.pages,
        }

    @classmethod
    def load(cls, state: Mapping[str, Any]) -> _Walk | None:
        """The listing under way, when its state checks out; None to start a new one."""
        queue, token = state.get("queue"), state.get("token")
        counts = [state.get(name) for name in ("seen", "folders", "pages")]
        if not (
            isinstance(queue, list)
            and queue
            and (token is None or isinstance(token, str))
            and all(type(n) is int and n >= 0 for n in counts)
        ):
            return None
        listed = cast("list[Any]", queue)
        names = [q for q in listed if isinstance(q, str) and FOLDER_ID.fullmatch(q)]
        started = _when("started", state)
        if len(names) != len(listed) or started is None:
            return None
        seen, folders, pages = cast("list[int]", counts)
        return cls(names, token, started, seen, max(folders, 1), pages)


@dataclass(slots=True)
class _Root:
    """One named folder's state, kept in its unit and saved together."""

    unit: str
    walk: _Walk | None = None
    done_at: datetime | None = None
    failed_at: datetime | None = None
    """When its last listing ended with nothing removed (Drive showed the reader no such
    folder, or the listing was partial, empty or too long): the next starts an hour later."""
    sign_in: bool = False

    def saved(self) -> dict[str, Any]:
        out: dict[str, Any] = {} if self.walk is None else self.walk.saved()
        for name, at in (("done_at", self.done_at), ("failed_at", self.failed_at)):
            if at is not None:
                out[name] = at.isoformat()
        if self.sign_in:
            out["sign_in"] = True
        return out


@dataclass(slots=True)
class _Pass:
    writer: Store
    api: Api
    access: DriveAccess
    budget: Budget
    stop: asyncio.Event
    clock: Callable[[], datetime]
    result: Result

    def check(self) -> None:
        """End the pass when told to stop, or once the reader's token has expired."""
        if self.stop.is_set():
            self.result.stopped = True
            raise _Halt
        if self.clock() >= self.access.expires_at:
            self.result.failed = "expired"
            raise _Halt


async def copy_drive(
    writer: Store,
    api: Api | None,
    access: DriveAccess | DriveAccessMissing,
    folders: frozenset[str],
    *,
    budget: Budget,
    stop: asyncio.Event,
    clock: Callable[[], datetime],
) -> Result:
    """One bounded pass for one workspace; never raises for Drive's failures."""
    result = Result()
    cursors = await writer.cursors()
    wait = _when("until", cursors.get(WAIT_UNIT, {}))
    held = folders if access != "no_access" else frozenset[str]()
    units = await writer.drive_units()
    result.removed = await _drop_unheld(writer, units, held)
    roots = {f: _load(drive_unit(f), cursors) for f in sorted(held) if FOLDER_ID.fullmatch(f)}
    if not isinstance(access, DriveAccess):
        if access == "no_access":
            result.idle = not units and not result.removed
            return result
        result.failed = "sign_in"
        result.idle = all(root.sign_in for root in roots.values())
        for root in roots.values():
            if not root.sign_in:
                root.sign_in = True
                await _note(writer, clock, root.unit, "sign_in")
                await writer.save_state(root.unit, root.saved())
        return result
    for root in roots.values():
        if root.sign_in:
            root.sign_in = False
            await _note(writer, clock, root.unit, None)
            await writer.save_state(root.unit, root.saved())
    if wait is not None and clock() < wait:
        result.waiting_until = wait
        return result
    if api is None or not roots:
        return result
    run = _Pass(writer, api, access, budget, stop, clock, result)
    try:
        for root in sorted(roots.values(), key=_order):
            await _list(run, root)
        await _reads(run)
    except _Halt:
        pass
    except RateLimited as err:
        result.failed, result.retry_after = "rate_limited", err.retry_after
        until = clock() + timedelta(seconds=err.retry_after)
        await writer.save_state(WAIT_UNIT, {"until": max(until, wait or until).isoformat()})
    except Refused:
        result.failed = "refused"
    except Expired:
        result.failed = "expired"
    except DriveError:
        result.failed = "drive_failed"
    return result


async def drop_unheld(writer: Store, folders: frozenset[str]) -> int:
    """Remove each folder no Space holds now, with each file no other folder reaches; the
    worker runs it before it asks for the reader, so a reader that cannot be read keeps no
    folder that was let go. Returns the files removed."""
    return await _drop_unheld(writer, await writer.drive_units(), folders)


async def _drop_unheld(writer: Store, units: set[str], held: frozenset[str]) -> int:
    removed = 0
    for unit in sorted(units):
        if unit.removeprefix(f"{DRIVE}:") not in held:
            removed += await writer.drop_drive_root(unit)
    return removed


def _load(unit: str, cursors: Mapping[str, Mapping[str, Any]]) -> _Root:
    state = cursors.get(unit, {})
    return _Root(
        unit,
        _Walk.load(state),
        _when("done_at", state),
        _when("failed_at", state),
        state.get("sign_in") is True,
    )


def _order(root: _Root) -> tuple[bool, str, str]:
    """A listing under way first, then the folder listed longest ago (never first)."""
    done = root.done_at.isoformat() if root.done_at is not None else ""
    return (root.walk is None, done, root.unit)


def _when(name: str, within: Mapping[str, Any]) -> datetime | None:
    said = within.get(name)
    try:
        return datetime.fromisoformat(said) if isinstance(said, str) else None
    except ValueError:
        return None


async def _note(writer: Store, clock: Callable[[], datetime], unit: str, note: str | None) -> None:
    """Say in the folder's status why it stopped (`sign_in`), or that it goes on."""
    await writer.end_pass(
        unit, pass_stamp=await writer.stamp(), complete=False, started=clock(), note=note
    )


async def _list(run: _Pass, root: _Root) -> None:
    """List the named folder whole, from where its listing stopped, within the budget."""
    if root.walk is None:
        last = max((at for at in (root.done_at, root.failed_at) if at is not None), default=None)
        if last is not None and run.clock() - last < RELIST_AFTER:
            return
        run.check()
        if run.budget.used >= run.budget.pages:
            return
        folder = root.unit.removeprefix(f"{DRIVE}:")
        run.budget.used += 1
        run.result.pages += 1
        try:
            found = await run.api.folder(run.access, folder)
        except NotFound:
            if not await run.api.about(run.access):
                raise DriveError("Drive did not answer after a 404") from None
            found = None
        if found is None or not found.folder:
            await run.writer.mark_unit(root.unit, why="no_access")
            await _stopped(run, root, None)
            return
        root.walk = _Walk([folder], None, run.clock())
    walk = root.walk
    while walk.queue:
        run.check()
        if run.budget.used >= run.budget.pages:
            await run.writer.save_state(root.unit, root.saved())
            return
        try:
            page = await run.api.children(run.access, walk.queue[0], walk.token)
        except NotFound:
            # A folder the listing showed has gone since: this listing is partial, so it
            # removes nothing, and the next one starts again without it.
            await _stopped(run, root, "partial")
            return
        run.budget.used += 1
        run.result.pages += 1
        fresh = walk.pages == 0
        walk.pages += 1
        run.result.changed += await run.writer.drive_listed(root.unit, page.files, fresh=fresh)
        run.result.listed += len(page.files)
        walk.seen += len(page.files)
        walk.folders += len(page.folders)
        if walk.folders > MOST_FOLDERS:
            await _stopped(run, root, "too_long")
            return
        walk.queue.extend(page.folders)
        walk.token = page.next
        if page.next is None:
            walk.queue.pop(0)
        if walk.queue:
            await run.writer.save_state(root.unit, root.saved())
    if walk.seen == 0 and await run.writer.drive_kept(root.unit) > 0:
        await _stopped(run, root, "empty")
        return
    root.walk = None
    run.result.swept += await run.writer.sweep_drive(root.unit)
    await run.writer.clear_marks(root.unit)
    await run.writer.end_pass(
        root.unit,
        pass_stamp=await run.writer.stamp(),
        complete=True,
        started=walk.started,
        note=None,
    )
    root.done_at, root.failed_at = run.clock(), None
    await run.writer.save_state(root.unit, root.saved())
    run.result.complete += 1


async def _stopped(run: _Pass, root: _Root, why: str | None) -> None:
    """The listing ends here and removes nothing; the next starts an hour later."""
    if why is not None:
        run.result.failed = why
    root.walk, root.failed_at = None, run.clock()
    await run.writer.save_state(root.unit, root.saved())


async def _reads(run: _Pass) -> None:
    """Read the files due a read, within the budget: their sharing, and their text when it
    changed."""
    left = run.budget.reads - run.budget.read
    if left <= 0:
        return
    for due in await run.writer.drive_due(left):
        run.check()
        run.budget.read += 1
        try:
            everyone, people = _grants(await run.api.permissions(run.access, due.id), run.access)
            texts = await _texts(run.api, run.access, due) if due.text_due else None
        except NotFound:
            if not await run.api.about(run.access):
                raise DriveError("Drive did not answer after a 404") from None
            run.result.held += await run.writer.hold_drive_file(due.id)
            continue
        except (RateLimited, Refused, Expired):
            raise
        except DriveError:
            await run.writer.drive_tried(due.id)
            raise
        if await run.writer.put_drive_file(
            due.id, due.version, everyone=everyone, people=people, texts=texts
        ):
            run.result.read += 1


def _grants(entries: Sequence[Mapping[str, Any]], access: DriveAccess) -> tuple[bool, list[str]]:
    """Who the file is open to, from its sharing: everyone in the workspace
    (`spaces.drive_share`), and each person of the workspace's own domains by address."""
    everyone = False
    people: set[str] = set()
    domains = {d.lower() for d in access.domains}
    for entry in entries:
        if drive_share(entry, group=access.group, domains=domains) == EVERYONE:
            everyone = True
            continue
        if entry.get("type") != "user" or entry.get("deleted") or entry.get("expirationTime"):
            continue
        email = str(entry.get("emailAddress") or "").strip().lower()
        if email.count("@") == 1 and email.split("@")[1] in domains and email.split("@")[0]:
            people.add(f"email::{email}")
    return everyone, sorted(people)


async def _texts(api: Api, access: DriveAccess, due: DriveDue) -> list[str]:
    """The file's text in parts; one empty part when only its name is kept."""
    body: str | None = None
    if due.mime in EXPORTS:
        body = await api.export(access, due.id, EXPORTS[due.mime])
    elif due.mime in DOWNLOADS and (due.size is None or due.size <= DOWNLOAD_CAP):
        body = await api.download(access, due.id)
    return doc_parts((body or "")[:TEXT_CHARS])
