"""The worker's passes: which workspaces it copies, one pass per source under its lock.

A workspace is copied only while `spaces` or `history_search` is Report only or On for it
(`daimon.core.history_copy.copy_wanted`); with both Off nothing of it is read or written.
A switch that cannot be read counts as Off for that pass. Each pass first takes the
source's lock for the workspace (`history.lock_key`): when another worker holds it, this one
skips the workspace until its next pass. A pass reads at most a budget of pages from each
workspace and starts the next one where it stopped, so one large backfill never holds up the
others, and it stops between pages when told to.

After a workspace's Discord pass, and whatever that pass did, a meetings pass copies the
meetings of the recorder collections its Spaces hold (`meetings_source.copy_meetings`), and
a posts pass the public posts of its one company page (`posts_source.copy_posts`), and a
Drive pass the Drive folders its Spaces hold (`drive_source.copy_drive`), each on its own,
only while `history_search` is Report only or On
(`history_copy.sources_wanted`), whether or not a chat copy is kept; otherwise each removes
what is left of its copy and never calls its source. A personal recording is never read.
Under the same switch, each person's own sign-in to the recorder is renewed when it is due
(`recorder_sign_in.keep_alive`), so it does not lapse between their searches.
When the recorder, LinkedIn or Drive asks to wait, nothing calls it for that workspace until
then: the time is kept in the store, so a restart or another worker waits too.

With an embeddings client, meaning vectors are computed on a path of their own, beside the
copy passes (`meaning.embed_windows`): pass after pass, for each workspace whose history
search is Report only or On (`daimon.core.history_copy.embedding_wanted`, read once a pass),
under the source's meaning lock, bounded by a count and a time. Copy passes, of this
workspace and the others, go on while the provider is waited for.
"""

from __future__ import annotations

import asyncio
import contextlib
import uuid
from collections.abc import Awaitable, Callable
from datetime import UTC, datetime, timedelta

import structlog
from daimon.adapters.history_sync.company_page import CompanyPage
from daimon.adapters.history_sync.discord_source import (
    ORIGIN,
    Budget,
    DiscordReader,
    Stopped,
    copy_server,
)
from daimon.adapters.history_sync.drive_api import DriveApi
from daimon.adapters.history_sync.drive_source import Budget as DriveBudget
from daimon.adapters.history_sync.drive_source import Result as DriveResult
from daimon.adapters.history_sync.drive_source import copy_drive, drop_unheld
from daimon.adapters.history_sync.meaning import embed_windows
from daimon.adapters.history_sync.meetings_source import Budget as MeetingsBudget
from daimon.adapters.history_sync.meetings_source import Result as MeetingsResult
from daimon.adapters.history_sync.meetings_source import (
    copy_meetings,
    recorder_asked_to_wait,
    recorder_waiting,
)
from daimon.adapters.history_sync.posts_source import Budget as PostsBudget
from daimon.adapters.history_sync.posts_source import Result as PostsResult
from daimon.adapters.history_sync.posts_source import copy_posts, page_recheck, page_renewal
from daimon.adapters.history_sync.recorder import RateLimited, Recorders
from daimon.adapters.history_sync.store import DRIVE, MEETINGS, POSTS, SCHEMA, Vectors, Writer
from daimon.core.history_copy import (
    DriveAccess,
    DriveAccessMissing,
    PageKey,
    PageKeyMissing,
    company_page_key,
    copy_wanted,
    drive_access,
    embedding_wanted,
    held_collections,
    held_folders,
    sources_wanted,
)
from daimon.core.history_meaning import Embedder
from daimon.core.recorder_sign_in import people_signed_in
from daimon.core.stores.access_policy import load_access_policy
from daimon.core.stores.domain import TenantRow
from daimon.core.stores.tenants import list_tenants_by_platform
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

log = structlog.get_logger(__name__)

PageKeyRead = Callable[[AsyncSession, uuid.UUID], Awaitable[PageKey | PageKeyMissing]]
"""The workspace's one company page key (`history_copy.company_page_key`)."""
DriveAccessRead = Callable[[AsyncSession, uuid.UUID], Awaitable[DriveAccess | DriveAccessMissing]]
"""The workspace's one Drive reader (`history_copy.drive_access`)."""


SIGN_INS_PER_PASS = 20
"""The most people whose own recorder sign-in one pass keeps alive, per workspace."""
SIGN_IN_SECONDS_PER_PASS = 30.0
"""After this long, a pass starts no other person's renewal in the workspace (one under way
ends within its own timeout, `recorder_sign_in.PERSON_RENEW_SECONDS`)."""


def _now() -> datetime:
    return datetime.now(UTC)


class HistorySync:
    """Reads workspaces, switches and access policies through Daimon's own login
    (`sessions`); writes the store only through its own login (`writer_engine`)."""

    def __init__(
        self,
        sessions: async_sessionmaker[AsyncSession],
        writer_engine: AsyncEngine,
        discord: DiscordReader,
        *,
        stop: asyncio.Event,
        room_pages: int,
        workspace_pages: int,
        recheck: timedelta = timedelta(hours=24),
        recheck_pages: int = 5,
        sweep_pages: int = 1,
        recorder: Recorders | None = None,
        meeting_pages: int = 10,
        meeting_reads: int = 50,
        company_page: CompanyPage | None = None,
        page_key: PageKeyRead = company_page_key,
        post_pages: int = 10,
        drive: DriveApi | None = None,
        reader: DriveAccessRead = drive_access,
        drive_pages: int = 20,
        drive_reads: int = 50,
        embedder: Embedder | None = None,
        embed_batch: int = 100,
        embed_cap: int = 0,
        embed_seconds: float = 120.0,
        sign_ins: int = SIGN_INS_PER_PASS,
        sign_in_seconds: float = SIGN_IN_SECONDS_PER_PASS,
        schema: str = SCHEMA,
        clock: Callable[[], datetime] = _now,
        elapsed: Callable[[], float] | None = None,
    ) -> None:
        self._sessions = sessions
        self._writer = writer_engine
        self._discord = discord
        self._stop = stop
        self._room_pages = room_pages
        self._workspace_pages = workspace_pages
        self._recheck = recheck
        self._recheck_pages = recheck_pages
        self._sweep_pages = sweep_pages
        self._recorder = recorder
        self._meeting_pages = meeting_pages
        self._meeting_reads = meeting_reads
        self._company_page = company_page
        self._page_key = page_key
        self._post_pages = post_pages
        self._drive = drive
        self._reader = reader
        self._drive_pages = drive_pages
        self._drive_reads = drive_reads
        self._embedder = embedder
        self._embed_batch = embed_batch
        self._embed_cap = embed_cap
        self._embed_seconds = embed_seconds
        self._sign_ins_per_pass = sign_ins
        self._sign_in_seconds = sign_in_seconds
        self._schema = schema
        self._clock = clock
        self._elapsed = elapsed
        # Per workspace, the unit its last pass did not reach, where the next one starts.
        self._resume: dict[uuid.UUID, str] = {}
        # Workspaces with no collection to copy whose last meetings pass found nothing of
        # the copy left: no pass runs for them until some collection is to be copied again.
        self._meetings_clear: set[uuid.UUID] = set()
        # Per workspace, the key read's answer with no key at which its last posts pass found
        # nothing to change: no pass runs for it while the answer stays the same.
        self._posts_idle: dict[uuid.UUID, PageKeyMissing] = {}
        # Per workspace, the folders and the reader read's answer with no reader at which its
        # last Drive pass found nothing to change: no pass runs while both stay the same.
        self._drive_idle: dict[uuid.UUID, tuple[frozenset[str], DriveAccessMissing]] = {}
        # Per workspace, the people whose own recorder sign-in the keep-alive has tried in
        # this round, whatever came of it: later passes take the others first.
        self._sign_ins_tried: dict[uuid.UUID, set[uuid.UUID]] = {}

    async def run(self, *, interval_s: float) -> None:
        """Copy passes, and beside them meaning passes, each `interval_s` apart, until told
        to stop."""
        async with asyncio.TaskGroup() as group:
            group.create_task(self._loop(self.pass_once, "history_sync.pass_failed", interval_s))
            if self._embedder is not None and self._embed_cap > 0:
                group.create_task(
                    self._loop(self.embed_once, "history_sync.embed_failed", interval_s)
                )

    async def _loop(
        self, step: Callable[[], Awaitable[None]], failed: str, interval_s: float
    ) -> None:
        while not self._stop.is_set():
            try:
                await step()
            except Exception as err:  # the workspaces could not be listed; try next pass
                log.exception(failed, err_type=type(err).__name__)
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(self._stop.wait(), timeout=interval_s)

    async def embed_once(self) -> None:
        """One meaning pass over every Discord workspace whose history search lets its
        windows go to the provider: its chat, its meetings, its posts, then its Drive files,
        each under its own meaning lock. One workspace's failure is logged and leaves the
        others alone."""
        embedder = self._embedder
        if embedder is None:
            return
        for tenant in await list_tenants_by_platform(self._sessions, platform="discord"):
            if self._stop.is_set():
                return
            if tenant.archived_at is not None:
                continue
            try:
                async with self._sessions() as session:
                    if not await embedding_wanted(session, tenant.id, tenant.platform):
                        continue
                for origin in (ORIGIN, MEETINGS, POSTS, DRIVE):
                    if self._stop.is_set():
                        return
                    await self._embed(tenant, embedder, origin)
            except Exception as err:
                log.exception(
                    "history_sync.embed_failed",
                    tenant_id=str(tenant.id),
                    source=ORIGIN,
                    err_type=type(err).__name__,
                )

    async def _embed(self, tenant: TenantRow, embedder: Embedder, origin: str) -> None:
        async with Vectors.hold(self._writer, tenant.id, origin, schema=self._schema) as vectors:
            if vectors is None:
                log.info("history_sync.embed_busy", tenant_id=str(tenant.id), source=origin)
                return
            embedded = await embed_windows(
                vectors,
                embedder,
                batch=self._embed_batch,
                cap=self._embed_cap,
                seconds=self._embed_seconds,
                stop=self._stop,
            )
        log.info(
            "history_sync.embed_done",
            tenant_id=str(tenant.id),
            source=origin,
            embedded=embedded.windows,
            refused=embedded.refused,
            stopped=embedded.stopped,
        )

    async def pass_once(self) -> None:
        """One pass over every Discord workspace, each within its budget: its chat copy where
        one is kept, then its meetings, its posts and its Drive folders, each on its own. One
        step's failure is logged and leaves the other steps and the other workspaces alone."""
        for tenant in await list_tenants_by_platform(self._sessions, platform="discord"):
            if self._stop.is_set():
                return
            if tenant.archived_at is not None:
                continue
            try:
                await self._chat(tenant)
            except Stopped:
                return
            except Exception as err:
                log.exception(
                    "history_sync.pass_failed",
                    tenant_id=str(tenant.id),
                    source=ORIGIN,
                    err_type=type(err).__name__,
                )
            if self._stop.is_set():
                return
            for source, step in (
                (MEETINGS, self._meetings),
                (MEETINGS, self._sign_ins),
                (POSTS, self._posts),
                (DRIVE, self._drive_folders),
            ):
                if self._stop.is_set():
                    return
                try:
                    await step(tenant)
                except Exception as err:
                    log.exception(
                        "history_sync.pass_failed",
                        tenant_id=str(tenant.id),
                        source=source,
                        err_type=type(err).__name__,
                    )

    async def _chat(self, tenant: TenantRow) -> None:
        """The chat pass, where a copy is kept, without the rooms the policy leaves out."""
        async with self._sessions() as session:
            if not await copy_wanted(session, tenant.id, tenant.platform):
                return
            policy = await load_access_policy(session, tenant_id=tenant.id)
        await self._copy_discord(tenant, policy.excluded_room_ids)

    async def _meetings(self, tenant: TenantRow) -> None:
        """The meetings pass, whatever the chat copy does: the collections some Space holds
        are copied while `history_search` is Report only or On, and the recordings in no
        collection too while someone in the workspace has their own sign-in to the recorder
        (only they can open one, `meetings_source`). Report only is the copy's pre-fill:
        private recordings' text is stored and embedded from then, though none shows until
        On. Otherwise none is copied, and the pass removes
        what is left of the copy. Nothing runs while the switch or the policy's Spaces
        cannot be read (nothing is dropped then), nor once a pass that copies nothing found
        nothing left (`Result.idle`), until something is to be copied again."""
        async with self._sessions() as session:
            wanted = await sources_wanted(session, tenant.id, tenant.platform)
            if wanted is None:
                return
            held = await held_collections(session, tenant.id) if wanted else frozenset[str]()
            personal = bool(wanted and await people_signed_in(session, tenant.id, limit=1))
        if held is None:
            log.warning("history_sync.spaces_unreadable", tenant_id=str(tenant.id))
            return
        if held or personal:
            self._meetings_clear.discard(tenant.id)
        elif tenant.id in self._meetings_clear:
            return
        result = await self._copy_meetings(tenant, held, personal=personal)
        if result is not None and result.idle:
            self._meetings_clear.add(tenant.id)

    async def _sign_ins(self, tenant: TenantRow) -> None:
        """Keep people's own sign-ins to the recorder alive, while `history_search` is Report
        only or On (the copy's pre-fill runs then too) and the recorder is set up: one renewed
        when it is due, so it does not lapse between their searches
        (`recorder_sign_in.keep_alive`).

        The people are taken in rounds. A pass takes at most `sign_ins` people not yet tried
        in the round, the one whose token ends soonest first, and starts none after
        `sign_in_seconds`. Each one started counts as tried, whatever came of it, so a person
        whose renewal fails, or whose saved sign-in cannot be opened (left stored, and logged
        as `space_keys.unreadable`), never holds the others back: those not reached come
        first on the next pass. Once everyone has been tried, a new round begins. Each is read again
        at its turn, so one removed or erased since the list was read is left alone. Nothing
        is sent while the recorder's asked wait lasts (`meetings_source.recorder_waiting`, the
        copy's one rule), and a wait it asks for here is kept for both. Under the meetings
        lock, as the copy's writes."""
        if self._recorder is None:
            return
        async with self._sessions() as session:
            if not await sources_wanted(session, tenant.id, tenant.platform):
                return
        elapsed = self._elapsed or asyncio.get_running_loop().time
        async with Writer.hold(self._writer, tenant.id, MEETINGS, schema=self._schema) as writer:
            if writer is None:
                log.info("history_sync.busy", tenant_id=str(tenant.id), source="sign_ins")
                return
            if await recorder_waiting(writer, self._clock) is not None:
                return
            deadline = elapsed() + self._sign_in_seconds
            kept: dict[str, int] = {}
            tried = self._sign_ins_tried.setdefault(tenant.id, set())
            people = await self._recorder.people(
                tenant.id, limit=self._sign_ins_per_pass, skip=tried
            )
            if not people and tried:
                tried.clear()  # everyone was tried: a new round
                people = await self._recorder.people(tenant.id, limit=self._sign_ins_per_pass)
            for account in people:
                if self._stop.is_set() or elapsed() >= deadline:
                    kept["left"] = kept.get("left", 0) + 1
                    continue
                tried.add(account)
                try:
                    outcome: str = await self._recorder.keep_alive(tenant.id, account)
                except RateLimited as err:
                    tried.discard(account)  # the recorder asked to wait: not their turn yet
                    await recorder_asked_to_wait(writer, err.retry_after, self._clock)
                    outcome = "rate_limited"
                kept[outcome] = kept.get(outcome, 0) + 1
                if outcome == "rate_limited":
                    break
        if kept:
            log.info("history_sync.sign_ins_kept", tenant_id=str(tenant.id), **kept)

    async def _posts(self, tenant: TenantRow) -> None:
        """The posts pass, whatever the chat copy does: the company page's posts are copied
        while `history_search` is Report only or On and the workspace has one page key;
        otherwise the pass removes the copy, or says why there is none. Nothing runs while
        the switch or the key cannot be read (nothing is removed then), nor once a pass with
        no key found nothing to change (`Result.idle`), until the key read answers
        otherwise."""
        async with self._sessions() as session:
            wanted = await sources_wanted(session, tenant.id, tenant.platform)
            if wanted is None:
                return
            key = await self._page_key(session, tenant.id) if wanted else "no_key"
        if not isinstance(key, PageKey) and self._posts_idle.get(tenant.id) == key:
            return
        self._posts_idle.pop(tenant.id, None)
        result = await self._copy_posts(tenant, key)
        if result is not None and result.idle and not isinstance(key, PageKey):
            self._posts_idle[tenant.id] = key

    async def _copy_posts(
        self, tenant: TenantRow, key: PageKey | PageKeyMissing
    ) -> PostsResult | None:
        """One posts pass; None when another writer holds the posts lock."""
        async with Writer.hold(self._writer, tenant.id, POSTS, schema=self._schema) as writer:
            if writer is None:
                log.info("history_sync.busy", tenant_id=str(tenant.id), source=POSTS)
                return None
            result = await copy_posts(
                writer,
                self._company_page,
                key,
                budget=PostsBudget(self._post_pages),
                stop=self._stop,
                clock=self._clock,
                renew=page_renewal(self._sessions, tenant.id),
                recheck=page_recheck(self._sessions, tenant.id),
            )
        log.info(
            "history_sync.posts_done",
            tenant_id=str(tenant.id),
            source=POSTS,
            pages=result.pages,
            put=result.put,
            dropped=result.dropped,
            swept=result.swept,
            removed=result.removed,
            complete=result.complete,
            waiting_until=None
            if result.waiting_until is None
            else result.waiting_until.isoformat(),
            failed=result.failed,
            retry_after=result.retry_after,
        )
        return result

    async def _drive_folders(self, tenant: TenantRow) -> None:
        """The Drive pass, whatever the chat copy does: the folders some Space holds are
        copied while `history_search` is Report only or On and the workspace has a Drive
        reader; otherwise the pass removes the copy, or says why there is none. The reader
        is asked for only while some folder is held, and only after each folder no Space
        holds now is removed: a reader that cannot be read then keeps the folders still held
        and nothing else. Nothing runs while the switch or the Spaces cannot be read
        (nothing is removed then), nor once a pass with no reader found nothing to change
        (`Result.idle`), until the folders or the answer change."""
        async with self._sessions() as session:
            wanted = await sources_wanted(session, tenant.id, tenant.platform)
            if wanted is None:
                return
            folders = await held_folders(session, tenant.id) if wanted else frozenset[str]()
            if folders is None:
                log.warning("history_sync.spaces_unreadable", tenant_id=str(tenant.id))
                return
        if folders and self._drive_idle.get(tenant.id, (None, None))[0] != folders:
            await self._drop_unheld(tenant, folders)
        async with self._sessions() as session:
            access = await self._reader(session, tenant.id) if folders else "no_access"
        if not isinstance(access, DriveAccess) and self._drive_idle.get(tenant.id) == (
            folders,
            access,
        ):
            return
        self._drive_idle.pop(tenant.id, None)
        result = await self._copy_drive(tenant, folders, access)
        if result is not None and result.idle and not isinstance(access, DriveAccess):
            self._drive_idle[tenant.id] = (folders, access)

    async def _drop_unheld(self, tenant: TenantRow, folders: frozenset[str]) -> None:
        """Remove the folders no Space holds now, before the reader is asked for. Left to the
        pass when another writer holds the Drive lock: that writer removes them too."""
        async with Writer.hold(self._writer, tenant.id, DRIVE, schema=self._schema) as writer:
            if writer is None:
                return
            removed = await drop_unheld(writer, folders)
        if removed:
            log.info(
                "history_sync.drive_dropped",
                tenant_id=str(tenant.id),
                source=DRIVE,
                removed=removed,
            )

    async def _copy_drive(
        self,
        tenant: TenantRow,
        folders: frozenset[str],
        access: DriveAccess | DriveAccessMissing,
    ) -> DriveResult | None:
        """One Drive pass; None when another writer holds the Drive lock."""
        async with Writer.hold(self._writer, tenant.id, DRIVE, schema=self._schema) as writer:
            if writer is None:
                log.info("history_sync.busy", tenant_id=str(tenant.id), source=DRIVE)
                return None
            result = await copy_drive(
                writer,
                self._drive,
                access,
                folders,
                budget=DriveBudget(self._drive_pages, self._drive_reads),
                stop=self._stop,
                clock=self._clock,
            )
        log.info(
            "history_sync.drive_done",
            tenant_id=str(tenant.id),
            source=DRIVE,
            pages=result.pages,
            listed=result.listed,
            changed=result.changed,
            read=result.read,
            held=result.held,
            swept=result.swept,
            removed=result.removed,
            complete=result.complete,
            waiting_until=None
            if result.waiting_until is None
            else result.waiting_until.isoformat(),
            failed=result.failed,
            retry_after=result.retry_after,
        )
        return result

    async def _copy_discord(self, tenant: TenantRow, excluded: tuple[str, ...]) -> None:
        async with Writer.hold(self._writer, tenant.id, ORIGIN, schema=self._schema) as writer:
            if writer is None:
                log.info("history_sync.busy", tenant_id=str(tenant.id), source=ORIGIN)
                return
            result = await copy_server(
                writer,
                self._discord,
                tenant.external_id,
                excluded=excluded,
                clock=self._clock,
                budget=Budget(
                    self._room_pages,
                    self._workspace_pages,
                    recheck_pages=self._recheck_pages,
                    sweep_pages=self._sweep_pages,
                    recheck=self._recheck,
                ),
                stop=self._stop,
                resume=self._resume.pop(tenant.id, None),
            )
        if result.resume is not None:
            self._resume[tenant.id] = result.resume
        log.info(
            "history_sync.pass_done",
            tenant_id=str(tenant.id),
            source=ORIGIN,
            units=result.units,
            complete=result.complete,
            messages=result.messages,
            removed=result.removed,
            windows=result.windows,
            pages=result.pages,
            finished=result.resume is None and result.failed is None,
            failed=result.failed,
        )

    async def _copy_meetings(
        self, tenant: TenantRow, held: frozenset[str], *, personal: bool = False
    ) -> MeetingsResult | None:
        """One meetings pass; None when another writer holds the meetings lock. The recorder
        is called only while some collection is to be copied (`_meetings`), the recorder is
        set up, and it has not asked the workspace to wait (kept in the store,
        `meetings_source`). Otherwise the pass only tidies the copy, under the meetings lock:
        it reads its state and its collections, removes any no longer held, and takes the
        waiting deliveries (forgetting those done with)."""
        copies = bool(held) or personal
        api = self._recorder.connect(tenant.id) if self._recorder is not None and copies else None
        async with Writer.hold(self._writer, tenant.id, MEETINGS, schema=self._schema) as writer:
            if writer is None:
                log.info("history_sync.busy", tenant_id=str(tenant.id), source=MEETINGS)
                return None
            result = await copy_meetings(
                writer,
                api,
                held,
                budget=MeetingsBudget(self._meeting_pages, self._meeting_reads),
                stop=self._stop,
                clock=self._clock,
                personal=personal,
            )
        log.info(
            "history_sync.meetings_done",
            tenant_id=str(tenant.id),
            source=MEETINGS,
            pages=result.pages,
            read=result.read,
            put=result.put,
            dropped=result.dropped,
            swept=result.swept,
            units_dropped=result.units_dropped,
            complete=result.complete,
            rechecked=result.rechecked,
            deliveries=result.deliveries,
            waiting_until=None
            if result.waiting_until is None
            else result.waiting_until.isoformat(),
            failed=result.failed,
            retry_after=result.retry_after,
        )
        return result
