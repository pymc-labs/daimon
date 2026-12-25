"""Post-then-delete sweep of a session's output files, on any provider.

The sweep polls the session's output listing (an `OutputRuntime`), downloads each downloadable
entry, hands it to an injected ``post`` callable, and deletes the listing
entry only after the post succeeded. Because a posted file leaves the listing,
the listing itself is the delivery ledger: it only ever holds undelivered
work, so delivery keeps no dedup state, no clock heuristic, and no age cutoff. A
poster whose delivery finishes later (a consent prompt) raises
``OutputDeliveryDeferred`` and deletes the entry itself when it is done.

Polling uses a settle floor rather than a naive "no new ids means done" rule.
MA's indexing lag is ~5s from the file WRITE, not from session idle — a file
written mid-turn is usually already indexed when the sweep starts, so a
first-poll listing that looks stable can still be missing a sibling written in
the turn's final seconds. The sweep therefore never concludes — neither
"settled with files" nor "give up empty" — before ``_MIN_SETTLE_S`` of
cumulative poll time has elapsed.

An output over the per-file delivery cap is never deleted: the sweep leaves it
listed, so the file stays downloadable and in the agent's workspace, and asks
the poster to say so once per file. That needs the one piece of dedup state,
``NoticedFiles``: the ids already noticed. Only a delivered file, or an empty
one, leaves the listing.

Two trade-offs are accepted by design: the MA-side copy of a file is destroyed
after a successful post, and a crash between the post and the delete
(including a SIGTERM that kills a detached sweep mid-flight) can double-post
that one file on the next sweep. The alternative — delete before posting —
silently loses files instead.
"""

from __future__ import annotations

import asyncio
import hashlib
import uuid
from collections import OrderedDict
from collections.abc import Awaitable, Callable, Collection, Sequence
from dataclasses import dataclass
from typing import Literal

import structlog
from anthropic import AsyncAnthropic
from anthropic.types.beta import FileMetadata
from daimon.core.checkpoint_prompt import HANDOFF_FILENAME_PREFIX
from daimon.core.errors import DaimonError
from daimon.core.media.filenames import sanitize_title
from daimon.core.ops_events import OpsEvent, report_ops_event
from daimon.core.output_ports_compat import list_output_records, read_output_record
from daimon.core.output_runtime import (
    AnthropicOutputRuntime,
    ArtifactOutputRuntime,
    OutputRuntime,
    Previews,
    SessionOutput,
    choose_new_work,
)
from mux.contracts.ids import Scope
from mux.contracts.resources import in_outputs_folder
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

_log = structlog.get_logger(__name__)

_MA_BETA = "managed-agents-2026-04-01"

_MIB = 1024 * 1024

# Public. The default per-file cap, for a caller that passes no ``max_bytes``:
# Teams, and what a transfer bundle must fit under (``checkpoint_prompt``). The
# Slack and Discord adapters pass their own limit instead, and the skip notice
# quotes whichever limit the sweep applied.
MAX_BYTES_PER_FILE = 20 * _MIB
# Public. What an MCP reply delivers as its charts, on every provider: these images,
# each up to this size.
CHART_SUFFIXES = frozenset({".jpeg", ".jpg", ".png", ".svg"})
CHART_MAX_BYTES = 10 * _MIB
# Public. No destination's cap goes above this: the sweep downloads each file
# whole into memory before the poster re-uploads it.
MAX_BYTES_CEILING = 200 * _MIB

_POLL_DELAYS_S = (0.0, 2.0, 4.0, 8.0)
_MIN_SETTLE_S = 6.0


@dataclass(frozen=True)
class DeliverableFile:
    """A downloadable session output, bytes in hand, ready for the poster."""

    file_id: str
    filename: str
    mime_type: str
    size_bytes: int
    content: bytes
    previewed: bool = False
    """The agent made its own preview of it, which follows."""


@dataclass(frozen=True)
class SkippedFile:
    """An output skipped without downloading it (oversize). No ``content``.

    ``mime_type`` lets a caller that skips everything still pick some types
    to fetch on its own, such as an image to preview where nothing is saved.
    """

    file_id: str
    filename: str
    size_bytes: int
    mime_type: str = "application/octet-stream"
    max_bytes: int | None = None
    """The limit that skipped it, when lower than the caller's own."""
    reason: Literal["oversize", "link", "count", "listing_limit"] = "oversize"
    entries: tuple[tuple[str, str], ...] = ()
    """For `link`: every workspace path this reply could not send, each with its kind."""
    left_out: Literal["work", "waiting", "both"] = "work"
    """For `count` and `listing_limit`: work files, sent only once the agent puts them in the
    outputs folder; files that wait there for a later sweep; or, for `count`, both."""


class OutputPostingUnavailable(DaimonError):
    """The poster cannot deliver at all (missing scope, workspace storage full).

    Aborts the sweep; nothing is deleted.
    """


class OutputDeliveryDeferred(DaimonError):
    """The poster handed the file to a later step (a consent prompt, say).

    The sweep leaves it listed and moves on; that step deletes it with
    :func:`delete_output_file` once the file is delivered or declined.
    """


class NoticeWithheld(DaimonError):
    """``on_skip`` could not show its notice here. The files stay listed for a later reply."""


def megabytes(size_bytes: int) -> str:
    # Binary megabytes labelled MB, as Discord and Slack quote their own limits.
    return f"{size_bytes / _MIB:.1f}".removesuffix(".0")


def file_label(filename: str, size_bytes: int) -> str:
    """A file named for a chat line or warning: `name` (12.5 MB)."""
    size = f"{megabytes(size_bytes)} MB" if size_bytes >= _MIB else "<1 MB"
    return f"`{sanitize_title(filename)}` ({size})"


def render_oversize_notice(
    skipped: SkippedFile, *, max_bytes: int = MAX_BYTES_PER_FILE, for_whom: str | None = None
) -> str:
    """The chat notice for an output over the per-file delivery cap.

    ``max_bytes`` is the limit the sweep applied; the notice quotes it.
    ``for_whom`` names the person whose turn wrote the file (a platform
    mention). In a shared thread the notice can arrive during someone else's
    turn, and only that person's session holds the file.

    The file is kept, so the notice says so and names what the person can ask
    for instead; it never offers a download it cannot give.
    """
    limit = megabytes(max_bytes if skipped.max_bytes is None else min(max_bytes, skipped.max_bytes))
    prefix = f"For {for_whom}: " if for_whom else ""
    size = megabytes(skipped.size_bytes)
    return (
        f"{prefix}`{sanitize_title(skipped.filename)}` is {size} MB, over the "
        f"{limit} MB upload limit here, so I couldn't attach it. It's still saved in my "
        "files: ask me for a smaller version, or to split it into parts under "
        f"{limit} MB, and I'll attach those."
    )


def listing_limit_notice(checked: int, *, lists_workspace: bool) -> str:
    """A Gemini listing gives the outputs folder first, so a file put there is always checked.
    Others list that folder alone: a later sweep reaches further once these files are gone."""
    ask = (
        "If one is missing, ask me to put it in `outputs/`."
        if lists_workspace
        else "If one is still missing after these, ask me to list `outputs/`, "
        "and I'll check for more."
    )
    if not checked:
        return f"I could not check every file. {ask}"
    return f"I could check only the first {checked:,} files. {ask}"


# Most apps sweep only after a turn that ran a tool: listing the folder is one, so that
# reply brings the files. A bare "they come later" would be untrue of a reply without one.
_COUNT_ASKS = {
    "work": "Ask me to put any others you need in `outputs/`.",
    "waiting": (
        "The others are saved: ask me to list `outputs/`, and I'll send more with that reply."
    ),
    "both": (
        "Some others are saved: ask me to list `outputs/`, and I'll send more with that reply. "
        "Ask me to put any other file you need there."
    ),
}


def render_skip_notice(
    skipped: SkippedFile, *, max_bytes: int = MAX_BYTES_PER_FILE, for_whom: str | None = None
) -> str:
    """The chat card's words for a file the sweep could not send."""
    if skipped.reason == "oversize":
        return render_oversize_notice(skipped, max_bytes=max_bytes, for_whom=for_whom)
    prefix = f"For {for_whom}: " if for_whom else ""
    if skipped.reason == "count":
        return f"{prefix}This reply can send at most 10 files. {_COUNT_ASKS[skipped.left_out]}"
    if skipped.reason == "listing_limit":
        return prefix + listing_limit_notice(
            skipped.size_bytes, lists_workspace=skipped.left_out == "work"
        )
    return prefix + skipped_entries_notice(skipped.entries)


def _entry_id(session_id: str, path: str, kind: str) -> str:
    return "skipped:" + hashlib.sha256(f"{session_id}:{kind}:{path}".encode()).hexdigest()


# More skipped entries than this are remembered as one set, named again only when it changes.
# A conda or Node install holds thousands of links: one id each would push the notices of
# other conversations out of `NoticedFiles`.
_MAX_ENTRY_IDS = 200


def _entry_ids(
    session_id: str, entries: Sequence[tuple[str, str]]
) -> dict[str, tuple[tuple[str, str], ...]]:
    """What `NoticedFiles` remembers of skipped entries: an id with the entries it covers.
    The outputs folder counts apart, as a reply can name its links alone."""
    ids: dict[str, tuple[tuple[str, str], ...]] = {}
    for inside in (True, False):
        group = tuple(entry for entry in entries if in_outputs_folder(entry[0]) is inside)
        if len(group) > _MAX_ENTRY_IDS:
            ids[_entry_id(session_id, repr(sorted(group)), "set")] = group
        else:
            ids |= {_entry_id(session_id, path, kind): ((path, kind),) for path, kind in group}
    return ids


def skipped_entries_notice(entries: Sequence[tuple[str, str]]) -> str:
    """Name up to three workspace entries that could not be sent."""
    names = [sanitize_title(path.rsplit("/", 1)[-1]) for path, _ in entries[:3]]
    shown = ", ".join(f"`{name}`" for name in names)
    extra = f" and {len(entries) - 3} more" if len(entries) > 3 else ""
    if len(entries) == 1:
        reason = "a link" if entries[0][1] == "link" else "not a plain file"
        return (
            f"{shown} could not be sent because it was {reason}. "
            "Ask me to save it as a regular file."
        )
    reason = "links" if all(kind == "link" for _, kind in entries) else "not plain files"
    return (
        f"{shown}{extra} could not be sent because they were {reason}. "
        "Ask me to save them as regular files."
    )


class NoticedFiles:
    """Bounded app-lifetime record of output notices already announced.

    A kept file is listed on every later sweep of its session; this stops each
    of those sweeps repeating the notice. Least recently seen ids fall out
    first, and a restart forgets them all, so a long-lived kept file can be
    announced once more after either.
    """

    def __init__(self, *, max_ids: int = 4096) -> None:
        if max_ids < 1:
            raise ValueError("max_ids must be positive")
        self._max_ids = max_ids
        self._ids: OrderedDict[str, None] = OrderedDict()

    def __contains__(self, file_id: object) -> bool:
        if not isinstance(file_id, str) or file_id not in self._ids:
            return False
        self._ids.move_to_end(file_id)
        return True

    def __len__(self) -> int:
        return len(self._ids)

    def add(self, file_id: str) -> None:
        self._ids[file_id] = None
        self._ids.move_to_end(file_id)
        while len(self._ids) > self._max_ids:
            self._ids.popitem(last=False)


async def poll_output_files(
    anthropic_client: AsyncAnthropic,
    *,
    session_id: str,
    sleep: Callable[[float], Awaitable[None]],
    scope: Scope | None = None,
    quiet_s: float | None = None,
) -> dict[str, FileMetadata]:
    """Poll the session listing until it settles; return downloadable entries by id.

    A poll "settles" the sweep only once cumulative elapsed time has reached
    ``_MIN_SETTLE_S`` AND that poll contributed no new downloadable file id.
    An exhausted schedule settles unconditionally. ``quiet_s``, the seconds
    since the turn's last tool call ended, counts as elapsed: every output was
    written before then. The schedule then polls at once, then at the minimum.
    """
    seen: dict[str, FileMetadata] = {}
    scope = scope or Scope.legacy_host_authorized(call_site="output_delivery:poll_output_files")
    elapsed = quiet_s or 0.0
    delays = _POLL_DELAYS_S
    if quiet_s is not None:
        delays = (0.0, max(_MIN_SETTLE_S - quiet_s, _POLL_DELAYS_S[1]), _POLL_DELAYS_S[-1])
    polls = 0
    for delay in delays:
        if delay > 0:
            await sleep(delay)
        elapsed += delay
        polls += 1
        # Retained oversize entries must not hide later pages.
        records = await list_output_records(
            anthropic_client, session_id, all_pages=True, scope=scope
        )
        added_new_id = False
        for meta in records:
            if meta.downloadable is True and meta.id not in seen:
                seen[meta.id] = meta
                added_new_id = True
        if elapsed < _MIN_SETTLE_S:
            continue
        if not added_new_id:
            break
    _log.info(
        "output_delivery.settled",
        session_id=session_id,
        polls=polls,
        elapsed_s=elapsed,
        file_count=len(seen),
    )
    return seen


async def download_output_file(
    anthropic_client: AsyncAnthropic, file_id: str, *, scope: Scope | None = None
) -> bytes:
    """The bytes of one session output file."""
    return await read_output_record(
        anthropic_client,
        file_id,
        scope=scope
        or Scope.legacy_host_authorized(call_site="output_delivery:download_output_file"),
    )


async def delete_output_file(
    anthropic_client: AsyncAnthropic, *, session_id: str, file_id: str, scope: Scope | None = None
) -> None:
    """Delete a listing entry after its post won; failure to delete is logged, not raised."""
    await AnthropicOutputRuntime(
        anthropic_client,
        session_id,
        scope=scope or Scope.legacy_host_authorized(call_site="output_delivery:delete_output_file"),
    ).delete_output(file_id)


async def _poll_outputs(
    runtime: OutputRuntime,
    *,
    sleep: Callable[[float], Awaitable[None]],
    quiet_s: float | None,
) -> list[SessionOutput]:
    """List until the listing settles (see the module docstring); one listing if it cannot lag."""
    if not runtime.settles:
        return list(await runtime.list_outputs())
    seen: dict[str, SessionOutput] = {}
    elapsed = quiet_s or 0.0
    delays = _POLL_DELAYS_S
    if quiet_s is not None:
        delays = (0.0, max(_MIN_SETTLE_S - quiet_s, _POLL_DELAYS_S[1]), _POLL_DELAYS_S[-1])
    polls = 0
    for delay in delays:
        if delay > 0:
            await sleep(delay)
        elapsed += delay
        polls += 1
        added_new_id = False
        for output in await runtime.list_outputs():
            if output.id not in seen:
                seen[output.id] = output
                added_new_id = True
        if elapsed >= _MIN_SETTLE_S and not added_new_id:
            break
    _log.info(
        "output_delivery.settled",
        session_id=runtime.session_id,
        polls=polls,
        elapsed_s=elapsed,
        file_count=len(seen),
    )
    return list(seen.values())


async def _tell(
    on_skip: Callable[[SkippedFile], Awaitable[None]],
    skipped: SkippedFile,
    session_id: str,
    failed_event: str,
) -> bool:
    """Show a notice about the whole reply. False when it was not shown: the sweep goes on."""
    try:
        await on_skip(skipped)
    except OutputPostingUnavailable:
        raise
    except NoticeWithheld:
        return False
    except Exception as exc:
        _log.warning(failed_event, session_id=session_id, error=str(exc)[:300])
        return False
    return True


async def sweep_outputs(
    runtime: OutputRuntime,
    *,
    post: Callable[[DeliverableFile], Awaitable[None]],
    on_skip: Callable[[SkippedFile], Awaitable[None]] | None = None,
    sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
    max_bytes: int = MAX_BYTES_PER_FILE,
    exclude_filename_prefixes: tuple[str, ...] = (HANDOFF_FILENAME_PREFIX,),
    noticed: NoticedFiles | None = None,
    discard_skipped_up_to: int = 0,
    order: Callable[[Sequence[str]], Sequence[int]] | None = None,
    waiting: Callable[[], Collection[str]] | None = None,
    previews: Previews = lambda _: {},
    quiet_s: float | None = None,
    tenant_id: uuid.UUID | None = None,
    platform: str | None = None,
    sessions: async_sessionmaker[AsyncSession] | None = None,
) -> int:
    """Deliver the session's output files via ``post``; return how many posted.

    ``tenant_id`` and ``platform`` label an abort or a failed file, which ``sessions`` records.

    ``order`` takes the listed filenames and returns the indexes to handle
    them in; without it they go in listing order.

    ``waiting`` returns the ids of files an earlier reply already offered. They are
    not this reply's files: they use none of its limit and hold nothing back.

    ``previews`` tells which listed files are only a picture of another. One goes after its
    document, in the same reply or not at all, unless that document is too large to send. It
    takes no document's place in the reply's limit. Other previews have the same limit.

    Raises :class:`OutputPostingUnavailable` when ``post`` signals that
    delivery is impossible for the whole workspace — nothing further is
    downloaded or deleted; files already posted-and-deleted stay deleted.

    ``exclude_filename_prefixes`` names outputs this sweep must not touch at
    all: neither posted nor deleted, so they stay in the listing for the
    machinery that owns them. The default excludes workspace-transfer
    bundles, which are written into the same outputs directory but belong to
    :mod:`daimon.core.workspace_transfer`, not to the user. The prefix is matched
    on the basename: Managed Agents lists nothing else (capability matrix P4.a), while
    a workspace listing gives whole paths.

    An output over ``max_bytes`` is kept listed, never downloaded, and
    passed to ``on_skip`` unless ``noticed`` already holds its id; it is
    recorded there once ``on_skip`` returns, so a failed notice retries on
    the next sweep. Without ``noticed`` every sweep repeats the notice.
    ``discard_skipped_up_to`` is for a caller whose ``max_bytes`` means
    "cannot deliver anything here right now" (``max_bytes=0``): a skipped
    file no larger than it is deleted after its notice, as before, while a
    larger one, which no destination could take, is still kept.
    """
    session_id = runtime.session_id

    def limit_of(meta: SessionOutput) -> int:
        # The provider's own download limit applies too: a larger file only fails to read.
        return max_bytes if meta.max_read_bytes is None else min(max_bytes, meta.max_read_bytes)

    listed = await _poll_outputs(runtime, sleep=sleep, quiet_s=quiet_s)
    if waiting is not None:
        offered = waiting()
        listed = [meta for meta in listed if meta.id not in offered]
    if order is not None:
        # First: a file this caller never takes must not hold back one it does.
        listed = [listed[index] for index in order([meta.filename for meta in listed])]
    work = choose_new_work(
        runtime,
        listed,
        runtime.skipped_output_entries,
        can_send=lambda meta: 0 < meta.size_bytes <= limit_of(meta),
        made_now=lambda meta: not meta.carried_over,
        exclude_prefixes=exclude_filename_prefixes,
        previews=previews,
    )
    listed = list(work.files)
    held_back = [meta.id for meta in work.held_back]

    async def leave_out_the_rest(sent: SessionOutput) -> None:
        """Once the person got a file this turn put in the outputs folder, its other work
        files and links are not the next reply's news."""
        if sent.id not in work.deciding:
            return
        if noticed is not None:
            for entry_id in _entry_ids(session_id, work.held_back_links):
                noticed.add(entry_id)
        if held_back and isinstance(runtime, ArtifactOutputRuntime):
            await runtime.dismiss_outputs(held_back)
            held_back.clear()

    if (
        isinstance(runtime, ArtifactOutputRuntime)
        and runtime.listing_limit is not None
        and on_skip is not None
    ):
        limit_id = f"listing-limit:{session_id}:{runtime.listing_limit}"
        if noticed is None or limit_id not in noticed:
            stopped = SkippedFile(
                file_id=limit_id,
                filename="",
                size_bytes=runtime.listing_limit,
                reason="listing_limit",
                left_out="work" if runtime.lists_workspace else "waiting",
            )
            told = await _tell(
                on_skip, stopped, session_id, "output_delivery.listing_notice_failed"
            )
            if told and noticed is not None:
                noticed.add(limit_id)

    entry_ids = _entry_ids(session_id, work.skipped)
    if noticed is not None:
        entry_ids = {id_: covered for id_, covered in entry_ids.items() if id_ not in noticed}
    if entry_ids and on_skip is not None:
        entries = tuple(entry for covered in entry_ids.values() for entry in covered)
        links = SkippedFile(
            file_id=next(iter(entry_ids)),
            filename=entries[0][0].rsplit("/", 1)[-1],
            size_bytes=0,
            reason="link",
            entries=entries,
        )
        told = await _tell(on_skip, links, session_id, "output_delivery.link_notice_failed")
        if told and noticed is not None:
            for skip_id in entry_ids:
                noticed.add(skip_id)

    posted = 0
    went: dict[bool, set[str]] = {False: set(), True: set()}
    """The files sent or offered: documents, and previews."""
    too_large: set[str] = set()
    chat_limit = runtime.chat_file_limit if isinstance(runtime, ArtifactOutputRuntime) else None
    left_out: list[str] = []
    """Work files past the limit: later replies leave them out once a notice told how to get one."""
    waiting_past_limit = False
    for meta in listed:
        if meta.size_bytes == 0:
            # Snapshot-at-first-write means a 0-byte entry can never gain
            # content; it is permanent noise unless deleted.
            _log.info("output_delivery.skipped_empty", session_id=session_id, file_id=meta.id)
            await runtime.delete_output(meta.id)
            continue

        limit = limit_of(meta)
        is_preview = meta.id in work.pictures
        if is_preview and work.pictures[meta.id] not in {None, *went[False], *too_large}:
            if work.pictures[meta.id] in left_out:
                left_out.append(meta.id)
            continue  # its document did not go: both wait
        try:
            if meta.size_bytes > limit:
                too_large.add(meta.id)
                _log.info(
                    "output_delivery.skipped_oversize",
                    session_id=session_id,
                    file_id=meta.id,
                    size_bytes=meta.size_bytes,
                    max_bytes=limit,
                )
                if on_skip is not None and (noticed is None or meta.id not in noticed):
                    # Notice before any delete: if the notice fails, the
                    # per-file boundary below keeps the entry listed and
                    # unrecorded, so the next sweep retries it.
                    await on_skip(
                        SkippedFile(
                            file_id=meta.id,
                            filename=meta.filename,
                            size_bytes=meta.size_bytes,
                            mime_type=meta.mime_type,
                            max_bytes=limit if limit < max_bytes else None,
                        )
                    )
                    if noticed is not None:
                        noticed.add(meta.id)
                if meta.size_bytes <= discard_skipped_up_to:
                    await runtime.delete_output(meta.id)
                # Otherwise kept: the person was told how to get it, and the
                # agent can still compress or split the file it wrote.
                continue

            with_document = is_preview and work.pictures[meta.id] in went[False]
            if chat_limit is not None and len(went[is_preview]) >= chat_limit and not with_document:
                if meta.id in work.beside:
                    left_out.append(meta.id)
                else:
                    waiting_past_limit = True
                continue
            await post(
                DeliverableFile(
                    file_id=meta.id,
                    filename=meta.filename,
                    mime_type=meta.mime_type,
                    size_bytes=meta.size_bytes,
                    content=await runtime.read_output(meta.id),
                    previewed=meta.id in work.pictures.values(),
                )
            )
            went[is_preview].add(meta.id)
        except OutputDeliveryDeferred:
            went[is_preview].add(meta.id)
            await leave_out_the_rest(meta)
            _log.info("output_delivery.deferred", session_id=session_id, file_id=meta.id)
            continue
        except NoticeWithheld:
            continue
        except OutputPostingUnavailable as exc:
            _log.warning(
                "output_delivery.aborted",
                session_id=session_id,
                file_id=meta.id,
                tenant_id=str(tenant_id) if tenant_id is not None else None,
                platform=platform,
            )
            if sessions is not None:
                report_ops_event(
                    sessions,
                    OpsEvent(
                        "delivery.output_failed",
                        tenant_id,
                        reason=str(exc),
                        platform=platform,
                        session_id=session_id,
                    ),
                    logged=False,
                )
            raise
        except Exception as exc:  # named boundary: per-file failures must not kill the sweep
            _log.warning(
                "output_delivery.file_failed",
                session_id=session_id,
                file_id=meta.id,
                error=str(exc)[:300],
            )
            if sessions is not None:
                report_ops_event(
                    sessions,
                    OpsEvent(
                        "delivery.output_failed",
                        tenant_id,
                        reason="file_failed",
                        platform=platform,
                        session_id=session_id,
                    ),
                    logged=False,
                )
            continue

        await runtime.delete_output(meta.id)
        await leave_out_the_rest(meta)
        posted += 1
        _log.info(
            "output_delivery.posted",
            session_id=session_id,
            file_id=meta.id,
            filename=meta.filename,
            size_bytes=meta.size_bytes,
        )

    if isinstance(runtime, ArtifactOutputRuntime) and (left_out or waiting_past_limit):
        past_limit = SkippedFile(
            file_id=f"count:{session_id}",
            filename="",
            size_bytes=0,
            reason="count",
            left_out="work" if not waiting_past_limit else "both" if left_out else "waiting",
        )
        # Before the dismissal: files nobody was told of stay for a later reply.
        if on_skip is not None and await _tell(
            on_skip, past_limit, session_id, "output_delivery.count_notice_failed"
        ):
            await runtime.dismiss_outputs(left_out)
    return posted
