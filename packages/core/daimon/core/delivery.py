"""One claim, post, settle loop for every post Daimon makes on its own schedule.

Two sources feed it: routine results (the outbox on the routine row, unchanged) and
workflow posts (`workflow_deliveries`: Finish results, post steps, asks, notices). Each chat
adapter runs `run_poller` with one `JobPoster`, its routine poster and, where it has
one, its workflow poster. A source with no poster is left pending, the safe default for
a platform that cannot post it yet.

Delivery is at most once: claim (with a lease), post, settle. A claim whose lease ran
out is settled `skipped/interrupted` and never handed out again; a post that raised
settles too, because it may have landed.
"""

from __future__ import annotations

import asyncio
import errno
import uuid
from collections.abc import AsyncIterator, Awaitable, Callable, Sequence
from contextlib import suppress
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING, Final, Literal

import httpx
import structlog
from daimon.core.ops_events import OpsEvent, report_ops_event
from daimon.core.pg_listen import listen
from daimon.core.routine_files import (
    PREFIX,
    RoutineFile,
    RoutinePayload,
    decode_payload,
    payload_for,
)
from daimon.core.stores import workflow_deliveries
from daimon.core.stores.domain import RoutineRow
from daimon.core.stores.routines import claim_routine_deliveries, settle_routine_delivery
from daimon.core.stores.workflow_deliveries import DeliveryRow, SettledStatus
from daimon.core.stores.workflow_run_events import NewEvent, append_events, list_events
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

if TYPE_CHECKING:
    from daimon.core.owner_notices import OwnerDm

__all__ = [
    "CREATOR_ACCESS_UNAVAILABLE",
    "DELIVERY_LEASE",
    "DELIVERY_POLL_INTERVAL_S",
    "NOTE_WORDS",
    "PLATFORM_LIMITS",
    "DeliveryOutcome",
    "JobPoster",
    "NothingPosted",
    "PlatformLimits",
    "RoutinePoster",
    "WorkflowPoster",
    "failure_fields",
    "files_envelope",
    "fit",
    "job_payload",
    "not_posted",
    "note_words",
    "poll_once",
    "run_poller",
    "sent_first",
]

log = structlog.get_logger(__name__)

DELIVERY_LEASE: Final[timedelta] = timedelta(minutes=2)
DELIVERY_POLL_INTERVAL_S: Final[float] = 15.0
_DELIVERY_BATCH_SIZE: Final[int] = 20
#: How often run cards are looked at; each is edited at most every `chat_cards.EDIT_EVERY`.
RUN_CARD_INTERVAL_S: Final[float] = 3.0
FILES_FAILED: Final[str] = "File delivery failed or was interrupted; it will not be retried."
#: The note of a post whose first send failed: none of it landed, so a post step may retry.
NOT_SENT: Final[str] = "post_not_sent"
CREATOR_ACCESS_UNAVAILABLE: Final[str] = "creator_access_unavailable"

#: Skip notes that mean a rule refused the post, recorded `refused` on a workflow post.
REFUSALS: Final[frozenset[str]] = frozenset(
    {
        "protected_channel",
        "creator_cannot_post",
        "invoker_not_allowed",
        "access_policy_unreadable",
        "audience_contained",
        "audience_unreadable",
        "reach",
        "speaker_not_on_platform",
        "dm_disabled",
        "not_a_destination",
    }
)

#: Every note a workflow post settles with, in words a person can read after "did not go:".
#: `{who}` is the person the run runs as (`note_words`). A contract test holds that every
#: note a poster can return has a line here.
NOTE_WORDS: Final[dict[str, str]] = {
    "not_a_destination": "the post went to a place this workflow does not list",
    "protected_channel": "the channel does not take Daimon's posts",
    "creator_cannot_post": "{who} cannot post there",
    CREATOR_ACCESS_UNAVAILABLE: "Daimon could not check whether {who} can post there",
    "invoker_not_allowed": "{who} is no longer allowed to use Daimon in this team",
    "access_policy_unreadable": "the team's access settings could not be read",
    "audience_contained": "the channel's audience rules keep it there",
    "audience_unreadable": "the channel's audience could not be read",
    "reach": "the post would reach more places or people than allowed",
    "speaker_not_on_platform": "{who} has no linked account here",
    "dm_disabled": "direct messages are off here",
    "recipient_not_on_platform": "the person has no linked account here",
    "destination_unavailable": "the place to post is gone or out of reach",
    "destination_invalid": "the place to post is not a valid channel id",
    "restricted_source": "the workflow was made in a channel whose content stays there",
    "tenant_archived": "this team is archived",
    "unknown_emoji": "that is not an emoji Daimon can react with",
    "bot_missing_permissions": "Daimon is not allowed to post or make threads there",
    "bot_not_in_channel": "Daimon is not in that channel",
    "channel_archived": "that channel is archived",
    "bot_not_in_team": "Daimon is not in that team",
    "post_failed": "the platform did not take the message",
    "post_not_sent": "the message could not be sent, and none of it went",
    FILES_FAILED: "the message went, but its files could not be sent",
    "ask_closed": "the question was already answered or closed",
    "nothing_to_post": "there was nothing to post",
    "no_result": "there was nothing to post",
}
_WHO: Final = "the person the run runs as"


def note_words(note: str | None, *, who: str | None = None) -> str | None:
    """The words for a post's note, naming `who` where the note is about the speaker."""
    words = NOTE_WORDS.get(note or "")
    return None if words is None else words.format(who=who or _WHO)


def not_posted(note: str | None, *, who: str | None = None) -> str:
    """A sentence for a post that did not go."""
    words = note_words(note, who=who)
    return "The post did not go." if words is None else f"The post did not go: {words}."


@dataclass(frozen=True)
class PlatformLimits:
    """What one platform takes in an ask; None where it sets no limit."""

    #: Answer-form fields, choices in one pick, buttons on one ask.
    fields: int | None
    choices: int | None
    routes: int | None
    #: Characters in one free-text answer box.
    text: int


#: Read by the validator and by each adapter's ask, so a cut is never a surprise.
PLATFORM_LIMITS: Final[dict[str, PlatformLimits]] = {
    "discord": PlatformLimits(fields=5, choices=25, routes=5, text=4000),
    "slack": PlatformLimits(fields=100, choices=100, routes=25, text=3000),
    "teams": PlatformLimits(fields=None, choices=None, routes=None, text=2000),
}


def fit[T](
    items: Sequence[T], limit: int | None, *, what: str, platform: str, keep_last: bool = False
) -> list[T]:
    """`items` within `limit`, logged when some are cut. With `keep_last` (buttons, the primary
    last) the cut takes from the middle, so the primary stays."""
    if limit is None or len(items) <= limit:
        return list(items)
    log.warning("workflow_ask.cut", what=what, platform=platform, asked=len(items), limit=limit)
    return [*items[: limit - 1], items[-1]] if keep_last else list(items[:limit])


def failure_fields(err: BaseException) -> dict[str, object]:
    """What a failed post's log carries: the error and its cause (`NothingPosted` wraps one),
    with the HTTP status and platform code where the platform sent them, never message text."""
    cause = err.__cause__ or err
    response = getattr(cause, "response", None)
    status = getattr(cause, "status", None) or getattr(response, "status_code", None)
    code = getattr(cause, "code", None)
    get: object = getattr(response, "get", None)
    if code is None and callable(get):
        code = get("error")  # Slack: `ok: false` and an error word
    return {
        "error_type": type(err).__name__,
        "cause_type": type(cause).__name__,
        "http_status": status,
        "code": code,
    }


#: Routine skip notes that mean a post was attempted and failed; every other skip is deliberate.
_POST_FAILURE_NOTES: Final[frozenset[str]] = frozenset(
    {
        "post_failed",
        "Delivery was interrupted; it will not be retried.",
        "The DM could not be delivered; it will not be retried.",
        "access_policy_unreadable",
        "The server access settings could not be read.",
    }
)


class NothingPosted(Exception):
    """A post's first send failed in a way that shows none of it landed (`sent_first`)."""


_UNREACHABLE: Final = (errno.ECONNREFUSED, errno.ENETUNREACH, errno.EHOSTUNREACH)


def _unsent(err: Exception) -> bool:
    """Whether the error shows the platform took nothing: the connection never opened, or
    the platform answered with an explicit rejection (a 4xx status, Slack's `ok: false`).
    A timeout or a dropped connection may come after the platform took the post."""
    if isinstance(err, httpx.ConnectError) or getattr(err, "errno", None) in _UNREACHABLE:
        return True
    response = getattr(err, "response", None)
    status = getattr(response, "status_code", None) or getattr(err, "status", None)
    if isinstance(status, int) and 400 <= status < 500:
        return True
    get: object = getattr(response, "get", None)
    return callable(get) and get("ok") is False


async def sent_first[T](send: Awaitable[T], *, first: bool) -> T:
    """Await one send of a post; when it is the post's first, a failure that shows nothing
    was accepted is `NothingPosted`, and any other (a timeout, a 5xx) is raised as it is."""
    try:
        return await send
    except Exception as err:  # re-raised: only which failure it is changes
        if first and _unsent(err):
            raise NothingPosted(type(err).__name__) from err
        raise


@dataclass(frozen=True)
class DeliveryOutcome:
    status: Literal["delivered", "skipped"]
    #: A `SkipReason`, or `dm_fallback:<reason>` for a result delivered to the
    #: creator by direct message instead of the destination.
    note: str | None = None
    #: A workflow post's landing: `channel`, `thread`, `message`, `link`, and `opened` when
    #: the post opened (or found by title) the thread it went to.
    placed: dict[str, str | bool | None] | None = None
    #: The error class of a post that was tried and failed, such as a fallback DM.
    failed: str | None = None
    #: What a workflow post that went left out, in words for the run's ledger (`_settle`).
    warnings: tuple[str, ...] = ()


@dataclass(frozen=True)
class Claim:
    """One claimed post: a routine's pending result, or a queued workflow post."""

    routine: RoutineRow | None = None
    workflow: DeliveryRow | None = None

    @property
    def payload(self) -> RoutinePayload:
        if self.routine is not None:
            return decode_payload(payload_for(self.routine))
        assert self.workflow is not None
        return job_payload(self.workflow)

    @property
    def log_fields(self) -> dict[str, str]:
        if self.routine is not None:
            return {"tenant_id": str(self.routine.tenant_id), "routine_id": str(self.routine.id)}
        assert self.workflow is not None
        return {"delivery_id": str(self.workflow.id), "workflow_id": str(self.workflow.workflow_id)}

    @property
    def event_prefix(self) -> str:
        return "routine" if self.routine is not None else "workflow"

    @property
    def routine_result(self) -> bool:
        """A routine's result: its failures page as a routine's."""
        return self.routine is not None


def job_payload(row: DeliveryRow) -> RoutinePayload:
    """A workflow post's text and file refs. Refs that do not parse are dropped."""
    files: list[RoutineFile] = []
    raw_files: list[object] = row.payload.get("files") or []
    for raw in raw_files:
        try:
            files.append(RoutineFile.model_validate(raw))
        except ValueError:
            log.warning("workflow.delivery_file_unreadable", delivery_id=str(row.id))
    return RoutinePayload(text=str(row.payload.get("text") or ""), files=files[:10])


def files_envelope(files: Sequence[RoutineFile]) -> str:
    """The file-only envelope `deliver_routine_files` reads for a workflow post's files."""
    return PREFIX + RoutinePayload(text="", files=list(files)).model_dump_json()


#: The adapter hook for a routine: post `row`'s result (or refuse) and say what happened.
#: `fire.delivery.routine_poster` builds it over the platform's `Poster` of `DeliveryJob`s.
RoutinePoster = Callable[[RoutineRow], Awaitable[DeliveryOutcome]]
#: The adapter hook for a workflow post (`daimon.core.workflows.delivery` clears it).
WorkflowPoster = Callable[[DeliveryRow], Awaitable[DeliveryOutcome]]


@dataclass(frozen=True)
class JobPoster:
    """An adapter's posters for both sources. Without `workflow`, workflow posts stay pending."""

    routine: RoutinePoster
    workflow: WorkflowPoster | None = None
    #: One round of editing chat-started runs' cards (`workflows.chat_cards.follower`).
    run_cards: Callable[[], Awaitable[int]] | None = None

    async def post_job(self, job: Claim) -> DeliveryOutcome:
        if job.routine is not None:
            return await self.routine(job.routine)
        assert job.workflow is not None and self.workflow is not None
        return await self.workflow(job.workflow)


def _settled_status(outcome: DeliveryOutcome) -> SettledStatus:
    if outcome.status == "delivered":
        return "sent"
    if outcome.note in REFUSALS:
        return "refused"
    if outcome.note in ("post_failed", FILES_FAILED, NOT_SENT, CREATOR_ACCESS_UNAVAILABLE):
        return "failed"
    return "skipped"


async def _settle(
    session: AsyncSession, job: Claim, *, owner: str, outcome: DeliveryOutcome, now: datetime
) -> bool:
    if job.routine is not None:
        return await settle_routine_delivery(
            session, job.routine.id, owner=owner, status=outcome.status, note=outcome.note, now=now
        )
    assert job.workflow is not None
    status = _settled_status(outcome)
    settled = await workflow_deliveries.settle_delivery(
        session,
        job.workflow.id,
        owner=owner,
        status=status,
        now=now,
        note=outcome.note,
        placed=outcome.placed if status == "sent" else None,
    )
    if settled is not None and settled.run_id is not None:
        kind = {"sent": "sent", "refused": "refused"}.get(status, "skipped")
        await append_events(
            session,
            run_id=settled.run_id,
            events=[
                NewEvent(
                    f"delivery.{kind}",
                    None,
                    {
                        "delivery_id": str(settled.id),
                        "kind": settled.kind,
                        "status": status,
                        "note": outcome.note,
                        "link": (settled.placed or {}).get("link"),
                    },
                )
            ],
            actor="delivery",
            at=now,
        )
    if settled is not None and settled.run_id is not None and outcome.warnings:
        step = settled.payload.get("step")
        key = step if isinstance(step, str) else None
        # A post's `also` direct messages and a retry cut the same files: say so once. Read
        # under the run lock the append above holds, so another process settling a sibling
        # row reads this one's warning only once it commits.
        said = {
            (e.step_key, e.data.get("message"))
            for e in await list_events(session, settled.run_id, types=["step.warning"])
        }
        await append_events(
            session,
            run_id=settled.run_id,
            events=[
                NewEvent("step.warning", key, {"warning": "post_cut", "message": w})
                for w in dict.fromkeys(outcome.warnings)
                if (key, w) not in said
            ],
            actor="delivery",
            at=now,
        )
    if settled is not None and settled.kind in ("ask", "finish") and status != "sent":
        # Lazy: the asks module reaches this one through the routine delivery rules.
        from daimon.core.workflows.asks import tell_owner_undelivered

        await tell_owner_undelivered(session, settled, outcome.note, now=now)
    return settled is not None


async def poll_once(
    sessionmaker: async_sessionmaker[AsyncSession],
    *,
    platform: str,
    post: JobPoster,
    now: datetime | None = None,
    owner: str | None = None,
    clock: Callable[[], datetime] | None = None,
) -> int:
    """Claim due posts for `platform` from both sources, post each, settle. Returns how many."""
    lease_owner = owner or f"{platform}:{uuid.uuid4()}"

    async def claim_jobs() -> AsyncIterator[Claim]:
        # Give each source its own budget, with routine results first.
        sources = ("routine", "workflow") if post.workflow is not None else ("routine",)
        for source in sources:
            for _ in range(_DELIVERY_BATCH_SIZE):
                async with sessionmaker() as session, session.begin():
                    claim_time = clock() if clock is not None else now or datetime.now(UTC)
                    if source == "routine":
                        routines = await claim_routine_deliveries(
                            session,
                            platform=platform,
                            owner=lease_owner,
                            now=claim_time,
                            lease=DELIVERY_LEASE,
                            limit=1,
                        )
                        job = Claim(routine=routines[0]) if routines else None
                    else:
                        workflows = await workflow_deliveries.claim_deliveries(
                            session,
                            platform=platform,
                            owner=lease_owner,
                            now=claim_time,
                            lease=DELIVERY_LEASE,
                            limit=1,
                        )
                        job = Claim(workflow=workflows[0]) if workflows else None
                if job is None:
                    break
                yield job

    count = 0
    async for job in claim_jobs():
        count += 1
        payload = job.payload
        raised = False
        if not (payload.text.strip() or payload.files):
            outcome = DeliveryOutcome(status="skipped", note="no_result")
        else:
            try:
                outcome = await post.post_job(job)
            except Exception as err:
                # Named boundary: the poster is adapter code talking to a chat API.
                # Settling (not back to pending) keeps delivery at most once: a
                # failure may have landed after the post.
                raised = True
                log.warning(
                    f"{job.event_prefix}.delivery_failed",
                    **job.log_fields,
                    **failure_fields(err),
                    status="post_failed",
                )
                if job.routine_result:
                    _report_routine_failed(sessionmaker, job, platform, type(err).__name__)
                # A workflow post's failure here is its message's own (`files_after_post`
                # settles a later file's), so it is not a files failure.
                files = job.routine_result and payload.files
                note = FILES_FAILED if files else "post_failed"
                if isinstance(err, NothingPosted):
                    note = NOT_SENT
                outcome = DeliveryOutcome(status="skipped", note=note)
        async with sessionmaker() as session, session.begin():
            settled = await _settle(
                session,
                job,
                owner=lease_owner,
                outcome=outcome,
                now=datetime.now(UTC) if clock is None else clock(),
            )
        log.info(
            f"{job.event_prefix}.delivery_settled",
            **job.log_fields,
            status=outcome.status,
            note=outcome.note,
            settled=settled,
        )
        if job.routine_result and outcome.status == "skipped" and not raised:
            _log_routine_skip(sessionmaker, job, platform, outcome)
    return count


def _log_routine_skip(
    sm: async_sessionmaker[AsyncSession], job: Claim, platform: str, outcome: DeliveryOutcome
) -> None:
    # Real post failures page; deliberate skips (policy, archive, ...) only log.
    if outcome.note == "no_result":
        return
    failed = outcome.failed is not None or outcome.note in _POST_FAILURE_NOTES
    (log.warning if failed else log.info)(
        "routine.delivery_failed" if failed else "routine.delivery_skipped",
        **job.log_fields,
        status="skipped",
        note=outcome.note,
    )
    if failed:
        _report_routine_failed(sm, job, platform, outcome.failed or "post_failed")


def _report_routine_failed(
    sm: async_sessionmaker[AsyncSession], job: Claim, platform: str, reason: str
) -> None:
    routine = job.routine
    assert routine is not None
    event = OpsEvent(
        "routine.delivery_failed",
        routine.tenant_id,
        reason=reason,
        routine_id=routine.id,
        agent_id=routine.agent_id,
        platform=platform,
    )
    report_ops_event(sm, event, logged=False)


async def run_poller(
    sessionmaker: async_sessionmaker[AsyncSession],
    *,
    platform: str,
    post: JobPoster,
    should_stop: Callable[[], bool],
    interval_s: float = DELIVERY_POLL_INTERVAL_S,
    owner_dm: OwnerDm | None = None,
) -> None:
    """Poll until `should_stop`: at once when a workflow post is queued (NOTIFY) or a round
    was full, else every `interval_s`; run cards on their own beat.
    With `owner_dm`, also send the failure notices waiting for this platform's routine owners."""
    from daimon.core.owner_notices import poll_owner_notices_once  # a cycle at import time

    owner = f"{platform}:{uuid.uuid4()}"
    cards = (
        None
        if post.run_cards is None
        else asyncio.create_task(_follow(post.run_cards, platform, should_stop))
    )
    queued = asyncio.Event()
    listener = (
        None
        if post.workflow is None
        else asyncio.create_task(listen(sessionmaker, {workflow_deliveries.POSTS_CHANNEL: queued}))
    )
    try:
        while not should_stop():
            queued.clear()
            try:
                posted = await poll_once(sessionmaker, platform=platform, post=post, owner=owner)
                if owner_dm is not None:
                    await poll_owner_notices_once(sessionmaker, platform=platform, send=owner_dm)
            except Exception:
                log.exception("routine.delivery_poll_failed", platform=platform)
                posted = 0
            if posted < _DELIVERY_BATCH_SIZE:
                with suppress(TimeoutError):
                    await asyncio.wait_for(queued.wait(), interval_s)
    finally:
        running = [task for task in (cards, listener) if task is not None]
        for task in running:
            task.cancel()
        # Their queries must let go of the connections before shutdown closes the engine.
        await asyncio.gather(*running, return_exceptions=True)


async def _follow(
    once: Callable[[], Awaitable[int]], platform: str, should_stop: Callable[[], bool]
) -> None:
    while not should_stop():
        try:
            await once()
        except Exception:
            log.exception("workflow.run_cards_failed", platform=platform)
            task = asyncio.current_task()
            if task is not None and task.cancelling():
                return  # the error came while this was being stopped, and took the cancel's place
        await asyncio.sleep(RUN_CARD_INTERVAL_S)
