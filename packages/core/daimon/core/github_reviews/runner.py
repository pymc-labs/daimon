"""Run the asks: check the person, reserve the money, drive a worker, post the result.

One scheduler process runs them, a task per ask, so a long review holds nothing else back.
Saved background agent runs are reattached after a restart.
A plain model result is saved with its cost, so a restart finishes publication without
another model call.
Finished publication payloads are kept until GitHub accepts them or their delivery window ends."""

from __future__ import annotations

import asyncio
import uuid
from collections.abc import Awaitable, Callable, Mapping, Sequence
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from functools import partial
from typing import Final, cast

import httpx
import structlog
from daimon.core.config import Settings
from daimon.core.github_rate_limit import GitHubRateLimitError
from daimon.core.github_reviews import prompts, publish
from daimon.core.github_reviews.access import reviews_on
from daimon.core.github_reviews.client import (
    LineRefused,
    PullRequest,
    RepoClient,
    RepoFile,
    RepoTooLarge,
    pack,
    passing,
)
from daimon.core.github_reviews.diffs import diff_lines
from daimon.core.github_reviews.findings import (
    Finding,
    Review,
    read_review,
    unread,
)
from daimon.core.github_reviews.workers import (
    Answer,
    CancellationUnconfirmed,
    NotStarted,
    Order,
    Outcome,
    Worker,
)
from daimon.core.stores import github_asks as store
from daimon.core.stores.github_asks import GithubAskRow, RunCost, State
from mux.errors import ProviderError
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

log = structlog.get_logger(__name__)

HOUSE_RULES: Final = ("AGENTS.md", "CLAUDE.md", "CONTRIBUTING.md")
_RETRY_FOR: Final = timedelta(hours=1)
_QUEUED_MAX_AGE: Final = timedelta(hours=24)
_WAITING: Final = "Waiting for a free place to run. It starts by itself."
_MIN_USD: Final = Decimal("0.10")
_DIFF_MAX, _FILES_MAX, _FILE_MAX = 400_000, 600_000, 120_000


class _LostLease(Exception):
    """The ask was taken by recovery while its worker was ending."""


class _UnknownProviderRead(Exception):
    """The saved run may have completed; a later owner must read it again."""


class _Blocked(Exception):
    """A block arrived before publication could read GitHub again."""


class _MovingHead(Exception):
    """The pull request changed on every attempt to collect one commit."""


@dataclass(frozen=True)
class _Material:
    """What the worker gets, for one commit."""

    pr: PullRequest
    diff: str
    discussion: str
    rules: str
    texts: str
    """The changed files, for a worker that gets no archive."""
    archive: bytes | None
    changed_paths: tuple[str, ...]
    unavailable: tuple[str, ...]

    @property
    def trusted(self) -> bool:
        """Whether the worker may hold and run the code."""
        return self.archive is not None

    def changed(self) -> list[str]:
        """Every changed file GitHub listed, including files with no diff lines."""
        return list(self.changed_paths)

    @property
    def places(self) -> str:
        if self.trusted:
            return prompts.PLACES.format(sha=self.pr.head_sha)
        return prompts.INLINE.format(
            diff=self.diff[:_DIFF_MAX],
            files=self.texts,
            rules=self.rules,
            discussion=self.discussion[:60_000],
            sha=self.pr.head_sha,
        )

    @property
    def check(self) -> str:
        return prompts.RUN if self.trusted else prompts.READ


@dataclass(frozen=True)
class _Delivery:
    kind: str
    payload: dict[str, object]
    state: State
    findings: Sequence[Mapping[str, object]] | None = None


def _resuming(ask: GithubAskRow) -> bool:
    return (
        ask.run_id is not None
        or ask.plain_result is not None
        or ask.note
        in ("the process running it went away", "stopped", "already_running", "month_spent")
    )


@dataclass
class ReviewRunner:
    sm: async_sessionmaker[AsyncSession]
    settings: Settings
    http: httpx.AsyncClient
    worker: Worker
    clock: Callable[[], datetime] = lambda: datetime.now(UTC)
    heartbeat_s: float = 5.0
    waits_s: Sequence[float] = (1, 4, 15, 40, 120, 300)
    owner: uuid.UUID = field(default_factory=uuid.uuid4)
    tasks: dict[uuid.UUID, asyncio.Task[None]] = field(
        default_factory=dict[uuid.UUID, asyncio.Task[None]]
    )
    _cleanup_tasks: dict[uuid.UUID, asyncio.Task[None]] = field(
        default_factory=dict[uuid.UUID, asyncio.Task[None]]
    )
    closing: bool = False
    _running: dict[uuid.UUID, asyncio.Event] = field(default_factory=dict[uuid.UUID, asyncio.Event])
    """The asks this process works on, each with what stops it."""
    _claim_locks: dict[uuid.UUID, asyncio.Lock] = field(
        default_factory=dict[uuid.UUID, asyncio.Lock]
    )
    """Serialize this process's heartbeat and delivery claim for a running ask."""
    _spending: set[uuid.UUID] = field(default_factory=set[uuid.UUID])
    """Asks with a model run whose cost is not saved yet."""
    _clients: dict[tuple[int, str], RepoClient] = field(
        default_factory=dict[tuple[int, str], RepoClient]
    )

    def _client(self, ask: GithubAskRow) -> RepoClient:
        """One for each repository, so its token serves every ask there."""
        key = ask.installation_id, ask.repo_full_name
        if key not in self._clients:
            self._clients[key] = RepoClient(
                self.http,
                self.settings.github_app,
                installation_id=ask.installation_id,
                repo_full_name=ask.repo_full_name,
                waits_s=self.waits_s,
            )
        return self._clients[key]

    async def sweep(self) -> None:
        """End lost asks and start waiting ones. Returns without waiting for them."""
        if self.closing:
            return
        self.tasks = {key: task for key, task in self.tasks.items() if not task.done()}
        self._cleanup_tasks = {
            key: task for key, task in self._cleanup_tasks.items() if not task.done()
        }
        async with self.sm.begin() as db:
            lost = await store.take_lost(db, now=self.clock())
            waiting = await store.queued(db, limit=50)
            delivering = await store.deliveries(db, limit=50)
            cleanup = await store.pending_cleanup(db, limit=50)
        for ask in delivering:
            if ask.id not in self.tasks:
                self.tasks[ask.id] = asyncio.create_task(self._quietly(ask, self._deliver(ask)))
        for ask in lost:
            log.warning("github_reviews.lost", ask_id=str(ask.id))
            if ask.id not in self.tasks:
                self.tasks[ask.id] = asyncio.create_task(self._guarded(ask))
        for ask in cleanup:
            if ask.id not in self._cleanup_tasks:
                self._cleanup_tasks[ask.id] = asyncio.create_task(
                    self._quietly(ask, self._cleanup(ask))
                )
        full = len(self._running) >= self.settings.github_reviews.max_running
        for ask in waiting:
            if ask.id not in self.tasks and (ask.kind == "stop" or _resuming(ask) or not full):
                self.tasks[ask.id] = asyncio.create_task(self._guarded(ask))

    async def wait(self) -> None:
        """Until every ask that started has ended."""
        await asyncio.gather(
            *self.tasks.values(), *self._cleanup_tasks.values(), return_exceptions=True
        )

    async def close(self) -> None:
        self.closing = True
        for task in (*self.tasks.values(), *self._cleanup_tasks.values()):
            task.cancel()
        await asyncio.gather(
            *self.tasks.values(), *self._cleanup_tasks.values(), return_exceptions=True
        )
        self.tasks.clear()
        self._cleanup_tasks.clear()

    async def _quietly(self, ask: GithubAskRow, step: Awaitable[object]) -> None:
        """A step the ask does not need must not end it."""
        try:
            await step
        except Exception as error:
            log.warning(
                "github_reviews.step_failed", ask_id=str(ask.id), error=type(error).__name__
            )

    async def _cleanup(self, ask: GithubAskRow) -> None:
        if ask.environment_id is None:
            return
        if ask.run_id is not None and ask.cost_estimated:
            measured = await self.worker.completed_cost(
                ask.run_id, "review" if ask.kind == "review" else "answer"
            )
            if measured is not None:
                async with self.sm.begin() as db:
                    settled = await store.record_run(
                        db,
                        ask.id,
                        tenant_id=ask.tenant_id,
                        owner=None,
                        run=measured,
                        markup=self.settings.billing.markup,
                        cleanup_environment_id=ask.environment_id,
                    )
                if not settled:
                    return
        if await self.worker.clear(ask.environment_id, ask.run_id):
            async with self.sm.begin() as db:
                await store.cleaned(
                    db, ask.id, environment_id=ask.environment_id, run_id=ask.run_id
                )

    async def _save_and_deliver(
        self,
        ask: GithubAskRow,
        *,
        kind: str,
        payload: dict[str, object],
        result_state: State,
        findings: Sequence[Mapping[str, object]] | None = None,
    ) -> None:
        async with self.sm.begin() as db:
            saved = await store.save_delivery(
                db,
                ask.id,
                owner=self.owner,
                kind=kind,
                payload=payload,
                result_state=result_state,
                now=self.clock(),
                findings=[dict(finding) for finding in findings] if findings is not None else None,
            )
        if saved:
            await self._quietly(ask, self._deliver(ask))

    async def _deliver(self, ask: GithubAskRow) -> None:
        """Lease the saved post, make one GitHub attempt, then settle separately."""
        lock = self._claim_locks.get(ask.id)
        if lock is None:
            async with self.sm.begin() as db:
                saved = await store.claim_delivery(db, ask.id, owner=self.owner, now=self.clock())
        else:
            async with lock, self.sm.begin() as db:
                saved = await store.claim_delivery(db, ask.id, owner=self.owner, now=self.clock())
        if saved is None or saved.delivery_payload is None:
            return
        if saved.delivery_expires_at is not None and self.clock() >= saved.delivery_expires_at:
            async with self.sm.begin() as db:
                await store.finish(
                    db,
                    ask.id,
                    state="failed",
                    now=self.clock(),
                    note="GitHub did not accept the saved result within 24 hours",
                    owner=self.owner,
                    delivering=True,
                )
            return
        posting = asyncio.current_task()

        async def keep_delivery() -> None:
            while True:
                await asyncio.sleep(min(self.heartbeat_s, store.LEASE.total_seconds() / 3))
                try:
                    async with self.sm.begin() as db:
                        owned = await store.renew_delivery(
                            db, ask.id, owner=self.owner, now=self.clock()
                        )
                except Exception:
                    owned = False
                if not owned:
                    if posting is not None:
                        posting.cancel()
                    return

        keeper = asyncio.create_task(keep_delivery())
        try:
            url = await self._resolve(
                saved, self._client(saved), asyncio.Event(), resume=False, saved_delivery=saved
            )
        except httpx.HTTPStatusError as error:
            if passing(error):
                async with self.sm.begin() as db:
                    await store.release_delivery(db, ask.id, owner=self.owner)
                raise
            async with self.sm.begin() as db:
                await store.finish(
                    db,
                    ask.id,
                    state="failed",
                    now=self.clock(),
                    note="GitHub refused the saved result",
                    owner=self.owner,
                    delivering=True,
                )
            return
        except BaseException:
            async with self.sm.begin() as db:
                await store.release_delivery(db, ask.id, owner=self.owner)
            raise
        finally:
            keeper.cancel()
            await asyncio.gather(keeper, return_exceptions=True)
        if url is None:
            return
        async with self.sm() as db:
            current = await store.get(db, ask.id)
        state = current.delivery_result_state if current is not None else None
        if state not in ("done", "failed", "stopped", "over_budget", "timed_out", "refused"):
            raise ValueError("bad saved result state")
        async with self.sm.begin() as db:
            await store.finish(
                db,
                ask.id,
                state=state,
                now=self.clock(),
                result_url=url,
                owner=self.owner,
                delivering=True,
            )
        if current is not None and current.delivery_kind == "review":
            sha = saved.head_sha[:8] if saved.head_sha else ""
            await self._quietly(ask, self._say(ask, f"Done: [the review of `{sha}`]({url})."))

    async def _post_saved(self, saved: GithubAskRow) -> str:
        """One external delivery attempt, using only the payload saved before posting."""
        client = self._client(saved)
        payload = saved.delivery_payload
        if payload is None:
            raise ValueError("missing saved delivery")
        mark = publish.mark(saved.id)

        async def ensure_owned() -> None:
            async with self.sm() as db:
                if not await store.owns_delivery(db, saved.id, owner=self.owner, now=self.clock()):
                    raise _LostLease
            reason = await self._block_reason(saved, asyncio.Event())
            if reason == "silent" or (
                reason == "stopped" and saved.delivery_result_state != "stopped"
            ):
                raise _LostLease

        def post_step(step: str) -> None:
            logger = log.warning if step in ("c", "d") else log.info
            logger("github_reviews.post_text", ask_id=str(saved.id), step=step)

        def checked_body(body: str, *, raw: int, hidden: bool) -> str:
            if publish.safe_rendered(body, expected_raw=raw):
                return body
            log.warning("github_reviews.saved_text_unsafe", ask_id=str(saved.id))
            return publish.finish_text("", "\n\n" + mark if hidden else "", fixed_only=True)

        def checked_review(value: dict[str, object]) -> dict[str, object]:
            body = value.get("body")
            comments = value.get("comments")
            if not isinstance(body, str) or not isinstance(comments, list):
                raise ValueError("bad saved review text")
            expected = payload.get("expected_raw", 1)
            if not isinstance(expected, int):
                raise ValueError("bad saved review allowance")
            safe_comments: list[dict[str, object]] = []
            for candidate in cast(list[object], comments):
                if not isinstance(candidate, dict):
                    raise ValueError("bad saved line comment")
                item = cast(dict[str, object], candidate)
                comment_body = item.get("body")
                if not isinstance(comment_body, str):
                    raise ValueError("bad saved line comment")
                safe_comments.append(
                    {**item, "body": checked_body(comment_body, raw=0, hidden=False)}
                )
            return {
                **value,
                "body": checked_body(body, raw=expected, hidden=True),
                "comments": safe_comments,
            }

        if saved.delivery_kind == "review":
            primary, fallback = payload["primary"], payload["fallback"]
            if not isinstance(primary, dict) or not isinstance(fallback, dict):
                raise ValueError("bad saved review")
            steps = payload.get("safety_steps", {"primary": "a", "fallback": "a"})
            if not isinstance(steps, dict):
                raise ValueError("missing saved safety steps")
            saved_steps = cast(Mapping[str, object], steps)
            primary_step = saved_steps.get("primary")
            fallback_step = saved_steps.get("fallback")
            if not isinstance(primary_step, str) or not isinstance(fallback_step, str):
                raise ValueError("bad saved safety steps")
            try:
                post_step(primary_step)
                return await client.post_review(
                    saved.pr_number,
                    checked_review(cast(dict[str, object], primary)),
                    mark=mark,
                    before_send=ensure_owned,
                )
            except LineRefused:
                try:
                    post_step(fallback_step)
                    return await client.post_review(
                        saved.pr_number,
                        checked_review(cast(dict[str, object], fallback)),
                        mark=mark,
                        before_send=ensure_owned,
                    )
                except httpx.HTTPStatusError as error:
                    if error.response.status_code != 422:
                        raise
            except httpx.HTTPStatusError as error:
                if error.response.status_code != 422:
                    raise
            unanchored = checked_review(cast(dict[str, object], fallback))
            unanchored.pop("commit_id", None)
            post_step(fallback_step)
            return await client.post_review(
                saved.pr_number, unanchored, mark=mark, before_send=ensure_owned
            )
        if saved.delivery_kind == "answer":
            body = payload["body"]
            if not isinstance(body, str):
                raise ValueError("bad saved answer")
            body = checked_body(body, raw=1, hidden=True)
            post_step(str(payload.get("safety_step", "a")))
            if saved.reply_to is not None:
                url = await client.reply(
                    saved.pr_number, saved.reply_to, body, mark=mark, before_send=ensure_owned
                )
                if saved.status_comment_id is not None:
                    await self._quietly(saved, client.delete_comment(saved.status_comment_id))
                return url
            if saved.status_comment_id is not None:
                try:
                    return await client.edit_comment(
                        saved.status_comment_id, body, retry=False, before_send=ensure_owned
                    )
                except httpx.HTTPStatusError as error:
                    if error.response.status_code != 404:
                        raise
            return await client.answer(saved.pr_number, body, mark=mark, before_send=ensure_owned)
        if saved.delivery_kind == "notice":
            body = payload["body"]
            if not isinstance(body, str):
                raise ValueError("bad saved notice")
            counts: dict[str, int] = {}
            text = publish.finish_text(
                body, "" if saved.status_comment_id is not None else "\n\n" + mark, counts=counts
            )
            text = checked_body(
                text,
                raw=0 if saved.status_comment_id is not None else 1,
                hidden=saved.status_comment_id is None,
            )
            post_step(_safety_step(counts))
            if saved.status_comment_id is not None:
                try:
                    return await client.edit_comment(
                        saved.status_comment_id, text, retry=False, before_send=ensure_owned
                    )
                except httpx.HTTPStatusError as error:
                    if error.response.status_code != 404:
                        raise
                    counts.clear()
                    text = checked_body(
                        publish.finish_text(body, "\n\n" + mark, counts=counts),
                        raw=1,
                        hidden=True,
                    )
                    post_step(_safety_step(counts))
            return await client.answer(saved.pr_number, text, mark=mark, before_send=ensure_owned)
        raise ValueError("bad saved delivery kind")

    async def _finish(
        self, ask: GithubAskRow, state: State, *, note: str | None = None, url: str | None = None
    ) -> None:
        async with self.sm.begin() as db:
            await store.finish(
                db,
                ask.id,
                state=state,
                now=self.clock(),
                note=note,
                result_url=url,
                owner=self.owner if ask.state == "running" else None,
            )
            ended = await store.get(db, ask.id)
        if ended is not None:
            log.info(
                "github_reviews.finished",
                ask_id=str(ask.id),
                kind=ask.kind,
                repo=ask.repo_full_name,
                pr=ask.pr_number,
                asker=ask.asker_login,
                state=state,
                cost_usd=str(ended.cost_usd),
            )

    async def _guarded(self, ask: GithubAskRow) -> None:
        try:
            await self._take(ask)
        except _LostLease:
            return
        except asyncio.CancelledError:
            if self.closing:
                await self._resolve(
                    ask, self._client(ask), asyncio.Event(), resume=False, shutdown=True
                )
            else:
                log.warning("github_reviews.interrupted", ask_id=str(ask.id))
            raise
        except Exception:
            log.exception("github_reviews.failed", ask_id=str(ask.id))
        finally:
            self._running.pop(ask.id, None)
            self._spending.discard(ask.id)

    async def _take(self, ask: GithubAskRow) -> None:
        if _resuming(ask):
            async with self.sm.begin() as db:
                resumed = await store.claim_resume(db, ask.id, owner=self.owner, now=self.clock())
            if resumed is None:
                return
            async with self.sm() as db:
                enabled = await reviews_on(db, self.settings, ask.tenant_id)
            stop = asyncio.Event()
            if not self.settings.github_reviews.takes(resumed.repo_full_name):
                stop.set()
            if not enabled or resumed.stop_requested:
                stop.set()
            return await self._drive(resumed, self._client(resumed), stop, resume=True)
        async with self.sm() as db:
            enabled = await reviews_on(db, self.settings, ask.tenant_id)
        if not self.settings.github_reviews.takes(ask.repo_full_name):
            return await self._ignore_stale(ask, "repository is not allowed")
        if not enabled and ask.kind != "stop":
            return await self._finish(ask, "ignored", note="reviews are off")
        if self.clock() - ask.created_at > _QUEUED_MAX_AGE:
            return await self._ignore_stale(ask, "ask expired in the queue")
        client = self._client(ask)
        # Asked of GitHub each time: the right to push may be gone since the comment.
        try:
            can_push = await client.can_push(user_id=ask.asker_id, login=ask.asker_login)
        except httpx.HTTPStatusError as error:
            if passing(error):
                raise
            return await self._finish(ask, "failed", note="GitHub refused the push check")
        if not can_push:
            return await self._finish(ask, "ignored", note="cannot push to the repository")
        await self._quietly(ask, client.react(ask.comment_path))
        if ask.kind == "stop":
            async with self.sm.begin() as db:
                await store.request_stop(db, repo_id=ask.repo_id, pr_number=ask.pr_number)
            return await self._finish(ask, "done")
        if self.closing:
            return
        limits = self.settings.github_reviews
        async with self.sm.begin() as db:
            claimed = await store.claim(
                db,
                ask.id,
                owner=self.owner,
                now=self.clock(),
                max_usd=limits.max_usd,
                monthly_usd=limits.monthly_usd,
                max_running=limits.max_running,
            )
        if claimed is None:
            return
        await self._drive(claimed, client, asyncio.Event(), resume=False)

    async def _ignore_stale(self, ask: GithubAskRow, note: str) -> None:
        state: State = "ignored"
        async with self.sm() as db:
            current = await store.get(db, ask.id)
        if current is not None and current.status_comment_id is not None:
            try:
                await self._client(ask).delete_comment(current.status_comment_id)
            except httpx.HTTPStatusError as error:
                if error.response.status_code != 404 and not passing(error):
                    state = "failed"
            except (httpx.TransportError, GitHubRateLimitError):
                pass  # The waiting comment is best-effort; the ask still ends.
        await self._finish(ask, state, note=note)

    async def _block_reason(self, ask: GithubAskRow, stop: asyncio.Event) -> str | None:
        async with self.sm() as db:
            current = await store.get(db, ask.id)
            if current is None:
                raise _LostLease
            enabled = await reviews_on(db, self.settings, current.tenant_id)
        if not enabled or not self.settings.github_reviews.takes(current.repo_full_name):
            return "silent"
        return "stopped" if current.stop_requested or stop.is_set() else None

    async def _resolve(
        self,
        ask: GithubAskRow,
        client: RepoClient,
        stop: asyncio.Event,
        *,
        resume: bool,
        saved_delivery: GithubAskRow | None = None,
        shutdown: bool = False,
    ) -> str | None:
        """One leased decision for first work, resume, lost work and errors.

        Blocked asks settle and leave no postable result; a person's stop alone gets a notice.
        A paid result stays saved until delivery, even when publication preparation fails.
        An unknown read is retried; only confirmed unfinished work can time out.
        The surrounding drive keeps this ask's lease until the decision is saved.
        """

        async def settle_block(reason: str) -> None:
            stop.set()
            async with self.sm() as db:
                current = await store.get(db, ask.id)
            if current is None:
                raise _LostLease
            if current.run_id is not None and current.environment_id is not None:
                try:
                    await self._run(
                        Order(
                            ask.id,
                            ask.tenant_id,
                            "review" if ask.kind == "review" else "answer",
                            None,
                            None,
                            await self._left(current),
                            (current.started_at or self.clock())
                            + timedelta(minutes=self.settings.github_reviews.max_minutes),
                            stop,
                        )
                    )
                except (_UnknownProviderRead, CancellationUnconfirmed):
                    if self.clock() < (
                        (current.started_at or self.clock())
                        + timedelta(minutes=self.settings.github_reviews.max_minutes)
                        + store.LEASE
                    ):
                        async with self.sm.begin() as db:
                            await store.put_back(db, ask.id, owner=self.owner, keep_run=True)
                        return
                    async with self.sm.begin() as db:
                        if not await store.has_recorded_run(db, ask.id, current.run_id):
                            await store.charge_reserve(
                                db, ask.id, owner=self.owner, markup=self.settings.billing.markup
                            )
                except _LostLease:
                    raise
                except Exception:
                    async with self.sm.begin() as db:
                        if not await store.has_recorded_run(db, ask.id, current.run_id):
                            await store.charge_reserve(
                                db,
                                ask.id,
                                owner=self.owner,
                                markup=self.settings.billing.markup,
                            )
            elif current.run_context and current.run_context.get("create_sent") is True:
                async with self.sm.begin() as db:
                    await store.charge_reserve(
                        db, ask.id, owner=self.owner, markup=self.settings.billing.markup
                    )
            if reason == "stopped":
                await self._save_and_deliver(
                    ask,
                    kind="notice",
                    payload={
                        "body": "Stopped before it started."
                        if ask.note == "stopped"
                        else "Stopped."
                    },
                    result_state="stopped",
                )
            else:
                await self._finish(ask, "stopped", note="reviews unavailable")

        if shutdown:
            reason = await self._block_reason(ask, stop)
            if reason is not None:
                await settle_block(reason)
                return None
            async with self.sm.begin() as db:
                current = await store.get(db, ask.id)
                if current is None or current.state != "running":
                    return None
                if (
                    current.run_id is None
                    and current.plain_result is None
                    and current.run_context is not None
                    and current.run_context.get("create_sent") is True
                ):
                    await store.charge_reserve(
                        db, ask.id, owner=self.owner, markup=self.settings.billing.markup
                    )
                    await store.save_delivery(
                        db,
                        ask.id,
                        owner=self.owner,
                        kind="notice",
                        payload={"body": _failed(ask)},
                        result_state="failed",
                        now=self.clock(),
                    )
                else:
                    await store.put_back(db, ask.id, owner=self.owner, keep_run=True)
            return None

        if saved_delivery is not None:
            reason = await self._block_reason(ask, stop)
            if reason == "silent":
                async with self.sm.begin() as db:
                    await store.finish(
                        db,
                        ask.id,
                        state="stopped",
                        now=self.clock(),
                        owner=self.owner,
                        delivering=True,
                        drop_delivery=True,
                    )
                return None
            if reason == "stopped" and saved_delivery.delivery_result_state != "stopped":
                async with self.sm.begin() as db:
                    saved_delivery = await store.stop_delivery(db, ask.id, owner=self.owner)
                if saved_delivery is None:
                    raise _LostLease
            return await self._post_saved(saved_delivery)

        reason = await self._block_reason(ask, stop)
        if reason is not None:
            await settle_block(reason)
            return
        try:
            if ask.note in ("already_running", "month_spent"):
                text = (
                    "I am already reviewing this pull request. Ask again when that is done."
                    if ask.note == "already_running"
                    else f"I did not start: GitHub reviews reached this month's limit of "
                    f"${self.settings.github_reviews.monthly_usd:f}. It starts again on the 1st."
                )
                delivery = _Delivery("notice", {"body": text}, "refused")
            elif (
                ask.note == "the process running it went away"
                and ask.run_id is None
                and ask.plain_result is None
            ):
                if ask.run_context and ask.run_context.get("create_sent") is True:
                    async with self.sm.begin() as db:
                        await store.charge_reserve(
                            db, ask.id, owner=self.owner, markup=self.settings.billing.markup
                        )
                delivery = _Delivery("notice", {"body": _failed(ask)}, "failed")
            else:
                delivery = (
                    await self._resume(ask, client, stop)
                    if resume
                    else await self._work(ask, client, stop)
                )
            reason = await self._block_reason(ask, stop)
            if reason is not None:
                await settle_block(reason)
                return
            await self._save_and_deliver(
                ask,
                kind=delivery.kind,
                payload=delivery.payload,
                result_state=delivery.state,
                findings=delivery.findings,
            )
        except _Blocked:
            reason = await self._block_reason(ask, stop)
            if reason is not None:
                await settle_block(reason)
            return
        except _LostLease:
            raise
        except Exception as error:
            log.warning(
                "github_reviews.resolve_failed",
                ask_id=str(ask.id),
                error=type(error).__name__,
            )
            reason = await self._block_reason(ask, stop)
            if reason is not None:
                await settle_block(reason)
                return
            async with self.sm() as db:
                current = await store.get(db, ask.id)
            if current is None or current.state != "running":
                return
            if current.plain_result is not None and (
                (
                    current.delivery_expires_at is not None
                    and self.clock() >= current.delivery_expires_at
                )
                or not (passing(error) or isinstance(error, SQLAlchemyError))
            ):
                await self._finish(current, "failed", note="saved result could not be published")
                return
            unreadable_run = current.run_id is not None and current.plain_result is None
            retryable_read = (
                isinstance(error, _UnknownProviderRead | SQLAlchemyError)
                or passing(error)
                or isinstance(error, ProviderError)
                and error.retryable
            )
            if unreadable_run and (
                not retryable_read
                or self.clock()
                >= (current.started_at or self.clock())
                + timedelta(minutes=self.settings.github_reviews.max_minutes)
                + store.LEASE
            ):
                async with self.sm.begin() as db:
                    if current.run_id is not None and not await store.has_recorded_run(
                        db, ask.id, current.run_id
                    ):
                        await store.charge_reserve(
                            db, ask.id, owner=self.owner, markup=self.settings.billing.markup
                        )
                await self._save_and_deliver(
                    ask,
                    kind="notice",
                    payload={"body": _failed(ask, error)},
                    result_state="failed",
                )
                return
            paid = current.run_id is not None or current.plain_result is not None
            retry = (
                paid
                or isinstance(error, _UnknownProviderRead)
                or (
                    (passing(error) or (isinstance(error, NotStarted) and error.later))
                    and self.clock() - ask.created_at < _RETRY_FOR
                )
            )
            if retry and isinstance(error, NotStarted):
                await self._quietly(ask, self._say(ask, _WAITING))
            async with self.sm.begin() as db:
                if retry:
                    await store.put_back(db, ask.id, owner=self.owner, keep_run=paid)
                elif ask.id in self._spending:
                    await store.charge_reserve(
                        db, ask.id, owner=self.owner, markup=self.settings.billing.markup
                    )
            if not retry:
                await self._save_and_deliver(
                    ask,
                    kind="notice",
                    payload={"body": _failed(ask, error)},
                    result_state="failed",
                )

    async def _drive(
        self,
        ask: GithubAskRow,
        client: RepoClient,
        stop: asyncio.Event,
        *,
        resume: bool,
    ) -> None:
        self._running[ask.id] = stop
        lock = self._claim_locks.setdefault(ask.id, asyncio.Lock())
        kept = self.clock()
        work = asyncio.create_task(self._resolve(ask, client, stop, resume=resume))
        try:
            while not work.done():
                await asyncio.wait({work}, timeout=self.heartbeat_s)
                if work.done():
                    break
                now = self.clock()
                try:
                    async with lock, self.sm.begin() as db:
                        asked = await store.heartbeat(db, ask.id, owner=self.owner, now=now)
                except (SQLAlchemyError, OSError):
                    if now - kept >= store.LEASE:
                        raise
                    log.warning("github_reviews.heartbeat_failed", ask_id=str(ask.id))
                    continue
                kept = now
                if asked is None:
                    # The run may have saved its delivery and still be posting it.
                    async with self.sm() as db:
                        current = await store.get(db, ask.id)
                    if current is not None and current.state in (
                        "delivering",
                        "done",
                        "failed",
                        "stopped",
                        "over_budget",
                        "timed_out",
                        "refused",
                    ):
                        await work
                        break
                    if not work.done():
                        log.warning("github_reviews.lease_lost", ask_id=str(ask.id))
                        return
                elif asked or await self._block_reason(ask, stop) is not None:
                    stop.set()
            await work
        finally:
            if not work.done():
                work.cancel()
                await asyncio.gather(work, return_exceptions=True)
            self._claim_locks.pop(ask.id, None)

    async def _say(self, ask: GithubAskRow, text: str) -> None:
        """Write Daimon's own status text, including its trusted result link."""

        async def allowed() -> None:
            if await self._block_reason(ask, asyncio.Event()) is not None:
                raise _LostLease

        await allowed()
        client = self._client(ask)
        async with self.sm.begin() as db:
            current = await store.get(db, ask.id)
        if current is not None and current.status_comment_id is not None:
            await client.edit_comment(current.status_comment_id, text, before_send=allowed)
            return
        made = await client.comment(ask.pr_number, text, before_send=allowed)
        async with self.sm.begin() as db:
            await store.note(
                db,
                ask.id,
                owner=self.owner if current is not None and current.state == "running" else None,
                status_comment_id=made,
            )

    async def _holds(self, ask: GithubAskRow, environment: str, run_id: str | None) -> None:
        async with self.sm.begin() as db:
            await store.note(
                db, ask.id, owner=self.owner, environment_id=environment, run_id=run_id
            )

    async def _working(self, ask: GithubAskRow, sha: str) -> None:
        what = "review" if ask.kind == "review" else "answer"
        text = (
            f"Working on the {what} of `{sha[:8]}`. To stop it, comment "
            f"`{self.settings.github_app.app_slug} stop` with an @ in front."
        )
        await self._quietly(ask, self._say(ask, text))

    async def _under_way(self, ask: GithubAskRow, sha: str) -> None:
        """An ask that waited says so in its comment until a run has started."""
        if ask.status_comment_id is not None:
            await self._working(ask, sha)

    async def _work(self, ask: GithubAskRow, client: RepoClient, stop: asyncio.Event) -> _Delivery:
        pr = await client.pull_request(ask.pr_number)
        what = "review" if ask.kind == "review" else "answer"
        if ask.status_comment_id is None:
            await self._working(ask, pr.head_sha)
        if await self._left(ask) < _MIN_USD:
            ended = self._ended(ask, pr.head_sha, "over_budget")
            assert ended is not None
            return ended
        # A change from another person's fork or someone who cannot push stays text.
        trusted = pr.authors_own_code and await client.can_push(
            user_id=pr.author_id, login=pr.author_login
        )
        try:
            material = await self._gather(client, pr, trusted)
        except RepoTooLarge:
            async with self.sm.begin() as db:
                await store.note(db, ask.id, owner=self.owner, note="too large")
            return _Delivery(
                "notice",
                {"body": f"No {what}: this repository or change is too large for me."},
                "failed",
            )
        except _MovingHead:
            async with self.sm.begin() as db:
                await store.note(db, ask.id, owner=self.owner, note="head kept moving")
            return _Delivery(
                "notice",
                {
                    "body": f"No {what}: the pull request changed while I read it. "
                    "Ask again when it settles."
                },
                "failed",
            )
        async with self.sm.begin() as db:
            await store.note(
                db,
                ask.id,
                owner=self.owner,
                head_sha=material.pr.head_sha,
                ran_code=material.trusted,
            )
        deadline = self.clock() + timedelta(minutes=self.settings.github_reviews.max_minutes)
        if ask.kind == "review":
            return await self._review(ask, client, material, stop, deadline)
        return await self._answer(ask, client, material, stop, deadline)

    async def _resume(
        self, ask: GithubAskRow, client: RepoClient, stop: asyncio.Event
    ) -> _Delivery:
        """Finish a saved run or plain result against the commit and inventory it read."""
        context = ask.run_context
        deadline = (ask.started_at or self.clock()) + timedelta(
            minutes=self.settings.github_reviews.max_minutes
        )
        if context is None:
            # Erasure removed the publication inventory. Settle the live run, then stop.
            stop.set()
            result = await self._run(
                Order(
                    ask_id=ask.id,
                    tenant_id=ask.tenant_id,
                    step="review" if ask.kind == "review" else "answer",
                    prompt=None,
                    files=None,
                    max_usd=await self._left(ask),
                    deadline=deadline,
                    stop=stop,
                )
            )
            outcome = "stopped" if result.outcome == "done" else result.outcome
            ended = self._ended(ask, ask.head_sha or "", outcome)
            assert ended is not None
            return ended
        if ask.kind == "review":
            return await self._review(ask, client, None, stop, deadline, context=context)
        return await self._answer(ask, client, None, stop, deadline, context=context)

    async def _left(self, ask: GithubAskRow) -> Decimal:
        """The limit for this run, excluding only what other runs have spent."""
        own = Decimal(0)
        if ask.run_id is not None:
            async with self.sm() as db:
                own = await store.recorded_cost_for_run(db, ask.id, ask.run_id)
        return self.settings.github_reviews.max_usd - (ask.cost_usd - own)

    async def _gather(self, client: RepoClient, pr: PullRequest, trusted: bool) -> _Material:
        for _ in range(3):
            material = await self._gather_once(client, pr, trusted)
            latest = await client.pull_request(pr.number)
            if latest.head_sha == pr.head_sha:
                return material
            pr = latest
            trusted = pr.authors_own_code and await client.can_push(
                user_id=pr.author_id, login=pr.author_login
            )
        raise _MovingHead

    async def _gather_once(self, client: RepoClient, pr: PullRequest, trusted: bool) -> _Material:
        found = [await client.file(name, pr.default_branch) for name in HOUSE_RULES]
        # AGENTS.md and CLAUDE.md are often one file under two names.
        rules = "\n\n".join(dict.fromkeys(rule for rule in found if rule))[:60_000]
        diff, discussion = await client.diff(pr.number), await client.discussion(pr)
        changed = await client.changed_files(pr.number)
        files = await client.files_at(pr.head_sha)
        names = {file.path for file in files}
        unavailable = {
            item.path for item in changed if not item.available_in_diff or item.path not in names
        }
        changed_paths = tuple(sorted({item.path for item in changed}))
        if not trusted and len(diff) > _DIFF_MAX:
            unavailable.update(changed_paths)
        if not trusted:
            parts: list[str] = []
            size = 0
            for file in files:
                if file.path not in changed_paths or file.path in unavailable:
                    continue
                block = f"--- {file.path}\n{file.data[:_FILE_MAX].decode(errors='replace')}"
                if len(file.data) > _FILE_MAX or size + len(block) > _FILES_MAX:
                    unavailable.add(file.path)
                if size + len(block) <= _FILES_MAX:
                    parts.append(block)
                    size += len(block)
            return _Material(
                pr,
                diff,
                discussion,
                rules,
                "\n\n".join(parts),
                None,
                changed_paths,
                tuple(sorted(unavailable)),
            )
        packed = [RepoFile(f"repo/{file.path}", file.data, file.executable) for file in files]
        packed += [
            RepoFile("pr/diff.patch", diff.encode()),
            RepoFile("pr/pull_request.md", discussion.encode()),
            RepoFile("pr/house_rules.md", rules.encode()),
        ]
        return _Material(
            pr,
            diff,
            discussion,
            rules,
            "",
            await asyncio.to_thread(pack, packed),
            changed_paths,
            tuple(sorted(unavailable)),
        )

    async def _run(self, order: Order) -> Answer:
        async with self.sm() as db:
            current = await store.get(db, order.ask_id)
        if current is None:
            raise _LostLease
        if current.plain_result is not None:
            outcome = cast(Outcome, current.plain_result["outcome"])
            return Answer(
                outcome,
                cast(str, current.plain_result["text"]),
                RunCost(step=order.step, provider="", model="", native_id="", outcome=outcome),
            )
        if order.stop.is_set() and current.run_id is None:
            return Answer(
                "stopped",
                "",
                RunCost(step=order.step, provider="", model="", native_id="", outcome="stopped"),
            )
        try:
            answer = (
                await self.worker.resume(order, current.environment_id, current.run_id)
                if current.run_id is not None and current.environment_id is not None
                else await self.worker.run(
                    replace(
                        order,
                        creating=partial(
                            self._creating, order.ask_id, needs_environment=order.files is not None
                        ),
                    )
                )
            )
        except NotStarted:
            async with self.sm.begin() as db:
                await store.clear_create_sent(db, order.ask_id, owner=self.owner)
            self._spending.discard(order.ask_id)
            if order.stop.is_set():
                return Answer(
                    "stopped",
                    "",
                    RunCost(
                        step=order.step, provider="", model="", native_id="", outcome="stopped"
                    ),
                )
            raise
        if answer.confirmed == "unknown":
            raise _UnknownProviderRead
        if not answer.cost.native_id:
            return answer
        async with self.sm.begin() as db:
            owned = await store.record_run(
                db,
                order.ask_id,
                tenant_id=order.tenant_id,
                owner=self.owner,
                run=answer.cost,
                plain_result=(
                    {"outcome": answer.outcome, "text": answer.text}
                    if answer.outcome == "done"
                    or (current.run_id is None and current.environment_id is None)
                    else None
                ),
                markup=self.settings.billing.markup,
                now=self.clock(),
            )
        self._spending.discard(order.ask_id)
        if not owned:
            raise _LostLease
        return answer

    async def _creating(self, ask_id: uuid.UUID, *, needs_environment: bool = True) -> None:
        async with self.sm.begin() as db:
            if not await store.mark_create_sent(
                db, ask_id, owner=self.owner, needs_environment=needs_environment
            ):
                if (
                    await store.heartbeat(db, ask_id, owner=self.owner, now=self.clock()) is True
                    and (stop := self._running.get(ask_id)) is not None
                ):
                    stop.set()
                    raise NotStarted("stopped before creation")
                raise _LostLease
        self._spending.add(ask_id)

    def _ended(self, ask: GithubAskRow, sha: str, outcome: Outcome) -> _Delivery | None:
        """Describe a terminal run with no publishable result."""
        if outcome == "done":
            return None
        what = "review" if ask.kind == "review" else "answer"
        limits = self.settings.github_reviews
        why = {
            "over_budget": f"it reached its limit of ${limits.max_usd:f} for one request",
            "timed_out": f"it took longer than {limits.max_minutes} minutes",
            "failed": "the model run failed",
        }
        text = (
            f"Stopped. Nothing was posted for `{sha[:8]}`."
            if outcome == "stopped"
            else f"No {what} for `{sha[:8]}`: {why[outcome]}. Ask again to retry."
        )
        return _Delivery("notice", {"body": text}, outcome)

    async def _review(
        self,
        ask: GithubAskRow,
        client: RepoClient,
        material: _Material | None,
        stop: asyncio.Event,
        deadline: datetime,
        *,
        context: Mapping[str, object] | None = None,
    ) -> _Delivery:
        async with self.sm() as db:
            last = await store.last_review(db, repo_id=ask.repo_id, pr_number=ask.pr_number)
        earlier = [Finding.model_validate(f) for f in (last.findings if last else None) or []]
        if material is not None:
            sha, changed = material.pr.head_sha, material.changed()
            prompt = prompts.REVIEW.format(
                places=material.places,
                data_rule=prompts.DATA_RULE,
                check=material.check,
                earlier=prompts.EARLIER.format(findings=prompts.listed(earlier)) if earlier else "",
            )
            context = cast(
                dict[str, object],
                store.without_nul(
                    {
                        "sha": sha,
                        "changed": changed,
                        "unavailable": list(material.unavailable),
                        "anchors": {
                            path: sorted(lines) for path, lines in diff_lines(material.diff).items()
                        },
                    }
                ),
            )
            async with self.sm.begin() as db:
                await store.note(db, ask.id, owner=self.owner, run_context=context)
            files = material.archive
        else:
            if context is None:
                raise ValueError("missing saved review context")
            sha = cast(str, context["sha"])
            changed = cast(list[str], context["changed"])
            prompt = None
            files = None

        result = await self._run(
            Order(
                ask_id=ask.id,
                tenant_id=ask.tenant_id,
                step="review",
                prompt=prompt,
                files=files,
                max_usd=await self._left(ask),
                deadline=deadline,
                stop=stop,
                holds=partial(self._holds, ask),
                started=partial(self._under_way, ask, sha),
            ),
        )
        ended = self._ended(ask, sha, result.outcome)
        if ended is not None:
            return ended
        review = read_review(result.text)
        if review is None:
            notice = f"No review for `{sha[:8]}`: I could not read the result. Ask again to retry."
            return _Delivery("notice", {"body": notice}, "failed")
        if await self._block_reason(ask, stop) is not None:
            raise _Blocked
        try:
            moved = (await client.pull_request(ask.pr_number)).head_sha != sha
        except httpx.HTTPError:
            moved = False
        request = publish.build_review(
            review,
            anchors=cast(dict[str, list[int]], context["anchors"]),
            sha=sha,
            ask_id=ask.id,
            ran_code=material.trusted if material is not None else bool(ask.ran_code),
            moved=moved,
            earlier=earlier,
            unread=sorted(
                set(unread(changed, review)) | set(cast(list[str], context["unavailable"]))
            ),
        )
        flat = publish.without_lines(request, review)
        primary_counts: dict[str, int] = {}
        fallback_counts: dict[str, int] = {}
        return _Delivery(
            "review",
            {
                "primary": request.payload(counts=primary_counts),
                "fallback": flat.payload(counts=fallback_counts),
                "expected_raw": request.expected_raw,
                "safety_steps": {
                    "primary": _safety_step(primary_counts),
                    "fallback": _safety_step(fallback_counts),
                },
            },
            "done",
            _standing(review, earlier),
        )

    async def _answer(
        self,
        ask: GithubAskRow,
        client: RepoClient,
        material: _Material | None,
        stop: asyncio.Event,
        deadline: datetime,
        *,
        context: Mapping[str, object] | None = None,
    ) -> _Delivery:
        if material is not None:
            sha = material.pr.head_sha
            prompt = prompts.ASK.format(
                places=material.places,
                data_rule=prompts.DATA_RULE,
                check=material.check,
                question=ask.question,
            )
            context = {"sha": sha}
            async with self.sm.begin() as db:
                await store.note(db, ask.id, owner=self.owner, run_context=context)
            files = material.archive
        else:
            if context is None:
                raise ValueError("missing saved answer context")
            sha = cast(str, context["sha"])
            prompt = None
            files = None
        answer = await self._run(
            Order(
                ask_id=ask.id,
                tenant_id=ask.tenant_id,
                step="answer",
                prompt=prompt,
                files=files,
                max_usd=await self._left(ask),
                deadline=deadline,
                stop=stop,
                holds=partial(self._holds, ask),
                started=partial(self._under_way, ask, sha),
            ),
        )
        outcome: Outcome = (
            "failed" if answer.outcome == "done" and not answer.text.strip() else answer.outcome
        )
        ended = self._ended(ask, sha, outcome)
        if ended is not None:
            return ended
        counts: dict[str, int] = {}
        body = publish.build_answer(answer.text, ask.id, counts=counts)
        return _Delivery("answer", {"body": body, "safety_step": _safety_step(counts)}, "done")


def _standing(review: Review, earlier: list[Finding]) -> list[Mapping[str, object]]:
    """What the next review is told: the new findings and the earlier ones still open."""
    ended = {item.index for item in review.earlier if item.status != "open"}
    still = [finding for index, finding in enumerate(earlier) if index not in ended]
    return [finding.model_dump() for finding in (*still, *review.findings)]


def _safety_step(counts: Mapping[str, int]) -> str:
    """The strongest form used in a saved post, including its line comments."""
    return next((step for step in "dcba" if counts.get(step)), "a")


def _failed(ask: GithubAskRow, error: Exception | None = None) -> str:
    what = "review" if ask.kind == "review" else "answer"
    if isinstance(error, NotStarted):
        return (
            f"No {what}: I could not start it for an hour. Ask again later."
            if error.later
            else f"No {what}: it could not start. Ask a Daimon admin to check the model's setup, "
            "then ask again."
        )
    return f"The {what} failed on our side. Ask again to retry."
