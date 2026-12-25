"""Run the asks: check the person, reserve the money, drive a worker, post the result.

One scheduler process runs them, a task per ask, so a long review holds nothing else back.
A process that stops leaves its asks leased; the next one ends them, says so on the pull
request and charges what they had reserved."""

from __future__ import annotations

import asyncio
import uuid
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from typing import Final

import httpx
import structlog
from daimon.core.config import Settings
from daimon.core.github_rate_limit import GitHubRateLimitError
from daimon.core.github_reviews import prompts, publish
from daimon.core.github_reviews.client import (
    LineRefused,
    PullRequest,
    RepoClient,
    RepoFile,
    RepoTooLarge,
    pack,
)
from daimon.core.github_reviews.diffs import diff_lines
from daimon.core.github_reviews.findings import (
    Finding,
    Review,
    drop_refuted,
    read_review,
    read_verdicts,
    unread,
)
from daimon.core.github_reviews.workers import Answer, Order, Outcome, Worker
from daimon.core.stores import github_asks as store
from daimon.core.stores.github_asks import GithubAskRow, State
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

log = structlog.get_logger(__name__)

HOUSE_RULES: Final = ("AGENTS.md", "CLAUDE.md", "CONTRIBUTING.md")
REVIEW_SHARE: Final = Decimal("0.75")
"""How much of an ask's limit the review may use; the second check gets what is left."""
_RETRY_FOR: Final = timedelta(hours=1)
_CHECK_MIN_USD: Final = Decimal("0.10")
_DIFF_MAX, _FILES_MAX, _FILE_MAX = 400_000, 600_000, 120_000


@dataclass(frozen=True)
class _Material:
    """What the worker gets, for one commit."""

    pr: PullRequest
    diff: str
    discussion: str
    rules: str
    files: list[RepoFile]
    trusted: bool

    def changed(self) -> list[str]:
        """The changed files that still exist and hold text."""
        return sorted(diff_lines(self.diff))

    def archive(self) -> bytes | None:
        if not self.trusted:
            return None
        return pack(
            [RepoFile(f"repo/{file.path}", file.data, file.executable) for file in self.files]
            + [
                RepoFile("pr/diff.patch", self.diff.encode()),
                RepoFile("pr/pull_request.md", self.discussion.encode()),
                RepoFile("pr/house_rules.md", self.rules.encode()),
            ]
        )

    def places(self, worker: Worker) -> str:
        if self.trusted:
            return prompts.PLACES.format(setup=worker.setup, sha=self.pr.head_sha)
        changed = set(self.changed())
        files = "\n\n".join(
            f"--- {file.path}\n{file.data[:_FILE_MAX].decode(errors='replace')}"
            for file in self.files
            if file.path in changed
        )
        return prompts.INLINE.format(
            diff=self.diff[:_DIFF_MAX],
            files=files[:_FILES_MAX],
            rules=self.rules,
            discussion=self.discussion[:60_000],
            sha=self.pr.head_sha,
        )

    @property
    def check(self) -> str:
        return prompts.RUN if self.trusted else prompts.READ


@dataclass
class ReviewRunner:
    sm: async_sessionmaker[AsyncSession]
    settings: Settings
    http: httpx.AsyncClient
    reviewer: Worker
    answerer: Worker
    clock: Callable[[], datetime] = lambda: datetime.now(UTC)
    heartbeat_s: float = 5.0
    owner: uuid.UUID = field(default_factory=uuid.uuid4)
    tasks: dict[uuid.UUID, asyncio.Task[None]] = field(
        default_factory=dict[uuid.UUID, asyncio.Task[None]]
    )

    def _client(self, ask: GithubAskRow) -> RepoClient:
        return RepoClient(
            self.http,
            self.settings.github_app,
            installation_id=ask.installation_id,
            repo_full_name=ask.repo_full_name,
        )

    async def sweep(self) -> None:
        """End lost asks and start waiting ones. Returns without waiting for them."""
        self.tasks = {key: task for key, task in self.tasks.items() if not task.done()}
        async with self.sm.begin() as db:
            lost = await store.take_lost(db, now=self.clock())
            waiting = await store.queued(db, limit=50)
        for ask in lost:
            log.warning("github_reviews.lost", ask_id=str(ask.id), repo=ask.repo_full_name)
            await self._quietly(ask, self._say(ask, _failed(ask)))
        for ask in waiting:
            if ask.id not in self.tasks:
                self.tasks[ask.id] = asyncio.create_task(self._guarded(ask))

    async def close(self) -> None:
        for task in self.tasks.values():
            task.cancel()
        await asyncio.gather(*self.tasks.values(), return_exceptions=True)
        self.tasks.clear()

    async def _quietly(self, ask: GithubAskRow, step: Awaitable[object]) -> None:
        """A post that is only a courtesy must not end the ask."""
        try:
            await step
        except Exception as error:
            log.warning(
                "github_reviews.post_failed", ask_id=str(ask.id), error=type(error).__name__
            )

    async def _finish(
        self, ask: GithubAskRow, state: State, *, note: str | None = None, url: str | None = None
    ) -> None:
        async with self.sm.begin() as db:
            await store.finish(db, ask.id, state=state, now=self.clock(), note=note, result_url=url)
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
        except Exception as error:
            log.exception("github_reviews.failed", ask_id=str(ask.id))
            async with self.sm.begin() as db:
                current = await store.get(db, ask.id)
                if (
                    current is not None
                    and current.state == "queued"
                    and isinstance(error, httpx.HTTPError | GitHubRateLimitError)
                    and self.clock() - ask.created_at < _RETRY_FOR
                ):
                    return  # GitHub did not answer; the next pass asks again
                if current is not None and current.state == "running":
                    # A model run may have ended without saying what it cost.
                    await store.charge_reserve(db, ask.id)
            await self._finish(ask, "failed", note=f"{type(error).__name__}: {error}")
            if current is not None and current.state == "running":
                await self._quietly(ask, self._say(current, _failed(ask)))

    async def _take(self, ask: GithubAskRow) -> None:
        client = self._client(ask)
        # Asked of GitHub each time: the right to push may be gone since the comment.
        if not await client.can_push(user_id=ask.asker_id, login=ask.asker_login):
            return await self._finish(ask, "ignored", note="cannot push to the repository")
        if ask.kind == "stop":
            async with self.sm.begin() as db:
                await store.request_stop(db, repo_id=ask.repo_id, pr_number=ask.pr_number)
            await self._quietly(ask, client.react(ask.comment_path))
            return await self._finish(ask, "done")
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
        if isinstance(claimed, str):
            text = {
                "month_spent": (
                    f"I did not start: GitHub reviews reached this month's limit of "
                    f"${limits.monthly_usd:f}. It starts again on the 1st."
                ),
                "already_running": (
                    "I am already reviewing this pull request. Ask again when that is done."
                ),
            }[claimed]
            await self._quietly(ask, self._say(ask, text))
            return await self._finish(ask, "refused", note=claimed)
        stop = asyncio.Event()
        work = asyncio.create_task(self._work(claimed, client, stop))
        try:
            while not work.done():
                await asyncio.wait({work}, timeout=self.heartbeat_s)
                async with self.sm.begin() as db:
                    asked = await store.heartbeat(db, ask.id, owner=self.owner, now=self.clock())
                if asked:
                    stop.set()
            await work
        finally:
            if not work.done():
                work.cancel()
                await asyncio.gather(work, return_exceptions=True)

    async def _say(self, ask: GithubAskRow, text: str) -> str:
        """Write the ask's one status comment, or edit it once it is there."""
        client = self._client(ask)
        async with self.sm.begin() as db:
            current = await store.get(db, ask.id)
        if current is not None and current.status_comment_id is not None:
            return await client.edit_comment(current.status_comment_id, text)
        made = await client.comment(ask.pr_number, text)
        async with self.sm.begin() as db:
            await store.note(db, ask.id, status_comment_id=made)
        return ""

    async def _work(self, ask: GithubAskRow, client: RepoClient, stop: asyncio.Event) -> None:
        await self._quietly(ask, client.react(ask.comment_path))
        pr = await client.pull_request(ask.pr_number)
        what = "review" if ask.kind == "review" else "answer"
        await self._say(
            ask,
            f"Working on the {what} of `{pr.head_sha[:8]}`. To stop it, comment "
            f"`{self.settings.github_app.app_slug} stop` with an @ in front.",
        )
        # Outsiders' code is read, never run: what runs in the worker could write its answer.
        trusted = await client.can_push(user_id=pr.author_id, login=pr.author_login)
        async with self.sm.begin() as db:
            await store.note(db, ask.id, head_sha=pr.head_sha, ran_code=trusted)
        try:
            material = await self._gather(client, pr, trusted)
        except RepoTooLarge:
            await self._say(ask, f"No {what}: this repository or change is too large for me.")
            return await self._finish(ask, "failed", note="too large")
        deadline = self.clock() + timedelta(minutes=self.settings.github_reviews.max_minutes)
        if ask.kind == "review":
            await self._review(ask, client, material, stop, deadline)
        else:
            await self._answer(ask, client, material, stop, deadline)

    async def _gather(self, client: RepoClient, pr: PullRequest, trusted: bool) -> _Material:
        rules = [await client.file(name, pr.default_branch) for name in HOUSE_RULES]
        return _Material(
            pr=pr,
            diff=await client.diff(pr.number),
            discussion=await client.discussion(pr),
            # AGENTS.md and CLAUDE.md are often one file under two names.
            rules="\n\n".join(dict.fromkeys(rule for rule in rules if rule))[:60_000],
            files=await client.files_at(pr.head_sha),
            trusted=trusted,
        )

    async def _run(self, worker: Worker, order: Order) -> Answer:
        answer = await worker.run(order)
        async with self.sm.begin() as db:
            await store.record_run(db, order.ask_id, tenant_id=order.tenant_id, run=answer.cost)
        return answer

    async def _ended(self, ask: GithubAskRow, sha: str, outcome: Outcome) -> bool:
        """Say why a run gave no result, and end the ask. False when it gave one."""
        if outcome == "done":
            return False
        what = "review" if ask.kind == "review" else "answer"
        limits = self.settings.github_reviews
        why = {
            "over_budget": f"it reached its ${limits.max_usd:f} limit",
            "timed_out": f"it took longer than {limits.max_minutes} minutes",
            "failed": "the model run failed",
        }
        text = (
            f"Stopped. Nothing was posted for `{sha[:8]}`."
            if outcome == "stopped"
            else f"No {what} for `{sha[:8]}`: {why[outcome]}. Ask again to retry."
        )
        await self._quietly(ask, self._say(ask, text))
        await self._finish(ask, outcome)
        return True

    async def _review(
        self,
        ask: GithubAskRow,
        client: RepoClient,
        material: _Material,
        stop: asyncio.Event,
        deadline: datetime,
    ) -> None:
        sha, changed = material.pr.head_sha, material.changed()
        async with self.sm() as db:
            last = await store.last_review(db, repo_id=ask.repo_id, pr_number=ask.pr_number)
        earlier = [Finding.model_validate(f) for f in (last.findings if last else None) or []]

        def not_read(text: str) -> str | None:
            found = read_review(text)
            left = unread(changed, found) if found is not None else []
            return prompts.UNREAD.format(paths="\n".join(left)) if left else None

        archive = await asyncio.to_thread(material.archive)
        limit = self.settings.github_reviews.max_usd

        def order(step: store.Step, prompt: str, max_usd: Decimal) -> Order:
            return Order(
                ask_id=ask.id,
                tenant_id=ask.tenant_id,
                step=step,
                prompt=prompt,
                files=archive,
                max_usd=max_usd,
                deadline=deadline,
                stop=stop,
                follow_up=not_read if step == "review" else lambda _text: None,
            )

        places = material.places(self.reviewer)
        first = await self._run(
            self.reviewer,
            order(
                "review",
                prompts.REVIEW.format(
                    places=places,
                    data_rule=prompts.DATA_RULE,
                    check=material.check,
                    earlier=prompts.EARLIER.format(findings=prompts.listed(earlier))
                    if earlier
                    else "",
                ),
                limit * REVIEW_SHARE,
            ),
        )
        if await self._ended(ask, sha, first.outcome):
            return
        review = read_review(first.text)
        if review is None:
            await self._say(
                ask, f"No review for `{sha[:8]}`: I could not read the result. Ask again to retry."
            )
            return await self._finish(ask, "failed", note="unreadable result")
        checked, left = True, limit - first.cost.cost_usd
        if review.findings:
            checked = False
            if left >= _CHECK_MIN_USD:
                second = await self._run(
                    self.reviewer,
                    order(
                        "check",
                        prompts.CHECK.format(
                            places=places,
                            data_rule=prompts.DATA_RULE,
                            check=material.check,
                            findings=prompts.listed(review.findings),
                        ),
                        left,
                    ),
                )
                if second.outcome == "stopped":
                    await self._ended(ask, sha, "stopped")
                    return
                verdicts = read_verdicts(second.text) if second.outcome == "done" else None
                if verdicts is not None:
                    kept = drop_refuted(review.findings, verdicts)
                    log.info(
                        "github_reviews.checked",
                        ask_id=str(ask.id),
                        found=len(review.findings),
                        kept=len(kept),
                    )
                    review, checked = review.model_copy(update={"findings": kept}), True
        moved = (await client.pull_request(ask.pr_number)).head_sha != sha
        request = publish.build_review(
            review,
            diff=material.diff,
            sha=sha,
            ask_id=ask.id,
            ran_code=material.trusted,
            moved=moved,
            checked=checked,
            earlier=earlier,
            unread=unread(changed, review),
        )
        try:
            url = await client.post_review(ask.pr_number, request.payload(), mark=request.mark)
        except LineRefused:
            flat = publish.without_lines(request, review)
            url = await client.post_review(ask.pr_number, flat.payload(), mark=flat.mark)
        async with self.sm.begin() as db:
            await store.note(db, ask.id, findings=_standing(review, earlier))
        await self._quietly(ask, self._say(ask, f"Done: [the review of `{sha[:8]}`]({url})."))
        await self._finish(ask, "done", url=url)

    async def _answer(
        self,
        ask: GithubAskRow,
        client: RepoClient,
        material: _Material,
        stop: asyncio.Event,
        deadline: datetime,
    ) -> None:
        answer = await self._run(
            self.answerer,
            Order(
                ask_id=ask.id,
                tenant_id=ask.tenant_id,
                step="answer",
                prompt=prompts.ASK.format(
                    places=material.places(self.answerer),
                    data_rule=prompts.DATA_RULE,
                    check=material.check,
                    question=ask.question,
                ),
                files=await asyncio.to_thread(material.archive),
                max_usd=self.settings.github_reviews.max_usd,
                deadline=deadline,
                stop=stop,
            ),
        )
        outcome: Outcome = (
            "failed" if answer.outcome == "done" and not answer.text.strip() else answer.outcome
        )
        if await self._ended(ask, material.pr.head_sha, outcome):
            return
        body = publish.build_answer(answer.text, ask.id)
        if ask.reply_to is None:
            url = await self._say(ask, body)
        else:
            url = await client.reply(ask.pr_number, ask.reply_to, body, mark=publish.mark(ask.id))
            async with self.sm() as db:
                current = await store.get(db, ask.id)
            if current is not None and current.status_comment_id is not None:
                await self._quietly(ask, client.delete_comment(current.status_comment_id))
        await self._finish(ask, "done", url=url)


def _standing(review: Review, earlier: list[Finding]) -> list[Mapping[str, object]]:
    """What the next review is told: the new findings and the earlier ones still open."""
    ended = {item.index for item in review.earlier if item.status != "open"}
    still = [finding for index, finding in enumerate(earlier) if index not in ended]
    return [finding.model_dump() for finding in (*still, *review.findings)]


def _failed(ask: GithubAskRow) -> str:
    what = "review" if ask.kind == "review" else "answer"
    return f"The {what} failed on our side. Ask again to retry."
