"""An ask from the queue to GitHub, on a real database, with GitHub and the models stood in."""

from __future__ import annotations

import asyncio
import json
import re
import uuid
from collections.abc import AsyncIterator, Mapping
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from typing import Any

import httpx
import pytest
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import rsa
from daimon.core.config import (
    AnthropicSettings,
    DatabaseSettings,
    GithubAppSettings,
    GithubReviewsSettings,
    Settings,
)
from daimon.core.github_reviews.client import RepoFile, pack
from daimon.core.github_reviews.runner import ReviewRunner
from daimon.core.github_reviews.workers import Answer, Order, Outcome
from daimon.core.stores import github_asks as store
from daimon.core.stores.github_asks import GithubAskRow, RunCost
from daimon.testing.factories import make_tenant
from pydantic import PostgresDsn, SecretStr
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

type Sessions = async_sessionmaker[AsyncSession]

SHA = "a" * 40
DIFF = "--- a/a.py\n+++ b/a.py\n@@ -1 +1,2 @@\n one\n+two\n"
FINDING = {"path": "a.py", "line": 2, "severity": "must_fix", "title": "Wrong sign", "body": "b"}
_KEY = (
    rsa.generate_private_key(public_exponent=65537, key_size=2048)
    .private_bytes(
        serialization.Encoding.PEM,
        serialization.PrivateFormat.PKCS8,
        serialization.NoEncryption(),
    )
    .decode()
)


@dataclass
class GitHub:
    """GitHub's REST API as observed in the trial of 24 December 2026."""

    pushers: dict[str, int] = field(default_factory=lambda: {"ana": 5, "bo": 6})
    author: str = "bo"
    head: str = SHA
    refuse_lines: bool = False
    down: bool = False
    fail_posts: int = 0
    """How many review posts GitHub answers with 502 although it saved them."""
    head_owner: int | None = None
    """Whose fork holds the commits; None for a branch of the repository."""
    comments: dict[int, str] = field(default_factory=dict[int, str])
    reviews: list[dict[str, Any]] = field(default_factory=list[dict[str, Any]])
    replies: list[tuple[str, str]] = field(default_factory=list[tuple[str, str]])
    reactions: list[str] = field(default_factory=list[str])
    token_bodies: list[dict[str, Any]] = field(default_factory=list[dict[str, Any]])

    def __call__(self, request: httpx.Request) -> httpx.Response:
        if self.down:
            return httpx.Response(503)
        method, path = request.method, request.url.path
        body: dict[str, Any] = (
            json.loads(request.content) if request.content and method != "GET" else {}
        )
        if path.endswith("/access_tokens"):
            self.token_bodies.append(body)
            return httpx.Response(201, json={"token": "t"})
        path = path.removeprefix("/repos/acme/model/")
        if found := re.fullmatch(r"collaborators/(.+)/permission", path):
            login = found[1]
            ids = {"ana": 5, "bo": 6, "eve": 8}
            level = "write" if login in self.pushers else "read"
            return httpx.Response(
                200,
                json={"permission": level, "user": {"id": self.pushers.get(login, ids[login])}},
            )
        if path == "pulls/12":
            if "diff" in request.headers["accept"]:
                return httpx.Response(200, text=DIFF)
            ids = {"ana": 5, "bo": 6, "eve": 8}
            return httpx.Response(
                200,
                json={
                    "title": "T",
                    "body": None,
                    "head": {
                        "sha": self.head,
                        "repo": {
                            "id": 3 if self.head_owner is None else 4,
                            "owner": {"id": self.head_owner or 1},
                        },
                    },
                    "base": {
                        "ref": "main",
                        "repo": {"id": 3, "owner": {"id": 1}, "default_branch": "main"},
                    },
                    "user": {"id": ids[self.author], "login": self.author},
                },
            )
        if path.startswith("tarball/"):
            return httpx.Response(200, content=pack([RepoFile("top/a.py", b"one\ntwo\n")]))
        if path.startswith("contents/"):
            return httpx.Response(404)
        if path.endswith("/reactions"):
            self.reactions.append(path)
            return httpx.Response(201, json={})
        if path == "pulls/12/reviews":
            if method == "GET":
                return httpx.Response(200, json=self.reviews)
            if self.refuse_lines and body["comments"]:
                return httpx.Response(422, json={"message": "Unprocessable Entity"})
            self.reviews.append(
                body | {"user": {"id": 1, "login": "pymc-daimon[bot]"}, "html_url": "https://r/1"}
            )
            if self.fail_posts:
                self.fail_posts -= 1
                return httpx.Response(502)
            return httpx.Response(200, json=self.reviews[-1])
        if found := re.fullmatch(r"pulls/12/comments/(\d+)/replies", path):
            self.replies.append((found[1], body["body"]))
            return httpx.Response(201, json={"html_url": "https://r/reply"})
        if path in ("issues/12/comments", "pulls/12/comments") and method == "GET":
            return httpx.Response(200, json=[])
        if path == "issues/12/comments":
            made = len(self.comments) + 100
            self.comments[made] = body["body"]
            return httpx.Response(201, json={"id": made})
        if found := re.fullmatch(r"issues/comments/(\d+)", path):
            if method == "DELETE":
                del self.comments[int(found[1])]
                return httpx.Response(204)
            self.comments[int(found[1])] = body["body"]
            return httpx.Response(200, json={"html_url": "https://r/c"})
        raise AssertionError(f"unexpected call {method} {path}")


@dataclass
class Model:
    """A worker that answers from a list, and records its orders."""

    texts: list[str]
    outcome: Outcome = "done"
    cost: Decimal = Decimal("1.20")
    wait_for_stop: bool = False
    error: Exception | None = None
    hangs: bool = False
    setup: str = "SETUP"
    orders: list[Order] = field(default_factory=list[Order])

    async def run(self, order: Order) -> Answer:
        self.orders.append(order)
        if self.error is not None:
            raise self.error
        outcome = self.outcome
        if self.hangs:
            await asyncio.Event().wait()
        if self.wait_for_stop:
            await asyncio.wait_for(order.stop.wait(), 5)
            outcome = "stopped"
        return Answer(
            outcome,
            self.texts[len(self.orders) - 1] if outcome == "done" else "",
            RunCost(
                step=order.step,
                provider="p",
                model="m",
                native_id=uuid.uuid4().hex,
                outcome=outcome,
                input_tokens=10,
                cost_usd=self.cost,
            ),
        )


def review_text(*findings: Mapping[str, object], **more: object) -> str:
    return json.dumps({"summary": "S", "findings": findings, "files_read": ["a.py"], **more})


def verdicts(refuted: bool) -> str:
    return json.dumps({"verdicts": [{"index": 0, "refuted": refuted, "evidence": "a.py:1"}]})


@dataclass
class World:
    sm: Sessions
    tenant_id: uuid.UUID
    github: GitHub
    http: httpx.AsyncClient
    now: datetime = datetime(2026, 12, 25, tzinfo=UTC)
    count: int = 0

    async def ask(self, kind: str = "review", **values: object) -> uuid.UUID:
        self.count += 1
        async with self.sm.begin() as db:
            added = await store.add(
                db,
                tenant_id=self.tenant_id,
                values={
                    "kind": kind,
                    "comment_key": f"issue_comment:{self.count}",
                    "installation_id": 9,
                    "repo_id": 3,
                    "repo_full_name": "acme/model",
                    "pr_number": 12,
                    "asker_id": 5,
                    "asker_login": "ana",
                    "question": "why?",
                    "comment_path": f"issues/comments/{self.count}",
                    "reply_to": None,
                    "created_at": self.now + timedelta(seconds=self.count),
                    **values,
                },
            )
            assert added, "a new comment is saved"
            waiting = await store.queued(db, limit=50)
        return next(a.id for a in waiting if a.comment_key == f"issue_comment:{self.count}")

    def runner(self, reviewer: Model, answerer: Model | None = None, **limits: Any) -> ReviewRunner:
        settings = Settings(
            database=DatabaseSettings(url=PostgresDsn("postgresql+asyncpg://u:p@h/d")),
            anthropic=AnthropicSettings(api_key=SecretStr("sk-test")),
            github_app=GithubAppSettings(
                app_id="1", app_slug="pymc-daimon", private_key=SecretStr(_KEY)
            ),
            github_reviews=GithubReviewsSettings(
                workspace_id=self.tenant_id, owners=("acme",), **limits
            ),
        )
        return ReviewRunner(
            self.sm,
            settings,
            self.http,
            reviewer,
            answerer or reviewer,
            clock=lambda: self.now,
            heartbeat_s=0.02,
            grace_s=0.5,
            waits_s=(0, 0),
        )

    async def started(self, runner: ReviewRunner, model: Model) -> None:
        """Sweep, and return once the model works."""
        await runner.sweep()
        while not model.orders:
            await asyncio.sleep(0.01)

    async def drain(self, runner: ReviewRunner) -> None:
        await runner.sweep()
        await asyncio.gather(*runner.tasks.values())

    async def row(self, ask_id: uuid.UUID) -> GithubAskRow:
        async with self.sm() as db:
            row = await store.get(db, ask_id)
        assert row is not None, "asks are kept"
        return row


@pytest.fixture
async def world(committing_sessionmaker: Sessions) -> AsyncIterator[World]:
    async with committing_sessionmaker.begin() as db:
        tenant = await make_tenant(db)
    github = GitHub()
    async with httpx.AsyncClient(transport=httpx.MockTransport(github)) as http:
        yield World(committing_sessionmaker, tenant.id, github, http)


async def test_a_review_is_checked_posted_once_and_costed(world: World) -> None:
    ask_id = await world.ask()
    model = Model([review_text(FINDING), verdicts(False)])
    await world.drain(world.runner(model))
    row = await world.row(ask_id)
    assert (row.state, row.cost_usd, row.reserved_usd) == ("done", Decimal("2.40"), 0), (
        "both model runs are charged and nothing stays reserved"
    )
    assert [o.step for o in model.orders] == ["review", "check"], "findings get a second check"
    assert model.orders[0].max_usd + Decimal("1.25") == 5, "the check keeps a share of the limit"
    assert model.orders[1].max_usd == Decimal("3.80"), "the check may use what is left"
    assert len(world.github.reviews) == 1, "one review is posted"
    posted = world.github.reviews[0]
    assert posted["commit_id"] == SHA and posted["comments"][0]["line"] == 2, "it is on the line"
    assert "https://r/1" in world.github.comments[100], "the status comment links to it"
    assert world.github.token_bodies[0]["permissions"]["contents"] == "read", "no right to push"
    assert world.github.token_bodies[0]["repositories"] == ["model"], "one repository only"


async def test_a_disproved_finding_is_not_posted(world: World) -> None:
    await world.ask()
    await world.drain(world.runner(Model([review_text(FINDING), verdicts(True)])))
    assert world.github.reviews[0]["comments"] == [], "the refuted finding is dropped"
    assert "No findings" in world.github.reviews[0]["body"], "and not counted"


async def test_a_failed_check_keeps_the_findings_and_says_so(world: World) -> None:
    await world.ask()
    await world.drain(world.runner(Model([review_text(FINDING), "sorry"])))
    review = world.github.reviews[0]
    assert len(review["comments"]) == 1, "an unreadable check removes nothing"
    assert "second check of these findings did not finish" in review["body"], "it is admitted"


async def test_the_next_review_is_told_what_the_last_one_found(world: World) -> None:
    await world.ask()
    await world.drain(world.runner(Model([review_text(FINDING), verdicts(False)])))
    await world.ask()
    model = Model([review_text(earlier=[{"index": 0, "status": "fixed"}])])
    await world.drain(world.runner(model))
    assert "Wrong sign" in model.orders[0].prompt, "the reviewer sees its earlier finding"
    assert "Fixed: Wrong sign" in world.github.reviews[1]["body"], "and says it was fixed"
    third = await world.ask()
    model = Model([review_text()])
    await world.drain(world.runner(model))
    assert "Wrong sign" not in model.orders[0].prompt, "a fixed finding is not carried on"
    assert (await world.row(third)).state == "done", "the third review ends too"


async def test_a_file_left_unread_is_asked_for_once(world: World) -> None:
    await world.ask()
    model = Model([review_text(files_read=[])])
    await world.drain(world.runner(model))
    more = model.orders[0].follow_up(review_text(files_read=[]))
    assert more is not None and "a.py" in more, "the worker is sent back for the file"
    assert model.orders[0].follow_up(review_text()) is None, "a full reading needs no more"
    assert "did not read: a.py" in world.github.reviews[0]["body"], "what is still unread is said"


async def test_an_outsiders_code_never_reaches_a_sandbox(world: World) -> None:
    world.github.author = "eve"
    ask_id = await world.ask()
    model = Model([review_text()])
    await world.drain(world.runner(model))
    assert model.orders[0].files is None, "the pull request goes in as text"
    assert "+two" in model.orders[0].prompt, "the text holds the change"
    assert (await world.row(ask_id)).ran_code is False, "the record says so"
    assert "without running its code" in world.github.reviews[0]["body"], "and so does the review"


@pytest.mark.parametrize(("owner", "ran"), [(6, True), (8, False)])
async def test_code_from_someone_elses_fork_is_not_run(world: World, owner: int, ran: bool) -> None:
    world.github.head_owner = owner  # bo, who can push, opened the pull request
    ask_id = await world.ask()
    await world.drain(world.runner(Model([review_text()])))
    assert (await world.row(ask_id)).ran_code is ran, "who wrote the commits counts"


@pytest.mark.parametrize(
    "asker", [{"asker_id": 8, "asker_login": "eve"}, {"asker_id": 99, "asker_login": "ana"}]
)
async def test_someone_who_cannot_push_gets_silence(world: World, asker: dict[str, Any]) -> None:
    ask_id = await world.ask(**asker)
    model = Model([])
    await world.drain(world.runner(model))
    assert (await world.row(ask_id)).state == "ignored", "no right to push, no answer"
    assert not world.github.comments and not world.github.reactions, (
        "a stranger makes it post nothing"
    )
    assert not model.orders, "and spends nothing"


async def test_an_answer_replaces_the_status_or_goes_in_the_thread(world: World) -> None:
    answerer = Model(["Because of `a.py`, says @bo.", "In the thread."])
    runner = world.runner(Model([]), answerer)
    await world.ask("question")
    await world.drain(runner)
    assert world.github.comments[100].startswith("Because of `a.py`"), "the answer is the comment"
    assert "@bo" not in world.github.comments[100], "it notifies no one"
    done = await world.ask("question", reply_to=70)
    await world.drain(runner)
    assert world.github.replies[0][0] == "70", "a line question is answered in its thread"
    assert list(world.github.comments) == [100], "its status comment is gone"
    assert (await world.row(done)).result_url == "https://r/reply", "the record links to it"


async def test_stop_ends_the_running_review(world: World) -> None:
    ask_id = await world.ask()
    model = Model([], wait_for_stop=True)
    runner = world.runner(model)
    await runner.sweep()
    while not model.orders:
        await asyncio.sleep(0.01)
    stop_id = await world.ask("stop")
    await world.drain(runner)
    assert (await world.row(ask_id)).state == "stopped", "the review stopped"
    assert (await world.row(stop_id)).state == "done", "the stop was carried out"
    assert not world.github.reviews, "nothing was posted"
    assert "Stopped" in world.github.comments[100], "the status says it stopped"


async def test_a_stop_reaches_an_ask_that_still_waits(world: World) -> None:
    waiting = await world.ask()
    async with world.sm.begin() as db:
        await store.request_stop(db, repo_id=3, pr_number=12)
    model = Model([])
    await world.drain(world.runner(model))
    assert (await world.row(waiting)).state == "stopped" and not model.orders, "it never starts"


async def test_a_restart_ends_the_run_and_the_next_process_starts_it_again(world: World) -> None:
    ask_id = await world.ask()
    first = Model([], wait_for_stop=True, cost=Decimal("0.30"))
    runner = world.runner(first)
    await world.started(runner, first)
    await runner.close()
    row = await world.row(ask_id)
    assert (row.state, row.cost_usd, row.reserved_usd) == ("queued", Decimal("0.30"), 0), (
        "it waits again and is charged only what it spent"
    )
    second = Model([review_text()])
    await world.drain(world.runner(second))
    row = await world.row(ask_id)
    assert (row.state, row.cost_usd) == ("done", Decimal("1.50")), "both runs are on its bill"
    assert second.orders[0].max_usd == Decimal("4.70") * Decimal("0.75"), (
        "the second run gets what is left of the limit"
    )
    assert len(world.github.comments) == 1, "the person sees one status comment"


async def test_a_run_that_does_not_end_in_time_is_charged_in_full(world: World) -> None:
    ask_id = await world.ask()
    model = Model([], hangs=True)
    runner = world.runner(model)
    runner.grace_s = 0.05
    await world.started(runner, model)
    await runner.close()
    row = await world.row(ask_id)
    assert (row.state, row.cost_usd) == ("failed", 5), "what it spent is unknown"
    assert "failed on our side" in world.github.comments[100], "the person is told"


async def test_a_post_github_fumbles_is_neither_lost_nor_doubled(world: World) -> None:
    ask_id = await world.ask()
    world.github.fail_posts = 1
    await world.drain(world.runner(Model([review_text()])))
    row = await world.row(ask_id)
    assert (row.state, row.cost_usd) == ("done", Decimal("1.20")), "the paid review arrives"
    assert len(world.github.reviews) == 1, "once"


async def test_github_failing_before_the_model_starts_costs_nothing(world: World) -> None:
    ask_id = await world.ask()
    runner = world.runner(Model([review_text()]))
    real = world.github.__class__.__call__

    def no_archive(request: httpx.Request) -> httpx.Response:
        if "/tarball/" in request.url.path:
            return httpx.Response(502)
        return real(world.github, request)

    async with httpx.AsyncClient(transport=httpx.MockTransport(no_archive)) as http:
        runner.http = http
        await world.drain(runner)
    row = await world.row(ask_id)
    assert (row.state, row.cost_usd) == ("queued", 0), "it tries again and nothing is charged"


async def test_an_ask_taken_for_lost_posts_nothing_more(world: World) -> None:
    ask_id = await world.ask()
    model = Model([], hangs=True)
    runner = world.runner(model)
    await world.started(runner, model)
    async with world.sm.begin() as db:
        lost = await store.take_lost(db, now=world.now + store.LEASE + timedelta(seconds=1))
    assert [ask.id for ask in lost] == [ask_id], "another process ended it"
    await asyncio.wait_for(asyncio.gather(*runner.tasks.values()), 5)
    assert (await world.row(ask_id)).cost_usd == 5, "it is charged once"
    assert not world.github.reviews, "the first process stops working on it"


async def test_a_review_that_could_pass_the_month_does_not_start(world: World) -> None:
    first = await world.ask()
    runner = world.runner(
        Model([review_text(), review_text()], cost=Decimal(4)), monthly_usd=Decimal(8)
    )
    await world.drain(runner)
    refused = await world.ask()
    await world.drain(runner)
    assert (await world.row(first)).state == "done", "5 of 8 dollars fits"
    assert (await world.row(refused)).state == "refused", "4 spent and 5 more could pass 8"
    assert "this month's limit of $8" in world.github.comments[101], "the person is told why"
    world.now = datetime(2027, 1, 1, tzinfo=UTC)
    later = await world.ask()
    await world.drain(runner)
    assert (await world.row(later)).state == "done", "a new month starts at zero"


async def test_money_a_running_ask_may_not_need_only_delays_the_next(world: World) -> None:
    await world.ask()
    model = Model([], wait_for_stop=True, cost=Decimal("0.10"))
    runner = world.runner(model, monthly_usd=Decimal(9))
    await world.started(runner, model)
    second = await world.ask(pr_number=13)
    await runner.sweep()
    await runner.tasks[second]
    assert (await world.row(second)).state == "queued", "5 are held and 5 more could pass 9"
    await runner.close()


async def test_asks_at_once_cannot_reserve_the_same_money(world: World) -> None:
    ids = [await world.ask(pr_number=n, repo_id=n) for n in (1, 2, 3)]

    async def claim(ask_id: uuid.UUID) -> object:
        async with world.sm.begin() as db:
            return await store.claim(
                db,
                ask_id,
                owner=uuid.uuid4(),
                now=world.now,
                max_usd=Decimal(5),
                monthly_usd=Decimal(10),
                max_running=6,
            )

    got = await asyncio.gather(*(claim(i) for i in ids))
    assert sorted(isinstance(g, GithubAskRow) for g in got) == [False, True, True], (
        "ten dollars hold two asks of five"
    )


async def test_one_review_at_a_time_on_a_pull_request(world: World) -> None:
    await world.ask()
    model = Model([], wait_for_stop=True)
    runner = world.runner(model)
    await runner.sweep()
    while not model.orders:
        await asyncio.sleep(0.01)
    second = await world.ask()
    await runner.sweep()
    await runner.tasks[second]
    assert (await world.row(second)).note == "already_running", "the second one is refused"
    await world.ask("stop")
    await world.drain(runner)


async def test_a_lost_ask_is_charged_in_full_and_said(world: World) -> None:
    ask_id = await world.ask()
    async with world.sm.begin() as db:
        await store.claim(
            db,
            ask_id,
            owner=uuid.uuid4(),
            now=world.now,
            max_usd=Decimal(5),
            monthly_usd=Decimal(150),
            max_running=6,
        )
    runner = world.runner(Model([]))
    await world.drain(runner)
    assert (await world.row(ask_id)).state == "running", "its process may still be alive"
    world.now += store.LEASE + timedelta(seconds=1)
    await world.drain(runner)
    row = await world.row(ask_id)
    assert (row.state, row.cost_usd) == ("failed", 5), "what it spent is unknown, so all counts"
    assert row.cost_estimated, "and is marked as a guess"
    assert "failed on our side" in world.github.comments[100], "the person is told"


async def test_a_crash_in_the_worker_is_charged_and_said(world: World) -> None:
    ask_id = await world.ask()
    await world.drain(world.runner(Model([], error=RuntimeError("boom"))))
    row = await world.row(ask_id)
    assert (row.state, row.cost_usd) == ("failed", 5), "an unknown cost counts in full"
    assert "boom" not in world.github.comments[100], "the reason stays with the operator"


@pytest.mark.parametrize(
    ("outcome", "words"),
    [("over_budget", "limit of $5"), ("timed_out", "45 minutes"), ("failed", "model run failed")],
)
async def test_a_run_without_a_result_says_why(world: World, outcome: Outcome, words: str) -> None:
    ask_id = await world.ask()
    await world.drain(world.runner(Model([], outcome=outcome)))
    assert words in world.github.comments[100], "the status comment gives the reason"
    row = await world.row(ask_id)
    assert (row.state, row.cost_usd) == (outcome, Decimal("1.20")), "its real cost is kept"


async def test_a_line_github_refuses_goes_in_the_text(world: World) -> None:
    world.github.refuse_lines = True
    await world.ask()
    await world.drain(world.runner(Model([review_text(FINDING), verdicts(False)])))
    assert len(world.github.reviews) == 1, "it is posted once"
    assert "Wrong sign" in world.github.reviews[0]["body"], "with the finding in its text"


async def test_github_being_down_leaves_the_ask_waiting(world: World) -> None:
    ask_id = await world.ask()
    world.github.down = True
    runner = world.runner(Model([review_text()]))
    await world.drain(runner)
    assert (await world.row(ask_id)).state == "queued", "the next pass tries again"
    world.github.down = False
    await world.drain(runner)
    assert (await world.row(ask_id)).state == "done", "and it runs then"


async def test_spend_adds_up_by_repo_person_model_and_month(world: World) -> None:
    runner = world.runner(Model([review_text(FINDING), verdicts(False)]), Model(["yes"]))
    await world.ask()
    await world.drain(runner)
    await world.ask("question", asker_id=6, asker_login="bo")
    await world.drain(runner)
    since = world.now - timedelta(days=1)

    async def spend(by: store.SpendBy) -> list[tuple[str, int, Decimal]]:
        async with world.sm() as db:
            rows = await store.spend(db, tenant_id=world.tenant_id, by=by, since=since)
        return [(r.name, r.asks, r.cost_usd) for r in rows]

    assert await spend("repo") == [("acme/model", 2, Decimal("3.60"))], "by repository"
    assert await spend("person") == [("ana", 1, Decimal("2.40")), ("bo", 1, Decimal("1.20"))], (
        "by the person who asked"
    )
    assert await spend("model") == [("m", 2, Decimal("3.60"))], "by model"
    assert await spend("month") == [("2026-12", 2, Decimal("3.60"))], "by month"
    assert [r[0].startswith("acme/model#12 ") for r in await spend("ask")] == [True, True], (
        "by single ask"
    )


async def test_spend_by_model_names_what_a_lost_run_cost(world: World) -> None:
    await world.ask()

    class Dies(Model):
        async def run(self, order: Order) -> Answer:
            self.error = RuntimeError("boom") if order.step == "check" else None
            return await super().run(order)

    await world.drain(world.runner(Dies([review_text(FINDING)])))
    async with world.sm() as db:
        rows = await store.spend(
            db, tenant_id=world.tenant_id, by="model", since=world.now - timedelta(days=1)
        )
    assert [(r.name, r.cost_usd, r.estimated) for r in rows] == [
        ("unknown (the run was lost)", Decimal("3.80"), True),
        ("m", Decimal("1.20"), False),
    ], "the two add up to the 5 dollars the month was charged"


async def test_a_deleted_person_leaves_only_the_costs(world: World) -> None:
    ask_id = await world.ask()
    await world.drain(world.runner(Model([review_text()])))
    async with world.sm.begin() as db:
        await store.forget_person(db, github_user_id=5)
    row = await world.row(ask_id)
    assert (row.asker_id, row.asker_login) == (0, "(deleted person)"), "the name is gone"
    assert (row.question, row.cost_usd) == ("", Decimal("1.20")), "the cost stays"


async def test_a_comment_delivered_twice_is_one_ask(world: World) -> None:
    await world.ask()
    async with world.sm.begin() as db:
        first = (await store.queued(db, limit=1))[0]
        again = await store.add(
            db,
            tenant_id=world.tenant_id,
            values=first.model_dump(
                include={
                    "kind",
                    "comment_key",
                    "installation_id",
                    "repo_id",
                    "repo_full_name",
                    "pr_number",
                    "asker_id",
                    "asker_login",
                    "question",
                    "comment_path",
                    "reply_to",
                }
            ),
        )
    assert again is False, "GitHub may deliver one comment more than once"
