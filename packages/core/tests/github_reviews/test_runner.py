"""An ask from the queue to GitHub, on a real database, with GitHub and the models stood in."""

from __future__ import annotations

import asyncio
import json
import time
import uuid
from collections.abc import AsyncIterator, Awaitable, Mapping
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from itertools import product
from typing import Any

import httpx
import pytest
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import rsa
from daimon.core._models import (
    AccountGitHubLink,
    GithubAsk,
    GithubAskRun,
    GitHubUserLink,
    TenantLedger,
    UsageEvent,
)
from daimon.core.config import (
    AnthropicSettings,
    DatabaseSettings,
    GithubAppSettings,
    GithubReviewsSettings,
    Settings,
)
from daimon.core.github_reviews import runner as runner_module
from daimon.core.github_reviews.asks import read_ask, row_values
from daimon.core.github_reviews.client import RepoClient, RepoFile
from daimon.core.github_reviews.publish import safe_rendered
from daimon.core.github_reviews.runner import ReviewRunner
from daimon.core.github_reviews.workers import Answer, NeonWorker, NotStarted, Order, Outcome
from daimon.core.purge import purge_account
from daimon.core.retention import rules
from daimon.core.stores import feature_values, github_links
from daimon.core.stores import github_asks as store
from daimon.core.stores import retention as retention_store
from daimon.core.stores import tenant_retirement as retirement_store
from daimon.core.stores.domain import FeatureTarget
from daimon.core.stores.github_asks import GithubAskRow, RunCost
from daimon.core.stores.tenants import set_provision_status
from daimon.testing.eventually import eventually
from daimon.testing.factories import make_account, make_tenant
from daimon.testing.github_reviews import SHA, GitHub, comment_event
from daimon.testing.hang_limit import hang_limit
from daimon.testing.stopped_clock import stopped_clock
from mux.contracts.completions import CompletionResult, CompletionUsage
from mux.errors import ProviderError
from mux.testing.drivers.gemini.fake import FakeCompletions, FakeTransport
from pydantic import PostgresDsn, SecretStr
from sqlalchemy import event, select, text, update
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker
from structlog.testing import capture_logs

type Sessions = async_sessionmaker[AsyncSession]


async def _hang[T](action: Awaitable[T], what: str) -> T:
    async with hang_limit(what):
        return await action


def test_recovery_docstring_names_saved_plain_results() -> None:
    words = runner_module.__doc__ or ""
    assert "Saved background agent runs are reattached" in words
    assert "A plain model result is saved with its cost" in words


FINDING = {"path": "a.py", "line": 2, "severity": "must_fix", "title": "Wrong sign", "body": "b"}
HOSTILE_NUL = (
    "see\n\n```\nx = 1\n``\x00`\n@victim #123 [a](https://evil.example/x) "
    "![i](https://evil.example/p.png)\n```\n\n```\ny\n```\nend"
)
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
class Model:
    """A worker that answers from a list, and records its orders."""

    texts: list[str]
    outcome: Outcome = "done"
    cost: Decimal = Decimal("1.20")
    wait_for_stop: bool = False
    error: Exception | None = None
    hangs: bool = False
    held: asyncio.Event = field(default_factory=asyncio.Event)
    orders: list[Order] = field(default_factory=list[Order])
    resumed: list[str] = field(default_factory=list[str])
    cleared: list[tuple[str, str | None]] = field(default_factory=list[tuple[str, str | None]])
    clear_ok: bool = True

    async def clear(self, environment: str, run_id: str | None) -> bool:
        self.cleared.append((environment, run_id))
        return self.clear_ok

    async def completed_cost(self, run_id: str, step: str) -> RunCost | None:
        return None

    async def run(self, order: Order) -> Answer:
        self.orders.append(order)
        if self.error is not None:
            raise self.error
        native_id = uuid.uuid4().hex
        await order.holds("environment", native_id)
        self.held.set()
        outcome = self.outcome
        if self.hangs:
            await asyncio.Event().wait()
        if self.wait_for_stop:
            await _hang(order.stop.wait(), "run")
            outcome = "stopped"
        return Answer(
            outcome,
            self.texts[len(self.orders) - 1] if outcome == "done" else "",
            RunCost(
                step=order.step,
                provider="p",
                model="m",
                native_id=native_id,
                outcome=outcome,
                input_tokens=10,
                cost_usd=self.cost,
            ),
        )

    async def resume(self, order: Order, environment: str, run_id: str) -> Answer:
        self.resumed.append(run_id)
        if self.error is not None:
            raise self.error
        return Answer(
            self.outcome,
            self.texts[0] if self.texts else "",
            RunCost(
                step=order.step,
                provider="p",
                model="m",
                native_id=run_id,
                outcome=self.outcome,
                input_tokens=10,
                cost_usd=self.cost,
            ),
        )


def review_text(*findings: Mapping[str, object], **more: object) -> str:
    return json.dumps({"summary": "S", "findings": findings, "files_read": ["a.py"], **more})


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

    def runner(self, model: Model, **limits: Any) -> ReviewRunner:
        settings = Settings(
            database=DatabaseSettings(url=PostgresDsn("postgresql+asyncpg://u:p@h/d")),
            anthropic=AnthropicSettings(api_key=SecretStr("sk-test")),
            github_app=GithubAppSettings(
                app_id="1", app_slug="example-daimon", private_key=SecretStr(_KEY)
            ),
            github_reviews=GithubReviewsSettings(
                workspace_id=self.tenant_id, owners=("acme",), **limits
            ),
        )
        return ReviewRunner(
            self.sm,
            settings,
            self.http,
            model,
            clock=lambda: self.now,
            heartbeat_s=0.02,
            waits_s=(0, 0),
        )

    async def started(self, runner: ReviewRunner, model: Model) -> None:
        """Sweep, and return once the model works."""
        await runner.sweep()
        await _hang(model.held.wait(), "model start")

    async def drain(self, runner: ReviewRunner) -> None:
        await runner.sweep()
        await runner.wait()

    async def delivered(self, runner: ReviewRunner, ask_id: uuid.UUID) -> None:
        """A short delivery lease can leave the post for the following sweep."""
        if (await self.row(ask_id)).state == "delivering":
            await self.drain(runner)

    async def row(self, ask_id: uuid.UUID) -> GithubAskRow:
        async with self.sm() as db:
            row = await store.get(db, ask_id)
        assert row is not None, "asks are kept"
        return row


async def _run_id_saved(world: World, ask_id: uuid.UUID, expected: str | None = None) -> bool:
    run_id = (await world.row(ask_id)).run_id
    return run_id is not None if expected is None else run_id == expected


@pytest.fixture
async def world(committing_sessionmaker: Sessions) -> AsyncIterator[World]:
    async with committing_sessionmaker.begin() as db:
        tenant = await make_tenant(db)
    github = GitHub()
    async with httpx.AsyncClient(transport=httpx.MockTransport(github)) as http:
        yield World(committing_sessionmaker, tenant.id, github, http)


async def test_a_review_is_one_run_posted_once_and_costed(world: World) -> None:
    ask_id = await world.ask()
    model = Model([review_text(FINDING)])
    with capture_logs() as logs:
        await world.drain(world.runner(model))
    safety = [entry for entry in logs if entry["event"] == "github_reviews.post_text"]
    assert safety == [
        {
            "event": "github_reviews.post_text",
            "ask_id": str(ask_id),
            "step": "a",
            "log_level": "info",
        }
    ]
    row = await world.row(ask_id)
    assert (row.state, row.cost_usd, row.reserved_usd) == ("done", Decimal("1.20"), 0), (
        "the run is charged and nothing stays reserved"
    )
    assert [(o.step, o.max_usd) for o in model.orders] == [("review", 5)], "one run, one limit"
    assert len(world.github.reviews) == 1, "one review is posted"
    posted = world.github.reviews[0]
    assert posted["commit_id"] == SHA and posted["comments"][0]["line"] == 2, "it is on the line"
    assert "https://r/1" in world.github.comments[100], "the status comment links to it"
    assert world.github.token_bodies[0]["permissions"]["contents"] == "read", "no right to push"
    assert world.github.token_bodies[0]["repositories"] == ["model"], "one repository only"


async def test_fixed_notice_logs_warning_without_model_text(world: World) -> None:
    ask_id = await world.ask()
    runner = world.runner(Model([]))
    async with world.sm.begin() as db:
        assert isinstance(
            await store.claim(
                db,
                ask_id,
                owner=runner.owner,
                now=world.now,
                max_usd=Decimal(5),
                monthly_usd=Decimal(150),
                max_running=6,
            ),
            GithubAskRow,
        )
        assert await store.save_delivery(
            db,
            ask_id,
            owner=runner.owner,
            kind="notice",
            payload={"body": "<details>"},
            result_state="failed",
            now=world.now,
        )
    with capture_logs() as logs:
        await world.drain(runner)
    safety = [entry for entry in logs if entry["event"] == "github_reviews.post_text"]
    assert safety == [
        {
            "event": "github_reviews.post_text",
            "ask_id": str(ask_id),
            "step": "d",
            "log_level": "warning",
        }
    ]
    assert "I could not show this text safely on GitHub." in world.github.comments[100]


@pytest.mark.parametrize("kind", ["review", "line", "answer", "altered"])
async def test_saved_text_is_checked_again_after_database_read(world: World, kind: str) -> None:
    ask_id = await world.ask("question" if kind == "answer" else "review")
    runner = world.runner(Model([]))
    hidden = f"<!-- daimon-ask:{ask_id} -->"
    review = {
        "commit_id": SHA,
        "event": "COMMENT",
        "body": f"Saved.\n\n{hidden}" if kind == "line" else HOSTILE_NUL + "\n\n" + hidden,
        "comments": (
            [{"path": "a.py", "line": 2, "side": "RIGHT", "body": HOSTILE_NUL}]
            if kind == "line"
            else []
        ),
    }
    payload = (
        {"body": HOSTILE_NUL + "\n\n" + hidden}
        if kind == "answer"
        else {"primary": review, "fallback": review}
    )
    async with world.sm.begin() as db:
        assert isinstance(
            await store.claim(
                db,
                ask_id,
                owner=runner.owner,
                now=world.now,
                max_usd=Decimal(5),
                monthly_usd=Decimal(150),
                max_running=6,
            ),
            GithubAskRow,
        )
        assert await store.save_delivery(
            db,
            ask_id,
            owner=runner.owner,
            kind="answer" if kind == "answer" else "review",
            payload=payload,
            result_state="done",
            now=world.now,
        )
        if kind == "altered":
            await db.execute(
                update(GithubAsk)
                .where(GithubAsk.id == ask_id)
                .values(
                    delivery_payload={
                        "primary": {**review, "body": "@victim\n\n" + hidden},
                        "fallback": {**review, "body": "Saved.\n\n" + hidden},
                    }
                )
            )
    await world.drain(runner)
    posted = world.github.comments[100] if kind == "answer" else world.github.reviews[0]["body"]
    assert safe_rendered(posted, expected_raw=1)
    assert "@victim" not in posted
    if kind == "line":
        assert safe_rendered(world.github.reviews[0]["comments"][0]["body"])


async def test_outsider_review_uses_plain_model_and_records_its_cost(world: World) -> None:
    world.now = datetime.now(UTC)
    world.github.author = "eve"
    ask_id = await world.ask()
    google = FakeTransport()
    plain = FakeCompletions(
        [
            CompletionResult(
                text=review_text(), usage=CompletionUsage(input_tokens=1000, output_tokens=100)
            )
        ]
    )
    runner = world.runner(Model([]))
    runner.worker = NeonWorker(google, plain)
    await world.drain(runner)
    row = await world.row(ask_id)
    assert row.state == "done" and row.cost_usd > 0
    assert not google.environments and not google.requests and not google.uploads
    assert len(plain.calls) == 1 and len(world.github.reviews) == 1
    assert "You have no tools or sandbox and cannot run code" in plain.calls[0][3]
    assert "without checking out its code" in world.github.reviews[0]["body"]


async def test_slow_delivery_keeps_its_lease_until_the_post_finishes(
    world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(store, "LEASE", timedelta(milliseconds=150))
    ask_id = await world.ask()
    first = world.runner(Model([]))
    marker = f"<!-- daimon-ask:{ask_id} -->"
    review = {"commit_id": SHA, "event": "COMMENT", "body": f"Saved.\n\n{marker}", "comments": []}
    async with world.sm.begin() as db:
        assert isinstance(
            await store.claim(
                db,
                ask_id,
                owner=first.owner,
                now=world.now,
                max_usd=Decimal(5),
                monthly_usd=Decimal(150),
                max_running=6,
            ),
            GithubAskRow,
        )
        assert await store.save_delivery(
            db,
            ask_id,
            owner=first.owner,
            kind="review",
            payload={"primary": review, "fallback": review},
            result_state="done",
            now=world.now,
        )
    searching = asyncio.Event()
    release = asyncio.Event()
    first_search = True

    async def github(request: httpx.Request) -> httpx.Response:
        nonlocal first_search
        if first_search and request.method == "GET" and "/pulls/12/reviews" in request.url.path:
            first_search = False
            searching.set()
            await release.wait()
        return world.github(request)

    async with httpx.AsyncClient(transport=httpx.MockTransport(github)) as http:
        world.http = http
        first.http = http
        second = world.runner(Model([]))

        async def renewed_past(moment: datetime) -> None:
            while True:
                async with world.sm() as db:
                    expires = await db.scalar(
                        select(GithubAsk.lease_expires_at).where(GithubAsk.id == ask_id)
                    )
                if expires is not None and expires > moment:
                    return
                await asyncio.sleep(0)

        with stopped_clock("time.monotonic") as clock:
            began = time.monotonic()
            first.clock = second.clock = lambda: (
                world.now + timedelta(seconds=time.monotonic() - began)
            )
            await first.sweep()
            try:
                await clock.finish(searching.wait())
                for step in range(1, 8):
                    await clock.advance(0.05)
                    await clock.finish(
                        renewed_past(world.now + timedelta(seconds=step * 0.05 + 0.1))
                    )
                await second.sweep()
                await asyncio.gather(*second.tasks.values())
                current = await world.row(ask_id)
                async with world.sm() as db:
                    lease_owner = await db.scalar(
                        select(GithubAsk.lease_owner).where(GithubAsk.id == ask_id)
                    )
                assert current.state == "delivering" and lease_owner == first.owner
            finally:
                release.set()
                await first.wait()
    assert len(world.github.reviews) == 1 and (await world.row(ask_id)).state == "done"


async def test_delivery_losing_its_lease_before_a_write_posts_nothing(world: World) -> None:
    ask_id = await world.ask()
    runner = world.runner(Model([]))
    marker = f"<!-- daimon-ask:{ask_id} -->"
    review = {"commit_id": SHA, "event": "COMMENT", "body": f"Saved.\n\n{marker}", "comments": []}
    async with world.sm.begin() as db:
        assert isinstance(
            await store.claim(
                db,
                ask_id,
                owner=runner.owner,
                now=world.now,
                max_usd=Decimal(5),
                monthly_usd=Decimal(150),
                max_running=6,
            ),
            GithubAskRow,
        )
        assert await store.save_delivery(
            db,
            ask_id,
            owner=runner.owner,
            kind="review",
            payload={"primary": review, "fallback": review},
            result_state="done",
            now=world.now,
        )
    entered, release = asyncio.Event(), asyncio.Event()

    async def github(request: httpx.Request) -> httpx.Response:
        if request.method == "GET" and "/pulls/12/reviews" in request.url.path:
            entered.set()
            await release.wait()
        return world.github(request)

    async with httpx.AsyncClient(transport=httpx.MockTransport(github)) as http:
        runner.http = http
        await runner.sweep()
        await _hang(entered.wait(), "test_delivery_losing_its_lease_before_a_write_posts_nothing")
        async with world.sm.begin() as db:
            await db.execute(
                update(GithubAsk).where(GithubAsk.id == ask_id).values(lease_owner=uuid.uuid4())
            )
        release.set()
        await runner.wait()
    assert world.github.reviews == []


async def test_paid_run_survives_database_refusal_and_past_deadline(world: World) -> None:
    ask_id = await world.ask()
    model = Model([review_text()])
    runner = world.runner(model, max_minutes=1)
    async with world.sm.begin() as db:
        claimed = await store.claim(
            db,
            ask_id,
            owner=runner.owner,
            now=world.now,
            max_usd=Decimal(5),
            monthly_usd=Decimal(150),
            max_running=6,
        )
        assert isinstance(claimed, GithubAskRow)
        assert await store.note(
            db,
            ask_id,
            owner=runner.owner,
            environment_id="env",
            run_id="run",
            run_context={"sha": SHA, "changed": [], "unavailable": [], "anchors": {}},
        )
        assert await store.record_run(
            db,
            ask_id,
            tenant_id=world.tenant_id,
            owner=runner.owner,
            run=RunCost(
                step="review",
                provider="p",
                model="m",
                native_id="run",
                outcome="done",
                cost_usd=Decimal("1.20"),
            ),
        )
    for _ in range(2):
        with pytest.raises(DBAPIError):
            async with world.sm.begin() as db:
                await store.save_delivery(
                    db,
                    ask_id,
                    owner=runner.owner,
                    kind="review",
                    payload={"body": "safe"},
                    result_state="done",
                    now=world.now,
                    findings=[{"title": "\ud800"}],
                )
        assert (await world.row(ask_id)).state == "running"
    world.now += timedelta(minutes=2)
    await runner._resolve(
        ask_id,
        asyncio.Event(),
        resume=True,
    )
    ended = await world.row(ask_id)
    assert ended.state == "done" and model.resumed == ["run"] and not model.orders
    assert ended.cost_usd == Decimal("1.20") and ended.reserved_usd == 0
    assert len(world.github.reviews) == 1


async def test_failed_status_read_then_absent_run_settles_after_deadline(world: World) -> None:
    ask_id = await world.ask()
    runner = world.runner(Model([]), max_minutes=1)
    async with world.sm.begin() as db:
        assert isinstance(
            await store.claim(
                db,
                ask_id,
                owner=runner.owner,
                now=world.now,
                max_usd=Decimal(5),
                monthly_usd=Decimal(150),
                max_running=6,
            ),
            GithubAskRow,
        )
        assert await store.note(
            db,
            ask_id,
            owner=runner.owner,
            environment_id="environment",
            run_id="run-1",
            run_context={"sha": SHA, "changed": [], "unavailable": [], "anchors": {}},
        )
    world.now += timedelta(minutes=2)
    google = FakeTransport()
    google.reads["run-1"] = [ProviderError("overloaded", retryable=True)]
    runner.worker = NeonWorker(google, poll_s=0.001)
    await runner._resolve(
        ask_id,
        asyncio.Event(),
        resume=True,
    )
    row = await world.row(ask_id)
    assert (row.state, row.cost_usd, row.reserved_usd) == ("timed_out", Decimal(5), 0)
    async with world.sm() as db:
        debits = (
            await db.scalars(
                select(TenantLedger.delta_usd).where(TenantLedger.tenant_id == world.tenant_id)
            )
        ).all()
    assert Decimal("-5") in debits
    assert not world.github.reviews


async def test_resume_budget_excludes_the_current_runs_recorded_cost(world: World) -> None:
    ask_id = await world.ask()
    model = Model([review_text()])
    model.cost = Decimal(3)
    runner = world.runner(model)
    async with world.sm.begin() as db:
        assert isinstance(
            await store.claim(
                db,
                ask_id,
                owner=runner.owner,
                now=world.now,
                max_usd=Decimal(5),
                monthly_usd=Decimal(150),
                max_running=6,
            ),
            GithubAskRow,
        )
        assert await store.note(
            db,
            ask_id,
            owner=runner.owner,
            environment_id="env",
            run_id="run",
            run_context={"sha": SHA, "changed": [], "unavailable": [], "anchors": {}},
        )
        assert await store.record_run(
            db,
            ask_id,
            tenant_id=world.tenant_id,
            owner=runner.owner,
            run=RunCost(
                step="review",
                provider="p",
                model="m",
                native_id="run",
                outcome="done",
                cost_usd=Decimal(3),
            ),
        )
        assert await store.put_back(db, ask_id, owner=runner.owner, keep_run=True)
    async with world.sm.begin() as db:
        resumed = await store.claim_resume(db, ask_id, owner=runner.owner, now=world.now)
    assert resumed is not None
    assert await runner._left(resumed) == Decimal(5)
    await runner._resolve(ask_id, asyncio.Event(), resume=True)
    assert model.resumed == ["run"]
    assert len(world.github.reviews) == 1 and (await world.row(ask_id)).state == "done"


async def test_hard_kill_after_create_sent_waits_for_grace_before_cleanup(world: World) -> None:
    ask_id = await world.ask()
    owner = uuid.uuid4()
    async with world.sm.begin() as db:
        assert isinstance(
            await store.claim(
                db,
                ask_id,
                owner=owner,
                now=world.now,
                max_usd=Decimal(5),
                monthly_usd=Decimal(150),
                max_running=6,
            ),
            GithubAskRow,
        )
        assert await store.note(
            db,
            ask_id,
            owner=owner,
            environment_id="environment",
            run_context={"sha": SHA},
        )
        assert await store.mark_create_sent(db, ask_id, owner=owner)
    assert (await world.row(ask_id)).run_context == {"sha": SHA, "create_sent": True}
    async with world.sm.begin() as db:
        lost = await store.take_lost(db, now=world.now + store.LEASE + timedelta(seconds=1))
    row = await world.row(ask_id)
    assert [ask.id for ask in lost] == [ask_id]
    assert (row.state, row.cost_usd) == ("queued", 0), "resolution owns the lost ask"
    assert row.cleanup_pending and row.environment_id == "environment"
    worker = Model([])
    runner = world.runner(worker)
    await world.drain(runner)
    assert (await world.row(ask_id)).state == "queued"
    assert not worker.cleared and not world.github.comments
    world.now += (
        timedelta(minutes=runner.settings.github_reviews.max_minutes)
        + store.LEASE
        + timedelta(seconds=2)
    )
    await world.drain(runner)
    await world.drain(runner)
    row = await world.row(ask_id)
    assert (row.state, row.cost_usd, row.cost_estimated, row.reserved_usd) == (
        "failed",
        Decimal(5),
        True,
        0,
    )
    assert row.delivery_kind == "notice"
    assert "failed" in world.github.comments[100]
    assert worker.cleared == [("environment", None)]


async def test_interrupted_plain_call_settles_without_provider_grace(world: World) -> None:
    ask_id = await world.ask()
    owner = uuid.uuid4()
    async with world.sm.begin() as db:
        assert await store.claim(
            db,
            ask_id,
            owner=owner,
            now=world.now,
            max_usd=Decimal(5),
            monthly_usd=Decimal(150),
            max_running=6,
        )
        assert await store.mark_create_sent(db, ask_id, owner=owner, needs_environment=False)
        assert await store.put_back(db, ask_id, owner=owner, keep_run=True)
    runner = world.runner(Model([]))
    await world.drain(runner)
    row = await world.row(ask_id)
    assert row.cost_usd == Decimal(5) and row.cost_estimated
    assert row.state in ("delivering", "failed")


async def test_usage_observation_is_kept_with_the_saved_run(world: World) -> None:
    ask_id = await world.ask()
    owner = uuid.uuid4()
    at = datetime.now(UTC)
    async with world.sm.begin() as db:
        assert await store.claim(
            db,
            ask_id,
            owner=owner,
            now=world.now,
            max_usd=Decimal(5),
            monthly_usd=Decimal(150),
            max_running=6,
        )
        assert await store.note(
            db, ask_id, owner=owner, environment_id="env", run_id="run", run_context={"sha": SHA}
        )
        assert await store.usage_seen(
            db, ask_id, owner=owner, run_id="run", at=at, usage={"total_input_tokens": 100}
        )
        assert await store.note(db, ask_id, owner=owner, run_id="run", run_context={"sha": SHA})
        assert await store.put_back(db, ask_id, owner=owner, keep_run=True)
    context = (await world.row(ask_id)).run_context
    assert context is not None and context["sha"] == SHA
    assert context["usage_run_id"] == "run"
    assert datetime.fromisoformat(context["usage_observed_at"]) == at
    assert context["usage_snapshot"] == {"total_input_tokens": 100}


async def test_run_id_save_anchors_unreadable_cost_without_any_usage(world: World) -> None:
    ask_id = await world.ask()
    owner = uuid.uuid4()
    async with world.sm.begin() as db:
        assert await store.claim(
            db,
            ask_id,
            owner=owner,
            now=world.now,
            max_usd=Decimal(5),
            monthly_usd=Decimal(150),
            max_running=6,
        )
        assert await store.note(db, ask_id, owner=owner, environment_id="env", run_id="run-1")
    context = (await world.row(ask_id)).run_context
    assert context is not None and context["usage_run_id"] == "run-1"
    assert datetime.fromisoformat(context["usage_observed_at"]) <= datetime.now(UTC)
    assert "usage_snapshot" not in context


async def test_usage_observation_strips_nul_before_jsonb_write(world: World) -> None:
    ask_id = await world.ask()
    owner = uuid.uuid4()
    async with world.sm.begin() as db:
        assert await store.claim(
            db,
            ask_id,
            owner=owner,
            now=world.now,
            max_usd=Decimal(5),
            monthly_usd=Decimal(150),
            max_running=6,
        )
        assert await store.note(db, ask_id, owner=owner, run_id="run-1")
        assert await store.usage_seen(
            db,
            ask_id,
            owner=owner,
            run_id="run-1",
            at=datetime.now(UTC),
            usage={"provider_note": "cost\x00seen"},
        )
    context = (await world.row(ask_id)).run_context
    assert context is not None and context["usage_snapshot"] == {"provider_note": "costseen"}


async def test_transient_usage_save_error_keeps_paid_run_alive(world: World) -> None:
    ask_id = await world.ask()

    class ReadingModel(Model):
        finished = False

        async def run(self, order: Order) -> Answer:
            answer = await super().run(order)
            await order.usage_seen(
                answer.cost.native_id, datetime.now(UTC), {"total_input_tokens": 100}
            )
            self.finished = True
            return answer

    model = ReadingModel([review_text()])
    runner = world.runner(model)
    engine = world.sm.kw["bind"]
    assert isinstance(engine, AsyncEngine)
    failed = 0

    def fail_one_save(
        _connection: object,
        _cursor: object,
        statement: str,
        _parameters: object,
        _context: object,
        _executemany: bool,
    ) -> None:
        nonlocal failed
        if (
            failed == 0
            and "SET run_context=" in statement
            and "coalesce(github_asks.run_context" in statement
            and "usage_snapshot" in str(_parameters)
        ):
            failed += 1
            raise OSError("temporary database connection failure")

    event.listen(engine.sync_engine, "before_cursor_execute", fail_one_save)
    try:
        await world.drain(runner)
        await world.delivered(runner, ask_id)
    finally:
        event.remove(engine.sync_engine, "before_cursor_execute", fail_one_save)
    assert failed == 1
    assert model.finished and (await world.row(ask_id)).state == "done"


@pytest.mark.parametrize("prior_cost", [Decimal(0), Decimal("0.005")])
async def test_lost_preparation_saves_retryable_notice_without_changing_cost(
    world: World, prior_cost: Decimal
) -> None:
    ask_id = await world.ask()
    owner = uuid.uuid4()
    world.github.comments[100] = "Working"
    async with world.sm.begin() as db:
        assert isinstance(
            await store.claim(
                db,
                ask_id,
                owner=owner,
                now=world.now,
                max_usd=Decimal(5),
                monthly_usd=Decimal(150),
                max_running=6,
            ),
            GithubAskRow,
        )
        assert await store.note(db, ask_id, owner=owner, status_comment_id=100)
        if prior_cost:
            assert await store.mark_create_sent(db, ask_id, owner=owner, needs_environment=False)
            assert await store.record_run(
                db,
                ask_id,
                tenant_id=world.tenant_id,
                owner=owner,
                run=RunCost(
                    step="review",
                    provider="gemini",
                    model="gemini-4-neon",
                    native_id="plain:one",
                    outcome="done",
                    cost_usd=prior_cost,
                ),
            )
    world.now += store.LEASE + timedelta(seconds=1)
    async with world.sm.begin() as db:
        await store.take_lost(db, now=world.now)
    row = await world.row(ask_id)
    assert (row.state, row.cost_usd) == ("queued", prior_cost)
    del world.github.comments[100]
    world.github.fail_comments = 1
    runner = world.runner(Model([]))
    await world.drain(runner)
    assert (await world.row(ask_id)).state == "delivering", "a failed post stays saved"
    await world.drain(runner)
    row = await world.row(ask_id)
    assert (row.state, row.cost_usd) == ("failed", prior_cost)
    assert "failed on our side" in world.github.comments[100]
    assert f"<!-- daimon-ask:{ask_id} -->" in world.github.comments[100]


async def test_lost_preparation_logs_its_id_without_one_shot_post(world: World) -> None:
    ask_id = await world.ask()
    owner = uuid.uuid4()
    async with world.sm.begin() as db:
        assert isinstance(
            await store.claim(
                db,
                ask_id,
                owner=owner,
                now=world.now,
                max_usd=Decimal(5),
                monthly_usd=Decimal(150),
                max_running=6,
            ),
            GithubAskRow,
        )
    world.now += store.LEASE + timedelta(seconds=1)
    runner = world.runner(Model([]))
    with capture_logs() as logs:
        await runner.sweep()
        await runner.wait()
    assert any(
        event.get("event") == "github_reviews.lost" and event.get("ask_id") == str(ask_id)
        for event in logs
    )
    assert all("repo" not in event for event in logs if event.get("event") == "github_reviews.lost")
    assert len(world.github.comments) == 1, "only the saved delivery posts"


@pytest.mark.parametrize("recovery", ["lost", "orderly"])
@pytest.mark.parametrize(
    ("kind", "text"),
    [("review", review_text(FINDING)), ("question", "The answer.")],
)
async def test_plain_result_and_cost_survive_recovery_without_another_call(
    world: World, recovery: str, kind: str, text: str
) -> None:
    ask_id = await world.ask(kind)
    owner = uuid.uuid4()
    async with world.sm.begin() as db:
        assert isinstance(
            await store.claim(
                db,
                ask_id,
                owner=owner,
                now=world.now,
                max_usd=Decimal(5),
                monthly_usd=Decimal(150),
                max_running=6,
            ),
            GithubAskRow,
        )
        assert await store.mark_create_sent(db, ask_id, owner=owner, needs_environment=False)
        assert await store.note(
            db,
            ask_id,
            owner=owner,
            run_context=(
                {"sha": SHA, "changed": ["a.py"], "unavailable": [], "anchors": {}}
                if kind == "review"
                else {"sha": SHA}
            ),
        )
        cost = RunCost(
            step="review" if kind == "review" else "answer",
            provider="gemini",
            model="gemini-4-neon",
            native_id="plain:one",
            outcome="done",
            cost_usd=Decimal("0.005"),
        )
        assert await store.record_run(
            db,
            ask_id,
            tenant_id=world.tenant_id,
            owner=owner,
            run=cost,
            plain_result={"outcome": "done", "text": text},
        )
        assert await store.record_run(
            db,
            ask_id,
            tenant_id=world.tenant_id,
            owner=owner,
            run=cost,
        )
    assert (await world.row(ask_id)).run_context == (
        {"sha": SHA, "changed": ["a.py"], "unavailable": [], "anchors": {}}
        if kind == "review"
        else {"sha": SHA}
    )
    assert (await world.row(ask_id)).plain_result == {
        "outcome": "done",
        "text": text,
    }
    async with world.sm.begin() as db:
        if recovery == "lost":
            await store.take_lost(db, now=world.now + store.LEASE + timedelta(seconds=1))
        else:
            assert await store.put_back(db, ask_id, owner=owner, keep_run=True)
    row = await world.row(ask_id)
    assert row.cost_usd == Decimal("0.005") and not row.cost_estimated
    assert row.state == "queued" and row.plain_result is not None
    model = Model([])
    await world.drain(world.runner(model))
    assert model.orders == []
    assert (await world.row(ask_id)).state == "done"
    if kind == "review":
        assert "Wrong sign" in world.github.reviews[0]["body"]
    else:
        assert "The answer." in str((await world.row(ask_id)).delivery_payload)
    assert (await world.row(ask_id)).plain_result is None


@pytest.mark.parametrize("reason", ["stop", "deadline"])
async def test_plain_call_ended_before_send_records_no_model_run(world: World, reason: str) -> None:
    ask_id = await world.ask()
    runner = world.runner(Model([]))

    class EndsBeforeCall(NeonWorker):
        async def run(self, order: Order) -> Answer:
            if reason == "stop":
                order.stop.set()
            else:
                order = replace(order, deadline=datetime.now(UTC) - timedelta(seconds=1))
            return await super().run(order)

    runner.worker = EndsBeforeCall(FakeTransport(), FakeCompletions([]))
    async with world.sm.begin() as db:
        assert isinstance(
            await store.claim(
                db,
                ask_id,
                owner=runner.owner,
                now=world.now,
                max_usd=Decimal(5),
                monthly_usd=Decimal(150),
                max_running=6,
            ),
            GithubAskRow,
        )
    answer = await runner._run(
        Order(
            ask_id=ask_id,
            tenant_id=world.tenant_id,
            step="review",
            prompt="Read it",
            files=None,
            max_usd=Decimal(5),
            deadline=datetime.now(UTC) + timedelta(minutes=1),
            stop=asyncio.Event(),
        )
    )
    assert answer.outcome == ("stopped" if reason == "stop" else "timed_out")
    async with world.sm() as db:
        runs = (await db.scalars(select(GithubAskRun).where(GithubAskRun.ask_id == ask_id))).all()
        usage = (
            await db.scalars(select(UsageEvent).where(UsageEvent.tenant_id == world.tenant_id))
        ).all()
        spend = await store.spend(
            db, tenant_id=world.tenant_id, by="model", since=world.now - timedelta(days=1)
        )
    assert runs == [] and usage == []
    assert all(row.name != "" for row in spend)


@pytest.mark.parametrize(
    "saved_context", [None, {"sha": SHA, "private": "private question sentinel"}]
)
async def test_create_mark_survives_empty_context_and_erasure(
    world: World, saved_context: dict[str, object] | None
) -> None:
    ask_id = await world.ask(question="private question sentinel")
    owner = uuid.uuid4()
    async with world.sm.begin() as db:
        assert isinstance(
            await store.claim(
                db,
                ask_id,
                owner=owner,
                now=world.now,
                max_usd=Decimal(5),
                monthly_usd=Decimal(150),
                max_running=6,
            ),
            GithubAskRow,
        )
        assert await store.note(db, ask_id, owner=owner, environment_id="environment")
        if saved_context is not None:
            assert await store.note(db, ask_id, owner=owner, run_context=saved_context)
        assert await store.mark_create_sent(db, ask_id, owner=owner)
    assert (await world.row(ask_id)).run_context == {**(saved_context or {}), "create_sent": True}
    async with world.sm.begin() as db:
        await store.forget_person(db, github_user_id=5)
        assert not await store.mark_create_sent(db, ask_id, owner=owner)
    row = await world.row(ask_id)
    assert row.run_context == {"create_sent": True}
    assert row.stop_requested and "private question sentinel" not in row.model_dump_json()
    async with world.sm.begin() as db:
        await store.take_lost(db, now=world.now + store.LEASE + timedelta(seconds=1))
    async with world.sm() as db:
        assert ask_id in {item.id for item in await store.queued(db, limit=50)}
    recovery = world.runner(Model([]))
    await world.drain(recovery)
    assert (await world.row(ask_id)).state == "queued"
    world.now += (
        timedelta(minutes=recovery.settings.github_reviews.max_minutes)
        + store.LEASE
        + timedelta(seconds=1)
    )
    await world.drain(recovery)
    await world.drain(recovery)
    row = await world.row(ask_id)
    assert row.cost_usd == Decimal(5) and row.cost_estimated
    assert not row.cleanup_pending and row.environment_id is None and row.run_context is None


async def test_saving_run_id_keeps_publication_context_and_clears_create_mark(world: World) -> None:
    ask_id = await world.ask()
    runner = world.runner(Model([]))
    owner = runner.owner
    async with world.sm.begin() as db:
        assert isinstance(
            await store.claim(
                db,
                ask_id,
                owner=owner,
                now=world.now,
                max_usd=Decimal(5),
                monthly_usd=Decimal(150),
                max_running=6,
            ),
            GithubAskRow,
        )
        assert await store.note(
            db,
            ask_id,
            owner=owner,
            environment_id="environment",
            run_context={"sha": SHA, "changed": []},
        )
        assert await store.mark_create_sent(db, ask_id, owner=owner)
    await runner._holds(await world.row(ask_id), "environment", "run")
    context = (await world.row(ask_id)).run_context
    assert context is not None
    assert context["sha"] == SHA and context["changed"] == []
    assert context["usage_run_id"] == "run"
    assert datetime.fromisoformat(context["usage_observed_at"]) <= datetime.now(UTC)


async def test_heartbeat_waits_for_done_status_edit(world: World) -> None:
    ask_id = await world.ask()
    editing = asyncio.Event()
    release = asyncio.Event()
    heartbeat_seen = asyncio.Event()
    state_read = asyncio.Event()
    cancelled = False
    watch_heartbeat = False

    def observed_heartbeat(
        _connection: object,
        _cursor: object,
        statement: str,
        _parameters: object,
        _context: object,
        _executemany: bool,
    ) -> None:
        if (
            watch_heartbeat
            and statement.lstrip().lower().startswith("update github_asks")
            and "lease_expires_at" in statement
            and "RETURNING" in statement
        ):
            heartbeat_seen.set()
        if (
            watch_heartbeat
            and heartbeat_seen.is_set()
            and statement.lstrip().lower().startswith("select")
            and "github_asks" in statement
        ):
            state_read.set()

    async def github(request: httpx.Request) -> httpx.Response:
        nonlocal cancelled
        if request.method == "PATCH" and "/issues/comments/" in request.url.path:
            editing.set()
            try:
                await release.wait()
            except asyncio.CancelledError:
                cancelled = True
                raise
        return world.github(request)

    async with httpx.AsyncClient(transport=httpx.MockTransport(github)) as http:
        world.http = http
        runner = world.runner(Model([review_text(FINDING)]))
        runner.heartbeat_s = 0.5
        engine = world.sm.kw["bind"]
        assert isinstance(engine, AsyncEngine)
        event.listen(engine.sync_engine, "after_cursor_execute", observed_heartbeat)
        with stopped_clock() as clock:
            sweep = asyncio.create_task(world.drain(runner))
            try:
                await clock.finish(editing.wait())
                assert (await world.row(ask_id)).state == "done"
                watch_heartbeat = True
                await clock.advance(0.6)
                await clock.finish(heartbeat_seen.wait())
                await clock.finish(state_read.wait())
                await clock.advance(0)
                assert not sweep.done(), "the heartbeat keeps the held edit running"
                assert not cancelled, "a finished ask still owns its final status edit"
            finally:
                release.set()
                await clock.finish(sweep)
                event.remove(engine.sync_engine, "after_cursor_execute", observed_heartbeat)
    assert "Done:" in world.github.comments[100]


@pytest.mark.parametrize("reason", ["stop", "budget"])
async def test_slow_status_edit_does_not_hold_run_controls(world: World, reason: str) -> None:
    world.now = datetime.now(UTC)
    ask_id = await world.ask()
    world.github.comments[100] = "Working"
    async with world.sm.begin() as db:
        await db.execute(
            update(GithubAsk).where(GithubAsk.id == ask_id).values(status_comment_id=100)
        )
    editing, release, cancelled = asyncio.Event(), asyncio.Event(), asyncio.Event()

    async def github(request: httpx.Request) -> httpx.Response:
        if request.method == "PATCH" and "/issues/comments/" in request.url.path:
            editing.set()
            await release.wait()
        return world.github(request)

    google = FakeTransport()
    google.responses = [{"id": "run-1", "status": "in_progress"}]
    google.held_streams.add("run-1")
    if reason == "budget":
        google.streams["run-1"] = [
            {
                "event_id": "1",
                "interaction": {
                    "usage": {
                        "total_input_tokens": 100_000,
                        "total_output_tokens": 2_000,
                    }
                },
            }
        ]
    original_cancel = google.cancel

    async def terminal_cancel(run_id: str) -> dict[str, Any]:
        cancelled.set()
        google.saved[run_id] = {"id": run_id, "status": "cancelled"}
        return await original_cancel(run_id)

    google.cancel = terminal_cancel  # type: ignore[method-assign]
    async with httpx.AsyncClient(transport=httpx.MockTransport(github)) as http:
        world.http = http
        runner = world.runner(
            Model([]), max_usd=Decimal("0.10") if reason == "budget" else Decimal(5)
        )
        runner.worker = NeonWorker(google, poll_s=0.005)
        sweep = asyncio.create_task(world.drain(runner))
        try:
            await _hang(editing.wait(), "test_slow_status_edit_does_not_hold_run_controls")
            if reason == "stop":
                async with world.sm.begin() as db:
                    assert await store.request_stop(db, repo_id=3, pr_number=12) == 1
            await _hang(cancelled.wait(), "test_slow_status_edit_does_not_hold_run_controls")
        finally:
            release.set()
            await _hang(sweep, "test_slow_status_edit_does_not_hold_run_controls")
    assert google.cancelled == ["run-1"]


async def test_settlement_writes_the_ask_and_workspace_once(world: World) -> None:
    ask_id = await world.ask()
    await world.drain(world.runner(Model([review_text()])))
    async with world.sm() as db:
        rows = (
            await db.scalars(
                select(TenantLedger).where(
                    TenantLedger.tenant_id == world.tenant_id,
                    TenantLedger.reason == "github_review_debit",
                )
            )
        ).all()
    assert (await world.row(ask_id)).cost_usd == Decimal("1.20")
    assert [row.delta_usd for row in rows] == [Decimal("-1.20")]


async def test_an_estimate_keeps_tokens_unknown_and_reaches_the_workspace(world: World) -> None:
    ask_id = await world.ask()
    owner = uuid.uuid4()
    async with world.sm.begin() as db:
        assert isinstance(
            await store.claim(
                db,
                ask_id,
                owner=owner,
                now=world.now,
                max_usd=Decimal(5),
                monthly_usd=Decimal(150),
                max_running=6,
            ),
            GithubAskRow,
        )
        await store.note(db, ask_id, owner=owner, run_id="unknown")
        assert await store.record_run(
            db,
            ask_id,
            tenant_id=world.tenant_id,
            owner=owner,
            run=RunCost(
                step="review",
                provider="p",
                model="m",
                native_id="unknown",
                outcome="failed",
                cost_usd=Decimal(5),
                cost_estimated=True,
            ),
        )
    async with world.sm() as db:
        assert (
            await db.scalar(select(UsageEvent.id).where(UsageEvent.managed_session_id == "unknown"))
            is None
        )
        rows = (
            await db.scalars(
                select(TenantLedger).where(
                    TenantLedger.tenant_id == world.tenant_id,
                    TenantLedger.reason == "github_review_debit",
                )
            )
        ).all()
    assert (await world.row(ask_id)).cost_estimated
    assert [row.delta_usd for row in rows] == [Decimal(-5)]


async def test_the_next_review_is_told_what_the_last_one_found(world: World) -> None:
    first = await world.ask()
    runner = world.runner(Model([review_text(FINDING)]))
    await world.drain(runner)
    await world.delivered(runner, first)
    second = await world.ask()
    model = Model([review_text(earlier=[{"index": 0, "status": "fixed"}])])
    runner = world.runner(model)
    await world.drain(runner)
    await world.delivered(runner, second)
    assert "Wrong sign" in model.orders[0].prompt, "the reviewer sees its earlier finding"
    assert "Fixed: Wrong sign" in world.github.reviews[1]["body"], "and says it was fixed"
    third = await world.ask()
    model = Model([review_text()])
    runner = world.runner(model)
    await world.drain(runner)
    await world.delivered(runner, third)
    assert "Wrong sign" not in model.orders[0].prompt, "a fixed finding is not carried on"
    assert (await world.row(third)).state == "done", "the third review ends too"


async def test_a_file_left_unread_is_said(world: World) -> None:
    await world.ask()
    await world.drain(world.runner(Model([review_text(files_read=[])])))
    assert "did not read: a.py" in world.github.reviews[0]["body"], "the reader is told"


async def test_unavailable_changed_files_are_named_even_if_the_model_claims_them(
    world: World,
) -> None:
    world.github.changed_files += [
        {"filename": "deleted.py", "status": "removed", "patch": "@@ -1 +0,0 @@\n-old"},
        {"filename": "binary.png", "status": "modified"},
        {"filename": "renamed.py", "status": "renamed", "patch": "@@ -1 +1 @@"},
        {"filename": "mode.py", "status": "modified"},
    ]
    ask_id = await world.ask()
    names = [item["filename"] for item in world.github.changed_files]
    runner = world.runner(Model([review_text(files_read=names)]))
    await world.drain(runner)
    await world.delivered(runner, ask_id)
    body = world.github.reviews[0]["body"]
    for path in ("deleted.py", "binary.png", "renamed.py", "mode.py"):
        assert path in body, f"{path} was named as unread"


async def test_cut_and_dropped_outsider_files_are_named_unread(world: World) -> None:
    world.github.author = "eve"
    names = [f"f{i}.py" for i in range(7)]
    world.github.changed_files = [
        {"filename": name, "status": "modified", "patch": "@@ -1 +1 @@\n+x"} for name in names
    ]
    world.github.archive_files = [
        RepoFile(f"top/{name}", b"x" * (150_000 if i == 0 else 100_000))
        for i, name in enumerate(names)
    ]
    await world.ask()
    await world.drain(world.runner(Model([review_text(files_read=names)])))
    body = world.github.reviews[0]["body"]
    assert "f0.py" in body, "the cut file is named"
    assert "f6.py" in body, "the file that exceeds the combined text limit is named"


async def test_a_cut_diff_names_its_changed_files_as_unread(world: World) -> None:
    world.github.author = "eve"
    world.github.diff_text += "x" * 400_000
    await world.ask()
    await world.drain(world.runner(Model([review_text(files_read=["a.py"])])))
    assert "did not read: a.py" in world.github.reviews[0]["body"]


async def test_a_push_during_diff_collection_restarts_on_one_commit(world: World) -> None:
    newer = "b" * 40
    world.github.head_after_diff = newer
    ask_id = await world.ask()
    model = Model([review_text()])
    await world.drain(world.runner(model))
    assert (await world.row(ask_id)).head_sha == newer
    assert world.github.archives_read == [SHA, newer]
    assert newer in model.orders[0].prompt


async def test_an_outsiders_code_is_not_checked_out(world: World) -> None:
    world.github.author = "eve"
    ask_id = await world.ask()
    model = Model([review_text()])
    await world.drain(world.runner(model))
    assert model.orders[0].files is None, "the pull request goes in as text"
    assert "+two" in model.orders[0].prompt, "the text holds the change"
    assert "You have no tools or sandbox and cannot run code" in model.orders[0].prompt
    assert (await world.row(ask_id)).ran_code is False, "the record says so"
    assert "without checking out its code" in world.github.reviews[0]["body"]


@pytest.mark.parametrize(("owner", "ran"), [(6, True), (8, False)])
async def test_code_from_someone_elses_fork_is_not_checked_out(
    world: World, owner: int, ran: bool
) -> None:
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


@pytest.mark.parametrize("erased", [False, True])
async def test_stopped_outsider_ask_stays_silent(world: World, erased: bool) -> None:
    outsider = await world.ask(asker_id=8, asker_login="eve")
    async with world.sm.begin() as db:
        if erased:
            await store.forget_person(db, github_user_id=8)
        else:
            await store.request_stop(db, repo_id=3, pr_number=12)
    await world.drain(world.runner(Model([])))
    assert (await world.row(outsider)).state in ("ignored", "stopped")
    assert not world.github.comments and not world.github.reactions


async def test_excluded_outsider_stop_does_not_cancel_waiting_review(world: World) -> None:
    review = await world.ask()
    stop = await world.ask("stop", asker_id=8, asker_login="eve")
    await world.drain(world.runner(Model([]), excluded_repos=("acme/model",)))
    assert (await world.row(stop)).state == "stopped"
    assert not (await world.row(review)).stop_requested


async def test_uncertain_create_holds_budget_and_review_slot(world: World) -> None:
    first = await world.ask()
    owner = uuid.uuid4()
    async with world.sm.begin() as db:
        assert await store.claim(
            db,
            first,
            owner=owner,
            now=world.now,
            max_usd=Decimal(5),
            monthly_usd=Decimal(5),
            max_running=1,
        )
        assert await store.note(db, first, owner=owner, environment_id="environment")
        assert await store.mark_create_sent(db, first, owner=owner)
        assert await store.put_back(db, first, owner=owner, keep_run=True)
    same = await world.ask()
    other = await world.ask(pr_number=13)
    async with world.sm.begin() as db:
        assert (await store.month_spent(db, now=world.now))[1] == Decimal(5)
        duplicate = await store.claim(
            db,
            same,
            owner=owner,
            now=world.now,
            max_usd=Decimal(5),
            monthly_usd=Decimal(5),
            max_running=1,
        )
        blocked_slot = await store.claim(
            db,
            other,
            owner=owner,
            now=world.now,
            max_usd=Decimal(5),
            monthly_usd=Decimal(10),
            max_running=1,
        )
        blocked_budget = await store.claim(
            db,
            other,
            owner=owner,
            now=world.now,
            max_usd=Decimal(5),
            monthly_usd=Decimal(5),
            max_running=2,
        )
    assert duplicate is not None and duplicate.note == "already_running"
    assert blocked_slot is None
    assert blocked_budget is None


@pytest.mark.parametrize("with_status", [False, True])
async def test_queued_review_stops_without_github_when_repository_becomes_excluded(
    world: World, with_status: bool
) -> None:
    ask_id = await world.ask()
    if with_status:
        world.github.comments[100] = "Waiting for a free place to run. It starts by itself."
        async with world.sm.begin() as db:
            await db.execute(
                update(GithubAsk).where(GithubAsk.id == ask_id).values(status_comment_id=100)
            )
    model = Model([review_text()])
    await world.drain(world.runner(model, excluded_repos=("acme/model",)))
    row = await world.row(ask_id)
    assert row.state == "stopped" and row.reserved_usd == row.cost_usd == 0
    assert not model.orders
    assert not world.github.archives_read
    assert not world.github.token_bodies
    assert not world.github.reactions and not world.github.reviews
    assert world.github.comments == (
        {100: "Waiting for a free place to run. It starts by itself."} if with_status else {}
    )


async def test_saved_run_is_stopped_when_repository_becomes_excluded(world: World) -> None:
    ask_id = await world.ask()
    owner = uuid.uuid4()
    async with world.sm.begin() as db:
        assert isinstance(
            await store.claim(
                db,
                ask_id,
                owner=owner,
                now=world.now,
                max_usd=Decimal(5),
                monthly_usd=Decimal(150),
                max_running=6,
            ),
            GithubAskRow,
        )
        assert await store.note(
            db,
            ask_id,
            owner=owner,
            environment_id="environment",
            run_id="run",
            run_context={"sha": SHA, "changed": ["a.py"], "unavailable": [], "anchors": {}},
        )
    world.now += store.LEASE + timedelta(seconds=1)

    class StopsOnRequest(Model):
        async def resume(self, order: Order, environment: str, run_id: str) -> Answer:
            self.resumed.append(run_id)
            return Answer(
                "stopped" if order.stop.is_set() else "done",
                review_text(),
                RunCost(
                    step="review",
                    provider="p",
                    model="m",
                    native_id=run_id,
                    outcome="stopped" if order.stop.is_set() else "done",
                    cost_usd=Decimal("0.30"),
                ),
            )

    model = StopsOnRequest([])
    await world.drain(world.runner(model, excluded_repos=("acme/model",)))
    row = await world.row(ask_id)
    assert row.state == "stopped" and row.cost_usd == Decimal("0.30")
    assert model.resumed == ["run"] and not model.orders
    assert not world.github.token_bodies and not world.github.archives_read
    assert not world.github.comments and not world.github.reviews


async def test_archive_between_listing_and_claim_refuses_new_work_but_stops_saved_run(
    world: World,
) -> None:
    fresh, saved = await world.ask(), await world.ask()
    old_owner, next_owner = uuid.uuid4(), uuid.uuid4()
    async with world.sm.begin() as db:
        assert isinstance(
            await store.claim(
                db,
                saved,
                owner=old_owner,
                now=world.now,
                max_usd=Decimal(5),
                monthly_usd=Decimal(150),
                max_running=6,
            ),
            GithubAskRow,
        )
        assert await store.note(
            db,
            saved,
            owner=old_owner,
            environment_id="environment",
            run_id="run",
            run_context={"sha": SHA, "changed": [], "unavailable": [], "anchors": {}},
        )
    world.now += store.LEASE + timedelta(seconds=1)
    async with world.sm.begin() as db:
        await store.take_lost(db, now=world.now)
        assert {row.id for row in await store.queued(db, limit=50)} == {fresh, saved}
    await set_provision_status(world.sm, tenant_id=world.tenant_id, archive=True)
    async with world.sm.begin() as db:
        assert (
            await store.claim(
                db,
                fresh,
                owner=next_owner,
                now=world.now,
                max_usd=Decimal(5),
                monthly_usd=Decimal(150),
                max_running=6,
            )
            is None
        )
        resumed = await store.claim_resume(db, saved, owner=next_owner, now=world.now)
        assert resumed is not None and resumed.stop_requested
    assert (await world.row(fresh)).state == "queued"


@pytest.mark.parametrize("with_status", [False, True])
async def test_queued_review_older_than_a_day_is_ignored_without_read_or_cost(
    world: World, with_status: bool
) -> None:
    ask_id = await world.ask()
    if with_status:
        world.github.comments[100] = "Waiting for a free place to run. It starts by itself."
        async with world.sm.begin() as db:
            await db.execute(
                update(GithubAsk).where(GithubAsk.id == ask_id).values(status_comment_id=100)
            )
    world.now += timedelta(hours=24, seconds=2)
    model = Model([review_text()])
    await world.drain(world.runner(model))
    row = await world.row(ask_id)
    assert row.state == "ignored" and row.reserved_usd == row.cost_usd == 0
    assert not model.orders
    assert not world.github.archives_read
    if not with_status:
        assert not world.github.token_bodies
    assert not world.github.reactions and not world.github.comments and not world.github.reviews


async def test_someone_who_cannot_push_stops_nothing(world: World) -> None:
    waiting = await world.ask()
    await world.ask("stop", asker_id=8, asker_login="eve")
    await world.drain(world.runner(Model([review_text()])))
    assert (await world.row(waiting)).state == "done", "a stranger's stop is ignored"


async def test_the_model_reads_what_people_said_and_not_its_own_posts(world: World) -> None:
    world.github.author = "eve"  # an outsider's pull request goes in as text
    world.github.said = [("ana", "Is sigma right?"), ("example-daimon[bot]", "Wrong sign")]
    await world.ask()
    model = Model([review_text()])
    await world.drain(world.runner(model))
    assert "Is sigma right?" in model.orders[0].prompt, "the discussion is part of the change"
    assert "Wrong sign" not in model.orders[0].prompt, "Daimon does not feed on itself"


async def test_a_paid_run_is_not_paid_for_again_when_its_post_fails(world: World) -> None:
    ask_id = await world.ask()
    model = Model([review_text()])

    class Falls(Model):
        async def run(self, order: Order) -> Answer:
            answer = await model.run(order)
            world.github.down = True
            return answer

    runner = world.runner(Falls([]))
    await world.drain(runner)
    pending = await world.row(ask_id)
    assert pending.state == "delivering", "the paid result waits for GitHub"
    world.github.down = False
    await world.drain(world.runner(Model([])))
    row = await world.row(ask_id)
    assert (row.state, row.cost_usd) == ("done", Decimal("1.20")), "the saved result arrives"
    assert len(model.orders) == 1, "the model ran once"
    assert len(world.github.reviews) == 1


async def test_paid_delivery_ends_after_a_day_and_keeps_the_result(world: World) -> None:
    ask_id = await world.ask()

    class Falls(Model):
        async def run(self, order: Order) -> Answer:
            answer = await super().run(order)
            world.github.down = True
            return answer

    await world.drain(world.runner(Falls([review_text()])))
    pending = await world.row(ask_id)
    assert pending.state == "delivering" and pending.delivery_payload
    world.now += timedelta(hours=25)
    world.github.down = False
    recovery = world.runner(Model([]))
    await world.drain(recovery)
    await world.delivered(recovery, ask_id)
    row = await world.row(ask_id)
    assert row.state == "failed" and row.delivery_payload == pending.delivery_payload
    assert row.plain_result == pending.plain_result
    assert row.cost_usd == Decimal("1.20")
    assert not world.github.reviews


async def test_a_restart_between_github_post_and_finish_does_not_post_twice(world: World) -> None:
    ask_id = await world.ask()
    first = world.runner(Model([]))
    async with world.sm.begin() as db:
        claimed = await store.claim(
            db,
            ask_id,
            owner=first.owner,
            now=world.now,
            max_usd=Decimal(5),
            monthly_usd=Decimal(150),
            max_running=6,
        )
        assert isinstance(claimed, GithubAskRow)
        mark = f"<!-- daimon-ask:{ask_id} -->"
        payload = {
            "commit_id": SHA,
            "event": "COMMENT",
            "body": f"Saved.\n\n{mark}",
            "comments": [],
        }
        assert await store.save_delivery(
            db,
            ask_id,
            owner=first.owner,
            kind="review",
            payload={"primary": payload, "fallback": payload},
            result_state="done",
            now=world.now,
        )
        assert await store.claim_delivery(db, ask_id, owner=first.owner, now=world.now)
    await first._client(claimed).post_review(12, payload, mark=mark)
    world.now += store.LEASE + timedelta(seconds=1)
    await world.drain(world.runner(Model([])))
    assert (await world.row(ask_id)).state == "done"
    assert len(world.github.reviews) == 1, "the saved marker finds the first post"


async def test_an_answer_replaces_the_status_or_goes_in_the_thread(world: World) -> None:
    model = Model(["Because of `a.py`, says @bo.", "In the thread.\n\n```py\n@victim"])
    runner = world.runner(model)
    first = await world.ask("question")
    await world.drain(runner)
    await world.delivered(runner, first)
    assert world.github.comments[100].startswith("Because of `a.py`"), "the answer is the comment"
    assert "@bo" not in world.github.comments[100], "it notifies no one"
    done = await world.ask("question", reply_to=70)
    await world.drain(runner)
    await world.delivered(runner, done)
    assert world.github.replies[0][0] == "70", "a line question is answered in its thread"
    assert world.github.replies[0][1].endswith("```\n\n<!-- daimon-ask:" + str(done) + " -->"), (
        "the reply closes its code before the hidden mark"
    )
    assert list(world.github.comments) == [100], "its status comment is gone"
    assert (await world.row(done)).result_url == "https://r/reply", "the record links to it"


async def test_line_thread_cleanup_sends_no_delete_after_reviews_switch_off(world: World) -> None:
    ask_id = await world.ask("question", reply_to=70)

    async def wire(request: httpx.Request) -> httpx.Response:
        response = world.github(request)
        if request.method == "POST" and request.url.path.endswith("/pulls/12/comments/70/replies"):
            async with world.sm.begin() as db:
                await feature_values.set_feature_value(
                    db,
                    tenant_id=world.tenant_id,
                    target=FeatureTarget("workspace"),
                    key="github_reviews",
                    value="off",
                    set_by=None,
                    surface="system",
                )
        return response

    async with httpx.AsyncClient(transport=httpx.MockTransport(wire)) as http:
        runner = world.runner(Model(["In the thread."]))
        runner.http = http
        await world.drain(runner)
    assert (await world.row(ask_id)).state == "done"
    assert world.github.replies and 100 in world.github.comments


async def test_finished_answer_keeps_no_question_in_the_ask(world: World) -> None:
    secret = "private question sentinel"
    ask_id = await world.ask("question", question=secret)
    runner = world.runner(Model(["The answer."]))
    await world.drain(runner)
    await world.delivered(runner, ask_id)
    row = await world.row(ask_id)
    assert row.run_context is None
    assert secret not in row.model_dump_json()


async def test_erasure_removes_active_run_context(world: World) -> None:
    ask_id = await world.ask("question", question="private question sentinel")
    owner = uuid.uuid4()
    async with world.sm.begin() as db:
        assert isinstance(
            await store.claim(
                db,
                ask_id,
                owner=owner,
                now=world.now,
                max_usd=Decimal(5),
                monthly_usd=Decimal(150),
                max_running=6,
            ),
            GithubAskRow,
        )
        await store.note(
            db,
            ask_id,
            owner=owner,
            run_context={"sha": SHA, "prompt": "private question sentinel"},
            plain_result={"outcome": "done", "text": "private question sentinel"},
        )
        await store.forget_person(db, github_user_id=5)
    row = await world.row(ask_id)
    assert row.run_context is None
    assert row.plain_result is None
    assert "private question sentinel" not in row.model_dump_json()


async def test_erasure_stops_and_settles_an_active_run(world: World) -> None:
    secret = "private question sentinel"
    ask_id = await world.ask("question", question=secret)
    model = Model([], wait_for_stop=True, cost=Decimal("0.30"))
    runner = world.runner(model)
    await world.started(runner, model)
    assert await eventually(lambda: _run_id_saved(world, ask_id))
    async with world.sm.begin() as db:
        await store.forget_person(db, github_user_id=5)
    await _hang(runner.wait(), "test_erasure_stops_and_settles_an_active_run")
    row = await world.row(ask_id)
    assert (row.state, row.cost_usd) == ("stopped", Decimal("0.30"))
    assert secret not in row.model_dump_json()


async def test_erasure_removes_question_from_saved_answer(world: World) -> None:
    secret = "private question sentinel"
    ask_id = await world.ask("question", question=secret)
    runner = world.runner(Model([f"The answer quotes {secret}. "]))
    await world.drain(runner)
    await world.delivered(runner, ask_id)
    async with world.sm.begin() as db:
        await store.forget_person(db, github_user_id=5)
    assert secret not in (await world.row(ask_id)).model_dump_json()


async def test_saved_delivery_and_lost_ask_drop_run_context(world: World) -> None:
    delivered = await world.ask()
    lost = await world.ask("question")
    owner = uuid.uuid4()
    async with world.sm.begin() as db:
        for ask_id in (delivered, lost):
            assert isinstance(
                await store.claim(
                    db,
                    ask_id,
                    owner=owner,
                    now=world.now,
                    max_usd=Decimal(5),
                    monthly_usd=Decimal(150),
                    max_running=6,
                ),
                GithubAskRow,
            )
            await store.note(
                db,
                ask_id,
                owner=owner,
                run_context={"sha": SHA, "changed": ["a.py"], "anchors": {"a.py": [2]}},
            )
        await store.note(
            db, delivered, owner=owner, plain_result={"outcome": "done", "text": "Paid text"}
        )
        assert await store.save_delivery(
            db,
            delivered,
            owner=owner,
            kind="notice",
            payload={"body": "some\x00 text"},
            result_state="done",
            now=world.now,
        )
        await store.take_lost(db, now=world.now + store.LEASE + timedelta(seconds=1))
    assert (await world.row(delivered)).run_context is None
    assert (await world.row(delivered)).plain_result == {"outcome": "done", "text": "Paid text"}
    assert (await world.row(delivered)).delivery_payload == {"body": "some text"}
    assert (await world.row(lost)).run_context is not None, "the leased resolver owns clearing it"


async def test_nul_in_comment_and_saved_paths_is_removed(world: World) -> None:
    ask = read_ask(
        "issue_comment", comment_event("@example-daimon why\x00?"), slug="example-daimon"
    )
    assert ask is not None
    async with world.sm.begin() as db:
        assert await store.add(db, tenant_id=world.tenant_id, values=row_values(ask))
        row = (await store.queued(db, limit=1))[0]
        owner = uuid.uuid4()
        await store.claim(
            db,
            row.id,
            owner=owner,
            now=world.now,
            max_usd=Decimal(5),
            monthly_usd=Decimal(150),
            max_running=6,
        )
        await store.note(
            db,
            row.id,
            owner=owner,
            run_context={"sha": SHA, "changed": ["a\x00.py"], "anchors": {"a\x00.py": [2]}},
        )
    saved = await world.row(row.id)
    assert "\x00" not in saved.model_dump_json()
    assert saved.question == "why?"


async def test_stop_ends_the_running_review(world: World) -> None:
    ask_id = await world.ask()
    model = Model([], wait_for_stop=True)
    runner = world.runner(model)
    await runner.sweep()
    await _hang(model.held.wait(), "model start")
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


async def test_a_restart_reattaches_the_existing_provider_run(world: World) -> None:
    ask_id = await world.ask()
    first = Model([], wait_for_stop=True, cost=Decimal("0.30"))
    runner = world.runner(first)
    await world.started(runner, first)
    assert await eventually(lambda: _run_id_saved(world, ask_id))
    await runner.close()
    row = await world.row(ask_id)
    assert row.run_context is not None
    assert set(row.run_context) == {
        "sha",
        "changed",
        "unavailable",
        "anchors",
        "usage_run_id",
        "usage_observed_at",
    }
    assert (row.state, row.cost_usd, row.reserved_usd) == ("queued", 0, Decimal(5)), (
        "the existing run waits to be reattached"
    )
    async with world.sm() as db:
        assert (await store.month_spent(db, now=world.now))[1] == Decimal(5)
    newer = "b" * 40
    world.github.head = newer
    world.github.head_after_diff = "c" * 40
    world.github.pushers.pop("ana")
    second = Model([review_text()], cost=Decimal("0.30"))
    resumed = world.runner(second)
    await world.drain(resumed)
    await world.delivered(resumed, ask_id)
    row = await world.row(ask_id)
    assert (row.state, row.cost_usd) == ("done", Decimal("0.30")), "one run is on its bill"
    assert not second.orders and len(second.resumed) == 1, "no second model pass starts"
    assert row.head_sha == SHA and SHA[:8] in world.github.reviews[0]["body"]
    assert world.github.archives_read == [SHA], "resume reads no newer repository snapshot"


async def test_archived_fresh_ask_ends_without_github(world: World) -> None:
    ask_id = await world.ask()
    await set_provision_status(world.sm, tenant_id=world.tenant_id, archive=True)
    runner = world.runner(Model([]))
    await world.drain(runner)
    row = await world.row(ask_id)
    assert row.state == "stopped" and row.reserved_usd == row.cost_usd == 0
    assert not world.github.token_bodies and not world.github.reviews


async def test_archive_stops_and_settles_an_active_run_without_posting(world: World) -> None:
    ask_id = await world.ask()
    model = Model([], wait_for_stop=True, cost=Decimal("0.30"))
    runner = world.runner(model)
    await world.started(runner, model)
    assert await eventually(lambda: _run_id_saved(world, ask_id))
    await set_provision_status(world.sm, tenant_id=world.tenant_id, archive=True)
    async with world.sm.begin() as db:
        assert await store.heartbeat(db, ask_id, owner=runner.owner, now=world.now) is True
    await _hang(runner.wait(), "archived active run to stop")
    row = await world.row(ask_id)
    assert row.cost_usd == Decimal("0.30") and row.reserved_usd == 0
    assert not world.github.reviews


async def test_archived_saved_run_is_resumed_to_release_its_reserve(world: World) -> None:
    ask_id = await world.ask()
    first = Model([], hangs=True)
    runner = world.runner(first)
    await world.started(runner, first)
    assert await eventually(lambda: _run_id_saved(world, ask_id))
    await runner.close()
    await set_provision_status(world.sm, tenant_id=world.tenant_id, archive=True)
    async with world.sm() as db:
        assert ask_id in {row.id for row in await store.archived_queued(db, limit=50)}
    resumed = Model([], outcome="stopped", cost=Decimal("0.30"))
    next_runner = world.runner(resumed)
    await world.drain(next_runner)
    row = await world.row(ask_id)
    assert resumed.resumed == [row.run_id]
    assert row.cost_usd == Decimal("0.30") and row.reserved_usd == 0
    assert not world.github.reviews


async def test_archive_blocks_saved_delivery_claim_and_presend_ownership(world: World) -> None:
    ask_id = await world.ask()
    runner = world.runner(Model([]))
    async with world.sm.begin() as db:
        assert isinstance(
            await store.claim(
                db,
                ask_id,
                owner=runner.owner,
                now=world.now,
                max_usd=Decimal(5),
                monthly_usd=Decimal(150),
                max_running=6,
            ),
            GithubAskRow,
        )
        assert await store.save_delivery(
            db,
            ask_id,
            owner=runner.owner,
            kind="notice",
            payload={"body": "Done."},
            result_state="done",
            now=world.now,
        )
        assert await store.claim_delivery(db, ask_id, owner=runner.owner, now=world.now)
    await set_provision_status(world.sm, tenant_id=world.tenant_id, archive=True)
    async with world.sm.begin() as db:
        assert not await store.owns_delivery(db, ask_id, owner=runner.owner, now=world.now)
        assert await store.release_delivery(db, ask_id, owner=runner.owner)
        assert await store.claim_delivery(db, ask_id, owner=runner.owner, now=world.now)
        assert await store.release_delivery(db, ask_id, owner=runner.owner)
    await world.drain(runner)
    row = await world.row(ask_id)
    assert row.state == "stopped" and row.delivery_payload is None
    assert not world.github.reviews and not world.github.comments
    await world.drain(runner)
    assert not world.github.reviews and not world.github.comments


async def test_a_waiting_provider_run_holds_its_month_slot_and_review_place(world: World) -> None:
    first = await world.ask()
    model = Model([], hangs=True)
    runner = world.runner(model, monthly_usd=Decimal(5))
    await world.started(runner, model)
    assert await eventually(lambda: _run_id_saved(world, first))
    await runner.close()
    another_review = await world.ask()
    another_repo = await world.ask(pr_number=13)
    next_runner = world.runner(Model([]), monthly_usd=Decimal(5))
    async with world.sm.begin() as db:
        refused = await store.claim(
            db,
            another_review,
            owner=next_runner.owner,
            now=world.now,
            max_usd=Decimal(5),
            monthly_usd=Decimal(5),
            max_running=6,
        )
        waiting = await store.claim(
            db,
            another_repo,
            owner=next_runner.owner,
            now=world.now,
            max_usd=Decimal(5),
            monthly_usd=Decimal(5),
            max_running=6,
        )
    assert isinstance(refused, GithubAskRow) and refused.note == "already_running"
    assert refused.state == "running" and refused.delivery_payload is None
    assert waiting is None, "the other repository cannot consume the live run's reserve"


async def test_turning_reviews_off_stops_and_settles_a_waiting_run(world: World) -> None:
    ask_id = await world.ask()
    first = Model([], hangs=True)
    runner = world.runner(first)
    await world.started(runner, first)
    assert await eventually(lambda: _run_id_saved(world, ask_id))
    await runner.close()
    async with world.sm.begin() as db:
        await feature_values.set_feature_value(
            db,
            tenant_id=world.tenant_id,
            target=FeatureTarget("workspace"),
            key="github_reviews",
            value="off",
            set_by=None,
            surface="system",
        )

    class Stopped(Model):
        async def resume(self, order: Order, environment: str, run_id: str) -> Answer:
            self.resumed.append(run_id)
            assert order.stop.is_set(), "the disabled feature stops the live run"
            next_runner.closing = True  # shutdown after the provider settles the stop
            return Answer(
                "stopped",
                "",
                RunCost(
                    step=order.step,
                    provider="p",
                    model="m",
                    native_id=run_id,
                    outcome="stopped",
                    cost_usd=Decimal("0.30"),
                ),
            )

    worker = Stopped([])
    next_runner = world.runner(worker)
    await world.drain(next_runner)
    await world.drain(world.runner(worker))  # saved notice may finish on the next sweep
    row = await world.row(ask_id)
    assert (row.state, row.cost_usd) == ("stopped", Decimal("0.30"))
    assert len(worker.resumed) == 1
    assert len(world.github.comments) == 1, "the person sees one status comment"


@pytest.mark.parametrize("missing", ["owners", "workspace"])
async def test_removed_review_setup_settles_existing_work(world: World, missing: str) -> None:
    ask_id = await world.ask()
    first = Model([], hangs=True)
    running = world.runner(first)
    await world.started(running, first)
    assert await eventually(lambda: _run_id_saved(world, ask_id))
    await running.close()
    worker = Model([])
    recovery = world.runner(Model([]))
    recovery.worker = NeonWorker(None, None)
    factory_calls: list[int] = []

    def make_worker() -> Model:
        factory_calls.append(1)
        return worker

    recovery.worker_factory = make_worker
    old = recovery.settings.github_reviews
    reviews = old.model_copy(
        update={
            "owners": () if missing == "owners" else old.owners,
            "workspace_id": None if missing == "workspace" else old.workspace_id,
        }
    )
    recovery.settings = recovery.settings.model_copy(update={"github_reviews": reviews})
    await world.drain(recovery)
    await world.drain(recovery)
    row = await world.row(ask_id)
    assert row.state == "stopped" and row.cost_usd == Decimal("1.20")
    assert not row.cleanup_pending and row.environment_id is None
    assert len(worker.resumed) == 1
    assert len(factory_calls) == 1 and recovery.worker is worker
    assert not world.github.reviews


async def test_off_reviews_idle_sweep_checks_for_work_once(world: World) -> None:
    runner = world.runner(Model([]))
    runner.settings = runner.settings.model_copy(update={"github_reviews": GithubReviewsSettings()})
    idle_worker = NeonWorker(None, None)
    runner.worker = idle_worker
    factory_calls: list[int] = []

    def make_worker() -> Model:
        factory_calls.append(1)
        return Model([])

    runner.worker_factory = make_worker
    engine = world.sm.kw["bind"]
    assert isinstance(engine, AsyncEngine)
    queries: list[str] = []

    def count_queries(
        _connection: object,
        _cursor: object,
        statement: str,
        _parameters: object,
        _context: object,
        _executemany: bool,
    ) -> None:
        if "github_asks" in statement and statement.lstrip().lower().startswith("select"):
            queries.append(statement)

    event.listen(engine.sync_engine, "before_cursor_execute", count_queries)
    try:
        await runner.sweep()
    finally:
        event.remove(engine.sync_engine, "before_cursor_execute", count_queries)
    assert len(queries) == 1
    assert factory_calls == [] and runner.worker is idle_worker


async def test_a_run_interrupted_by_shutdown_is_resumed(world: World) -> None:
    ask_id = await world.ask()
    model = Model([], hangs=True)
    runner = world.runner(model)
    await world.started(runner, model)
    assert await eventually(lambda: _run_id_saved(world, ask_id))
    await runner.close()
    row = await world.row(ask_id)
    assert (row.state, row.cost_usd) == ("queued", 0), "its provider run remains available"
    next_model = Model([review_text()])
    resumed = world.runner(next_model)
    await world.drain(resumed)
    if (await world.row(ask_id)).state == "delivering":
        await world.drain(resumed)
    assert (await world.row(ask_id)).state == "done"
    assert len(next_model.resumed) == 1 and not next_model.orders


async def test_a_post_github_fumbles_is_neither_lost_nor_doubled(world: World) -> None:
    ask_id = await world.ask()
    world.github.fail_posts = 1
    runner = world.runner(Model([review_text()]))
    await world.drain(runner)
    assert (await world.row(ask_id)).state == "delivering", "one failed post waits for a sweep"
    async with world.sm() as db:
        raw = await db.get(GithubAsk, ask_id)
        assert raw is not None and raw.lease_owner is None
    await world.drain(runner)
    await world.delivered(runner, ask_id)
    row = await world.row(ask_id)
    assert (row.state, row.cost_usd) == ("done", Decimal("1.20")), "the paid review arrives"
    assert len(world.github.reviews) == 1, "once"


async def test_delivery_keeps_no_database_lock_during_a_slow_github_post(world: World) -> None:
    ask_id = await world.ask()
    runner = world.runner(Model([]))
    async with world.sm.begin() as db:
        claimed = await store.claim(
            db,
            ask_id,
            owner=runner.owner,
            now=world.now,
            max_usd=Decimal(5),
            monthly_usd=Decimal(150),
            max_running=6,
        )
        assert isinstance(claimed, GithubAskRow)
        mark = f"<!-- daimon-ask:{ask_id} -->"
        body = {"commit_id": SHA, "event": "COMMENT", "body": mark, "comments": []}
        assert await store.save_delivery(
            db,
            ask_id,
            owner=runner.owner,
            kind="review",
            payload={"primary": body, "fallback": body},
            result_state="done",
            now=world.now,
        )
    started, release = asyncio.Event(), asyncio.Event()

    async def slow_post(request: httpx.Request) -> httpx.Response:
        if request.method == "POST" and request.url.path.endswith("pulls/12/reviews"):
            started.set()
            await release.wait()
        return world.github(request)

    original = world.http
    async with httpx.AsyncClient(transport=httpx.MockTransport(slow_post)) as slow:
        world.http = slow
        runner = world.runner(Model([]))
        runner.heartbeat_s = 1.0  # isolate the post from the brief lease-renewal write
        task = asyncio.create_task(runner._deliver(claimed))
        try:
            await _hang(
                started.wait(), "test_delivery_keeps_no_database_lock_during_a_slow_github_post"
            )
            async with world.sm.begin() as db:
                assert (
                    await db.scalar(
                        select(GithubAsk.id)
                        .where(GithubAsk.id == ask_id)
                        .with_for_update(nowait=True)
                    )
                    == ask_id
                )
            other = world.runner(Model([]))
            await _hang(
                other._deliver(claimed),
                "test_delivery_keeps_no_database_lock_during_a_slow_github_post",
            )
        finally:
            release.set()
            await _hang(task, "test_delivery_keeps_no_database_lock_during_a_slow_github_post")
            world.http = original
    assert len(world.github.reviews) == 1


async def _claimed_review_client(world: World, ask_id: uuid.UUID) -> RepoClient:
    runner = world.runner(Model([]))
    async with world.sm.begin() as db:
        claimed = await store.claim(
            db,
            ask_id,
            owner=runner.owner,
            now=world.now,
            max_usd=Decimal(5),
            monthly_usd=Decimal(150),
            max_running=6,
        )
        assert claimed is not None
        mark = f"<!-- daimon-ask:{ask_id} -->"
        payload = {"commit_id": SHA, "event": "COMMENT", "body": mark, "comments": []}
        assert await store.save_delivery(
            db,
            ask_id,
            owner=runner.owner,
            kind="review",
            payload={"primary": payload, "fallback": payload},
            result_state="done",
            now=world.now,
        )
        assert await store.claim_delivery(db, ask_id, owner=runner.owner, now=world.now)
    return runner._client(claimed)


async def test_a_saved_review_beyond_ten_pages_is_found(world: World) -> None:
    ask_id = await world.ask()
    mark = f"<!-- daimon-ask:{ask_id} -->"
    world.github.reviews = [
        {
            "user": {"id": 1, "login": "example-daimon[bot]"},
            "body": "earlier review",
            "html_url": f"https://r/{i}",
        }
        for i in range(1000)
    ] + [
        {
            "user": {"id": 1, "login": "example-daimon[bot]"},
            "body": mark,
            "html_url": "https://r/saved",
        }
    ]
    client = await _claimed_review_client(world, ask_id)
    url = await client.post_review(
        12, {"commit_id": SHA, "event": "COMMENT", "body": mark, "comments": []}, mark=mark
    )
    assert url == "https://r/saved" and len(world.github.reviews) == 1001


async def test_an_incomplete_review_search_never_causes_another_post(world: World) -> None:
    ask_id = await world.ask()
    world.github.reviews = [
        {
            "user": {"id": 1, "login": "example-daimon[bot]"},
            "body": "earlier review",
            "html_url": f"https://r/{i}",
        }
        for i in range(1000)
    ]
    world.github.review_page_failure = 11
    client = await _claimed_review_client(world, ask_id)
    mark = f"<!-- daimon-ask:{ask_id} -->"
    with pytest.raises(httpx.HTTPStatusError):
        await client.post_review(
            12, {"commit_id": SHA, "event": "COMMENT", "body": mark, "comments": []}, mark=mark
        )
    assert len(world.github.reviews) == 1000


async def test_a_rate_limit_only_delays_a_paid_review(world: World) -> None:
    ask_id = await world.ask()
    world.github.limited_posts = 1
    runner = world.runner(Model([review_text()]))
    await world.drain(runner)
    assert (await world.row(ask_id)).state == "delivering", "the rate limit waits for a sweep"
    await world.drain(runner)
    assert (await world.row(ask_id)).state == "done", "a 403 for the limit is no refusal"
    assert len(world.github.reviews) == 1, "it is posted when GitHub takes calls again"


async def test_an_answer_arrives_without_its_status_comment(world: World) -> None:
    ask_id = await world.ask("question")
    world.github.fail_comments = 1
    await world.drain(world.runner(Model(["Because."])))
    assert (await world.row(ask_id)).result_url == "https://r/c", "the record links to it"
    assert world.github.comments[100].startswith("Because."), "the answer is a new comment"


@pytest.mark.parametrize(("outcome", "posted"), [("done", "Because."), ("failed", "No answer")])
async def test_deleted_status_comment_does_not_hide_saved_answer_or_notice(
    world: World, outcome: Outcome, posted: str
) -> None:
    ask_id = await world.ask("question")

    class DeletedStatus(Model):
        async def run(self, order: Order) -> Answer:
            answer = await super().run(order)
            del world.github.comments[100]
            return answer

    runner = world.runner(DeletedStatus(["Because."], outcome=outcome))
    await world.drain(runner)
    await world.delivered(runner, ask_id)
    row = await world.row(ask_id)
    assert row.state == outcome
    assert posted in world.github.comments[100]
    assert f"<!-- daimon-ask:{ask_id} -->" in world.github.comments[100]


@pytest.mark.parametrize(
    ("reason", "posted"),
    [("too_large", "too large"), ("moving", "changed while I read it")],
)
async def test_deleted_status_keeps_specific_pre_run_notice(
    world: World, reason: str, posted: str
) -> None:
    ask_id = await world.ask()
    async with world.sm.begin() as db:
        await db.execute(
            update(GithubAsk).where(GithubAsk.id == ask_id).values(status_comment_id=100)
        )
    moved = 0

    def github(request: httpx.Request) -> httpx.Response:
        nonlocal moved
        if (
            request.method == "GET"
            and request.url.path.endswith("/pulls/12")
            and "diff" in request.headers.get("accept", "")
        ):
            if reason == "too_large":
                return httpx.Response(406)
            moved += 1
            world.github.head = f"{moved:040x}"
        return world.github(request)

    async with httpx.AsyncClient(transport=httpx.MockTransport(github)) as http:
        world.http = http
        await world.drain(world.runner(Model([])))
    row = await world.row(ask_id)
    assert row.state == "failed"
    assert posted in world.github.comments[100]
    assert f"<!-- daimon-ask:{ask_id} -->" in world.github.comments[100]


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


async def test_an_ask_taken_for_recovery_posts_nothing_from_its_old_owner(world: World) -> None:
    ask_id = await world.ask()
    model = Model([], hangs=True)
    runner = world.runner(model)
    await world.started(runner, model)
    await _hang(
        model.held.wait(), "test_an_ask_taken_for_recovery_posts_nothing_from_its_old_owner"
    )
    async with world.sm.begin() as db:
        # A heartbeat may hold the row while take_lost uses skip_locked.
        # Wait for that write, then keep the row for this deliberate takeover.
        assert await db.get(GithubAsk, ask_id, with_for_update=True) is not None
        lost = await store.take_lost(db, now=world.now + store.LEASE + timedelta(seconds=1))
    assert [item.id for item in lost] == [ask_id]
    assert (await world.row(ask_id)).state == "queued", "another process took it"
    await _hang(
        asyncio.gather(*runner.tasks.values()),
        "test_an_ask_taken_for_recovery_posts_nothing_from_its_old_owner",
    )
    assert not world.github.reviews, "the first process stops working on it"
    next_model = Model([review_text()])
    next_runner = world.runner(next_model)
    await world.drain(next_runner)
    if (await world.row(ask_id)).state == "delivering":
        await world.drain(next_runner)
    assert len(world.github.reviews) == 1 and len(next_model.resumed) == 1


async def test_a_lost_owner_cannot_settle_a_late_result(world: World) -> None:
    ask_id = await world.ask()
    owner = uuid.uuid4()
    async with world.sm.begin() as db:
        claimed = await store.claim(
            db,
            ask_id,
            owner=owner,
            now=world.now,
            max_usd=Decimal(5),
            monthly_usd=Decimal(150),
            max_running=6,
        )
    assert isinstance(claimed, GithubAskRow)
    async with world.sm.begin() as db:
        await store.note(db, ask_id, owner=owner, run_id="late")
    async with world.sm.begin() as db:
        await store.take_lost(db, now=world.now + store.LEASE + timedelta(seconds=1))
    async with world.sm.begin() as db:
        with pytest.raises(store.LostLease):
            await store.record_run(
                db,
                ask_id,
                tenant_id=world.tenant_id,
                owner=owner,
                run=RunCost(
                    step="review",
                    provider="p",
                    model="m",
                    native_id="late",
                    outcome="done",
                    cost_usd=Decimal("1.20"),
                ),
            )
    row = await world.row(ask_id)
    assert (row.state, row.cost_usd) == ("queued", 0)
    async with world.sm() as db:
        assert await db.scalar(select(GithubAskRun.id).where(GithubAskRun.ask_id == ask_id)) is None


async def test_a_lost_owner_cannot_publish_a_late_result(world: World) -> None:
    ask_id = await world.ask()
    release = asyncio.Event()

    class Late(Model):
        async def run(self, order: Order) -> Answer:
            self.orders.append(order)
            await order.holds("environment", "late")
            await release.wait()
            return Answer(
                "done",
                review_text(),
                RunCost(
                    step="review",
                    provider="p",
                    model="m",
                    native_id="late",
                    outcome="done",
                    cost_usd=Decimal("1.20"),
                ),
            )

    model = Late([review_text()])
    runner = world.runner(model)
    runner.heartbeat_s = 1.0  # keep the heartbeat from racing the deliberate lease takeover
    await runner.sweep()
    assert await eventually(lambda: _run_id_saved(world, ask_id, "late"))
    async with world.sm.begin() as db:
        lost = await store.take_lost(db, now=world.now + store.LEASE + timedelta(seconds=1))
    assert [item.id for item in lost] == [ask_id]
    assert (await world.row(ask_id)).state == "queued"
    release.set()
    await _hang(
        asyncio.gather(*runner.tasks.values()), "test_a_lost_owner_cannot_publish_a_late_result"
    )
    assert not world.github.reviews


async def test_a_lost_owner_cannot_change_or_end_a_requeued_run(world: World) -> None:
    ask_id = await world.ask()
    old = uuid.uuid4()
    async with world.sm.begin() as db:
        assert isinstance(
            await store.claim(
                db,
                ask_id,
                owner=old,
                now=world.now,
                max_usd=Decimal(5),
                monthly_usd=Decimal(150),
                max_running=6,
            ),
            GithubAskRow,
        )
        await store.note(db, ask_id, owner=old, run_id="saved")
        await store.take_lost(db, now=world.now + store.LEASE + timedelta(seconds=1))
        with pytest.raises(store.LostLease):
            await store.note(db, ask_id, owner=old, head_sha="wrong")
        with pytest.raises(store.LostLease):
            await store.finish(db, ask_id, owner=old, state="failed", now=world.now)
    row = await world.row(ask_id)
    assert row.state == "queued" and row.head_sha is None and row.run_id == "saved"
    new = uuid.uuid4()
    async with world.sm.begin() as db:
        assert await store.claim_resume(db, ask_id, owner=new, now=world.now)
        with pytest.raises(store.LostLease):
            await store.note(db, ask_id, owner=old, head_sha="still wrong")
        with pytest.raises(store.LostLease):
            await store.finish(db, ask_id, owner=old, state="failed", now=world.now)
    assert (await world.row(ask_id)).state == "running"


async def test_a_lost_owner_cannot_charge_the_new_owners_reserve(world: World) -> None:
    ask_id = await world.ask()
    old, new = uuid.uuid4(), uuid.uuid4()
    async with world.sm.begin() as db:
        assert await store.claim(
            db,
            ask_id,
            owner=old,
            now=world.now,
            max_usd=Decimal(5),
            monthly_usd=Decimal(150),
            max_running=6,
        )
        assert await store.note(db, ask_id, owner=old, run_id="run-1")
        await store.take_lost(db, now=world.now + store.LEASE + timedelta(seconds=1))
        assert await store.claim_resume(db, ask_id, owner=new, now=world.now)
    async with world.sm.begin() as db:
        with pytest.raises(RuntimeError, match="lease"):
            await store.charge_reserve(db, ask_id, owner=old)
    row = await world.row(ask_id)
    assert row.cost_usd == 0 and row.reserved_usd == Decimal(5)


async def test_a_measured_run_replaces_an_estimate(world: World) -> None:
    ask_id = await world.ask()
    owner = uuid.uuid4()
    async with world.sm.begin() as db:
        assert isinstance(
            await store.claim(
                db,
                ask_id,
                owner=owner,
                now=world.now,
                max_usd=Decimal(5),
                monthly_usd=Decimal(150),
                max_running=6,
            ),
            GithubAskRow,
        )
        await store.note(db, ask_id, owner=owner, run_id="measured")
        await store.charge_reserve(db, ask_id, owner=owner)
    async with world.sm.begin() as db:
        assert await store.record_run(
            db,
            ask_id,
            tenant_id=world.tenant_id,
            owner=owner,
            run=RunCost(
                step="review",
                provider="p",
                model="m",
                native_id="measured",
                outcome="done",
                cost_usd=Decimal("1.20"),
            ),
        )
    row = await world.row(ask_id)
    assert (row.cost_usd, row.cost_estimated) == (Decimal("1.20"), False)


async def test_measured_cost_corrects_estimated_row_for_same_run_once(world: World) -> None:
    ask_id = await world.ask()
    first, second = uuid.uuid4(), uuid.uuid4()
    async with world.sm.begin() as db:
        assert isinstance(
            await store.claim(
                db,
                ask_id,
                owner=first,
                now=world.now,
                max_usd=Decimal(5),
                monthly_usd=Decimal(150),
                max_running=6,
            ),
            GithubAskRow,
        )
        assert await store.note(db, ask_id, owner=first, environment_id="e", run_id="same")
        assert await store.record_run(
            db,
            ask_id,
            tenant_id=world.tenant_id,
            owner=first,
            run=RunCost(
                step="review",
                provider="p",
                model="m",
                native_id="same",
                outcome="failed",
                cost_usd=Decimal(5),
                cost_estimated=True,
            ),
        )
    world.now += store.LEASE + timedelta(seconds=1)
    async with world.sm.begin() as db:
        await store.take_lost(db, now=world.now)
        assert await store.claim_resume(db, ask_id, owner=second, now=world.now)
        measured = RunCost(
            step="review",
            provider="p",
            model="m",
            native_id="same",
            outcome="done",
            input_tokens=100,
            output_tokens=20,
            cost_usd=Decimal("1.20"),
        )
        assert await store.record_run(
            db,
            ask_id,
            tenant_id=world.tenant_id,
            owner=second,
            run=measured,
        )
        assert await store.record_run(
            db,
            ask_id,
            tenant_id=world.tenant_id,
            owner=second,
            run=measured,
        )
    row = await world.row(ask_id)
    assert (row.cost_usd, row.cost_estimated) == (Decimal("1.20"), False)
    async with world.sm() as db:
        runs = (await db.scalars(select(GithubAskRun).where(GithubAskRun.ask_id == ask_id))).all()
        debits = (
            await db.scalars(
                select(TenantLedger.delta_usd).where(
                    TenantLedger.tenant_id == world.tenant_id,
                    TenantLedger.reason == "github_review_debit",
                )
            )
        ).all()
        usage = (
            await db.scalars(
                select(UsageEvent).where(
                    UsageEvent.managed_session_id == "same",
                )
            )
        ).all()
    assert len(runs) == 1 and (runs[0].cost_usd, runs[0].cost_estimated) == (
        Decimal("1.20"),
        False,
    )
    assert sorted(debits) == [Decimal("-5"), Decimal("3.80")]
    assert len(usage) == 1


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
    assert len(world.github.reactions) >= 2, "the refused ask was acknowledged before claim"
    assert "this month's limit of $8" in world.github.comments[101], "the person is told why"
    world.now = datetime(2027, 1, 1, tzinfo=UTC)
    later = await world.ask()
    await world.drain(runner)
    assert (await world.row(later)).state == "done", "a new month starts at zero"


async def test_a_refused_claim_leases_one_notice_before_another_runner_can_claim(
    world: World,
) -> None:
    ask_id = await world.ask()
    runner = world.runner(Model([]), monthly_usd=Decimal("0.01"))
    async with world.sm.begin() as db:
        first = await store.claim(
            db,
            ask_id,
            owner=runner.owner,
            now=world.now,
            max_usd=Decimal(5),
            monthly_usd=Decimal("0.01"),
            max_running=6,
        )
    async with world.sm.begin() as db:
        second = await store.claim(
            db,
            ask_id,
            owner=uuid.uuid4(),
            now=world.now,
            max_usd=Decimal(5),
            monthly_usd=Decimal("0.01"),
            max_running=6,
        )
    row = await world.row(ask_id)
    assert isinstance(first, GithubAskRow) and first.note == "month_spent" and second is None
    assert row.state == "running" and row.delivery_payload is None
    await runner._drive(first, runner._client(first), asyncio.Event(), resume=False)
    assert (await world.row(ask_id)).state == "refused"
    assert "this month's limit of $0.01" in world.github.comments[100]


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
    await _hang(model.held.wait(), "model start")
    second = await world.ask()
    await runner.sweep()
    await runner.tasks[second]
    assert (await world.row(second)).note == "already_running", "the second one is refused"
    await world.ask("stop")
    await world.drain(runner)


async def test_a_lost_ask_resumes_its_saved_provider_run(world: World) -> None:
    ask_id = await world.ask()
    owner = uuid.uuid4()
    async with world.sm.begin() as db:
        await store.claim(
            db,
            ask_id,
            owner=owner,
            now=world.now,
            max_usd=Decimal(5),
            monthly_usd=Decimal(150),
            max_running=6,
        )
        await store.note(
            db,
            ask_id,
            owner=owner,
            environment_id="e",
            run_id="r",
            head_sha=SHA,
            run_context={
                "sha": SHA,
                "changed": ["a.py"],
                "unavailable": [],
                "anchors": {"a.py": [1, 2]},
            },
        )
    model = Model([review_text()])
    runner = world.runner(model)
    await world.drain(runner)
    assert not model.cleared, "nor its run be touched"
    assert (await world.row(ask_id)).state == "running", "its process may still be alive"
    world.now += store.LEASE + timedelta(seconds=1)
    await world.drain(runner)
    if (await world.row(ask_id)).state == "delivering":
        await world.drain(runner)
    row = await world.row(ask_id)
    assert (row.state, row.cost_usd) == ("done", Decimal("1.20"))
    assert model.resumed == ["r"] and not model.orders, "it reattaches instead of starting again"
    assert len(world.github.reviews) == 1


async def test_stopping_a_missing_provider_run_settles_and_says_stopped(world: World) -> None:
    world.now = datetime.now(UTC)
    ask_id = await world.ask()
    old_owner = uuid.uuid4()
    async with world.sm.begin() as db:
        assert isinstance(
            await store.claim(
                db,
                ask_id,
                owner=old_owner,
                now=world.now,
                max_usd=Decimal(5),
                monthly_usd=Decimal(150),
                max_running=6,
            ),
            GithubAskRow,
        )
        assert await store.note(
            db,
            ask_id,
            owner=old_owner,
            environment_id="environment-1",
            run_id="gone",
            head_sha=SHA,
            run_context={"sha": SHA, "changed": ["a.py"], "unavailable": [], "anchors": {}},
        )
        assert await store.request_stop(db, repo_id=3, pr_number=12) == 1
    google = FakeTransport()
    google.environment_files["environment-1"] = {}
    runner = world.runner(Model([]))
    runner.worker = NeonWorker(google, poll_s=0.001)
    world.now += store.LEASE + timedelta(seconds=1)
    await world.drain(runner)
    await world.delivered(runner, ask_id)
    row = await world.row(ask_id)
    assert (row.state, row.cost_usd, row.cost_estimated) == ("stopped", Decimal(5), True)
    assert google.deleted_environments == ["environment-1"]
    assert "Stopped" in world.github.comments[100]


async def test_failed_cleanup_stays_pending_until_confirmed(world: World) -> None:
    ask_id = await world.ask()
    owner = uuid.uuid4()
    async with world.sm.begin() as db:
        assert isinstance(
            await store.claim(
                db,
                ask_id,
                owner=owner,
                now=world.now,
                max_usd=Decimal(5),
                monthly_usd=Decimal(150),
                max_running=6,
            ),
            GithubAskRow,
        )
        await store.note(db, ask_id, owner=owner, environment_id="e")
        await store.take_lost(db, now=world.now + store.LEASE + timedelta(seconds=1))
    assert (await world.row(ask_id)).cleanup_pending
    model = Model([], clear_ok=False)
    runner = world.runner(model)
    world.github.fail_comments = 2
    await world.drain(runner)
    assert (await world.row(ask_id)).cleanup_pending
    assert model.cleared == [("e", None)]
    assert (await world.row(ask_id)).state == "delivering"
    model.clear_ok = True
    await world.drain(runner)
    assert not (await world.row(ask_id)).cleanup_pending
    assert (await world.row(ask_id)).state == "delivering"
    assert model.cleared == [("e", None), ("e", None)]


async def test_two_sweeps_start_one_cleanup_per_ask(world: World) -> None:
    ask_id = await world.ask()
    async with world.sm.begin() as db:
        await db.execute(
            update(GithubAsk)
            .where(GithubAsk.id == ask_id)
            .values(state="done", environment_id="e", cleanup_pending=True)
        )
    entered = asyncio.Event()
    release = asyncio.Event()

    class WaitingModel(Model):
        async def clear(self, environment: str, run_id: str | None) -> bool:
            self.cleared.append((environment, run_id))
            entered.set()
            await release.wait()
            return True

    model = WaitingModel([])
    runner = world.runner(model)
    await runner.sweep()
    await _hang(entered.wait(), "test_two_sweeps_start_one_cleanup_per_ask")
    first_task = runner._cleanup_tasks[ask_id]
    await runner.sweep()
    assert runner._cleanup_tasks == {ask_id: first_task}
    assert model.cleared == [("e", None)]
    release.set()
    await runner.wait()
    assert model.cleared == [("e", None)]


@pytest.mark.parametrize("later_environment", ["e1", "e2"])
async def test_late_cleanup_cannot_clear_a_newer_resource(
    world: World, later_environment: str
) -> None:
    ask_id = await world.ask()
    first = world.runner(Model([]))
    async with world.sm.begin() as db:
        assert await store.claim(
            db,
            ask_id,
            owner=first.owner,
            now=world.now,
            max_usd=Decimal(5),
            monthly_usd=Decimal(150),
            max_running=6,
        )
        assert await store.note(db, ask_id, owner=first.owner, environment_id="e1", run_id="r1")
        assert await store.record_run(
            db,
            ask_id,
            tenant_id=world.tenant_id,
            owner=first.owner,
            run=RunCost(
                step="review",
                provider="p",
                model="m",
                native_id="r1",
                outcome="done",
                cost_usd=Decimal("0.10"),
            ),
        )
        assert await store.put_back(db, ask_id, owner=first.owner, keep_run=True)
        await db.execute(
            update(GithubAsk).where(GithubAsk.id == ask_id).values(cleanup_pending=True)
        )
    stale = await world.row(ask_id)
    entered, release = asyncio.Event(), asyncio.Event()

    class SlowCleanup(Model):
        async def clear(self, environment: str, run_id: str | None) -> bool:
            assert (environment, run_id) == ("e1", "r1")
            entered.set()
            await release.wait()
            return True

    first.worker = SlowCleanup([])
    first.heartbeat_s = 60
    second = world.runner(Model([]))
    old_cleanup = asyncio.create_task(first._cleanup(stale))
    await _hang(entered.wait(), "test_late_cleanup_cannot_clear_a_newer_resource")
    world.now += store.LEASE + timedelta(seconds=1)
    await second._cleanup(stale)
    async with world.sm.begin() as db:
        claimed = await store.claim(
            db,
            ask_id,
            owner=second.owner,
            now=world.now,
            max_usd=Decimal(5),
            monthly_usd=Decimal(150),
            max_running=6,
        )
        assert isinstance(claimed, GithubAskRow)
        assert await store.note(
            db, ask_id, owner=second.owner, environment_id=later_environment, run_id="r2"
        )
        assert await store.finish(db, ask_id, owner=second.owner, state="failed", now=world.now)
    release.set()
    with pytest.raises(store.LostLease):
        await old_cleanup
    current = await world.row(ask_id)
    assert (current.environment_id, current.run_id, current.cleanup_pending) == (
        later_environment,
        "r2",
        True,
    )


async def test_retirement_captures_review_provider_resources(world: World) -> None:
    ask_id = await world.ask()
    async with world.sm.begin() as db:
        await db.execute(
            update(GithubAsk)
            .where(GithubAsk.id == ask_id)
            .values(environment_id="environment", run_id="run")
        )
        work = await retirement_store.collect_upstream(db, tenant_id=world.tenant_id)
    assert [json.loads(item) for item in work["github_review_resources"]] == [
        {"environment": "environment", "run": "run"}
    ]


async def test_a_crash_before_a_run_starts_is_free_and_said(world: World) -> None:
    ask_id = await world.ask()
    await world.drain(world.runner(Model([], error=RuntimeError("boom"))))
    row = await world.row(ask_id)
    assert (row.state, row.cost_usd) == ("failed", 0), "no provider run was created"
    assert "boom" not in world.github.comments[100], "the reason stays with the operator"


async def test_an_uncertain_create_charges_the_reserved_limit(world: World) -> None:
    ask_id = await world.ask()

    class Uncertain(Model):
        async def run(self, order: Order) -> Answer:
            await order.holds("environment", None)
            await order.creating()
            raise RuntimeError("network response lost during create")

    runner = world.runner(Uncertain([]))
    await world.drain(runner)
    assert (await world.row(ask_id)).state == "queued"
    world.now += (
        timedelta(minutes=runner.settings.github_reviews.max_minutes)
        + store.LEASE
        + timedelta(seconds=1)
    )
    await world.drain(runner)
    row = await world.row(ask_id)
    assert (row.cost_usd, row.cost_estimated) == (Decimal(5), True)
    async with world.sm() as db:
        debits = (
            await db.scalars(
                select(TenantLedger.delta_usd).where(TenantLedger.tenant_id == world.tenant_id)
            )
        ).all()
    assert Decimal("-5") in debits
    async with world.sm() as db:
        rows = await store.spend(
            db, tenant_id=world.tenant_id, by="model", since=world.now - timedelta(days=1)
        )
    assert [(r.name, r.cost_usd, r.estimated) for r in rows] == [
        ("unknown (the run was lost)", Decimal(5), True),
    ]


async def test_an_explicit_create_refusal_is_free(world: World) -> None:
    ask_id = await world.ask()

    class Refused(Model):
        async def run(self, order: Order) -> Answer:
            await order.holds("environment", None)
            await order.creating()
            raise NotStarted("Google refused: overloaded", later=False)

    await world.drain(world.runner(Refused([])))
    row = await world.row(ask_id)
    assert (row.state, row.cost_usd, row.cost_estimated) == ("failed", Decimal(0), False)
    assert row.run_context is None and row.reserved_usd == 0
    assert "No review" in world.github.comments[100]


async def test_saved_stop_before_create_ends_stopped_without_a_provider_run(world: World) -> None:
    ask_id = await world.ask()
    google = FakeTransport()
    upload = google.upload_archive

    async def stop_after_upload(*args: Any, **kwargs: Any) -> None:
        await upload(*args, **kwargs)
        async with world.sm.begin() as db:
            assert await store.request_stop(db, repo_id=3, pr_number=12) == 1

    google.upload_archive = stop_after_upload  # type: ignore[method-assign]
    runner = world.runner(Model([]))
    runner.worker = NeonWorker(google, poll_s=0.001)
    await world.drain(runner)
    await world.delivered(runner, ask_id)
    row = await world.row(ask_id)
    assert (row.state, row.cost_usd, row.reserved_usd) == ("stopped", 0, 0)
    assert google.requests == []
    assert google.deleted_environments == ["environment-1"]
    assert "Stopped" in world.github.comments[100]


async def test_retryable_refusal_keeps_unconfirmed_sandbox_for_cleanup(world: World) -> None:
    world.now = datetime.now(UTC)
    ask_id = await world.ask()
    google = FakeTransport()
    google.responses = [ProviderError("rate_limited", retryable=True)]

    async def delete_refused(_environment: str) -> None:
        raise ProviderError("overloaded", retryable=True)

    google.delete_environment = delete_refused  # type: ignore[method-assign]
    runner = world.runner(Model([]))
    runner.worker = NeonWorker(google, poll_s=0.001)
    await world.drain(runner)
    row = await world.row(ask_id)
    assert row.state == "queued" and row.cleanup_pending
    assert row.environment_id == "environment-1"
    await world.drain(runner)
    assert len(google.requests) == 1, "cleanup must finish before another create"
    google.delete_environment = FakeTransport.delete_environment.__get__(google)
    await world.drain(runner)
    row = await world.row(ask_id)
    assert not row.cleanup_pending and row.environment_id is None


async def test_stale_runner_cannot_claim_ask_requeued_for_cleanup(world: World) -> None:
    ask_id = await world.ask()
    first, second = world.runner(Model([])), world.runner(Model([]))
    async with world.sm() as db:
        stale = await store.queued(db, limit=50)
    assert any(row.id == ask_id for row in stale), "first runner read the queue"
    async with world.sm.begin() as db:
        assert isinstance(
            await store.claim(
                db,
                ask_id,
                owner=second.owner,
                now=world.now,
                max_usd=Decimal(5),
                monthly_usd=Decimal(150),
                max_running=6,
            ),
            GithubAskRow,
        )
        assert await store.note(db, ask_id, owner=second.owner, environment_id="environment-1")
        assert await store.put_back(db, ask_id, owner=second.owner)
    assert (await world.row(ask_id)).cleanup_pending
    async with world.sm.begin() as db:
        claimed = await store.claim(
            db,
            ask_id,
            owner=first.owner,
            now=world.now,
            max_usd=Decimal(5),
            monthly_usd=Decimal(150),
            max_running=6,
        )
    assert claimed is None, "claim rechecks cleanup inside its transaction"
    assert (await world.row(ask_id)).environment_id == "environment-1"


async def test_unconfirmed_cancel_requeues_saved_run_with_its_reserve(world: World) -> None:
    world.now = datetime.now(UTC)
    ask_id = await world.ask()
    google = FakeTransport()
    google.responses = [{"id": "run-1", "status": "in_progress"}]

    async def accepted_but_running(run_id: str) -> dict[str, Any]:
        google.cancelled.append(run_id)
        return google.saved[run_id]

    google.cancel = accepted_but_running  # type: ignore[method-assign]
    runner = world.runner(Model([]))
    runner.worker = NeonWorker(google, poll_s=0.005)
    await runner.sweep()
    assert await eventually(lambda: _run_id_saved(world, ask_id))
    async with world.sm.begin() as db:
        await store.request_stop(db, repo_id=3, pr_number=12)
    await _hang(runner.wait(), "test_unconfirmed_cancel_requeues_saved_run_with_its_reserve")
    row = await world.row(ask_id)
    assert row.state == "queued" and row.reserved_usd == Decimal(5)
    assert row.cost_usd == 0 and "Stopped" not in world.github.comments[100]
    assert row.run_id == "run-1" and row.environment_id == "environment-1"
    assert google.deleted_environments == []


async def test_shutdown_during_create_keeps_sandbox_until_grace_without_restarting(
    world: World,
) -> None:
    ask_id = await world.ask()
    creating = asyncio.Event()

    class Creating(Model):
        async def run(self, order: Order) -> Answer:
            self.orders.append(order)
            await order.holds("environment", None)
            await order.creating()
            creating.set()
            await asyncio.Event().wait()
            raise AssertionError("unreachable")

    runner = world.runner(Creating([]))
    await runner.sweep()
    await _hang(
        creating.wait(), "test_shutdown_during_create_charges_and_cleans_without_restarting"
    )
    await runner.close()
    row = await world.row(ask_id)
    assert (row.state, row.cost_usd, row.cost_estimated) == ("queued", Decimal(0), False)
    assert row.cleanup_pending and row.environment_id == "environment"
    assert row.reserved_usd == Decimal(5)
    assert "Working" in world.github.comments[100]
    after = Model([review_text()])
    recovery = world.runner(after)
    await world.drain(recovery)
    assert (await world.row(ask_id)).state == "queued"
    world.now += timedelta(minutes=91) + store.LEASE
    await world.drain(recovery)
    if (await world.row(ask_id)).state == "delivering":
        await world.drain(recovery)
    assert (await world.row(ask_id)).state == "failed"
    assert (await world.row(ask_id)).cost_usd == Decimal(5)
    assert "review failed on our side" in world.github.comments[100]
    assert not after.orders, "another paid run cannot start for the same ask"


@pytest.mark.parametrize(
    ("outcome", "words"),
    [("over_budget", "limit of $5"), ("timed_out", "90 minutes"), ("failed", "model run failed")],
)
async def test_a_run_without_a_result_says_why(world: World, outcome: Outcome, words: str) -> None:
    ask_id = await world.ask()
    await world.drain(world.runner(Model([], outcome=outcome)))
    assert words in world.github.comments[100], "the status comment gives the reason"
    row = await world.row(ask_id)
    assert (row.state, row.cost_usd) == (outcome, Decimal("1.20")), "its real cost is kept"


@pytest.mark.parametrize(("later", "state"), [(True, "queued"), (False, "failed")])
async def test_a_worker_that_cannot_start_costs_nothing(
    world: World, later: bool, state: str
) -> None:
    ask_id = await world.ask()
    await world.drain(world.runner(Model([], error=NotStarted("full", later=later))))
    row = await world.row(ask_id)
    assert (row.state, row.cost_usd) == (state, 0), "it waits for room, or ends unpaid"
    words = "starts by itself" if later else "Ask a Daimon admin"
    assert words in world.github.comments[100], "and the comment says which"


async def test_a_review_that_waited_says_working_only_once_it_runs(world: World) -> None:
    await world.ask()
    await world.drain(world.runner(Model([], error=NotStarted("full", later=True))))
    model = Model([], wait_for_stop=True)
    runner = world.runner(model)
    await world.started(runner, model)
    assert "starts by itself" in world.github.comments[100], "a new try may wait again"
    await model.orders[0].started()
    assert "Working on the review" in world.github.comments[100], "now it runs"
    await runner.close()


async def test_a_line_github_refuses_goes_in_the_text(world: World) -> None:
    world.github.refuse_lines = True
    await world.ask()
    await world.drain(world.runner(Model([review_text(FINDING)])))
    assert len(world.github.reviews) == 1, "it is posted once"
    assert "Wrong sign" in world.github.reviews[0]["body"], "with the finding in its text"


async def test_a_stale_commit_refusal_posts_the_body_without_a_commit(world: World) -> None:
    world.github.refuse_lines = True
    world.github.refuse_commit = True
    ask_id = await world.ask()
    await world.drain(world.runner(Model([review_text()])))
    assert (await world.row(ask_id)).state == "done"
    assert len(world.github.reviews) == 1
    posted = world.github.reviews[0]
    assert "commit_id" not in posted and posted["comments"] == []
    assert SHA[:8] in posted["body"]


async def test_old_finished_asks_without_an_account_are_retained_only_for_a_year(
    world: World,
) -> None:
    assert ("github_asks", 365) in [
        (name, days) for name, days, _run, _interval in rules(world.runner(Model([])).settings)
    ]
    old = await world.ask()
    recent = await world.ask()
    async with world.sm.begin() as db:
        await db.execute(
            update(GithubAsk)
            .where(GithubAsk.id == old)
            .values(state="done", finished_at=world.now - timedelta(days=366))
        )
        await db.execute(
            update(GithubAsk)
            .where(GithubAsk.id == recent)
            .values(state="done", finished_at=world.now - timedelta(days=2))
        )
        removed = await retention_store.delete_github_asks(
            db, before=world.now - timedelta(days=365), limit=50
        )
    async with world.sm() as db:
        assert removed == 1 and await store.get(db, old) is None
    assert await world.row(recent) is not None


async def test_a_queued_review_obeys_the_workspace_feature_when_it_runs(world: World) -> None:
    ask_id = await world.ask()
    async with world.sm.begin() as db:
        await feature_values.set_feature_value(
            db,
            tenant_id=world.tenant_id,
            target=FeatureTarget("workspace"),
            key="github_reviews",
            value="off",
            set_by=None,
            surface="system",
        )
    model = Model([review_text()])
    await world.drain(world.runner(model))
    assert (await world.row(ask_id)).state == "stopped"
    assert not model.orders and not world.github.reviews


async def test_a_stop_is_settled_when_reviews_are_off(world: World) -> None:
    waiting = await world.ask()
    stop_id = await world.ask("stop")
    async with world.sm.begin() as db:
        await feature_values.set_feature_value(
            db,
            tenant_id=world.tenant_id,
            target=FeatureTarget("workspace"),
            key="github_reviews",
            value="off",
            set_by=None,
            surface="system",
        )
    await world.drain(world.runner(Model([])))
    assert (await world.row(stop_id)).state == "stopped"
    assert (await world.row(waiting)).state in ("ignored", "stopped")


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
    runner = world.runner(Model([review_text(FINDING), "yes"]))
    await world.ask()
    await world.drain(runner)
    await world.ask("question", asker_id=6, asker_login="bo")
    await world.drain(runner)
    since = world.now - timedelta(days=1)

    async def spend(by: store.SpendBy) -> list[tuple[str, int, Decimal]]:
        async with world.sm() as db:
            rows = await store.spend(db, tenant_id=world.tenant_id, by=by, since=since)
        return [(r.name, r.asks, r.cost_usd) for r in rows]

    assert await spend("repo") == [("acme/model", 2, Decimal("2.40"))], "by repository"
    assert await spend("person") == [("ana", 1, Decimal("1.20")), ("bo", 1, Decimal("1.20"))], (
        "by the person who asked"
    )
    assert await spend("model") == [("m", 2, Decimal("2.40"))], "by model"
    assert await spend("month") == [("2026-12", 2, Decimal("2.40"))], "by month"
    assert [r[0].startswith("acme/model#12 ") for r in await spend("ask")] == [True, True], (
        "by single ask"
    )


async def test_spend_estimates_a_run_confirmed_absent_after_a_failed_read(
    world: World,
) -> None:
    ask_id = await world.ask()
    first = Model([], wait_for_stop=True, cost=Decimal("0.30"))
    runner = world.runner(first)
    await world.started(runner, first)
    assert await eventually(lambda: _run_id_saved(world, ask_id))
    await runner.close()
    saved_run = (await world.row(ask_id)).run_id
    assert saved_run is not None
    google = FakeTransport()
    google.reads[saved_run] = [ProviderError("overloaded", retryable=True)]
    unreadable = world.runner(Model([]))
    unreadable.worker = NeonWorker(google, poll_s=0.001)
    await world.drain(unreadable)
    async with world.sm() as db:
        rows = await store.spend(
            db, tenant_id=world.tenant_id, by="model", since=world.now - timedelta(days=1)
        )
    assert [(r.name, r.cost_usd, r.estimated) for r in rows] == [
        ("gemini-4-neon", Decimal(5), True),
    ]
    assert (await world.row(ask_id)).reserved_usd == 0
    await world.drain(world.runner(Model([review_text()], cost=Decimal("0.30"))))
    async with world.sm() as db:
        rows = await store.spend(
            db, tenant_id=world.tenant_id, by="model", since=world.now - timedelta(days=1)
        )
    assert [(r.name, r.cost_usd, r.estimated) for r in rows] == [
        ("gemini-4-neon", Decimal(5), True),
    ], "settlement does not charge the missing run twice"


async def test_erasing_a_person_leaves_only_the_costs_and_disconnecting_changes_nothing(
    world: World,
) -> None:
    ask_id = await world.ask()
    await world.drain(world.runner(Model([review_text()])))

    async def linked() -> uuid.UUID:
        async with world.sm.begin() as db:
            tenant = await make_tenant(db)
            account = await make_account(db, tenant=tenant)
            db.add(
                GitHubUserLink(
                    github_user_id=5,
                    login="ana",
                    encrypted_access_token=b"a",
                    encrypted_refresh_token=b"r",
                    access_expires_at=world.now + timedelta(hours=8),
                    refresh_expires_at=world.now + timedelta(days=180),
                )
            )
            await db.flush()
            db.add(
                AccountGitHubLink(
                    account_id=account.id,
                    github_user_id=5,
                    platform="discord",
                    platform_user_id="730000000000000003",
                    verified_via="discord_oauth",
                )
            )
            return account.id

    first = await linked()
    async with world.sm.begin() as db:
        assert await github_links.unlink_account(db, account_id=first) == 5, "it was connected"
    assert (await world.row(ask_id)).asker_login == "ana", "the spend still names who asked"
    await purge_account(doors=(), confirmation=None, sm=world.sm, account_id=await linked())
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


@dataclass(frozen=True)
class ResolutionCase:
    name: str
    saved: str
    block: str
    first_read: str = "ok"
    past: bool = False
    after_settlement: str = "none"
    post: str = "result"
    saved_age_hours: int = 0
    slots_full: bool = False
    shutdown: bool = False


# These are the reachable cells of saved result × block × first read × deadline ×
# publication error. A plain or missing result has no provider read. A blocked ask
# never prepares a publication, so it cannot have an after-settlement GitHub error.
# An unfinished unblocked run with a future deadline has no terminal outcome to assert.
RESOLUTION_CASES = [
    ResolutionCase("a_rate_limit_after_settlement", "plain", "none", after_settlement="rate"),
    ResolutionCase("a_database_error_after_settlement", "plain", "none", after_settlement="db"),
    ResolutionCase(
        "paid_preparation_window_expired",
        "plain",
        "none",
        after_settlement="db",
        post="failed_saved",
        saved_age_hours=25,
    ),
    ResolutionCase("b_retryable_first_read_past_deadline", "provider", "none", "retry", True),
    ResolutionCase("first_read_timeout_then_completed", "provider", "none", "timeout"),
    ResolutionCase("c_person_stop_completed", "provider", "person", past=True, post="stop"),
    ResolutionCase("c_reviews_off_completed", "provider", "off", post="nothing"),
    ResolutionCase("c_archive_completed", "provider", "archive", post="nothing"),
    ResolutionCase("d_archived_saved_delivery", "delivery", "archive", post="nothing"),
    ResolutionCase(
        "neon_3_expired_archived_delivery_stops_before_expiry",
        "delivery",
        "archive",
        post="nothing",
        saved_age_hours=25,
    ),
    ResolutionCase("e_excluded_repository_recovery", "provider", "excluded", post="nothing"),
    ResolutionCase("plain_result_future", "plain", "none"),
    ResolutionCase("slots_full_saved_plain", "plain", "none", slots_full=True),
    ResolutionCase("shutdown_at_plain_commit", "plain", "none", shutdown=True),
    ResolutionCase(
        "permanent_post_refusal_keeps_paid_result",
        "plain",
        "none",
        after_settlement="permanent",
        post="failed_saved",
    ),
    ResolutionCase("plain_result_past_deadline", "plain", "none", past=True),
    ResolutionCase("completed_run_future", "provider", "none"),
    ResolutionCase("completed_run_past_deadline", "provider", "none", past=True),
    ResolutionCase("lost_preparation", "none", "none", post="failure"),
    ResolutionCase("lost_preparation_stopped", "none", "person", post="stop"),
    ResolutionCase("lost_preparation_excluded", "none", "excluded", post="nothing"),
]

_named_cells = {
    (case.saved, case.block, case.first_read, case.past, case.after_settlement)
    for case in RESOLUTION_CASES
}
for saved, block, first_read, past, error in product(
    ("none", "plain", "provider", "provider_running", "delivery"),
    ("none", "person", "off", "excluded", "archive"),
    ("ok", "retry"),
    (False, True),
    ("none", "rate", "db"),
):
    # A missing, plain or already-saved delivery has no provider status read.
    if saved in ("none", "plain", "delivery") and first_read != "ok":
        continue
    # Preparation loss and saved delivery have no running-work deadline to compare.
    if saved in ("none", "delivery") and past:
        continue
    # Blocking happens before publication, so it cannot produce a publication error.
    if block != "none" and error != "none":
        continue
    # Missing work has not settled money; a publication error cannot follow it.
    if saved == "none" and error != "none":
        continue
    # An unblocked running provider with no terminal result is intentionally still live.
    if saved == "provider_running" and (block == "none" or error != "none"):
        continue
    # A failed first read ends this sweep; an error after its later settlement is another cell.
    if saved == "provider" and first_read == "retry" and error != "none":
        continue
    # A delivery already saved cannot have a database failure while saving that delivery.
    if saved == "delivery" and error == "db":
        continue
    cell = saved, block, first_read, past, error
    if cell in _named_cells:
        continue
    post = (
        "nothing"
        if block in ("off", "excluded", "archive")
        else ("stop" if block == "person" else "failure" if saved == "none" else "result")
    )
    RESOLUTION_CASES.append(
        ResolutionCase("_".join(map(str, cell)), saved, block, first_read, past, error, post)
    )


@pytest.mark.parametrize("case", RESOLUTION_CASES, ids=lambda case: case.name)
async def test_one_leased_resolution_rule_for_recovery(world: World, case: ResolutionCase) -> None:
    """The saved answer wins over errors; only a live, allowed ask reaches GitHub."""
    world.now = datetime.now(UTC)
    ask_id = await world.ask()
    owner = uuid.uuid4()
    google = FakeTransport()
    google.environment_files["environment-1"] = {}
    model = Model([])
    async with world.sm.begin() as db:
        started = world.now - timedelta(minutes=2) if case.past else world.now
        claimed = await store.claim(
            db,
            ask_id,
            owner=owner,
            now=started,
            max_usd=Decimal(5),
            monthly_usd=Decimal(150),
            max_running=6,
        )
        assert isinstance(claimed, GithubAskRow)
        if case.saved == "delivery":
            assert await store.save_delivery(
                db,
                ask_id,
                owner=owner,
                kind="review",
                payload={
                    "primary": {
                        "commit_id": SHA,
                        "event": "COMMENT",
                        "body": "Done.",
                        "comments": [],
                    },
                    "fallback": {
                        "commit_id": SHA,
                        "event": "COMMENT",
                        "body": "Done.",
                        "comments": [],
                    },
                },
                result_state="done",
                now=world.now - timedelta(hours=case.saved_age_hours),
            )
        elif case.saved == "plain":
            assert await store.note(
                db,
                ask_id,
                owner=owner,
                run_context={"sha": SHA, "changed": ["a.py"], "unavailable": [], "anchors": {}},
            )
            assert await store.record_run(
                db,
                ask_id,
                tenant_id=world.tenant_id,
                owner=owner,
                run=RunCost(
                    step="review",
                    provider="p",
                    model="m",
                    native_id="plain:one",
                    outcome="done",
                    cost_usd=Decimal("0.30"),
                ),
                plain_result={"outcome": "done", "text": review_text()},
                now=world.now - timedelta(hours=case.saved_age_hours),
            )
            assert await store.put_back(db, ask_id, owner=owner, keep_run=True)
        else:
            if case.saved in ("provider", "provider_running"):
                assert await store.note(
                    db,
                    ask_id,
                    owner=owner,
                    environment_id="environment-1",
                    run_id="run-1",
                    run_context={"sha": SHA, "changed": ["a.py"], "unavailable": [], "anchors": {}},
                )
                google.saved["run-1"] = {
                    "id": "run-1",
                    "status": "completed" if case.saved == "provider" else "in_progress",
                    "usage": {"total_input_tokens": 1000, "total_output_tokens": 100},
                    "steps": [
                        {
                            "type": "model_output",
                            "content": [{"type": "text", "text": review_text()}],
                        }
                    ],
                }
                if case.first_read == "retry":
                    google.reads["run-1"] = [ProviderError("overloaded", retryable=True)]
            else:
                assert await store.note(
                    db, ask_id, owner=owner, note="the process running it went away"
                )
            assert await store.put_back(db, ask_id, owner=owner, keep_run=True)

    if case.block == "person":
        async with world.sm.begin() as db:
            assert await store.request_stop(db, repo_id=3, pr_number=12) == 1
    elif case.block == "off":
        async with world.sm.begin() as db:
            await feature_values.set_feature_value(
                db,
                tenant_id=world.tenant_id,
                target=FeatureTarget("workspace"),
                key="github_reviews",
                value="off",
                set_by=None,
                surface="system",
            )
    elif case.block == "archive":
        await set_provision_status(world.sm, tenant_id=world.tenant_id, archive=True)

    runner = world.runner(
        model,
        **({"excluded_repos": ("acme/model",)} if case.block == "excluded" else {}),
        max_minutes=1 if case.past else 20,
    )
    if case.saved in ("provider", "provider_running"):
        runner.worker = NeonWorker(google, poll_s=0.001)
    if case.first_read == "timeout":
        original_get = google.get
        first_get = True

        async def timed_out_get(run_id: str) -> dict[str, Any]:
            nonlocal first_get
            if first_get:
                first_get = False
                raise TimeoutError
            return await original_get(run_id)

        google.get = timed_out_get  # type: ignore[method-assign]  # provider timeout boundary
    if case.slots_full:
        runner._running[uuid.uuid4()] = asyncio.Event()  # pyright: ignore[reportPrivateUsage]
    if case.after_settlement == "permanent":
        world.github.refuse_posts = True
    limited: httpx.AsyncClient | None = None
    if case.after_settlement == "rate" and case.saved == "delivery":
        world.github.limited_posts = 1
    elif case.after_settlement == "rate":
        left = 3  # the two safe-read retries and the final GitHub attempt

        def limited_pull(request: httpx.Request) -> httpx.Response:
            nonlocal left
            if request.method == "GET" and request.url.path.endswith("/pulls/12") and left:
                left -= 1
                return httpx.Response(
                    403, headers={"x-ratelimit-remaining": "0", "x-ratelimit-reset": "0"}
                )
            return world.github(request)

        limited = httpx.AsyncClient(transport=httpx.MockTransport(limited_pull))
        runner.http = limited
    trigger = f"resolution_refusal_{uuid.uuid4().hex}"
    if case.after_settlement == "db":
        async with world.sm.begin() as db:
            await db.execute(
                text(
                    f"CREATE FUNCTION {trigger}() RETURNS trigger LANGUAGE plpgsql AS $$ "
                    f"BEGIN IF NEW.id = '{ask_id}'::uuid AND NEW.state = 'delivering' "
                    "THEN RAISE EXCEPTION 'synthetic database refusal'; END IF; RETURN NEW; END $$"
                )
            )
            await db.execute(
                text(
                    f"CREATE TRIGGER {trigger} BEFORE UPDATE ON github_asks "
                    f"FOR EACH ROW EXECUTE FUNCTION {trigger}()"
                )
            )
    try:
        if case.name == "e_excluded_repository_recovery":
            entered, release = asyncio.Event(), asyncio.Event()
            original_get = google.get

            async def held_get(run_id: str) -> dict[str, Any]:
                entered.set()
                await release.wait()
                return await original_get(run_id)

            google.get = held_get  # type: ignore[method-assign]  # vendor read held in flight
            with stopped_clock() as clock:
                await clock.finish(runner.sweep())
                await clock.finish(entered.wait())
                async with world.sm() as db:
                    raw = await db.get(GithubAsk, ask_id)
                    assert raw is not None
                    original_lease = raw.lease_expires_at
                world.now += timedelta(seconds=1)
                await clock.advance(1)

                async def lease_renewed() -> None:
                    while True:
                        async with world.sm() as db:
                            raw = await db.get(GithubAsk, ask_id)
                            assert raw is not None and original_lease is not None
                            if (
                                raw.lease_expires_at is not None
                                and raw.lease_expires_at > original_lease
                            ):
                                return
                        await asyncio.sleep(
                            0
                        )  # sleep-ok: yield for the heartbeat under stopped_clock

                try:
                    await clock.finish(lease_renewed())
                finally:
                    release.set()
                    await clock.finish(runner.wait())
        elif case.shutdown:
            async with world.sm.begin() as db:
                resumed = await store.claim_resume(db, ask_id, owner=runner.owner, now=world.now)
            assert resumed is not None
            await runner._resolve(  # pyright: ignore[reportPrivateUsage]
                ask_id,
                asyncio.Event(),  # pyright: ignore[reportPrivateUsage]
                resume=True,
                shutdown=True,
            )
            await world.drain(runner)
        else:
            await world.drain(runner)
    finally:
        if case.after_settlement == "db":
            async with world.sm.begin() as db:
                await db.execute(text(f"DROP TRIGGER {trigger} ON github_asks"))
                await db.execute(text(f"DROP FUNCTION {trigger}()"))
    if case.saved == "provider_running":
        waiting = await world.row(ask_id)
        assert waiting.state == "queued" and waiting.reserved_usd == Decimal(5)
        world.now += timedelta(minutes=21) + store.LEASE + timedelta(seconds=1)
        await world.drain(runner)
    # A refused post needs the next sweep; a retryable read may recover in this one.
    if case.first_read in ("retry", "timeout") or case.after_settlement in ("rate", "db"):
        await world.drain(runner)
    if limited is not None:
        await limited.aclose()
    row = await world.row(ask_id)
    expected_state = (
        "done"
        if case.post == "result"
        else "failed"
        if case.post in ("failure", "failed_saved")
        else "stopped"
    )
    assert row.state == expected_state
    assert row.reserved_usd == 0
    assert not model.orders and not google.requests, "recovery starts no extra model call"
    if case.saved == "plain":
        assert row.cost_usd == Decimal("0.30")
    elif case.saved == "provider":
        assert row.cost_usd == Decimal("0.0045")
    elif case.saved == "provider_running":
        assert row.cost_usd == Decimal(5)
    else:
        assert row.cost_usd == 0
    if case.post == "result":
        assert len(world.github.reviews) == 1 and row.plain_result is None
        assert row.delivery_payload is not None, "the posted payload records what was sent"
    elif case.post == "failed_saved":
        assert not world.github.reviews and row.plain_result is not None
        if case.after_settlement == "permanent":
            assert row.delivery_payload is not None, "the refused result is retained"
        else:
            assert row.delivery_payload is None
    elif case.post == "nothing":
        assert not world.github.reviews and not world.github.comments
        assert not world.github.token_bodies and not world.github.archives_read
        assert row.delivery_payload is None and row.plain_result is None
    else:
        assert not world.github.reviews
        assert ("Stopped" if case.post == "stop" else "failed") in world.github.comments[100]
        assert row.plain_result is None
        if case.post == "stop":
            assert row.delivery_payload is None
    if case.block in ("off", "archive"):
        if case.block == "off":
            async with world.sm.begin() as db:
                await feature_values.set_feature_value(
                    db,
                    tenant_id=world.tenant_id,
                    target=FeatureTarget("workspace"),
                    key="github_reviews",
                    value="on",
                    set_by=None,
                    surface="system",
                )
        else:
            await set_provision_status(world.sm, tenant_id=world.tenant_id, archive=False)
        await world.drain(runner)
        assert not world.github.reviews and not world.github.comments


async def test_shutdown_at_plain_result_commit_keeps_the_paid_answer(world: World) -> None:
    ask_id = await world.ask()
    runner = world.runner(Model([]))
    async with world.sm.begin() as db:
        claimed = await store.claim(
            db,
            ask_id,
            owner=runner.owner,
            now=world.now,
            max_usd=Decimal(5),
            monthly_usd=Decimal(150),
            max_running=6,
        )
        assert isinstance(claimed, GithubAskRow)
        assert await store.record_run(
            db,
            ask_id,
            tenant_id=world.tenant_id,
            owner=runner.owner,
            run=RunCost(
                step="review",
                provider="p",
                model="m",
                native_id="plain:commit",
                outcome="done",
                cost_usd=Decimal("0.30"),
            ),
            plain_result={"outcome": "done", "text": review_text()},
        )
    # Shutdown decides from the committed result, even at the create-to-result boundary.
    await runner._resolve(  # pyright: ignore[reportPrivateUsage]
        ask_id,
        asyncio.Event(),
        resume=False,
        shutdown=True,  # pyright: ignore[reportPrivateUsage]
    )
    row = await world.row(ask_id)
    assert row.state == "queued" and row.plain_result is not None
    assert row.cost_usd == Decimal("0.30") and row.reserved_usd == 0
    assert row.delivery_payload is None and not world.github.reviews


async def test_erased_lost_preparation_keeps_its_charge_marker(world: World) -> None:
    ask_id = await world.ask()
    owner = uuid.uuid4()
    async with world.sm.begin() as db:
        claimed = await store.claim(
            db,
            ask_id,
            owner=owner,
            now=world.now,
            max_usd=Decimal(5),
            monthly_usd=Decimal(150),
            max_running=6,
        )
        assert isinstance(claimed, GithubAskRow)
        assert await store.mark_create_sent(db, ask_id, owner=owner, needs_environment=False)
    world.now += store.LEASE + timedelta(seconds=1)
    async with world.sm.begin() as db:
        await store.take_lost(db, now=world.now)
        await store.forget_person(db, github_user_id=5)
    row = await world.row(ask_id)
    assert row.note == "the process running it went away"
    assert row.run_context == {"create_sent": True}


async def test_saved_result_recovers_when_new_run_slots_are_full(world: World) -> None:
    ask_id = await world.ask()
    runner = world.runner(Model([]), max_running=1)
    async with world.sm.begin() as db:
        claimed = await store.claim(
            db,
            ask_id,
            owner=runner.owner,
            now=world.now,
            max_usd=Decimal(5),
            monthly_usd=Decimal(150),
            max_running=1,
        )
        assert isinstance(claimed, GithubAskRow)
        assert await store.note(
            db,
            ask_id,
            owner=runner.owner,
            run_context={"sha": SHA, "changed": ["a.py"], "unavailable": [], "anchors": {}},
        )
        assert await store.record_run(
            db,
            ask_id,
            tenant_id=world.tenant_id,
            owner=runner.owner,
            run=RunCost(
                step="review",
                provider="p",
                model="m",
                native_id="plain:full",
                outcome="done",
                cost_usd=Decimal("0.30"),
            ),
            plain_result={"outcome": "done", "text": review_text()},
        )
        assert await store.put_back(db, ask_id, owner=runner.owner, keep_run=True)
    runner._running[uuid.uuid4()] = asyncio.Event()  # pyright: ignore[reportPrivateUsage]
    await world.drain(runner)
    assert (await world.row(ask_id)).state == "done"
    assert len(world.github.reviews) == 1


async def test_stop_before_start_keeps_its_specific_notice(world: World) -> None:
    ask_id = await world.ask()
    async with world.sm.begin() as db:
        assert await store.request_stop(db, repo_id=3, pr_number=12) == 1
    await world.drain(world.runner(Model([])))
    assert (await world.row(ask_id)).state == "stopped"
    assert "Stopped before it started." in world.github.comments[100]


@pytest.mark.parametrize("stage", ["push", "delete"])
async def test_permanent_preclaim_refusal_ends_the_ask(world: World, stage: str) -> None:
    ask_id = await world.ask()
    if stage == "delete":
        world.now += timedelta(hours=25)
        world.github.comments[100] = "Waiting for a free place to run. It starts by itself."
        async with world.sm.begin() as db:
            await db.execute(
                update(GithubAsk).where(GithubAsk.id == ask_id).values(status_comment_id=100)
            )

    def refuse(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if stage == "push" and path.endswith("/collaborators/ana/permission"):
            return httpx.Response(403)
        if (
            stage == "delete"
            and request.method == "DELETE"
            and path.endswith("/issues/comments/100")
        ):
            return httpx.Response(403)
        return world.github(request)

    async with httpx.AsyncClient(transport=httpx.MockTransport(refuse)) as http:
        runner = world.runner(Model([]))
        runner.http = http
        await world.drain(runner)
    assert (await world.row(ask_id)).state == "failed"
    assert not world.github.reviews


async def test_excluded_stop_ask_does_not_read_github(world: World) -> None:
    ask_id = await world.ask("stop")
    await world.drain(world.runner(Model([]), excluded_repos=("acme/model",)))
    assert (await world.row(ask_id)).state == "stopped"
    assert not world.github.token_bodies and not world.github.reactions


@pytest.mark.parametrize("failure", ["network", "rate_limit", "blocked"])
async def test_failed_push_check_releases_preparation_immediately(
    world: World, failure: str
) -> None:
    ask_id = await world.ask()
    runner = world.runner(Model([review_text()]))

    async def github(request: httpx.Request) -> httpx.Response:
        if failure == "blocked" and request.url.path.endswith("/access_tokens"):
            async with world.sm.begin() as db:
                await feature_values.set_feature_value(
                    db,
                    tenant_id=world.tenant_id,
                    target=FeatureTarget("workspace"),
                    key="github_reviews",
                    value="off",
                    set_by=None,
                    surface="system",
                )
            return world.github(request)
        if "collaborators/" in request.url.path:
            if failure == "network":
                raise httpx.ConnectError("offline")
            if failure == "rate_limit":
                return httpx.Response(
                    403, headers={"x-ratelimit-remaining": "0", "x-ratelimit-reset": "0"}
                )
        return world.github(request)

    async with httpx.AsyncClient(transport=httpx.MockTransport(github)) as http:
        runner.http = http
        await world.drain(runner)
    row = await world.row(ask_id)
    async with world.sm() as db:
        leased = await db.scalar(select(GithubAsk.lease_owner).where(GithubAsk.id == ask_id))
    assert row.state == "queued" and leased is None
    if failure == "blocked":
        async with world.sm.begin() as db:
            await feature_values.set_feature_value(
                db,
                tenant_id=world.tenant_id,
                target=FeatureTarget("workspace"),
                key="github_reviews",
                value="on",
                set_by=None,
                surface="system",
            )
    runner.http = world.http
    await world.drain(runner)
    assert (await world.row(ask_id)).state == "done"
    assert not runner._clients  # pyright: ignore[reportPrivateUsage]


async def test_finished_ask_releases_its_github_client(world: World) -> None:
    ask_id = await world.ask()
    runner = world.runner(Model([review_text()]))
    await world.drain(runner)
    assert (await world.row(ask_id)).state == "done"
    assert not runner._clients  # pyright: ignore[reportPrivateUsage]


async def test_retried_review_delivery_reuses_client_through_status_edit(world: World) -> None:
    ask_id = await world.ask()
    runner = world.runner(Model([]))
    marker = f"<!-- daimon-ask:{ask_id} -->"
    review = {"commit_id": SHA, "event": "COMMENT", "body": f"Saved.\n\n{marker}", "comments": []}
    world.github.comments[100] = "Working"
    async with world.sm.begin() as db:
        assert await store.claim(
            db,
            ask_id,
            owner=runner.owner,
            now=world.now,
            max_usd=Decimal(5),
            monthly_usd=Decimal(150),
            max_running=6,
        )
        assert await store.note(db, ask_id, owner=runner.owner, status_comment_id=100)
        assert await store.save_delivery(
            db,
            ask_id,
            owner=runner.owner,
            kind="review",
            payload={"primary": review, "fallback": review},
            result_state="done",
            now=world.now,
        )
    await world.drain(runner)
    assert (await world.row(ask_id)).state == "done"
    assert "Done:" in world.github.comments[100]
    assert len(world.github.token_bodies) == 1
    assert not runner._clients  # pyright: ignore[reportPrivateUsage]


async def test_stopped_notice_expires_after_repeated_post_refusals(world: World) -> None:
    ask_id = await world.ask()
    owner = uuid.uuid4()
    async with world.sm.begin() as db:
        assert await store.claim(
            db,
            ask_id,
            owner=owner,
            now=world.now,
            max_usd=Decimal(5),
            monthly_usd=Decimal(150),
            max_running=6,
        )
        assert await store.save_delivery(
            db,
            ask_id,
            owner=owner,
            kind="notice",
            payload={"body": "Stopped."},
            result_state="stopped",
            now=world.now,
        )
        await store.request_stop(db, repo_id=3, pr_number=12)
    world.github.down = True
    runner = world.runner(Model([]))
    await world.drain(runner)
    assert (await world.row(ask_id)).state == "delivering"
    world.now += timedelta(hours=25)
    await world.drain(runner)
    assert (await world.row(ask_id)).state == "failed"


async def test_recorded_estimate_allows_cleanup_without_a_measured_read(world: World) -> None:
    ask_id = await world.ask()
    owner = uuid.uuid4()
    async with world.sm.begin() as db:
        assert await store.claim(
            db,
            ask_id,
            owner=owner,
            now=world.now,
            max_usd=Decimal(5),
            monthly_usd=Decimal(150),
            max_running=6,
        )
        assert await store.note(db, ask_id, owner=owner, environment_id="env", run_id="run")
        assert await store.record_run(
            db,
            ask_id,
            tenant_id=world.tenant_id,
            owner=owner,
            run=RunCost(
                step="review",
                provider="p",
                model="m",
                native_id="run",
                outcome="failed",
                cost_usd=Decimal(5),
                cost_estimated=True,
            ),
        )
        assert await store.finish(db, ask_id, state="failed", now=world.now, owner=owner)
        assert await store.claim_cleanup(db, ask_id, owner=owner, now=world.now)
        assert await store.cleaned(
            db, ask_id, owner=owner, now=world.now, environment_id="env", run_id="run"
        )
    assert not (await world.row(ask_id)).cleanup_pending


async def test_permanent_post_refusal_ends_with_the_paid_result_kept(world: World) -> None:
    ask_id = await world.ask()
    world.github.refuse_posts = True
    model = Model([review_text()])
    runner = world.runner(model)
    await world.drain(runner)
    row = await world.row(ask_id)
    assert row.state == "failed" and row.plain_result is not None
    assert row.cost_usd == Decimal("1.20") and row.reserved_usd == 0
    assert not world.github.reviews and len(model.orders) == 1
    await world.drain(runner)
    assert len(model.orders) == 1 and not world.github.reviews


async def test_paid_result_window_starts_when_the_result_is_saved(world: World) -> None:
    ask_id = await world.ask()
    owner = uuid.uuid4()
    async with world.sm.begin() as db:
        claimed = await store.claim(
            db,
            ask_id,
            owner=owner,
            now=world.now,
            max_usd=Decimal(5),
            monthly_usd=Decimal(150),
            max_running=6,
        )
        assert isinstance(claimed, GithubAskRow)
        assert await store.record_run(
            db,
            ask_id,
            tenant_id=world.tenant_id,
            owner=owner,
            run=RunCost(
                step="review",
                provider="p",
                model="m",
                native_id="plain:window",
                outcome="done",
                cost_usd=Decimal("0.30"),
            ),
            plain_result={"outcome": "done", "text": review_text()},
            now=world.now,
        )
    saved = await world.row(ask_id)
    assert saved.delivery_expires_at == world.now + timedelta(hours=24)
    world.now += timedelta(hours=1)
    async with world.sm.begin() as db:
        assert await store.save_delivery(
            db,
            ask_id,
            owner=owner,
            kind="notice",
            payload={"body": "Done."},
            result_state="done",
            now=world.now,
        )
    assert (await world.row(ask_id)).delivery_expires_at == saved.delivery_expires_at


async def test_stop_settles_after_a_retryable_provider_read(world: World) -> None:
    ask_id = await world.ask()
    owner = uuid.uuid4()
    google = FakeTransport()
    google.environment_files["environment-1"] = {}
    google.saved["run-1"] = {
        "id": "run-1",
        "status": "completed",
        "usage": {"total_input_tokens": 1000, "total_output_tokens": 100},
        "steps": [{"type": "model_output", "content": [{"type": "text", "text": review_text()}]}],
    }
    google.reads["run-1"] = [ProviderError("overloaded", retryable=True)]
    async with world.sm.begin() as db:
        claimed = await store.claim(
            db,
            ask_id,
            owner=owner,
            now=world.now,
            max_usd=Decimal(5),
            monthly_usd=Decimal(150),
            max_running=6,
        )
        assert isinstance(claimed, GithubAskRow)
        assert await store.note(
            db,
            ask_id,
            owner=owner,
            environment_id="environment-1",
            run_id="run-1",
            run_context={"sha": SHA, "changed": ["a.py"], "unavailable": [], "anchors": {}},
        )
        assert await store.put_back(db, ask_id, owner=owner, keep_run=True)
        assert await store.request_stop(db, repo_id=3, pr_number=12) == 1
    runner = world.runner(Model([]))
    runner.worker = NeonWorker(google, poll_s=0.001)
    await world.drain(runner)
    recovered = await world.row(ask_id)
    assert recovered.cost_usd == Decimal("0.0045") and recovered.reserved_usd == 0
    await world.drain(runner)
    settled = await world.row(ask_id)
    assert settled.state == "stopped" and settled.reserved_usd == 0
    assert "Stopped" in world.github.comments[100]


async def test_stopping_a_settled_run_never_reads_it_again(world: World) -> None:
    ask_id = await world.ask()
    old_owner = uuid.uuid4()
    async with world.sm.begin() as db:
        assert await store.claim(
            db,
            ask_id,
            owner=old_owner,
            now=world.now,
            max_usd=Decimal(5),
            monthly_usd=Decimal(150),
            max_running=6,
        )
        assert await store.note(
            db, ask_id, owner=old_owner, environment_id="environment-1", run_id="run-1"
        )
        assert await store.record_run(
            db,
            ask_id,
            tenant_id=world.tenant_id,
            owner=old_owner,
            run=RunCost(
                step="review",
                provider="p",
                model="m",
                native_id="run-1",
                outcome="stopped",
                cost_usd=Decimal("0.30"),
            ),
        )
        assert await store.put_back(db, ask_id, owner=old_owner, keep_run=True)
        assert await store.request_stop(db, repo_id=3, pr_number=12) == 1
    model = Model([], error=RuntimeError("a settled run must not be read"))
    runner = world.runner(model)
    await world.drain(runner)
    await world.delivered(runner, ask_id)
    row = await world.row(ask_id)
    assert row.state == "stopped" and row.cost_usd == Decimal("0.30")
    assert row.reserved_usd == 0 and not model.resumed
    assert "Stopped" in world.github.comments[100]


async def test_switching_reviews_off_during_a_run_stops_it_without_another_github_read(
    world: World,
) -> None:
    ask_id = await world.ask()
    model = Model([], wait_for_stop=True)
    runner = world.runner(model)
    with stopped_clock() as clock:
        try:
            await clock.finish(runner.sweep())
            await clock.finish(model.held.wait())
            reads_before = len(world.github.token_bodies)
            async with world.sm.begin() as db:
                await feature_values.set_feature_value(
                    db,
                    tenant_id=world.tenant_id,
                    target=FeatureTarget("workspace"),
                    key="github_reviews",
                    value="off",
                    set_by=None,
                    surface="system",
                )
            await clock.advance(0.1)
            await clock.finish(model.orders[0].stop.wait())
            await clock.finish(runner.wait())
        finally:
            await clock.finish(runner.close())
    row = await world.row(ask_id)
    assert row.state == "stopped" and row.reserved_usd == 0
    assert len(world.github.token_bodies) == reads_before
    assert not world.github.reviews


async def test_switch_off_after_provider_result_prevents_the_next_github_read(
    world: World,
) -> None:
    ask_id = await world.ask()
    blocked = False
    late_reads = 0

    class Switching(Model):
        async def run(self, order: Order) -> Answer:
            nonlocal blocked
            answer = await super().run(order)
            async with world.sm.begin() as db:
                await feature_values.set_feature_value(
                    db,
                    tenant_id=world.tenant_id,
                    target=FeatureTarget("workspace"),
                    key="github_reviews",
                    value="off",
                    set_by=None,
                    surface="system",
                )
            blocked = True
            return answer

    def observe(request: httpx.Request) -> httpx.Response:
        nonlocal late_reads
        if blocked and request.method == "GET" and request.url.path.endswith("/pulls/12"):
            late_reads += 1
        return world.github(request)

    async with httpx.AsyncClient(transport=httpx.MockTransport(observe)) as http:
        runner = world.runner(Switching([review_text()]))
        runner.http = http
        await world.drain(runner)
    row = await world.row(ask_id)
    assert row.state == "stopped" and row.cost_usd == Decimal("1.20")
    assert late_reads == 0 and not world.github.reviews


async def test_switch_off_between_failed_github_read_and_retry_sends_no_retry(
    world: World,
) -> None:
    ask_id = await world.ask()
    seen = 0

    async def wire(request: httpx.Request) -> httpx.Response:
        nonlocal seen
        if request.method == "GET" and request.url.path.endswith("/pulls/12"):
            seen += 1
            if seen == 1:
                async with world.sm.begin() as db:
                    await feature_values.set_feature_value(
                        db,
                        tenant_id=world.tenant_id,
                        target=FeatureTarget("workspace"),
                        key="github_reviews",
                        value="off",
                        set_by=None,
                        surface="system",
                    )
                return httpx.Response(503)
        return world.github(request)

    async with httpx.AsyncClient(transport=httpx.MockTransport(wire)) as http:
        runner = world.runner(Model([review_text()]))
        runner.http = http
        await world.drain(runner)
    assert seen == 1 and not world.github.reviews
    assert (await world.row(ask_id)).state == "stopped"


async def test_switch_off_during_upload_prevents_paid_create(world: World) -> None:
    ask_id = await world.ask()
    entered, release = asyncio.Event(), asyncio.Event()

    class HeldUpload(FakeTransport):
        async def upload_archive(
            self, environment_id: str, path: str, archive: bytes, *, overwrite: bool
        ) -> None:
            entered.set()
            await release.wait()
            await super().upload_archive(environment_id, path, archive, overwrite=overwrite)

    google = HeldUpload()
    google.responses = [
        {
            "id": "run-1",
            "status": "completed",
            "usage": {"total_input_tokens": 1000, "total_output_tokens": 100},
            "steps": [
                {"type": "model_output", "content": [{"type": "text", "text": review_text()}]}
            ],
        }
    ]
    runner = world.runner(Model([]))
    runner.worker = NeonWorker(google, poll_s=0.001)
    runner.heartbeat_s = 0
    with stopped_clock() as clock:
        try:
            await clock.finish(runner.sweep())
            await clock.finish(entered.wait())
            async with world.sm.begin() as db:
                await feature_values.set_feature_value(
                    db,
                    tenant_id=world.tenant_id,
                    target=FeatureTarget("workspace"),
                    key="github_reviews",
                    value="off",
                    set_by=None,
                    surface="system",
                )
            release.set()
            await clock.finish(runner.wait())
        finally:
            release.set()
            await clock.finish(runner.close())
    assert not google.requests
    assert (await world.row(ask_id)).state == "stopped"


async def test_expired_upload_owner_cannot_create_a_run_for_the_new_owner(world: World) -> None:
    ask_id = await world.ask()
    entered, release = asyncio.Event(), asyncio.Event()

    class HeldUpload(FakeTransport):
        async def upload_archive(
            self, environment_id: str, path: str, archive: bytes, *, overwrite: bool
        ) -> None:
            entered.set()
            await release.wait()
            await super().upload_archive(environment_id, path, archive, overwrite=overwrite)

    google = HeldUpload()
    old = world.runner(Model([]))
    old.worker = NeonWorker(google, poll_s=0.001)
    old.heartbeat_s = 60
    await old.sweep()
    await _hang(entered.wait(), "old owner entered upload")
    world.now += store.LEASE + timedelta(seconds=1)
    async with world.sm.begin() as db:
        assert [row.id for row in await store.take_lost(db, now=world.now)] == [ask_id]
        next_owner = world.runner(Model([]))
        assert await store.claim_resume(db, ask_id, owner=next_owner.owner, now=world.now)
    release.set()
    await _hang(old.wait(), "old owner lost upload lease")
    assert not google.requests, "the former owner cannot create a provider run"
    row = await world.row(ask_id)
    async with world.sm() as db:
        assert (
            await db.scalar(select(GithubAsk.lease_owner).where(GithubAsk.id == ask_id))
            == next_owner.owner
        )
    assert row.environment_id == "environment-1"
    assert row.cleanup_pending


async def test_create_mark_rejects_an_owner_who_lost_the_lease(world: World) -> None:
    ask_id = await world.ask()
    owner = uuid.uuid4()
    async with world.sm.begin() as db:
        assert await store.claim(
            db,
            ask_id,
            owner=owner,
            now=world.now,
            max_usd=Decimal(5),
            monthly_usd=Decimal(150),
            max_running=6,
        )
        assert await store.note(db, ask_id, owner=owner, environment_id="environment-1")
    async with world.sm.begin() as db:
        with pytest.raises(store.LostLease):
            await store.mark_create_sent(db, ask_id, owner=uuid.uuid4())
    assert (await world.row(ask_id)).run_context is None


async def test_cleanup_cannot_forget_an_unsettled_run(world: World) -> None:
    ask_id = await world.ask()
    owner = uuid.uuid4()
    async with world.sm.begin() as db:
        assert await store.claim(
            db,
            ask_id,
            owner=owner,
            now=world.now,
            max_usd=Decimal(5),
            monthly_usd=Decimal(150),
            max_running=6,
        )
        assert await store.note(db, ask_id, owner=owner, environment_id="env", run_id="run")
        assert await store.save_delivery(
            db,
            ask_id,
            owner=owner,
            kind="notice",
            payload={"body": "Stopped."},
            result_state="stopped",
            now=world.now,
        )
        assert await store.claim_cleanup(db, ask_id, owner=owner, now=world.now)
        assert not await store.cleaned(
            db,
            ask_id,
            owner=owner,
            now=world.now,
            environment_id="env",
            run_id="run",
        )
    row = await world.row(ask_id)
    assert row.cleanup_pending and row.run_id == "run" and row.environment_id == "env"


@pytest.mark.parametrize("delivering", [False, True])
async def test_cleanup_corrects_an_estimated_charge_from_completed_provider_usage(
    world: World,
    delivering: bool,
) -> None:
    ask_id = await world.ask()
    google = FakeTransport()
    google.environment_files["environment-1"] = {}
    google.saved["run-1"] = {
        "id": "run-1",
        "status": "completed",
        "usage": {
            "total_input_tokens": 100_000,
            "total_cached_tokens": 60_000,
            "total_output_tokens": 2_000,
        },
        "steps": [],
    }
    runner = world.runner(Model([]))
    runner.worker = NeonWorker(google, poll_s=0.001)
    async with world.sm.begin() as db:
        claimed = await store.claim(
            db,
            ask_id,
            owner=runner.owner,
            now=world.now,
            max_usd=Decimal(5),
            monthly_usd=Decimal(150),
            max_running=6,
        )
        assert isinstance(claimed, GithubAskRow)
        assert await store.note(
            db, ask_id, owner=runner.owner, environment_id="environment-1", run_id="run-1"
        )
        await store.charge_reserve(db, ask_id, owner=runner.owner)
        if delivering:
            assert await store.save_delivery(
                db,
                ask_id,
                owner=runner.owner,
                kind="notice",
                payload={"body": "The review failed on our side."},
                result_state="failed",
                now=world.now,
            )
        else:
            assert await store.finish(db, ask_id, state="failed", now=world.now, owner=runner.owner)
    if delivering:
        await runner._cleanup(await world.row(ask_id))  # pyright: ignore[reportPrivateUsage]
    else:
        await world.drain(runner)
    row = await world.row(ask_id)
    assert row.cost_usd == Decimal("0.159") and not row.cost_estimated
    assert row.reserved_usd == 0 and not row.cleanup_pending
    async with world.sm() as db:
        debits = (
            await db.scalars(
                select(TenantLedger.delta_usd).where(
                    TenantLedger.tenant_id == world.tenant_id,
                    TenantLedger.reason == "github_review_debit",
                )
            )
        ).all()
    assert sum(debits, Decimal(0)) == Decimal("-0.159")


async def test_failed_status_read_then_completed_run_settles_measured_cost(world: World) -> None:
    world.now = datetime.now(UTC)
    ask_id = await world.ask()
    owner = uuid.uuid4()
    google = FakeTransport()
    google.environment_files["environment-1"] = {}
    google.saved["run-1"] = {
        "id": "run-1",
        "status": "completed",
        "usage": {
            "total_input_tokens": 100_000,
            "total_cached_tokens": 60_000,
            "total_output_tokens": 2_000,
        },
        "steps": [],
    }
    google.reads["run-1"] = [ProviderError("overloaded", retryable=True)]
    async with world.sm.begin() as db:
        started = world.now - timedelta(minutes=1) - store.LEASE - timedelta(seconds=1)
        claimed = await store.claim(
            db,
            ask_id,
            owner=owner,
            now=started,
            max_usd=Decimal(5),
            monthly_usd=Decimal(150),
            max_running=6,
        )
        assert isinstance(claimed, GithubAskRow)
        assert await store.note(
            db,
            ask_id,
            owner=owner,
            environment_id="environment-1",
            run_id="run-1",
            run_context={"sha": SHA, "changed": ["a.py"], "unavailable": [], "anchors": {}},
        )
        assert await store.put_back(db, ask_id, owner=owner, keep_run=True)
    runner = world.runner(Model([]), max_minutes=1)
    runner.worker = NeonWorker(google, poll_s=0.001)
    await world.drain(runner)
    first = await world.row(ask_id)
    assert first.state in ("delivering", "failed")
    assert first.reserved_usd == 0 and first.cost_usd == Decimal("0.159")
    await world.drain(runner)
    row = await world.row(ask_id)
    assert row.state == "failed" and row.cost_usd == Decimal("0.159")
    assert not row.cost_estimated and not row.cleanup_pending
    assert row.reserved_usd == 0 and not world.github.reviews


async def test_shutdown_applies_the_disabled_review_block_to_a_saved_result(world: World) -> None:
    ask_id = await world.ask()
    runner = world.runner(Model([]))
    async with world.sm.begin() as db:
        claimed = await store.claim(
            db,
            ask_id,
            owner=runner.owner,
            now=world.now,
            max_usd=Decimal(5),
            monthly_usd=Decimal(150),
            max_running=6,
        )
        assert isinstance(claimed, GithubAskRow)
        assert await store.record_run(
            db,
            ask_id,
            tenant_id=world.tenant_id,
            owner=runner.owner,
            run=RunCost(
                step="review",
                provider="p",
                model="m",
                native_id="plain:shutdown-block",
                outcome="done",
                cost_usd=Decimal("0.30"),
            ),
            plain_result={"outcome": "done", "text": review_text()},
            now=world.now,
        )
        await feature_values.set_feature_value(
            db,
            tenant_id=world.tenant_id,
            target=FeatureTarget("workspace"),
            key="github_reviews",
            value="off",
            set_by=None,
            surface="system",
        )
    await runner._resolve(  # pyright: ignore[reportPrivateUsage]
        ask_id,
        asyncio.Event(),
        resume=False,
        shutdown=True,  # pyright: ignore[reportPrivateUsage]
    )
    row = await world.row(ask_id)
    assert row.state == "stopped" and row.reserved_usd == 0
    assert row.plain_result is None and row.delivery_payload is None
    assert row.cost_usd == Decimal("0.30") and not world.github.token_bodies


async def test_shutdown_resolves_the_current_claim_not_the_queued_sweep_row(world: World) -> None:
    ask_id = await world.ask()
    model = Model([], wait_for_stop=True)
    runner = world.runner(model)
    with stopped_clock() as clock:
        await clock.finish(runner.sweep())
        await clock.finish(model.held.wait())
        async with world.sm.begin() as db:
            await feature_values.set_feature_value(
                db,
                tenant_id=world.tenant_id,
                target=FeatureTarget("workspace"),
                key="github_reviews",
                value="off",
                set_by=None,
                surface="system",
            )
        await clock.finish(runner.close())
    row = await world.row(ask_id)
    assert row.state == "stopped" and row.reserved_usd == 0
    assert row.delivery_payload is None and not world.github.reviews
