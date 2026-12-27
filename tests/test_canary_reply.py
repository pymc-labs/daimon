"""The canary reads Daimon's reply in each shape Daimon posts it."""

from __future__ import annotations

import importlib.util
import io
import json
import sys
import urllib.error
from collections.abc import Iterator
from datetime import datetime
from pathlib import Path
from types import ModuleType
from typing import Any

import pytest
from daimon.core.stores.mux_state import PostgresStateStore
from daimon.core.turn.outcomes import TurnObservation, drain_outcomes
from daimon.core.turn.termination import TerminationReason
from daimon.testing.db import committing_sessionmaker as committing_sessionmaker
from daimon.testing.db import db_clean as db_clean
from daimon.testing.db import db_engine as db_engine
from daimon.testing.db import db_schema as db_schema
from daimon.testing.factories import make_tenant
from mux.contracts.ids import ChannelRef, ModelRef, Provider, ResourceRef, ThreadRef
from mux.contracts.resources import ProviderBinding
from mux.contracts.usage import UsageObservation
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker


def _canary() -> ModuleType:
    path = Path(__file__).resolve().parents[1] / "scripts" / "canary.py"
    spec = importlib.util.spec_from_file_location("canary_script", path)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module  # its dataclass looks itself up here
    spec.loader.exec_module(module)
    return module


canary = _canary()
GAP = "  "


@pytest.mark.parametrize(
    "text",
    [
        "done",
        "Done.",
        f"done\n-# qa-chadmin{GAP}20s{GAP}$0.003 used",
        f"-# Research\ndone\n-# Research{GAP}3s",
    ],
    ids=["bare", "punctuated", "summary-line", "name-line"],
)
def test_the_answer_counts_with_or_without_its_small_lines(text: str) -> None:
    assert canary.answered(text)
    assert not canary.working({"content": text})
    assert not canary.finishing({"content": text})


@pytest.mark.parametrize(
    "text",
    [
        f"**Thinking**{GAP}0s\n-# Haiku 5.5{GAP}/model to change",
        f"-# Research\n**Working on it…**{GAP}12s\n> drafting",
        "Thinking…",
        "**Queued — waiting for a free slot…**",
        "**Thinking…**\n-# 12s\n-# Haiku 5.5",
        "-# Research\n**Working…**\n> drafting\n-# 1m 5s\n-# Opus 5.5",
    ],
    ids=["plain-card", "plain-card-name-line", "old-placeholder", "queued", "new", "new-named"],
)
def test_the_working_card_is_skipped_not_judged(text: str) -> None:
    assert canary.working({"content": text})


def test_a_card_is_read_from_its_components() -> None:
    card = {
        "content": "",
        "flags": 1 << 15,
        "components": [
            {"type": 17, "components": [{"type": 10, "content": "Daimon couldn't do it.\nRef X"}]}
        ],
    }
    text = canary.words(card)
    assert text == "Daimon couldn't do it.\nRef X", "an error card is a reply, not silence"
    assert not canary.answered(text)


@pytest.mark.parametrize("beside_stop", [False, True], ids=["action-row", "section-accessory"])
def test_the_working_card_as_a_card_is_skipped_not_judged(beside_stop: bool) -> None:
    """The working card is a card: its text and Stop sit in a container, with no content.

    The release before had Stop in an action row; now it sits beside the time and model.
    """
    button = {"type": 2, "style": 2, "label": "Stop", "custom_id": "x"}
    stop = {"type": 1, "components": [button]}
    text = {"type": 10, "content": f"**Working on it…**{GAP}12s\n> drafting\n-# Haiku 5.5"}
    if beside_stop:
        text = {"type": 10, "content": "**Working…**\n> drafting"}
        status = {"type": 10, "content": "-# 12s\n-# Haiku 5.5"}
        stop = {"type": 9, "components": [status], "accessory": button}
    card = {
        "content": "",
        "flags": 1 << 15,
        "components": [{"type": 17, "components": [text, {"type": 14}, stop]}],
    }
    words = canary.words(card)
    assert "Stop" not in words, "a button's label is not the card's words"
    assert canary.working(card)
    assert not canary.answered(words)


def _box(text: str) -> dict[str, object]:
    block = {"type": 10, "content": text}
    return {"content": "", "flags": 1 << 15, "components": [{"type": 17, "components": [block]}]}


DONE_BOX = _box("Done.")
SUMMARY = {"content": f"-# qa-openai{GAP}12s{GAP}$146.28 left"}


def test_a_finished_card_is_not_an_answer() -> None:
    assert canary.finishing(DONE_BOX) and canary.finishing(SUMMARY)
    assert not canary.working(DONE_BOX)


class _Clock:
    def __init__(self) -> None:
        self.now = 1000.0

    def time(self) -> float:
        return self.now

    def monotonic(self) -> float:
        return self.now

    def sleep(self, seconds: float) -> None:
        self.now += seconds


class _Thread:
    """A Discord thread whose messages change on each poll (newest first, as Discord sends)."""

    def __init__(self, polls: list[list[dict[str, Any]]]) -> None:
        self.polls = polls

    def call(self, method: str, path: str, payload: object = None) -> object:
        if method == "POST":
            return {"id": "1"}
        shown = self.polls.pop(0) if len(self.polls) > 1 else self.polls[0]
        return [{"author": {"id": canary.DAIMON_BOT}, **m} for m in reversed(shown)]


def _ask(polls: list[list[dict[str, Any]]], monkeypatch: pytest.MonkeyPatch) -> Any:
    clock = _Clock()
    monkeypatch.setattr(canary, "time", clock)
    check = canary.Check("anthropic", "9")
    canary.ask(_Thread(polls), check, "t", wait_s=180)
    return check


def test_the_answer_after_a_finished_card_is_judged(monkeypatch: pytest.MonkeyPatch) -> None:
    answer = {"content": f"done\n-# qa{GAP}2s"}
    check = _ask([[DONE_BOX], [SUMMARY], [DONE_BOX, answer]], monkeypatch)
    assert check.problem is None and check.reply == answer["content"]


@pytest.mark.parametrize("card", [DONE_BOX, SUMMARY], ids=["done-box", "bare-summary"])
def test_a_finished_card_alone_is_judged_after_the_grace(
    card: dict[str, object], monkeypatch: pytest.MonkeyPatch
) -> None:
    check = _ask([[card]], monkeypatch)
    assert check.problem == "Daimon finished without posting an answer"
    assert check.seconds is not None and check.seconds < 60, "fails well before the timeout"


def test_an_error_card_fails_at_once(monkeypatch: pytest.MonkeyPatch) -> None:
    check = _ask([[_box("Daimon couldn't do it.\nRef X")]], monkeypatch)
    assert check.problem and check.seconds == 5


@pytest.mark.parametrize(
    ("backend", "row_backend", "models", "problem"),
    [
        ("anthropic", "anthropic", ["claude-haiku-4-5"], None),
        ("openai", "openai", ["gpt-6-astra"], None),
        ("gemini", "gemini", ["gemini-4-argon"], None),
        ("gemini", "gemini", ["claude-haiku-4-5"], "another provider"),
        ("gemini", "gemini", ["gemini-4-argon", "claude-haiku-4-5"], "another provider"),
        ("gemini", "anthropic", ["gemini-4-argon"], "another backend"),
        ("gemini", None, ["gemini-4-argon"], "no backend"),
        ("gemini", "gemini", [], "no models"),
        ("gemini", "gemini", None, "no models"),
    ],
)
def test_the_outcome_proves_which_provider_answered(
    backend: str, row_backend: str | None, models: list[str] | None, problem: str | None
) -> None:
    check = canary.Check(backend, "9", seconds=5, thread="1")
    row = {
        "backend": row_backend,
        "channel_id": "9",
        "thread_id": "1",
        "reason": "completed",
        "duration_ms": 4000,
        "cost_usd": None,
        "model_ids": models,
    }
    canary.judge(check, [row], 180)
    assert check.ok == (problem is None)
    if problem is not None:
        assert problem in check.problem


def test_a_missing_outcome_cannot_pass() -> None:
    check = canary.Check("gemini", "9", seconds=5, thread="1")
    canary.judge(check, [], 180)
    assert not check.ok and "0 outcome rows" in check.problem


@pytest.mark.parametrize(
    ("provider", "profile", "model"),
    [
        ("anthropic", "anthropic.managed_agents", "claude-haiku-4-5"),
        ("openai", "openai.persistent_workspace", "gpt-6-astra"),
        ("gemini", "gemini.inline_reuse", "gemini-4-argon"),
    ],
)
async def test_canary_reads_the_binding_and_outcome_written_by_the_turn_stores(
    committing_sessionmaker: async_sessionmaker[AsyncSession],
    provider: Provider,
    profile: str,
    model: str,
) -> None:
    sessions = committing_sessionmaker
    async with sessions.begin() as db:
        tenant = await make_tenant(db)
    thread = ThreadRef(
        channel=ChannelRef(tenant_id=str(tenant.id), platform="discord", channel_id="9"),
        thread_id="1",
    )
    native = ResourceRef(
        id="native-session",
        kind="session",
        provider=provider,
        tenant_id=str(tenant.id),
        account_scope_id="test-workspace",
    )
    await PostgresStateStore(sessions).put_binding(
        ProviderBinding(
            id="binding-id",
            thread=thread,
            provider=provider,
            profile=profile,
            native_refs={"session": native.id},
            generation=1,
            config_revision=1,
        ),
        expected_generation=0,
    )
    observation = TurnObservation(
        sessions, tenant.id, "discord", channel_id="9", thread_id="1", session_id=native.id
    )
    observation.note_usage(
        UsageObservation(
            id="usage",
            revision=1,
            session=native,
            model=ModelRef(provider=provider, id=model),
            grain="model_request",
            basis="increment",
            completeness="measured",
            observed_at=observation.started_at,
        )
    )
    observation.finish(reason=TerminationReason.COMPLETED)
    await drain_outcomes()

    async with sessions() as db:
        await db.execute(text("SET TRANSACTION READ ONLY"))
        row = (await db.execute(text(canary.OUTCOME_SQL), {"threads": ["1"]})).mappings().one()
    assert row["backend"] == provider
    assert row["model_ids"] == [model]
    check = canary.Check(provider, "9", seconds=5, thread="1")
    canary.judge(check, [dict(row)], 180)
    assert check.ok, check.problem


@pytest.mark.parametrize(
    ("extra", "problem"),
    [
        ({"content": "", "attachments": [{"id": "2"}]}, "attachment"),
        (_box("Gemini 4 Argon isn’t available on this server's Google plan."), "unavailable model"),
        ({"content": "More text"}, "not the requested answer"),
        ({"content": "", "attachments": [{"id": "2"}], "author": {"id": "other"}}, None),
    ],
    ids=["attachment-only", "notice", "extra-text", "another-author"],
)
@pytest.mark.parametrize("read_outcomes", [True, False], ids=["staging", "production"])
def test_the_staging_canary_checks_the_thread_again_after_the_outcome(
    extra: dict[str, Any],
    problem: str | None,
    read_outcomes: bool,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    clock = _Clock()
    answer = {"content": "done"}
    discord = _Thread([[answer], [answer]])
    check = canary.Check("gemini", "9")
    settle_s = 0.01
    sleeps: list[float] = []
    outcome_read = False
    advance = clock.sleep

    def sleep(seconds: float) -> None:
        sleeps.append(seconds)
        advance(seconds)
        if outcome_read:
            assert seconds == settle_s
            discord.polls[-1].append(extra)

    def connect(_token: str) -> _Thread:
        return discord

    def outcomes(threads: list[str]) -> list[dict[str, object]]:
        nonlocal outcome_read
        assert read_outcomes and threads == ["1"]
        assert discord.polls == [[answer]], (
            "the attachment has not arrived when the outcome commits"
        )
        outcome_read = True
        return [
            {
                "backend": "gemini",
                "channel_id": "9",
                "thread_id": "1",
                "reason": "completed",
                "duration_ms": 4000,
                "cost_usd": None,
                "model_ids": ["gemini-4-argon"],
            }
        ]

    monkeypatch.setattr(clock, "sleep", sleep)
    monkeypatch.setattr(canary, "time", clock)
    monkeypatch.setattr(canary, "DAIMON_BOT", "bot")
    monkeypatch.setattr(canary, "Discord", connect)
    monkeypatch.setattr(canary, "qa_token", lambda: "offline")
    monkeypatch.setattr(canary, "outcomes", outcomes)
    canary.run([check], 180, 180, read_outcomes, output_settle_s=settle_s)
    expected = problem if read_outcomes else None
    assert check.ok == (expected is None)
    if expected is not None:
        assert expected in check.problem
    assert check.seconds == 5, "reading the settled thread does not add to answer latency"
    assert sleeps == ([5, settle_s] if read_outcomes else [5])


def test_deploy_lookup_uses_observed_github_run_and_job_fields(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    observed_run = {
        "id": 51392455098,
        "status": "completed",
        "updated_at": "2026-12-23T17:31:43Z",
    }
    observed_job = {
        "name": "Deploy to GCP (staging) / Deploy to GCP (staging)",
        "status": "completed",
        "conclusion": "success",
        "completed_at": "2026-12-23T17:31:42Z",
    }
    observed_dispatch = {
        "id": 50101468024,
        "event": "workflow_dispatch",
        "status": "completed",
        "updated_at": "2026-12-17T16:39:49Z",
    }
    clock = _Clock()
    monkeypatch.setattr(
        clock, "time", lambda: datetime.fromisoformat("2026-12-23T18:00:00Z").timestamp()
    )
    monkeypatch.setattr(canary, "time", clock)
    ci = "workflows/ci.yml/runs?branch=main&event=push"
    manual = "workflows/deploy.yml/runs?event=workflow_dispatch"
    jobs = "runs/51392455098/jobs?filter=latest"
    dispatch_jobs = "runs/50101468024/jobs?filter=latest"
    pages: dict[str, dict[str, object]] = {}

    class Response(io.BytesIO):
        def __init__(self, path: str) -> None:
            super().__init__(json.dumps(pages[path]).encode())
            # Synthetic pagination on both endpoints. Only jobs may fetch page two.
            self.headers = (
                {"Link": '<page2>; rel="next"'}
                if path == jobs or path.startswith("workflows/")
                else {}
            )

    def urlopen(request: Any, *, timeout: float) -> Response:
        assert request.get_header("Authorization") == "Bearer offline"
        assert timeout == 10
        path = request.full_url.removeprefix("https://api.github.com/repos/owner/repo/actions/")
        if path.startswith("workflows/"):
            assert path.endswith("&created=%3E%3D2026-12-22T18:00:00Z&per_page=100&page=1")
            path = path.replace("&created=%3E%3D2026-12-22T18:00:00Z", "")
        return Response(path.removesuffix("&per_page=100&page=1"))

    monkeypatch.setattr(canary.urllib.request, "urlopen", urlopen)
    deploys = canary.Deploys("owner/repo", "offline")
    since = datetime.fromisoformat("2026-12-23T17:31:41Z").timestamp()
    pages.update(
        {
            ci: {"workflow_runs": [observed_run]},
            jobs: {"total_count": 101, "jobs": [{"name": "Tests"}] * 100},
            jobs + "&per_page=100&page=2": {"total_count": 101, "jobs": [observed_job]},
            manual: {"workflow_runs": [observed_dispatch]},
            dispatch_jobs: {
                "jobs": [{"name": "Deploy to GCP (production)", "status": "in_progress"}]
            },
        }
    )
    assert list(deploys.activity(since, 2000)) == [False]
    assert list(deploys.activity(since + 1.5, 2000)) == []
    pages[jobs + "&per_page=100&page=2"] = {
        "jobs": [{**observed_job, "conclusion": "skipped"}],
    }
    assert list(deploys.activity(since, 2000)) == []

    pages.update(
        {
            ci + "&status=in_progress": {
                "workflow_runs": [{**observed_run, "status": "in_progress"}]
            },
            jobs + "&per_page=100&page=2": {"jobs": [{**observed_job, "status": "queued"}]},
            manual + "&status=in_progress": {
                "workflow_runs": [{**observed_dispatch, "status": "in_progress"}],
            },
        }
    )
    assert list(deploys.activity(None, 2000)) == []
    pages[dispatch_jobs] = {"jobs": []}
    assert list(deploys.activity(None, 2000)) == [True]
    pages[dispatch_jobs] = {"jobs": [{"name": "Deploy to GCP (staging)", "status": "in_progress"}]}
    assert list(deploys.activity(None, 2000)) == [True]


@pytest.mark.parametrize("pre_wait", [40, 1800])
def test_deploy_wait_shares_30_minutes_across_both_waits(
    pre_wait: int,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    clock = _Clock()
    polls: list[float] = []

    def activity(_since: float | None, _deadline: float) -> Iterator[bool]:
        polls.append(clock.now)
        if clock.now != 1000 + pre_wait:
            yield True

    monkeypatch.setattr(canary, "time", clock)
    deploys = canary.Deploys("owner/repo", "offline")
    monkeypatch.setattr(deploys, "activity", activity)
    assert not deploys.wait()
    assert polls == list(range(1000, min(1020 + pre_wait, 2800), 20))
    clock.sleep(45)  # The check itself does not spend the deploy wait budget.
    polls.clear()
    assert deploys.wait(clock.now - 45)
    assert polls == (list(range(1045 + pre_wait, 2845, 20)) or [2845])
    assert clock.now == 2845


@pytest.mark.parametrize("left", [0, 0.3, 9])
def test_the_lookup_after_a_failed_check_has_ten_seconds(
    left: float, monkeypatch: pytest.MonkeyPatch
) -> None:
    clock = _Clock()
    given: list[float] = []

    def activity(_since: float | None, deadline: float) -> Iterator[bool]:
        given.append(deadline - clock.now)
        yield False

    monkeypatch.setattr(canary, "time", clock)
    deploys = canary.Deploys("owner/repo", "offline")
    deploys.remaining = left
    monkeypatch.setattr(deploys, "activity", activity)
    assert deploys.wait(clock.now)
    assert given == [pytest.approx(10)]


@pytest.mark.parametrize("finished", [False, True], ids=["running", "finished"])
def test_deploy_lookup_timeout_at_the_budget_preserves_an_observed_overlap(
    finished: bool,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    clock = _Clock()
    monkeypatch.setattr(canary, "time", clock)
    monkeypatch.setattr(canary, "DEPLOY_WAIT_S", 25)

    class Response(io.BytesIO):
        headers: dict[str, str] = {}

    def urlopen(request: Any, *, timeout: float) -> Response:
        # Synthetic timing: the next request uses up the remaining budget.
        if clock.now > 1000:
            clock.sleep(timeout)
            raise urllib.error.URLError(TimeoutError())
        if "/workflows/" in request.full_url:
            payload = {"workflow_runs": [{"id": 1, "status": "in_progress"}]}
        else:
            job = {"name": canary.STAGING_DEPLOY, "status": "in_progress"}
            if finished:
                job.update(
                    status="completed", conclusion="success", completed_at="1970-01-01T00:16:40Z"
                )
                clock.sleep(25)
            payload = {"jobs": [job]}
        return Response(json.dumps(payload).encode())

    monkeypatch.setattr(canary.urllib.request, "urlopen", urlopen)
    deploys = canary.Deploys("owner/repo", "offline")
    assert deploys.wait(999)
    assert clock.now == 1025
    assert deploys.available
    assert "Warning:" not in capsys.readouterr().err


@pytest.mark.parametrize(
    ("scenario", "exit_code", "attempts", "lookups", "warnings"),
    [
        ("healthy", 0, 1, 1, 0),
        ("no-deploy", 1, 1, 2, 0),
        ("recovered", 0, 2, 4, 0),
        ("still-broken", 1, 2, 2, 0),
        ("pre-rate-limit", 1, 1, 1, 1),
        ("post-timeout", 1, 1, 2, 1),
        ("wait-error", 1, 1, 3, 1),
        ("force-fail", 1, 1, 0, 0),
    ],
)
def test_deploys_only_supersede_the_first_failed_canary_after_a_successful_lookup(
    scenario: str,
    exit_code: int,
    attempts: int,
    lookups: int,
    warnings: int,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    clock = _Clock()
    questions: list[float] = []
    queries: list[float | None] = []
    logs: list[tuple[dict[str, Any], str]] = []

    def activity(_self: Any, since: float | None, _deadline: float) -> Iterator[bool]:
        queries.append(since)
        if scenario == "pre-rate-limit":
            raise urllib.error.HTTPError("", 429, "rate limited", {}, None)
        if (scenario == "post-timeout" and since is not None) or (
            scenario == "wait-error" and len(queries) == 3
        ):
            raise TimeoutError
        if (scenario == "recovered" and len(queries) in (1, 3)) or (
            scenario == "wait-error" and since is not None
        ):
            yield True
        if scenario == "still-broken" and since is not None:
            yield False

    def run(checks: list[Any], limit: float, _wait_s: float, _read_outcomes: bool) -> None:
        assert limit == (0 if scenario == "force-fail" else 180)
        assert [check.backend for check in checks] == ["gemini", "openai"]
        assert all(check.started is None for check in checks)
        questions.append(clock.now)
        for check in checks:
            check.started = clock.now
            check.ok = (
                check.backend == "openai"
                or scenario == "healthy"
                or (scenario == "recovered" and len(questions) == 2)
            )
        clock.sleep(1)

    def gcloud(*args: str) -> str:
        logs.append((json.loads(args[3]), args[-1]))
        return ""

    argv = ["canary.py", "--no-outcomes", "--wait-for-deploys", "owner/repo"]
    if scenario == "force-fail":
        argv.append("--force-fail")
    monkeypatch.setattr(sys, "argv", argv)
    monkeypatch.setattr(canary, "time", clock)
    monkeypatch.setattr(canary, "PROJECT", "offline")
    monkeypatch.setattr(canary, "DAIMON_BOT", "bot")
    monkeypatch.setattr(canary, "CHANNELS", {"gemini": "1", "openai": "2"})
    monkeypatch.setenv("GITHUB_TOKEN", "offline")
    monkeypatch.setattr(canary.Deploys, "activity", activity)
    monkeypatch.setattr(canary, "run", run)
    monkeypatch.setattr(canary, "gcloud", gcloud)

    assert canary.main() == exit_code
    assert len(questions) == attempts
    assert len(queries) == lookups
    if scenario == "recovered":
        assert questions == [1020, 1041]
        assert queries == [None, None, 1020, None]
    shown = capsys.readouterr()
    assert shown.err.count("Warning:") == warnings
    assert [json.loads(line) for line in shown.out.splitlines()] == [payload for payload, _ in logs]
    assert len(logs) == 2 * attempts
    if attempts == 2:
        assert all(
            payload["superseded_by_deploy"] and level == "--severity=INFO"
            for payload, level in logs[:2]
        )
    assert all("superseded_by_deploy" not in payload for payload, _ in logs[-2:])
    assert logs[-2][1] == ("--severity=ERROR" if exit_code else "--severity=INFO")
