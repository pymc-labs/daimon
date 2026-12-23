"""The canary reads Daimon's reply in each shape Daimon posts it."""

from __future__ import annotations

import importlib.util
import sys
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
    ],
    ids=["plain-card", "plain-card-name-line", "old-placeholder", "queued"],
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


def test_the_working_card_as_a_card_is_skipped_not_judged() -> None:
    """The working card is a card: its text and Stop sit in a container, with no content."""
    stop = {"type": 1, "components": [{"type": 2, "style": 2, "label": "Stop", "custom_id": "x"}]}
    text = {"type": 10, "content": f"**Working on it…**{GAP}12s\n> drafting\n-# Haiku 5.5"}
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
