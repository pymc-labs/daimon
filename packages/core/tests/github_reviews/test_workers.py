"""What the workers send and record, with the providers' shared stand-ins."""

from __future__ import annotations

import asyncio
import uuid
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from typing import Any

import httpx
import pytest
from anthropic.types.beta import BetaEnvironment
from daimon.core.config import AnthropicSettings, DatabaseSettings, Settings
from daimon.core.github_reviews.client import RepoFile, pack
from daimon.core.github_reviews.workers import (
    PACKAGE_SITES,
    ClaudeWorker,
    EnvironmentNotLocked,
    NeonWorker,
    Order,
)
from daimon.core.stores.pending_file_deletes import list_due_pending_file_deletes
from daimon.testing.factories import make_tenant
from daimon.testing.ma_sessions import FakeSessionsState, make_fake_sessions_handler
from mux.testing.drivers.anthropic.ma import (
    FakeMAState,
    NotHandled,
    build_fake_anthropic,
    combine_handlers,
    json_body,
    list_response,
    make_fake_ma_handler,
)
from mux.testing.drivers.gemini.fake import FakeTransport
from pydantic import JsonValue, PostgresDsn, SecretStr
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

type Sessions = async_sessionmaker[AsyncSession]

SETTINGS = Settings(
    database=DatabaseSettings(url=PostgresDsn("postgresql+asyncpg://u:p@h/d")),
    anthropic=AnthropicSettings(api_key=SecretStr("sk-test")),
)
FILES = pack([RepoFile("repo/a.py", b"1")])


async def order(sm: Sessions, *, files: bytes | None = FILES, max_usd: str = "5") -> Order:
    async with sm.begin() as db:
        tenant = await make_tenant(db)
    return Order(
        ask_id=uuid.uuid4(),
        tenant_id=tenant.id,
        step="review",
        prompt="Review it.",
        files=files,
        max_usd=Decimal(max_usd),
        deadline=datetime.now(UTC) + timedelta(minutes=5),
        stop=asyncio.Event(),
    )


async def ledger(sm: Sessions) -> list[tuple[str, Decimal]]:
    async with sm() as db:
        rows = await db.execute(text("SELECT reason, delta_usd FROM tenant_ledger"))
        return [(row.reason, row.delta_usd) for row in rows]


class Claude:
    """Managed Agents with one agent and one environment, as the worker makes them."""

    def __init__(self, *, open_network: bool = False) -> None:
        ma = FakeMAState()
        self.sessions = FakeSessionsState(ma=ma)
        self.open_network = open_network
        self.environments: dict[str, dict[str, Any]] = {}
        self.created: list[dict[str, Any]] = []
        self.client = build_fake_anthropic(
            combine_handlers(
                self._environments,
                self._note_session,
                make_fake_sessions_handler(self.sessions),
                make_fake_ma_handler(ma),
            )
        )

    def _note_session(self, request: httpx.Request) -> httpx.Response:
        if request.method == "POST" and request.url.path == "/v1/sessions":
            self.created.append(json_body(request))
        raise NotHandled

    def _environments(self, request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if not path.startswith("/v1/environments"):
            raise NotHandled
        if request.method == "POST":
            body = json_body(request)
            if self.open_network:
                body["config"]["networking"]["allow_package_managers"] = True
            made = BetaEnvironment.model_validate(
                {
                    "id": f"env_{len(self.environments)}",
                    "type": "environment",
                    "description": "",
                    "created_at": "2026-12-25T00:00:00Z",
                    "updated_at": "2026-12-25T00:00:00Z",
                    "archived_at": None,
                    **body,
                    "config": {
                        "packages": {
                            "apt": [],
                            "cargo": [],
                            "gem": [],
                            "go": [],
                            "npm": [],
                            "pip": [],
                        },
                        **body["config"],
                    },
                }
            ).model_dump(mode="json")
            self.environments[made["id"]] = made
            return httpx.Response(200, json=made)
        if path == "/v1/environments":
            return list_response(list(self.environments.values()))
        return httpx.Response(200, json=self.environments[path.rsplit("/", 1)[1]])


async def test_claude_gets_the_files_a_hard_budget_and_nothing_else(
    committing_sessionmaker: Sessions,
) -> None:
    claude, sm = Claude(), committing_sessionmaker
    given = await order(sm, max_usd="3.75")
    answer = await ClaudeWorker(claude.client, sm, SETTINGS).run(given)
    sent = claude.created[0]
    assert answer.outcome == "done", "an ended turn is a finished run"
    assert sent["budget"] == {
        "type": "limit",
        "max_list_cost": {"amount": "375", "currency": "USD"},
    }, "Anthropic itself stops the session at the ask's limit"
    assert not sent.get("vault_ids"), "no key reaches the sandbox"
    assert [r["type"] for r in sent["resources"]] == ["file"], "only the packed files are mounted"
    network = next(iter(claude.environments.values()))["config"]["networking"]
    assert sorted(network["allowed_hosts"]) == sorted(PACKAGE_SITES), "package sites only"
    async with sm() as db:
        due = await list_due_pending_file_deletes(db, now=given.deadline + timedelta(hours=1))
    assert [row.file_id for row in due] == [sent["resources"][0]["file_id"]], (
        "the uploaded code is queued for deletion"
    )
    again = ClaudeWorker(claude.client, sm, SETTINGS)
    await again.run(replace(given, step="check"))
    assert len(claude.environments) == 1, "a restarted process finds the environment it made"


async def test_claude_reads_an_outsiders_pull_request_without_tools(
    committing_sessionmaker: Sessions,
) -> None:
    claude = Claude()
    given = await order(committing_sessionmaker, files=None)
    await ClaudeWorker(claude.client, committing_sessionmaker, SETTINGS).run(given)
    assert claude.created[0]["agent"]["tools"] == [], "nothing can run"
    assert not claude.created[0]["resources"] and not claude.sessions.files, "nothing is mounted"


async def test_no_review_starts_in_an_environment_with_a_wider_network(
    committing_sessionmaker: Sessions,
) -> None:
    claude = Claude(open_network=True)
    worker = ClaudeWorker(claude.client, committing_sessionmaker, SETTINGS)
    with pytest.raises(EnvironmentNotLocked):
        await worker.run(await order(committing_sessionmaker))
    assert not claude.created, "no session is made"


def run(status: str, **more: Any) -> dict[str, Any]:
    return {"id": "run-1", "status": status, **more}


# The counts are synthetic; their names and places are observed (probes/manual).
USAGE: dict[str, JsonValue] = {
    "total_input_tokens": 100_000,
    "total_cached_tokens": 60_000,
    "total_output_tokens": 2_000,
}
SAID = [{"type": "model_output", "content": [{"type": "text", "text": "Because."}]}]


async def test_neon_answers_and_its_cost_reaches_the_workspace(
    committing_sessionmaker: Sessions,
) -> None:
    sm, google = committing_sessionmaker, FakeTransport()
    google.responses = [run("in_progress")]
    google.reads["run-1"] = [
        run("in_progress"),
        run("completed", usage={**USAGE, "total_thought_tokens": 1_000}, steps=SAID),
    ]
    answer = await NeonWorker(google, sm, SETTINGS, poll_s=0.01).run(await order(sm))
    assert (answer.outcome, answer.text) == ("done", "Because."), "the last message is the answer"
    # 40,000 new at $3, 60,000 cached at $0.15 and 3,000 out at $15, per million.
    assert answer.cost.cost_usd == Decimal("0.174"), "thinking is output, cached input is cheaper"
    assert await ledger(sm) == [("github_answer_debit", Decimal("-0.174"))], "and it is charged"
    assert google.environments["environment-1"]["network"] == {
        "allowlist": [{"domain": site} for site in PACKAGE_SITES]
    }, "package sites only"
    assert google.deleted_environments == ["environment-1"], "the copy of the code is deleted"


@pytest.mark.parametrize(
    ("max_usd", "stop", "outcome"), [("0.10", False, "over_budget"), ("5", True, "stopped")]
)
async def test_neon_is_cancelled_with_its_stream_closed(
    committing_sessionmaker: Sessions, max_usd: str, stop: bool, outcome: str
) -> None:
    sm, google = committing_sessionmaker, FakeTransport()
    google.responses = [run("in_progress")]
    google.held_streams.add("run-1")
    google.streams["run-1"] = [{"event_id": "1", "interaction": {"usage": USAGE}}]
    given = await order(sm, max_usd=max_usd)
    work = asyncio.create_task(NeonWorker(google, sm, SETTINGS, poll_s=0.01).run(given))
    if stop:
        await asyncio.sleep(0.05)
        assert not work.done(), "it runs until it is stopped"
        given.stop.set()
    answer = await asyncio.wait_for(work, 5)
    assert answer.outcome == outcome, "the run ends early and says why"
    assert google.cancelled == ["run-1"], "Google was told once, with no stream attached"
    assert answer.cost.cost_usd == Decimal("0.159"), "what the stream reported is charged"


async def test_a_neon_run_is_cancelled_when_its_worker_is(
    committing_sessionmaker: Sessions,
) -> None:
    sm, google = committing_sessionmaker, FakeTransport()
    google.responses = [run("in_progress")]
    google.held_streams.add("run-1")
    work = asyncio.create_task(NeonWorker(google, sm, SETTINGS, poll_s=0.01).run(await order(sm)))
    await asyncio.sleep(0.05)
    work.cancel()
    await asyncio.wait({work}, timeout=5)
    assert work.cancelled() and google.cancelled == ["run-1"], "it does not go on spending"


async def test_neon_gets_no_network_for_an_outsiders_pull_request(
    committing_sessionmaker: Sessions,
) -> None:
    sm, google = committing_sessionmaker, FakeTransport()
    google.responses = [run("completed")]
    answer = await NeonWorker(google, sm, SETTINGS, poll_s=0.01).run(await order(sm, files=None))
    assert google.environments["environment-1"]["network"] == "disabled", "it cannot reach out"
    assert not google.uploads, "no files go in"
    assert answer.cost.cost_usd == 5, "a run that reports no cost counts as the most it can be"
