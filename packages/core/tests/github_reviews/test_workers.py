"""What the workers send and record, with the providers' shared stand-ins."""

from __future__ import annotations

import asyncio
import uuid
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from typing import Any

import httpx
import pytest
from daimon.core._models import SelfHostedEnvironmentRecord
from daimon.core.config import AnthropicSettings, DatabaseSettings, Settings
from daimon.core.github_reviews.client import RepoFile, pack
from daimon.core.github_reviews.workers import (
    PACKAGE_SITES,
    REVIEW_MODEL,
    DeepSeekWorker,
    NeonWorker,
    NotStarted,
    Order,
)
from daimon.core.selfhosted_models import catalog_row
from daimon.core.stores import selfhosted_catalog
from daimon.core.stores.domain import SelfHostedSetupRow
from daimon.testing.factories import make_tenant
from mux.drivers.selfhosted.wire import (
    BUILTIN_TOOLS,
    Event,
    FilePart,
    ModelEntry,
    ModelPrice,
    TurnRequest,
)
from mux.errors import ProviderError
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


TOKEN_VAR = "DAIMON_SELFHOSTED__HARNESS_TOKEN_TEST"
NOW = datetime.now(UTC)


async def harness_setup(sm: Sessions, tenant_id: uuid.UUID) -> None:
    """The workspace's harness, listing the review model at made-up prices."""
    environment_id = f"sh_env_{uuid.uuid4().hex[:8]}"
    value: dict[str, JsonValue] = {"harness_url": "https://harness.example", "auth_ref": TOKEN_VAR}
    entry = ModelEntry(
        id=REVIEW_MODEL,
        provider="openrouter",
        name="DeepSeek",
        supports=["tools", "effort"],
        price=ModelPrice(input="1", output="4", cache_read="0.1", source="reported", as_of=NOW),
    )
    async with sm.begin() as db:
        db.add(
            SelfHostedEnvironmentRecord(
                id=environment_id,
                tenant_id=tenant_id,
                name="default",
                spec={
                    "name": "default",
                    "execution": "self_hosted",
                    "native_config": {
                        "namespace": "selfhosted.environment",
                        "version": 1,
                        "value": value,
                    },
                },
            )
        )
        await db.flush()
        await selfhosted_catalog.upsert_setup(
            db,
            SelfHostedSetupRow(
                tenant_id=tenant_id,
                environment_id=environment_id,
                agent_id="sh_agent",
                harness_origin="https://harness.example",
                auth_ref=TOKEN_VAR,
                default_model=REVIEW_MODEL,
            ),
        )
        row = catalog_row(entry, tenant_id=tenant_id, environment_id=environment_id, now=NOW)
        await selfhosted_catalog.replace_models(
            db, tenant_id=tenant_id, environment_id=environment_id, rows=[row]
        )


@dataclass
class Harness:
    """`daimon-harness/0` behind a pool: a turn ends with the events scripted for it, at once or,
    while `running`, when it is cancelled."""

    turns: list[list[tuple[str, dict[str, JsonValue]]]]
    running: bool = False
    refusals: list[int] = field(default_factory=list[int])
    broken: httpx.TransportError | None = None
    """What every submit ends in."""
    late: list[tuple[str, dict[str, JsonValue]]] = field(
        default_factory=list[tuple[str, dict[str, JsonValue]]]
    )
    """What the journal gets only after the turn ended."""
    sofar: list[tuple[str, dict[str, JsonValue]]] = field(
        default_factory=list[tuple[str, dict[str, JsonValue]]]
    )
    """What each turn does at once."""
    requests: list[TurnRequest] = field(default_factory=list[TurnRequest])
    cancelled: list[str] = field(default_factory=list[str])
    deleted: list[str] = field(default_factory=list[str])
    events: list[Event] = field(default_factory=list[Event])

    def add(self, events: list[tuple[str, dict[str, JsonValue]]]) -> None:
        turn = self.requests[-1]
        for kind, data in events:
            self.events.append(
                Event(
                    seq=len(self.events) + 1,
                    session_id=turn.session_id,
                    turn_id=turn.turn_id,
                    at=NOW,
                    type=kind,
                    data=data,
                )
            )

    def __call__(self, request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if path == "/v0/turns":
            if self.broken is not None:
                raise self.broken
            if self.refusals:
                return httpx.Response(self.refusals.pop(0), json={"detail": "pool_full"})
            self.requests.append(TurnRequest.model_validate_json(request.content))
            self.add(self.sofar)
            if not self.running:
                self.add(self.turns.pop(0))
            return httpx.Response(202, json={"accepted": True})
        if path.endswith("/cancel"):
            self.cancelled.append(path)
            self.running = False
            self.add(self.turns.pop(0))
            return httpx.Response(200, json={"cancelled": True})
        if path.endswith("/delete"):
            self.deleted.append(path.split("/")[3])
            return httpx.Response(200, json={"deleted": True})
        after = int(request.url.params["after_seq"])
        found = [event.model_dump(mode="json") for event in self.events if event.seq > after]
        if not found and self.late and not self.running:
            self.add(self.late)
            self.late = []
        return httpx.Response(200, json={"events": found, "complete": False})

    def worker(self, sm: Sessions) -> DeepSeekWorker:
        http = httpx.AsyncClient(transport=httpx.MockTransport(self))
        return DeepSeekWorker(
            sm, SETTINGS, http, {TOKEN_VAR: "t"}, poll_s=0.01, room_s=0.2, settle_s=2
        )


def usage(request_id: str, cost: str | None) -> tuple[str, dict[str, JsonValue]]:
    return "usage", {
        "request_id": request_id,
        "model": REVIEW_MODEL,
        "input_tokens": 1_000,
        "cached_input_tokens": 600,
        "output_tokens": 50,
        "reasoning_tokens": 20,
        "cost_usd": cost,
    }


def said(words: str) -> tuple[str, dict[str, JsonValue]]:
    return "agent_message", {"message_id": "m", "parts": [{"type": "text", "text": words}]}


DONE: tuple[str, dict[str, JsonValue]] = ("turn_ended", {"outcome": "completed"})


async def test_deepseek_gets_the_files_hard_limits_and_nothing_else(
    committing_sessionmaker: Sessions,
) -> None:
    sm = committing_sessionmaker
    given = await order(sm, max_usd="3.75")
    await harness_setup(sm, given.tenant_id)
    harness = Harness(
        [
            [usage("r1", "0.20"), said("Reading."), said("First."), DONE],
            [usage("r2", "0.05"), said("Second."), DONE],
        ]
    )

    def more(answer: str) -> str | None:
        return "More." if answer == "First." else None

    given = replace(given, follow_up=more)
    answer = await harness.worker(sm).run(given)
    first, second = harness.requests
    assert (answer.outcome, answer.text) == ("done", "Second."), "the last message counts"
    parts = [part for part in first.input if isinstance(part, FilePart)]
    assert b"".join(part.decoded() for part in parts) == FILES, "the packed files go in"
    assert first.allowed_hosts == list(PACKAGE_SITES), "package sites only"
    assert first.zero_retention and second.zero_retention, "no host may keep the code"
    assert not (first.web_search or first.mcp_servers or first.skills or first.secrets)
    assert (first.limits.max_cost_usd, second.limits.max_cost_usd) == ("3.75", "3.55"), (
        "the harness stops it at what is left of the ask's limit"
    )
    assert first.session_id == second.session_id, "the follow-up knows the first answer"
    assert harness.deleted == [first.session_id], "the copy of the code is deleted"
    cost = answer.cost
    assert (cost.input_tokens, cost.cached_tokens, cost.output_tokens) == (800, 1_200, 100)
    assert (cost.cost_usd, cost.cost_estimated) == (Decimal("0.25"), False), "as reported"
    # The gateway's report is past ten times these made-up prices, so the workspace pays the bound.
    ((reason, _),) = await ledger(sm)
    assert reason == "github_review_debit", "and the workspace is charged"


async def test_deepseek_reads_an_outsiders_pull_request_without_tools(
    committing_sessionmaker: Sessions,
) -> None:
    given = await order(committing_sessionmaker, files=None)
    await harness_setup(committing_sessionmaker, given.tenant_id)
    harness = Harness([[usage("r1", "0.01"), said("Fine."), DONE]])
    await harness.worker(committing_sessionmaker).run(given)
    (sent,) = harness.requests
    denied = {name for name, rule in sent.tool_policy.items() if rule == "deny"}
    assert denied == BUILTIN_TOOLS - {"delegate"} and sent.workers is None, "nothing can run"
    assert sent.allowed_hosts == [], "nothing is reachable"
    assert not any(isinstance(part, FilePart) for part in sent.input), "no files go in"


async def test_a_stopped_deepseek_run_waits_for_the_cost_of_its_cut_request(
    committing_sessionmaker: Sessions,
) -> None:
    given = await order(committing_sessionmaker)
    await harness_setup(committing_sessionmaker, given.tenant_id)
    cut: list[tuple[str, dict[str, JsonValue]]] = [
        (
            "model_request_started",
            {"request_id": "r1", "model": REVIEW_MODEL, "estimated_input_tokens": 9_000},
        ),
        ("turn_ended", {"outcome": "interrupted", "reason": "cancelled"}),
    ]
    harness = Harness([cut], running=True, late=[usage("r1", "0.03")])
    work = asyncio.create_task(harness.worker(committing_sessionmaker).run(given))
    await asyncio.sleep(0.05)
    assert not work.done(), "it runs until it is stopped"
    given.stop.set()
    answer = await asyncio.wait_for(work, 5)
    assert (answer.outcome, len(harness.cancelled)) == ("stopped", 1)
    assert (answer.cost.cost_usd, answer.cost.cost_estimated) == (Decimal("0.03"), False)
    assert harness.deleted, "nothing is left on the harness"


async def test_a_request_whose_cost_never_comes_is_estimated(
    committing_sessionmaker: Sessions,
) -> None:
    given = await order(committing_sessionmaker)
    await harness_setup(committing_sessionmaker, given.tenant_id)
    estimate: dict[str, JsonValue] = {"input_tokens": 9_000, "output_tokens": 500}
    error: dict[str, JsonValue] = {
        "kind": "usage_unavailable",
        "request_id": "r1",
        "message": "cut",
        "retryable": False,
        "estimate": estimate,
    }
    ended: dict[str, JsonValue] = {"outcome": "interrupted", "reason": "budget"}
    harness = Harness([[("error", error), ("turn_ended", ended)]])
    worker = replace(harness.worker(committing_sessionmaker), settle_s=0.05)
    answer = await worker.run(given)
    assert answer.outcome == "over_budget"
    # 9,000 in at $1 and 500 out at $4, per million.
    assert (answer.cost.cost_usd, answer.cost.cost_estimated) == (Decimal("0.011"), True)


@pytest.mark.parametrize(
    ("setup", "refusals", "later"),
    [(False, [], False), (True, [422], False), (True, [503] * 50, True)],
    ids=["no harness", "a harness too old for the limits", "no free container"],
)
async def test_a_run_the_harness_refuses_did_not_start(
    committing_sessionmaker: Sessions, setup: bool, refusals: list[int], later: bool
) -> None:
    given = await order(committing_sessionmaker)
    if setup:
        await harness_setup(committing_sessionmaker, given.tenant_id)
    harness = Harness([], refusals=refusals)
    with pytest.raises(NotStarted) as refused:
        await harness.worker(committing_sessionmaker).run(given)
    assert refused.value.later is later, "only a full harness is worth another try"
    assert await ledger(committing_sessionmaker) == [], "and nothing is charged"


async def test_only_a_submit_that_never_left_is_free(committing_sessionmaker: Sessions) -> None:
    given = await order(committing_sessionmaker)
    await harness_setup(committing_sessionmaker, given.tenant_id)
    away = Harness([], broken=httpx.ConnectError("refused"))
    with pytest.raises(NotStarted) as refused:
        await away.worker(committing_sessionmaker).run(given)
    assert refused.value.later, "a harness that is down is worth another try"
    lost = Harness([], broken=httpx.ReadTimeout("no answer"))
    with pytest.raises(ProviderError):
        await lost.worker(committing_sessionmaker).run(given)
    assert lost.deleted, "a run that may have started is ended"


async def test_a_deepseek_run_nobody_reads_is_deleted_and_paid(
    committing_sessionmaker: Sessions,
) -> None:
    given = await order(committing_sessionmaker)
    await harness_setup(committing_sessionmaker, given.tenant_id)
    harness = Harness([], running=True, sofar=[usage("r1", "0.001")])
    work = asyncio.create_task(harness.worker(committing_sessionmaker).run(given))
    await asyncio.sleep(0.05)
    work.cancel()
    await asyncio.wait({work}, timeout=5)
    assert work.cancelled() and harness.deleted, "it does not go on spending"
    assert len(await ledger(committing_sessionmaker)) == 1, "what it spent reached the workspace"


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
