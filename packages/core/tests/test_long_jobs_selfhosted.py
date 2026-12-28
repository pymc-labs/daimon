"""A self-hosted long job: one capped harness turn whose end is the job's state."""

from __future__ import annotations

import os
import subprocess
import uuid
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock

import pytest
from daimon.core import long_jobs_selfhosted as mod
from daimon.core.config import DatabaseSettings, Settings
from daimon.core.long_job_models import LongJob, LongJobManifest
from daimon.core.long_jobs import WorkerBudgetReached, WorkerEnded, WorkerVanished
from daimon.core.turn.errors import AdmissionDenied
from mux.contracts.ids import ResourceRef
from mux.drivers.selfhosted.events import harness_turn_id
from mux.errors import UnsupportedCapability

NOW = datetime(2026, 12, 18, 12, tzinfo=UTC)
SESSION = ResourceRef(
    id="sh_session_job", kind="session", provider="selfhosted", account_scope_id="harness"
)
SETTINGS = Settings(database=DatabaseSettings(url="postgresql+asyncpg://unused/db"), _env_file=None)


def make_job(**changes: Any) -> LongJob:
    return LongJob(
        id=uuid.uuid4(),
        tenant_id=uuid.uuid4(),
        owner_account_id=uuid.uuid4(),
        owner_external_user_id="user",
        agent_id="sh_agent_1",
        agent_name="a",
        agent_version=3,
        environment_id="sh_env_1",
        environment_updated_at=NOW,
        platform="discord",
        parent_channel_id="channel",
        thread_id="thread",
        parent_session_id="sh_session_parent",
        tool_use_id="call",
        source_metadata={mod.MODEL_KEY: "model-x", mod.AGENT_KEY: "sh_agent_1"},
        command="sleep 600",
        title="fit",
        deadline_minutes=60,
        max_usd=Decimal("5"),
        state="running",
        version=1,
        created_at=NOW,
        deadline_at=NOW + timedelta(minutes=60),
    ).model_copy(update=changes)


def test_the_prompt_runs_the_command_once_as_data_and_leaves_the_manifest(tmp_path) -> None:
    job = make_job(command='echo "it\'s $((1+1))" > ~/outputs/out.txt; echo done; exit 3')
    line = mod.worker_prompt(job).split("exactly:\n")[1].split("\nIt may run")[0]
    env = {**os.environ, "HOME": str(tmp_path)}
    subprocess.run(["bash", "-c", line], env=env, check=True, capture_output=True, timeout=30)
    outputs = tmp_path / "outputs"
    assert (outputs / "out.txt").read_text() == "it's 2\n"
    manifest = LongJobManifest.model_validate_json(
        (outputs / f"long-job-{job.id}.json").read_text()
    )
    assert manifest.exit_code == 3 and manifest.summary == "done\n"
    assert manifest.output_files == [f"long-job-{job.id}.log", "out.txt"]


@pytest.mark.parametrize(
    ("outcome", "reason", "state"),
    [
        ("errored", "provider_error", "failed"),
        ("interrupted", "deadline", "timed_out"),
        ("interrupted", "cancelled", "cancelled"),
        ("interrupted", "restart", "lost"),
        ("terminated", None, "lost"),
    ],
)
def test_each_end_of_the_turn_is_the_jobs_final_state(outcome, reason, state) -> None:
    payload = mod.TurnEndedPayload(root_turn_id="t", outcome=outcome, native_reason=reason)
    with pytest.raises(WorkerEnded) as ended:
        mod._ended(payload)  # pyright: ignore[reportPrivateUsage]
    assert ended.value.state == state
    with pytest.raises(WorkerBudgetReached):
        mod._ended(payload.model_copy(update={"outcome": "interrupted", "native_reason": "budget"}))  # pyright: ignore[reportPrivateUsage]
    assert mod._ended(payload.model_copy(update={"outcome": "completed"})) is None  # pyright: ignore[reportPrivateUsage]


@asynccontextmanager
async def _nothing():
    yield None


def _port(worker: Any) -> mod.SelfHostedLongJobPort:
    port = mod.SelfHostedLongJobPort(AsyncMock(), SETTINGS, http=AsyncMock(), poll_s=0)
    port._worker = AsyncMock(return_value=worker)  # pyright: ignore[reportPrivateUsage]
    port.over_limit = AsyncMock(return_value=False)
    return port


async def test_a_harness_without_the_command_limit_fails_the_job_before_sending(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    refused = UnsupportedCapability(("command_limit",), "selfhosted.loop")
    events = SimpleNamespace(send=AsyncMock(side_effect=refused), replay=AsyncMock())
    worker = SimpleNamespace(
        driver=SimpleNamespace(events=events),
        scope="scope",
        session=SESSION,
        binding=SimpleNamespace(id="b"),
        tariff="tariff",
    )
    monkeypatch.setattr(mod, "admit_selfhosted_usage", AsyncMock())
    with pytest.raises(WorkerEnded) as ended:
        await _port(worker).drive(make_job(), resume=False, send_guard=_nothing)
    assert (ended.value.state, ended.value.summary) == ("failed", mod.NO_COMMAND_LIMIT)
    events.replay.assert_not_awaited()


async def test_each_request_is_billed_once_to_the_jobs_owner(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    job = make_job()
    end = SimpleNamespace(
        type="session.turn_ended",
        payload={"root_turn_id": "t", "outcome": "interrupted", "native_reason": "deadline"},
    )
    events = SimpleNamespace(
        send=AsyncMock(),
        replay=AsyncMock(side_effect=[((), False), ((end,), True)]),
        observations=lambda _ref: (SimpleNamespace(id="request-1", revision=1),),
    )
    worker = SimpleNamespace(
        driver=SimpleNamespace(events=events),
        scope="scope",
        session=SESSION,
        binding=SimpleNamespace(id="binding"),
        tariff="tariff",
        infrastructure_usd=Decimal("0"),
    )
    admit, record = AsyncMock(), AsyncMock()
    monkeypatch.setattr(mod, "admit_selfhosted_usage", admit)
    monkeypatch.setattr(mod, "record_selfhosted_usage", record)
    with pytest.raises(WorkerEnded) as ended:
        await _port(worker).drive(job, resume=False, send_guard=_nothing)
    assert ended.value.state == "timed_out"
    admitted = admit.await_args.kwargs
    assert admitted["tenant_id"] == job.tenant_id
    # A late read of the job's requests finds its turn's admission, which names the job.
    turn = harness_turn_id(SESSION, f"long_job:{job.id}")
    assert admitted["admission_key"] == "selfhosted:turn:" + turn
    assert admitted["charged_to"] == mod.ChargedTo(
        platform_user_id="user", channel_id="channel", agent_id="sh_agent_1", long_job_id=job.id
    )
    record.assert_awaited_once()
    billed = record.await_args.kwargs
    assert (billed["tenant_id"], billed["platform_user_id"]) == (job.tenant_id, "user")
    assert billed["admission_key"] == admit.await_args.kwargs["admission_key"]


async def test_a_job_whose_billed_cost_passes_its_limit_stops_at_the_next_poll(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The harness's limit counts model cost alone; infrastructure is billed on top, so the
    job checks its cost each poll and stops itself past the limit."""
    events = SimpleNamespace(
        replay=AsyncMock(return_value=((), True)), observations=lambda _ref: ()
    )
    worker = SimpleNamespace(driver=SimpleNamespace(events=events), tariff=None, scope="scope",
                             session="session")  # fmt: skip
    port = _port(worker)
    port.over_limit = AsyncMock(side_effect=[False, True])
    port.interrupt = AsyncMock()
    with pytest.raises(WorkerBudgetReached):
        await port.drive(make_job(), resume=True, send_guard=_nothing)
    port.interrupt.assert_awaited_once()


@pytest.mark.parametrize(("cost", "over"), [("5", False), ("5.01", True)])
async def test_a_jobs_limit_is_its_cost_before_markup_as_on_every_provider(
    monkeypatch: pytest.MonkeyPatch, cost: str, over: bool
) -> None:
    """As a Claude job's poll and budget do (`long_jobs`, `long_jobs_ma`): markup never
    lowers the limit, for the harness or for the poll."""
    billing = SETTINGS.billing.model_copy(update={"markup": Decimal("1.25")})
    settings = SETTINGS.model_copy(update={"billing": billing})
    sm: Any = lambda: _nothing()  # noqa: E731
    port = mod.SelfHostedLongJobPort(sm, settings, http=AsyncMock())
    monkeypatch.setattr(mod.jobs_store, "session_cost", AsyncMock(return_value=Decimal(cost)))
    assert port.limit_usd(make_job()) == Decimal(5)
    assert await port.over_limit(make_job()) is over


class _Driver:
    def __init__(self, transport: object, **kwargs: Any) -> None:
        self.kwargs = kwargs
        self.sessions = SimpleNamespace(
            create=AsyncMock(
                return_value=SimpleNamespace(ref=SESSION, binding=SimpleNamespace(id="b"))
            )
        )
        self.events = SimpleNamespace(
            replay=AsyncMock(return_value=((), True)),
            observations=lambda _ref: (SimpleNamespace(id="request-1", revision=1),),
        )


@pytest.mark.parametrize("answering", ["sh_agent_1", "sh_agent_2", "dm_agent_3", "agent_4"])
@pytest.mark.parametrize("change", [None, "environment", "agent"])
async def test_the_turn_is_capped_and_fenced_to_the_jobs_tenant(
    monkeypatch: pytest.MonkeyPatch, change: str | None, answering: str
) -> None:
    job = make_job(agent_id=answering)  # runs on the harness record whichever agent answered
    setup = SimpleNamespace(
        agent_id="sh_agent_other" if change == "agent" else "sh_agent_1",
        environment_id=job.environment_id,
        infrastructure_usd=Decimal("0"),
    )
    monkeypatch.setattr(
        mod,
        "load_turn_setup",
        AsyncMock(return_value=SimpleNamespace(setup=setup, model="m", hosts="rule")),
    )
    approved = NOW - timedelta(days=1) if change == "environment" else NOW
    monkeypatch.setattr(mod, "approved_environment", AsyncMock(return_value=approved))
    monkeypatch.setattr(mod, "harness_transport", AsyncMock(return_value="transport"))
    monkeypatch.setattr(mod, "SelfhostedTariff", SimpleNamespace(offered=lambda *_: "tariff"))
    monkeypatch.setattr(mod, "SelfHostedDriver", _Driver)
    sm: Any = lambda: _nothing()  # noqa: E731
    port = mod.SelfHostedLongJobPort(sm, SETTINGS, http=AsyncMock(), clock=lambda: NOW)
    if change is not None:
        with pytest.raises(WorkerVanished):
            await port._worker(job, pinned=True)  # pyright: ignore[reportPrivateUsage]
        return
    worker = await port._worker(job, pinned=True)  # pyright: ignore[reportPrivateUsage]
    driver: Any = worker.driver
    spec = driver.sessions.create.await_args.args[1]
    options = driver.kwargs["turn"]
    assert options.max_cost_usd <= job.max_usd and options.command_s == 3600
    assert driver.kwargs["deadline_s"] == 3600 and options.keys_file is None
    assert options.hosts == "rule", "a job is held to its agent's hosts"
    assert not options.read_only and options.workers is None and not options.web_search
    allowed = driver.kwargs["authorization"]
    assert allowed(port.scope(job), "agent", "sh_agent_1")
    assert not allowed(port.scope(job), "agent", "sh_agent_other")
    assert spec.agent.id == "sh_agent_1"
    assert not allowed(port.scope(make_job()), "session", None)
    assert spec.agent_revision.local == job.agent_version


async def test_a_running_job_is_still_settled_once_its_model_is_no_longer_offered(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    job = make_job()
    setup = SimpleNamespace(
        agent_id="sh_agent_1", environment_id=job.environment_id, infrastructure_usd=Decimal(0)
    )
    withdrawn = AdmissionDenied(reason="backend_unsupported", cause="model_unavailable")
    monkeypatch.setattr(mod, "load_turn_setup", AsyncMock(side_effect=withdrawn))
    monkeypatch.setattr(mod.selfhosted_catalog, "get_setup", AsyncMock(return_value=setup))
    monkeypatch.setattr(mod, "harness_transport", AsyncMock(return_value="transport"))
    monkeypatch.setattr(mod, "SelfHostedDriver", _Driver)
    record = AsyncMock()
    monkeypatch.setattr(mod, "record_selfhosted_usage", record)
    sm: Any = lambda: _nothing()  # noqa: E731
    port = mod.SelfHostedLongJobPort(sm, SETTINGS, http=AsyncMock(), clock=lambda: NOW)
    with pytest.raises(WorkerVanished):  # a launch checks the offer
        await port.create_or_find(job)
    await port.archive(job)  # nothing runs: the stop holds
    await port.settle(job)  # its requests bill on the admission stored at launch
    turn = harness_turn_id(SESSION, f"long_job:{job.id}")
    assert record.await_args.kwargs["admission_key"] == "selfhosted:turn:" + turn


async def test_jobs_go_to_their_own_agents_worker() -> None:
    managed, selfhosted = AsyncMock(), AsyncMock()
    port = mod.RoutedLongJobPort(managed, selfhosted)
    await port.settle(make_job())
    await port.settle(make_job(agent_id="agent_ma"))  # answered a self-hosted conversation
    await port.settle(make_job(agent_id="agent_ma", source_metadata={}))
    assert (selfhosted.settle.await_count, managed.settle.await_count) == (2, 1)
