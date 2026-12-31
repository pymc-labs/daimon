"""Code steps: the fixed wrapper, the result check, the feature gate and the worker stamps."""

from __future__ import annotations

import json
import subprocess
import uuid
from collections.abc import Sequence
from datetime import timedelta
from decimal import Decimal
from pathlib import Path
from typing import Any

import httpx
import pytest
from anthropic.types.beta import FileMetadata
from anthropic.types.beta.beta_managed_agents_file_resource_params import (
    BetaManagedAgentsFileResourceParams,
)
from anthropic.types.beta.sessions.beta_managed_agents_span_model_request_end_event import (
    BetaManagedAgentsSpanModelRequestEndEvent,
)
from daimon.core import usage_recording
from daimon.core._models import WorkflowAttempt
from daimon.core.config import Settings
from daimon.core.long_job_models import LongJob
from daimon.core.long_jobs import WorkerVanished
from daimon.core.long_jobs_ma import ManagedLongJobPort
from daimon.core.pricing import MODEL_PRICING
from daimon.core.stores import workflow_runs
from daimon.core.workflows import engine, runs
from daimon.core.workflows.code_step import (
    INLINE_LIMIT,
    IO_LIMIT,
    CodeJob,
    CodeResult,
    CodeStepExecutor,
    CodeWorkerFailed,
    code_command,
    input_name,
    read_result,
    result_name,
    too_large,
)
from daimon.core.workflows.code_worker import ManagedCodeWorker, split_outputs
from daimon.core.workflows.preflight import Refusal
from daimon.core.workflows.spec import CodeNode
from daimon.testing.ma_models import ma_agent, ma_environment
from daimon.testing.workflows import NOW, make_world
from mux.testing.drivers.anthropic.ma import (
    MARouter,
    build_fake_anthropic,
    json_body,
    list_response,
)
from mux.testing.drivers.anthropic.ma_models import ma_model_usage, ma_session
from pydantic import JsonValue
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from .test_fan_out import spend_caller, spent_caller

SCRIPT = """import json
data = json.load(open("input.json"))
print("adding")
json.dump({"total": sum(data["xs"])}, open("output.json", "w"))
"""
NODE = CodeNode.model_validate(
    {"kind": "code", "source": SCRIPT, "output": {"total": {"type": "number"}}}
)
CODE: dict[str, Any] = {
    "c": {"kind": "code", "source": SCRIPT, "inputs": {"xs": "${{ inputs.xs }}"}, "next": "f"},
    "f": {"kind": "finish", "output": "${{ steps.c.output }}"},
}


def code_on(settings: Settings) -> Settings:
    return settings.model_copy(update={"features": {"workflows": "on", "workflow_code": "on"}})


def run_wrapper(command: str, outputs: Path) -> bytes:
    """The worker's job, here: the fixed command with the session outputs in a temp dir."""
    subprocess.run(command.replace("/mnt/session/outputs", str(outputs)), shell=True, check=True)
    return next(outputs.iterdir()).read_bytes()


def test_the_wrapper_runs_the_script_and_stamps_the_nonce(tmp_path: Path) -> None:
    nonce = uuid.uuid4().hex
    raw = run_wrapper(code_command(SCRIPT, b'{"xs": [1, 2]}', nonce, 30), tmp_path)
    assert (tmp_path / result_name(nonce)).exists(), "the result file is named by the nonce"
    done = read_result(raw, nonce, NODE)
    assert done == engine.Succeeded({"total": 3}, summary="adding\n"), f"{done}"


def test_a_result_from_another_attempt_or_a_bad_exit_is_not_trusted() -> None:
    good = {"nonce": "n1", "exit_code": 0, "stdout": "", "output": {"total": 1}}

    def outcome(**change: Any) -> engine.Outcome:
        return read_result(json.dumps(good | change).encode(), "n1", NODE)

    assert outcome(nonce="n0") == engine.Failed(
        "contract", "The code result is not from this attempt"
    )
    assert outcome(exit_code=2, stdout="boom") == engine.Failed(
        "fatal", "The script exited with code 2. boom"
    )
    assert outcome(output={"total": "x"}) == engine.Failed(
        "contract", "output.total must be a number"
    ), "the contract is checked"
    assert read_result(None, "n1", NODE) == engine.Failed(
        "retryable", "The code step left no result"
    ), "a lost result retries"


def test_a_large_or_nan_result_fails_naming_why_and_never_retries() -> None:
    nan = b'{"nonce": "n1", "exit_code": 0, "stdout": "", "output": {"total": NaN}}'
    assert read_result(nan, "n1", NODE).reason == "not_json_numbers"  # pyright: ignore[reportAttributeAccessIssue, reportUnknownMemberType]
    large = read_result(b" " * (IO_LIMIT + 1), "n1", NODE)
    assert large == engine.Failed("fatal", too_large(IO_LIMIT), "result_too_large"), large


def test_the_result_record_is_read_and_every_other_output_is_a_step_file() -> None:
    def meta(name: str, size: int = 10) -> FileMetadata:
        return FileMetadata(
            id=f"file_{name}",
            created_at=NOW,
            filename=name,
            mime_type="image/png",
            size_bytes=size,
            type="file",
        )

    big = meta("big.zip", 300 * 1024 * 1024)
    record, made = split_outputs([meta(result_name("n1")), meta("chart.png"), big], "n1")
    refs = made.refs
    assert record is not None and record.filename == result_name("n1"), "the attempt's record"
    large, _ = split_outputs([meta(result_name("n1"), IO_LIMIT + 1)], "n1")
    assert large is not None, "an oversized record is found, so the step can say so"
    assert [r["filename"] for r in refs] == ["chart.png"], f"the record is no step file: {refs}"
    assert made.dropped == (
        "`big.zip` (300 MB) was too large to keep, so the step went without it.",
    ), "a file over Daimon's ceiling is named, not silently left out"


async def test_code_steps_are_refused_while_the_feature_is_off(db_session: AsyncSession) -> None:
    world = await make_world(db_session, CODE, "c")
    world.settings = world.settings.model_copy(
        update={"features": {"workflows": "on", "workflow_code": "off"}}
    )
    refused = await runs.start_run(
        world.sm, world.settings, tenant_id=world.tenant_id, start=world.start(), now=NOW
    )
    assert refused == Refusal(
        "code_off", "Code steps are off here. Ask an admin to turn them on."
    ), f"{refused}"


async def test_inputs_over_the_cap_fail_naming_their_size(db_session: AsyncSession) -> None:
    world = await make_world(db_session, CODE, "c")
    world.settings = code_on(world.settings)
    run = await world.run(inputs={"xs": [1] * INLINE_LIMIT})

    async def worker(_work: runs.StepWork, job: CodeJob) -> CodeResult:
        raise AssertionError("never sent")

    executor = CodeStepExecutor(world.sm, worker, clock=lambda: NOW, limit=INLINE_LIMIT)
    claimed = await world.claim(run.id, "c")
    await runs.execute(world.sm, world.settings, {"code": executor}, claimed, clock=lambda: NOW)
    step = (await world.steps(run.id))["c"]
    assert (step.status, step.error_class) == ("failed", "fatal"), step
    assert step.error_message and "192KB, over the 64KB" in step.error_message, step


async def test_a_megabyte_travels_in_and_out_as_files(
    db_session: AsyncSession, tmp_path: Path
) -> None:
    echo = "import json\njson.dump(json.load(open('input.json')), open('output.json', 'w'))"
    nodes = {
        "c": {"kind": "code", "source": echo, "inputs": {"t": "${{ inputs.t }}"}, "next": "f"},
        "f": {"kind": "finish", "output": "${{ steps.c.output }}"},
    }
    world = await make_world(db_session, nodes, "c")
    world.settings = code_on(world.settings)
    text = "x" * (1 << 20)
    run = await world.run(inputs={"t": text})
    uploads, outputs = tmp_path / "uploads", tmp_path / "outputs"
    uploads.mkdir()
    outputs.mkdir()

    async def worker(_work: runs.StepWork, job: CodeJob) -> CodeResult:
        assert job.input_file is not None and len(job.command) < INLINE_LIMIT, "not argv"
        (uploads / input_name(job.nonce)).write_bytes(job.input_file)
        return CodeResult(
            run_wrapper(job.command.replace("/mnt/session/uploads", str(uploads)), outputs)
        )

    executor = CodeStepExecutor(world.sm, worker, clock=lambda: NOW)
    claimed = await world.claim(run.id, "c")
    await runs.execute(world.sm, world.settings, {"code": executor}, claimed, clock=lambda: NOW)
    assert (await world.steps(run.id))["f"].output == {"t": text}


async def test_the_executor_renders_inputs_and_checks_its_attempts_nonce(
    db_session: AsyncSession,
) -> None:
    world = await make_world(db_session, CODE, "c")
    world.settings = code_on(world.settings)
    run = await world.run(inputs={"xs": [2, 5]})
    jobs: list[CodeJob] = []

    chart: dict[str, JsonValue] = {
        "file_id": "file_chart",
        "filename": "chart.png",
        "mime_type": "image/png",
    }

    async def worker(_work: runs.StepWork, job: CodeJob) -> CodeResult:
        jobs.append(job)
        output = {"nonce": job.nonce, "exit_code": 0, "stdout": "ok", "output": {"total": 7}}
        return CodeResult(
            json.dumps(output).encode(), (chart,), dropped=("`big.zip` was left out.",)
        )

    executor = CodeStepExecutor(world.sm, worker, clock=lambda: NOW)
    claimed = await world.claim(run.id, "c")
    await runs.execute(world.sm, world.settings, {"code": executor}, claimed, clock=lambda: NOW)
    done = await world.get(run.id)
    steps = await world.steps(run.id)
    assert done.status == "succeeded" and steps["f"].output == {"total": 7}
    assert steps["c"].files == [chart], "the script's other outputs are the step's files"
    assert [w["message"] for w in await world.warnings()] == ["`big.zip` was left out."]
    [job] = jobs
    assert '"xs": [2, 5]' not in job.command, "inputs travel encoded, never as shell text"
    assert (job.run_id, job.step_id, job.network) == (run.id, claimed.step.id, False)


async def test_a_lost_worker_with_no_saved_session_keeps_its_attempt(
    db_session: AsyncSession,
) -> None:
    """Its worker is found again by attempt, so a retry never leaves the first one behind."""
    world = await make_world(db_session, CODE, "c")
    world.settings = code_on(world.settings)
    run = await world.run(inputs={"xs": [1]})
    claimed = await world.claim(run.id, "c")
    async with world.sm() as s:
        first = await workflow_runs.running_attempt(s, claimed.step.id)
    await runs.reclaim(
        world.sm, world.settings, step_id=claimed.step.id, now=NOW + timedelta(minutes=10)
    )
    again = await world.claim(run.id, "c")
    async with world.sm() as s:
        attempts = await workflow_runs.list_attempts(s, again.step.id)
    assert first is not None and [a.id for a in attempts] == [first.id], attempts


async def test_a_code_step_cancelled_before_its_session_is_saved_keeps_its_spend(
    db_session: AsyncSession,
) -> None:
    """Its worker already runs, so what that costs still belongs to the attempt and the step."""
    nodes = {"c": {"kind": "code", "source": "print(1)", "next": "f"}, "f": {"kind": "finish"}}
    world = await make_world(db_session, nodes, "c")
    world.settings = code_on(world.settings)
    run = await world.run()
    claimed = await world.claim(run.id, "c")
    async with world.sm() as s:
        attempt = await workflow_runs.running_attempt(s, claimed.step.id)
        spec = await runs.spec_of(s, run)
    assert attempt is not None

    class Port(ManagedLongJobPort):
        async def create_or_find(
            self, job: LongJob, mounts: Sequence[BetaManagedAgentsFileResourceParams] = ()
        ) -> str:
            assert await runs.cancel_run(
                world.sm, world.settings, run_id=run.id, account_id=world.owner, now=NOW
            )
            async with world.sm() as s:
                [left] = await workflow_runs.list_attempts(s, claimed.step.id)
            assert left.status == "abandoned"
            return "ses_code"

        async def has_started(self, job: LongJob) -> bool:
            return False

        async def drive(self, job: LongJob, **_: object) -> None:
            await usage_recording.record_turn_usage(
                sessionmaker=world.sm,
                tenant_id=world.tenant_id,
                platform_user_id=None,
                managed_session_id=job.worker_session_id,
                model_id="claude-opus-4-7",
                event=BetaManagedAgentsSpanModelRequestEndEvent(
                    id="evt_1",
                    is_error=False,
                    model_request_start_id="start",
                    model_usage=ma_model_usage(input_tokens=1000, output_tokens=100),
                    processed_at=NOW + timedelta(seconds=30),
                    type="span.model_request_end",
                ),
                pricing=MODEL_PRICING["claude-opus-4-7"],
                workflow_run_id=run.id,
            )
            raise WorkerVanished

        async def settle(self, job: LongJob) -> None: ...

        async def archive(self, job: LongJob) -> None: ...

    class Worker(ManagedCodeWorker):
        def port(self) -> ManagedLongJobPort:
            return Port(self.client, self.sm, self.settings)

    async def targets(_work: runs.StepWork) -> tuple[str, str]:
        return "agent_1", "env_1"

    router = MARouter()
    router.add_agent(ma_agent(id="agent_1", version=3))
    router.add_environment(ma_environment(id="env_1"))
    client = build_fake_anthropic(router.dispatch)
    work = runs.StepWork(run, claimed.step, spec.nodes["c"], spec, 1, {})
    job = CodeJob(run.id, claimed.step.id, attempt.id, "true", "n", 60, False)
    try:
        with pytest.raises(CodeWorkerFailed):
            await Worker(client, world.sm, world.settings, targets, clock=lambda: NOW)(work, job)
    finally:
        await client.close()
    async with world.sm() as s:
        spent = await s.scalar(
            select(WorkflowAttempt.cost_usd).where(WorkflowAttempt.id == attempt.id)
        )
    step = (await world.steps(run.id))["c"]
    assert (step.cost_usd, spent) == (Decimal("0.0075"), Decimal("0.0075"))


async def test_the_worker_is_stamped_for_the_run_step_and_person(
    db_session: AsyncSession,
) -> None:
    world = await make_world(db_session, CODE, "c")
    world.settings = code_on(world.settings)
    run = await world.run(inputs={"xs": [1]})
    claimed = await world.claim(run.id, "c")
    router = MARouter()
    agent, env = ma_agent(id="agent_1", version=3), ma_environment(id="env_1")
    router.add_agent(agent)
    router.add_environment(env)
    router.add("GET", r"/v1/sessions$", lambda _r, _m: list_response([]))
    created: list[dict[str, Any]] = []

    def create(request: httpx.Request, _match: object) -> httpx.Response:
        created.append(body := json_body(request))
        session = ma_session(
            id="ses_1", agent=agent, environment_id=env.id, metadata=body["metadata"]
        )
        return httpx.Response(200, json=session.model_dump(mode="json"))

    router.add("POST", r"/v1/sessions$", create)
    client = build_fake_anthropic(router.dispatch)

    async def targets(_work: runs.StepWork) -> tuple[str, str]:
        return "agent_1", "env_1"

    try:
        worker = ManagedCodeWorker(client, world.sm, world.settings, targets, clock=lambda: NOW)
        async with world.sm() as s:
            spec = await runs.spec_of(s, run)
        node = spec.nodes["c"].model_copy(update={"budget_usd": 0.3})
        work = runs.StepWork(run, claimed.step, node, spec, 1, {})
        job = CodeJob(run.id, claimed.step.id, uuid.uuid4(), "true", "n", 60, False)
        long_job = await worker.long_job(work, job)
        assert long_job.max_usd == Decimal("0.3"), "the step's budget caps its worker"
        assert await worker.port().create_or_find(long_job) == "ses_1"
    finally:
        await client.close()
    meta = created[0]["metadata"]
    assert meta["daimon_workflow_run"] == str(run.id), "usage rolls up to the run"
    assert meta["daimon_workflow_step"] == str(claimed.step.id), "and to the step"
    assert meta["daimon_account"] == str(world.owner), "metered to the run-as person"
    assert "daimon_budget_channel" not in meta, "no home channel, no channel budget"


async def test_a_called_workers_budget_is_what_its_caller_has_left(
    db_session: AsyncSession,
) -> None:
    """R1: the worker's cap reads the calling chain, so a spent caller leaves it nothing."""
    nodes = {"c": {"kind": "code", "source": "print(1)", "next": "f"}, "f": {"kind": "finish"}}
    world, parent, child = await spent_caller(db_session, nodes, "c", code_on)
    await spend_caller(world, parent)
    claimed = await world.claim(child, "c")
    async with world.sm() as s:
        spec = await runs.spec_of(s, await world.get(child))
    work = runs.StepWork(await world.get(child), claimed.step, spec.nodes["c"], spec, 1, {})
    job = CodeJob(child, claimed.step.id, uuid.uuid4(), "true", "n", 60, False)

    async def targets(_work: runs.StepWork) -> tuple[str, str]:
        return "agent_1", "env_1"

    router = MARouter()
    router.add_agent(ma_agent(id="agent_1", version=3))
    router.add_environment(ma_environment(id="env_1"))
    client = build_fake_anthropic(router.dispatch)
    try:
        worker = ManagedCodeWorker(client, world.sm, world.settings, targets, clock=lambda: NOW)
        long_job = await worker.long_job(work, job)
    finally:
        await client.close()
    assert long_job.max_usd == Decimal("0.01"), f"only the floor is left: {long_job.max_usd}"
