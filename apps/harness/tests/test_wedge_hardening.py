"""Recovery must replace a wedged sandbox without lying about turn outcomes."""

import asyncio
import json
from contextlib import suppress
from pathlib import Path

import httpx
import pytest
from daimon_harness import isolation, kill_uid
from daimon_harness.service import create_app

from .conftest import FakeModelAdapter, turn


@pytest.mark.parametrize("mode", ["single", "multi"])
@pytest.mark.parametrize("trigger", ["cancel", "deadline"])
async def test_never_dying_worker_escalates_without_request_lock(
    tmp_path, monkeypatch, mode, trigger
):
    monkeypatch.setenv("HARNESS_SESSION_MODE", mode)
    monkeypatch.setattr("daimon_harness.service.CLEANUP_TIMEOUT", 0.03)
    monkeypatch.setattr("daimon_harness.service.CANCEL_JOIN_TIMEOUT", 0.03)
    monkeypatch.setattr("daimon_harness.service.CLEANUP_RETRY_DELAY", 0.01)
    monkeypatch.setattr("daimon_harness.service.CLEANUP_BACKOFF_CAP", 0.03)
    release, started, deadline = asyncio.Event(), asyncio.Event(), asyncio.Event()
    workers, exits, records = [], [], []
    exhausted = asyncio.Event()
    monkeypatch.setattr("daimon_harness.service.audit_logger.critical", lambda raw: exhausted.set())
    monkeypatch.setattr(
        "daimon_harness.service.audit_logger.error", lambda raw: records.append(json.loads(raw))
    )

    class StuckModel(FakeModelAdapter):
        async def run(self, context, history):
            history = await super().run(context, history)
            if context.request.session_id != "session-1":
                return history

            async def stuck():
                started.set()
                while not release.is_set():
                    with suppress(asyncio.CancelledError):
                        await release.wait()
                return "released"

            worker = asyncio.create_task(context.tool("stuck", "write", {}, stuck))
            workers.append(worker)
            await worker
            return history

    app = create_app(home=tmp_path, token="test", adapter=StuckModel())
    supervisor = app.state.supervisor

    async def clock(request):
        if request.session_id == "session-1":
            await deadline.wait()
        else:
            await asyncio.Event().wait()

    monkeypatch.setattr(supervisor, "watchdog_delay", clock)
    monkeypatch.setattr(supervisor, "exit_unhealthy", lambda: exits.append(1))
    async with (
        app.router.lifespan_context(app),
        httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            base_url="http://test",
            headers={"Authorization": "Bearer test", "Accept": "application/json"},
        ) as client,
    ):
        try:
            request = turn() | {"limits": {"deadline_s": 60, "max_tool_calls": 10}}
            assert (await client.post("/v0/turns", json=request)).status_code == 202
            await asyncio.wait_for(started.wait(), 30)
            if trigger == "cancel":
                response = await client.post(
                    "/v0/turns/turn-1/cancel", params={"session_id": "session-1"}
                )
                assert response.status_code == 503 and response.json()["detail"]["retryable"]
            else:
                deadline.set()  # Deterministic expiry AFTER the adapter is awaiting its worker.
            try:
                await asyncio.wait_for(exhausted.wait(), 10)
            except TimeoutError:
                raise AssertionError("cleanup escalation missing") from None
            assert supervisor.cleanup_failures.get("turn-1", 0) >= 3
            assert [record["failures"] for record in records[:3]] == [1, 2, 3]
            assert not supervisor.submissions.locked()
            assert not await supervisor.io(supervisor.journal.ended, "turn-1")
            for route in ("/readiness", "/v0/healthz"):
                assert (await client.get(route)).status_code == (
                    503 if mode == "single" else 200
                ), "multi mode killed unrelated sessions"
            if mode == "single":
                response = await client.post(
                    "/v0/turns/turn-1/cancel", params={"session_id": "session-1"}
                )
                assert response.json()["detail"]["retryable"] is True
                assert "new conversation" not in response.text
                async with asyncio.timeout(10):
                    while not exits:
                        await asyncio.sleep(0.01)
            else:
                other = turn(turn_id="other", key="other") | {"session_id": "session-2"}
                assert (await client.post("/v0/turns", json=other)).status_code == 202
                await supervisor.tasks["other"]
                assert (
                    await supervisor.io(supervisor.journal.terminal_outcome, "other") == "completed"
                )
                before = len(records)
                await asyncio.sleep(0.1)
                assert len(records) > before, "sealed cleanup stopped retrying"
                response = await client.post("/v0/turns", json=turn(turn_id="again", key="again"))
                assert response.json()["detail"]["retryable"] is False
                assert not exits
        finally:
            release.set()
            await asyncio.gather(*workers, *supervisor.tasks.values(), return_exceptions=True)
            await supervisor.cleanups["turn-1"]
        if mode == "multi":
            replay = await client.get("/v0/sessions/session-1/events")
            assert replay.json()["complete"] is True
            terminal = replay.json()["events"][-1]
            assert terminal["type"] == "turn_ended"
            assert terminal["data"]["error"]["kind"] == "cleanup_exhausted"
            assert terminal["data"]["error"]["retryable"] is False


@pytest.mark.parametrize("loop", ["agents_sdk", "codex"])
async def test_cancel_terminal_race_stress(tmp_path, monkeypatch, loop):
    monkeypatch.setenv("HARNESS_LOOP", loop)
    app = create_app(home=tmp_path, token="test", adapter=FakeModelAdapter())
    supervisor = app.state.supervisor
    original_io = supervisor.io
    terminal_ready, release_terminal = asyncio.Event(), asyncio.Event()
    gated = False

    async def io(operation, *args):
        if gated and operation == supervisor.durable_append and args[1] == "turn_ended":
            # Outcome has been copied to the terminal payload, but no event is
            # committed yet. Cancellation here used to report a false success.
            terminal_ready.set()
            await release_terminal.wait()
        return await original_io(operation, *args)

    monkeypatch.setattr(supervisor, "io", io)
    async with (
        app.router.lifespan_context(app),
        httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            base_url="http://test",
            headers={"Authorization": "Bearer test", "Accept": "application/json"},
        ) as client,
    ):
        for index in range(300):
            turn_id = f"race-{index}"
            gated = index % 10 == 0
            terminal_ready.clear()
            release_terminal.clear()
            assert (
                await client.post("/v0/turns", json=turn(turn_id=turn_id, key=turn_id))
            ).status_code == 202
            if gated:
                await asyncio.wait_for(terminal_ready.wait(), timeout=2)
            else:
                for _ in range(index % 9):
                    await asyncio.sleep(0)
            cancel = asyncio.create_task(
                client.post(f"/v0/turns/{turn_id}/cancel", params={"session_id": "session-1"})
            )
            if gated:
                async with asyncio.timeout(2):
                    while not supervisor.tasks[turn_id].cancelling():
                        await asyncio.sleep(0)
                release_terminal.set()
            response = await cancel
            await supervisor.tasks[turn_id]
            assert response.status_code == 200
            terminal = await supervisor.io(supervisor.journal.terminal_outcome, turn_id)
            if response.json()["cancelled"]:
                assert terminal == "interrupted", "cancel acknowledged a completed turn"
            if gated:
                assert terminal == "completed" and not response.json()["cancelled"]


@pytest.mark.parametrize("last,expected", [("rw", True), ("rw,hidepid=2", False)])
def test_last_proc_mount_controls_verification(tmp_path, monkeypatch, last, expected):
    mountinfo = tmp_path / "mountinfo"
    mountinfo.write_text(
        "1 0 0:1 / /proc rw - proc proc rw,hidepid=2\n" + f"2 1 0:2 / /proc rw - proc proc {last}\n"
    )
    monkeypatch.setattr(kill_uid.os, "getgroups", lambda: [])
    monkeypatch.setattr(kill_uid.os, "getegid", lambda: 10001)
    assert kill_uid.visible_proc(mountinfo) is expected
    assert not isolation.proc_hides_other_users(mountinfo)


@pytest.mark.parametrize("gid,valid", [("", False), (",gid=10001", False), (",gid=60002", True)])
def test_single_mode_validates_proc_exemption(tmp_path, monkeypatch, gid, valid):
    monkeypatch.delenv("HARNESS_TEST_MODE")
    monkeypatch.setenv("HARNESS_SESSION_MODE", "single")
    mountinfo = tmp_path / "mountinfo"
    mountinfo.write_text(f"1 0 0:1 / /proc rw - proc proc rw,hidepid=2{gid}\n")
    if valid:
        assert isolation.validate_session_mode(mountinfo=mountinfo) == "single"
    else:
        with pytest.raises(RuntimeError, match="gid=60002"):
            isolation.validate_session_mode(mountinfo=mountinfo)


def test_zombie_leader_with_live_thread_is_alive(tmp_path, monkeypatch):
    from pathlib import Path

    task = tmp_path / "task"
    (task / "9").mkdir(parents=True)
    (task / "10").mkdir()
    (task / "9" / "stat").write_text("9 (leader) Z 1")
    (task / "10" / "stat").write_text("10 (worker) S 1")
    real_read, real_iter = Path.read_text, Path.iterdir
    monkeypatch.setattr(
        Path, "read_text", lambda p: "9 (leader) Z 1" if str(p) == "/proc/9/stat" else real_read(p)
    )
    monkeypatch.setattr(
        Path, "iterdir", lambda p: real_iter(task) if str(p) == "/proc/9/task" else real_iter(p)
    )
    assert not kill_uid.terminated(9)
    (task / "10" / "stat").write_text("10 (worker) Z 1")
    assert kill_uid.terminated(9)


async def test_file_cleanup_bounds_child_wait(tmp_path, monkeypatch):
    from daimon_harness.runtime import TurnContext, discard_event
    from mux.drivers.selfhosted.wire import TurnRequest

    monkeypatch.setattr("daimon_harness.runtime.CLEANUP_WAIT_TIMEOUT", 0.02)
    monkeypatch.setattr("daimon_harness.runtime.os.killpg", lambda *args: None)

    class Child:
        pid = 123
        returncode = 0

        async def communicate(self, payload):
            return b'{"output":"value"}', b""

        async def wait(self):
            await asyncio.Event().wait()

    async def spawn(*args, **kwargs):
        return Child()

    monkeypatch.setattr(asyncio, "create_subprocess_exec", spawn)
    context = TurnContext(TurnRequest.model_validate(turn()), tmp_path, discard_event)
    async with asyncio.timeout(0.5):
        with pytest.raises(TimeoutError):
            await context.async_file_operation("read", "file")


def test_startup_sweep_kills_each_orphan_uid_and_checks_exit(tmp_path, monkeypatch):
    from pathlib import Path

    from daimon_harness import startup_sweep

    proc = tmp_path / "proc"
    for pid, uid in [(1, 0), (2, 10000), (3, 10001), (4, 10001), (5, 10002)]:
        (proc / str(pid)).mkdir(parents=True)
        (proc / str(pid) / "status").write_text(f"Uid:\t{uid} {uid} {uid} {uid}\n")
    real_iter = Path.iterdir
    monkeypatch.setattr(
        Path, "iterdir", lambda p: real_iter(proc) if str(p) == "/proc" else real_iter(p)
    )

    class Helper:
        """A kill_uid helper: exits with `code`, or hangs past its budget."""

        started: list["Helper"] = []
        code = 0
        hangs = False

        def __init__(self, command, **kwargs):
            self.command, self.kwargs, self.killed = command, kwargs, False
            Helper.started.append(self)

        def wait(self, timeout=None):
            if self.hangs and not self.killed:
                assert timeout is not None and timeout <= startup_sweep.HELPER_TIMEOUT
                raise startup_sweep.subprocess.TimeoutExpired(self.command, timeout)
            return self.code

        def kill(self):
            self.killed = True

    monkeypatch.setattr(startup_sweep.subprocess, "Popen", Helper)
    startup_sweep.sweep()
    # Every orphan UID gets its own helper, started before any is awaited.
    assert [helper.command[-1] for helper in Helper.started] == ["10001", "10002"]
    assert all(helper.kwargs == {"env": {}} for helper in Helper.started)

    Helper.started, Helper.code = [], 1
    with pytest.raises(SystemExit):
        startup_sweep.sweep()

    # Many slow UIDs share one helper budget, so the caller's 10 s start bound holds.
    Helper.started, Helper.code, Helper.hangs = [], 0, True
    with pytest.raises(SystemExit):
        startup_sweep.sweep()
    assert Helper.started and all(helper.killed for helper in Helper.started)

    def exited(self):
        raise ProcessLookupError

    real_read = Path.read_text
    monkeypatch.setattr(
        Path,
        "read_text",
        lambda p, *a, **k: exited(p) if p.parent.name == "4" else real_read(p, *a, **k),
    )
    assert startup_sweep.orphan_uids() == {10001, 10002}, "a process exiting mid-read is skipped"


async def test_cancel_does_not_wait_for_slow_initial_cleanup(tmp_path, monkeypatch):
    from daimon.testing.stopped_clock import stopped_clock
    from daimon_harness.runtime import TurnContext

    join_budget_s = 0.02
    monkeypatch.setattr("daimon_harness.service.CANCEL_JOIN_TIMEOUT", join_budget_s)
    entered, release = asyncio.Event(), asyncio.Event()
    original = TurnContext.stop_workers

    async def slow(context):
        entered.set()
        await release.wait()
        await original(context)

    monkeypatch.setattr(TurnContext, "stop_workers", slow)
    app = create_app(home=tmp_path, token="test", adapter=FakeModelAdapter())
    supervisor = app.state.supervisor
    async with (
        app.router.lifespan_context(app),
        httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            base_url="http://test",
            headers={"Authorization": "Bearer test", "Accept": "application/json"},
        ) as client,
    ):
        try:
            await client.post("/v0/turns", json=turn())
            await asyncio.wait_for(entered.wait(), timeout=30)
            waiting = asyncio.Event()
            wait = asyncio.wait

            async def observe_join(tasks, *, timeout=None, return_when=asyncio.ALL_COMPLETED):
                if tasks == {supervisor.tasks["turn-1"]}:
                    assert timeout == join_budget_s
                    waiting.set()
                return await wait(tasks, timeout=timeout, return_when=return_when)

            with stopped_clock() as clock, monkeypatch.context() as patch:
                patch.setattr(asyncio, "wait", observe_join)
                async with asyncio.TaskGroup() as tasks:
                    request = tasks.create_task(
                        client.post("/v0/turns/turn-1/cancel", params={"session_id": "session-1"})
                    )
                    await clock.finish(waiting.wait())
                    await clock.advance(join_budget_s + 0.001)
                    response = await clock.finish(request)
            assert response.status_code == 503
            assert response.json()["detail"]["kind"] == "workers_active"
            assert response.json()["detail"]["retryable"]
            assert not release.is_set(), "the response arrived while cleanup was still held"
            assert not supervisor.submissions.locked()
            assert not await supervisor.io(supervisor.journal.ended, "turn-1")
        finally:
            release.set()
            await supervisor.tasks["turn-1"]
        assert await supervisor.io(supervisor.journal.terminal_outcome, "turn-1") == "interrupted"


async def test_cancel_timeout_holds_uid_until_old_verifier_finishes(tmp_path, monkeypatch):
    import threading

    from daimon_harness.runtime import TurnContext

    monkeypatch.setattr("daimon_harness.service.CANCEL_JOIN_TIMEOUT", 0.02)
    monkeypatch.setattr("daimon_harness.runtime.VERIFY_WAIT_TIMEOUT", 0.02)
    entered, release_thread = threading.Event(), threading.Event()
    owner_released, started = asyncio.Event(), asyncio.Event()
    original_stop = TurnContext._stop_processes
    calls = []

    def held(context):
        calls.append(context.request.turn_id)
        if len(calls) == 1:
            entered.set()
            assert release_thread.wait(5)
        original_stop(context)

    monkeypatch.setattr(TurnContext, "_stop_processes", held)

    class Model(FakeModelAdapter):
        async def run(self, context, history):
            history = await super().run(context, history)
            if context.request.turn_id == "turn-1":
                started.set()
                while not owner_released.is_set():
                    with suppress(asyncio.CancelledError):
                        await owner_released.wait()
            else:
                value = await context.tool(
                    "survive", "bash", {}, lambda: context.bash("sleep 0.1; echo survived")
                )
                assert "exit_code=0" in value and "survived" in value, (
                    "old cleanup killed the next turn"
                )
            return history

    app = create_app(home=tmp_path, token="test", adapter=Model())
    supervisor = app.state.supervisor
    async with (
        app.router.lifespan_context(app),
        httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            base_url="http://test",
            headers={"Authorization": "Bearer test", "Accept": "application/json"},
        ) as client,
    ):
        try:
            await client.post("/v0/turns", json=turn())
            await started.wait()
            context = supervisor.contexts["turn-1"]
            old = asyncio.create_task(context.verify_processes())
            assert await asyncio.to_thread(entered.wait, 2)
            with pytest.raises(TimeoutError):
                await old
            response = await client.post(
                "/v0/turns/turn-1/cancel", params={"session_id": "session-1"}
            )
            assert response.status_code == 503
            owner_released.set()  # Owner enters finalization while the thread is still live.
            await asyncio.sleep(0)
            next_turn = turn(turn_id="next", key="next")
            assert (await client.post("/v0/turns", json=next_turn)).status_code == 503, (
                "UID released with old cleanup in flight"
            )
            replay = await client.get("/v0/sessions/session-1/events")
            assert replay.status_code == 200 and not replay.json()["complete"]
            release_thread.set()
            await supervisor.tasks["turn-1"]
            await supervisor.cleanups["turn-1"]
            assert (await client.post("/v0/turns", json=next_turn)).status_code == 202
            await supervisor.tasks["next"]
            assert await supervisor.io(supervisor.journal.terminal_outcome, "next") == "completed"
        finally:
            owner_released.set()
            release_thread.set()


async def test_healthy_two_twelve_second_commits_do_not_escalate(tmp_path, monkeypatch):
    from daimon_harness import service

    assert service.CLEANUP_TIMEOUT == 10
    assert service.owner_tail_bound(1) >= 17 + 10 + 2 * 15 + 5
    # The same limits at a twentieth of their size: two commits of 0.8 of a WAL timeout each.
    for name in (
        "CLEANUP_TIMEOUT",
        "CANCEL_JOIN_TIMEOUT",
        "WAL_TIMEOUT",
        "BASH_CLEANUP_TIMEOUT",
        "OWNER_TAIL_MARGIN",
        "CLEANUP_RETRY_DELAY",
        "CLEANUP_BACKOFF_CAP",
    ):
        monkeypatch.setattr(service, name, getattr(service, name) / 20)
    started = asyncio.Event()
    commits, exits = [], []

    class Model(FakeModelAdapter):
        async def run(self, context, history):
            await context.emit(
                "model_request_started", {"request_id": "pending", "model": context.request.model}
            )
            started.set()
            await asyncio.Event().wait()

    app = create_app(home=tmp_path, token="test", adapter=Model())
    supervisor = app.state.supervisor
    original_io = supervisor.io

    async def slow_commit(operation, *args):
        if operation == supervisor.durable_append and args[1] in {"error", "turn_ended"}:
            commits.append(args[1])
            await asyncio.sleep(0.6)  # Two legal commits, each under the 0.75 s WAL timeout.
        return await original_io(operation, *args)

    monkeypatch.setattr(supervisor, "io", slow_commit)
    monkeypatch.setattr(supervisor, "exit_unhealthy", lambda: exits.append(1))
    async with (
        app.router.lifespan_context(app),
        httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            base_url="http://test",
            headers={"Authorization": "Bearer test", "Accept": "application/json"},
        ) as client,
    ):
        body = turn() | {"limits": {"max_tool_calls": 10, "deadline_s": 60}}
        await client.post("/v0/turns", json=body)
        await started.wait()
        response = await client.post("/v0/turns/turn-1/cancel", params={"session_id": "session-1"})
        assert response.status_code == 503
        await supervisor.tasks["turn-1"]
        await supervisor.cleanups["turn-1"]
        assert commits == ["error", "turn_ended"]
        assert not supervisor.cleanup_failures and not exits and not supervisor.unhealthy, (
            "healthy durable tail escalated"
        )
        assert await supervisor.io(supervisor.journal.terminal_outcome, "turn-1") == "interrupted"


async def test_watchdog_starts_after_write_ahead_and_stops_before_finalization(
    tmp_path, monkeypatch
):
    from daimon_harness.runtime import TurnContext

    wal_entered, wal_release = asyncio.Event(), asyncio.Event()
    finalizing, finish = asyncio.Event(), asyncio.Event()
    watchdog_started, expiry = asyncio.Event(), asyncio.Event()
    original = TurnContext.stop_workers

    async def held_cleanup(context):
        finalizing.set()
        await finish.wait()
        await original(context)

    monkeypatch.setattr(TurnContext, "stop_workers", held_cleanup)
    app = create_app(home=tmp_path, token="test", adapter=FakeModelAdapter())
    supervisor = app.state.supervisor

    async def wal(request):
        wal_entered.set()
        await wal_release.wait()

    async def clock(request):
        watchdog_started.set()
        await expiry.wait()

    monkeypatch.setattr(supervisor, "write_ahead", wal)
    monkeypatch.setattr(supervisor, "watchdog_delay", clock)
    async with (
        app.router.lifespan_context(app),
        httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            base_url="http://test",
            headers={"Authorization": "Bearer test", "Accept": "application/json"},
        ) as client,
    ):
        try:
            await client.post("/v0/turns", json=turn())
            await wal_entered.wait()
            assert not watchdog_started.is_set(), "watchdog started before write-ahead"
            wal_release.set()
            await finalizing.wait()
            expiry.set()
            await asyncio.sleep(0)
            finish.set()
            await supervisor.tasks["turn-1"]
            await supervisor.cleanups["turn-1"]
            assert (
                await supervisor.io(supervisor.journal.terminal_outcome, "turn-1") == "completed"
            ), "watchdog relabeled completion"
        finally:
            wal_release.set()
            finish.set()


async def test_single_exit_rechecks_verified_cleanup(tmp_path, monkeypatch):
    from daimon_harness.runtime import TurnContext, discard_event
    from mux.drivers.selfhosted.wire import TurnRequest

    app = create_app(home=tmp_path, token="test", adapter=FakeModelAdapter())
    supervisor = app.state.supervisor
    exits = []
    monkeypatch.setattr("daimon_harness.service.os._exit", lambda code: exits.append(code))
    supervisor.unhealthy = True
    supervisor.cleanup_failures["turn"] = 3
    supervisor.contexts["turn"] = TurnContext(
        TurnRequest.model_validate(turn()), tmp_path / "tool", discard_event
    )
    supervisor.exit_unhealthy()
    assert exits == [1]
    exits.clear()
    supervisor.cleanup_verified.add("turn")
    supervisor.exit_unhealthy()
    assert not exits, "replacement ignored successful cleanup"
    await supervisor.close()


@pytest.mark.parametrize("mode", ["single", "multi"])
@pytest.mark.parametrize("trigger", ["cancel", "deadline"])
@pytest.mark.parametrize("transient_failure", [False, True])
async def test_owner_outside_worker_has_bounded_supervision(
    tmp_path, monkeypatch, mode, trigger, transient_failure
):
    from daimon_harness import service
    from daimon_harness.runtime import TurnContext
    from mux.drivers.selfhosted.wire import TurnRequest

    monkeypatch.setenv("HARNESS_SESSION_MODE", mode)
    monkeypatch.setattr(service, "CANCEL_JOIN_TIMEOUT", 0.01)
    monkeypatch.setattr(service, "CLEANUP_RETRY_DELAY", 0.01)
    monkeypatch.setattr(service, "owner_tail_bound", lambda pending: 0.05)
    started, release, deadline = asyncio.Event(), asyncio.Event(), asyncio.Event()
    exits = []
    monkeypatch.setattr(service.os, "_exit", lambda code: exits.append(code))
    original_stop = TurnContext.stop_workers
    failed = False

    async def stop(context):
        nonlocal failed
        if transient_failure and not failed:
            failed = True
            raise TimeoutError("transient verification failure")
        await original_stop(context)

    monkeypatch.setattr(TurnContext, "stop_workers", stop)

    class Model(FakeModelAdapter):
        async def run(self, context, history):
            history = await super().run(context, history)
            started.set()
            while not release.is_set():
                with suppress(asyncio.CancelledError):
                    await release.wait()  # Deliberately outside context.tool().
            return history

    app = create_app(home=tmp_path, token="test", adapter=Model())
    supervisor = app.state.supervisor

    async def clock(request):
        if request.session_id == "session-1":
            await deadline.wait()
        else:
            await asyncio.Event().wait()

    monkeypatch.setattr(supervisor, "watchdog_delay", clock)
    async with (
        app.router.lifespan_context(app),
        httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            base_url="http://test",
            headers={"Authorization": "Bearer test", "Accept": "application/json"},
        ) as client,
    ):
        try:
            body = turn() | {"limits": {"deadline_s": 60, "max_tool_calls": 10}}
            assert (await client.post("/v0/turns", json=body)).status_code == 202
            await asyncio.wait_for(started.wait(), 5)
            owner = supervisor.tasks["turn-1"]
            context = supervisor.contexts["turn-1"]
            assert not context.workers
            if trigger == "cancel":
                assert (
                    await client.post("/v0/turns/turn-1/cancel", params={"session_id": "session-1"})
                ).status_code == 503
            else:
                deadline.set()
            async with asyncio.timeout(2):
                while "turn-1" not in supervisor.cleanups:
                    await asyncio.sleep(0)
                await asyncio.shield(supervisor.cleanups["turn-1"])
            assert not owner.done(), "fixture failed to retain a cancellation-resistant owner"
            assert "turn-1" in supervisor.cleanup_verified
            if mode == "multi":
                events = await supervisor.io(supervisor.journal.events, "session-1")
                terminals = [event for event in events if event.type == "turn_ended"]
                assert len(terminals) == 1
                assert terminals[0].data == {
                    "outcome": "errored",
                    "error": supervisor.cleanup_error(),
                }
                blocked = await client.post(
                    "/v0/turns", json=turn(turn_id="blocked", key="blocked")
                )
                assert blocked.status_code == 503
                assert blocked.json()["detail"]["retryable"] is False
                supervisor.adapter = FakeModelAdapter()
                next_request = TurnRequest.model_validate(
                    turn(turn_id="next", key="next") | {"session_id": "session-2"}
                )
                await supervisor.submit(next_request)
                await supervisor.tasks["next"]
                assert (
                    await supervisor.io(supervisor.journal.terminal_outcome, "next") == "completed"
                )
            else:
                assert supervisor.unhealthy
                supervisor.exit_unhealthy()
                assert exits == [1], "verified workers masked a wedged owner at exit"
                assert not await supervisor.io(supervisor.journal.ended, "turn-1")
        finally:
            release.set()
            await asyncio.gather(owner, return_exceptions=True)
            await asyncio.sleep(0)
            assert not supervisor.cleanup_results
            assert not supervisor.owner_stalled
            assert not supervisor.unhealthy
    if mode == "single":
        # Replacement reopens the same durable session, without the stuck owner.
        replacement = service.Supervisor(tmp_path, FakeModelAdapter())
        try:
            await replacement.submit(TurnRequest.model_validate(turn(turn_id="next", key="next")))
            await replacement.tasks["next"]
            assert await replacement.io(replacement.journal.terminal_outcome, "next") == "completed"
        finally:
            await replacement.close()


@pytest.mark.asyncio(loop_scope="function")
async def test_recovered_cleanup_records_release_contexts(tmp_path: Path) -> None:
    import gc
    import weakref

    from daimon_harness.runtime import TurnContext
    from daimon_harness.service import Supervisor
    from mux.drivers.selfhosted.wire import TurnRequest
    from pydantic import JsonValue

    from .conftest import first_cleanup_timeout

    refs: list[weakref.ReferenceType[TurnContext]] = []

    class Model(FakeModelAdapter):
        async def run(self, context: TurnContext, history: list[JsonValue]) -> list[JsonValue]:
            refs.append(weakref.ref(context))
            return await super().run(context, history)

    supervisor = Supervisor(tmp_path, Model())

    async def recover(index: int) -> None:
        request = TurnRequest.model_validate(
            turn(turn_id=f"failed-{index}", key=f"key-{index}") | {"instructions": "x" * 1000000}
        )
        async with first_cleanup_timeout(supervisor, request.turn_id):
            await supervisor.submit(request)
            owner = supervisor.tasks[request.turn_id]
            await asyncio.wait({owner})
            assert isinstance(owner.exception(), TimeoutError)
            count = supervisor.contexts[request.turn_id].disk_count
        if count is not None:
            await asyncio.wait({count})
        assert not supervisor.contexts
        assert not supervisor.cleanup_results
        assert not supervisor.cleanups
        assert not supervisor.cleanup_sessions
        assert not supervisor.cleanup_verified
        assert not supervisor.cleanup_failures
        assert not supervisor.tasks

    try:
        for index in range(3):
            await recover(index)
        # Verification runs in the loop's executor. Join its threads before
        # collecting traceback cycles, with the supervisor still open.
        await asyncio.get_running_loop().shutdown_default_executor()
        gc.collect()
        assert len(refs) == 3 and all(ref() is None for ref in refs)
    finally:
        await supervisor.close()


@pytest.mark.timeout(5)
async def test_join_verifiers_yields_to_a_finished_verifiers_removal(tmp_path: Path) -> None:
    from daimon_harness.runtime import TurnContext, discard_event
    from mux.drivers.selfhosted.wire import TurnRequest

    context = TurnContext(TurnRequest.model_validate(turn()), tmp_path, discard_event)
    task = asyncio.create_task(asyncio.sleep(0))
    context.verifiers.add(task)
    task.add_done_callback(context.verifiers.discard)
    while not task.done():
        await asyncio.sleep(0)
    assert task in context.verifiers, "its removal is still queued"
    await context.join_verifiers()
    assert not context.verifiers
