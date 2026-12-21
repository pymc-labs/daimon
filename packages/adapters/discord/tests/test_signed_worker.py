"""Isolation and transfer checks for the signed evidence worker."""

from __future__ import annotations

import asyncio
import json
import socket
import sys
import threading
from contextlib import suppress
from dataclasses import replace
from datetime import UTC, datetime
from pathlib import Path
from time import perf_counter
from types import SimpleNamespace

import pytest
import structlog
from daimon.adapters.discord import signed_worker as worker
from daimon.adapters.discord.audience_rest import GuildSnapshot, ParsedScan
from daimon.adapters.discord.member_sync import tenant_of
from daimon.adapters.discord.signed_events import (
    GatewayState,
    ReadyAllocation,
    ScanTicket,
    SignedObservationHandle,
)
from daimon.testing import db as testing_db
from daimon.testing.db import build_test_engine, require_owned_sessionmaker
from daimon.testing.db import db_nullpool_engine as db_nullpool_engine
from sqlalchemy import event, make_url, text

from .signed_support import (
    BOT,
    FRAME,
    GUILD,
    HANG_S,
    OWNER,
    ActiveHandle,
    Clock,
    ObservedWorker,
    Probe,
    connect,
    drain,
    wait_thread,
)

TENANT = tenant_of(GUILD)
SAMPLED = datetime(2026, 1, 1, tzinfo=UTC)
ROLES = (("10",), (), ())
MODES = (
    "starting",
    "recoverable",
    "fatal",
    "permanent",
    "checkout",
    "submission",
    "cleanup",
    "validation",
    "comparison",
)


@pytest.fixture(scope="module")
def discard_runs():
    return {}


EXIT_READY = "SIGNED_WORKER_EXIT_READY"
SUMMARY = "SIGNED_WORKER_CASE "
CHILD_BOOT = "SIGNED_WORKER_BOOT "


async def child_result(arguments, marker, *, startup_guard):
    loop = asyncio.get_running_loop()
    reader = asyncio.StreamReader(limit=1024 * 1024)
    exited = asyncio.Event()
    lines = []

    class Capture(asyncio.SubprocessProtocol):
        def pipe_data_received(self, fd, data):
            reader.feed_data(data)

        def pipe_connection_lost(self, fd, exc):
            if fd == 1:
                if exc is None:
                    reader.feed_eof()
                else:
                    reader.set_exception(exc)

        def process_exited(self):
            exited.set()

    child, _ = await loop.subprocess_exec(
        Capture,
        sys.executable,
        "-u",
        *arguments,
        cwd=Path(__file__).resolve().parents[4],
        stdin=asyncio.subprocess.DEVNULL,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.STDOUT,
    )
    stage = "script completion"
    try:
        async with asyncio.timeout(startup_guard):
            while raw := await reader.readline():
                line = raw.decode(errors="replace").rstrip("\r\n")
                lines.append(line)
                if line.startswith("SIGNED_DEPENDENCY_FAILURE "):
                    pytest.fail(line)
                if marker == EXIT_READY and line.startswith(SUMMARY):
                    stage = "pytest teardown"
                if line == marker:
                    break
            else:
                pytest.fail(f"missing {marker!r}\n" + "\n".join(lines[-30:]))

        stage = "normal interpreter exit"
        async with asyncio.timeout(15):
            await exited.wait()

        stage = "output drain"
        async with asyncio.timeout(HANG_S):
            lines.extend((await reader.read()).decode(errors="replace").splitlines())

        assert child.get_returncode() == 0, "\n".join(lines[-30:])
        assert lines.count(marker) == 1
        return lines
    except TimeoutError:
        evidence = [line for line in lines[:-15] if line.startswith(SUMMARY)]
        pytest.fail(f"child hung during {stage}\n" + "\n".join(evidence + lines[-15:]))
    finally:
        try:
            if child.get_returncode() is None:
                with suppress(ProcessLookupError):
                    child.kill()
                async with asyncio.timeout(HANG_S):
                    await exited.wait()
        finally:
            child.close()


async def permanent_case():
    node = "tests/simulated/signed_worker_case.py::test_signed_worker_case[permanent]"
    launcher = (
        "import sys\n"
        "from time import perf_counter\n"
        "print('SIGNED_WORKER_BOOT', perf_counter(), flush=True)\n"
        "import pytest\n"
        "status = pytest.main(sys.argv[1:])\n"
        "if status == pytest.ExitCode.OK:\n"
        "    print('\\nSIGNED_WORKER_EXIT_READY', flush=True)\n"
        "raise SystemExit(status)\n"
    )
    spawning = perf_counter()
    lines = await child_result(
        (
            "-c",
            launcher,
            "-q",
            "-s",
            "-n0",
            "-p",
            "no:cacheprovider",
            node,
        ),
        EXIT_READY,
        startup_guard=150,
    )
    results = [json.loads(line.removeprefix(SUMMARY)) for line in lines if line.startswith(SUMMARY)]
    assert len(results) == 1
    assert results[0]["mode"] == "permanent"
    assert next(i for i, line in enumerate(lines) if line.startswith(SUMMARY)) < lines.index(
        EXIT_READY
    )
    (booted,) = [
        float(line.removeprefix(CHILD_BOOT)) for line in lines if line.startswith(CHILD_BOOT)
    ]
    timing = results[0]["timing"]
    timing["child_interpreter_s"] = booted - spawning
    timing["child_imports_and_schema_setup_s"] = timing["script_entry"] - booted
    return results[0]


@pytest.mark.parametrize("mode", MODES)
async def test_frozen_then_dead_worker_leaves_gateway_work_and_release_unchanged(
    mode,
    db_preflight,
    db_schema,
    db_clean,
    db_engine,
    db_committing_engine,
    db_nullpool_engine,
    discard_runs,
    record_property,
):
    # Match pytest's package name for tests/simulated, even with core's tests installed.
    with pytest.MonkeyPatch.context() as path:
        path.syspath_prepend(str(Path(__file__).resolve().parents[4] / "tests"))
        from simulated.signed_worker_case import run_case

    async def run(selected):
        with pytest.MonkeyPatch.context() as patch:
            return await run_case(
                selected,
                db_preflight,
                db_schema,
                db_committing_engine,
                db_nullpool_engine,
                patch,
            )

    baseline_mode = (
        "replacement_discard" if mode in {"starting", "validation", "comparison"} else "discard"
    )
    key = db_schema, baseline_mode
    if key not in discard_runs:
        discard_runs[key] = await run(baseline_mode)
        await testing_db._drain_background_tasks()
        await testing_db.wipe_schema(db_engine, db_schema)
        testing_db.FEATURE_CACHE.clear()

    baseline = discard_runs[key]
    result = await permanent_case() if mode == "permanent" else await run(mode)
    for label, recorded in (("active", result["timing"]), ("discard", baseline["timing"])):
        for stage, seconds in recorded.items():
            if stage != "script_entry":
                record_property(f"{label}_{stage}", round(seconds, 3))

    assert baseline["mode"] == baseline_mode
    assert result["mode"] == mode
    for field in ("http", "ordinary", "owner_sql", "answers", "publications", "rows", "release"):
        assert result[field] == baseline[field], (
            f"ordinary {field} matches the discard run during {mode}"
        )
    assert result["peak"] <= 1, "the active proof runner uses at most one signed checkout"
    if mode not in {"fatal", "permanent"}:
        assert result["peak"] == 1 and result["signed_statements"] > 0, (
            "the successful runner uses the real proof store"
        )


def offered(*, guild=GUILD, certification=1, sampled_at=0.0, socket_epoch=1, **binding):
    allocation = ReadyAllocation(
        tenant_of(guild),
        certification,
        SAMPLED,
        1,
        socket_epoch,
        binding.get("owner_key", OWNER),
        binding.get("bot_user_id", BOT),
    )
    return worker.Offered(allocation, sampled_at)


class GatewayCallbacks:
    def __init__(self):
        self.immediate = []
        self.periodic = []
        self.fail_wake = False
        self.fail_rearm = False

    def call_soon_threadsafe(self, callback):
        if self.fail_wake:
            raise RuntimeError("wake rejected")
        handle = asyncio.Handle(callback, (), asyncio.get_running_loop())
        self.immediate.append(handle)
        return handle

    def call_later(self, delay, callback):
        if self.fail_rearm:
            raise RuntimeError("rearm rejected")
        handle = asyncio.TimerHandle(delay, callback, (), asyncio.get_running_loop())
        self.periodic.append(handle)
        return handle

    def service(self):
        self.immediate.pop(0)._run()


@pytest.fixture
async def active():
    clock = Clock()
    handle = ActiveHandle(OWNER, clock=clock, guilds=(GUILD,))
    bot, ws, parsed = await connect(handle)
    callbacks = GatewayCallbacks()
    handle.ownership_restored()
    inbox = handle.bind(callbacks, periodic=True)
    try:
        yield handle, inbox, clock, callbacks, bot, ws, parsed
    finally:
        handle.stop()
        await bot.close()


@pytest.fixture
def config(db_preflight):
    return worker.WorkerConfig(db_preflight.url, ("fixture-key",), False, OWNER)


@pytest.fixture
def factory(db_schema):
    def build(config, timeout_s):
        engine = build_test_engine(
            config.url, db_schema, pool_size=1, max_overflow=3, pool_timeout=HANG_S
        )
        require_owned_sessionmaker(engine)
        return engine

    return build


@pytest.fixture
def production_start(monkeypatch):
    from daimon.adapters.discord import signed_gateway

    callbacks = GatewayCallbacks()
    monkeypatch.setattr(
        signed_gateway,
        "asyncio",
        SimpleNamespace(get_running_loop=lambda: callbacks, CancelledError=asyncio.CancelledError),
    )
    launches = []

    class Worker:
        started = False
        failed = False
        exited = False

        def __init__(self, config, inbox, *, runner):
            self.inbox = inbox

        def start(self):
            launches.append((self, drain(self.inbox)))
            self.started = self.inbox.started = True

        def stop(self):
            self.inbox.stop()

    monkeypatch.setattr(signed_gateway, "SignedWorker", Worker)
    return signed_gateway, callbacks, launches


def _production_handle(production_start, clock):
    module, _, _ = production_start
    return module.SignedGateway(worker.WorkerConfig("", (), False, OWNER), clock=clock)


def _disconnected_state():
    return GatewayState(frozenset({GUILD}), True, BOT, False, True, False, 0)


@pytest.mark.parametrize(
    "history",
    ["rejected_before_bind", "raised_before_bind", "cancelled_before_bind", "sample_loss"],
)
async def test_binding_rejects_every_lost_prefix(production_start, monkeypatch, history):
    module, callbacks, launches = production_start
    handle = _production_handle(production_start, Clock())
    counts = []
    inbox_type = worker.SignedInbox

    def reject(_notice):
        if history == "raised_before_bind":
            raise RuntimeError("observation failed")
        if history == "cancelled_before_bind":
            raise asyncio.CancelledError
        return False

    if history != "sample_loss":
        monkeypatch.setattr(handle.sink, "offer", reject)
        handle.ownership_restored()

    def sample():
        counts.append("sample")
        if history == "sample_loss":
            handle._record_loss()
        return _disconnected_state()

    def inbox(**kwargs):
        counts.append("inbox")
        return inbox_type(**kwargs)

    monkeypatch.setattr(module, "SignedInbox", inbox)
    handle.start(state=sample)
    assert counts == (["sample"] if history == "sample_loss" else []), (
        "lost prefix forbids sampling and sampling loss forbids inbox construction"
    )
    assert handle.lost_through == 1, "initialization preserves the observed loss"
    assert not callbacks.periodic and not launches, "a lost prefix cannot launch"
    with pytest.raises(RuntimeError):
        handle._bind(callbacks, state=sample)
    assert counts == (["sample"] if history == "sample_loss" else []), (
        "private binding cannot advance the baseline over loss"
    )


@pytest.mark.parametrize(
    "failure",
    ["clock", "cancel", "NaN", "inf", "-inf", "inbox", "false", "raise", "offer_cancelled", "zero"],
)
async def test_binding_requires_one_accepted_finite_report(production_start, monkeypatch, failure):
    module, callbacks, launches = production_start
    attempts = []
    inbox_type = worker.SignedInbox

    def clock():
        if failure == "clock":
            raise RuntimeError("clock failed")
        if failure == "cancel":
            raise asyncio.CancelledError
        if failure in {"NaN", "inf", "-inf"}:
            return float(failure)
        return 0.0

    def make_inbox(**kwargs):
        if failure == "inbox":
            raise RuntimeError("inbox construction failed")
        inbox = inbox_type(**kwargs)
        offer = inbox.offer

        def observe(notice):
            attempts.append(notice)
            if failure == "false":
                return False
            if failure == "raise":
                raise RuntimeError("offer failed")
            if failure == "offer_cancelled":
                raise asyncio.CancelledError
            return offer(notice)

        monkeypatch.setattr(inbox, "offer", observe)
        return inbox

    monkeypatch.setattr(module, "SignedInbox", make_inbox)
    handle = _production_handle(production_start, clock)
    handle.ownership_restored()
    handle.ownership_probe_failed()
    handle.ownership_restored()
    handle.start(state=_disconnected_state)
    try:
        if failure not in {"false", "raise", "offer_cancelled", "zero"}:
            assert attempts == [], "a failed initial sample or inbox cannot emit a first report"
        else:
            assert attempts and (attempts[0].kind, attempts[0].n) == ("report", 4), (
                "the first attempted offer continues the acquired prefix with a report"
            )
            assert len(attempts) == 1, "initialization makes exactly one offer"
            first = attempts[0]
            assert (first.kind, first.n) == ("report", 4), "first report continues the prefix"
            assert first.payload.at == 0.0 and first.payload.verified_owner_key == OWNER
            assert first.payload.gateway == _disconnected_state()

        if failure == "zero":
            ((daemon, notices),) = launches
            assert notices == attempts, "the only initial notice precedes launch"
            (timer,) = callbacks.periodic
            handle.start(state=_disconnected_state)
            with pytest.raises(RuntimeError):
                handle._bind(callbacks, state=_disconnected_state)
            assert handle._inbox is daemon.inbox and handle._worker is daemon
            assert handle._timer is timer and handle.issued == 4, "startup is consumed exactly once"
        else:
            assert not callbacks.periodic and not launches, "failed initialization cannot launch"
    finally:
        handle.stop()


@pytest.mark.parametrize("callback", ["periodic", "immediate"])
@pytest.mark.parametrize("terminal", ["failed", "exited", "stopped", "detached"])
async def test_terminal_worker_cancels_gateway_service(production_start, terminal, callback):
    _, callbacks, launches = production_start
    handle = _production_handle(production_start, Clock())
    handle.start(state=_disconnected_state)
    try:
        ((daemon, _),) = launches
        inbox = daemon.inbox
        inbox.request_report()
        (timer,) = callbacks.periodic
        queued = timer._callback if callback == "periodic" else callbacks.immediate[0]._callback
        if terminal == "detached":
            handle._end_scheduling()
        else:
            setattr(inbox, terminal, True)
        issued = handle.issued
        queued()
        assert handle.issued == issued, "terminal or detached callbacks cannot report"
        assert handle._timer is None and handle._loop is None, "service detaches synchronously"
        assert callbacks.periodic == [timer], "no later timer is armed"
    finally:
        handle.stop()


async def test_runtime_detachment_rejects_queued_callbacks(production_start):
    _, callbacks, launches = production_start
    handle = _production_handle(production_start, Clock())
    handle.start(state=_disconnected_state)
    try:
        ((daemon, _),) = launches
        inbox = daemon.inbox
        inbox.request_report()
        (timer,) = callbacks.periodic
        periodic, immediate = timer._callback, callbacks.immediate[0]._callback
        handle._retire()
        handle._end_scheduling()
        issued, lost, armed = handle.issued, handle.lost_through, list(callbacks.periodic)
        immediate()
        assert handle.issued == issued, "a requested report cannot run after detachment"
        periodic()
        assert handle.issued == issued, "the periodic callback cannot report after detachment"
        assert handle._timer is None and handle._loop is None, "detachment stays in force"
        assert callbacks.periodic == armed, "no later timer is armed"
        assert not handle.stopped and handle.lost_through == lost, "detachment is not stop or loss"
        assert not (inbox.stopped or inbox.failed or inbox.exited), "the retired worker stays live"
    finally:
        handle.stop()


@pytest.mark.parametrize(
    "order", ["unbound", "pre_bind_state", "sample", "reentrant", "bound", "running", "terminal"]
)
async def test_retirement_survives_every_start_order(production_start, order):
    _, callbacks, launches = production_start
    handle = _production_handle(production_start, Clock())
    samples = []

    def sample():
        samples.append("sample")
        if order in {"sample", "reentrant"}:
            handle._retire()
        if order == "reentrant":
            handle.start(state=sample)
        return _disconnected_state()

    if order == "pre_bind_state":
        handle.gateway_changed(_disconnected_state())
    if order in {"unbound", "pre_bind_state"}:
        handle._retire()
    if order == "bound":
        arm_timer = handle._arm_timer

        def arm_then_retire():
            arm_timer()
            handle._retire()

        handle._arm_timer = arm_then_retire
    handle.start(state=sample)
    try:
        if order in {"running", "terminal"}:
            if order == "terminal":
                handle._worker.inbox.exited = True
                handle._tick()
            handle._retire()
        handle.start(state=sample)
        with pytest.raises(RuntimeError):
            handle._bind(callbacks, state=sample)
        handle.gateway_changed(replace(_disconnected_state(), connected=True, hook_current=True))
        handle.ownership_restored()
        assert handle._retired() and handle.gateway_state.connected is False
        assert not handle.gateway_state.hook_current, (
            "positive observations cannot reopen retirement"
        )
        assert len(samples) == (0 if order in {"unbound", "pre_bind_state"} else 1)
        assert len(launches) == int(order in {"running", "terminal"})
    finally:
        handle.stop()


@pytest.mark.parametrize("failure", ["timer", "worker", "thread", "failed", "exited"])
async def test_terminal_launch_cancels_the_producer_timer_immediately(
    production_start, monkeypatch, failure
):
    module, callbacks, launches = production_start
    observer = _production_handle(production_start, Clock())
    constructed = module.SignedWorker

    def reject(*args, **kwargs):
        raise RuntimeError("startup operation failed")

    def terminal_worker(*args, **kwargs):
        daemon = constructed(*args, **kwargs)
        start = daemon.start

        def terminal_start():
            start()
            setattr(daemon, failure, True)

        daemon.start = terminal_start
        return daemon

    if failure == "timer":
        callbacks.fail_rearm = True
    elif failure == "worker":
        monkeypatch.setattr(module, "SignedWorker", reject)
    elif failure == "thread":
        monkeypatch.setattr(module, "SignedWorker", worker.SignedWorker)
        monkeypatch.setattr(worker._thread, "start_new_thread", reject)
    else:
        monkeypatch.setattr(module, "SignedWorker", terminal_worker)

    try:
        with structlog.testing.capture_logs() as logs:
            observer.start(state=_disconnected_state)
        assert observer._timer is None and observer._loop is None, (
            "startup has synchronously ended periodic service before ordinary start"
        )
        if failure != "timer":
            (timer,) = callbacks.periodic
            assert timer.cancelled(), "the installed initial watchdog is cancelled"
        if failure in {"timer", "worker", "thread"}:
            assert observer._inbox.stopped and not launches
        errors = [log for log in logs if log["event"] == "discord.signed.worker_failed"]
        if failure in {"timer", "worker", "thread"}:
            assert [(error["phase"], error["err_type"]) for error in errors] == [
                ("start", "RuntimeError")
            ]
        else:
            assert not errors, "startup does not duplicate a live runner's terminal result"
    finally:
        observer.stop()


async def test_failed_launch_and_engine_start_never_delay_gateway(active, config, monkeypatch):
    handle, inbox, _, _, _, ws, parsed = active
    launch = worker._thread.start_new_thread

    def fail_launch(*args):
        raise RuntimeError("launch rejected")

    def fail_engine(*args):
        raise RuntimeError("engine rejected")

    monkeypatch.setattr(worker._thread, "start_new_thread", fail_launch)
    daemon = ObservedWorker(config, inbox, runner=Probe())
    daemon.start()
    assert (daemon.started, daemon.failed, daemon.exited) == (False, True, True), "launch failed"
    with pytest.raises(RuntimeError, match="unavailable"):
        inbox.request_report()
    await ws.received_message(FRAME)
    assert handle.lost_through == handle.issued and parsed == [2], (
        "launch failure refuses intake while its gateway parses"
    )
    daemon.stop()

    monkeypatch.setattr(worker._thread, "start_new_thread", launch)
    other = ActiveHandle(OWNER, clock=Clock(), guilds=())
    second_bot, second_ws, second_parsed = await connect(other)
    second = other.bind(asyncio.get_running_loop())
    daemon = ObservedWorker(config, second, runner=Probe(), engine_factory=fail_engine)
    try:
        daemon.start()
        await wait_thread(daemon)
        await second_ws.received_message(FRAME)
        assert (daemon.started, daemon.failed) == (True, True), "engine failure is terminal"
        assert other.lost_through == other.issued and second_parsed == [2], (
            "engine failure refuses intake while its own gateway parses"
        )
    finally:
        other.stop()
        daemon.stop()
        await wait_thread(daemon)
        await second_bot.close()


async def test_worker_requires_a_runner_and_runs_it_once(active, config, factory):
    _, inbox, _, _, _, ws, _ = active
    with pytest.raises(TypeError, match="runner"):
        ObservedWorker(config, inbox)
    await ws.received_message(FRAME)
    probe = Probe()
    daemon = ObservedWorker(config, inbox, runner=probe, engine_factory=factory)
    daemon.start()
    daemon.start()
    ObservedWorker(config, inbox, runner=probe, engine_factory=factory).start()
    await wait_thread(daemon)
    daemon.start()
    assert len(probe.calls) == 1, "start is one-shot including after exit"
    seen_config, seen_inbox, sessions = probe.calls[0]
    assert seen_config is config and seen_inbox is inbox, "runner gets the exact handoff"
    assert sessions.kw["bind"] is probe.engine, "runner gets the worker-created session factory"
    assert not daemon.failed, "probe should run successfully"
    with pytest.raises(RuntimeError, match="unavailable"):
        inbox.request_report()


async def test_worker_owns_loop_engine_and_only_one_checkout(
    active, config, factory, db_committing_engine
):
    _, inbox, _, _, _, ws, _ = active
    await ws.received_message(FRAME)
    gateway_thread = threading.get_ident()
    gateway_loop = asyncio.get_running_loop()
    activity = []

    def build(config, timeout):
        engine = factory(config, timeout)
        activity.append(("engine", threading.get_ident(), asyncio.get_running_loop()))
        event.listen(engine.sync_engine, "checkout", lambda *_: activity.append("checkout"))
        event.listen(engine.sync_engine, "checkin", lambda *_: activity.append("checkin"))
        event.listen(engine.sync_engine, "engine_disposed", lambda *_: activity.append("dispose"))
        return engine

    probe = Probe()
    async with db_committing_engine.connect() as conn:
        gateway_pid = await conn.scalar(text("select pg_backend_pid()"))
        daemon = ObservedWorker(config, inbox, runner=probe, engine_factory=build)
        daemon.start()
        await wait_thread(daemon)
        assert not daemon.failed, "worker database probe succeeded"
        assert probe.backend_pid != gateway_pid, "separate live database connections"
    assert probe.engine is not db_committing_engine, "engine has its own lifecycle"
    origin, *database = activity
    assert origin == ("engine", probe.thread, probe.loop), "engine and runner share the worker"
    assert probe.thread != gateway_thread and probe.loop is not gateway_loop, (
        "distinct thread and loop"
    )
    assert database == ["checkout", "checkin", "dispose"], "dispose follows the only checkout"
    assert probe.loop.is_closed(), "worker closes its loop"


async def test_hostname_and_blocked_resolution_do_not_hold_process_exit(
    active, config, factory, monkeypatch
):
    handle, inbox, _, _, _, ws, _ = active
    await ws.received_message(FRAME)
    config = replace(
        config, url=make_url(config.url).set(host="localhost").render_as_string(hide_password=False)
    )
    calls = []
    resolve = socket.getaddrinfo

    def observe_resolution(host, *args, **kwargs):
        calls.append((host, threading.get_ident()))
        return resolve(host, *args, **kwargs)

    def build(config, timeout):
        # Shared CI requires a schema registered by the fixture builder.
        if make_url(config.url).database == "daimon_test":
            return factory(config, timeout)
        engine = worker.worker_engine(config, HANG_S)
        require_owned_sessionmaker(engine)
        return engine

    monkeypatch.setattr(socket, "getaddrinfo", observe_resolution)
    probe = Probe(check_executor=True)
    daemon = ObservedWorker(config, inbox, runner=probe, engine_factory=build)
    daemon.start()
    await wait_thread(daemon)
    assert not daemon.failed and probe.backend_pid is not None, "hostname opens a real checkout"
    assert calls == [("localhost", probe.thread)], "hostname resolution runs on the worker"
    assert probe.executor_rejected, "the loop rejects executor submission"
    handle.stop()

    lines = await child_result(
        (
            "-m",
            "packages.adapters.discord.tests.test_signed_worker",
            "blocked-resolution",
        ),
        "gateway exited",
        startup_guard=90,
    )
    assert lines[-1:] == ["gateway exited"], (
        "the resolver barrier was reached and normal process exit did not join the daemon"
    )


async def _blocked_resolution_child():
    loop = asyncio.get_running_loop()
    entered = threading.Event()
    release = threading.Event()

    def blocked_resolver(*args, **kwargs):
        entered.set()
        release.wait()
        raise AssertionError("resolver unexpectedly released")

    socket.getaddrinfo = blocked_resolver
    handle = ActiveHandle(OWNER, clock=Clock(), guilds=(GUILD,))
    bot, ws, parsed = await connect(handle)
    inbox = handle.bind(loop)

    async def resolve(config, inbox, sessions):
        await asyncio.get_running_loop().getaddrinfo("localhost", 5432)

    # The resolver test needs an engine object but never attempts a checkout.
    daemon = ObservedWorker(
        worker.WorkerConfig(
            "postgresql+asyncpg://localhost/unused", ("fixture-key",), False, OWNER
        ),
        inbox,
        runner=resolve,
    )
    daemon.start()
    assert await asyncio.to_thread(entered.wait, HANG_S), "worker entered resolver"
    await ws.received_message(FRAME)
    handle.stop()
    daemon.stop()
    await bot.close()
    assert parsed == [2] and not daemon.exited, "gateway closed with the resolver still blocked"


@pytest.mark.parametrize("phase", ["classify", "death", "checkin"])
async def test_probe_freeze_death_and_cleanup_leave_gateway_running(phase, active, config, factory):
    handle, inbox, _, _, _, ws, parsed = active
    await ws.received_message(FRAME)
    probe = Probe(pause=phase if phase != "checkin" else None)

    def build(config, timeout):
        engine = factory(config, timeout)
        if phase == "checkin":
            event.listen(engine.sync_engine, "checkin", lambda *_: probe.pause_here())
        return engine

    daemon = ObservedWorker(config, inbox, runner=probe, engine_factory=build)
    daemon.start()
    try:
        assert await asyncio.to_thread(probe.entered.wait, HANG_S), (
            "worker reached the selected barrier"
        )
        await ws.received_message(FRAME)
        assert parsed == [2, 2], "the SDK keeps processing while the worker is blocked"
        assert not daemon.exited, "worker is still at the barrier"
    finally:
        probe.release.set()
        await wait_thread(daemon)
        handle.stop()
        daemon.stop()
    await ws.received_message(FRAME)
    assert parsed == [2, 2, 2], "the SDK still processes after worker exit"
    assert daemon.failed == (phase == "death"), "fatal worker failure is terminal"


@pytest.mark.parametrize("limit", ["entries", "bytes", "oversize"])
async def test_fifo_bounds_include_popped_and_oversize_frames(active, limit):
    handle, inbox, *_ = active
    drain(inbox)
    if limit == "oversize":
        handle.frame("x" * (16 * 1024 * 1024 - sys.getsizeof("") + 1))
        assert handle.lost_through == 3 and inbox.pop() is None, "refuse the whole oversized frame"
        return
    if limit == "entries":
        handle.frame(FRAME)
        first = inbox.pop()
        assert first is not None, "hold one popped entry"
        for _ in range(16383):
            handle.frame(FRAME)
        overflow = FRAME
    else:
        frame = "x" * (16 * 1024 * 1024 - sys.getsizeof(""))
        handle.frame(frame)
        first = inbox.pop()
        assert first is not None and first.payload is frame, (
            "exact bytes fit with original identity"
        )
        overflow = ""
    assert handle.lost_through == 0, "exact capacity is admitted"
    handle.frame(overflow)
    assert handle.lost_through == handle.issued and inbox.lost, "popped input still counts"
    inbox.released(first)


async def test_scan_reservations_bound_all_retained_bundles(active):
    _, inbox, *_ = active
    inbox.worker_at = 0.0
    tickets = [ScanTicket(n, n, tenant_of(n), offered(guild=n).allocation) for n in range(1, 6)]
    for ticket in tickets[:4]:
        assert inbox.reserve_scan(ticket), "four different tenants fit"
    first, *_, fifth = tickets
    assert not inbox.reserve_scan(fifth), "fifth simultaneous scan is refused"
    assert not inbox.reserve_scan(replace(first, n=6)), "one bundle per tenant"
    inbox.release_scan(replace(first))
    assert not inbox.reserve_scan(fifth), "an equal copy does not release the bundle"
    with inbox._mailbox_lock:
        inbox.release_scan(first)
        assert not inbox.reserve_scan(fifth), "contention leaves release pending"
    assert inbox.reserve_scan(fifth), "identity-checked retry frees exactly one slot"
    successor = replace(first, n=7)
    inbox.release_scan(fifth)
    assert inbox.reserve_scan(successor), "a new ticket can reserve the released tenant"
    inbox.release_scan(first)
    assert not inbox.reserve_scan(first), "an old ticket cannot release its successor"


async def test_take_never_waits_for_mailbox_or_reuses_a_ticket(active):
    handle, inbox, _, _, _, _, _ = active
    probe = Probe()
    probe.drain(inbox)
    inbox.worker_at = 0.0
    assert inbox.put_ready(GUILD, offered()), "offer is ready"
    with inbox._mailbox_lock:
        assert handle.take_ready_allocation(GUILD, TENANT) is None, "lock miss is ordinary-only"
    ticket = handle.take_ready_allocation(GUILD, TENANT)
    assert ticket is not None and ticket.n == 3, "take consumes one receipt and one exact offer"
    claim = inbox._claims[TENANT]
    assert claim.ticket is ticket, "the mailbox holds the exact claim"
    handle._emit_report()
    with inbox._mailbox_lock:
        probe.drain(inbox)
        assert probe.processed == 2, "a contended take keeps the applied prefix unchanged"
    assert not inbox.accept_claim(replace(claim)), "an identical copy is not the claim"
    assert inbox.put_ready(GUILD, offered(certification=2)), (
        "replacement is separate from pending claim"
    )
    assert handle.take_ready_allocation(GUILD, TENANT) is None, (
        "pending claim prevents a second take"
    )
    probe.drain(inbox)
    assert probe.processed == 4, "retry accepts the take before applying the later report"
    assert inbox.accept_claim(claim) is False, "claim cannot be reused"
    with inbox._mailbox_lock:
        inbox.clear_ready(TENANT)
    assert handle.take_ready_allocation(GUILD, TENANT) is None, (
        "deferred clear refuses the old offer"
    )
    assert inbox.put_ready(GUILD, offered(certification=3)), "install after delayed clear"
    ticket = handle.take_ready_allocation(GUILD, TENANT)
    assert ticket is not None and ticket.allocation.k == 3, (
        "delayed clear preserves succeeding offer"
    )


async def test_claim_keeps_original_sample_time_after_ready_replacement(active):
    handle, inbox, clock, _, _, _, _ = active
    clock.now = 359.0
    handle.ownership_restored()
    handle._emit_report()
    inbox.worker_at = 359.0
    Probe().drain(inbox)
    assert inbox.put_ready(GUILD, offered()), "older offer installed"
    ticket = handle.take_ready_allocation(GUILD, TENANT)
    assert ticket is not None, "older offer can still be taken at age 359"
    notice = inbox.pop()
    assert notice is not None, "numbered take was admitted"
    assert inbox.put_ready(GUILD, offered(certification=2, sampled_at=359.0)), (
        "replace unused offer"
    )
    claim = notice.payload
    assert inbox.accept_claim(claim), "accept the original handoff"
    assert claim.sampled_at == 0.0, "a replacement cannot re-age the consumed claim"
    assert ticket.allocation.k == 1, "the claim cannot acquire the succeeding certification"
    clock.now = 360.0
    for invalid_time in (0.0, 361.0):
        assert inbox.put_ready(GUILD, offered(sampled_at=invalid_time)), "exercise an invalid age"
        assert handle.take_ready_allocation(GUILD, TENANT) is None, (
            "exact expiry and negative age refuse"
        )


@pytest.mark.parametrize("failure", ["refusal", "exception", "cancel", "gap", "hook"])
async def test_failed_handoff_and_missing_number_latch_loss(active, monkeypatch, failure):
    handle, inbox, _, _, _, ws, _ = active
    probe = Probe()
    probe.drain(inbox)

    def fail(notice):
        if failure == "cancel":
            raise asyncio.CancelledError
        if failure == "exception":
            raise RuntimeError("handoff rejected")
        return failure == "gap"

    if failure == "hook":
        monkeypatch.setattr(ws, "log_receive", lambda *_: None)
        handle._emit_report()
    else:
        with monkeypatch.context() as patch:
            patch.setattr(inbox, "offer", fail)
            await ws.received_message(FRAME)
        if failure == "gap":
            handle._emit_report()
    probe.drain(inbox)
    assert inbox.lost, "the worker permanently refuses observation after continuity loss"
    assert probe.processed == 2, "loss cannot advance the acknowledged prefix"
    handle._emit_report()
    assert not inbox.put_ready(GUILD, offered()), "later service cannot repair loss"
    with pytest.raises(RuntimeError, match="unavailable"):
        inbox.request_report()


async def test_head_ahead_of_enqueue_cannot_confirm(active, monkeypatch):
    handle, inbox, _, _, _, _, _ = active
    probe = Probe()
    probe.drain(inbox)
    offer = inbox.offer

    def observe_before_append(notice):
        probe.drain(inbox)
        assert inbox.head().issued == 3 and not probe.prefix_complete(inbox), "issued ahead of FIFO"
        return offer(notice)

    monkeypatch.setattr(inbox, "offer", observe_before_append)
    handle.frame(FRAME)
    probe.drain(inbox)
    assert probe.prefix_complete(inbox) and probe.processed == 3, "application closes the prefix"


@pytest.mark.parametrize(
    ("failure", "failed_request", "retry", "coalesced", "applied"),
    [("wake", 1, 2, 3, 3), ("rearm", 0, 1, 2, 5)],
)
async def test_post_clock_report_is_numbered_and_fresh(
    active, failure, failed_request, retry, coalesced, applied
):
    handle, inbox, _, callbacks, *_ = active
    probe = Probe()
    probe.drain(inbox)
    inbox.worker_at = 0.0
    assert inbox.put_ready(GUILD, offered()), "the allocation is ready before the failure"
    scan = ScanTicket(1, GUILD, TENANT, offered().allocation)

    def assert_transfers_refused():
        assert handle.take_ready_allocation(GUILD, TENANT) is None, "take requires fresh service"
        assert not inbox.reserve_scan(scan), "reservation requires fresh service"

    if failure == "wake":
        callbacks.fail_wake = True
        with pytest.raises(RuntimeError, match="wake rejected"):
            inbox.request_report()
        callbacks.fail_wake = False
        assert not probe.report_received(inbox, 1), (
            "empty FIFO does not acknowledge the failed wake"
        )
        handle._emit_report()
        probe.drain(inbox)
        assert probe.report_received(inbox, failed_request), "the failed request echo was applied"
        assert_transfers_refused()
    else:
        callbacks.fail_rearm = True
        callbacks.periodic.pop().cancel()
        with pytest.raises(RuntimeError, match="rearm rejected"):
            handle._tick()
        probe.drain(inbox)
    assert inbox.requested_report == failed_request, "scheduling failure preserves the request"
    assert_transfers_refused()
    assert (inbox.request_report(), inbox.request_report()) == (retry, coalesced), (
        "requests increase"
    )
    assert len(callbacks.immediate) == 1, "multiple requests coalesce"
    assert_transfers_refused()
    callbacks.service()
    assert_transfers_refused()
    probe.drain(inbox)
    assert probe.processed == applied + (failure == "wake") and probe.report_received(
        inbox, coalesced
    ), "current echo applied"
    assert handle.take_ready_allocation(GUILD, TENANT) is not None, "applied service reopens takes"
    assert inbox.reserve_scan(scan), "applied service reopens reservations"
    assert len(callbacks.periodic) == (1 if failure == "wake" else 0), (
        "immediate service never rearms periodic service"
    )
    handle.stop()
    assert all(timer.cancelled() for timer in callbacks.periodic), "stop cancels the periodic timer"
    assert handle.lost_through == 0, "a non-full inbox admits the numbered stop"
    assert drain(inbox)[-1].kind == "stop", "the numbered stop is available to the consumer"
    with pytest.raises(RuntimeError, match="unavailable"):
        inbox.request_report()


async def test_service_request_racing_callback_entry_gets_a_later_report(active):
    handle, inbox, clock, callbacks, *_ = active
    drain(inbox)
    assert inbox.request_report() == 1, "request one starts the immediate callback"

    def request_during_clock():
        clock.on_read = None
        assert inbox.request_report() == 2, "new request arrives while first callback runs"

    clock.on_read = request_during_clock
    callbacks.service()
    earlier = drain(inbox)
    assert [notice.payload.request for notice in earlier] == [1], "capture once at service entry"
    assert len(callbacks.immediate) == 1, "the later request has a separate callback"
    callbacks.service()
    assert [notice.payload.request for notice in drain(inbox)] == [2], (
        "the new request gets its echo"
    )

    timer = callbacks.periodic.pop()
    timer._run()
    assert len(callbacks.periodic) == 1 and not callbacks.immediate, (
        "periodic tick rearms one timer"
    )
    assert [notice.payload.request for notice in drain(inbox)] == [2], "periodic service also emits"


@pytest.mark.parametrize("history", ["restored", "failed", "untracked"])
async def test_counting_handle_binding_preserves_verified_owner_and_prefix(history):
    handle = ActiveHandle(OWNER, clock=Clock(), guilds=(GUILD,))
    if history == "untracked":
        plain = SignedObservationHandle()
        plain.ownership_restored()
        handle.issued = plain.issued
    else:
        handle.ownership_restored()
        if history == "failed":
            handle.ownership_probe_failed()
    prefix = handle.issued
    inbox = handle.bind(asyncio.get_running_loop())
    try:
        (report,) = drain(inbox)
        assert (inbox.base_issued, report.n) == (prefix, prefix + 1), "binding continues numbering"
        assert report.payload.verified_owner_key == (OWNER if history == "restored" else None), (
            "only actual verified history carries"
        )
        assert report.payload.writers[TENANT].mirror_active == 0, "known quiet tenant is reported"
        with pytest.raises(TypeError):
            report.payload.writers[TENANT] = None
    finally:
        handle.stop()


@pytest.mark.parametrize("transfer", ["take", "reservation"])
async def test_zero_is_a_valid_initialized_service_clock(active, transfer):
    handle, inbox, clock, _, _, _, _ = active
    unserviced = ActiveHandle(OWNER, clock=Clock(), guilds=())
    assert unserviced.head().gateway_at is None, "uninitialized gateway service has no timestamp"
    assert inbox.head().gateway_at == 0.0, "zero is a valid gateway baseline"
    probe = Probe()
    probe.drain(inbox)
    assert inbox.put_ready(GUILD, offered()), "offer installed"
    assert handle.take_ready_allocation(GUILD, TENANT) is None, "worker has not serviced yet"
    clock.now = 5.0
    inbox.worker_at = 5.0
    assert handle.take_ready_allocation(GUILD, TENANT) is None, (
        "gateway age alone reaches its limit"
    )
    handle._emit_report()
    assert inbox.head().gateway_at == 5.0, "the baseline has advanced before application"
    ticket = ScanTicket(1, GUILD, TENANT, offered().allocation)
    if transfer == "take":
        assert inbox.take(GUILD, TENANT, 3, 5.0) is None, "take requires applied fresh service"
    else:
        assert not inbox.reserve_scan(ticket), "retention requires applied fresh service"
    probe.drain(inbox)
    inbox.worker_at = 0.0
    assert handle.take_ready_allocation(GUILD, TENANT) is None, "worker age alone reaches its limit"
    inbox.worker_at = 5.0
    if transfer == "take":
        assert handle.take_ready_allocation(GUILD, TENANT) is not None, (
            "applied service allows a take"
        )
    else:
        assert inbox.reserve_scan(ticket), "applied service allows a reservation"
        inbox.release_scan(ticket)
    drain(inbox)
    for now in (float("nan"), 4.0, 10.0):
        clock.now = now
        handle._emit_report()
        messages = drain(inbox)
        assert messages[0].kind == "invalidate", "invalid reading or expired gap ends the interval"
        assert [message.kind for message in messages] == (
            ["invalidate", "report"] if now == 10.0 else ["invalidate"]
        ), "only a valid new reading can be reported"


@pytest.mark.parametrize("phase", ["runner", "disposal"])
async def test_stop_wins_with_full_inbox_and_stalled_cleanup(
    active, config, factory, monkeypatch, phase
):
    handle, inbox, _, _, bot, ws, parsed = active
    monkeypatch.setattr(worker, "SIGNED_PENDING", 2)
    probe = Probe(pause="classify" if phase == "runner" else None)
    assert inbox.put_ready(GUILD, offered()), "a ready allocation survives until the barrier"

    def build(config, timeout):
        engine = factory(config, timeout)
        if phase == "disposal":
            event.listen(engine.sync_engine, "engine_disposed", lambda *_: probe.pause_here())
        return engine

    await ws.received_message(FRAME)
    daemon = ObservedWorker(config, inbox, runner=probe, engine_factory=build)
    daemon.start()
    try:
        assert await asyncio.to_thread(probe.entered.wait, HANG_S), (
            "worker reached the selected barrier"
        )
        if phase == "disposal":
            assert inbox.stopped and not inbox.failed and handle.lost_through == 0
            attempts = []
            report = handle._report

            def observe_report(request):
                attempts.append(request)
                return report(request)

            monkeypatch.setattr(handle, "_report", observe_report)
            callbacks = active[3]
            (timer,) = callbacks.periodic
            timer._callback()
            assert attempts == [], "a stopped inbox cannot attempt periodic reporting"
            assert handle._loop is None and handle._timer is None
            assert callbacks.periodic == [timer]
            assert not handle.stopped and not daemon.exited, (
                "cleanup has begun before explicit stop"
            )
            assert handle.take_ready_allocation(GUILD, TENANT) is None, (
                "disposal refuses a ready allocation"
            )
            ticket = ScanTicket(1, GUILD, TENANT, offered().allocation)
            assert not inbox.reserve_scan(ticket), "disposal refuses a scan reservation"
        await ws.received_message(FRAME)
        if phase == "runner":
            assert handle.lost_through == 0 and handle.issued == 4, (
                "a paused runner can reach exact capacity"
            )
        else:
            assert handle.lost_through == 4, "disposal refuses a frame before explicit stop"
        handle.stop()
        assert handle.lost_through == handle.issued, (
            "a full or closed inbox refuses the numbered stop"
        )
        daemon.stop()
        assert inbox.stopped and not daemon.exited, "independent stop does not join cleanup"
        assert not inbox.put_ready(GUILD, offered()), "stop forbids new positive transfers"
        await ws.received_message(FRAME)
        await bot.close()
        assert parsed == [2, 2, 2], "gateway parsed and closed while the daemon was paused"
    finally:
        probe.release.set()
        await wait_thread(daemon)


async def test_worker_logs_contain_only_closed_fields(active, config, factory, monkeypatch):
    _, inbox, _, _, _, ws, _ = active
    await ws.received_message(FRAME)
    records = []

    class Logger:
        def error(self, event, **fields):
            records.append((event, fields))

        def info(self, event, **fields):
            records.append((event, fields))

    monkeypatch.setattr(worker, "_log", Logger())
    probe = Probe(pause="death")
    probe.release.set()
    daemon = ObservedWorker(
        replace(config, crypto_keys=("secret-fixture-key",)),
        inbox,
        runner=probe,
        engine_factory=factory,
    )
    daemon.start()
    await wait_thread(daemon)
    assert daemon.failed, "failure was captured"
    assert records == [
        ("discord.signed.started", {}),
        ("discord.signed.worker_failed", {"phase": "service", "err_type": "ProbeDeath"}),
    ], "only closed fields survive a failure with a secret message"
    assert "secret-fixture-key" not in repr(daemon.config), "config suppresses credentials"


@pytest.mark.parametrize(
    "handoff", ["success", "false", "raise", "cancel", "duplicate", "mismatch", "missing"]
)
async def test_publication_transfers_only_the_exact_reserved_scan(active, monkeypatch, handoff):
    handle, inbox, _, _, _, _, _ = active
    drain(inbox)
    inbox.worker_at = 0.0
    assert inbox.put_ready(GUILD, offered()), "transfer starts with a ready offer"
    ticket = handle.take_ready_allocation(GUILD, TENANT)
    assert ticket is not None, "reader receives an exact ticket"
    callback = handle.on_parsed(ticket)
    snapshot = GuildSnapshot(str(GUILD), "2", {}, (), (), 0)
    parsed = ParsedScan(str(GUILD), {}, [], [], [], snapshot, SAMPLED)
    if handoff != "missing":
        callback(parsed)
    if handoff == "duplicate":
        callback(parsed)
    if handoff == "mismatch":
        snapshot = replace(snapshot)
    offer = inbox.offer

    def publish(notice):
        if notice.kind == "published":
            if handoff == "raise":
                raise RuntimeError("publication rejected")
            if handoff == "cancel":
                raise asyncio.CancelledError
            if handoff == "false":
                return False
        return offer(notice)

    with monkeypatch.context() as patch:
        patch.setattr(inbox, "offer", publish)
        rooms = {}
        handle.published(TENANT, ticket, 8, True, ROLES, rooms, snapshot)
    notices = drain(inbox)
    if handoff != "missing":
        assert notices[1].payload is ticket, "parsed notice carries ticket metadata only"
    successor = replace(ticket, n=99)
    if handoff == "success":
        publication = notices[-1].payload
        assert (
            publication.ticket is ticket
            and publication.parsed is parsed
            and publication.rooms is rooms
        ), "publication transfers the original reserved bundle"
        assert not inbox.reserve_scan(successor), "worker owns reservation after admission"
        inbox.release_scan(ticket)
    elif handoff in {"duplicate", "mismatch", "missing"}:
        expected = (
            ["take", "abandon", "published"]
            if handoff == "missing"
            else ["take", "parsed", "abandon", "published"]
        )
        assert [notice.kind for notice in notices] == expected, (
            "ordinary success supersedes after abandoning unusable signed inputs"
        )
        publication = notices[-1].payload
        assert (
            publication.generation,
            publication.ticket,
            publication.parsed,
            publication.rooms,
        ) == (8, None, None, None), "ordinary-only publication preserves its generation"
    else:
        assert handle.lost_through == handle.issued, "failed publication handoff records loss"
        assert [notice.kind for notice in notices] == ["take", "parsed"], (
            "no publication transferred"
        )
        assert inbox._reservations.get(TENANT) is None, (
            "failed handoff releases the reserved bundle"
        )


@pytest.mark.parametrize(
    "generation,tenant", [(0, TENANT), (8, tenant_of(2))], ids=["generation", "tenant"]
)
async def test_invalid_ordinary_publication_loses_receipt_before_offer(
    active, monkeypatch, generation, tenant
):
    handle, inbox, *_ = active
    drain(inbox)
    previous = handle.issued
    snapshot = GuildSnapshot(str(GUILD), "2", {}, (), (), 0)
    attempted = []
    offer = inbox.offer

    def record(notice):
        attempted.append(notice.kind)
        return offer(notice)

    monkeypatch.setattr(inbox, "offer", record)
    handle.published(tenant, None, generation, True, ROLES, {}, snapshot)
    assert handle.lost_through == previous + 1, "invalid replacement is loss even without a ticket"
    assert attempted == [], "invalid identity cannot reach the inbox"
    assert drain(inbox) == [], "an invalid publication never reaches the worker"


@pytest.mark.parametrize(
    "changed,relevant",
    [
        ({"socket_epoch": 2}, True),
        ({"bot_user_id": "2"}, True),
        ({"connected": False}, True),
        ({"leased": False}, True),
        ({"hook_current": False}, True),
        ({"members_intent": False}, True),
        ({"allowed_available": frozenset()}, True),
        ({"allowed_available": frozenset({GUILD, 2})}, False),
    ],
)
async def test_take_resamples_only_the_affected_interval(active, monkeypatch, changed, relevant):
    handle, inbox, *_ = active
    Probe().drain(inbox)
    inbox.worker_at = 0.0
    assert inbox.put_ready(GUILD, offered()), "an eligible allocation is already available"
    state = replace(handle.gateway_state, **changed)
    monkeypatch.setattr(handle, "_sample_state", lambda: state, raising=False)
    ticket = handle.take_ready_allocation(GUILD, TENANT)
    assert (ticket is None) is relevant, "only this guild's changed interval refuses a take"
    assert [notice.kind for notice in drain(inbox)] == (
        ["gateway_changed", "report"] if relevant else ["gateway_changed", "report", "take"]
    ), "the state change and complete report precede the claim"


@pytest.mark.parametrize("history", ["remove_unrelated", "cross_during_report"])
async def test_take_checks_the_state_after_the_change_report(active, monkeypatch, history):
    handle, inbox, *_ = active
    original = handle.gateway_state
    expanded = replace(original, allowed_available=frozenset({GUILD, 2}))
    if history == "remove_unrelated":
        handle.gateway_changed(expanded)
    Probe().drain(inbox)
    inbox.worker_at = 0.0
    assert inbox.put_ready(GUILD, offered())
    samples = []

    def state():
        samples.append(1)
        if history == "remove_unrelated":
            return original
        if len(samples) == 1:
            return expanded
        return replace(expanded, bot_user_id="2")

    monkeypatch.setattr(handle, "_sample_state", state)
    ticket = handle.take_ready_allocation(GUILD, TENANT)
    notices = drain(inbox)
    if history == "remove_unrelated":
        assert ticket is not None
        assert [n.kind for n in notices] == ["gateway_changed", "report", "take"]
        handle.abandon(ticket)
    else:
        assert len(samples) >= 2
        assert ticket is None and TENANT not in inbox._claims, (
            "a second relevant transition prevents the claim"
        )
        assert [n.kind for n in notices] == ["gateway_changed", "gateway_changed", "report"]


@pytest.mark.parametrize(
    "binding", [{"owner_key": 33}, {"bot_user_id": "33"}, {"socket_epoch": 33}]
)
async def test_take_refuses_mismatched_owner_bot_or_socket(active, binding):
    handle, inbox, _, _, _, _, _ = active
    drain(inbox)
    inbox.worker_at = 0.0
    assert inbox.put_ready(GUILD, offered(**binding)), "worker offered another binding"
    assert handle.take_ready_allocation(GUILD, TENANT) is None, "old binding cannot yield a ticket"
    notices = drain(inbox)
    if "socket_epoch" in binding:
        assert notices == [], "mismatched socket is refused before a numbered claim"
    else:
        (claim,) = [notice.payload for notice in notices]
        assert inbox.accept_claim(claim), "mismatched owner or bot still transfers a numbered claim"
        assert not inbox.accept_claim(claim), "the refused claim is consumed once"
    assert handle.take_ready_allocation(GUILD, TENANT) is None, "mismatched offer cannot be reused"


if __name__ == "__main__" and sys.argv[1:] == ["blocked-resolution"]:
    asyncio.run(_blocked_resolution_child())
    print("gateway exited", flush=True)
