"""Standalone root-image probe, run in CI without Azure credentials."""

import asyncio
import hashlib
import os
import signal
import subprocess
import sys
import threading
import time
from contextlib import suppress
from pathlib import Path
from unittest.mock import patch

from daimon_harness.errors import ToolErrorResult
from daimon_harness.isolation import validate_session_mode
from daimon_harness.journal import ConflictError, Journal
from daimon_harness.runtime import TurnContext, discard_event
from daimon_harness.service import create_app
from mux.drivers.selfhosted.wire import InlineSkill, TurnRequest

# Allocate real namespace PIDs in a separate, single-threaded interpreter.
PID_BURN_PROGRAM = """
import os
workers = []
for _ in range(8):
    worker = os.fork()
    if worker == 0:
        for _ in range(32_000):
            child = os.fork()
            if child == 0:
                os._exit(0)
            _, status = os.waitpid(child, 0)
            if status:
                os._exit(1)
        os._exit(0)
    workers.append(worker)
for worker in workers:
    assert os.waitpid(worker, 0)[1] == 0, "PID burn worker failed"
print("pid_burn_verified allocated=256008", flush=True)

"""


async def checkpoint_probe(home: Path) -> None:
    """Exercise publication with the real service caps and tool-owned workspace."""
    from daimon_harness.checkpoints import Checkpoints

    class Blobs:
        def __init__(self):
            self.data = {}

        def list(self, prefix):
            return [name for name in self.data if name.startswith(prefix)]

        def upload(self, name, source):
            self.data[name] = source.read()

        def download(self, name, target):
            target.write(self.data[name])

        def delete(self, name):
            del self.data[name]

        def close(self):
            pass

    assert os.geteuid() == 10000
    status = Path("/proc/self/status").read_text()
    assert "CapEff:\t00000000000000e1" in status, status
    blobs = Blobs()
    checkpoints = Checkpoints(blobs)
    old = Journal(home / "checkpoint-old")
    request = TurnRequest(
        session_id="probe",
        turn_id="probe",
        idempotency_key="probe",
        model="gpt-6-luna",
        instructions="",
        input=[],
        mcp_servers=[],
        skills=[],
        limits={"max_tool_calls": 1, "deadline_s": 10},
    )
    old.bind_session("probe")
    old.claim(request)
    sandbox, uid = old.sandbox("probe")
    context = TurnContext(
        request, sandbox, discard_event, tool_uid=uid, state_dir=old.session("probe")
    )
    await context.bash(
        "printf persisted > result; printf '#!/bin/sh\\necho executable\\n' > run; chmod 7700 run; python -m venv .venv; mkfifo pipe; touch unreadable; chmod 000 unreadable"
    )
    assert "home =" in context.read(".venv/pyvenv.cfg")
    old.append(request, "turn_ended", {"outcome": "completed"})
    # Block the exporter on its stdout pipe after it has read workspace data.
    # Then run a real tool command and its UID-wide cleanup concurrently.
    assert (
        await context.bash(
            "python -c 'from pathlib import Path; "
            'Path("overlap.bin").write_bytes(bytes(range(256)) * 1024)' + "'"
        )
        == "exit_code=0\n"
    )
    snapshot = checkpoints.capture(old, "probe")
    ready, release = threading.Event(), threading.Event()
    exporter_pids = []
    original_run = subprocess.run

    def overlapping_export(command, **kwargs):
        if "checkpoint_archive.py" not in str(command):
            return original_run(command, **kwargs)
        destination = kwargs.pop("stdout")
        kwargs.pop("check")
        timeout = kwargs.pop("timeout")
        with subprocess.Popen(command, stdout=subprocess.PIPE, bufsize=0, **kwargs) as process:
            exporter_pids.append(process.pid)
            assert process.stdout is not None
            prefix = process.stdout.read(512)
            assert prefix, "exporter did not produce workspace bytes"
            process.send_signal(signal.SIGSTOP)
            ready.set()
            try:
                assert release.wait(15), "overlap cleanup never completed"
            finally:
                with suppress(ProcessLookupError):
                    process.send_signal(signal.SIGCONT)
            remaining, errors = process.communicate(timeout=timeout)
            assert process.returncode == 0, "exporter killed by tool cleanup (checkpoint data loss)"
            destination.write(prefix + remaining)
            return subprocess.CompletedProcess(command, process.returncode, stderr=errors)

    with patch("subprocess.run", overlapping_export):
        export = asyncio.create_task(asyncio.to_thread(checkpoints.upload, snapshot))
        try:
            assert await asyncio.to_thread(ready.wait, 10), "export did not overlap cleanup"
            output = await context.bash(
                f"if kill -TERM {exporter_pids[0]} 2>/dev/null; then echo exporter-signalable; "
                "else echo exporter-protected; fi"
            )
        finally:
            release.set()
            report = await export
        assert "exporter-protected" in output, "tool can signal checkpoint exporter"
    print("checkpoint_export_overlap_verified", flush=True)
    assert report["degraded"] is True
    assert report["skipped_count"] >= 3, report
    # A normal venv and special entries must not prevent later snapshots.
    # I3 keeps the completed turn immutable; the next snapshot belongs to a
    # separately claimed turn in the same session.
    second = request.model_copy(
        update={"turn_id": "probe-second", "idempotency_key": "probe-second"}
    )
    assert old.claim(second)
    old.append(second, "status_running", {})
    checkpoints.save(old, "probe")
    old.close()
    fresh = Journal(home / "checkpoint-new")
    restored = checkpoints.restore(fresh, "probe")
    sandbox, uid = restored.sandbox("probe")
    context = TurnContext(
        request, sandbox, discard_event, tool_uid=uid, state_dir=restored.session("probe")
    )
    assert await context.bash("cat result; ./run") == "exit_code=0\npersistedexecutable\n"
    expected = hashlib.sha256(bytes(range(256)) * 1024).hexdigest()
    assert await context.bash("sha256sum overlap.bin") == f"exit_code=0\n{expected}  overlap.bin\n"
    modes = await context.bash("stat -c '%a' run result; test ! -e pipe && echo skipped")
    assert modes == "exit_code=0\n700\n600\nskipped\n", modes
    events = restored.events("probe")
    assert events[-1].type == "status_running" and events[-1].turn_id == second.turn_id
    assert restored.ended(request.turn_id) and not restored.ended(second.turn_id)
    assert [event.type for event in events if event.turn_id == request.turn_id] == ["turn_ended"]
    assert restored.find(second.turn_id) == second
    assert (sandbox / "work").stat().st_uid == uid
    restored.close()
    print(f"checkpoint_restore_verified service_uid={os.geteuid()} workspace_uid={uid}", flush=True)


async def uid_lease_probe(home: Path, mode: str) -> None:
    import threading
    from contextlib import suppress

    from daimon_harness import runtime
    from daimon_harness.errors import HarnessError
    from daimon_harness.service import Supervisor

    entered, thread_release = threading.Event(), threading.Event()
    owner_release, owner_started = asyncio.Event(), asyncio.Event()
    original_stop = TurnContext._stop_processes
    original_wait = runtime.VERIFY_WAIT_TIMEOUT
    signals = []

    def held(context):
        signals.append(context.request.turn_id)
        if len(signals) == 1:
            entered.set()
            assert thread_release.wait(10)
        original_stop(context)

    class Model:
        async def run(self, context, history):
            await context.emit(
                "usage",
                {
                    "request_id": context.request.turn_id,
                    "model": "gpt-6-luna",
                    "input_tokens": 1,
                    "cached_input_tokens": 0,
                    "output_tokens": 1,
                    "reasoning_tokens": 0,
                },
            )
            if context.request.turn_id == "lease-one":
                owner_started.set()
                while not owner_release.is_set():
                    with suppress(asyncio.CancelledError):
                        await owner_release.wait()
            else:
                result = await context.tool(
                    "survive", "bash", {}, lambda: context.bash("sleep 0.2; echo survived")
                )
                assert "exit_code=0" in result and "survived" in result, (
                    "old cleanup killed next turn"
                )
            return []

    isolated = Supervisor(home / "lease-probe", Model(), mode)
    request = TurnRequest(
        session_id="lease",
        turn_id="lease-one",
        idempotency_key="lease-one",
        model="gpt-6-luna",
        instructions="",
        input=[],
        mcp_servers=[],
        skills=[],
        limits={"deadline_s": 60, "max_tool_calls": 10},
    )
    TurnContext._stop_processes = held
    try:
        await isolated.submit(request)
        await owner_started.wait()
        runtime.VERIFY_WAIT_TIMEOUT = 0.05
        old = asyncio.create_task(isolated.contexts[request.turn_id].verify_processes())
        assert await asyncio.to_thread(entered.wait, 2)
        try:
            await old
            raise AssertionError("held verifier did not time out")
        except TimeoutError:
            pass
        runtime.VERIFY_WAIT_TIMEOUT = original_wait
        owner = isolated.tasks[request.turn_id]
        owner.cancel()
        done, _ = await asyncio.wait({owner}, timeout=0.05)
        assert not done
        isolated.start_cleanup(request.turn_id)  # Same timeout transition as /cancel.
        owner_release.set()
        await asyncio.sleep(0)
        second = request.model_copy(
            update={"turn_id": "lease-two", "idempotency_key": "lease-two"}, deep=True
        )
        try:
            await isolated.submit(second)
            raise AssertionError("admitted next turn with old verifier live")
        except HarnessError as exc:
            assert exc.kind == "workers_active"
        thread_release.set()
        await owner
        await isolated.cleanups[request.turn_id]
        await isolated.submit(second)
        await isolated.tasks[second.turn_id]
        assert await isolated.io(isolated.journal.terminal_outcome, second.turn_id) == "completed"
        print("uid_lease_next_turn_survives_verified", flush=True)
    finally:
        thread_release.set()
        owner_release.set()
        TurnContext._stop_processes = original_stop
        runtime.VERIFY_WAIT_TIMEOUT = original_wait
        await isolated.close()


async def main() -> None:
    assert os.geteuid() == 0
    home = Path(os.environ.get("HARNESS_PROBE_HOME", "/home/harness"))
    secret = "synthetic-runtime-secret"
    os.environ["HARNESS_TOKEN"] = secret
    os.environ["AZURE_OPENAI_API_KEY"] = secret
    projected = Path("/var/run/secrets/azure/tokens/azure-identity-token")
    projected.parent.mkdir(parents=True, exist_ok=True)
    projected.write_text("synthetic-projected-identity-token")
    projected.chmod(0o644)
    try:
        try:
            create_app(home=home)
            raise AssertionError("accepted a mounted workload identity token")
        except RuntimeError as exc:
            assert "workload identity" in str(exc), str(exc)
        assert os.geteuid() == 0, "credential refusal must precede UID drop and tool startup"
    finally:
        projected.unlink()
    operator_file = Path("/run/secrets/operator-credential")
    operator_file.parent.mkdir(parents=True, exist_ok=True)
    operator_file.write_text("synthetic-unreferenced-secret")
    operator_file.chmod(0o644)
    try:
        try:
            create_app(home=home)
            raise AssertionError("accepted a tool-readable unreferenced secret file")
        except RuntimeError as exc:
            assert "not be readable" in str(exc), str(exc)
        assert os.geteuid() == 0
    finally:
        operator_file.unlink()
    if os.environ.get("HARNESS_SESSION_MODE") == "multi":
        for scratch in (Path("/var/tmp"), Path("/dev/shm")):
            scratch.chmod(0o1777)
            try:
                validate_session_mode()
                raise AssertionError(f"accepted writable {scratch}")
            except RuntimeError as exc:
                assert str(scratch) in str(exc), str(exc)
            finally:
                scratch.chmod(0o755)
    orphan = subprocess.Popen(
        [sys.executable, "-c", "import time; time.sleep(120)"],
        user=10001,
        group=10001,
        extra_groups=[],
        env={},
        stdin=subprocess.DEVNULL,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    app = create_app(home=home)
    lifecycle = app.router.lifespan_context(app)
    await lifecycle.__aenter__()
    assert await asyncio.to_thread(orphan.wait, timeout=2) == -signal.SIGKILL
    print("startup_orphan_sweep_verified", flush=True)
    mode = app.state.supervisor.session_mode
    assert os.geteuid() == 10000
    journal: Journal = app.state.supervisor.journal
    contexts: list[TurnContext] = []
    for name in ("first", "second") if mode == "multi" else ("first",):
        sandbox, uid = journal.sandbox(name)
        request = TurnRequest(
            session_id=name,
            turn_id=name,
            idempotency_key=name,
            model="gpt-6-luna",
            instructions="",
            input=[],
            mcp_servers=[],
            skills=[InlineSkill(name="sample", files={"SKILL.md": "readable skill"})],
            limits={"max_tool_calls": 1, "deadline_s": 5},
        )
        context = TurnContext(
            request, sandbox, discard_event, tool_uid=uid, state_dir=journal.session(name)
        )
        await context.skills()
        context.write("file.txt", name)
        contexts.append(context)
    await uid_lease_probe(home, mode)
    first = contexts[0]
    # Real service/tool UID regression: the same UID's verifiers must never
    # overlap, including cleanup initiated by independent tool workers.
    original_run = subprocess.run

    def held_verifier(command, **kwargs):
        if len(command) == 4 and str(command[2]).endswith("/kill_uid.py"):
            # Hold AFTER UID drop: without serialization both protected helpers
            # coexist as the tool's real UID and kill(-1) kills the other helper.
            program = (
                "import runpy,sys,time; n=runpy.run_path(sys.argv[1]); "
                "n['isolate_verifier'](int(sys.argv[2])); time.sleep(0.1); "
                "sys.exit(n['kill_uid']())"
            )
            command = [command[0], "-I", "-c", program, command[2], command[3]]
        return original_run(command, **kwargs)

    subprocess.run = held_verifier
    try:
        for _ in range(20):
            pair = await asyncio.gather(first.bash("true"), first.bash("true"))
            assert all("exit_code=0" in result for result in pair), "paired cleanup failed"
    finally:
        subprocess.run = original_run
    print("paired_cleanup_20_pairs_verified", flush=True)
    if mode == "multi":
        # Use the service regression with production UID switching and procfs.
        # Only inject the adapter: retain the real TurnContext cleanup path.
        from daimon_harness import service
        from daimon_harness.service import Supervisor

        class ProbeAdapter:
            async def run(self, context, history):
                if context.request.session_id == "wedged":
                    await context.tool("busy", "bash", {}, lambda: context.bash("sleep 120"))
                await context.emit(
                    "usage",
                    {
                        "request_id": context.request.turn_id,
                        "model": "gpt-6-luna",
                        "input_tokens": 1,
                        "output_tokens": 1,
                        "cached_input_tokens": 0,
                        "reasoning_tokens": 0,
                    },
                )
                return []

        old_timeout, old_delay = service.CLEANUP_TIMEOUT, service.CLEANUP_RETRY_DELAY
        service.CLEANUP_TIMEOUT, service.CLEANUP_RETRY_DELAY = 0.05, 0.01
        isolated = Supervisor(home / "isolation-probe", ProbeAdapter(), "multi")
        blocked = asyncio.Event()
        original_stop = TurnContext.stop_workers

        async def blocked_stop(context):
            if context.request.session_id == "wedged" and not blocked.is_set():
                raise TimeoutError("injected persistent verifier failure")
            await original_stop(context)

        TurnContext.stop_workers = blocked_stop
        try:
            request = first.request.model_copy(
                update={"session_id": "wedged", "turn_id": "wedged", "idempotency_key": "wedged"},
                deep=True,
            )
            request.limits.deadline_s = 0.1
            await isolated.submit(request)
            async with asyncio.timeout(5):
                while "wedged" not in isolated.sealed_sessions:
                    await asyncio.sleep(0.01)
            assert not isolated.unhealthy, "multi mode killed unrelated sessions"
            service.CLEANUP_TIMEOUT = old_timeout
            await asyncio.gather(isolated.tasks["wedged"], return_exceptions=True)
            other = request.model_copy(
                update={
                    "session_id": "serving",
                    "turn_id": "serving",
                    "idempotency_key": "serving",
                },
                deep=True,
            )
            other.limits.deadline_s = 5
            await isolated.submit(other)
            await isolated.tasks["serving"]
            assert await isolated.io(isolated.journal.terminal_outcome, "serving") == "completed"
            print("multi_mode_isolation_verified", flush=True)
        finally:
            blocked.set()
            TurnContext.stop_workers = original_stop
            service.CLEANUP_TIMEOUT, service.CLEANUP_RETRY_DELAY = old_timeout, old_delay
            await isolated.cleanups["wedged"]
            assert "wedged" not in isolated.contexts
            assert await isolated.io(isolated.journal.terminal_outcome, "wedged") == "errored"
            print("sealed_multi_reclamation_verified", flush=True)
            await isolated.close()

    if os.environ.get("HARNESS_PROBE_PID_BURN") == "1":
        await asyncio.to_thread(
            subprocess.run,
            [sys.executable, "-c", PID_BURN_PROGRAM],
            env={},
            check=True,
            timeout=600,
        )
        assert await first.bash("echo after-pid-burn") == "exit_code=0\nafter-pid-burn\n"
        first.stop_processes()
        print("pid_burn_tool_cleanup_verified", flush=True)
    assert await first.async_file_operation("write", "async.txt", content="one two") == "written"
    assert await first.async_file_operation("edit", "async.txt", old="two", new="three") == "edited"
    assert await first.async_file_operation("read", "async.txt") == "one three"
    assert not first.process_groups
    if mode == "single":
        # Exercise the production supervisor, including a binding surviving restart.
        journal.bind_session("first")
        other = first.request.model_copy(update={"session_id": "second"})
        try:
            await app.state.supervisor.submit(other)
            raise AssertionError("single mode accepted a second session")
        except ConflictError as exc:
            assert str(exc) == "session_bound"
        foreign_check = ""
    else:
        second = contexts[1]
        foreign_check = f"cat {second.work}/file.txt 2>/dev/null; "
    output = await first.bash(
        f"env; cat /proc/{os.getpid()}/environ 2>/dev/null; "
        f"cat /proc/{os.getpid()}/cmdline 2>/dev/null; "
        f"{foreign_check}"
        f"test -r {journal.root}/turns.sqlite3 && echo journal-readable; "
        f"test -w {journal.root} && echo journal-writable; "
        f"test -w {first.home}/skills && echo skills-writable; "
        f"cat {first.home}/skills/sample/SKILL.md; id -u; "
        "awk '/CapEff/{print $2}' /proc/self/status"
    )
    assert secret not in output, output
    assert "second" not in output, output
    assert "journal-readable" not in output, output
    assert "journal-writable" not in output, output
    assert "skills-writable" not in output, output
    assert "readable skill" in output, output
    assert "10001" in output, output
    assert "0000000000000000" in output, output
    assert await first.bash("cat file.txt") == "exit_code=0\nfirst"
    temporary = await first.bash('printf private-tmp > "$TMPDIR/report"; printf "%s" "$TMPDIR"')
    assert str(first.home / "tmp") in temporary, temporary
    if mode == "multi":
        # A deliberately detached process keeps a private value in argv while B probes it.
        sleeper = (
            "import os,time; from pathlib import Path; "
            'Path(os.environ["TMPDIR"], "ready").write_text(str(os.getpid())); time.sleep(30)'
        )
        process = subprocess.Popen(
            [sys.executable, "-c", sleeper, "private-command-marker"],
            user=first.tool_uid,
            group=first.tool_uid,
            extra_groups=[],
            env={"TMPDIR": str(first.home / "tmp")},
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        pid = process.pid
        try:
            own = subprocess.run(
                ["/bin/bash", "-c", f"cat /proc/{pid}/cmdline; cat {first.home}/tmp/report"],
                user=first.tool_uid,
                group=first.tool_uid,
                extra_groups=[],
                env={},
                capture_output=True,
                text=True,
                timeout=2,
                check=True,
            ).stdout
            assert "private-command-marker" in own, own
            assert "private-tmp" in own, own
            assert process.poll() is None
            output = await second.bash(
                f"cat {first.home}/tmp/report /proc/{pid}/cmdline 2>/dev/null; "
                "test -w /tmp && echo global-tmp-writable; echo isolated"
            )
            assert "private-tmp" not in output, output
            assert "private-command-marker" not in output, output
            assert "global-tmp-writable" not in output, output
            assert "isolated" in output, output
        finally:
            process.kill()
            process.wait(timeout=2)
    verifier = subprocess.Popen(
        [
            sys.executable,
            "-I",
            "-c",
            "import os,time; from pathlib import Path; "
            "from daimon_harness.kill_uid import isolate_verifier, VERIFY_UID_BASE, PROC_VERIFY_GID; "
            f"isolate_verifier({first.tool_uid}); "
            f"assert os.getresuid() == ({first.tool_uid}, VERIFY_UID_BASE+{first.tool_uid}, VERIFY_UID_BASE+{first.tool_uid}); "
            "assert os.getgroups() == [PROC_VERIFY_GID]; "
            "status=Path('/proc/self/status').read_text(); "
            "assert 'CapPrm:\\t0000000000000000'.replace('\\t',chr(9)) in status; "
            "assert 'CapEff:\\t0000000000000000'.replace('\\t',chr(9)) in status; "
            "assert 'NoNewPrivs:\\t1'.replace('\\t',chr(9)) in status; "
            "print('protected',flush=True); time.sleep(30)",
        ],
        user=0,
        group=0,
        extra_groups=[],
        env={},
        stdout=subprocess.PIPE,
        text=True,
    )
    try:
        assert verifier.stdout is not None
        assert verifier.stdout.readline().strip() == "protected"
        output = await first.bash(
            "python -c 'import ctypes; libc=ctypes.CDLL(None,use_errno=True); "
            f"assert libc.ptrace(16,{verifier.pid},0,0) == -1; "
            "assert ctypes.get_errno() == 1; print(12345)'"
        )
        assert "12345" in output
        assert verifier.wait(timeout=2) == -signal.SIGKILL
        print("cleanup_verifier_protected", flush=True)
    finally:
        if verifier.poll() is None:
            verifier.kill()
            verifier.wait(timeout=2)
    if mode == "multi":
        foreign_verifier = subprocess.Popen(
            [
                sys.executable,
                "-I",
                "-c",
                "import time; from daimon_harness.kill_uid import isolate_verifier; "
                f"isolate_verifier({second.tool_uid}); print('ready',flush=True); time.sleep(30)",
            ],
            user=0,
            group=0,
            extra_groups=[],
            env={},
            stdout=subprocess.PIPE,
            text=True,
        )
        try:
            assert foreign_verifier.stdout is not None
            assert foreign_verifier.stdout.readline().strip() == "ready"
            first.stop_processes()
            assert foreign_verifier.poll() is None, "cleanup killed another session's verifier"
            second.stop_processes()
            assert foreign_verifier.wait(timeout=2) == -signal.SIGKILL
            print("cross_session_verifier_isolation_verified", flush=True)
        finally:
            if foreign_verifier.poll() is None:
                foreign_verifier.kill()
                foreign_verifier.wait(timeout=2)
    # Non-dumpable same-UID tasks disappear under hidepid=2. Only the trusted
    # verifier's group may enumerate them; ordinary tools stay unprivileged.
    hidden = subprocess.Popen(
        [sys.executable, "-c", "import ctypes,time; ctypes.CDLL(None).prctl(4,0); time.sleep(30)"],
        user=first.tool_uid,
        group=first.tool_uid,
        extra_groups=[],
        env={},
    )
    try:
        await asyncio.sleep(0.1)
        from daimon_harness.kill_uid import PROC_VERIFY_GID

        subprocess.run(
            [
                sys.executable,
                "-c",
                "from daimon_harness.kill_uid import present_pids, visible_proc; import sys; assert visible_proc(); assert int(sys.argv[1]) in present_pids()",
                str(hidden.pid),
            ],
            user=first.tool_uid,
            group=first.tool_uid,
            extra_groups=[PROC_VERIFY_GID],
            env={},
            check=True,
        )
        first.stop_processes()
        assert hidden.wait(timeout=2) == -signal.SIGKILL
        print("non_dumpable_cleanup_verified", flush=True)
    finally:
        if hidden.poll() is None:
            hidden.kill()
            hidden.wait(timeout=2)
    # A detached tool process races parent-directory replacement while the service
    # asks the file helper to read/write/edit. The private target is service-owned.
    protected = journal.root / "race-target"
    protected.mkdir(exist_ok=True)
    private = protected / "file"
    private.write_text("inside-private-journal-secret")
    first.write("race/file", "inside")
    race_script = (
        "import os; from pathlib import Path; "
        f"race=Path({str(first.work / 'race')!r}); "
        f"parked=Path({str(first.work / 'parked')!r}); "
        f"target={str(protected)!r}\n"
        "while True:\n"
        " race.rename(parked)\n"
        " race.symlink_to(target, target_is_directory=True)\n"
        " race.unlink()\n"
        " parked.rename(race)\n"
    )
    racer = subprocess.Popen(
        [sys.executable, "-c", race_script],
        user=first.tool_uid,
        group=first.tool_uid,
        extra_groups=[],
        env={},
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    try:
        for _ in range(30):
            for operation in (
                lambda: first.read("race/file"),
                lambda: first.write("race/file", "inside"),
                lambda: first.edit("race/file", "inside", "inside"),
            ):
                try:
                    output = await asyncio.to_thread(operation)
                    assert "private-journal-secret" not in output
                except ToolErrorResult as refused:
                    assert "private-journal-secret" not in str(refused.output)
        assert private.read_text() == "inside-private-journal-secret"
    finally:
        first.stop_processes()
        racer.wait(timeout=2)
    # Escaped descendants must die at command end, timeout and cancellation,
    # with inherited stdout as well as redirected output, in both modes.
    for redirected in (False, True):
        for ending in ("success", "timeout", "cancel"):
            marker = f"child-pid-{redirected}-{ending}"
            suffix = ">/dev/null 2>&1" if redirected else ""
            command = f"setsid sleep infinity {suffix} & echo $! > {marker}"
            if ending != "success":
                command += "; wait"
            first.request.limits.deadline_s = 0.2 if ending == "timeout" else 5
            started = time.monotonic()
            create = asyncio.create_subprocess_exec
            release_spawn = asyncio.Event()

            async def delayed_spawn(
                *args, create=create, ending=ending, release_spawn=release_spawn, **kwargs
            ):
                child = await create(*args, **kwargs)
                if ending == "cancel":
                    await release_spawn.wait()
                return child

            with patch("asyncio.create_subprocess_exec", delayed_spawn):
                task = asyncio.create_task(first.bash(command))
                if ending == "cancel":
                    while True:
                        try:
                            first.read(marker)
                            break
                        except ToolErrorResult:
                            await asyncio.sleep(0.01)
                    assert not first.process_groups, "cancel must land during spawn"
                    task.cancel()
                    release_spawn.set()
                try:
                    await asyncio.wait_for(task, 4)
                    assert ending == "success"
                except asyncio.CancelledError:
                    assert ending == "cancel"
                except ToolErrorResult as stopped:
                    assert ending == "timeout" and "timed out" in str(stopped.output), stopped
            assert time.monotonic() - started < 4
            pid = int(first.read(marker))
            # Probe as the owner: hidepid prevents the service from enumerating it.
            async with asyncio.timeout(1):
                while True:
                    result = subprocess.run(
                        [
                            sys.executable,
                            "-c",
                            "import os,sys; os.kill(int(sys.argv[1]), 0)",
                            str(pid),
                        ],
                        user=first.tool_uid,
                        group=first.tool_uid,
                        extra_groups=[],
                        stdout=subprocess.DEVNULL,
                        stderr=subprocess.DEVNULL,
                        timeout=2,
                    )
                    if result.returncode != 0:
                        break
                    await asyncio.sleep(0.01)
    if mode == "single":
        await checkpoint_probe(home)
    await lifecycle.__aexit__(None, None, None)


if __name__ == "__main__":
    asyncio.run(main())
