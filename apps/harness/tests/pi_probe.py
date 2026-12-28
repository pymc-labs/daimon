"""pi under the real pi UID, as root in the image; no model is called.

The pinned binary starts as the pi UID in a process directory the service shares with it, answers
a prompt (its model endpoint refuses the connection), and leaves a session file the service can
read. From that same identity the journal, a session's tool home and the service's memory are
unreadable.
"""

import asyncio
import json
import os
import shlex
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path

from daimon_harness.isolation import prepare_service, protect_process
from daimon_harness.journal import Journal
from daimon_harness.pi_adapter import (
    PI_UID,
    PiProcess,
    bridge_manifest,
    pi_argv,
    pi_files,
    pi_models,
    process_directory,
    told_files,
)
from daimon_harness.providers import Provider
from daimon_harness.runtime import TurnContext, discard_event
from mux.drivers.selfhosted.wire import ModelEntry, TurnRequest

SERVICE_UID = 10000
# Nothing listens on the discard port, so pi's one model request fails at once.
PROVIDER = Provider(id="probe", api="chat_completions", base_url="http://127.0.0.1:9/v1")
ENTRY = ModelEntry(id="probe/model", provider="probe", name="Probe model")


async def probe(home: Path) -> None:
    Journal(home).close()
    prepare_service(home)
    protect_process()
    assert os.geteuid() == SERVICE_UID
    journal = Journal(home)
    sandbox, uid = journal.sandbox("probe")
    request = TurnRequest(
        session_id="probe",
        turn_id="probe",
        idempotency_key="probe",
        model="probe/model",
        instructions="",
        input=[],
        mcp_servers=[],
        skills=[],
        limits={"max_tool_calls": 1, "deadline_s": 30},
    )
    context = TurnContext(request, sandbox, discard_event, tool_uid=uid)
    assert "exit_code=0" in await context.bash("printf private > note")
    binary = shutil.which(os.environ.get("HARNESS_PI_BINARY", "pi"))
    assert binary is not None, "pinned pi binary required"
    models = pi_models(PROVIDER, ENTRY, PROVIDER.base_url, "probe-capability")
    manifest = bridge_manifest(context.work, [], "daimon-continue-probe")
    with process_directory(home / "pi", pi_files(models), PI_UID) as directory:
        pi = await PiProcess.start(
            binary, directory, pi_argv(directory, "probe", "model", None), PI_UID
        )
        try:
            pi.tell(told_files(manifest, "You are a probe."))
            # "Groups:" ends in a tab and a space even when the list is empty.
            ids = [
                line.split()[1:]
                for line in Path(f"/proc/{pi.process.pid}/status").read_text().splitlines()
                if line.startswith(("Uid:", "Gid:", "Groups:"))
            ]
            assert ids == [[str(PI_UID)] * 4, [str(PI_UID)] * 4, []], ids
            await pi.command({"type": "prompt", "message": "hello"})
            async with asyncio.timeout(60):
                async for event in pi.events():
                    if event.get("type") == "agent_settled":
                        break
        finally:
            code = await pi.close()
        assert code == 0, f"pi exited {code}"
        session = directory / "session.jsonl"
        assert session.stat().st_uid == PI_UID, "pi wrote its own session file"
        assert json.loads(session.read_text().splitlines()[0])["type"] == "session"
        script = f"""
import os
assert (os.geteuid(), os.getegid(), os.getgroups()) == ({PI_UID}, {PI_UID}, [])
open({str(directory / "agent/models.json")!r}, 'rb').read(1)
for path in [{str(journal.root)!r}, {str(sandbox)!r}]:
    try:
        os.listdir(path)
        raise AssertionError('pi listed ' + path)
    except PermissionError:
        pass
for path in [{str(journal.root / "turns.sqlite3")!r}, {str(context.work / "note")!r},
             '/proc/{os.getpid()}/environ', '/proc/{os.getpid()}/mem']:
    try:
        open(path, 'rb').read(1)
        raise AssertionError('pi read ' + path)
    except PermissionError:
        pass
print('pi identity isolated')
"""
        result = subprocess.run(
            [sys.executable, "-I", "-c", script],
            user=PI_UID,
            group=PI_UID,
            extra_groups=[],
            env={},
            capture_output=True,
            text=True,
            timeout=30,
        )
        assert result.returncode == 0 and "pi identity isolated" in result.stdout, (
            shlex.join(result.args[:2]) + result.stderr
        )
    journal.close()
    print(json.dumps({"service_uid": SERVICE_UID, "pi_uid": PI_UID, "isolated": True}))


if __name__ == "__main__":
    assert os.geteuid() == 0
    with tempfile.TemporaryDirectory(prefix="pi-probe-") as scratch:
        root = Path(scratch)
        root.chmod(0o711)
        child = os.fork()
        if child == 0:
            try:
                asyncio.run(probe(root / "home"))
            except BaseException:
                import traceback

                traceback.print_exc()
                os._exit(1)
            sys.stdout.flush()
            os._exit(0)
        _, status = os.waitpid(child, 0)
        assert status == 0, status
