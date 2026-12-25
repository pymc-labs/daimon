"""Run the pool manager of the self-hosted harness against a real Docker Engine.

CI's `harness-pool` job runs it from the repository root, with the harness image built as
`$POOL_IMAGE` (default `daimon-harness:pool-test`) and the locked environment of the harness
package:

    uv run --no-sync python apps/harness/tests/pool_probe.py

It starts the repository's own `harness` Compose service on a throwaway project. The only model
provider is a scripted fake server on this machine, which the manager reaches as
`host.docker.internal`; no key is real. Only one clone of a small public repository leaves the
machine; a private-style repository is served from this machine with a throwaway certificate.
Each phase prints what it checks and stops at the first failure with a message naming it,
followed by the containers' logs.
"""

from __future__ import annotations

import asyncio
import base64
import json
import os
import secrets
import ssl
import sys
import tempfile
import traceback
from collections.abc import AsyncIterator, Awaitable, Callable, Mapping, MutableMapping
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any
from uuid import uuid4

import httpx
import uvicorn
from mux.drivers.selfhosted.transport import sandbox_id
from mux.drivers.selfhosted.wire import ActionRequest
from mux.testing.fake_model_server import FakeModelServer, call_tool, say
from mux.testing.harness_conformance import (
    CASES,
    FakeProvider,
    HarnessClient,
    HarnessTarget,
    format_report,
    run_conformance,
)
from mux.testing.harness_conformance.target import CaseContext, text_of

ROOT = Path.cwd()
PROJECT = "daimonpool"
IMAGE = os.environ.get("POOL_IMAGE", "daimon-harness:pool-test")
MANAGER = "http://127.0.0.1:8088"
FAKE_HOST = "host.docker.internal"
FAKE_PORT = 18090
IDLE_S = 20  # idle removal, checked every 30 s
TOKEN = secrets.token_hex(24)
PROVIDER_KEY = "fake-provider-key"  # the fake never checks it
# CHOWN, DAC_OVERRIDE, FOWNER, KILL, SETGID, SETUID: capability numbers 0, 1, 3, 5, 6, 7.
CAPABILITIES = {"CHOWN", "DAC_OVERRIDE", "FOWNER", "KILL", "SETGID", "SETUID"}
CAPABILITY_MASK = 0xEB
# The kit's MCP case serves on this machine's loopback, which a conversation cannot reach by design.
NOT_IN_A_POOL = {"mcp_delivery"}
MUST_RUN = {
    "allowed_hosts",
    "zero_retention",
    "models",
    "complete",
    "isolation",
    "restart_without_rerun",
    "complete_restart",
}
UPGRADED = "daimon-harness:pool-upgraded"
CLONE_URL = "https://github.com/octocat/Hello-World"  # small, public and long-lived
GIT_PORT = 18093  # the private-style repository's host, allowlisted
PRIVATE_URL = f"https://{FAKE_HOST}:{GIT_PORT}/owner/private"
REPOSITORY_TOKEN = f"ghs_probe{secrets.token_hex(12)}"
# Modules the service loads with no bytecode in the image, which every start would compile.
UNCOMPILED = """
import os, sys
import daimon_harness.service
cached = {name: getattr(module, "__cached__", None) for name, module in sys.modules.items()}
print([name for name, path in cached.items() if path and not os.path.exists(path)])
"""
WORK = Path(tempfile.mkdtemp(prefix="pool-probe-"))

OVERRIDE = f"""\
services:
  harness:
    image: ${{PROBE_IMAGE:-{IMAGE}}}
    pull_policy: never
    restart: "no"
    extra_hosts:
      - "{FAKE_HOST}:host-gateway"
    ports:
      - "127.0.0.1:8088:8088"
    environment:
      HARNESS_POOL_IDLE_S: ${{POOL_IDLE_S:-900}}
      HARNESS_DISK_MB: ${{PROBE_DISK_MB:-10240}}
      HARNESS_PROVIDERS_FILE: /etc/pool-probe/providers.json
      FAKE_PROVIDER_KEY: {PROVIDER_KEY}
    volumes:
      - {WORK}/providers.json:/etc/pool-probe/providers.json:ro
"""
# Values the other services of the Compose file require to be set; none is used.
COMPOSE_ENV = {
    "DAIMON_SELFHOSTED__HARNESS_TOKEN_PRIMARY": TOKEN,
    "HARNESS_POOL_EGRESS_ALLOW": f"{FAKE_HOST}:{FAKE_PORT},{FAKE_HOST}:{GIT_PORT}",
    "POSTGRES_PASSWORD": "synthetic",
    "DAIMON_MCP__JWT_SECRET": "synthetic",
    "DAIMON_MCP__PUBLIC_URL": "https://daimon.invalid",
}

IDENTITY = r"""
import json, os

def status(pid):
    fields = {}
    with open(f"/proc/{pid}/status") as file:
        for line in file:
            name, _, value = line.partition(":")
            fields[name] = value.split()
    return fields

service = {}
for pid in filter(str.isdigit, os.listdir("/proc")):
    try:
        with open(f"/proc/{pid}/cmdline") as file:
            argv = file.read().split("\0")[:-1]
    except OSError:
        continue
    if argv[-3:] == ["-m", "daimon_harness", "pool"]:
        service = status(pid)
print(json.dumps({
    "init": status(1)["Uid"],
    "service": {k: service.get(k) for k in ("Uid", "Gid", "Groups", "CapEff", "CapPrm")},
    "socket_gid": os.stat("/var/run/docker.sock").st_gid,
}))
"""

# A tool process tries the manager's sockets, which a container sees in /run/daimon/pool.
SOCKETS = r"""
import json, socket
out = {}
for name in ("pool.sock", "egress.sock"):
    try:
        socket.socket(socket.AF_UNIX).connect("/run/daimon/pool/" + name)
        out[name] = "connected"
    except OSError as exc:
        out[name] = type(exc).__name__
print(json.dumps(out))
"""

# As root in a container: a tool process in a session of its own writes 8 MiB and waits, and one
# that made itself non-dumpable waits; the disk helper measures them as the harness does, isolated
# under its own user.
WRITTEN = r"""
import json, subprocess, sys, time
writer = subprocess.Popen(
    ["sh", "-c", "head -c 8M /dev/zero > /tmp/written-probe; exec sleep 60"],
    user=10001, group=10001, extra_groups=[], start_new_session=True, cwd="/tmp",
    env={"PATH": "/usr/bin:/bin"},
)
hidden = subprocess.Popen(
    [sys.executable, "-c", "import ctypes, time; ctypes.CDLL(None).prctl(4, 0); time.sleep(60)"],
    user=10001, group=10001, extra_groups=[], start_new_session=True, cwd="/tmp",
    env={"PATH": "/usr/bin:/bin"},
)
time.sleep(3)
try:
    found = subprocess.run(
        [sys.executable, "-I", "-m", "daimon_harness.disk_exec", "10001", "1", "--written", "-"],
        capture_output=True, text=True, check=True,
    ).stdout
finally:
    writer.kill()
    hidden.kill()
    subprocess.run(["rm", "-f", "/tmp/written-probe"])
rows = [list(map(int, line.split())) for line in found.splitlines()]
print(json.dumps({"writer": writer.pid, "hidden": hidden.pid, "rows": rows}))
"""

# Raw requests to the loopback forwarder, as a tool process sends them; one line of JSON out.
EGRESS = r"""
import json, os, socket

out = []
for name, method, host, port in json.loads(os.environ["SPEC"]):
    target = f"{host}:{port}"
    first = f"CONNECT {target} HTTP/1.1" if method == "CONNECT" else f"GET http://{target}/ping HTTP/1.1"
    with socket.create_connection(("127.0.0.1", 3128), timeout=20) as conn:
        conn.sendall(f"{first}\r\nHost: {target}\r\nConnection: close\r\n\r\n".encode())
        data = b""
        while chunk := conn.recv(65536):
            data += chunk
    head, _, body = data.partition(b"\r\n\r\n")
    out.append([name, int(head.split()[1]) if head else 0, body.decode(errors="replace")[:80]])
print(json.dumps(out))
"""


class ProbeFailed(Exception):
    """A check failed; the message says which and what was seen."""


def need(condition: bool, message: str) -> None:
    if not condition:
        raise ProbeFailed(message)


async def run(
    *args: str,
    stdin: str | None = None,
    env: Mapping[str, str] | None = None,
    check_exit: bool = True,
    merge: bool = False,
) -> str:
    process = await asyncio.create_subprocess_exec(
        *args,
        stdin=asyncio.subprocess.PIPE if stdin is not None else asyncio.subprocess.DEVNULL,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.STDOUT if merge else asyncio.subprocess.PIPE,
        env={**os.environ, **(env or {})},
    )
    out, err = await asyncio.wait_for(
        process.communicate(stdin.encode() if stdin is not None else None), 600
    )
    if check_exit and process.returncode:
        raise ProbeFailed(
            f"`{' '.join(args[:5])}` exited {process.returncode}: "
            f"{(err or out).decode(errors='replace').strip()[-600:]}"
        )
    return out.decode(errors="replace")


async def until(done: Callable[[], Awaitable[bool]], seconds: float, what: str) -> None:
    try:
        async with asyncio.timeout(seconds):
            while not await done():
                await asyncio.sleep(1)
    except TimeoutError:
        raise ProbeFailed(f"{what} (waited {seconds:.0f} s)") from None


async def compose(
    *args: str,
    idle: int | None = None,
    check_exit: bool = True,
    settings: Mapping[str, str] | None = None,
) -> str:
    """`settings` are Compose variables, such as `PROBE_IMAGE` or `HARNESS_POOL_MAX_RUNNING`."""
    env = {**COMPOSE_ENV, "POOL_IDLE_S": str(idle if idle is not None else 900), **(settings or {})}
    return await run(
        "docker", "compose", "-p", PROJECT, "-f", "docker-compose.yml",
        "-f", str(WORK / "override.yml"), "--profile", "harness", *args,
        env=env, check_exit=check_exit, merge=not check_exit,
    )  # fmt: skip


async def containers(key: str | None = None, *, running: bool = False) -> list[str]:
    """Ids of this project's conversation containers, of one conversation when `key` is given."""
    filters = ["--filter", f"label=daimon.pool={PROJECT}"]
    if key:
        filters += ["--filter", f"label=daimon.pool.key={key}"]
    listing = await run("docker", "ps", *([] if running else ["-a"]), "-q", "--no-trunc", *filters)
    return sorted(listing.split())


def container_name(key: str) -> str:
    return f"{PROJECT}-conv-{key}"


async def manager_id() -> str:
    found = (
        await run(
            "docker",
            "ps",
            "-q",
            "--no-trunc",
            "--filter",
            f"label=com.docker.compose.project={PROJECT}",
            "--filter",
            "label=com.docker.compose.service=harness",
        )  # fmt: skip
    ).split()
    need(len(found) == 1, f"expected one running harness service, found {len(found)}")
    return found[0]


async def start_manager(idle: int | None = None, settings: Mapping[str, str] | None = None) -> None:
    """Start the Compose service and wait until the manager answers."""
    await compose("up", "-d", "--no-build", "harness", idle=idle, settings=settings)

    async def ready() -> bool:
        exited = await run(
            "docker", "ps", "-a", "-q", "--filter", f"label=com.docker.compose.project={PROJECT}",
            "--filter", "label=com.docker.compose.service=harness", "--filter", "status=exited",
        )  # fmt: skip
        need(not exited.strip(), "the manager exited at start-up; its log follows")
        try:
            async with httpx.AsyncClient(timeout=3) as http:
                return (await http.get(f"{MANAGER}/readiness")).status_code == 200
        except httpx.HTTPError:
            return False

    await until(ready, 120, "the manager did not answer /readiness; its log follows")


async def diagnose() -> None:
    for label in (f"com.docker.compose.project={PROJECT}", f"daimon.pool={PROJECT}"):
        names = await run(
            "docker", "ps", "-a", "--format", "{{.Names}}", "--filter", f"label={label}",
            check_exit=False,
        )  # fmt: skip
        for name in names.split():
            print(f"--- docker logs {name}", flush=True)
            print(await run("docker", "logs", "--tail", "150", name, check_exit=False, merge=True))


class SessionTransport(httpx.AsyncBaseTransport):
    """Adds the `session_id` query the pool routes by, as Daimon's driver does on every call."""

    def __init__(self, default: str) -> None:
        self.default = default
        self.turns: dict[str, str] = {}
        self.inner = httpx.AsyncHTTPTransport()

    def session_of(self, request: httpx.Request) -> str | None:
        parts = request.url.path.strip("/").split("/")
        if parts[:2] == ["v0", "sessions"] and len(parts) > 2:
            return parts[2]
        if parts == ["v0", "turns"] and request.method == "POST":
            try:
                body = json.loads(request.content)
            except ValueError:
                return self.default
            session = body.get("session_id", self.default)
            self.turns[str(body.get("turn_id"))] = session
            return session
        if parts[:2] == ["v0", "turns"] and len(parts) > 2:
            return self.turns.get(parts[2], self.default)
        return None  # health, models and completions belong to the manager

    async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
        if (session := self.session_of(request)) is not None:
            request.url = request.url.copy_merge_params({"session_id": session})
        return await self.inner.handle_async_request(request)

    async def aclose(self) -> None:
        await self.inner.aclose()


class Listing:
    """The fake model server, plus the model list a discovering provider reads and a `/ping`."""

    def __init__(self, fake: FakeModelServer) -> None:
        self.fake = fake

    async def __call__(
        self,
        scope: MutableMapping[str, Any],
        receive: Callable[..., Any],
        send: Callable[..., Any],
    ) -> None:
        if scope["type"] == "http" and scope["method"] == "GET":
            body = None
            if scope["path"].endswith("/models"):
                body = json.dumps({"data": [{"id": "fake-model"}]}).encode()
            elif scope["path"] == "/ping":
                body = b"pong"
            if body is not None:
                # A stated length, not chunks: the probe's raw socket client reads the body as is.
                length = [(b"content-length", str(len(body)).encode())]
                head = {"type": "http.response.start", "status": 200, "headers": length}
                await send(head)
                await send({"type": "http.response.body", "body": body})
                return
        await self.fake(scope, receive, send)


@asynccontextmanager
async def serve_fake(app: Listing) -> AsyncIterator[None]:
    """Serve on every interface: the manager's container reaches it through the host gateway."""
    server = uvicorn.Server(
        uvicorn.Config(app, host="0.0.0.0", port=FAKE_PORT, log_level="error", lifespan="on")
    )
    task = asyncio.create_task(server.serve())
    try:
        async with asyncio.timeout(15):
            while not server.started:
                if task.done():
                    await task
                await asyncio.sleep(0.05)
        yield
    finally:
        server.should_exit = True
        await asyncio.wait_for(task, 20)


def providers() -> tuple[FakeProvider, ...]:
    return (
        FakeProvider(
            "fake-chat",
            web_search_tool={"type": "fake_web_search"},
            zero_retention={"provider": {"zdr": True}},
        ),
        FakeProvider("fake-chat-free", price="free"),
    )


def write_files() -> None:
    entries = [
        {
            "id": provider.id,
            "api": "chat_completions",
            "base_url": f"http://{FAKE_HOST}:{FAKE_PORT}/v1",
            "key_env": "FAKE_PROVIDER_KEY",
            "auth": "bearer",
            "price": provider.price,
            "defaults": {"supports": ["effort"]},
            "web_search_tool": dict(provider.web_search_tool) if provider.web_search_tool else None,
            "zero_retention": dict(provider.zero_retention) if provider.zero_retention else None,
        }
        for provider in providers()
    ]
    (WORK / "providers.json").write_text(json.dumps({"default": "fake-chat", "provider": entries}))
    (WORK / "override.yml").write_text(OVERRIDE)


def make_target(fake: FakeModelServer, session: str, **options: Any) -> HarnessTarget:
    return HarnessTarget(
        base_url=MANAGER,
        token=TOKEN,
        model=fake,
        session_id=session,
        timeout_s=90,  # a request that starts a container waits for it
        http_transport=SessionTransport(session),
        **options,
    )


@asynccontextmanager
async def conversation(
    fake: FakeModelServer, name: str, session: str
) -> AsyncIterator[CaseContext]:
    target = make_target(fake, session)
    client = HarnessClient(MANAGER, TOKEN, timeout_s=90, transport=target.http_transport)
    try:
        yield CaseContext(target, client, name)
    finally:
        await client.aclose()


async def identity() -> None:
    """The manager started as root and now runs as its service identity, with no capability."""
    found = json.loads(
        await run("docker", "exec", "-i", await manager_id(), "python", "-", stdin=IDENTITY)
    )
    service = found["service"]
    need(found["init"][0] == "0", f"the manager's container did not start as root: {found['init']}")
    need(service["Uid"] == ["10000"] * 4, f"the manager runs as uid {service['Uid']}, not 10000")
    need(service["Gid"] == ["10000"] * 4, f"the manager runs as gid {service['Gid']}, not 10000")
    socket_group = str(found["socket_gid"])
    need(socket_group != "0", "the Docker socket belongs to group 0, which the manager refuses")
    need(
        service["Groups"] == [socket_group],
        f"the manager's groups are {service['Groups']}, not the Docker socket's {socket_group}",
    )
    need(
        {service["CapEff"][0], service["CapPrm"][0]} == {"0000000000000000"},
        f"the manager kept capabilities: {service['CapEff']} {service['CapPrm']}",
    )


async def lifecycle(fake: FakeModelServer) -> str:
    """A container is created on demand, routed to, removed when idle and resumed with its files."""
    session = f"pool-{uuid4().hex[:10]}"
    key = sandbox_id(session)
    marker = f"POOL-{uuid4().hex[:8]}"
    async with conversation(fake, "lifecycle", session) as ctx:
        health = await ctx.client.request("GET", f"/v0/healthz?session_id={session}")
        need(health.status_code == 200, f"healthz of a new session answered {health.status_code}")
        need(not await containers(key), "asking for a new session's health started a container")

        write = {
            "command": f"echo {marker} | tee pool-marker.txt && mkdir -p outputs"
            " && cp pool-marker.txt outputs/saved.txt"
        }
        ctx.script(call_tool(ctx.tool("bash"), write, call_id="write"), say("written"))
        first = await ctx.run_turn()
        need(first.outcome == "completed", f"the first turn ended {first.outcome}")
        started = await containers(key, running=True)
        need(len(started) == 1, f"expected one running container after a turn, found {started}")
        compiled = await run("docker", "exec", started[0], "python", "-B", "-c", UNCOMPILED)
        need(compiled.strip() == "[]", f"the image lacks bytecode for {compiled[:600]}")
        saved = f"/v0/sessions/{session}/outputs"
        listed = await ctx.client.request("GET", f"{saved}?session_id={session}")
        need(listed.status_code == 200, f"listing saved files answered {listed.status_code}")
        files = listed.json()["outputs"]
        need([file["path"] for file in files] == ["saved.txt"], f"saved files are {files}")
        read = await ctx.client.request("GET", f"{saved}/{files[0]['id']}?session_id={session}")
        need(read.status_code == 200, f"reading a saved file answered {read.status_code}")
        content = base64.b64decode(read.json()["content_b64"]).decode()
        need(content == f"{marker}\n", f"the saved file holds {content!r}")

        async def removed() -> bool:
            return not await containers(key)

        log = await run("docker", "logs", await manager_id(), merge=True)
        need(f"pool.model_request key={key}" in log, "the manager logged no model request")

        await until(removed, 150, f"the idle container was not removed (idle limit {IDLE_S} s)")
        volumes = (
            await run("docker", "volume", "ls", "-q", "--filter", f"label=daimon.pool.key={key}")
        ).split()
        need(volumes == [f"{PROJECT}_conv_{key}"], f"the conversation's volume is gone: {volumes}")

        ctx.script(
            call_tool(ctx.tool("bash"), {"command": "cat pool-marker.txt"}, call_id="read"),
            say("read"),
        )
        second = await ctx.run_turn()
        need(second.outcome == "completed", f"the resumed turn ended {second.outcome}")
        shown = text_of(ctx.tool_result(second.events, "read").data["output"])
        need(marker in shown, f"the resumed conversation lost its file: {shown}")
        resumed = await containers(key, running=True)
        need(len(resumed) == 1 and resumed != started, "a resume did not start a fresh container")

        await run("docker", "kill", resumed[0])
        ctx.script(say("back"))
        third = await ctx.run_turn()
        need(third.outcome == "completed", f"the turn after a kill ended {third.outcome}")
        need(await containers(key, running=True) != resumed, "the killed container still runs")
    return key


def fields_of(text: str) -> dict[str, str]:
    return {
        name: value.strip()
        for name, _, value in (line.partition(":") for line in text.splitlines())
    }


async def confinement(key: str) -> None:
    """No added capability, no new privileges, no network but loopback."""
    name = container_name(key)
    status = fields_of(await run("docker", "exec", name, "cat", "/proc/1/status"))
    need(status["NoNewPrivs"] == "1", f"NoNewPrivs is {status['NoNewPrivs']}, not 1")
    for field in ("CapBnd", "CapEff"):
        held = int(status[field], 16)
        need(
            held == CAPABILITY_MASK,
            f"{field} is 0x{held:x}, not the six capabilities 0x{CAPABILITY_MASK:x}",
        )
    host = json.loads(await run("docker", "inspect", "-f", "{{json .HostConfig}}", name))
    need(host["NetworkMode"] == "none", f"NetworkMode is {host['NetworkMode']}")
    shm = (await run("docker", "exec", name, "df", "-B1", "--output=size", "/dev/shm")).split()
    need(shm[-1] == str(64 << 20), f"/dev/shm holds {shm[-1]} bytes, not 64 MiB")
    need(host["Privileged"] is False, "the container is privileged")
    need(host["CapDrop"] == ["ALL"], f"CapDrop is {host['CapDrop']}")
    need(sorted(host["CapAdd"] or []) == sorted(CAPABILITIES), f"CapAdd is {host['CapAdd']}")
    need(
        "no-new-privileges:true" in (host["SecurityOpt"] or []),
        f"SecurityOpt is {host['SecurityOpt']}",
    )
    need(
        not host["PortBindings"] and not host["Devices"],
        "the container publishes ports or has devices",
    )
    devices = (await run("docker", "exec", name, "cat", "/proc/net/dev")).splitlines()[2:]
    names = [line.partition(":")[0].strip() for line in devices]
    need(names == ["lo"], f"the container has network interfaces {names}")
    tried = json.loads(
        await run("docker", "exec", "-i", "-u", "10001", name, "python", "-", stdin=SOCKETS)
    )
    need(
        set(tried.values()) == {"PermissionError"},
        f"a tool process reached the manager's sockets: {tried}",
    )


def measured(out: str, where: str) -> None:
    found = json.loads(out)
    writer = [row for row in found["rows"] if row[0] == found["writer"]]
    need(
        len(writer) == 1 and writer[0][1] == found["writer"] and writer[0][2] >= 8 << 20,
        f"{where}, the disk helper did not measure a detached tool process's writes: {found}",
    )
    need(
        [found["hidden"], found["hidden"], -1] in found["rows"],
        f"{where}, the disk helper did not list a non-dumpable tool process as unreadable: {found}",
    )


async def write_measure(key: str) -> None:
    """The disk helper reads what a tool process in a session of its own wrote, and lists one that
    made itself non-dumpable as unreadable, in a conversation container and under
    `hidepid=2,gid=60002`, as multi-session mode runs."""
    name = container_name(key)
    measured(await run("docker", "exec", "-i", "-u", "0", name, "python", "-", stdin=WRITTEN), name)
    hidden = "mount -o remount,hidepid=2,gid=60002 /proc && exec python -"
    flags = ("--cap-add", "SYS_ADMIN", "--security-opt", "apparmor=unconfined")
    command = ("docker", "run", "--rm", "-i", *flags, "--entrypoint", "bash", IMAGE, "-c", hidden)
    measured(await run(*command, stdin=WRITTEN), "with hidepid=2")


async def egress(key: str) -> None:
    """The proxy refuses private, metadata and other-port destinations; an allowlisted one answers."""
    fake = (FAKE_HOST, FAKE_PORT)
    spec = [
        ("metadata", "GET", "169.254.169.254", 80),
        ("metadata connect", "CONNECT", "169.254.169.254", 443),
        ("private 10/8", "GET", "10.0.0.1", 80),
        ("private 172.16/12 connect", "CONNECT", "172.16.0.1", 443),
        ("loopback", "GET", "127.0.0.1", 80),
        ("host gateway on port 80", "GET", FAKE_HOST, 80),
        ("public name, other port", "GET", "example.com", 8080),
        ("public address, ssh port", "CONNECT", "1.1.1.1", 22),
        ("allowlist is exact", "GET", FAKE_HOST, FAKE_PORT + 1),
        ("allowlisted", "GET", *fake),
    ]
    out = json.loads(
        await run(
            "docker",
            "exec",
            "-i",
            "-u",
            "10001",
            "-e",
            f"SPEC={json.dumps(spec)}",
            container_name(key),
            "python",
            "-",
            stdin=EGRESS,
        )  # fmt: skip
    )
    for name, status, body in out:
        if name == "allowlisted":
            need(
                status == 200 and body == "pong", f"the allowlisted fake answered {status} {body!r}"
            )
        else:
            need(status == 403, f"egress '{name}' answered {status} {body!r}, not 403")


async def wait_for_turn(client: HarnessClient, session: str, turn_id: str, seconds: float) -> str:
    """The turn's outcome, polling through a manager that is not up yet."""
    seen = 0
    last = "no answer"
    try:
        async with asyncio.timeout(seconds):
            while True:
                try:
                    page = await client.events(session, seen)
                except httpx.HTTPError as exc:
                    last = f"{type(exc).__name__} {exc}"[:200]
                    await asyncio.sleep(1)
                    continue
                for event in page.events:
                    seen = max(seen, event.seq)
                    if event.turn_id == turn_id and event.type == "turn_ended":
                        return str(event.data["outcome"])
                await asyncio.sleep(0.5)
    except TimeoutError:
        raise ProbeFailed(
            f"the turn did not end after the manager was killed; last error: {last}"
        ) from None


async def recovery(fake: FakeModelServer) -> None:
    """A manager killed in the middle of a reply is replaced and the reply finishes."""
    session = f"pool-{uuid4().hex[:10]}"
    key = sandbox_id(session)
    async with conversation(fake, "recovery", session) as ctx:
        slow = {"command": "sleep 25; echo slept"}
        ctx.script(call_tool(ctx.tool("bash"), slow, call_id="slow"), say("recovered"))
        request = ctx.turn_request()
        await ctx.start(request)
        await ctx.client.wait_event(session, request.turn_id, "tool_use")
        before = await containers(key, running=True)
        need(len(before) == 1, f"expected one running container mid-reply, found {before}")
        await compose("kill", "harness", idle=IDLE_S)
        need(
            await containers(key, running=True) == before,
            "killing the manager stopped the container",
        )
        await start_manager(IDLE_S)
        need(
            await containers(key, running=True) == before,
            "the new manager did not adopt the container",
        )
        outcome = await wait_for_turn(ctx.client, session, request.turn_id, 180)
        need(outcome == "completed", f"the reply ended {outcome} after the manager was replaced")
        need(
            len(ctx.model_requests()) == 2,
            f"the model got {len(ctx.model_requests())} requests, not 2",
        )


async def clone(fake: FakeModelServer) -> None:
    """A turn's repository is cloned through the container's only way out, the egress proxy."""
    async with conversation(fake, "clone", f"pool-{uuid4().hex[:10]}") as ctx:
        read = {"command": "cat ~/octocat/Hello-World/README"}
        ctx.script(call_tool(ctx.tool("bash"), read, call_id="read"), say("read"))
        repositories = [{"url": CLONE_URL, "path": "octocat/Hello-World"}]
        run = await ctx.run_turn(ctx.turn_request(repositories=repositories))
        need(run.outcome == "completed", f"the cloning turn ended {run.outcome}")
        shown = text_of(ctx.tool_result(run.events, "read").data["output"])
        need("Hello World" in shown, f"the repository was not cloned: {shown}")


@asynccontextmanager
async def private_repository() -> AsyncIterator[bytes]:
    """Serve a repository over git's plain HTTP and TLS that answers only with the token; yield
    the certificate a container must trust to reach it."""
    origin, source = WORK / "private.git", WORK / "private"
    identity = ["-c", "user.name=probe", "-c", "user.email=probe@example.com"]
    await run("git", "init", "-q", "-b", "main", str(source))
    (source / "README").write_text("private repository\n")
    await run("git", "-C", str(source), "add", "README")
    await run("git", "-C", str(source), *identity, "commit", "-qm", "first")
    await run("git", "clone", "-q", "--bare", str(source), str(origin))
    await run("git", "-C", str(origin), "update-server-info")
    await run(
        "openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "1",
        "-subj", f"/CN={FAKE_HOST}", "-addext", f"subjectAltName=DNS:{FAKE_HOST}",
        "-keyout", str(WORK / "git.key"), "-out", str(WORK / "git.crt"),
    )  # fmt: skip
    context = ssl.create_default_context(ssl.Purpose.CLIENT_AUTH)
    context.load_cert_chain(WORK / "git.crt", WORK / "git.key")
    signed = b"Basic " + base64.b64encode(f"x-access-token:{REPOSITORY_TOKEN}".encode())

    async def serve(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        try:
            head = await reader.readuntil(b"\r\n\r\n")
            path = head.split(b" ")[1].decode().partition("?")[0]
            file = origin / path.removeprefix("/owner/private").lstrip("/")
            if b"Authorization: " + signed not in head:
                writer.write(b"HTTP/1.1 401 Unauthorized\r\nContent-Length: 0\r\n\r\n")
            elif ".." not in path and file.is_file():
                body = file.read_bytes()
                writer.write(b"HTTP/1.1 200 OK\r\nContent-Length: %d\r\n\r\n" % len(body) + body)
            else:
                writer.write(b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\n\r\n")
            await writer.drain()
        except (OSError, ValueError, asyncio.IncompleteReadError):
            pass
        finally:
            writer.close()

    async with await asyncio.start_server(serve, "0.0.0.0", GIT_PORT, ssl=context):
        yield (WORK / "git.crt").read_bytes()


async def repository_token(fake: FakeModelServer) -> None:
    """A tool clones and fetches a granted private repository through the harness's forwarder,
    another repository gets no token, and no file, environment or process the tool can read
    holds it."""
    session = f"pool-{uuid4().hex[:10]}"
    # A pattern that finds the token but is not the token, so the search never finds itself.
    pattern = f"{REPOSITORY_TOKEN[:4]}[{REPOSITORY_TOKEN[4]}]{REPOSITORY_TOKEN[5:]}"
    command = (
        "cat ~/owner/private/README; git -C ~/owner/private fetch -q && echo FETCHED; "
        f"git ls-remote {PRIVATE_URL}-other >/dev/null 2>&1 || echo REFUSED; "
        f"grep -rl '{pattern}' / --exclude-dir=proc --exclude-dir=sys --exclude-dir=dev 2>/dev/null; "
        f"for f in /proc/[0-9]*/environ /proc/[0-9]*/cmdline; do grep -l '{pattern}' $f 2>/dev/null; "
        "done; echo SCANNED"
    )
    async with private_repository() as certificate, conversation(fake, "repo", session) as ctx:
        ctx.script(say("ready"))
        need((await ctx.run_turn()).outcome == "completed", "the container did not start")
        await run(
            "docker", "exec", "-i", "-u", "0", container_name(sandbox_id(session)), "sh", "-c",
            "cat >> /etc/ssl/certs/ca-certificates.crt", stdin=certificate.decode(),
        )  # fmt: skip
        ctx.script(call_tool(ctx.tool("bash"), {"command": command}, call_id="scan"), say("done"))
        request = ctx.turn_request(
            repositories=[{"url": PRIVATE_URL, "path": "owner/private"}],
            secrets={"repository_tokens": {PRIVATE_URL: REPOSITORY_TOKEN}},
            deadline_s=280,
            command_s=240,
        )
        turn = await ctx.run_turn(request)
        need(turn.outcome == "completed", f"the repository turn ended {turn.outcome}")
        # JSON text: a found file would print its path between REFUSED and SCANNED.
        shown = text_of(ctx.tool_result(turn.events, "scan").data["output"])
        expected = ("private repository", "FETCHED", "REFUSED\\nSCANNED")
        need(
            all(part in shown for part in expected) and "[redacted]" not in shown,
            f"the tool saw {shown}, not a clone, a fetch and no token",
        )


async def cut_upload(fake: FakeModelServer) -> None:
    """A request cut during its upload gives its slot back, so its idle container is removed."""
    session = f"pool-{uuid4().hex[:10]}"
    key = sandbox_id(session)
    async with conversation(fake, "cut", session) as ctx:
        ctx.script(say("before the cut"))
        need((await ctx.run_turn()).outcome == "completed", "the turn before the cut failed")
    head = (
        f"POST /v0/turns/turn-cut/input?session_id={session} HTTP/1.1\r\nHost: 127.0.0.1\r\n"
        f"Authorization: Bearer {TOKEN}\r\nContent-Type: application/json\r\n"
        "Content-Length: 100000\r\n\r\n"
    )
    _, writer = await asyncio.open_connection("127.0.0.1", 8088)
    writer.write(head.encode() + b'{"input": [')
    await writer.drain()
    await asyncio.sleep(3)  # the manager is forwarding the upload by now
    writer.close()

    async def removed() -> bool:
        return not await containers(key)

    await until(removed, 150, "a container whose request was cut during upload was kept")


async def eviction(fake: FakeModelServer) -> None:
    """With room for one container, an idle one makes way for a new conversation; a busy one
    does not, and the new conversation is refused until it ends. A reply waiting on an approval
    makes way too, and continues once decided."""
    await compose("stop", "-t", "60", "harness")
    await start_manager(settings={"HARNESS_POOL_MAX_RUNNING": "1"})
    sessions = [f"pool-{uuid4().hex[:10]}" for _ in range(4)]
    keys = [sandbox_id(session) for session in sessions]
    async with (
        conversation(fake, "evict-idle", sessions[0]) as idle,
        conversation(fake, "evict-busy", sessions[1]) as busy,
        conversation(fake, "evict-wait", sessions[2]) as waiting,
        conversation(fake, "evict-asking", sessions[3]) as asking,
    ):
        idle.script(say("idle"))
        need((await idle.run_turn()).outcome == "completed", "the first conversation's turn failed")
        slow = {"command": "sleep 20; echo slept"}
        busy.script(call_tool(busy.tool("bash"), slow, call_id="slow"), say("slept"))
        request = busy.turn_request()
        await busy.start(request)
        await busy.client.wait_event(sessions[1], request.turn_id, "tool_use")
        need(not await containers(keys[0]), "the idle container was not evicted")
        refused = await waiting.client.submit(waiting.turn_request())
        need(
            refused.status_code == 503 and refused.json()["detail"] == "pool_full",
            f"a full pool of busy containers answered {refused.status_code} {refused.text[:200]}",
        )
        ended = (await busy.client.wait_ended(sessions[1], request.turn_id))[-1]
        need(ended.data["outcome"] == "completed", f"the busy turn ended {ended.data}")
        waiting.script(say("waited"))
        need((await waiting.run_turn()).outcome == "completed", "the waiting turn failed")
        need(not await containers(keys[1]), "the container idle after its turn was not evicted")

        call = {"path": "asked.txt", "content": "x"}
        asking.script(call_tool(asking.tool("write"), call, call_id="ask"), say("written"))
        asked = asking.turn_request(tool_policy={"write": "ask"})
        await asking.start(asked)
        events = await asking.client.wait_event(sessions[3], asked.turn_id, "requires_action")
        waiting.script(say("again"))
        need((await waiting.run_turn()).outcome == "completed", "the turn beside a question failed")
        need(not await containers(keys[3]), "the container waiting on a question was not evicted")
        [action] = [event for event in events if event.type == "requires_action"]
        allow = ActionRequest(action_id=str(action.data["action_id"]), decision="allow")
        decided = await asking.client.act(asked.turn_id, allow)
        need(decided.status_code == 200, f"the late decision answered {decided.status_code}")
        events = await asking.client.wait_ended(sessions[3], asked.turn_id)
        need(events[-1].data["outcome"] == "completed", f"the asking turn ended {events[-1].data}")
        need(
            asking.tool_result(events, "ask").data["is_error"] is False, "the approved call failed"
        )
    await compose("stop", "-t", "60", "harness")
    await start_manager(IDLE_S)


async def disk_limit(fake: FakeModelServer) -> None:
    """At a 64 MiB limit, a command that keeps writing into its folder and the container's
    `/tmp` is stopped, a command over the limit reads and deletes but cannot write, and the
    conversation writes again once its files are deleted."""
    await compose("stop", "-t", "60", "harness")
    await start_manager(IDLE_S, {"PROBE_DISK_MB": "64"})
    flood = "i=0; while :; do head -c 4M /dev/zero > /tmp/f$i; i=$((i+1)); sleep 0.05; done"
    steps = {
        "fill": "head -c 40M /dev/zero > a && echo FILLED",
        "flood": flood,
        "over": "wc -c < a; du -sck ~ /tmp 2>/dev/null | tail -1; echo x > c",
        "delete": "rm -f a c /tmp/f*; echo DELETED",
        "again": "echo AGAIN > c && cat c",
    }
    async with conversation(fake, "disk", f"pool-{uuid4().hex[:10]}") as ctx:
        calls = [call_tool(ctx.tool("bash"), {"command": c}, call_id=k) for k, c in steps.items()]
        ctx.script(*calls, say("done"))
        turn = await ctx.run_turn(ctx.turn_request(max_tool_calls=8, deadline_s=240, command_s=60))
        need(turn.outcome == "completed", f"the disk turn ended {turn.outcome}")
        shown = {k: ctx.tool_result(turn.events, k).data for k in steps}
        need("FILLED" in text_of(shown["fill"]), f"a write under the limit failed: {shown['fill']}")
        stopped = text_of(shown["flood"]["output"])
        need(
            shown["flood"]["is_error"] and "The command was stopped" in stopped,
            f"a command writing past the limit was not stopped: {stopped[:600]}",
        )
        over = str(shown["over"]["output"])
        need(
            "Delete files to continue" in over and "41943040" in over,
            f"a command over the limit did not read and hear why: {over[:600]}",
        )
        (kib,) = [int(line.split()[0]) for line in over.splitlines() if line.endswith("total")]
        need(kib < 160 * 1024, f"the files grew to {kib} KiB, far past the 64 MiB limit")
        need("DELETED" in text_of(shown["delete"]), f"deleting failed: {shown['delete']}")
        need("AGAIN" in text_of(shown["again"]), f"no write after deleting: {shown['again']}")
    await compose("stop", "-t", "60", "harness")
    await start_manager(IDLE_S)


async def workspace_carry(fake: FakeModelServer) -> None:
    """Working files go from one conversation's container to a new one's, and its agent can
    change them."""
    source, target = (f"pool-{uuid4().hex[:10]}" for _ in range(2))
    async with conversation(fake, "carry-from", source) as ctx:
        write = {"command": "mkdir -p notes && echo kept > notes/plan.txt"}
        ctx.script(call_tool(ctx.tool("bash"), write, call_id="write"), say("written"))
        need((await ctx.run_turn()).outcome == "completed", "the writing turn did not complete")
    headers = {"Authorization": f"Bearer {TOKEN}"}
    async with httpx.AsyncClient(
        base_url=MANAGER, headers=headers, timeout=90, transport=SessionTransport(source)
    ) as http:
        exported = await http.get(f"/v0/sessions/{source}/workspace")
        need(exported.status_code == 200, f"the export answered {exported.status_code}")
        body = {k: exported.json()[k] for k in ("content_b64", "sha256")}
        restored = await http.post(f"/v0/sessions/{target}/workspace", json=body)
        need(restored.status_code == 200, f"the restore answered {restored.status_code}")
    async with conversation(fake, "carry-to", target) as ctx:
        edit = {"command": "echo changed >> notes/plan.txt && cat notes/plan.txt"}
        ctx.script(call_tool(ctx.tool("bash"), edit, call_id="edit"), say("edited"))
        run = await ctx.run_turn()
        need(run.outcome == "completed", f"the editing turn ended {run.outcome}")
        shown = text_of(ctx.tool_result(run.events, "edit").data["output"])
        need("kept\\nchanged" in shown, f"the carried file was not the agent's to change: {shown}")


async def second_manager() -> None:
    """A second manager on the same run volume refuses to start, so it removes nothing."""
    try:
        async with asyncio.timeout(120):
            out = await compose("run", "--rm", "--no-deps", "-T", "harness", check_exit=False)
    except TimeoutError:
        raise ProbeFailed("a second manager on the same volume kept running") from None
    need("another pool manager runs" in out, f"a second manager was not refused: {out[-600:]}")
    async with httpx.AsyncClient(timeout=5) as http:
        need((await http.get(f"{MANAGER}/readiness")).status_code == 200, "the first one stopped")


async def upgrade(fake: FakeModelServer) -> None:
    """A manager restarted on another image replaces the containers it finds instead of
    adopting them."""
    session = f"pool-{uuid4().hex[:10]}"
    key = sandbox_id(session)
    async with conversation(fake, "upgrade", session) as ctx:
        ctx.script(say("old image"))
        need((await ctx.run_turn()).outcome == "completed", "the turn on the old image failed")
        need(len(await containers(key, running=True)) == 1, "no container ran the turn")
        await compose("kill", "harness")
        made = (await run("docker", "create", IMAGE)).strip()
        await run("docker", "commit", "-c", "LABEL daimon.probe=upgraded", made, UPGRADED)
        await run("docker", "rm", made)
        await start_manager(IDLE_S, {"PROBE_IMAGE": UPGRADED})
        need(not await containers(key), "the upgraded manager adopted a container of the old image")
        ctx.script(say("new image"))
        need((await ctx.run_turn()).outcome == "completed", "the turn on the new image failed")
        started = await containers(key, running=True)
        need(len(started) == 1, f"expected one container on the new image, found {started}")
        image = (await run("docker", "inspect", "-f", "{{.Image}}", started[0])).strip()
        wanted = (await run("docker", "image", "inspect", "-f", "{{.Id}}", UPGRADED)).strip()
        need(image == wanted, f"the container runs {image}, not the manager's {wanted}")
    await compose("stop", "-t", "60", "harness")
    await start_manager(IDLE_S)


async def restart_everything() -> None:
    """The kit's restart hook: the manager and every conversation container die at once."""
    found = (await run("docker", "ps", "-q", "--filter", f"label=daimon.pool={PROJECT}")).split()
    await compose("kill", "harness")
    if found:
        await run("docker", "kill", *found)
    await start_manager()


async def conformance(fake: FakeModelServer) -> None:
    session = f"pool-{uuid4().hex[:10]}"

    async def restart() -> str | None:
        await restart_everything()
        return None

    target = make_target(fake, session, restart=restart, providers=providers(), multi_session=True)
    only = [case.name for case in CASES if case.name not in NOT_IN_A_POOL]
    results = await run_conformance(target, only=only)
    print(format_report(results), flush=True)
    failed = [f"{r.name}: {r.detail}" for r in results if r.status == "fail"]
    need(not failed, "conformance cases failed:\n" + "\n".join(failed))
    skipped = MUST_RUN - {r.name for r in results if r.status == "pass"}
    need(not skipped, f"cases that must run did not pass: {sorted(skipped)}")


async def phase(name: str, work: Awaitable[Any]) -> Any:
    print(f"==> {name}", flush=True)
    result = await work
    print("    ok", flush=True)
    return result


async def main() -> int:
    need((ROOT / "docker-compose.yml").is_file(), "run from the repository root")
    write_files()
    fake = FakeModelServer()
    try:
        async with serve_fake(Listing(fake)):
            await phase("the manager starts", start_manager(IDLE_S))
            await phase("the manager drops root", identity())
            key = await phase(
                "a conversation container is created, routed to, removed when idle and resumed",
                lifecycle(fake),
            )
            await phase("a conversation is confined", confinement(key))
            await phase("the disk helper measures a detached writer", write_measure(key))
            await phase(
                "the egress proxy refuses what it must and reaches the allowlist", egress(key)
            )
            await phase("a repository is cloned through the egress proxy", clone(fake))
            await phase(
                "a granted repository is reached through the forwarder, its token out of reach",
                repository_token(fake),
            )
            await phase("a request cut during upload gives its slot back", cut_upload(fake))
            await phase(
                "a manager killed mid-reply is replaced and the reply finishes", recovery(fake)
            )
            await phase("a conversation's files stay under its disk limit", disk_limit(fake))
            await phase(
                "working files move to a new conversation and stay its agent's",
                workspace_carry(fake),
            )
            await phase("a second manager on the same volume is refused", second_manager())
            await phase("a manager on another image replaces old containers", upgrade(fake))
            await phase("an idle container is evicted and a busy one is not", eviction(fake))

            async def stop_removes() -> None:
                await compose("stop", "-t", "60", "harness")
                left = await containers()
                need(not left, f"stopping the manager left conversation containers: {left}")
                await start_manager()

            await phase("a manager stop removes every conversation container", stop_removes())
            await phase("the conformance kit passes against the manager", conformance(fake))
    except (ProbeFailed, AssertionError, OSError, httpx.HTTPError) as exc:
        traceback.print_exc()
        print(f"\nFAILED: {exc}\n", flush=True)
        await diagnose()
        return 1
    print("all phases passed")
    return 0


if __name__ == "__main__":
    sys.exit(asyncio.run(main()))
