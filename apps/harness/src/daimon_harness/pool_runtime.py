"""How the pool manager starts, lists and removes conversation containers.

The manager talks to a `Runtime`. `DockerRuntime` speaks the Docker Engine HTTP API over httpx
(local socket, or tcp with TLS); `FakeRuntime` stands in for it in tests. `start` takes only a key,
a nonce, an environment and limits: every other field of the create request comes from one fixed
template, so no caller can ask for a privileged container.
"""

from __future__ import annotations

import json
import re
import ssl
from collections.abc import Awaitable, Callable, Mapping
from contextlib import suppress
from dataclasses import dataclass, field
from pathlib import Path
from typing import Final, Literal, Protocol
from urllib.parse import urlsplit

import httpx
from pydantic import BaseModel, ConfigDict, Field, JsonValue, TypeAdapter

#: Oldest Engine API that has `VolumeOptions.Subpath`; the create request pins it.
MIN_API: Final = (1, 45)
API_PREFIX: Final = "/v1.45"
#: Where the manager sees the volume or directory holding `shared/` and `conv/<key>/`,
#: and the one holding `<key>/` checkpoint directories. `SelfInfo.mounts` is keyed by these.
RUN_MOUNT: Final = "/run/daimon-pool"
CHECKPOINT_MOUNT: Final = "/var/lib/daimon/checkpoints"
#: Where a conversation container sees them.
HOME_TARGET: Final = "/home/harness"
CONV_TARGET: Final = "/run/daimon/conv"
POOL_TARGET: Final = "/run/daimon/pool"
CHECKPOINT_TARGET: Final = "/var/lib/daimon/checkpoints"

POOL_LABEL: Final = "daimon.pool"
KEY_LABEL: Final = "daimon.pool.key"
NONCE_LABEL: Final = "daimon.pool.nonce"
STOP_GRACE_S: Final = 10
LOG_TAIL: Final = 40
#: A subset of Docker's default capabilities, what the supervisor needs and no more.
CAPABILITIES: Final = ("CHOWN", "DAC_OVERRIDE", "FOWNER", "KILL", "SETUID", "SETGID")
#: `/dev/shm`, the one tmpfs tools can write, whose bytes no disk limit sees: Docker's usual
#: size, set here so an Engine's `default-shm-size` cannot raise it toward the memory limit.
SHM_BYTES: Final = 64 << 20

_KEY = re.compile(r"sh-[0-9a-f]{40}")
_NONCE = re.compile(r"[A-Za-z0-9]{1,64}")
_PROJECT = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.-]*")
_COMPOSE_PROJECT: Final = "com.docker.compose.project"
_DEFAULT_HOST: Final = "unix:///var/run/docker.sock"


class PoolRuntimeError(Exception):
    """The runtime refused or failed a request; the message names the call, not any request body."""


@dataclass(frozen=True)
class Mount:
    """One of the manager's own mounts: a named volume, or a host directory."""

    kind: Literal["volume", "bind"]
    source: str


@dataclass(frozen=True)
class SelfInfo:
    image: str
    project: str
    mounts: Mapping[str, Mount]
    log_config: Mapping[str, JsonValue]


@dataclass(frozen=True)
class Instance:
    key: str
    nonce: str
    running: bool
    image: str = ""  # the image id it runs


@dataclass(frozen=True)
class Limits:
    memory_mb: int
    cpus: float
    pids: int


Instances = list[Instance]
Keys = list[str]


class Runtime(Protocol):
    async def self_info(self) -> SelfInfo: ...

    async def start(self, key: str, nonce: str, env: Mapping[str, str], limits: Limits) -> None: ...

    async def list(self) -> Instances:
        """This project's labelled containers, running or not."""
        ...

    async def remove(self, key: str) -> None:
        """Stop and delete the container; the volume stays. Absent is fine."""
        ...

    async def volumes(self) -> Keys:
        """Keys of this project's labelled volumes."""
        ...

    async def drop_volume(self, key: str) -> None:
        """Delete the key's home volume. Absent is fine."""
        ...

    async def logs(self, key: str) -> str:
        """The last lines the container wrote, for a start failure; empty when it is absent."""
        ...


def own_container(mountinfo: str, hostname: str) -> str:
    """The manager's own container id, from the hostname file Docker mounts into it; its
    hostname when that is not found (a `hostname:` setting changes only the hostname)."""
    found = re.search(r"/containers/([0-9a-f]{64})/hostname ", mountinfo)
    return found.group(1) if found else hostname


def check_key(key: str) -> str:
    if not _KEY.fullmatch(key):
        raise PoolRuntimeError("a conversation key is 'sh-' and 40 hex characters")
    return key


def check_nonce(nonce: str) -> str:
    if not _NONCE.fullmatch(nonce):
        raise PoolRuntimeError("a nonce is 1 to 64 letters and digits")
    return nonce


class _Labelled(BaseModel):
    model_config = ConfigDict(extra="ignore")
    labels: dict[str, str] | None = Field(default=None, alias="Labels")


class _Listed(_Labelled):
    state: str = Field(alias="State")
    image_id: str = Field(default="", alias="ImageID")


class _Volume(_Labelled):
    pass


class _Volumes(BaseModel):
    model_config = ConfigDict(extra="ignore")
    volumes: list[_Volume] | None = Field(default=None, alias="Volumes")


class _Version(BaseModel):
    model_config = ConfigDict(extra="ignore")
    api_version: str = Field(alias="ApiVersion")


class _MountInfo(BaseModel):
    model_config = ConfigDict(extra="ignore")
    kind: str = Field(alias="Type")
    name: str | None = Field(default=None, alias="Name")
    source: str = Field(default="", alias="Source")
    destination: str = Field(alias="Destination")


class _HostConfig(BaseModel):
    model_config = ConfigDict(extra="ignore")
    log_config: dict[str, JsonValue] | None = Field(default=None, alias="LogConfig")


class _Inspected(BaseModel):
    model_config = ConfigDict(extra="ignore")
    image: str = Field(alias="Image")
    name: str = Field(alias="Name")
    config: _Labelled = Field(alias="Config")
    host_config: _HostConfig = Field(alias="HostConfig")
    mounts: list[_MountInfo] = Field(alias="Mounts")


def docker_client(
    host: str = _DEFAULT_HOST,
    *,
    ca: Path | None = None,
    cert: Path | None = None,
    key: Path | None = None,
) -> httpx.AsyncClient:
    """A client for `unix://<path>`, or `tcp://<host:port>` with all three TLS files."""
    url = urlsplit(host)
    if url.scheme == "unix":
        transport = httpx.AsyncHTTPTransport(uds=url.path)
        return httpx.AsyncClient(transport=transport, base_url="http://docker", timeout=120)
    if url.scheme != "tcp" or not (ca and cert and key):
        raise PoolRuntimeError("a remote Docker host needs tcp:// and all three TLS files")
    context = ssl.create_default_context(cafile=str(ca))
    context.load_cert_chain(str(cert), str(key))
    return httpx.AsyncClient(base_url=f"https://{url.netloc}", verify=context, timeout=120)


def docker_client_from_env(environ: Mapping[str, str]) -> httpx.AsyncClient:
    """`DOCKER_HOST`; for tcp, the TLS files in the Docker CLI's `DOCKER_CERT_PATH`."""
    directory = Path(environ["DOCKER_CERT_PATH"]) if "DOCKER_CERT_PATH" in environ else None
    return docker_client(
        environ.get("DOCKER_HOST", _DEFAULT_HOST),
        ca=directory / "ca.pem" if directory else None,
        cert=directory / "cert.pem" if directory else None,
        key=directory / "key.pem" if directory else None,
    )


def _api_version(text: str) -> tuple[int, ...]:
    try:
        return tuple(int(part) for part in text.split("."))
    except ValueError:
        raise PoolRuntimeError(f"Docker reported an unreadable API version {text!r}") from None


class DockerRuntime:
    """Engine API 1.45 or newer. `hostname` names the manager's own container (`own_container`)."""

    def __init__(self, client: httpx.AsyncClient, *, hostname: str) -> None:
        self.client = client
        self.hostname = hostname
        self._info: SelfInfo | None = None

    async def _call(
        self,
        method: str,
        path: str,
        *,
        params: Mapping[str, str] | None = None,
        body: Mapping[str, JsonValue] | None = None,
        accept: tuple[int, ...] = (),
    ) -> httpx.Response:
        reply = await self.client.request(method, path, params=params, json=body)
        if reply.status_code >= 400 and reply.status_code not in accept:
            detail = ""
            with suppress(ValueError, KeyError, TypeError):
                detail = str(reply.json()["message"])[:300]
            raise PoolRuntimeError(f"docker {method} {path}: {reply.status_code} {detail}")
        return reply

    async def self_info(self) -> SelfInfo:
        """Inspect the manager's own container. Refuses an Engine older than API 1.45."""
        version = _Version.model_validate((await self._call("GET", "/version")).json())
        if _api_version(version.api_version) < MIN_API:
            raise PoolRuntimeError(
                f"Docker Engine API {version.api_version} found; the pool needs 1.45 or newer"
            )
        reply = await self._call("GET", f"{API_PREFIX}/containers/{self.hostname}/json")
        inspected = _Inspected.model_validate(reply.json())
        labels = inspected.config.labels or {}
        project = labels.get(_COMPOSE_PROJECT) or inspected.name.lstrip("/")
        if not _PROJECT.fullmatch(project):
            raise PoolRuntimeError("the Compose project name has characters Docker names reject")
        mounts = {
            m.destination: Mount("volume" if m.kind == "volume" else "bind", m.name or m.source)
            for m in inspected.mounts
            if m.kind in ("volume", "bind")
        }
        log_config = inspected.host_config.log_config or {}
        self._info = SelfInfo(inspected.image, project, mounts, log_config)
        return self._info

    async def _own(self) -> SelfInfo:
        return self._info or await self.self_info()

    def _mount(
        self, info: SelfInfo, held: str, target: str, subpath: str, *, read_only: bool = False
    ) -> dict[str, JsonValue]:
        """A mount of `subpath` below the manager's own mount at `held`."""
        if (mount := info.mounts.get(held)) is None:
            raise PoolRuntimeError(f"the manager has nothing mounted at {held}")
        if mount.kind == "bind":
            return {
                "Type": "bind",
                "Source": f"{mount.source.rstrip('/')}/{subpath}",
                "Target": target,
                "ReadOnly": read_only,
            }
        return {
            "Type": "volume",
            "Source": mount.source,
            "Target": target,
            "ReadOnly": read_only,
            "VolumeOptions": {"Subpath": subpath},
        }

    def _name(self, info: SelfInfo, key: str) -> str:
        return f"{info.project}-conv-{check_key(key)}"

    def _volume(self, info: SelfInfo, key: str) -> str:
        return f"{info.project}_conv_{check_key(key)}"

    def create_body(
        self, info: SelfInfo, key: str, nonce: str, env: Mapping[str, str], limits: Limits
    ) -> dict[str, JsonValue]:
        """The whole create request: fixed template plus key, nonce, environment and limits."""
        check_key(key)
        check_nonce(nonce)
        memory = limits.memory_mb << 20
        host: dict[str, JsonValue] = {
            "NetworkMode": "none",
            "CapDrop": ["ALL"],
            "CapAdd": list(CAPABILITIES),
            "SecurityOpt": ["no-new-privileges:true"],
            "Memory": memory,
            "MemorySwap": memory,
            "NanoCpus": int(limits.cpus * 1e9),
            "PidsLimit": limits.pids,
            "ShmSize": SHM_BYTES,
            "RestartPolicy": {"Name": "no"},
            "LogConfig": dict(info.log_config),
            "Mounts": [
                {
                    "Type": "volume",
                    "Source": self._volume(info, key),
                    "Target": HOME_TARGET,
                    "VolumeOptions": {"Labels": {POOL_LABEL: info.project, KEY_LABEL: key}},
                },
                self._mount(info, RUN_MOUNT, CONV_TARGET, f"conv/{key}"),
                self._mount(info, RUN_MOUNT, POOL_TARGET, "shared", read_only=True),
                self._mount(info, CHECKPOINT_MOUNT, CHECKPOINT_TARGET, key),
            ],
        }
        if not info.log_config:
            del host["LogConfig"]
        return {
            "Image": info.image,
            "Labels": {POOL_LABEL: info.project, KEY_LABEL: key, NONCE_LABEL: nonce},
            "Env": [f"{name}={value}" for name, value in env.items()],
            "HostConfig": host,
        }

    async def start(self, key: str, nonce: str, env: Mapping[str, str], limits: Limits) -> None:
        info = await self._own()
        body = self.create_body(info, key, nonce, env, limits)
        name = self._name(info, key)
        await self._call(
            "POST", f"{API_PREFIX}/containers/create", params={"name": name}, body=body
        )
        try:
            await self._call("POST", f"{API_PREFIX}/containers/{name}/start")
        except (PoolRuntimeError, httpx.HTTPError):
            await self.remove(key)
            raise

    async def list(self) -> Instances:
        info = await self._own()
        filters = json.dumps({"label": [f"{POOL_LABEL}={info.project}"]})
        reply = await self._call(
            "GET", f"{API_PREFIX}/containers/json", params={"all": "1", "filters": filters}
        )
        found: Instances = []
        for item in TypeAdapter(list[_Listed]).validate_python(reply.json()):
            labels = item.labels or {}
            if KEY_LABEL in labels:
                nonce = labels.get(NONCE_LABEL, "")
                found.append(
                    Instance(labels[KEY_LABEL], nonce, item.state == "running", item.image_id)
                )
        return found

    async def remove(self, key: str) -> None:
        name = self._name(await self._own(), key)
        await self._call(
            "POST",
            f"{API_PREFIX}/containers/{name}/stop",
            params={"t": str(STOP_GRACE_S)},
            accept=(304, 404),
        )
        await self._call("DELETE", f"{API_PREFIX}/containers/{name}", accept=(404,))

    async def volumes(self) -> Keys:
        info = await self._own()
        filters = json.dumps({"label": [f"{POOL_LABEL}={info.project}"]})
        reply = await self._call("GET", f"{API_PREFIX}/volumes", params={"filters": filters})
        listed = _Volumes.model_validate(reply.json()).volumes or []
        return [v.labels[KEY_LABEL] for v in listed if v.labels and KEY_LABEL in v.labels]

    async def drop_volume(self, key: str) -> None:
        name = self._volume(await self._own(), key)
        await self._call("DELETE", f"{API_PREFIX}/volumes/{name}", accept=(404,))

    async def logs(self, key: str) -> str:
        name = self._name(await self._own(), key)
        params = {"stdout": "1", "stderr": "1", "tail": str(LOG_TAIL)}
        reply = await self._call(
            "GET", f"{API_PREFIX}/containers/{name}/logs", params=params, accept=(404,)
        )
        data, text = reply.content if reply.status_code == 200 else b"", bytearray()
        while len(data) >= 8:  # frames: stream byte, three zero bytes, big-endian length
            size = int.from_bytes(data[4:8])
            text += data[8 : 8 + size]
            data = data[8 + size :]
        return text.decode(errors="replace")


#: Starts whatever stands in for a container and returns the function that stops it.
Launcher = Callable[[str, Mapping[str, str]], Awaitable[Callable[[], Awaitable[None]]]]


async def _no_launch(key: str, env: Mapping[str, str]) -> Callable[[], Awaitable[None]]:
    async def stop() -> None: ...

    return stop


@dataclass
class _Fake:
    nonce: str
    env: Mapping[str, str]
    limits: Limits
    running: bool
    stop: Callable[[], Awaitable[None]]
    image: str


@dataclass
class FakeRuntime:
    """In-memory runtime for tests. `launcher` runs the stand-in for a started container, for
    instance the harness app on a Unix socket; it gets the key and the environment `start` was
    given, and returns the function that stops it."""

    launcher: Launcher = _no_launch
    info: SelfInfo = field(
        default_factory=lambda: SelfInfo("sha256:fake", "daimon", {}, {"Type": "json-file"})
    )
    containers: dict[str, _Fake] = field(default_factory=dict[str, _Fake])
    volume_keys: set[str] = field(default_factory=set[str])

    async def self_info(self) -> SelfInfo:
        return self.info

    async def start(self, key: str, nonce: str, env: Mapping[str, str], limits: Limits) -> None:
        check_key(key)
        check_nonce(nonce)
        if key in self.containers:
            raise PoolRuntimeError(f"a container for {key} already exists")
        stop = await self.launcher(key, env)
        self.containers[key] = _Fake(nonce, dict(env), limits, True, stop, self.info.image)
        self.volume_keys.add(key)

    async def list(self) -> Instances:
        return [Instance(key, c.nonce, c.running, c.image) for key, c in self.containers.items()]

    async def remove(self, key: str) -> None:
        if (gone := self.containers.pop(check_key(key), None)) is not None:
            await gone.stop()

    async def volumes(self) -> Keys:
        return sorted(self.volume_keys)

    async def drop_volume(self, key: str) -> None:
        self.volume_keys.discard(check_key(key))

    async def logs(self, key: str) -> str:
        return ""

    async def crash(self, key: str) -> None:
        """The container dies and stays listed as stopped, as after a crash."""
        fake = self.containers[key]
        fake.running = False
        await fake.stop()
