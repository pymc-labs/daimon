"""The pool manager: one container per conversation, behind one authenticated host app.

`python -m daimon_harness pool` runs `main()`. The host app checks the harness token, works out the
conversation key itself from the `session_id` query, starts that conversation's container on
demand and forwards the request over the container's Unix socket with the container's own bearer.
The manager serves the session-less routes itself. Containers come from the runtime's fixed
template: nothing a request carries reaches it.

Provider keys stay in the manager. A container's provider file points each provider at the
manager's pass-through, which takes the container's own derived token, allows only the provider's
one model route (and its usage lookup) and adds the key on the way upstream. A container may ask
only for the models its conversation's turns named, and look up only the generations its own
requests produced.
"""

from __future__ import annotations

import asyncio
import contextlib
import fcntl
import hmac
import json
import logging
import os
import secrets
import shutil
import signal
import socket
import stat
import time
from collections.abc import (
    AsyncIterator,
    Awaitable,
    Callable,
    Iterable,
    Iterator,
    Mapping,
    Set,
)
from contextlib import AsyncExitStack
from dataclasses import dataclass, field, replace
from decimal import Decimal
from pathlib import Path
from typing import Annotated, Any, Final, Literal, cast
from urllib.parse import urlsplit
from uuid import uuid4

import httpcore
import httpx
import uvicorn
from fastapi import Depends, FastAPI, Header, HTTPException
from fastapi import Path as PathParam
from fastapi.responses import JSONResponse, Response, StreamingResponse
from mux.drivers.selfhosted.transport import sandbox_id
from mux.drivers.selfhosted.wire import (
    IF_ROOM,
    CompleteRequest,
    CompleteResponse,
    HealthResponse,
    ModelEntry,
    ModelsResponse,
)
from pydantic import JsonValue
from starlette.requests import Request
from starlette.types import Receive, Scope, Send

from .__main__ import DEFAULT_LISTEN, listen_options
from .auth import Authenticator
from .catalog import Catalog, ModelsUnavailableError
from .completions import CompleteRefused, Completions
from .egress_forward import EGRESS_PORT, TUNNELS
from .errors import HarnessError
from .isolation import can_switch_uid, protect_process
from .pool_egress import Destination, allowlist, serve_egress
from .pool_keys import derive, load_secret
from .pool_runtime import (
    CHECKPOINT_MOUNT,
    CHECKPOINT_TARGET,
    CONV_TARGET,
    POOL_TARGET,
    RUN_MOUNT,
    DockerRuntime,
    Limits,
    PoolRuntimeError,
    Runtime,
    check_key,
    docker_client_from_env,
    own_container,
)
from .providers import Provider, ProviderRegistry, UnknownModelError, load_registry
from .relay import (
    LOOKUP_FIELDS,
    LOOKUP_TIMEOUT_S,
    LOOP_HEADERS,
    MAX_BODY_BYTES,
    ROUTES,
    SETTLE_FOR_S,
    USAGE_UNKNOWN,
    VIDEO_BODY_BYTES,
    fields,
    forward,
    lookups,
    parse,
    provider_auth,
    settle,
)
from .runtime import disk_limit
from .service import COMPLETE_TIMEOUT, MODELS_TIMEOUT_S, capabilities

logger = logging.getLogger("daimon_harness.pool")

SERVICE_UID: Final = 10000
HOME: Final = Path("/home/harness")
SOCKET_NAME: Final = "harness.sock"
CONNECT_TIMEOUT_S: Final = 5.0
READY_TIMEOUT_S: Final = 5.0
IDLE_CHECK_S: Final = 30.0
SWEEP_S: Final = 3600.0
RETAIN_S: Final = 86400.0
REFILL_S: Final = 5.0
SPARE_KEEP_S: Final = 3600.0  # a container reads its model list once, when it starts
RETRY_AFTER_S: Final = "3"  # a caller's few retries then answer its person in seconds
PROXY: Final = f"http://127.0.0.1:{EGRESS_PORT}"
REQUEST_HEADERS: Final = ("accept", "content-type", "x-daimon-mcp-authorization")
RESPONSE_HEADERS: Final = ("content-type", "cache-control", "retry-after", "x-accel-buffering")
REGISTRY_NAME: Final = "providers.json"
GENERATIONS_KEPT: Final = 50_000  # the most generation ids one conversation keeps
# A generation stays askable as long as the relay looks it up (`SETTLE_FOR_S`).
GENERATION_KEEP_S: Final = SETTLE_FOR_S
MODEL_REQUESTS: Final = 16  # one conversation's open model requests: its loop and its workers
BUSY_GRACE_S: Final = 900.0  # past a turn's deadline, for its stop, cleanup and upload

State = Literal["idle", "busy", "broken"]


def _setting(
    environ: Mapping[str, str],
    name: str,
    default: float,
    *,
    whole: bool = False,
    zero: bool = False,
) -> float:
    try:
        value = float(environ.get(name) or default)
    except ValueError:
        raise RuntimeError(f"{name} must be a number") from None
    if value < 0 or (value == 0 and not zero) or (whole and not value.is_integer()):
        kind = f"{'0 or ' if zero else ''}a positive {'whole ' if whole else ''}number"
        raise RuntimeError(f"{name} must be {kind}")
    return value


@dataclass(frozen=True)
class PoolConfig:
    idle_s: float = 900
    max_running: int = 4
    spare: int = 0  # containers kept started for the next new conversations
    memory_mb: int = 2048
    cpus: float = 1.0
    pids: int = 512
    keep_days: float = 30
    run_root: Path = Path(RUN_MOUNT)
    checkpoint_root: Path = Path(CHECKPOINT_MOUNT)
    start_timeout_s: float = 60.0
    poll_s: float = 0.05
    egress_allow: frozenset[Destination] = frozenset()

    @property
    def homes(self) -> tuple[Path, Path]:
        """Where `Pool.home` is kept: twice, so losing one volume loses no conversation."""
        return self.run_root / "homes", self.checkpoint_root / "homes"

    @classmethod
    def from_env(cls, environ: Mapping[str, str]) -> PoolConfig:
        try:
            allow = allowlist(environ.get("HARNESS_POOL_EGRESS_ALLOW", ""))
        except ValueError as exc:
            raise RuntimeError(str(exc)) from None
        return cls(
            idle_s=_setting(environ, "HARNESS_POOL_IDLE_S", 900),
            max_running=int(_setting(environ, "HARNESS_POOL_MAX_RUNNING", 4, whole=True)),
            spare=int(_setting(environ, "HARNESS_POOL_SPARE", 1, whole=True, zero=True)),
            memory_mb=int(_setting(environ, "HARNESS_POOL_MEMORY_MB", 2048, whole=True)),
            cpus=_setting(environ, "HARNESS_POOL_CPUS", 1.0),
            pids=int(_setting(environ, "HARNESS_POOL_PIDS", 512, whole=True)),
            keep_days=_setting(environ, "HARNESS_POOL_KEEP_DAYS", 30),
            egress_allow=allow,
        )


def passed_environment(environ: Mapping[str, str]) -> dict[str, str]:
    """The operator's MCP credentials, Daimon MCP address and disk limit, which every
    conversation inherits. Read once, before the manager clears its own environment; a bad
    limit stops the manager."""
    passed = {
        n: v
        for n, v in environ.items()
        if n.startswith("HARNESS_MCP_CRED_") or n == "HARNESS_DAIMON_MCP_URL"
    }
    return passed | {"HARNESS_DISK_MB": str(disk_limit(environ) >> 20)}


def container_env(secret: bytes, key: str, nonce: str, passed: Mapping[str, str]) -> dict[str, str]:
    """A conversation container's whole environment. Its tokens are derived for this key and
    this start; the manager's own token is never among them."""
    proxies = {
        "HTTP_PROXY": PROXY,
        "HTTPS_PROXY": PROXY,
        "http_proxy": PROXY,
        "https_proxy": PROXY,
        "NO_PROXY": "127.0.0.1,localhost",
        "no_proxy": "127.0.0.1,localhost",
    }
    return {
        **passed,
        "HARNESS_SESSION_MODE": "single",
        "HARNESS_LOOP": "pi",
        "HARNESS_TOKEN": derive(secret, "harness", key, nonce),
        "HARNESS_POOL_TOKEN": derive(secret, "pool", key, nonce),
        "HARNESS_LISTEN": f"unix:{CONV_TARGET}/{SOCKET_NAME}",
        "HARNESS_POOL_SOCKET": f"{POOL_TARGET}/pool.sock",
        "HARNESS_EGRESS_SOCKET": f"{POOL_TARGET}/egress.sock",
        "HARNESS_CHECKPOINT_DIR": CHECKPOINT_TARGET,
        "HARNESS_CHECKPOINT_KEEP": "1",
        **proxies,
        "HARNESS_TOOL_ENV": json.dumps(proxies),
    }


def upstream_base(provider: Provider) -> str:
    """The upstream host and path, which a container's base URL ends with: pi's compatibility
    checks match on them, as they do outside the pool."""
    upstream = urlsplit(provider.base_url)
    return upstream.netloc.rpartition("@")[2] + upstream.path.rstrip("/")


def derived_provider(
    provider: Provider, models: list[ModelEntry], key: str, quiet: Callable[[str], str | None]
) -> JsonValue:
    """`provider` as a conversation sees it: the manager's pass-through for its base URL, the
    conversation's pool token for its key, the manager's model list, no headers."""
    own = [entry for entry in models if entry.provider == provider.id]
    listed: list[JsonValue] = [
        entry.model_dump(mode="json", exclude={"provider", "price", "hosts"}, exclude_none=True)
        | {
            "id": entry.id.partition("/")[2],
            "price": None
            if entry.price is None
            else entry.price.model_dump(mode="json", exclude={"source"}, exclude_none=True),
        }
        for entry in own
    ]
    return {
        "id": provider.id,
        "api": provider.api,
        "base_url": f"http://pool/p/{key}/{provider.id}/{upstream_base(provider)}",
        "key_env": "HARNESS_POOL_TOKEN",
        "auth": "bearer",
        "headers": {},
        "price": provider.price,
        "model": listed,
        "defaults": provider.defaults.model_dump(mode="json", exclude_none=True),
        "web_search_tool": dict(provider.web_search_tool) if provider.web_search_tool else None,
        "web_search_price": provider.web_search_price,
        "host_choice": provider.host_choice,
        "quiet_efforts": {
            entry.id.partition("/")[2]: effort for entry in own if (effort := quiet(entry.id))
        },
    }


def write_registry(
    directory: Path,
    key: str,
    registry: ProviderRegistry,
    models: list[ModelEntry],
    quiet: Callable[[str], str | None],
) -> dict[str, str]:
    """Write the conversation's provider file into `directory` (a directory its container can
    write, so never through a link it may have left there) and return the variable naming it."""
    document = {
        "default": registry.default,
        "provider": [derived_provider(p, models, key, quiet) for p in registry.providers.values()],
    }
    path = directory / REGISTRY_NAME
    path.unlink(missing_ok=True)
    descriptor = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o644)
    with os.fdopen(descriptor, "w", encoding="utf-8") as file:
        json.dump(document, file)
    return {"HARNESS_PROVIDERS_FILE": f"{CONV_TARGET}/{REGISTRY_NAME}"}


def _write(path: Path, text: str) -> None:
    """Write a manager-only file whole and on the disk, or not at all."""
    temporary = path.with_suffix(".tmp")
    with temporary.open("w") as file:
        file.write(text)
        file.flush()
        os.fsync(file.fileno())
    temporary.replace(path)


def _keys(directory: Path) -> set[str]:
    found: set[str] = set()
    for path in directory.iterdir():
        with contextlib.suppress(PoolRuntimeError):
            found.add(check_key(path.name))
    return found


@dataclass
class Conversation:
    key: str
    lock: asyncio.Lock = field(default_factory=asyncio.Lock)
    nonce: str | None = None  # set while the manager tracks a container for the key
    client: httpx.AsyncClient | None = None
    last_seen: float = 0.0
    in_flight: int = 0
    model_requests: int = 0  # open through the pass-through
    named: Named | None = None  # loaded on first use


@dataclass
class Named:
    """What a conversation's own requests named: the models its turns asked for (qualified ids),
    the generations its model requests produced in the last `GENERATION_KEEP_S` (id: when
    named), when its turns' deadlines have all passed, and the turns that set it (id: until).
    Kept on disk, so a restarted manager still knows them."""

    models: set[str] = field(default_factory=set[str])
    generations: dict[str, float] = field(default_factory=dict[str, float])
    busy_until: float = 0.0
    turns: dict[str, float] = field(default_factory=dict[str, float])


class _SocketOnly(httpcore.AsyncNetworkBackend):
    """Connects to the Unix socket at the path itself, never through a link: a container can
    replace its own socket's path, for example with a link to the Docker socket."""

    def __init__(self) -> None:
        self.anyio = cast(httpcore.AsyncNetworkBackend, httpcore.AnyIOBackend())

    async def connect_unix_socket(
        self,
        path: str,
        timeout: float | None = None,
        socket_options: Iterable[httpcore.SOCKET_OPTION] | None = None,
    ) -> httpcore.AsyncNetworkStream:
        try:
            descriptor = os.open(path, os.O_PATH | os.O_NOFOLLOW)
        except OSError as exc:
            raise httpcore.ConnectError(type(exc).__name__) from None
        try:
            if not stat.S_ISSOCK(os.fstat(descriptor).st_mode):
                raise httpcore.ConnectError("not a socket")
            return await self.anyio.connect_unix_socket(
                f"/proc/self/fd/{descriptor}", timeout, socket_options
            )
        finally:
            os.close(descriptor)

    async def sleep(self, seconds: float) -> None:
        await self.anyio.sleep(seconds)


class _SocketTransport(httpx.AsyncHTTPTransport):
    def __init__(self, path: Path) -> None:
        super().__init__()
        self._pool = httpcore.AsyncConnectionPool(uds=str(path), network_backend=_SocketOnly())


class _Relayed(StreamingResponse):
    """A streamed answer whose `done` runs however it ends: finished, cut by the client, or
    never started."""

    def __init__(
        self,
        content: AsyncIterator[bytes],
        done: Callable[[], Awaitable[None]],
        *,
        status_code: int,
        headers: Mapping[str, str],
    ) -> None:
        super().__init__(content, status_code=status_code, headers=headers)
        self.done = done

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        try:
            await super().__call__(scope, receive, send)
        finally:
            await self.done()


class Pool:
    """The conversations and their containers. A key's lock covers its start and removal.

    A spare is a container started under a random key before anyone needs it, so it holds nobody's
    data. A new conversation takes one for good: `home` maps the conversation's key to the
    spare's, which names its container, volume and directories from then on."""

    def __init__(
        self,
        runtime: Runtime,
        config: PoolConfig,
        secret: bytes,
        catalog: Catalog,
        passed: Mapping[str, str],
        clock: Callable[[], float],
        upstream: httpx.AsyncClient,
        keys: Mapping[str, Mapping[str, str]],
    ) -> None:
        self.runtime = runtime
        self.config = config
        self.secret = secret
        self.catalog = catalog
        self.registry = catalog.registry
        self.upstream = upstream  # the pass-through's client to the real providers
        self.keys = keys  # each provider's key headers
        self.passed = dict(passed)
        self.clock = clock
        self.limits = Limits(config.memory_mb, config.cpus, config.pids)
        self.conversations: dict[str, Conversation] = {}
        self.starting: set[str] = set()
        self.reread: asyncio.Task[Response] | None = None  # the last read nobody waits for
        self.capacity = asyncio.Lock()
        self.homes: dict[str, str] = {}  # conversation key -> the key of what serves it
        self.spares: set[str] = set()  # started, or starting, and nobody's yet
        self.refilling: asyncio.Task[None] | None = None  # the start of a spare

    def completions(self, root: Path, client: httpx.AsyncClient) -> Completions:
        """The side-call engine, on the service's rules: the pi loop's capabilities, and the
        effort each model takes for none."""
        return Completions(
            root,
            self.registry,
            client,
            self.keys,
            capabilities("pi", self.registry),
            quiet_effort=self.catalog.quiet_effort,
        )

    def conversation(self, key: str) -> Conversation:
        if (found := self.conversations.get(key)) is None:
            found = self.conversations[key] = Conversation(check_key(key))
        return found

    def running(self) -> list[Conversation]:
        return [c for c in self.conversations.values() if c.nonce is not None]

    def slots(self) -> set[str]:
        """Slots taken: containers running or being started."""
        return {c.key for c in self.running()} | self.starting

    def used(self) -> int:
        return len(self.slots())

    def wanted_spares(self) -> int:
        """Spares to keep: never the only slot."""
        return min(self.config.spare, self.config.max_running - 1)

    def active_keys(self) -> set[str]:
        """Keys with a tracked container, or being started or removed now."""
        return {k for k, c in self.conversations.items() if c.nonce is not None or c.lock.locked()}

    def directories(self, key: str) -> tuple[Path, Path]:
        return self.config.run_root / "conv" / key, self.config.checkpoint_root / key

    def home(self, key: str, *, claim: bool = False) -> str:
        """The key of the container, volume and directories that serve conversation `key`. With
        `claim`, one that has none yet takes a spare, or keeps its own key for good. Never
        yields, so two requests cannot settle it differently."""
        if (found := self.homes.get(key)) is not None:
            return found
        if not claim:
            return key
        home = key
        if self.spares and not any(path.exists() for path in self.directories(key)):
            # A started one first; a request waits for one still starting on its lock.
            home = min(self.spares, key=lambda k: self.conversation(k).lock.locked())
            self.spares.remove(home)
            written: list[Path] = []
            try:
                for homes in self.config.homes:
                    _write(homes / key, home)
                    written.append(homes / key)
            except BaseException:  # no half-written record, and the spare is still nobody's
                for path in written:
                    path.unlink(missing_ok=True)
                self.spares.add(home)
                raise
            logger.info("pool.spare_taken key=%s home=%s", key, home)
        self.homes[key] = home
        return home

    async def refill(self) -> None:
        """Start the spares that are missing, in free slots only."""
        while len(self.spares) < self.wanted_spares() and self.used() < self.config.max_running:
            key = f"sh-{secrets.token_hex(20)}"
            self.spares.add(key)
            self.refilling = asyncio.create_task(self.start_spare(self.conversation(key)))
            try:
                await asyncio.wait({self.refilling})
            finally:
                self.refilling.cancel()
            if self.refilling.cancelled() or self.refilling.exception() is not None:
                return  # `start` logged why; the next pass tries again

    async def start_spare(self, spare: Conversation) -> None:
        try:
            async with spare.lock:
                await self.start(spare, if_room=True)
        except BaseException:
            if spare.key in self.spares:  # else a conversation took it, and starts it itself
                self.spares.remove(spare.key)
                await self.discard(spare)
            raise

    async def discard(self, spare: Conversation) -> None:
        """Remove a spare nobody took, with its volume and directories."""
        self.spares.discard(spare.key)
        async with spare.lock:
            try:
                await self.drop(spare)
                await self.runtime.drop_volume(spare.key)
            except (PoolRuntimeError, httpx.HTTPError) as exc:  # `sweep` and `retain` finish it
                logger.warning("pool.discard_failed key=%s error=%s", spare.key, exc)
                return
            for directory in self.directories(spare.key):
                shutil.rmtree(directory, ignore_errors=True)
        self.conversations.pop(spare.key, None)

    async def yield_spare(self, key: str) -> None:
        """Give the slot of spare `key` to a conversation. The caller holds the capacity lock."""
        spare = self.conversation(key)
        self.spares.remove(key)
        if spare.lock.locked() and self.refilling is not None:
            self.refilling.cancel()
            await asyncio.wait({self.refilling})
        await self.discard(spare)

    def named(self, conversation: Conversation) -> Named:
        if conversation.named is None:
            try:
                path = self.config.run_root / "named" / conversation.key
                kept: dict[str, Any] = json.loads(path.read_text())
            except FileNotFoundError:
                kept = {}
            conversation.named = Named(
                set(kept.get("models", [])),
                dict(kept.get("generations", {})),
                kept.get("busy_until", 0),
                dict(kept.get("turns", {})),
            )
        return conversation.named

    def name(
        self,
        conversation: Conversation,
        models: Set[str] = frozenset(),
        generations: list[str | None] | None = None,
        busy_until: float = 0.0,
        turn_id: str | None = None,
    ) -> None:
        """Add to what the conversation's requests named, and keep it in its manager-only file.
        A turn's `busy_until` is kept by `turn_id`; older generations and ended turns go."""
        named, now = self.named(conversation), self.clock()
        new = [g for g in dict.fromkeys(generations or []) if g and g not in named.generations]
        if models <= named.models and not new and busy_until <= named.busy_until:
            return
        named.models |= models
        kept_since = now - GENERATION_KEEP_S
        fresh = {g: at for g, at in named.generations.items() if at > kept_since}
        fresh.update(dict.fromkeys(new, now))
        named.generations = dict(list(fresh.items())[-GENERATIONS_KEPT:])
        named.busy_until = max(named.busy_until, busy_until)
        named.turns = {t: until for t, until in named.turns.items() if until > now}
        if turn_id is not None:
            named.turns[turn_id] = busy_until
        path = self.config.run_root / "named" / conversation.key
        kept = {
            "models": sorted(named.models),
            "generations": named.generations,
            "busy_until": named.busy_until,
            "turns": named.turns,
        }
        path.with_suffix(".tmp").write_text(json.dumps(kept))
        path.with_suffix(".tmp").replace(path)

    def name_turn(self, key: str, body: bytes) -> None:
        """Record the model a turn names and how long it may keep the container busy: queued
        after the turns before it, its deadline and `BUSY_GRACE_S` for the end of the turn. A
        retry of the same turn adds no time."""
        conversation = self.conversation(key)
        turn = parse(body) or {}
        model, limits, turn_id = turn.get("model"), turn.get("limits"), turn.get("turn_id")
        deadline = (
            cast(Mapping[str, object], limits).get("deadline_s")
            if isinstance(limits, dict)
            else None
        )
        busy_until, named = 0.0, self.named(conversation)
        if not isinstance(turn_id, str) or turn_id in named.turns:
            turn_id = None
        elif isinstance(deadline, int | Decimal):
            start = max(named.busy_until, self.clock())
            busy_until = start + float(deadline) + BUSY_GRACE_S
        try:
            resolved = self.registry.resolve(model) if isinstance(model, str) else None
        except UnknownModelError:
            resolved = None  # the container refuses the turn
        models: set[str] = set() if resolved is None else {resolved.qualified_id}
        self.name(conversation, models, busy_until=busy_until, turn_id=turn_id)

    def connect(self, conversation: Conversation, nonce: str) -> None:
        socket_path = self.directories(conversation.key)[0] / SOCKET_NAME
        token = derive(self.secret, "harness", conversation.key, nonce)
        conversation.nonce = nonce
        conversation.client = httpx.AsyncClient(
            transport=_SocketTransport(socket_path),
            base_url="http://conversation",
            headers={"Authorization": f"Bearer {token}"},
            timeout=httpx.Timeout(None, connect=CONNECT_TIMEOUT_S),
        )
        conversation.last_seen = self.clock()

    async def acquire(
        self, key: str, *, start: bool = True, if_room: bool = False
    ) -> Conversation | None:
        """The key's conversation with one more request in flight, started first if `start`
        (`if_room` as in `start`). None when it has no container and `start` is
        false."""
        conversation = self.conversation(key)
        async with conversation.lock:
            if conversation.nonce is None:
                if not start:
                    return None
                await self.start(conversation, if_room=if_room)
            conversation.in_flight += 1
            conversation.last_seen = self.clock()
            return conversation

    def release(self, conversation: Conversation) -> None:
        conversation.in_flight -= 1
        conversation.last_seen = self.clock()

    async def start(self, conversation: Conversation, *, if_room: bool = False) -> None:
        """Start a container and wait until it is ready, removing another one from a full pool.
        With `if_room` it removes no conversation's and leaves the pool's last free slot to a
        person, if the pool has more than one; spares are not counted, for they give way. A spare
        itself takes any free slot. The caller holds the key's lock."""
        key, most = conversation.key, self.config.max_running
        async with self.capacity:
            spares = self.spares & self.slots()
            if key in self.spares:
                if self.used() >= most:
                    raise self.full(key)
            elif if_room and self.used() - len(spares) >= max(1, most - 1):
                raise self.full(key)
            elif self.used() >= most:
                await (self.yield_spare(spares.pop()) if spares else self.evict(key))
            self.starting.add(key)
        try:
            for directory in self.directories(key):
                directory.mkdir(mode=0o700, exist_ok=True)
                os.utime(directory)
            nonce = secrets.token_hex(16)
            env = container_env(self.secret, key, nonce, self.passed)
            try:
                models = (await self.catalog.get()).models
            except ModelsUnavailableError:
                models = []  # the container then uses each provider's defaults
            env |= write_registry(
                self.directories(key)[0], key, self.registry, models, self.catalog.quiet_effort
            )
            try:
                await self.runtime.remove(key)  # one a failed removal left holds the name
                await settle(self.runtime.start(key, nonce, env, self.limits))
            except (PoolRuntimeError, httpx.HTTPError) as exc:
                logger.warning("pool.start_failed key=%s error=%s", key, exc)
                raise HTTPException(status_code=503, detail="pool_start_failed") from None
            self.connect(conversation, nonce)
            if not await self.wait_ready(conversation):
                tail = ""
                with contextlib.suppress(PoolRuntimeError, httpx.HTTPError):
                    tail = await self.runtime.logs(key)
                logger.warning("pool.start_failed key=%s error=not ready log=%r", key, tail)
                await self.drop(conversation)
                raise HTTPException(status_code=503, detail="pool_start_failed")
        except asyncio.CancelledError:
            with contextlib.suppress(PoolRuntimeError, httpx.HTTPError):  # a later start removes it
                await self.drop(conversation)
            raise
        finally:
            self.starting.discard(key)

    async def wait_ready(self, conversation: Conversation) -> bool:
        assert conversation.client is not None
        try:
            async with asyncio.timeout(self.config.start_timeout_s):
                while True:
                    with contextlib.suppress(httpx.TransportError):
                        reply = await conversation.client.get("/readiness", timeout=READY_TIMEOUT_S)
                        if reply.status_code == 200:
                            return True
                    await asyncio.sleep(self.config.poll_s)
        except TimeoutError:
            return False

    async def state(self, conversation: Conversation) -> State:
        assert conversation.client is not None
        try:
            reply = await conversation.client.get("/readiness", timeout=READY_TIMEOUT_S)
        except httpx.TimeoutException:
            return "busy"  # slow, not gone: never remove a container for being slow
        except httpx.TransportError:
            return "broken"
        if reply.status_code != 200:
            return "broken"  # a container that needs replacing answers 503
        try:
            busy = reply.json()["busy"]
        except (ValueError, TypeError, KeyError, IndexError):
            return "broken"  # not the harness's answer
        return "idle" if busy is False else "busy"

    def overdue(self, conversation: Conversation) -> bool:
        """Every turn's deadline has passed, so a container still busy (or too slow to say) is
        stuck."""
        return self.clock() > self.named(conversation).busy_until

    def full(self, key: str) -> HTTPException:
        logger.warning("pool.start_refused key=%s error=pool_full", key)
        return HTTPException(
            status_code=503, detail="pool_full", headers={"Retry-After": RETRY_AFTER_S}
        )

    async def evict(self, key: str) -> None:
        """Make room for a person's `key`: stop the read nobody waits for, if one runs, else
        remove the least recently used container that is idle or overdue, else refuse with
        `pool_full`. The caller holds the capacity lock."""
        if self.reread is not None and not self.reread.done():
            self.reread.cancel()
            await asyncio.wait({self.reread})
            if self.used() < self.config.max_running:
                return
        candidates = [c for c in self.running() if not c.in_flight]
        for victim in sorted(candidates, key=lambda c: c.last_seen):
            if victim.lock.locked():
                continue  # its holder may be a start waiting for the capacity lock held here
            async with victim.lock:  # free, so taken without yielding
                if victim.nonce is None or victim.in_flight:
                    continue
                if await self.state(victim) != "busy" or self.overdue(victim):
                    await self.drop(victim)
                    return
        raise self.full(key)

    async def drop(self, conversation: Conversation) -> None:
        """Remove the key's container; its volume stays. The caller holds the key's lock."""
        try:
            await settle(self.runtime.remove(conversation.key))
        finally:
            if conversation.client is not None:
                await conversation.client.aclose()
            conversation.nonce = None
            conversation.client = None

    async def remove(self, key: str) -> None:
        conversation = self.conversation(key)
        async with conversation.lock:
            if conversation.nonce is not None:
                await self.drop(conversation)

    async def reap(self) -> None:
        """Remove containers idle, or overdue, for `idle_s` (a third of it while no slot is free
        for a missing spare), any that stopped answering or need replacing, and old spares."""
        for conversation in sorted(self.running(), key=lambda c: c.last_seen):
            spare = conversation.key in self.spares
            starved = len(self.spares) < self.wanted_spares() and (
                self.used() >= self.config.max_running
            )
            idle_s = self.config.idle_s / 3 if starved else self.config.idle_s
            if conversation.lock.locked():
                continue
            async with conversation.lock:
                if conversation.nonce is None:
                    continue
                state = await self.state(conversation)
                quiet = self.clock() - conversation.last_seen > (SPARE_KEEP_S if spare else idle_s)
                done = state == "idle" or self.overdue(conversation)
                gone = state == "broken" or (done and quiet and not conversation.in_flight)
                spare = conversation.key in self.spares  # it may have been taken meanwhile
                if gone and not spare:
                    await self.drop(conversation)
            if gone and spare:
                await self.discard(conversation)

    async def adopt(self) -> None:
        """After a manager restart: keep running containers of the manager's own image, remove
        the rest, so an upgrade replaces every container. Then read which conversations a spare
        serves, forgetting those whose data `retain` deleted."""
        image = (await self.runtime.self_info()).image
        for instance in await self.runtime.list():
            if instance.running and instance.nonce and instance.image == image:
                self.connect(self.conversation(instance.key), instance.nonce)
                continue
            try:
                await self.runtime.remove(instance.key)
            except (PoolRuntimeError, httpx.HTTPError) as exc:
                # A start or the hourly sweep removes it later; the manager must come up.
                logger.warning("pool.adopt_failed key=%s error=%s", instance.key, exc)
        for key in await self.runtime.volumes():  # a directory is how `home` knows a conversation
            self.directories(key)[0].mkdir(mode=0o700, parents=True, exist_ok=True)
        for homes in self.config.homes:
            for key in _keys(homes):
                home = (homes / key).read_text()
                if any(path.exists() for path in self.directories(home)):
                    self.homes[key] = home
                else:
                    (homes / key).unlink()

    async def sweep(self) -> None:
        """Remove what no conversation owns: labelled containers that stopped or that the manager
        does not track, and run directories without a volume. A volume without a run directory
        gets one back, so retention ages it out instead of losing it with the run volume.

        Each key is decided under its lock, so no start runs meanwhile: an untracked container
        is then one nobody starts, and a listed one with another nonce was already replaced."""
        for instance in await self.runtime.list():
            conversation = self.conversation(instance.key)
            async with conversation.lock:
                if conversation.nonce is None:
                    await self.runtime.remove(instance.key)
                elif conversation.nonce == instance.nonce and not instance.running:
                    await self.drop(conversation)
        directories = _keys(self.config.run_root / "conv")
        volumes = set(await self.runtime.volumes())
        for key in volumes ^ directories:
            conversation = self.conversation(key)
            async with conversation.lock:
                if conversation.nonce is not None:
                    continue
                if key in volumes:
                    self.directories(key)[0].mkdir(mode=0o700, exist_ok=True)
                else:
                    shutil.rmtree(self.directories(key)[0], ignore_errors=True)
        for conversation in self.running():
            for directory in self.directories(conversation.key):
                os.utime(directory)

    async def retain(self) -> None:
        """Delete the volume, run directory, checkpoints and named file of conversations unused
        for `keep_days`. Use is the newest mtime of the three, the directories touched while
        running."""
        cutoff = self.clock() - self.config.keep_days * 86400
        named = self.config.run_root / "named"
        known = _keys(self.config.run_root / "conv") | _keys(self.config.checkpoint_root)
        for key in (known | _keys(named)) - self.active_keys():
            conversation = self.conversation(key)
            async with conversation.lock:  # a start touches the directories under it
                if conversation.nonce is not None:
                    continue
                paths = (*self.directories(key), named / key)
                present = [path for path in paths if path.exists()]
                if present and max(path.stat().st_mtime for path in present) < cutoff:
                    await self.runtime.drop_volume(key)
                    for path in present:
                        if path.is_dir():
                            shutil.rmtree(path)
                        else:
                            path.unlink()
                    conversation.named = None

    async def stop(self) -> None:
        await asyncio.gather(*(self.discard(self.conversation(key)) for key in set(self.spares)))
        await asyncio.gather(*(self.remove(c.key) for c in self.running()))

    async def restart(
        self, conversation: Conversation, nonce: str | None, *, if_room: bool = False
    ) -> None:
        """Start the container again if the one `nonce` names is gone: killed from outside,
        crashed, or out of memory."""
        async with conversation.lock:
            if conversation.nonce is not None:
                if conversation.nonce != nonce or await self.state(conversation) != "broken":
                    return  # another request started it, or it answers again
                with contextlib.suppress(PoolRuntimeError, httpx.HTTPError):
                    await self.drop(conversation)  # `start` removes it again, or reports why not
            await self.start(conversation, if_room=if_room)

    async def send(self, conversation: Conversation, request: Request) -> httpx.Response:
        assert conversation.client is not None
        headers = {n: v for n in REQUEST_HEADERS if (v := request.headers.get(n)) is not None}
        query = f"?{request.url.query}" if request.url.query else ""
        upstream = conversation.client.build_request(
            request.method,
            request.url.path + query,
            headers=headers,
            content=request.stream() if request.method == "POST" else None,
        )
        return await conversation.client.send(upstream, stream=True)

    async def forward(
        self, conversation: Conversation, request: Request, *, if_room: bool = False
    ) -> _Relayed:
        """Send the request to the conversation's container with its bearer, and stream the
        answer back unchanged. Releases the conversation when the answer ends."""
        nonce = conversation.nonce
        try:
            try:
                reply = await self.send(conversation, request)
            except httpx.ConnectError:  # nothing was sent, so sending it again runs it once
                await self.restart(conversation, nonce, if_room=if_room)
                reply = await self.send(conversation, request)
        except BaseException as exc:  # a cut upload too, or its slot is never given back
            self.release(conversation)
            if not isinstance(exc, httpx.TransportError):
                raise
            logger.warning(
                "pool.forward_failed key=%s error=%s", conversation.key, type(exc).__name__
            )
            raise HTTPException(status_code=503, detail="conversation_unavailable") from None
        released = False

        async def close() -> None:
            nonlocal released
            if not released:
                released = True
                self.release(conversation)
                await reply.aclose()

        return _Relayed(
            reply.aiter_raw(),
            close,
            status_code=reply.status_code,
            headers={n: v for n in RESPONSE_HEADERS if (v := reply.headers.get(n)) is not None},
        )

    async def read_if_room(self, key: str, request: Request) -> Response:
        """A read nobody waits for: one at a time in the pool, and `evict` may stop it. Its
        answer is read whole, so a stopped one is refused and never cut."""

        async def read() -> Response:
            conversation = await self.acquire(key, if_room=True)
            assert conversation is not None
            reply = await self.forward(conversation, request, if_room=True)
            try:
                body = b"".join([cast(bytes, chunk) async for chunk in reply.body_iterator])
            finally:
                await reply.done()
            return Response(body, reply.status_code, reply.headers)

        if self.reread is not None and not self.reread.done():
            raise self.full(key)
        self.reread = task = asyncio.create_task(read())
        await asyncio.wait({task})
        if task.cancelled():
            raise self.full(key)
        return task.result()

    def provider_for(
        self, request: Request, key: str, provider: str
    ) -> tuple[Conversation, Provider]:
        """The conversation and the provider a container's request names, once its own pool
        token is checked."""
        conversation = self.conversations.get(key)
        presented = request.headers.get("authorization", "").removeprefix("Bearer ")
        if (
            conversation is None
            or conversation.nonce is None
            or not hmac.compare_digest(
                derive(self.secret, "pool", key, conversation.nonce).encode(), presented.encode()
            )
        ):
            raise HTTPException(status_code=401, detail="unauthorized")
        if (target := self.registry.providers.get(provider)) is None:
            raise HTTPException(status_code=404, detail="not_found")
        return conversation, target

    async def usage_lookup(self, request: Request, key: str, provider: str, rest: str) -> Response:
        """A container's lookup of what one of its cut requests cost (`relay.look_up`): one
        `id`, the provider's key added, and only the fields the lookup reads passed back."""
        conversation, target = self.provider_for(request, key, provider)
        ids = request.query_params.getlist("id")
        if (
            target.usage_lookup is None
            or rest != f"{upstream_base(target)}/{target.usage_lookup}"
            or len(ids) != 1
            or not ids[0]
        ):
            raise HTTPException(status_code=404, detail="not_found")
        named_at = self.named(conversation).generations.get(ids[0])
        if named_at is None or named_at <= self.clock() - GENERATION_KEEP_S:
            logger.warning("pool.lookup_refused key=%s provider=%s", key, target.id)
            raise HTTPException(status_code=403, detail="generation_not_requested")
        try:
            found = await self.upstream.get(
                target.base_url.rstrip("/") + "/" + target.usage_lookup,
                params={"id": ids[0]},
                headers=self.keys.get(target.id, {}),
                timeout=LOOKUP_TIMEOUT_S,
            )
        except httpx.HTTPError:
            raise HTTPException(status_code=502, detail="upstream_unavailable") from None
        if found.status_code != 200:
            raise HTTPException(status_code=404, detail="not_found")
        record = fields((parse(found.content) or {}).get("data"))
        data = {name: record[name] for name in LOOKUP_FIELDS if name in record}
        return Response(json.dumps({"data": data}, default=str), media_type="application/json")

    async def pass_through(self, request: Request, key: str, provider: str, rest: str) -> Response:
        """Send a container's model request to its provider with the provider's key, and stream
        the answer back. One audit line per request; nothing here bills (the container's own
        usage events do)."""
        conversation, target = self.provider_for(request, key, provider)
        if rest != f"{upstream_base(target)}/{ROUTES[target.api]}":
            raise HTTPException(status_code=404, detail="not_found")
        body = bytearray()
        async for chunk in request.stream():
            body += chunk
            if len(body) > MAX_BODY_BYTES + VIDEO_BODY_BYTES:  # the relay attached the clips
                raise HTTPException(status_code=413, detail="request_too_large")
        document = parse(bytes(body)) or {}
        found, fallbacks = document.get("model"), document.get("models", [])
        model = found if isinstance(found, str) else ""
        asked: list[object] = [found]
        asked += cast(list[object], fallbacks) if isinstance(fallbacks, list) else [fallbacks]
        named = self.named(conversation).models
        if not all(isinstance(m, str) and f"{target.id}/{m}" in named for m in asked):
            logger.warning(
                "pool.model_refused key=%s provider=%s model=%r", key, target.id, model[:128]
            )
            raise HTTPException(status_code=403, detail="model_not_requested")
        usage: list[Mapping[str, JsonValue]] = []

        async def emit(kind: str, data: dict[str, JsonValue]) -> None:
            if kind == "usage":
                usage.append(data)

        request_id = str(uuid4())

        async def audit(status: int) -> None:
            if (late := lookups.get(request_id)) is not None:
                await late  # the estimate of a request without usage; no lookup here
            data: Mapping[str, JsonValue] = usage[0] if usage else {}
            logger.info(
                "pool.model_request key=%s provider=%s model=%r status=%s input_tokens=%s "
                "cached_input_tokens=%s output_tokens=%s cost_usd=%s estimated=%s",
                key,
                target.id,
                model[:128],
                status,
                *(data.get(f) for f in ("input_tokens", "cached_input_tokens", "output_tokens")),
                data.get("cost_usd"),
                data.get("estimated") is True,
            )

        if conversation.model_requests >= MODEL_REQUESTS:
            logger.warning("pool.model_refused key=%s provider=%s too_many", key, target.id)
            raise HTTPException(status_code=429, detail="too_many_requests")
        conversation.model_requests += 1
        stack = AsyncExitStack()
        try:
            reply = await stack.enter_async_context(
                forward(
                    self.upstream,
                    replace(target, usage_lookup=None),  # the container looks it up itself
                    self.keys.get(target.id, {}),
                    model,
                    bytes(body),
                    emit,
                    query=request.url.query,
                    headers={n: v for n in LOOP_HEADERS if (v := request.headers.get(n))},
                    conversation=key,  # the relay hashes it; nothing the container sends is used
                    request_id=request_id,
                )
            )
        except BaseException as exc:
            conversation.model_requests -= 1
            if not isinstance(exc, HarnessError):
                raise
            await audit(502)
            raise HTTPException(
                status_code=502,
                detail="upstream_unavailable",
                headers={USAGE_UNKNOWN: "1"} if exc.sent else None,
            ) from None
        self.name(conversation, generations=[reply.generation_id])
        closed = False

        async def close() -> None:
            nonlocal closed
            if not closed:
                closed = True
                conversation.model_requests -= 1
                await stack.aclose()
                await audit(reply.status)

        async def answer() -> AsyncIterator[bytes]:
            try:
                with contextlib.suppress(httpx.HTTPError):
                    # Cut short: the container's own meter finds no usage and says so.
                    async for chunk in reply.chunks():
                        yield chunk
            finally:
                self.name(conversation, generations=[reply.meter.generation_id])

        headers = {"content-type": reply.content_type}
        if reply.generation_id:  # the container's own meter looks a cut request up by it
            headers["x-generation-id"] = reply.generation_id
        if after := reply.upstream.headers.get("retry-after"):  # the container tries again
            headers["retry-after"] = after
        return _Relayed(answer(), close, status_code=reply.status, headers=headers)


def create_pool_apps(
    pool: Pool, completions: Completions, auth: Authenticator, version: str
) -> tuple[FastAPI, FastAPI]:
    """The host app (C3, for Daimon) and the conversation app (served to containers)."""
    listed = sorted(capabilities("pi", pool.registry))  # as a fresh conversation container

    async def authenticate(authorization: Annotated[str | None, Header()] = None) -> None:
        await auth.verify(authorization)

    def key_of(request: Request) -> str:
        """The conversation key, from the one `session_id` query, which a session path matches."""
        given = request.query_params.getlist("session_id")
        if len(given) != 1 or not given[0]:
            raise HTTPException(status_code=400, detail="session_required")
        path_session = request.path_params.get("session_id")
        if path_session is not None and path_session != given[0]:
            raise HTTPException(status_code=400, detail="session_mismatch")
        return sandbox_id(given[0])

    async def health(request: Request) -> Response:
        """A running conversation answers for itself; otherwise the manager answers as a fresh
        container would, without starting one."""
        if "session_id" in request.query_params:
            conversation = await pool.acquire(pool.home(key_of(request)), start=False)
            if conversation is not None:
                return await pool.forward(conversation, request)
        body = HealthResponse(version=version, capabilities=listed)
        return JSONResponse(body.model_dump(mode="json"))

    async def models() -> ModelsResponse:
        if "providers" not in listed:
            raise HTTPException(status_code=404, detail="unsupported_capability")
        try:
            return await pool.catalog.get()
        except ModelsUnavailableError:
            raise HTTPException(status_code=503, detail="models_unavailable") from None

    async def complete(request: CompleteRequest) -> CompleteResponse:
        try:
            return await completions.complete(request)
        except CompleteRefused as exc:
            raise HTTPException(status_code=exc.status, detail=exc.detail) from None

    async def complete_state(
        request_id: Annotated[str, PathParam(pattern=r"^[A-Za-z0-9_-]{1,128}$")],
    ) -> CompleteResponse:
        if (known := completions.lookup(request_id)) is None:
            raise HTTPException(status_code=404, detail="unknown_request")
        return known

    async def conversation_route(request: Request) -> Response:
        key = pool.home(key_of(request), claim=True)
        if request.method == "POST" and request.url.path == "/v0/turns":
            pool.name_turn(key, await request.body())  # before any model request of the turn
        if request.query_params.get(IF_ROOM) == "true":
            return await pool.read_if_room(key, request)
        conversation = await pool.acquire(key)
        assert conversation is not None
        return await pool.forward(conversation, request)

    async def readiness() -> dict[str, bool]:
        return {"ready": True}

    host = FastAPI(docs_url=None, redoc_url=None, openapi_url=None)
    secured = [Depends(authenticate)]
    host.add_api_route("/v0/healthz", health, methods=["GET"], dependencies=secured)
    host.add_api_route("/v0/models", models, methods=["GET"], dependencies=secured)
    host.add_api_route("/v0/complete", complete, methods=["POST"], dependencies=secured)
    host.add_api_route(
        "/v0/complete/{request_id}", complete_state, methods=["GET"], dependencies=secured
    )
    # Each starts the container, reads too: events, outputs, working files and cancels need
    # the journal in its volume, and Daimon reads a stopped reply's late usage from those events.
    for path, method in (
        ("/v0/turns", "POST"),
        ("/v0/turns/{turn_id}/actions", "POST"),
        ("/v0/turns/{turn_id}/cancel", "POST"),
        ("/v0/turns/{turn_id}/input", "POST"),
        ("/v0/sessions/{session_id}/events", "GET"),
        ("/v0/sessions/{session_id}/outputs", "GET"),
        ("/v0/sessions/{session_id}/outputs/{output_id}", "GET"),
        ("/v0/sessions/{session_id}/outputs/{output_id}/delete", "POST"),
        ("/v0/sessions/{session_id}/workspace", "GET"),
        ("/v0/sessions/{session_id}/workspace", "POST"),
    ):
        host.add_api_route(path, conversation_route, methods=[method], dependencies=secured)
    host.add_api_route("/readiness", readiness, methods=["GET"])
    conversations = FastAPI(docs_url=None, redoc_url=None, openapi_url=None)
    conversations.add_api_route(
        "/p/{key}/{provider}/{rest:path}", pool.pass_through, methods=["POST"]
    )
    conversations.add_api_route(
        "/p/{key}/{provider}/{rest:path}", pool.usage_lookup, methods=["GET"]
    )
    return host, conversations


def socket_groups(docker_socket: Path | None) -> list[int]:
    """The one group the manager keeps: the Docker socket's. Group 0 is refused, because the
    manager would stay in group root after dropping root."""
    if docker_socket is None:
        return []
    gid = docker_socket.stat().st_gid
    if gid == 0:
        raise RuntimeError(
            f"the Docker socket {docker_socket} belongs to group 0 (root), which would leave the "
            "pool manager in group root; give the socket its own group, such as docker"
        )
    return [gid]


def claim_run_root(run_root: Path) -> None:
    """Hold `run_root`'s lock for the manager's life: a second manager on the same volume, so
    in the same Compose project, would remove this one's containers and volumes."""
    descriptor = os.open(run_root / "manager.lock", os.O_RDWR | os.O_CREAT | os.O_CLOEXEC, 0o600)
    try:
        fcntl.flock(descriptor, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        os.close(descriptor)
        raise RuntimeError("another pool manager runs in this Compose project") from None


def become_service(config: PoolConfig, home: Path, docker_socket: Path | None) -> bytes:
    """Root's part of start-up, then the drop. Makes the manager's directories (service UID,
    0700), loads the pool secret, and switches to the service UID with the Docker socket's group
    as its only group. Changing every UID away from 0 clears all capabilities."""
    if os.geteuid() != 0:
        raise RuntimeError("the pool manager starts as root")
    groups = socket_groups(docker_socket)
    secret = load_secret(home / "pool" / "secret")
    shared, conv = config.run_root / "shared", config.run_root / "conv"
    named = config.run_root / "named"
    for directory in (home, shared, conv, named, config.checkpoint_root, *config.homes):
        directory.mkdir(mode=0o700, parents=True, exist_ok=True)
        os.chown(directory, SERVICE_UID, SERVICE_UID)
        directory.chmod(0o700)
    claim_run_root(config.run_root)
    os.setgroups(groups)
    os.setresgid(SERVICE_UID, SERVICE_UID, SERVICE_UID)
    os.setresuid(SERVICE_UID, SERVICE_UID, SERVICE_UID)
    if can_switch_uid():
        raise RuntimeError("the pool manager kept capabilities after dropping root")
    return secret


class _Server(uvicorn.Server):
    @contextlib.contextmanager
    def capture_signals(self) -> Iterator[None]:
        yield  # `serve` stops both servers on a signal


async def _every(seconds: float, name: str, job: Callable[[], Awaitable[None]]) -> None:
    while True:
        await asyncio.sleep(seconds)
        try:
            await job()
        except Exception as exc:
            # Boundary: a failed pass is retried at the next one, and the manager keeps serving.
            logger.warning("pool.%s_failed error=%s", name, type(exc).__name__)


async def serve(
    pool: Pool,
    completions: Completions,
    auth: Authenticator,
    version: str,
    listen: Mapping[str, Any],
) -> None:
    """Adopt what a previous manager left running, serve both apps and the egress proxy, and on
    SIGTERM or SIGINT remove every conversation container."""
    await pool.runtime.self_info()  # refuses an Engine that is too old before anything listens
    await pool.adopt()
    completions.recover()
    host, conversations = create_pool_apps(pool, completions, auth, version)
    shared = pool.config.run_root / "shared"
    egress = await serve_egress(
        shared / "egress.sock",
        pool.config.egress_allow,
        limit=TUNNELS * pool.config.max_running,  # what every container's forwarder may hold
    )
    pool_socket = shared / "pool.sock"
    pool_socket.unlink(missing_ok=True)
    servers = [
        _Server(uvicorn.Config(host, access_log=False, timeout_graceful_shutdown=10, **listen)),
        _Server(uvicorn.Config(conversations, access_log=False, uds=str(pool_socket))),
    ]

    def stop() -> None:
        for server in servers:
            server.should_exit = True

    loop = asyncio.get_running_loop()
    for number in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(number, stop)
    jobs = [
        asyncio.create_task(_every(REFILL_S, "refill", pool.refill)),
        asyncio.create_task(_every(IDLE_CHECK_S, "reap", pool.reap)),
        asyncio.create_task(_every(SWEEP_S, "sweep", pool.sweep)),
        asyncio.create_task(_every(RETAIN_S, "retain", pool.retain)),
    ]
    try:
        await asyncio.gather(*(server.serve() for server in servers))
    finally:
        for job in jobs:
            job.cancel()
        egress.close()
        await pool.stop()
        await pool.catalog.close()
        await pool.upstream.aclose()
        await completions.close()
        await egress.wait_closed()


def main() -> None:
    environ = os.environ
    config = PoolConfig.from_env(environ)
    try:
        registry = load_registry(environ)
    except ValueError as exc:
        raise RuntimeError(str(exc)) from exc
    # Captured now: `protect_process` clears every token and key from the environment.
    keys = {
        name: environ[name]
        for provider in registry.providers.values()
        if (name := provider.key_env) and name in environ
    }
    auth = Authenticator()
    passed = passed_environment(environ)
    version = environ.get("HARNESS_VERSION", "development")
    listen = listen_options(environ.get("HARNESS_LISTEN") or DEFAULT_LISTEN)
    docker = urlsplit(environ.get("DOCKER_HOST", "unix:///var/run/docker.sock"))
    mountinfo = Path("/proc/self/mountinfo").read_text()
    own = own_container(mountinfo, socket.gethostname())
    runtime = DockerRuntime(docker_client_from_env(environ), hostname=own)
    secret = become_service(config, HOME, Path(docker.path) if docker.scheme == "unix" else None)
    protect_process()
    catalog = Catalog(
        registry,
        HOME / "models-cache.json",
        httpx.AsyncClient(timeout=MODELS_TIMEOUT_S),
        environ=keys,
        ttl_s=float(environ.get("HARNESS_MODELS_TTL_S", "3600")),
    )
    headers = provider_auth(registry, keys)
    # No read timeout: the container's relay holds each request to its turn's deadline.
    # No connection limit: each conversation has its own (`MODEL_REQUESTS`) and none waits.
    upstream = httpx.AsyncClient(
        timeout=httpx.Timeout(None, connect=10.0), limits=httpx.Limits(max_connections=None)
    )
    pool = Pool(runtime, config, secret, catalog, passed, time.time, upstream, headers)
    completions = pool.completions(HOME, httpx.AsyncClient(timeout=COMPLETE_TIMEOUT))
    asyncio.run(serve(pool, completions, auth, version, listen))
