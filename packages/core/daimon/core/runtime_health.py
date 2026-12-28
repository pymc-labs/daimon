"""Process-local, windowed health logging for long-running adapters."""

from __future__ import annotations

import asyncio
import logging
import math
import sys
import threading
import time
import traceback
import uuid
from collections import Counter
from collections.abc import AsyncIterator, Callable, Iterator
from contextlib import AsyncExitStack, asynccontextmanager, contextmanager, suppress
from typing import TypedDict, cast

import httpx
import structlog
from daimon.core.release import current_release
from daimon.core.session_preparation_gate import preparation_counts
from daimon.core.turn_queue import take_queue_window
from sqlalchemy.ext.asyncio import AsyncEngine
from sqlalchemy.pool import QueuePool

_responses: Counter[tuple[str, str]] = Counter()
_remaining: dict[str, int] = {}
_turns_by_tenant: Counter[uuid.UUID] = Counter()
_turns_global = 0


class DiscordRateLimitCount(TypedDict):
    count: int
    max_retry_s: float


_discord_ratelimits: dict[str, DiscordRateLimitCount] = {}


def _discord_route(method: str, url: str) -> str:
    path = url.split("?", 1)[0].split("/api/", 1)[-1]
    if method == "POST" and "/messages/" in path and path.endswith("/threads"):
        return "thread_create"
    if method == "POST" and path.endswith("/messages"):
        return "message_send"
    if method == "PATCH" and "/messages/" in path:
        return "message_edit"
    return "other"


class DiscordRateLimitFilter(logging.Filter):
    """Observe discord.py's retry warning without changing its log delivery."""

    def filter(self, record: logging.LogRecord) -> bool:
        if record.name == "discord.webhook.async_" and "is rate limited" in record.getMessage():
            entry = _discord_ratelimits.setdefault("webhook", {"count": 0, "max_retry_s": 0.0})
            entry["count"] += 1
            return True
        if (
            record.name == "discord.http"
            and isinstance(record.msg, str)
            and record.msg.startswith("We are being rate limited.")
            and "Retrying in" in record.msg
            and isinstance(record.args, tuple)
            and len(record.args) >= 3
        ):
            method, url, delay = record.args[:3]
            if isinstance(method, str) and isinstance(url, str) and isinstance(delay, (int, float)):
                route = _discord_route(method, url)
                entry = _discord_ratelimits.setdefault(route, {"count": 0, "max_retry_s": 0.0})
                entry["count"] += 1
                entry["max_retry_s"] = max(entry["max_retry_s"], delay)
        return True


def take_discord_ratelimit_window() -> dict[str, DiscordRateLimitCount]:
    counts = dict(_discord_ratelimits)
    _discord_ratelimits.clear()
    return counts


@contextmanager
def track_turn(tenant_id: uuid.UUID | None) -> Iterator[None]:
    """Track one active observation; callers avoid nesting the same observation."""
    global _turns_global
    _turns_global += 1
    if tenant_id is not None:
        _turns_by_tenant[tenant_id] += 1
    try:
        yield
    finally:
        _turns_global -= 1
        if tenant_id is not None:
            _turns_by_tenant[tenant_id] -= 1
            if not _turns_by_tenant[tenant_id]:
                del _turns_by_tenant[tenant_id]


def current_turn_counts() -> tuple[int, int | None]:
    return _turns_global, max(_turns_by_tenant.values(), default=0)


def _endpoint(path: str) -> str:
    parts = path.strip("/").split("/")
    if parts and parts[0].startswith("v"):
        parts = parts[1:]
    if "messages" in parts:
        return "messages"
    if any(part in {"sessions", "agents", "environments"} for part in parts):
        return "sessions_agents_environments"
    if "skills" in parts:
        return "skills"
    if "files" in parts:
        return "files"
    return "other"


def _status(code: int) -> str:
    if code == 429:
        return "429"
    if code == 529:
        return "529"
    if 200 <= code < 300:
        return "2xx"
    if 400 <= code < 500:
        return "other_4xx"
    if 500 <= code < 600:
        return "5xx"
    return "other"


def record_anthropic_response(request: httpx.Request, response: httpx.Response) -> None:
    """Count one transport response, including responses retried by the SDK."""
    _responses[(_endpoint(request.url.path), _status(response.status_code))] += 1
    for name, value in response.headers.items():
        if name.startswith("anthropic-ratelimit-") and name.endswith("-remaining"):
            try:
                number = int(value)
            except ValueError:
                continue
            _remaining[name] = min(number, _remaining.get(name, number))


def take_anthropic_window() -> tuple[dict[str, dict[str, int]], dict[str, int]]:
    """Return and clear counts and minimum remaining quotas; no await, so atomic on the loop."""
    counts: dict[str, dict[str, int]] = {}
    for (endpoint, status), count in _responses.items():
        counts.setdefault(endpoint, {})[status] = count
    remaining = dict(_remaining)
    _responses.clear()
    _remaining.clear()
    return counts, remaining


def _percentile(values: list[float], fraction: float) -> float:
    if not values:
        return 0.0
    ordered = sorted(values)
    return ordered[math.ceil(len(ordered) * fraction) - 1]


async def log_health_once(
    process: str,
    engine: AsyncEngine,
    lag_samples_ms: list[float],
    turns: Callable[[], tuple[int, int | None]],
    interval_s: float = 30,
) -> None:
    from daimon.core.selfhosted_setup import harness_status

    counts, remaining = take_anthropic_window()
    global_turns, per_tenant_max = turns()
    pool = cast(QueuePool, engine.sync_engine.pool)
    fields: dict[str, object] = dict(
        process=process,
        interval_s=interval_s,
        anthropic_responses=counts,
        anthropic_ratelimit_remaining_min=remaining,
        db_pool={"checkedout": pool.checkedout(), "overflow": pool.overflow(), "size": pool.size()},
        prep_gate=preparation_counts(),
        loop_lag_ms={
            "max": max(lag_samples_ms, default=0.0),
            "p95": _percentile(lag_samples_ms, 0.95),
        },
        turns_in_flight={"global": global_turns, "per_tenant_max": per_tenant_max},
        # Depth now plus the waits of turns started this window (p50/p95/max).
        turn_queue=take_queue_window(),
        selfhosted_harness=harness_status(),
    )
    if process == "discord":
        fields["discord_ratelimits"] = take_discord_ratelimit_window()
    structlog.get_logger().info("runtime.health", **fields)


async def _run_health(
    process: str,
    engine: AsyncEngine,
    interval_s: float,
    turns: Callable[[], tuple[int, int | None]],
) -> None:
    loop = asyncio.get_running_loop()
    samples: list[float] = []
    window_start = loop.time()
    next_probe = loop.time() + 1.0
    next_log = window_start + interval_s
    while True:
        await asyncio.sleep(max(0.0, min(next_probe, next_log) - loop.time()))
        now = loop.time()
        if now >= next_probe:
            samples.append(max(0.0, (now - next_probe) * 1000))
            next_probe = now + 1.0
        if now >= next_log:
            await log_health_once(process, engine, samples, turns, interval_s)
            samples = []
            window_start = now
            next_log = window_start + interval_s


@asynccontextmanager
async def stall_watch(stall_s: float = 1.0) -> AsyncIterator[None]:
    """Log each stall (one callback blocking the loop over `stall_s`): its length and stack."""
    beat, stop = [time.monotonic()], threading.Event()

    async def tick() -> None:
        while True:
            beat[0] = time.monotonic()
            await asyncio.sleep(stall_s / 10)

    def watch(loop_thread: int) -> None:
        stalled, stack = 0.0, ""
        while not stop.wait(stall_s / 4):
            last = beat[0]
            if stalled and last != stalled:
                structlog.get_logger().warning(
                    "runtime.loop_stalled", stalled_ms=round((last - stalled) * 1000), stack=stack
                )
                stalled = 0.0
            if not stalled and time.monotonic() - last > stall_s:
                stalled = last
                frame = sys._current_frames().get(loop_thread)  # pyright: ignore[reportPrivateUsage]
                # Import machinery frames would crowd out the code that imported.
                frames = [
                    f for f in traceback.extract_stack(frame) if not f.filename.startswith("<")
                ]
                stack = "".join(traceback.format_list(frames))

    ticker = asyncio.create_task(tick())
    threading.Thread(target=watch, args=(threading.get_ident(),), daemon=True).start()
    try:
        yield
    finally:
        stop.set()
        ticker.cancel()
        with suppress(asyncio.CancelledError):
            await ticker


def log_runtime_started(process: str) -> None:
    """Once per process start: which process and build, and a half-configured harness."""
    from daimon.core.selfhosted_setup import harness_on, harness_problem

    log = structlog.get_logger()
    log.info("runtime.started", process=process, release=current_release())
    problem = harness_problem()
    if problem is not None and harness_on(None):
        log.warning("selfhosted.harness_misconfigured", process=process, problem=problem)


@asynccontextmanager
async def runtime_health(
    process: str,
    engine: AsyncEngine,
    interval_s: float,
    turns: Callable[[], tuple[int, int | None]] | None = None,
) -> AsyncIterator[None]:
    """Start the process health heartbeat and stall watch; interval zero disables both.

    Logs `runtime.started` and preloads provider runtimes once on entry, whatever the interval.
    """
    # Local: the turn package imports this module.
    from daimon.core.turn.runtimes import preload_channel_runtimes

    log_runtime_started(process)
    await preload_channel_runtimes()
    discord_loggers = (
        [logging.getLogger("discord.http"), logging.getLogger("discord.webhook.async_")]
        if process == "discord"
        else []
    )
    rate_limit_filter = DiscordRateLimitFilter() if discord_loggers else None
    if rate_limit_filter is not None:
        for discord_logger in discord_loggers:
            discord_logger.addFilter(rate_limit_filter)
    task = (
        asyncio.create_task(_run_health(process, engine, interval_s, turns or (lambda: (0, None))))
        if interval_s > 0
        else None
    )
    try:
        async with AsyncExitStack() as stack:
            if interval_s > 0:
                await stack.enter_async_context(stall_watch())
            yield
    finally:
        if rate_limit_filter is not None:
            for discord_logger in discord_loggers:
                discord_logger.removeFilter(rate_limit_filter)
        if task is not None:
            task.cancel()
            with suppress(asyncio.CancelledError):
                await task
