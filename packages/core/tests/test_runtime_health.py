"""Process health windows count transport attempts and emit bounded snapshots."""

import asyncio
import logging
import time
import uuid
from unittest.mock import Mock

import httpx
import pytest
from anthropic import AsyncAnthropic, DefaultAsyncHttpxClient
from daimon.core.config import load_settings
from daimon.core.features.deployment import env_features
from daimon.core.release import current_release
from daimon.core.runtime_health import (
    current_turn_counts,
    log_health_once,
    log_runtime_started,
    runtime_health,
    stall_watch,
    take_anthropic_window,
    take_discord_ratelimit_window,
    track_turn,
)
from daimon.core.skills.rate_limit import SkillsRateLimitedTransport
from sqlalchemy.ext.asyncio import create_async_engine
from structlog.testing import capture_logs


async def test_sdk_retry_counts_each_attempt_and_window_resets() -> None:
    take_anthropic_window()
    attempts = 0

    def respond(request: httpx.Request) -> httpx.Response:
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            return httpx.Response(
                429,
                json={"type": "error", "error": {"type": "rate_limit_error"}},
                headers={"retry-after": "0", "anthropic-ratelimit-requests-remaining": "3"},
                request=request,
            )
        return httpx.Response(
            200,
            json={"data": [], "has_more": False},
            headers={"anthropic-ratelimit-requests-remaining": "5"},
            request=request,
        )

    transport = SkillsRateLimitedTransport(80, inner=httpx.MockTransport(respond))
    async with AsyncAnthropic(
        api_key="test", max_retries=1, http_client=DefaultAsyncHttpxClient(transport=transport)
    ) as client:
        await client.models.list()
    counts, remaining = take_anthropic_window()
    assert attempts == 2
    assert counts == {"other": {"429": 1, "2xx": 1}}
    assert remaining == {"anthropic-ratelimit-requests-remaining": 3}
    assert take_anthropic_window() == ({}, {})


async def test_health_interval_and_emitted_shape(monkeypatch: pytest.MonkeyPatch) -> None:
    logger = Mock()
    monkeypatch.setattr("daimon.core.runtime_health.structlog.get_logger", lambda: logger)
    engine = create_async_engine("postgresql+asyncpg://test:test@localhost/test")
    try:
        async with runtime_health("test", engine, 0):
            await asyncio.sleep(0.03)
        # Interval zero disables the heartbeat; only the start marker is logged.
        assert [call.args[0] for call in logger.info.call_args_list] == ["runtime.started"]
        async with runtime_health("test", engine, 0.02, lambda: (2, 1)):
            await asyncio.sleep(0.06)
        assert logger.info.call_count >= 1
        (event,) = logger.info.call_args.args
        fields = logger.info.call_args.kwargs
        assert event == "runtime.health"
        assert set(fields) == {
            "process",
            "interval_s",
            "anthropic_responses",
            "anthropic_ratelimit_remaining_min",
            "db_pool",
            "prep_gate",
            "loop_lag_ms",
            "turns_in_flight",
            "turn_queue",
            "selfhosted_harness",
        }
        assert fields["turns_in_flight"] == {"global": 2, "per_tenant_max": 1}
        assert set(fields["db_pool"]) == {"checkedout", "overflow", "size"}
        assert fields["prep_gate"] == {"waiting": 0, "active": 0}
        assert set(fields["loop_lag_ms"]) == {"max", "p95"}
        await log_health_once("test", engine, [4.0, 8.0], lambda: (0, None))
        assert logger.info.call_args.kwargs["loop_lag_ms"] == {"max": 8.0, "p95": 8.0}
    finally:
        await engine.dispose()


@pytest.mark.parametrize("interval_s", [0, 0.02])
async def test_runtime_started_is_logged_once_per_entry_with_process_and_release(
    monkeypatch: pytest.MonkeyPatch, interval_s: float
) -> None:
    monkeypatch.setenv("DAIMON_RELEASE", "abc123")
    current_release.cache_clear()
    engine = create_async_engine("postgresql+asyncpg://test:test@localhost/test")
    try:
        with capture_logs() as logs:
            async with runtime_health("scheduler", engine, interval_s):
                await asyncio.sleep(0.05)
    finally:
        await engine.dispose()
    current_release.cache_clear()
    started = [entry for entry in logs if entry["event"] == "runtime.started"]
    assert started == [
        {
            "event": "runtime.started",
            "log_level": "info",
            "process": "scheduler",
            "release": "abc123",
        }
    ]


async def test_discord_429_routes_and_window_reset(monkeypatch: pytest.MonkeyPatch) -> None:
    take_discord_ratelimit_window()
    logger = Mock()
    monkeypatch.setattr("daimon.core.runtime_health.structlog.get_logger", lambda: logger)
    engine = create_async_engine("postgresql+asyncpg://test:test@localhost/test")
    http_logger = logging.getLogger("discord.http")
    webhook_logger = logging.getLogger("discord.webhook.async_")
    warning = "We are being rate limited. %s %s responded with 429. Retrying in %.2f seconds."
    try:
        async with runtime_health("discord", engine, 0):
            http_logger.warning(42)  # Non-string log messages must not break the request path.
            http_logger.warning(
                warning, "POST", "https://discord.com/api/v10/channels/1/messages/2/threads", 4.0
            )
            http_logger.warning(
                warning, "POST", "https://discord.com/api/v10/channels/1/messages/3/threads", 7.0
            )
            http_logger.warning(
                warning, "POST", "https://discord.com/api/v10/channels/1/messages", 2.0
            )
            http_logger.warning(
                warning, "PATCH", "https://discord.com/api/v10/channels/1/messages/2", 3.0
            )
            http_logger.warning(
                warning, "DELETE", "https://discord.com/api/v10/channels/1/messages/2", 1.0
            )
            webhook_logger.warning(
                "Webhook ID %s is rate limited. Retrying in %.2f seconds.", 30, 1.0
            )
            await log_health_once("discord", engine, [], lambda: (0, None))
            assert logger.info.call_args.kwargs["discord_ratelimits"] == {
                "thread_create": {"count": 2, "max_retry_s": 7.0},
                "message_send": {"count": 1, "max_retry_s": 2.0},
                "message_edit": {"count": 1, "max_retry_s": 3.0},
                "other": {"count": 1, "max_retry_s": 1.0},
                "webhook": {"count": 1, "max_retry_s": 0.0},
            }
            await log_health_once("discord", engine, [], lambda: (0, None))
            assert logger.info.call_args.kwargs["discord_ratelimits"] == {}
        await log_health_once("mcp", engine, [], lambda: (0, None))
        assert "discord_ratelimits" not in logger.info.call_args.kwargs
    finally:
        await engine.dispose()


def test_health_interval_setting_zero(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("DAIMON_DATABASE__URL", "postgresql+asyncpg://test:test@localhost/test")
    monkeypatch.setenv("DAIMON_ANTHROPIC__API_KEY", "test")
    monkeypatch.setenv("DAIMON_OBSERVABILITY__HEALTH_INTERVAL_S", "0")
    assert load_settings(_env_file=None).observability.health_interval_s == 0


def test_turn_counts_are_process_local_and_released() -> None:
    tenant = uuid.uuid4()
    assert current_turn_counts() == (0, 0)
    with track_turn(tenant):
        assert current_turn_counts() == (1, 1)
        with track_turn(tenant):
            assert current_turn_counts() == (2, 2)
    assert current_turn_counts() == (0, 0)


async def test_a_blocked_loop_logs_the_blocking_stack() -> None:
    def block_the_loop() -> None:
        time.sleep(0.5)

    with capture_logs() as logs:
        async with stall_watch(0.1):
            await asyncio.sleep(0.05)
            block_the_loop()
            await asyncio.sleep(0.2)
    stalls = [log for log in logs if log["event"] == "runtime.loop_stalled"]
    assert any(s["stalled_ms"] >= 400 and "in block_the_loop" in s["stack"] for s in stalls)


@pytest.mark.parametrize(
    ("env", "problem"),
    [
        ({"HARNESS_URL": "https://harness.example"}, "harness_token_missing"),
        ({"HARNESS_TOKEN_PRIMARY": "t"}, "harness_url_missing"),
        ({"HARNESS_URL": "https://harness.example", "HARNESS_TOKEN_PRIMARY": "t"}, None),
        ({}, None),
    ],
)
def test_a_half_configured_harness_is_reported_at_startup_unless_switched_off(
    monkeypatch: pytest.MonkeyPatch, env: dict[str, str], problem: str | None
) -> None:
    for name, value in env.items():
        monkeypatch.setenv(f"DAIMON_SELFHOSTED__{name}", value)
    with capture_logs() as logs:
        log_runtime_started("scheduler")
    found = [e["problem"] for e in logs if e["event"] == "selfhosted.harness_misconfigured"]
    assert found == ([] if problem is None else [problem])
    with monkeypatch.context() as off, capture_logs() as logs:
        off.setenv("DAIMON_FEATURES__SELFHOSTED_HARNESS", "off")
        env_features.cache_clear()
        log_runtime_started("scheduler")
    env_features.cache_clear()
    assert [e["event"] for e in logs] == ["runtime.started"]
