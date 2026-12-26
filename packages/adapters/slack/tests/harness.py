"""Shared construction for Slack adapter tests: a `SlackRuntime` over the
test DB and a fake MA transport, and a `SlackApp` wired for orchestration
tests that drive `_orchestrate` / `_run_thread_turn`.
"""

from __future__ import annotations

import asyncio
import re
from collections.abc import Callable
from decimal import Decimal
from typing import Any
from unittest.mock import MagicMock

import httpx
from anthropic import AsyncAnthropic
from daimon.adapters.slack.app import SlackApp
from daimon.adapters.slack.runtime import SlackRuntime
from daimon.core.config import OutboundSettings, SupportSettings, TurnQueueSettings
from daimon.core.ma_resolver import new_resolver_cache
from daimon.core.scope import DeploymentDefault
from daimon.core.turn.deps import build_turn_deps
from daimon.testing.ma import make_agent_env_echo_handler
from daimon.testing.settings_mock import mock_settings
from daimon.testing.turn_fakes import deps_for
from mux.testing.drivers.anthropic.ma import build_fake_anthropic, make_fake_ma_handler
from pydantic import SecretStr
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker


def build_slack_runtime(
    fernet_key: str,
    db_factory: async_sessionmaker[AsyncSession],
    *,
    anthropic: AsyncAnthropic | None = None,
    settings: MagicMock | None = None,
) -> SlackRuntime:
    """A `SlackRuntime` for handlers that never enter the turn path.

    `settings` is a `MagicMock` (a fresh `mock_settings()` with default support
    settings unless the caller passes its own pre-configured mock) that gets the crypto key; the resolver cache and turn
    deps are stubs. `anthropic` defaults to a fake backed by
    `make_fake_ma_handler`.
    """
    if settings is None:
        settings = mock_settings()
        settings.support = SupportSettings()
    settings.crypto.keys = (SecretStr(fernet_key),)
    return SlackRuntime(
        settings=settings,
        anthropic=anthropic
        if anthropic is not None
        else build_fake_anthropic(make_fake_ma_handler()),
        sessionmaker=db_factory,
        billing_config=None,
        http_client=MagicMock(spec=httpx.AsyncClient),
        resolver_cache=MagicMock(),  # pyright: ignore[reportArgumentType]  # stub, turn path not exercised
        turn_deps=deps_for(),
    )


def make_orchestrate_app(
    sessionmaker: async_sessionmaker[AsyncSession],
    *,
    max_concurrent_turns_per_tenant: int = 3,
    deployment_default: DeploymentDefault | None = None,
    crypto_key: str | None = None,
    app_root_url: str | None = None,
    provider: Callable[[httpx.Request], httpx.Response] | None = None,
) -> tuple[SlackApp, AsyncAnthropic]:
    """Build a SlackApp for orchestration tests.

    Returns (app, anthropic_client). The anthropic client is a real
    AsyncAnthropic backed by `make_agent_env_echo_handler`, which answers the
    agent / environment retrieves `_run_thread_turn` makes when creating a
    session, and the session retrieve a mapping row without a recorded
    configuration triggers.

    ``deployment_default`` defaults to the seeded defaults/config.yaml values
    (agent "daimon", environment "default") so tests without scoped rows
    resolve the same tags a fresh deployment would.

    ``crypto_key`` is None by default; pass one when the test also drives
    ``_handle_app_mention``, whose per-event token decrypt needs a real key.

    ``app_root_url`` is None by default; pass the app root URL when a test needs the
    deployment to be able to mint links (a real signing secret is set alongside it).

    ``provider`` replaces the echo handler as the fake AI service when a test needs
    the turn itself to run against it.
    """
    settings = mock_settings()
    settings.crypto.keys = (SecretStr(crypto_key),) if crypto_key is not None else ()
    settings.slack.max_concurrent_turns_per_tenant = max_concurrent_turns_per_tenant
    settings.turn_queue = TurnQueueSettings()
    settings.outbound = OutboundSettings()
    settings.slack.history_page_limit = 100
    settings.slack.bot_display_name = "daimon"
    settings.mcp.public_url = None
    settings.mcp.app_root_url = app_root_url
    if app_root_url is not None:
        settings.slack.signing_secret = SecretStr("test-signing-secret")
    settings.defaults_root = MagicMock()
    settings.billing.markup = Decimal("1.0")

    anthropic_client = build_fake_anthropic(provider or make_agent_env_echo_handler())
    resolved_deployment_default = (
        deployment_default
        if deployment_default is not None
        else DeploymentDefault(agent_name="daimon", environment_name="default")
    )
    resolver_cache = new_resolver_cache()
    turn_deps = build_turn_deps(
        settings,
        anthropic_client,
        sessionmaker,
        deployment_default=resolved_deployment_default,
        resolver_cache=resolver_cache,
        billing_config=None,
    )

    runtime = SlackRuntime(
        settings=settings,
        anthropic=anthropic_client,
        sessionmaker=sessionmaker,
        billing_config=None,
        http_client=MagicMock(spec=httpx.AsyncClient),
        resolver_cache=resolver_cache,
        turn_deps=turn_deps,
        deployment_default=resolved_deployment_default,
    )
    return SlackApp(runtime=runtime), anthropic_client


_CONVERSATIONS_INFO_PATTERN = re.compile(r"https://slack\.com/api/conversations\.info.*")


def register_conversations_info(mock: Any, *, is_ext_shared: bool) -> None:
    """Answer ``conversations.info`` (GET) with the channel's Slack Connect flag.

    Not registered by default: a test that does not say whether its channel is
    shared gets Slack's lookup failing, which admission treats as "no signal".
    """
    mock.get(  # pyright: ignore[reportUnknownMemberType]
        _CONVERSATIONS_INFO_PATTERN,
        payload={"ok": True, "channel": {"id": "C_ANY", "is_ext_shared": is_ext_shared}},
        repeat=True,
    )


_REPLIES_URL = re.compile(r"https://slack\.com/api/conversations\.replies.*")


def register_thread(
    mock: Any, *, parent: dict[str, Any], replies: list[dict[str, Any]], repeat: bool = True
) -> None:
    """Answer `conversations.replies` for one thread the way Slack does.

    observed 26 Dec 2026 (probes/manual/slack_reply_read.py, a staging workspace):
    asked for the thread's ts with `oldest` and `latest` set to a reply's ts, inclusive,
    `limit=1`, Slack returns the thread's first message and then the reply, two messages;
    if that reply is gone it returns the first message alone. Asked for a reply's own ts
    it returns that reply alone. An unknown ts is `thread_not_found`.
    """
    from aioresponses import CallbackResult

    def answer(url: Any, **_kwargs: Any) -> CallbackResult:
        query = dict(url.query)
        ts = query["ts"]
        if ts == parent["ts"]:
            low = float(query.get("oldest", 0))
            high = float(query.get("latest", "inf"))
            inclusive = query.get("inclusive") in ("1", "true", "True")
            inside = [
                reply
                for reply in replies
                if (low <= float(reply["ts"]) if inclusive else low < float(reply["ts"]))
                and (float(reply["ts"]) <= high if inclusive else float(reply["ts"]) < high)
            ]
            found = [parent, *inside[: int(query.get("limit", 1000))]]
        else:
            found = [reply for reply in replies if reply["ts"] == ts]
            if not found:
                return CallbackResult(
                    payload={"ok": False, "error": "thread_not_found"}, status=200
                )
        return CallbackResult(payload={"ok": True, "messages": found, "has_more": False})

    mock.get(_REPLIES_URL, callback=answer, repeat=repeat)  # pyright: ignore[reportUnknownMemberType]


class _NeverEnds(httpx.AsyncByteStream):
    async def __aiter__(self) -> Any:
        yield b""
        await asyncio.Event().wait()


def streaming_that_never_ends(started: asyncio.Event) -> httpx.Response:
    """An event stream that opens and then says nothing: a turn left running at shutdown."""
    started.set()
    return httpx.Response(200, headers={"content-type": "text/event-stream"}, stream=_NeverEnds())
