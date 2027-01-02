"""Shared fixtures for Slack adapter tests."""

from __future__ import annotations

import asyncio
import dataclasses
import functools
import os
import re
from collections.abc import Awaitable, Callable, Iterator
from typing import Any

import pytest
import yarl
from aioresponses import CallbackResult
from aioresponses import aioresponses as AioResponsesMock
from cryptography.fernet import Fernet
from daimon.adapters.slack.app import SlackApp
from daimon.testing.db import DatabasePreflight
from daimon.testing.db import committing_sessionmaker as committing_sessionmaker
from daimon.testing.db import db_clean as db_clean
from daimon.testing.db import db_committing_engine as db_committing_engine
from daimon.testing.db import db_committing_pool as db_committing_pool
from daimon.testing.db import db_engine as db_engine
from daimon.testing.db import db_nullpool_engine as db_nullpool_engine
from daimon.testing.db import db_schema as db_schema
from daimon.testing.db import db_session as db_session
from daimon.testing.db import db_session_factory as db_session_factory
from daimon.testing.slack_notices import shown_text as shown_text
from slack_sdk.web.async_client import AsyncWebClient

_SLACK_API_BASE = "https://slack.com/api"


# Default ok payload for the POST-JSON chat methods. Exported so tests that
# clear the defaults to stage failures can re-register the identical shape —
# the ts value is load-bearing (tests assert on it as status_ts).
CHAT_OK_PAYLOAD: dict[str, object] = {
    "ok": True,
    "ts": "1000000000.000001",
    "channel": "C_TEST",
}

# Slack API methods that use POST with JSON body (params in body, not query string).
# Exact URL match works for these since params are not in the URL.
_SLACK_POST_JSON_METHODS: tuple[str, ...] = (
    "chat.postMessage",
    "chat.update",
    "chat.postEphemeral",
)

# views.open / views.update / views.push use POST with JSON body but need a
# view-bearing payload so handlers can read resp["view"]["id"].
_SLACK_VIEWS_METHODS: tuple[str, ...] = (
    "views.open",
    "views.update",
    "views.push",
)

# reactions.add uses POST but sends params as query string (params=kwargs in the SDK),
# so the URL has ?channel=...&name=...&timestamp=... and an exact-URL match fails.
_REACTIONS_ADD_PATTERN = re.compile(r"https://slack\.com/api/reactions\.add.*")

# conversations.replies uses GET (http_verb="GET" in the SDK).
# Pattern matches regardless of query params (aioresponses GET requests carry
# params in the URL, so exact-string matching fails with dynamic ts/oldest values).
_CONVERSATIONS_REPLIES_PATTERN = re.compile(r"https://slack\.com/api/conversations\.replies.*")

# users.info uses GET with user= as a query param.
_USERS_INFO_PATTERN = re.compile(r"https://slack\.com/api/users\.info.*")


@dataclasses.dataclass(frozen=True)
class FakeSlackWebClient:
    """Transport-level AsyncWebClient fake backed by aioresponses.

    A real ``AsyncWebClient`` instance whose underlying aiohttp calls are
    intercepted by an active ``aioresponses`` context — no method-level
    ``AsyncMock`` on ``client.*`` is used.  This mirrors the
    ``build_stub_anthropic`` / ``httpx.MockTransport`` discipline for the
    Anthropic SDK, adapted for Slack's aiohttp transport.

    Attributes:
        client: Real ``AsyncWebClient(token="xoxb-test")``.  Use for API
                calls in tests; the SDK's own request building and response
                parsing run for every call.
        mock:   Active ``aioresponses`` context.  Inspect ``mock.requests``
                (a dict keyed by ``(method, yarl.URL)``) to assert what was
                sent.  Register per-test responses with ``mock.post(...)``.
    """

    client: AsyncWebClient
    mock: AioResponsesMock  # aioresponses.core.aioresponses — ships py.typed

    def _forget(self, method: str) -> yarl.URL:
        """Drop the canned answer of a Slack method, for a test's own; its URL."""
        url = yarl.URL(f"{_SLACK_API_BASE}/{method}")
        for key, found in list(self.mock._matches.items()):  # pyright: ignore[reportPrivateUsage]
            if getattr(found, "url_or_pattern", None) == url:
                del self.mock._matches[key]  # pyright: ignore[reportPrivateUsage]
        return url

    def fail(self, method: str, error: Exception) -> None:
        """Every call of `method` ends in this transport error instead of an answer."""
        self.mock.post(self._forget(method), exception=error, repeat=True)  # pyright: ignore[reportUnknownMemberType]

    def answer(
        self, method: str, payload: object, *, content_type: str = "application/json"
    ) -> None:
        """Every call of `method` gets this answer instead of the canned one."""
        self.mock.post(  # pyright: ignore[reportUnknownMemberType]
            self._forget(method), payload=payload, content_type=content_type, repeat=True
        )

    def answer_with(self, method: str, answers: Callable[..., Awaitable[CallbackResult]]) -> None:
        """Every call of `method` is answered by `answers`."""
        self.mock.post(self._forget(method), callback=answers, repeat=True)  # pyright: ignore[reportUnknownMemberType]

    def hold_post_answers(self) -> asyncio.Event:
        """Answer `chat.postMessage` only once the returned event is set.

        synthetic: Slack shows a posted message at once and a person can press its buttons
        while the poster still waits for the answer to the post call. This is the only
        delay the stand-in invents; the hang it exposes was never seen outside CI."""
        url = self._forget("chat.postMessage")
        release = asyncio.Event()

        async def late(_url: object, **_: object) -> CallbackResult:
            await release.wait()
            return CallbackResult(payload=CHAT_OK_PAYLOAD)

        self.mock.post(url, callback=late, repeat=True)  # pyright: ignore[reportUnknownMemberType]
        return release


def register_slack_defaults(mock: AioResponsesMock) -> None:
    """Register canned ok=True responses for the Slack API methods.

    POST methods are registered with exact URLs; GET / query-param endpoints
    use re.compile patterns to handle dynamic query-string variation.

    views.open / views.update / views.push get a view-bearing payload
    (``{"ok": True, "view": {"id": "V_TEST", "hash": "H_TEST"}}``) so
    handlers can read ``resp["view"]["id"]`` in tests.

    users.info gets a default non-admin payload; per-test overrides can
    re-register with ``mock.get(_USERS_INFO_PATTERN, payload=...)``.
    """
    for method in _SLACK_POST_JSON_METHODS:
        mock.post(  # pyright: ignore[reportUnknownMemberType]  # aioresponses url param is Pattern[Unknown]
            f"{_SLACK_API_BASE}/{method}",
            payload=CHAT_OK_PAYLOAD,
            repeat=True,
        )
    # auth.test carries the bot's own user id, mirroring the real API — the
    # mention gate resolves it once per workspace.
    mock.post(  # pyright: ignore[reportUnknownMemberType]
        f"{_SLACK_API_BASE}/auth.test",
        payload={"ok": True, "user_id": "U_BOT"},
        repeat=True,
    )
    # views methods return a view object so handlers can read resp["view"]["id"].
    for method in _SLACK_VIEWS_METHODS:
        mock.post(  # pyright: ignore[reportUnknownMemberType]
            f"{_SLACK_API_BASE}/{method}",
            payload={"ok": True, "view": {"id": "V_TEST", "hash": "H_TEST"}},
            repeat=True,
        )
    # reactions.add sends params as query string (params=kwargs in SDK), not JSON body.
    mock.post(  # pyright: ignore[reportUnknownMemberType]
        _REACTIONS_ADD_PATTERN,
        payload={"ok": True},
        repeat=True,
    )
    # conversations.replies is GET with params in the query string.
    mock.get(  # pyright: ignore[reportUnknownMemberType]
        _CONVERSATIONS_REPLIES_PATTERN,
        payload={"ok": True, "messages": [], "has_more": False},
        repeat=True,
    )
    # users.info is GET with user= in the query string; default payload is a
    # non-admin member so tests that don't override get the fail-closed baseline.
    mock.get(  # pyright: ignore[reportUnknownMemberType]
        _USERS_INFO_PATTERN,
        callback=_default_users_info,
        repeat=True,
    )


# The workspace hosting the app in the turn under test. The default users.info
# payload names it as the user's own workspace, so a turn's requester is a
# verified member unless a test overrides the payload; it is set by
# ``_track_host_team`` around each turn body.
_current_host_team_id = "T_TEST"


def _default_users_info(_url: object, **_kwargs: object) -> CallbackResult:
    return CallbackResult(
        payload={
            "ok": True,
            "user": {
                "id": getattr(_url, "query", {}).get("user", "U_TEST"),
                "deleted": False,
                "is_bot": False,
                "name": "tester",
                "team_id": _current_host_team_id,
                "is_admin": False,
                "is_owner": False,
                "is_primary_owner": False,
            },
        }
    )


def _tracking_host_team(
    method: Callable[..., Awaitable[None]],
) -> Callable[..., Awaitable[None]]:
    """Wrap a turn entry point so its ``team_id`` is the host in the users.info stub."""

    @functools.wraps(method)
    async def wrapper(*args: Any, **kwargs: Any) -> None:
        global _current_host_team_id
        _current_host_team_id = kwargs["team_id"]
        return await method(*args, **kwargs)

    return wrapper


@pytest.fixture(autouse=True)
def _track_host_team(monkeypatch: pytest.MonkeyPatch) -> None:
    for name in ("_run_thread_turn_observed_guarded", "_run_continuation_turn_observed"):
        monkeypatch.setattr(SlackApp, name, _tracking_host_team(getattr(SlackApp, name)))


@pytest.fixture(autouse=True)
def _host_member_verified(monkeypatch: pytest.MonkeyPatch) -> None:
    """Dispatch tests send payloads that name no workspace; treat their user as a host member.

    The gate itself is covered in `test_unverified_interactions.py`, which overrides this.
    """

    async def verified(self: SlackApp, team_id: str, user_id: str) -> str:
        return "member"

    monkeypatch.setattr(SlackApp, "_host_check", verified)


@pytest.fixture
def fake_slack_web_client() -> Iterator[FakeSlackWebClient]:
    """Yield a real AsyncWebClient whose aiohttp calls are intercepted.

    Pre-registers canned ``ok=True`` JSON responses for the Slack Web API
    methods the listener uses.

    No method-level ``AsyncMock`` is used — this is a transport-level fake
    that exercises the real SDK request builder and response parser.
    """
    with AioResponsesMock() as mock:
        register_slack_defaults(mock)
        yield FakeSlackWebClient(
            client=AsyncWebClient(token="xoxb-test"),
            mock=mock,
        )


@pytest.fixture
def slack_process_env(monkeypatch: pytest.MonkeyPatch, db_preflight: DatabasePreflight) -> None:
    """The settings of a real Slack process, read from its environment."""
    for name in [name for name in os.environ if name.startswith("DAIMON_")]:
        monkeypatch.delenv(name)
    for name, value in {
        "DATABASE__URL": db_preflight.url,
        "ANTHROPIC__API_KEY": "test-key",
        "ANTHROPIC__BASE_URL": "http://127.0.0.1:9",  # nobody listens there
        "CRYPTO__KEYS": f'["{Fernet.generate_key().decode()}"]',
        "SLACK__SIGNING_SECRET": "test-signing-secret",
        "SLACK__APP_TOKEN": "xapp-test-token",
        "SLACK__HEALTH_PORT": "0",  # any free port
    }.items():
        monkeypatch.setenv(f"DAIMON_{name}", value)
