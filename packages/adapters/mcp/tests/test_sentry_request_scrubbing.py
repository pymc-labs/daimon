"""OAuth callback queries, headers and cookies never leave the process via Sentry.

Runs the production `init_sentry` with the MCP server's StarletteIntegration
against an in-process Starlette app and an in-memory transport.
"""

from __future__ import annotations

import secrets
import uuid
from contextlib import asynccontextmanager
from types import SimpleNamespace
from typing import TYPE_CHECKING

import pytest
import sentry_sdk
from cryptography.fernet import Fernet, MultiFernet
from daimon.adapters.mcp.helper_folder_route import build_helper_folder_route
from daimon.adapters.mcp.slack_file_proxy import build_slack_file_proxy_route
from daimon.adapters.mcp.uploads import build_helper_files_route, build_upload_route
from daimon.core.observability import capture_exception_with_scope
from daimon.core.slack_file_token import mint_file_token
from daimon.testing.sentry_capture import CapturingTransport, capture_sentry
from sentry_sdk.integrations.starlette import StarletteIntegration
from starlette.applications import Starlette
from starlette.requests import Request
from starlette.responses import PlainTextResponse
from starlette.routing import Route
from starlette.testclient import TestClient

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Callable, Iterator


@pytest.fixture
def capturing_sentry() -> Iterator[CapturingTransport]:
    with capture_sentry(integrations=[StarletteIntegration()]) as transport:
        yield transport


@pytest.mark.parametrize("raise_unhandled", [False, True], ids=["captured", "unhandled"])
def test_oauth_callback_code_state_headers_and_cookies_never_reach_the_transport(
    capturing_sentry: CapturingTransport, raise_unhandled: bool
) -> None:
    code, state, bearer, cookie = (f"canary-{n}-{uuid.uuid4().hex}" for n in range(4))

    async def callback(request: Request) -> PlainTextResponse:
        try:
            raise RuntimeError("token exchange failed")
        except RuntimeError as exc:
            if raise_unhandled:
                raise
            capture_exception_with_scope(exc)
        return PlainTextResponse("ok")

    app = Starlette(routes=[Route("/oauth/callback", callback)])
    with TestClient(app, raise_server_exceptions=False) as client:
        client.get(
            f"/oauth/callback?code={code}&state={state}&next=/home",
            headers={
                "Authorization": f"Bearer {bearer}",
                "X-Api-Key": bearer,
                "X-Slack-Token": bearer,
                "Cookie": f"session={cookie}",
            },
        )
    sentry_sdk.flush()

    rendered = capturing_sentry.rendered()
    assert "token exchange failed" in rendered, "the error event was captured"
    for canary in (code, state, bearer, cookie):
        assert canary not in rendered


@asynccontextmanager
async def _broken_database() -> AsyncIterator[object]:
    raise RuntimeError("database unavailable")
    yield  # pragma: no cover


async def _no_fetch(*args: object) -> object:
    raise AssertionError("no upstream request in this test")


_FILE_SECRET = "test-signing-key"


def _routes(database: Callable[[], object], fetch: Callable[..., object]) -> list[Route]:
    return [
        Route("/uploads/{token}", build_upload_route(database), methods=["PUT"]),  # pyright: ignore[reportArgumentType]
        Route(
            "/helper-files/{token}/{name}",
            build_helper_files_route(database),  # pyright: ignore[reportArgumentType]
            methods=["GET", "PUT"],
        ),
        Route(
            "/helper-folder/{token}/{path:path}",
            build_helper_folder_route(database),  # pyright: ignore[reportArgumentType]
            methods=["GET"],
        ),
        Route(
            "/slack/file/{token}",
            build_slack_file_proxy_route(
                sessionmaker=database,  # pyright: ignore[reportArgumentType]
                fernet=MultiFernet([Fernet(Fernet.generate_key())]),
                secret=_FILE_SECRET,
                fetch_file=fetch,  # pyright: ignore[reportArgumentType]
                now=lambda: 1000,
            ),
        ),
    ]


@pytest.mark.parametrize("route", ["upload", "helper-file", "helper-folder", "slack-file"])
def test_capability_tokens_in_paths_never_reach_the_transport_on_errors(
    capturing_sentry: CapturingTransport, route: str
) -> None:
    """Production route handlers failing on the database: no token in any envelope item."""
    if route == "upload":
        token, method, path = secrets.token_urlsafe(24), "PUT", "/uploads/"
    elif route == "helper-file":
        token, method, path = secrets.token_urlsafe(24), "GET", "/helper-files/"
    elif route == "helper-folder":
        # All lower case, so only the route's own entry can hide it, not its shape.
        token, method, path = "folderlinkwithoutcapitals", "GET", "/helper-folder/"
    else:
        token = mint_file_token(team_id="T1", file_id="F1", exp=2000, secret=_FILE_SECRET)
        method, path = "GET", "/slack/file/"
    app = Starlette(routes=_routes(_broken_database, _no_fetch))
    with TestClient(app, raise_server_exceptions=False) as client:
        response = client.request(
            method, path + token + ("/h1" if route.startswith("helper-f") else "")
        )
    sentry_sdk.flush()

    assert response.status_code == 500
    rendered = capturing_sentry.rendered()
    assert "database unavailable" in rendered, "the error event was captured"
    assert token not in rendered
    for part in token.split("."):
        assert part not in rendered


def test_slack_file_token_never_reaches_the_transport_on_success(
    monkeypatch: pytest.MonkeyPatch, capturing_sentry: CapturingTransport
) -> None:
    """A 200 with tracing on still carries the URL; the token must be gone."""
    fernet = MultiFernet([Fernet(Fernet.generate_key())])
    token = mint_file_token(team_id="T1", file_id="F1", exp=2000, secret=_FILE_SECRET)

    @asynccontextmanager
    async def _database() -> AsyncIterator[object]:
        yield object()

    async def _bot_token(*args: object, **kwargs: object) -> object:
        return SimpleNamespace(encrypted_token=fernet.encrypt(b"bot-token"))

    async def _fetch(*args: object) -> tuple[bytes, str, str]:
        return b"file", "text/plain", "f.txt"

    monkeypatch.setattr("daimon.adapters.mcp.slack_file_proxy.get_slack_bot_token", _bot_token)
    handler = build_slack_file_proxy_route(
        sessionmaker=_database,  # pyright: ignore[reportArgumentType]
        fernet=fernet,
        secret=_FILE_SECRET,
        fetch_file=_fetch,  # pyright: ignore[reportArgumentType]
        now=lambda: 1000,
    )
    app = Starlette(routes=[Route("/slack/file/{token}", handler)])
    with TestClient(app) as client:
        response = client.get("/slack/file/" + token)
    sentry_sdk.flush()

    assert response.status_code == 200
    assert capturing_sentry.payloads, "the transaction was captured"
    rendered = capturing_sentry.rendered()
    assert token not in rendered
    for part in token.split("."):
        assert part not in rendered
