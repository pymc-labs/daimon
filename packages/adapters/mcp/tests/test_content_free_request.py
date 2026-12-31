"""The signed caller mark covers the entire ASGI request, then ends."""

from __future__ import annotations

import ast
import asyncio
import inspect
import io
import json
import logging
from datetime import UTC, datetime, timedelta
from typing import cast
from unittest.mock import MagicMock

import h11
import httpx
import jwt
import mcp_types
import pytest
import sentry_sdk
import structlog
from cryptography.fernet import Fernet, MultiFernet
from daimon.adapters.mcp.connector_relay import CONNECTOR_ROUTE
from daimon.adapters.mcp.eval_mcp import EVAL_MCP_ROUTE
from daimon.adapters.mcp.github_router import GITHUB_ROUTER_ROUTE
from daimon.adapters.mcp.hub.app import mount_hub_apps
from daimon.adapters.mcp.identity_relay import RELAY_ROUTE
from daimon.adapters.mcp.middleware.content_free_request import (
    ROUTE_CREDENTIALS,
    ContentFreeRequest,
    ContentFreeRequestError,
)
from daimon.adapters.mcp.middleware.content_free_tool_reply import ContentFreeFastMCP
from daimon.adapters.mcp.server import create_mcp_app
from daimon.adapters.mcp.tools.lead_intake import register_lead_intake_tools
from daimon.core.config import AnthropicSettings, DatabaseSettings, McpSettings, Settings
from daimon.core.content_free_logs import WITHHELD, is_marked
from daimon.core.logging_setup import configure_log_level, configure_logging
from daimon.core.mcp_auth import CONTENT_FREE_CLAIM
from daimon.testing.asgi import (
    INIT_BODY,
    INIT_HEADERS,
    asgi_lifespan,
    call_mcp_tool,
    parse_jsonrpc_response,
)
from daimon.testing.sentry_capture import capture_sentry
from fastmcp import FastMCP
from fastmcp.exceptions import ToolError
from fastmcp.server.auth.providers.jwt import StaticTokenVerifier
from fastmcp.tools.base import ToolResult
from pydantic import HttpUrl, PostgresDsn, SecretStr
from sentry_sdk.integrations.asyncio import AsyncioIntegration
from sentry_sdk.integrations.starlette import StarletteIntegration
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from starlette.applications import Starlette
from starlette.middleware.base import BaseHTTPMiddleware
from starlette.requests import Request
from starlette.responses import PlainTextResponse
from starlette.routing import Mount, Route, WebSocketRoute
from uvicorn._types import ASGI3Application, HTTPScope
from uvicorn.protocols.http.flow_control import FlowControl
from uvicorn.protocols.http.h11_impl import RequestResponseCycle

from .hub.test_app import _discord_hub, _runtime, _settings  # pyright: ignore[reportPrivateUsage]

SECRET = "x" * 32


def test_every_mounted_mcp_route_has_a_credential_class() -> None:
    app = create_mcp_app(
        settings=Settings(
            database=DatabaseSettings(url=PostgresDsn("postgresql+asyncpg://u:p@h/d")),
            anthropic=AnthropicSettings(api_key=SecretStr("sk-test")),
            mcp=McpSettings(jwt_secret=SecretStr(SECRET), public_url=HttpUrl("https://x/mcp")),
        ),
        auth=StaticTokenVerifier(tokens={}),
    )
    paths = {
        route.path for route in app.app.routes if isinstance(route, (Route, Mount, WebSocketRoute))
    }
    assert paths <= ROUTE_CREDENTIALS.keys()
    source = ast.parse(inspect.getsource(create_mcp_app))
    route_sites = [
        call.args[0]
        for call in ast.walk(source)
        if isinstance(call, ast.Call)
        and (
            isinstance(call.func, ast.Attribute)
            and call.func.attr in {"add_route", "mount"}
            or isinstance(call.func, ast.Name)
            and call.func.id in {"Route", "Mount", "WebSocketRoute"}
        )
        and call.args
    ]
    literals = {
        site.value
        for site in route_sites
        if isinstance(site, ast.Constant) and isinstance(site.value, str)
    }
    dynamic = {ast.unparse(site) for site in route_sites if not isinstance(site, ast.Constant)}
    assert literals <= ROUTE_CREDENTIALS.keys(), "a newly mounted route needs a credential class"
    assert dynamic == {
        "EVAL_MCP_ROUTE",
        "GITHUB_ROUTER_ROUTE",
        "RELAY_ROUTE",
        "RELAY_ROUTE + '/'",
        "prefix + CONNECTOR_ROUTE",
    }
    declared = (
        paths
        | literals
        | {
            RELAY_ROUTE,
            RELAY_ROUTE + "/",
            GITHUB_ROUTER_ROUTE,
            EVAL_MCP_ROUTE,
            "/mcp" + CONNECTOR_ROUTE,
        }
    )
    # Hub mounts and their parent-level discovery routes are dynamic. Build them
    # with both configured platforms; staged packs add routes to the built app above.
    key = Fernet.generate_key()
    hub = _discord_hub(signing_key=key.decode())
    hub.slack_client_id = "application-1"
    hub.slack_client_secret = SecretStr("application-secret")
    hub_settings = _settings(hub)
    hub_app = Starlette()
    mount_hub_apps(
        hub_app,
        settings=hub_settings,
        runtime=_runtime(MagicMock(), hub_settings),
        sessionmaker=MagicMock(),
        billing_config=None,
        fernet=MultiFernet([Fernet(key)]),
    )
    declared |= {
        route.path for route in hub_app.routes if isinstance(route, (Route, Mount, WebSocketRoute))
    }
    assert ROUTE_CREDENTIALS.keys() <= declared, sorted(ROUTE_CREDENTIALS.keys() - declared)
    assert ROUTE_CREDENTIALS["/github/mcp"][0] == "never"
    assert all(kind in {"token", "never"} and reason for kind, reason in ROUTE_CREDENTIALS.values())


async def test_hub_mounts_and_discovery_routes_are_classified(
    sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    key = Fernet.generate_key()
    hub = _discord_hub(signing_key=key.decode())
    hub.slack_client_id = "application-1"
    hub.slack_client_secret = SecretStr("application-secret")
    settings = _settings(hub)
    app = Starlette()
    mount_hub_apps(
        app,
        settings=settings,
        runtime=_runtime(sessionmaker, settings),
        sessionmaker=sessionmaker,
        billing_config=None,
        fernet=MultiFernet([Fernet(key)]),
    )
    assert {
        route.path for route in app.routes if isinstance(route, Route)
    } <= ROUTE_CREDENTIALS.keys()
    assert {
        route.path for route in app.routes if isinstance(route, Mount)
    } <= ROUTE_CREDENTIALS.keys()
    assert {route.path for route in app.routes if isinstance(route, Route)}


async def test_opaque_bearer_on_github_route_does_not_mark_request() -> None:
    seen: list[bool] = []

    async def github(_request: Request) -> PlainTextResponse:
        seen.append(is_marked())
        return PlainTextResponse("ok")

    app = ContentFreeRequest(
        Starlette(routes=[Route("/github/mcp", github)]), secret=SECRET.encode()
    )
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        result = await client.get("/github/mcp", headers={"Authorization": "Bearer opaque"})
    assert result.status_code == 200 and seen == [False]


@pytest.mark.parametrize("error_site", ["endpoint", "middleware", "group"])
async def test_uvicorn_cycle_logs_only_fixed_escaping_error(error_site: str) -> None:
    marker = "PRIVATE_MAIL_MARKER_493ac"

    async def endpoint(_request: Request) -> PlainTextResponse:
        if error_site == "endpoint":
            raise RuntimeError(f"provider quoted {marker}")
        if error_site == "group":
            raise BaseExceptionGroup(
                "mail task", [asyncio.CancelledError(), RuntimeError(f"provider quoted {marker}")]
            )
        return PlainTextResponse("ok")

    app = Starlette(routes=[Route("/mcp", endpoint)])
    if error_site == "middleware":

        async def earlier(_request: Request, _call_next: object) -> PlainTextResponse:
            raise RuntimeError(f"provider quoted {marker}")

        app.add_middleware(BaseHTTPMiddleware, dispatch=earlier)
    wrapped = ContentFreeRequest(app, secret=SECRET.encode())
    stream = io.StringIO()
    handler = logging.StreamHandler(stream)
    logger = logging.getLogger("uvicorn.error")
    old_level = logger.level
    logger.addHandler(handler)
    logger.setLevel(logging.ERROR)
    configure_logging("DEBUG", process="mcp")
    token = _token(marked=True)
    headers = [(b"host", b"test"), (b"authorization", f"Bearer {token}".encode())]
    scope = {
        "type": "http",
        "asgi": {"version": "3.0"},
        "http_version": "1.1",
        "method": "GET",
        "scheme": "http",
        "path": "/mcp",
        "raw_path": b"/mcp",
        "query_string": b"",
        "root_path": "",
        "headers": headers,
        "client": ("127.0.0.1", 1234),
        "server": ("127.0.0.1", 80),
    }
    conn = h11.Connection(h11.SERVER)
    conn.receive_data(b"GET /mcp HTTP/1.1\r\nhost: test\r\n\r\n")
    conn.next_event()
    conn.next_event()
    transport = MagicMock(spec=asyncio.Transport)
    transport.is_closing.return_value = False
    event = asyncio.Event()
    event.set()
    cycle = RequestResponseCycle(
        scope=cast(HTTPScope, scope),
        conn=conn,
        transport=transport,
        flow=FlowControl(transport),
        logger=logger,
        access_logger=logging.getLogger("uvicorn.access"),
        access_log=False,
        default_headers=[],
        message_event=event,
        on_response=lambda: None,
    )
    try:
        with capture_sentry(integrations=[StarletteIntegration(), AsyncioIntegration()]) as report:
            await cycle.run_asgi(cast(ASGI3Application, wrapped))
            sentry_sdk.flush()
        output = stream.getvalue()
        assert "Exception in ASGI application" in output
        assert "ContentFreeRequestError" in output
        if error_site == "group":
            assert "BaseExceptionGroup" in output
        assert marker not in output
        assert report.payloads and marker not in report.rendered()
        assert cycle.response_started
    finally:
        logger.removeHandler(handler)
        logger.setLevel(old_level)
        structlog.reset_defaults()


async def test_escaping_replacement_has_no_original_exception_attached() -> None:
    marker = "PRIVATE_MAIL_MARKER_12dda"

    async def endpoint(_request: Request) -> PlainTextResponse:
        raise ValueError(marker)

    app = ContentFreeRequest(Starlette(routes=[Route("/mcp", endpoint)]), secret=SECRET.encode())
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        with pytest.raises(ContentFreeRequestError) as caught:
            await client.get("/mcp", headers={"Authorization": f"Bearer {_token(marked=True)}"})
    assert str(caught.value) == "ValueError"
    assert caught.value.__cause__ is None and caught.value.__context__ is None

    cancellation = asyncio.CancelledError()

    async def cancelled(_request: Request) -> PlainTextResponse:
        raise cancellation

    app = ContentFreeRequest(Starlette(routes=[Route("/mcp", cancelled)]), secret=SECRET.encode())
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        with pytest.raises(asyncio.CancelledError) as passed:
            await client.get("/mcp", headers={"Authorization": f"Bearer {_token(marked=True)}"})
    assert passed.value is cancellation

    mixed = BaseExceptionGroup("mail task", [asyncio.CancelledError(), ValueError(marker)])

    async def grouped(_request: Request) -> PlainTextResponse:
        raise mixed

    app = ContentFreeRequest(Starlette(routes=[Route("/mcp", grouped)]), secret=SECRET.encode())
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        with pytest.raises(ContentFreeRequestError) as caught_group:
            await client.get("/mcp", headers={"Authorization": f"Bearer {_token(marked=True)}"})
    assert str(caught_group.value) == "BaseExceptionGroup"
    assert caught_group.value.__cause__ is None and caught_group.value.__context__ is None

    only_signals = BaseExceptionGroup("signals", [asyncio.CancelledError(), KeyboardInterrupt()])

    async def signals(_request: Request) -> PlainTextResponse:
        raise only_signals

    app = ContentFreeRequest(Starlette(routes=[Route("/mcp", signals)]), secret=SECRET.encode())
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        with pytest.raises(BaseExceptionGroup) as passed_group:
            await client.get("/mcp", headers={"Authorization": f"Bearer {_token(marked=True)}"})
    assert passed_group.value is only_signals

    async def unsignalled(_request: Request) -> PlainTextResponse:
        raise BaseException(marker)

    app = ContentFreeRequest(Starlette(routes=[Route("/mcp", unsignalled)]), secret=SECRET.encode())
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        with pytest.raises(ContentFreeRequestError) as caught_other:
            await client.get("/mcp", headers={"Authorization": f"Bearer {_token(marked=True)}"})
    assert str(caught_other.value) == "BaseException"
    assert caught_other.value.__cause__ is None and caught_other.value.__context__ is None


async def test_registered_mail_tools_do_not_echo_invalid_arguments() -> None:
    marker = "MAIL_MARK"
    token = _token(marked=False)
    mcp = FastMCP(
        name="mail-validation",
        auth=StaticTokenVerifier(tokens={token: {"sub": "caller", "client_id": "test"}}),
    )
    register_lead_intake_tools(mcp, MagicMock())
    app = ContentFreeRequest(mcp.http_app(), secret=SECRET.encode())  # pyright: ignore[reportArgumentType]
    attempts: list[tuple[str, dict[str, object]]] = [
        ("lead_intake_decide", {"read": marker}),
        ("lead_intake_decide", {"mail": marker, "draft": {}}),
        (
            "lead_intake_decide",
            {"step": "00000000-0000-0000-0000-000000000001", "mail": "m", "draft": {}, marker: "x"},
        ),
        ("lead_intake_read_source", {"message_id": "m", "bogus": marker}),
        ("lead_intake_read_source", {"message_id": 12, marker: "x"}),
        ("lead_intake_decide", {"mail": marker, "draft": {"reason": marker}}),
        ("lead_intake_decide", {"step": marker, "mail": marker, "draft": {}}),
        (
            "lead_intake_decide",
            {
                "step": "00000000-0000-0000-0000-000000000001",
                "mail": {"value": marker},
                "draft": {},
            },
        ),
        ("lead_intake_read_source", {"step": marker, "mail": marker}),
        ("lead_intake_read_source", {"message_id": {"value": marker}}),
    ]
    for name, arguments in attempts:
        tool = await mcp.get_tool(name)
        assert tool is not None
        with pytest.raises(ToolError) as rejected:
            await tool.run(arguments)
        assert str(rejected.value) == "The mail tool arguments are invalid."
        assert marker not in str(rejected.value)
        assert "input_value" not in str(rejected.value)
        result = await call_mcp_tool(app, token=token, name=name, arguments=arguments)
        assert result.get("result"), (name, result)
        assert result["result"]["isError"] is True
        assert result["result"]["content"] == [
            {"type": "text", "text": "The mail tool arguments are invalid."}
        ]
        assert marker not in json.dumps(result), (name, result)
        assert "input_value" not in json.dumps(result), (name, result)


def _token(*, marked: bool) -> str:
    claims: dict[str, object] = {
        "sub": "caller",
        "exp": int((datetime.now(UTC) + timedelta(minutes=5)).timestamp()),
    }
    if marked:
        claims[CONTENT_FREE_CLAIM] = True
    return jwt.encode(claims, SECRET, algorithm="HS256")


@pytest.mark.parametrize("bearer", ["signed", "unreadable"])
async def test_outer_request_cuts_escaping_error_and_restores_next_request(
    bearer: str,
) -> None:
    marker = "PRIVATE_MAIL_MARKER_7b43a"
    app = create_mcp_app(
        settings=Settings(
            database=DatabaseSettings(url=PostgresDsn("postgresql+asyncpg://u:p@h/d")),
            anthropic=AnthropicSettings(api_key=SecretStr("sk-test")),
            mcp=McpSettings(jwt_secret=SecretStr(SECRET), public_url=HttpUrl("https://x/mcp")),
        ),
        auth=StaticTokenVerifier(tokens={}),
    )
    seen: list[bool] = []

    async def probe(_request: Request) -> PlainTextResponse:
        seen.append(is_marked())
        if is_marked():
            logging.getLogger("daimon.probe").error("provider quoted %s", marker)
            raise RuntimeError(f"provider quoted {marker}")
        logging.getLogger("daimon.probe").info("ordinary")
        return PlainTextResponse("ordinary")

    app.app.add_route("/content-free-probe", probe)
    stream = io.StringIO()
    handler = logging.StreamHandler(stream)
    probe_logger = logging.getLogger("daimon.probe")
    old_level = probe_logger.level
    probe_logger.setLevel(logging.INFO)
    probe_logger.addHandler(handler)
    configure_logging("DEBUG", process="mcp")
    configure_log_level("DEBUG")
    token = _token(marked=True) if bearer == "signed" else "unreadable"
    try:
        with capture_sentry(integrations=[StarletteIntegration(), AsyncioIntegration()]) as report:
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app, raise_app_exceptions=False),
                base_url="http://test",
            ) as client:
                failed = await client.get(
                    "/content-free-probe", headers={"Authorization": f"Bearer {token}"}
                )
                ordinary = await client.get(
                    "/content-free-probe",
                    headers={"Authorization": f"Bearer {_token(marked=False)}"},
                )
            sentry_sdk.flush()
        assert failed.status_code == 500 and ordinary.status_code == 200
        assert seen == [True, False]
        assert WITHHELD in stream.getvalue() and marker not in stream.getvalue()
        assert "ordinary" in stream.getvalue()
        assert report.payloads and marker not in report.rendered()
    finally:
        probe_logger.removeHandler(handler)
        probe_logger.setLevel(old_level)
        structlog.reset_defaults()


async def test_mark_covers_middleware_before_the_framework_dispatch() -> None:
    marker = "PRIVATE_MAIL_MARKER_6f27b"
    app = create_mcp_app(
        settings=Settings(
            database=DatabaseSettings(url=PostgresDsn("postgresql+asyncpg://u:p@h/d")),
            anthropic=AnthropicSettings(api_key=SecretStr("sk-test")),
            mcp=McpSettings(jwt_secret=SecretStr(SECRET), public_url=HttpUrl("https://x/mcp")),
        ),
        auth=StaticTokenVerifier(tokens={}),
    )

    async def earlier(_request: Request, _call_next: object) -> PlainTextResponse:
        logging.getLogger("daimon.earlier").error("upstream quoted %s", marker)
        raise RuntimeError(f"upstream quoted {marker}")

    app.app.add_middleware(BaseHTTPMiddleware, dispatch=earlier)
    stream = io.StringIO()
    handler = logging.StreamHandler(stream)
    logger = logging.getLogger("daimon.earlier")
    old_level = logger.level
    logger.addHandler(handler)
    logger.setLevel(logging.ERROR)
    try:
        with capture_sentry(integrations=[StarletteIntegration(), AsyncioIntegration()]) as report:
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app, raise_app_exceptions=False),
                base_url="http://test",
            ) as client:
                response = await client.get(
                    "/mcp", headers={"Authorization": f"Bearer {_token(marked=True)}"}
                )
            sentry_sdk.flush()
        assert response.status_code == 500
        assert stream.getvalue() and marker not in stream.getvalue()
        assert report.payloads and marker not in report.rendered()
    finally:
        logger.removeHandler(handler)
        logger.setLevel(old_level)
        structlog.reset_defaults()


async def test_marked_caller_can_use_an_unrelated_tool_without_logging_its_arguments() -> None:
    marker = "PRIVATE_MAIL_MARKER_91f3d"
    signed, ordinary = _token(marked=True), _token(marked=False)
    mcp = FastMCP(
        name="caller-test",
        auth=StaticTokenVerifier(
            tokens={
                signed: {"sub": "caller", "client_id": "test"},
                ordinary: {"sub": "caller", "client_id": "test"},
            }
        ),
    )

    @mcp.tool  # pyright: ignore[reportArgumentType]
    async def unrelated_tool(value: str) -> str:  # pyright: ignore[reportUnusedFunction]
        logging.getLogger("daimon.unrelated").error("tool argument %s", value)
        return "ok"

    app = ContentFreeRequest(mcp.http_app(), secret=SECRET.encode())  # pyright: ignore[reportArgumentType]
    stream = io.StringIO()
    handler = logging.StreamHandler(stream)
    logger = logging.getLogger("daimon.unrelated")
    old_level = logger.level
    logger.addHandler(handler)
    logger.setLevel(logging.ERROR)
    configure_logging("DEBUG", process="mcp")
    framework_stream = io.StringIO()
    framework_handler = logging.StreamHandler(framework_stream)
    framework_logger = logging.getLogger("fastmcp.server.mixins.mcp_operations")
    old_framework_level = framework_logger.level
    framework_logger.addHandler(framework_handler)
    framework_logger.setLevel(logging.DEBUG)
    try:
        marked_result = await call_mcp_tool(
            app, token=signed, name="unrelated_tool", arguments={"value": marker}
        )
        marked_log = stream.getvalue()
        framework_log = framework_stream.getvalue()
        stream.seek(0)
        stream.truncate()
        ordinary_result = await call_mcp_tool(
            app, token=ordinary, name="unrelated_tool", arguments={"value": marker}
        )
        assert marked_result.get("result") and ordinary_result.get("result")
        assert marker not in marked_log and WITHHELD in marked_log
        assert framework_log and marker not in framework_log and WITHHELD in framework_log
        assert marker in stream.getvalue(), "an ordinary caller keeps its original log"
    finally:
        logger.removeHandler(handler)
        logger.setLevel(old_level)
        framework_logger.removeHandler(framework_handler)
        framework_logger.setLevel(old_framework_level)


async def test_mark_covers_a_result_that_fails_framework_serialization() -> None:
    marker = "PRIVATE_MAIL_MARKER_76cb2"
    signed = _token(marked=True)
    mcp = ContentFreeFastMCP(
        name="serialization-test",
        auth=StaticTokenVerifier(tokens={signed: {"sub": "caller", "client_id": "test"}}),
    )

    class BadResult:
        def __repr__(self) -> str:
            return f"result quoted {marker}"

    @mcp.tool  # pyright: ignore[reportArgumentType]
    async def unserializable(_value: str) -> dict[str, object]:  # pyright: ignore[reportUnusedFunction]
        return {"result": BadResult()}

    app = ContentFreeRequest(mcp.http_app(), secret=SECRET.encode())  # pyright: ignore[reportArgumentType]
    configure_logging("DEBUG", process="mcp")
    stream = io.StringIO()
    handler = logging.StreamHandler(stream)
    logger = logging.getLogger("fastmcp")
    old_level = logger.level
    logger.addHandler(handler)
    logger.setLevel(logging.DEBUG)
    try:
        with capture_sentry(integrations=[StarletteIntegration(), AsyncioIntegration()]) as report:
            result = await call_mcp_tool(
                app, token=signed, name="unserializable", arguments={"_value": marker}
            )
            sentry_sdk.flush()
    finally:
        logger.removeHandler(handler)
        logger.setLevel(old_level)
    outcome = result.get("result")
    assert isinstance(outcome, dict) and cast("dict[str, object]", outcome).get("isError") is True
    assert marker not in json.dumps(result)
    assert marker not in stream.getvalue()
    assert stream.getvalue(), "framework logged the failed serialization"
    assert report.payloads and marker not in report.rendered()


async def test_marked_tool_error_reply_is_fixed_and_ordinary_reply_is_unchanged() -> None:
    marker = "PRIVATE_MAIL_MARKER_5d91a"
    signed, ordinary = _token(marked=True), _token(marked=False)
    mcp = ContentFreeFastMCP(
        name="reply-test",
        fixed_replies=frozenset({"Read this first."}),
        auth=StaticTokenVerifier(
            tokens={
                signed: {"sub": "caller", "client_id": "test"},
                ordinary: {"sub": "caller", "client_id": "test"},
            }
        ),
    )

    @mcp.tool  # pyright: ignore[reportArgumentType]
    async def fixed_error() -> str:  # pyright: ignore[reportUnusedFunction]
        raise ToolError("Read this first.")

    @mcp.tool  # pyright: ignore[reportArgumentType]
    async def quoted_error() -> str:  # pyright: ignore[reportUnusedFunction]
        raise ToolError(f"tool quoted {marker}")

    @mcp.tool  # pyright: ignore[reportArgumentType]
    async def runtime_same_text() -> str:  # pyright: ignore[reportUnusedFunction]
        raise RuntimeError("Read this first.")

    @mcp.tool  # pyright: ignore[reportArgumentType]
    async def needs_arg(n: int) -> str:  # pyright: ignore[reportUnusedFunction]
        return str(n)

    @mcp.tool  # pyright: ignore[reportArgumentType]
    async def success() -> str:  # pyright: ignore[reportUnusedFunction]
        return "Read this first."

    app = ContentFreeRequest(mcp.http_app(), secret=SECRET.encode())  # pyright: ignore[reportArgumentType]
    cases: tuple[tuple[str, dict[str, object], str, str, bool], ...] = (
        ("fixed_error", {}, "Read this first.", "Read this first.", True),
        (
            "quoted_error",
            {},
            "Tool call failed (ToolError).",
            "tool quoted PRIVATE_MAIL_MARKER_5d91a",
            True,
        ),
        (
            "runtime_same_text",
            {},
            "Tool call failed (ToolError).",
            "Error calling tool 'runtime_same_text': Read this first.",
            True,
        ),
        (
            "needs_arg",
            {"n": "Read this first."},
            "Tool call failed (ToolError).",
            "1 validation error for call[needs_arg]\nn\n"
            "  Input should be a valid integer, unable to parse string as an integer "
            "[type=int_parsing, input_value='Read this first.', input_type=str]\n",
            True,
        ),
        ("success", {}, "Read this first.", "Read this first.", False),
    )
    for name, arguments, marked_text, ordinary_text, is_error in cases:
        for token, text in ((signed, marked_text), (ordinary, ordinary_text)):
            reply = await call_mcp_tool(app, token=token, name=name, arguments=arguments)
            result = cast("dict[str, object]", reply["result"])
            (item,) = cast("list[dict[str, str]]", result["content"])
            if name == "needs_arg" and token == ordinary:
                # The validation library adds a link that changes with its version.
                assert item["type"] == "text"
                assert item["text"].startswith(text)
            else:
                assert item == {"type": "text", "text": text}
            assert result.get("isError", False) is is_error


async def test_marked_tool_errors_are_cut_without_a_fixed_reply_set() -> None:
    signed = _token(marked=True)
    mcp = ContentFreeFastMCP(
        name="default-reply-test",
        auth=StaticTokenVerifier(tokens={signed: {"sub": "caller", "client_id": "test"}}),
    )

    @mcp.tool  # pyright: ignore[reportArgumentType]
    async def fixed_error() -> str:  # pyright: ignore[reportUnusedFunction]
        raise ToolError("Read this first.")

    app = ContentFreeRequest(mcp.http_app(), secret=SECRET.encode())  # pyright: ignore[reportArgumentType]
    reply = await call_mcp_tool(app, token=signed, name="fixed_error", arguments={})
    result = cast("dict[str, object]", reply["result"])
    assert result["content"] == [{"type": "text", "text": "Tool call failed (ToolError)."}]
    assert result["isError"] is True


async def test_marked_tool_error_with_two_text_items_is_cut() -> None:
    signed, ordinary = _token(marked=True), _token(marked=False)
    mcp = ContentFreeFastMCP(
        name="multipart-reply-test",
        fixed_replies=frozenset({"Read this first."}),
        auth=StaticTokenVerifier(
            tokens={token: {"sub": "caller", "client_id": "test"} for token in (signed, ordinary)}
        ),
    )

    @mcp.tool  # pyright: ignore[reportArgumentType]
    async def two_items() -> ToolResult:  # pyright: ignore[reportUnusedFunction]
        return ToolResult(
            content=[
                mcp_types.TextContent(type="text", text="Read this first."),
                mcp_types.TextContent(type="text", text="PRIVATE_MAIL_MARKER_68b87"),
            ],
            is_error=True,
        )

    app = ContentFreeRequest(mcp.http_app(), secret=SECRET.encode())  # pyright: ignore[reportArgumentType]
    ordinary_reply = await call_mcp_tool(app, token=ordinary, name="two_items", arguments={})
    ordinary_result = cast("dict[str, object]", ordinary_reply["result"])
    assert ordinary_result["isError"] is True
    assert ordinary_result["content"] == [
        {"type": "text", "text": "Read this first."},
        {"type": "text", "text": "PRIVATE_MAIL_MARKER_68b87"},
    ]
    reply = await call_mcp_tool(app, token=signed, name="two_items", arguments={})
    result = cast("dict[str, object]", reply["result"])
    assert result["content"] == [{"type": "text", "text": "Tool call failed (ToolError)."}]
    assert result["isError"] is True


async def test_reply_mark_is_scoped_to_each_verified_request_on_one_connection() -> None:
    marker = "PRIVATE_MAIL_MARKER_3b6a1"
    signed = _token(marked=True)
    opaque = "ordinary-opaque-token"
    mcp = ContentFreeFastMCP(
        name="reply-scope-test",
        auth=StaticTokenVerifier(
            tokens={
                signed: {"sub": "caller", "client_id": "test"},
                opaque: {"sub": "caller", "client_id": "test"},
            }
        ),
    )

    @mcp.tool  # pyright: ignore[reportArgumentType]
    async def quoted_error() -> str:  # pyright: ignore[reportUnusedFunction]
        raise ToolError(f"tool quoted {marker}")

    app = ContentFreeRequest(mcp.http_app(), secret=SECRET.encode())  # pyright: ignore[reportArgumentType]
    transport = httpx.ASGITransport(app=app)
    async with (
        asgi_lifespan(app),
        httpx.AsyncClient(transport=transport, base_url="http://test") as client,
    ):

        async def reply(token: str) -> dict[str, object]:
            headers = {**INIT_HEADERS, "Authorization": f"Bearer {token}"}
            initialized = await client.post("/mcp", json=INIT_BODY, headers=headers)
            assert initialized.status_code == 200
            headers["Mcp-Session-Id"] = initialized.headers["mcp-session-id"]
            result = await client.post(
                "/mcp",
                headers=headers,
                json={
                    "jsonrpc": "2.0",
                    "id": 2,
                    "method": "tools/call",
                    "params": {"name": "quoted_error", "arguments": {}},
                },
            )
            assert result.status_code == 200
            return parse_jsonrpc_response(result)

        first = await reply(signed)
        ordinary = await reply(opaque)
        last = await reply(signed)

    assert marker not in json.dumps(first)
    assert marker in json.dumps(ordinary)
    assert marker not in json.dumps(last)
