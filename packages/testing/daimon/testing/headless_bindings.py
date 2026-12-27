"""Headless bindings for frozen QA catalog operations that are not host turns.

Some catalog scenarios carry no mention or reply at all (`est_turns: 0`): the
operation they check is a form submit or a database fact, not a turn. Each
binding here drives the real product path for one such operation, offline and
against an isolated database, and returns what it observed. A binding never
judges: the catalog's own assertion decides PASS or FAIL from its receipt.

`db_check` runs one
frozen read-only query exactly as written, and raises `DbCheckInvalid` when
the database refuses it. `http_check` serves a real app on loopback, with its
lifespan, and issues the catalog's unauthenticated GET.
"""

from __future__ import annotations

import asyncio
import json
import re
import secrets
import uuid
from collections.abc import AsyncIterator, Callable, Mapping
from contextlib import asynccontextmanager
from dataclasses import dataclass
from pathlib import Path

import httpx
from anthropic import AsyncAnthropic
from pydantic import JsonValue
from sqlalchemy import text
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import (
    AsyncSession,
    async_sessionmaker,
)
from starlette.types import ASGIApp

_PLACEHOLDER = re.compile(r"\{([a-z][a-z0-9_]*(?:\.[a-z0-9_]+)*)\}")


class BindingRefused(ValueError):
    """A binding was pointed at something this run does not own; nothing was contacted."""


_OFFLINE_BASE_URL = "https://anthropic.invalid"


def refuse_ambient_anthropic() -> None:
    """Refuse any ambient provider setting by name, never reading a value.

    The shared check (`mux.testing.isolated_sdk`) snapshots names by
    iteration and refuses every known SDK setting and any other
    ANTHROPIC_/OPENAI_/GOOGLE_/GEMINI_ name, present even empty.
    """
    from mux.testing.isolated_sdk import AmbientSDKConfigurationError, require_clean_environment

    try:
        require_clean_environment()
    except AmbientSDKConfigurationError as err:
        raise BindingRefused(str(err)) from None


def isolated_anthropic(handler: Callable[[httpx.Request], httpx.Response]) -> AsyncAnthropic:
    """An offline SDK client from the shared isolated builder, over `handler`.

    The builder refuses ambient settings before construction and before every
    copy, and passes every credential, routing and header value explicitly.
    """
    from mux.testing.isolated_sdk import build_async_anthropic

    refuse_ambient_anthropic()
    return build_async_anthropic(
        transport=httpx.MockTransport(handler),
        api_key="offline-fixture",
        base_url=_OFFLINE_BASE_URL,
    )


def _refuse_all(request: httpx.Request) -> httpx.Response:
    return httpx.Response(500, json={"error": {"message": "not served offline"}})


def check_owned_sessionmaker(sessionmaker: object) -> None:
    """Refuse, before any connection, a factory whose bind or any routed bind is not owned.

    The shared policy (`daimon.testing.db.require_owned_sessionmaker`) reads
    only the factory's configuration: no session is opened, no engine connects.
    """
    from daimon.testing.db import require_owned_sessionmaker

    try:
        require_owned_sessionmaker(sessionmaker)
    except ValueError as err:
        raise BindingRefused(str(err)) from None


# Settings must name a database; the app is handed the owned factory instead, so
# this placeholder is never connected to and no engine is built from it.
_UNUSED_DSN = "postgresql+asyncpg://unused:unused@127.0.0.1:1/unused_qa"


def _owned_url(url: str, origins: frozenset[str]) -> str:
    """Refuse any final URL that is not on one of this run's served loopback origins."""
    try:
        parsed = httpx.URL(url)
    except httpx.InvalidURL:
        raise BindingRefused("http_check URL does not parse") from None
    if parsed.userinfo:
        raise BindingRefused("http_check URL must not carry credentials")
    origin = f"{parsed.scheme}://{parsed.host}:{parsed.port}"
    if parsed.scheme != "http" or parsed.host != "127.0.0.1" or origin not in origins:
        raise BindingRefused("http_check URL is not on a served loopback origin")
    return url


class DbCheckInvalid(ValueError):
    """The frozen query cannot run against this schema: a catalog defect, not a verdict."""


def bind_placeholders(sql: str, values: Mapping[str, str]) -> str:
    """Fill the frozen query's placeholders with UUID values only.

    Every placeholder must be known and every value must parse as a UUID, so a
    binding value can never change the query's shape.
    """

    def replace(match: re.Match[str]) -> str:
        name = match.group(1)
        if name not in values:
            raise ValueError(f"unbound placeholder {{{name}}}")
        return str(uuid.UUID(values[name]))

    return _PLACEHOLDER.sub(replace, sql)


async def db_check(
    sessionmaker: async_sessionmaker[AsyncSession], sql: str, values: Mapping[str, str]
) -> JsonValue:
    """Run one frozen single-row query read-only and return its single value."""
    check_owned_sessionmaker(sessionmaker)
    bound = bind_placeholders(sql, values)
    if ";" in bound.rstrip().rstrip(";") or not bound.lstrip().lower().startswith("select"):
        raise ValueError("db_check runs exactly one SELECT")
    async with sessionmaker() as session, session.begin():
        await session.execute(text("SET TRANSACTION READ ONLY"))
        try:
            rows = (await session.execute(text(bound))).all()
        except DBAPIError as err:
            # The SQLSTATE only: the message can echo bound values.
            raise DbCheckInvalid(f"SQLSTATE {getattr(err.orig, 'sqlstate', None)}") from None
    if len(rows) != 1 or len(rows[0]) != 1:
        raise ValueError(f"db_check expects one value, got {len(rows)} row(s)")
    return json.loads(json.dumps(rows[0][0], default=str))


_BODY_CAP = 65_536
_SAFE_VALUE = re.compile(r"[A-Za-z0-9._-]{1,64}")


@dataclass(frozen=True)
class HttpReceipt:
    """One unauthenticated GET and what came back (body capped)."""

    url: str
    status: int
    content_type: str | None
    body: str


@asynccontextmanager
async def serve_loopback(app: ASGIApp) -> AsyncIterator[str]:
    """Serve `app` with its lifespan on a free loopback port; yields its origin."""
    import uvicorn

    server = uvicorn.Server(
        uvicorn.Config(app, host="127.0.0.1", port=0, log_level="warning", lifespan="on")
    )
    task = asyncio.create_task(server.serve())
    while not server.started:
        if task.done():
            await task
            raise RuntimeError("the app stopped before it listened")
        await asyncio.sleep(0.05)
    port = server.servers[0].sockets[0].getsockname()[1]
    try:
        yield f"http://127.0.0.1:{port}"
    finally:
        server.should_exit = True
        await asyncio.wait_for(task, timeout=10)


def expand_url(template: str, values: Mapping[str, str]) -> str:
    """Fill a frozen URL template: `{env.*}` with loopback origins, others with safe tokens."""

    def replace(match: re.Match[str]) -> str:
        name = match.group(1)
        if name not in values:
            raise ValueError(f"unbound placeholder {{{name}}}")
        value = values[name]
        if name.startswith("env."):
            if httpx.URL(value).host != "127.0.0.1":
                raise ValueError("http_check origins are loopback only")
            return value.rstrip("/")
        if not _SAFE_VALUE.fullmatch(value):
            raise ValueError(f"unsafe value for {{{name}}}")
        return value

    return _PLACEHOLDER.sub(replace, template)


async def http_check(template: str, values: Mapping[str, str]) -> HttpReceipt:
    """GET the expanded URL without credentials or redirects, as the catalog states."""
    url = expand_url(template, values)
    origins = frozenset(
        f"{o.scheme}://{o.host}:{o.port}"
        for o in (httpx.URL(v) for k, v in values.items() if k.startswith("env."))
    )
    # The final URL decides, not its placeholders: a literal or nested external
    # URL is refused here, before any client exists. No proxy or netrc is read.
    _owned_url(url, origins)
    async with httpx.AsyncClient(follow_redirects=False, timeout=10.0, trust_env=False) as http:
        response = await http.get(url)
    return HttpReceipt(
        url=url,
        status=response.status_code,
        content_type=response.headers.get("content-type"),
        body=response.text[:_BODY_CAP],
    )


def http_check_holds(assertion: Mapping[str, JsonValue], receipt: HttpReceipt) -> bool:
    """The catalog's `http_check` semantics: every stated expectation must hold."""
    if "expect_status" in assertion and receipt.status != assertion["expect_status"]:
        return False
    if "expect_content_type" in assertion:
        media = (receipt.content_type or "").split(";")[0].strip().lower()
        if media != str(assertion["expect_content_type"]).lower():
            return False
    absent = assertion.get("body_absent")
    return not (absent is not None and re.search(str(absent), receipt.body))


@asynccontextmanager
async def serve_catalog_hosts(
    sessionmaker: async_sessionmaker[AsyncSession], root: Path
) -> AsyncIterator[dict[str, str]]:
    """Serve the real MCP, notebook and report apps on loopback for `http_check`.

    Yields the catalog's `{env.*}` origins. Each app is built by its production
    factory with offline settings: a synthetic Anthropic key that is never
    called, no hub, and data directories under `root`. The notebook host runs
    unjailed because a test process cannot change identity.
    """
    from daimon.adapters.mcp.server import create_mcp_app
    from daimon.core.config import AnthropicSettings, DatabaseSettings, McpSettings, Settings
    from daimon.testing.qa_mcp_host import scrubbed_environment
    from notebook_host import config as notebook_config
    from notebook_host import main as notebook_main
    from pydantic import HttpUrl, PostgresDsn, SecretStr
    from report_host import config as report_config
    from report_host import main as report_main

    check_owned_sessionmaker(sessionmaker)
    refuse_ambient_anthropic()
    admin = [SecretStr(secrets.token_urlsafe(32))]
    with scrubbed_environment():
        settings = Settings(
            _env_file=None,  # pyright: ignore[reportCallIssue]
            database=DatabaseSettings(url=PostgresDsn(_UNUSED_DSN)),
            anthropic=AnthropicSettings(api_key=SecretStr("sk-qa-synthetic-no-egress")),
            mcp=McpSettings(
                jwt_secret=SecretStr(secrets.token_urlsafe(48)),
                public_url=HttpUrl("https://qa-daimon.example.com/mcp"),
            ),
        )
        mcp = create_mcp_app(
            settings=settings,
            # The validated factory itself: its schema, routing and provenance are kept.
            sessionmaker=sessionmaker,
            anthropic=isolated_anthropic(_refuse_all),
            billing_config=None,
        )
        notebooks = notebook_main.create_app(
            notebook_config.Settings(
                data_dir=root / "notebooks", admin_secrets=admin, allow_unjailed_spawn=True
            )
        )
        reports = report_main.create_app(
            report_config.Settings(
                data_dir=root / "reports",
                admin_secrets=admin,
                mcp_url=HttpUrl("https://qa-daimon.example.com/mcp"),
                public_url_base=HttpUrl("https://qa-reports.example.com"),
            )
        )
    async with (
        serve_loopback(mcp) as mcp_origin,
        serve_loopback(notebooks) as notebook_origin,
        serve_loopback(reports) as report_origin,
    ):
        yield {
            "env.mcp_public_url": mcp_origin,
            "env.notebook_host": notebook_origin,
            "env.report_host": report_origin,
        }


def credential_request_route(bind: object) -> dict[type, object]:
    """A per-model `binds` entry routing the credential-request model to `bind`.

    For guard proofs: tests outside this package may not import ORM models, so
    the real model reaches a session factory's routing map through here.
    """
    from daimon.core._models import CredentialRequest

    return {CredentialRequest: bind}
