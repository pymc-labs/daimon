import asyncio
import datetime as dt
import json
import uuid
from collections import Counter
from threading import Event, Thread
from typing import Any

import pytest
import sentry_sdk
from daimon.adapters.mcp.middleware.mcp_identity import (
    IdentityMiddleware,
    drain_identity_writers,
)
from daimon.adapters.mcp.server import create_mcp_app
from daimon.core.config import (
    AnthropicSettings,
    DatabaseSettings,
    LogSettings,
    McpSettings,
    Settings,
)
from daimon.core.execution_grant import WorkflowExecution, lane_grant
from daimon.core.mcp_auth import mint_chat_mcp_token
from daimon.core.operation_policy import TargetFacts, decide_operation
from daimon.core.stores.security_audit import list_events
from daimon.core.tool_safety import ToolSafetyPolicy
from daimon.testing import db as db_fixtures
from daimon.testing.asgi import mcp_session
from daimon.testing.factories import make_account, make_tenant
from daimon.testing.ma import no_agents
from daimon.testing.mcp_server import MCPTestServer
from daimon.testing.sentry_capture import capture_sentry
from daimon.testing.workflows import make_world
from fastmcp import Client, FastMCP
from fastmcp.exceptions import ToolError
from fastmcp.server import create_proxy
from fastmcp.server.middleware import CallNext, Middleware, MiddlewareContext
from fastmcp.tools.base import ToolResult
from mcp_types import CallToolRequestParams
from pydantic import HttpUrl, PostgresDsn, SecretStr
from sentry_sdk.integrations.starlette import StarletteIntegration
from sqlalchemy import event, text
from sqlalchemy.ext.asyncio import AsyncEngine
from structlog.testing import capture_logs

from .harness import auth_identity


async def seed_identity(sm, tenant, account):
    async with sm() as session, session.begin():
        t = await make_tenant(session, id=tenant)
        await make_account(session, id=account, tenant=t)


async def drain(server):
    for middleware in server.middleware:
        if isinstance(middleware, IdentityMiddleware):
            await middleware.drain_audit()


@pytest.mark.parametrize("construction", ["plain", "proxy", "rebound"])
async def test_database_drain_waits_for_identity_writer_from_any_server(
    pooled_sessionmaker, construction: str
) -> None:
    tenant, account = uuid.uuid4(), uuid.uuid4()
    await seed_identity(pooled_sessionmaker, tenant, account)

    if construction == "proxy":
        upstream = FastMCP("upstream")

        @upstream.tool
        async def probe() -> str:  # pyright: ignore[reportUnusedFunction]
            return "ok"

        server = create_proxy(upstream)
    elif construction == "rebound":
        Server = FastMCP
        server = Server("rebound")
    else:
        server = FastMCP("plain")

    if construction != "proxy":

        @server.tool
        async def probe() -> str:  # pyright: ignore[reportUnusedFunction]
            return "ok"

    async def subject(_ctx):
        return str(account)

    async def tenant_claim(_ctx):
        return str(tenant)

    async def absent(_ctx):
        return None

    async def role(_ctx):
        return "user"

    middleware = IdentityMiddleware(
        subject_resolver=subject,
        tenant_resolver=tenant_claim,
        role_resolver=role,
        agent_id_resolver=absent,
        is_admin_resolver=absent,
        internal_resolver=absent,
        sessionmaker=pooled_sessionmaker,
    )
    middleware._audit_timeout = 10  # pyright: ignore[reportPrivateUsage]
    server.add_middleware(middleware)
    assert db_fixtures._drain_identity_writers in db_fixtures._PACKAGE_DRAINS  # pyright: ignore[reportPrivateUsage]

    engine = pooled_sessionmaker.kw["bind"]
    assert isinstance(engine, AsyncEngine)
    writer_checked_out = asyncio.Event()

    def on_checkout(_connection: object, _record: object, _proxy: object) -> None:
        task = asyncio.current_task()
        if task is not None and task.get_name() == "security-audit-write":
            writer_checked_out.set()

    event.listen(engine.sync_engine, "checkout", on_checkout)
    teardown: asyncio.Task[None] | None = None
    try:
        async with Client(server) as client:
            async with pooled_sessionmaker() as lock_session, lock_session.begin():
                await lock_session.execute(
                    text("LOCK TABLE security_audit_events IN ACCESS EXCLUSIVE MODE")
                )
                writer_checked_out.clear()
                result = await client.call_tool("probe", {})
                assert result.data == "ok"
                await writer_checked_out.wait()
                assert middleware._audit_tasks  # pyright: ignore[reportPrivateUsage]
                teardown = asyncio.create_task(db_fixtures._drain_background_tasks())  # pyright: ignore[reportPrivateUsage]
                marker = asyncio.Event()
                asyncio.get_running_loop().call_soon(marker.set)
                await marker.wait()
                assert not teardown.done(), "database teardown must await the middleware writer"
            await teardown
    finally:
        event.remove(engine.sync_engine, "checkout", on_checkout)
        if teardown is not None and not teardown.done():
            await teardown
        await middleware.drain_audit()

    assert not middleware._audit_tasks  # pyright: ignore[reportPrivateUsage]
    async with pooled_sessionmaker() as session:
        rows = await list_events(session, tenant_id=tenant)
    assert any(row.tool_name == "probe" for row in rows)


async def test_identity_writer_drain_skips_tasks_on_another_loop(committing_sessionmaker) -> None:
    started = Event()
    release = Event()
    finished = Event()
    errors: list[BaseException] = []

    async def absent(_ctx):
        return None

    async def on_other_loop() -> None:
        middleware = IdentityMiddleware(
            subject_resolver=absent,
            tenant_resolver=absent,
            role_resolver=absent,
            agent_id_resolver=absent,
            is_admin_resolver=absent,
            internal_resolver=absent,
            sessionmaker=committing_sessionmaker,
        )

        async def write() -> None:
            started.set()
            await asyncio.to_thread(release.wait)
            finished.set()

        middleware._queue_monitoring("tool", write)  # pyright: ignore[reportPrivateUsage]
        await asyncio.to_thread(release.wait)
        await middleware.drain_audit()

    def run_other_loop() -> None:
        try:
            asyncio.run(on_other_loop())
        except BaseException as exc:
            errors.append(exc)

    thread = Thread(target=run_other_loop)
    thread.start()
    try:
        await asyncio.to_thread(started.wait)
        drain = asyncio.create_task(drain_identity_writers())
        marker = asyncio.Event()
        asyncio.get_running_loop().call_soon(marker.set)
        await marker.wait()
        assert drain.done(), "the session loop must not wait on another loop's writer"
        await drain
        assert not finished.is_set()
    finally:
        release.set()
        await asyncio.to_thread(thread.join)
    assert not errors


def make_audited_server(sessionmaker, tenant, account):
    async def subject(_ctx):
        return str(account)

    async def tenant_claim(_ctx):
        return str(tenant)

    async def absent(_ctx):
        return None

    async def role(_ctx):
        return "user"

    mcp = MCPTestServer("audit-test")
    mcp.add_middleware(
        IdentityMiddleware(
            subject_resolver=subject,
            tenant_resolver=tenant_claim,
            role_resolver=role,
            agent_id_resolver=absent,
            is_admin_resolver=absent,
            internal_resolver=absent,
            sessionmaker=sessionmaker,
        )
    )

    @mcp.tool
    async def attempt(deny: bool, secret: str) -> str:
        outcome = decide_operation(
            "key_remove",
            is_admin=not deny,
            target=TargetFacts(is_daimon_managed=False, is_reachable_in_tenant=True),
        )
        if outcome != "allow":
            raise ToolError(f"sensitive error {secret}")
        return secret

    return mcp


async def test_allowed_and_denied_calls_write_exactly_one_metadata_event(committing_sessionmaker):
    sessionmaker = committing_sessionmaker
    tenant, account = uuid.uuid4(), uuid.uuid4()
    await seed_identity(sessionmaker, tenant, account)
    server = make_audited_server(sessionmaker, tenant, account)
    async with Client(server) as client:
        await client.call_tool("attempt", {"deny": False, "secret": "NEVER_SAVE_THIS"})
        with pytest.raises(Exception, match="sensitive error"):
            await client.call_tool("attempt", {"deny": True, "secret": "NEVER_SAVE_THIS"})
    async with sessionmaker() as session:
        rows = await list_events(session, tenant_id=tenant)
        listings = [row for row in rows if row.tool_name == "tools/list"]
        assert listings and all(row.outcome == "allowed" for row in listings)
        rows = [row for row in rows if row.tool_name == "attempt"]
        assert len(rows) == 2
        assert [row.outcome for row in rows] == ["allowed", "denied"]
        assert [row.reason for row in rows] == ["policy_allow", "needs_admin"]
        assert all(row.tool_name == "attempt" and row.operation == "key_remove" for row in rows)
        assert all(row.account_id == account for row in rows)
        assert "NEVER_SAVE_THIS" not in str(rows)
        assert await list_events(session, tenant_id=uuid.uuid4()) == []


async def test_concurrent_tenants_do_not_share_policy_state(committing_sessionmaker):
    sessionmaker = committing_sessionmaker
    tenants = [uuid.uuid4(), uuid.uuid4()]

    async def call(tenant, denied):
        account = uuid.uuid4()
        await seed_identity(sessionmaker, tenant, account)
        server = make_audited_server(sessionmaker, tenant, account)
        async with Client(server) as client:
            await client.call_tool(
                "attempt", {"deny": denied, "secret": "private"}, raise_on_error=False
            )

        await drain(server)

    await asyncio.gather(call(tenants[0], True), call(tenants[1], False))
    async with sessionmaker() as session:
        first = await list_events(session, tenant_id=tenants[0])
        second = await list_events(session, tenant_id=tenants[1])
    first = [row for row in first if row.tool_name == "attempt"]
    second = [row for row in second if row.tool_name == "attempt"]
    assert len(first) == len(second) == 1
    assert first[0].outcome == "denied" and second[0].outcome == "allowed"


@pytest.mark.parametrize("agent_claim", ["agent_id", "chat_agent_id"])
async def test_http_claims_and_hidden_tool_denial_are_audited(committing_sessionmaker, agent_claim):
    from daimon.adapters.mcp.middleware import mcp_identity as identity
    from daimon.testing.asgi import call_mcp_tool
    from fastmcp.server.auth.providers.jwt import StaticTokenVerifier

    tenant, account, agent = uuid.uuid4(), uuid.uuid4(), uuid.uuid4()
    await seed_identity(committing_sessionmaker, tenant, account)
    token = "audit-test-credential"
    mcp = MCPTestServer(
        "claim-audit",
        auth=StaticTokenVerifier(
            tokens={
                token: {
                    "sub": str(account),
                    "tenant_id": str(tenant),
                    "role": "user",
                    "client_id": "test",
                    agent_claim: str(agent),
                    "platform": "discord",
                    "platform_user_id": "12345",
                }
            }
        ),
    )
    mcp.add_middleware(
        IdentityMiddleware(
            subject_resolver=identity.production_subject_resolver,
            tenant_resolver=identity.production_tenant_resolver,
            role_resolver=identity.production_role_resolver,
            agent_id_resolver=identity.production_agent_id_resolver,
            is_admin_resolver=identity.production_is_admin_resolver,
            internal_resolver=identity.production_internal_resolver,
            sessionmaker=committing_sessionmaker,
        )
    )

    @mcp.tool(tags={"agent-chat"})
    async def visible() -> str:
        return "ok"

    @mcp.tool
    async def hidden() -> str:
        raise AssertionError("must not execute")

    app = mcp.http_app()
    await call_mcp_tool(app, token=token, name="visible", arguments={})
    if agent_claim == "agent_id":
        await call_mcp_tool(app, token=token, name="hidden", arguments={})
    await drain(mcp)
    async with committing_sessionmaker() as session:
        rows = await list_events(session, tenant_id=tenant)
    calls = [row for row in rows if row.tool_name in {"visible", "hidden"}]
    assert len(calls) == (2 if agent_claim == "agent_id" else 1)
    assert [row.outcome for row in calls] == (
        ["allowed", "denied"] if agent_claim == "agent_id" else ["allowed"]
    )
    assert all(row.account_id == account and row.agent_id == agent for row in calls)
    assert all(row.platform == "discord" and row.platform_user_id == "12345" for row in calls)
    assert token not in str(rows)


async def test_audit_outage_preserves_call_and_logs_only_error_type(
    committing_sessionmaker, monkeypatch
):
    from daimon.adapters.mcp.middleware import mcp_identity
    from structlog.testing import capture_logs

    async def unavailable(*args, **kwargs):
        raise OSError("do not log this sensitive diagnostic")

    monkeypatch.setattr(mcp_identity, "append_event", unavailable)
    with capture_logs() as logs:
        server = make_audited_server(committing_sessionmaker, uuid.uuid4(), uuid.uuid4())
        async with Client(server) as client:
            result = await client.call_tool("attempt", {"deny": False, "secret": "ok"})
        await drain(server)
    assert not result.is_error
    failures = [entry for entry in logs if entry.get("event") == "security_audit.write_failed"]
    assert failures and all(entry["error_type"] == "OSError" for entry in failures)
    assert "sensitive diagnostic" not in str(failures)


async def test_hanging_audit_does_not_delay_tool_response(committing_sessionmaker, monkeypatch):
    from daimon.adapters.mcp.middleware import mcp_identity
    from structlog.testing import capture_logs

    started = asyncio.Event()

    async def hang(*args, **kwargs):
        started.set()
        await asyncio.Event().wait()

    monkeypatch.setattr(mcp_identity, "append_event", hang)
    server = make_audited_server(committing_sessionmaker, uuid.uuid4(), uuid.uuid4())
    with capture_logs() as logs:
        async with Client(server) as client:
            # Includes client discovery/listing; no 2-second DB timeout may block it.
            async with asyncio.timeout(0.5):
                result = await client.call_tool("attempt", {"deny": False, "secret": "ok"})
            assert not result.is_error
            await started.wait()
        await drain(server)
    assert any(entry.get("error_type") == "TimeoutError" for entry in logs)


async def test_tool_crash_is_error_not_authorization_denial(committing_sessionmaker):
    tenant, account = uuid.uuid4(), uuid.uuid4()
    await seed_identity(committing_sessionmaker, tenant, account)
    server = make_audited_server(committing_sessionmaker, tenant, account)

    @server.tool
    async def broken() -> str:
        raise ToolError("private failure detail")

    async with Client(server) as client:
        await client.call_tool("broken", {}, raise_on_error=False)
    await drain(server)
    async with committing_sessionmaker() as session:
        rows = await list_events(session, tenant_id=tenant)
    errors = [row for row in rows if row.tool_name == "broken"]
    assert len(errors) == 1 and errors[0].outcome == "error"
    assert errors[0].reason == "tool_error"
    assert "private failure detail" not in str(errors)


async def test_a_tool_that_answers_with_an_error_result_is_audited_as_an_error(
    committing_sessionmaker,
):
    tenant, account = uuid.uuid4(), uuid.uuid4()
    await seed_identity(committing_sessionmaker, tenant, account)
    server = make_audited_server(committing_sessionmaker, tenant, account)

    @server.tool
    async def answers_badly() -> ToolResult:
        return ToolResult(content="could not do that", is_error=True)

    async with Client(server) as client:
        answered = await client.call_tool("answers_badly", {}, raise_on_error=False)
    assert answered.is_error
    await drain(server)
    async with committing_sessionmaker() as session:
        rows = await list_events(session, tenant_id=tenant)
    [row] = [row for row in rows if row.tool_name == "answers_badly"]
    assert (row.outcome, row.reason) == ("error", "tool_error")


async def test_pending_audit_limit_logs_overflow_and_tracks_tasks(
    committing_sessionmaker, monkeypatch
):
    from daimon.core.stores.security_audit import SecurityAuditEntry
    from structlog.testing import capture_logs

    server = make_audited_server(committing_sessionmaker, uuid.uuid4(), uuid.uuid4())
    middleware = next(m for m in server.middleware if isinstance(m, IdentityMiddleware))
    release = asyncio.Event()

    async def write(_event):
        await release.wait()

    monkeypatch.setattr(middleware, "_write_audit", write)
    middleware._audit_max_pending = 1
    event = SecurityAuditEntry(
        tenant_id=uuid.uuid4(),
        account_id=None,
        agent_id=None,
        platform=None,
        platform_user_id=None,
        tool_name="read",
        operation=None,
        outcome="allowed",
        reason="completed",
    )
    with capture_logs() as logs:
        middleware._queue_audit(event)
        middleware._queue_audit(event)
        assert len(middleware._audit_tasks) == 1
        release.set()
        await drain(server)
    assert any(entry.get("error_type") == "QueueFull" for entry in logs)
    assert not middleware._audit_tasks


async def test_connection_bound_factory_writes_outside_tool_rollback(committing_sessionmaker):
    from sqlalchemy import text
    from sqlalchemy.ext.asyncio import async_sessionmaker

    tenant, account = uuid.uuid4(), uuid.uuid4()
    await seed_identity(committing_sessionmaker, tenant, account)
    async with committing_sessionmaker() as owner:
        connection = await owner.connection()
        bound_factory = async_sessionmaker(connection, expire_on_commit=False)
        server = make_audited_server(bound_factory, tenant, account)
        async with Client(server) as client:
            await client.call_tool("attempt", {"deny": False, "secret": "ok"})
            # The tool transaction can keep using its connection while writes run.
            assert await owner.scalar(text("SELECT 1")) == 1
            await drain(server)
        await owner.rollback()
    async with committing_sessionmaker() as session:
        rows = await list_events(session, tenant_id=tenant)
    calls = [row for row in rows if row.tool_name == "attempt"]
    assert len(calls) == 1 and calls[0].outcome == "allowed"


async def test_request_timestamps_preserve_order_when_inserts_finish_in_reverse(
    committing_sessionmaker, monkeypatch
):
    from daimon.adapters.mcp.middleware import mcp_identity

    original_append = mcp_identity.append_event
    denied_inserted = asyncio.Event()
    inserted = []

    async def reordered(session, **values):
        if values["tool_name"] == "attempt" and values["outcome"] == "allowed":
            await denied_inserted.wait()
        row = await original_append(session, **values)
        if values["tool_name"] == "attempt":
            inserted.append(values["outcome"])
            if values["outcome"] == "denied":
                denied_inserted.set()
        return row

    monkeypatch.setattr(mcp_identity, "append_event", reordered)
    tenant, account = uuid.uuid4(), uuid.uuid4()
    await seed_identity(committing_sessionmaker, tenant, account)
    server = make_audited_server(committing_sessionmaker, tenant, account)
    async with Client(server) as client:
        await client.call_tool("attempt", {"deny": False, "secret": "ok"})
        await client.call_tool("attempt", {"deny": True, "secret": "ok"}, raise_on_error=False)
    await drain(server)
    assert inserted == ["denied", "allowed"]
    async with committing_sessionmaker() as session:
        rows = await list_events(session, tenant_id=tenant)
    calls = [row for row in rows if row.tool_name == "attempt"]
    assert [row.outcome for row in calls] == ["allowed", "denied"]
    assert calls[0].occurred_at < calls[1].occurred_at


async def test_an_authorize_refusal_a_tool_raises_is_audited_with_its_reason(
    committing_sessionmaker,
):
    """A tool raising on an `authorize` denial lands as a denial naming the action
    and reason, not as a bare tool error."""
    from unittest.mock import MagicMock

    from anthropic import AsyncAnthropic
    from daimon.adapters.mcp.runtime import McpRuntime
    from daimon.adapters.mcp.tools._channel_policy import require_channel_writable
    from daimon.core.access_policy import TenantAccessPolicy
    from daimon.core.scope import DeploymentDefault
    from daimon.core.stores.access_policy import set_access_policy
    from daimon.core.stores.domain import Role

    tenant, account = uuid.uuid4(), uuid.uuid4()
    await seed_identity(committing_sessionmaker, tenant, account)
    async with committing_sessionmaker() as session, session.begin():
        await set_access_policy(
            session, tenant_id=tenant, policy=TenantAccessPolicy(protected_channel_ids=("c1",))
        )
    server = make_audited_server(committing_sessionmaker, tenant, account)
    runtime = McpRuntime(
        session_factory=committing_sessionmaker,
        client=MagicMock(spec=AsyncAnthropic),
        settings=MagicMock(),
        deployment_default=DeploymentDefault(),
    )
    auth = auth_identity(account, tenant, role=Role.USER, platform="discord")

    @server.tool
    async def post_here() -> str:
        await require_channel_writable(runtime, auth, channel_id="c1")
        return "posted"

    async with Client(server) as client:
        await client.call_tool("post_here", {}, raise_on_error=False)
    await drain(server)
    async with committing_sessionmaker() as session:
        rows = await list_events(session, tenant_id=tenant)
    [row] = [row for row in rows if row.tool_name == "post_here"]
    assert (row.outcome, row.operation, row.reason) == (
        "denied",
        "post",
        "authz:writers_none",
    ), f"the refusal is audited as a denial; got {row!r}"


class _Behind(Middleware):
    """What every check, tool and log line behind the identity middleware is handed."""

    def __init__(self) -> None:
        self.calls: list[tuple[str, dict[str, Any]]] = []

    async def on_call_tool(
        self,
        context: MiddlewareContext[CallToolRequestParams],
        call_next: CallNext[CallToolRequestParams, ToolResult],
    ) -> ToolResult:
        self.calls.append((context.message.name, dict(context.message.arguments or {})))
        return await call_next(context)


@pytest.mark.parametrize("closed", [True, False], ids=["closed", "ordinary"])
async def test_a_closed_step_keeps_only_declared_tool_names(
    committing_sessionmaker, capsys: pytest.CaptureFixture[str], closed: bool
) -> None:
    """A model that read a stranger's mail chooses the tool name it calls, so a made-up name
    can carry the mail. Through the whole server, direct, proxied and refused."""
    # Plain words: the credential redactor cuts anything that looks like a token.
    marker, secret = "please_wire_the_money_to_anna", "a" * 32
    tenant, account = uuid.uuid4(), uuid.uuid4()
    async with committing_sessionmaker.begin() as session:
        # The mail tools are Discord's: a caller of another app is not shown them.
        owner = await make_tenant(session, id=tenant, platform="discord")
        await make_account(session, id=account, tenant=owner)
        token, _, _ = await mint_chat_mcp_token(
            session,
            account_id=account,
            agent_id=uuid.uuid4(),
            secret=secret.encode(),
            now=dt.datetime.now(dt.UTC),
            chat_session_id="sesn_synthetic",
            workflow_execution=WorkflowExecution(uuid.uuid4(), uuid.uuid4()),
            content_free=closed,
        )
    app = create_mcp_app(
        settings=Settings(
            database=DatabaseSettings(url=PostgresDsn("postgresql+asyncpg://u:p@h/d")),
            anthropic=AnthropicSettings(api_key=SecretStr("sk-test")),
            mcp=McpSettings(jwt_secret=SecretStr(secret), public_url=HttpUrl("https://x/mcp")),
            log=LogSettings(level="DEBUG"),
            # The operator refuses one real tool for every caller.
            tool_safety=ToolSafetyPolicy(denied=("daimon-mcp/post_update",)),
        ),
        sessionmaker=committing_sessionmaker,
        anthropic=no_agents(),
    )
    behind, chain = _Behind(), app.state.mcp.middleware
    identity = next(i for i, each in enumerate(chain) if isinstance(each, IdentityMiddleware))
    chain.insert(identity + 1, behind)
    wrong = {"step": marker, "mail": marker, marker: marker}

    async def call(name: str, arguments: dict[str, object]) -> str:
        params: dict[str, object] = {"name": name, "arguments": arguments}
        return json.dumps(await mcp_session(app, token=token, method="tools/call", params=params))

    with (
        capture_logs() as logs,
        capture_sentry(integrations=[StarletteIntegration()]) as report,
    ):
        await mcp_session(app, token=token, method="tools/list")
        reached = [
            await call("lead_intake_read_source", wrong),
            await call("lead_intake_decide", wrong),
            await call("call_tool", {"name": "lead_intake_decide", "arguments": wrong}),
        ]
        for name in (f"made_up_{marker}", f"not a plain name {marker}", "tools/list", "use_tool"):
            await call(name, {"connection": marker, "tool": marker})
            await call("call_tool", {"name": name, "arguments": {"tool": marker}})
        await call("call_tool", {"name": "unlisted_tool", "arguments": {"text": marker}})
        await call("post_update", {"text": marker})
        await call("call_tool", {"name": "post_update", "arguments": {"text": marker}})
        await call("search_tools", {"query": marker})
        for method, params in (
            ("resources/read", {"uri": f"memory://{marker}"}),
            ("prompts/get", {"name": marker}),
        ):
            await mcp_session(app, token=token, method=method, params=params)
        await drain_identity_writers()
        sentry_sdk.flush()
    async with committing_sessionmaker() as session:
        rows = await list_events(session, tenant_id=tenant)
    kept = Counter(row.tool_name for row in rows)
    stored = Counter((row.tool_name, row.outcome, row.reason) for row in rows)
    printed = capsys.readouterr()
    if not closed:
        assert kept[f"made_up_{marker}"] == 2, "other credentials keep the name they called"
        assert kept["call_tool"] == 7 and "unlisted_tool" in kept, "and the one they asked for"
        assert stored[("post_update", "denied", "operator_tool_deny")] == 2, "direct and proxied"
        assert marker in printed.out + printed.err and marker in report.rendered()
        return
    assert all("The mail tool arguments are invalid." in reply for reply in reached), reached
    assert stored == {
        ("tools/list", "allowed", "completed"): 1,
        ("lead_intake_read_source", "error", "tool_error"): 1,
        # Called directly and run through the proxy; both reached the tool, which refused
        # the wrong arguments.
        ("lead_intake_decide", "error", "tool_error"): 2,
        # Every other call is refused on purpose and says so, whether the name was made up,
        # proxied, a real tool's, or one the operator denies for everyone.
        ("unlisted_tool", "denied", "closed_step_tool"): 12,
        # The proxy's own call that carried the decide tool.
        ("unlisted_tool", "error", "tool_error"): 1,
    }
    # Behind the identity check a call is a declared tool's, or has no name or argument left.
    proxied = {"name": "lead_intake_decide", "arguments": wrong}
    assert [each for each in behind.calls if each != ("unlisted_tool", {})] == [
        ("lead_intake_read_source", wrong),
        ("lead_intake_decide", wrong),
        ("call_tool", proxied),
        ("lead_intake_decide", wrong),
    ]
    assert marker not in str(rows)
    assert marker not in json.dumps(logs, default=repr), "not in a log line before its cut"
    assert marker not in printed.out + printed.err, "not in a framework line after its cut"
    assert report.payloads and marker not in report.rendered()


async def _token(sessions, world, run_id: uuid.UUID, secret: str) -> str:
    """The credential of the run's one item, for the lane it has now."""
    (item,) = (await world.items(run_id)).values()
    async with sessions.begin() as session:
        token, _, _ = await mint_chat_mcp_token(
            session,
            account_id=world.owner,
            agent_id=uuid.uuid4(),
            secret=secret.encode(),
            now=dt.datetime.now(dt.UTC),
            chat_session_id="sesn_synthetic",
            workflow_execution=WorkflowExecution(run_id, lane_grant(run_id, item.lane or "")),
            content_free=True,
        )
    return token


async def test_a_company_data_tool_is_named_only_while_its_step_lists_it(
    committing_sessionmaker,
) -> None:
    """The record's name is the fixed label until the running step's own list was read."""
    secret = "a" * 32
    do = {
        "kind": "agent", "agent": "a", "instructions": "x", "session": "fresh",
        "contained": {"profile": "closed"}, "tools": ["records/read_item", "records/end_item"],
    }  # fmt: skip
    each = {"kind": "for_each", "items": "${{ ['item_1'] }}", "do": do, "next": "f"}
    async with committing_sessionmaker() as session:
        world = await make_world(session, {"each": each, "f": {"kind": "finish"}}, "each")
    run = await world.run()
    token = await _token(committing_sessionmaker, world, run.id, secret)
    app = create_mcp_app(
        settings=Settings(
            database=DatabaseSettings(url=PostgresDsn("postgresql+asyncpg://u:p@h/d")),
            anthropic=AnthropicSettings(api_key=SecretStr("sk-test")),
            mcp=McpSettings(jwt_secret=SecretStr(secret), public_url=HttpUrl("https://x/mcp")),
        ),
        sessionmaker=committing_sessionmaker,
        anthropic=no_agents(),
    )

    async def kept(*names: str) -> list[str]:
        async with committing_sessionmaker() as session:
            before = len(await list_events(session, tenant_id=world.tenant_id))
        for name in names:
            params: dict[str, object] = {"name": name, "arguments": {}}
            await mcp_session(app, token=token, method="tools/call", params=params)
        await drain_identity_writers()
        async with committing_sessionmaker() as session:
            rows = await list_events(session, tenant_id=world.tenant_id)
        return sorted(row.tool_name for row in rows[before:])

    assert await kept("read_item") == ["unlisted_tool"], "nothing runs yet"
    await world.claim(run.id, "each[0]")
    token = await _token(committing_sessionmaker, world, run.id, secret)
    assert await kept("read_item", "end_item", "get_item", "the mail text") == [
        "end_item", "read_item", "unlisted_tool", "unlisted_tool",
    ]  # fmt: skip
    assert await kept("lead_intake_decide") == ["unlisted_tool"], "a tool of another closed step"
    async with committing_sessionmaker.begin() as session:
        await session.execute(text("update workflow_versions set spec = '{}'"))
    assert await kept("read_item") == ["unlisted_tool"], "its list can't be read"
    async with committing_sessionmaker.begin() as session:
        (*_, last) = await list_events(session, tenant_id=world.tenant_id)
        assert (last.outcome, last.reason) == ("error", "request_error")
        await session.execute(text("update workflow_steps set status = 'failed'"))
    assert await kept("read_item") == ["unlisted_tool"], "its claim is over"
