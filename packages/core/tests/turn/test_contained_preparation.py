"""A contained run through the real preparation, credential and server gate: only the HTTP
edge is replaced."""

from __future__ import annotations

import asyncio
import json
from contextlib import asynccontextmanager, contextmanager, nullcontext
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from functools import partial
from uuid import uuid4

import httpx
import jwt
import pytest
from daimon.core._models import AgentToolRuleRecord, McpToken, Routine
from daimon.core.contained_run import (
    LISTING_UNDECIDED,
    ContainedClaim,
    ContainedRun,
    RunIdentity,
)
from daimon.core.execution_grant import current_execution, current_routine_start_private
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.mcp_auth import CONTAINED_CLAIM, NO_CONFIRMATION_LABEL, token_jti
from daimon.core.routine_approval import revision_now
from daimon.core.stores.routines import get_routine
from daimon.core.tool_safety import ToolSafetyPolicy
from daimon.core.turn.contained_check import ContainedHold, VerifiedGrant
from daimon.core.turn.template_mcp import (
    TemplateMCPCredential,
    consented_catalogue,
)
from daimon.core.turn_origin import current_execution_origin_id
from daimon.testing.asgi import mcp_session
from daimon.testing.builders import (
    new_routine,
    new_routine_execution,
    set_routine_private,
    update_routine_execution,
)
from daimon.testing.coordination import wait_parked
from daimon.testing.settings_mock import bare_settings
from mux.errors import ContainmentRefused, ScopeViolation
from sqlalchemy import event, update
from sqlalchemy.exc import OperationalError
from structlog.testing import capture_logs

from ..test_agent_backend import owned as owned
from .test_declared_drop_preparation import switched_request as switched_request
from .test_gemini_full_source import PARAMS
from .test_gemini_template_mcp import (
    _connection,  # pyright: ignore[reportPrivateUsage]
    _prepared,  # pyright: ignore[reportPrivateUsage]
    _requester,  # pyright: ignore[reportPrivateUsage]
    _tokens,  # pyright: ignore[reportPrivateUsage]
)
from .test_gemini_template_mcp import template as template

OWN = "https://mcp.invalid/mcp"
# The server reads the agent it was made for, so its id is one the provider gives.
CONTAINED_PARAMS = {**PARAMS, "keys": True, "agent_id": "agent_contained"}


def pytest_generate_tests(metafunc: pytest.Metafunc) -> None:
    """Every test here runs as `CONTAINED_PARAMS`, unless it names another setup itself."""
    named = [mark.args[0] for mark in metafunc.definition.iter_markers("parametrize")]
    if "switched_request" in metafunc.fixturenames and "switched_request" not in named:
        metafunc.parametrize("switched_request", [CONTAINED_PARAMS], indirect=True)


@pytest.fixture
async def source_mcp(switched_request):
    """The server as it is deployed: its own verifier, gate, listing and tools."""
    from daimon.adapters.mcp.server import create_mcp_app

    request, _, _, _, _, router, *_ = switched_request
    router.add_agent_list(request.admission.agent)
    deps = request.deps
    rules = ToolSafetyPolicy(enabled=True, agent_rules=True)
    settings = bare_settings().model_copy(update={"mcp": deps.mcp, "tool_safety": rules})
    return create_mcp_app(
        settings=settings, sessionmaker=deps.sessionmaker, anthropic=deps.anthropic
    )


async def contained(request, *, tools=frozenset({"now"})):
    """The request as a private job's fire, with its policy and live rows."""
    request = replace(request, external_user_id="555")
    async with request.deps.sessionmaker.begin() as db:
        owner = await _requester(db, request)
        routine = await new_routine(
            db,
            request.tenant_id,
            agent_id=request.admission.agent.id,
            agent_name=request.admission.agent.name,
            created_by_user_id=owner.external_id,
            destination_kind="dm",
            destination_id=owner.external_id,
        )
        await set_routine_private(db, routine.id)
        live = await get_routine(db, routine.id, tenant_id=request.tenant_id)
        execution = await new_routine_execution(
            db,
            tenant_id=request.tenant_id,
            routine_id=routine.id,
            revision=await revision_now(db, live),
            expires_at=datetime.now(UTC) + timedelta(minutes=5),
        )
    run = RunIdentity(
        "private_job",
        execution,
        request.tenant_id,
        request.admission.account_id,
        request.admission.agent.id,
        "dm:private",
        owner.platform,
    )
    policy = ContainedRun(
        "private_job", tools, frozenset(), (), (), agent_id=run.agent_id, own_url=OWN
    )
    admission = replace(request.admission, contained=policy, contained_identity=run)
    return replace(request, admission=admission), (routine.id, execution)


@contextmanager
def firing(fire):
    held, private = current_execution.set(fire), current_routine_start_private.set(True)
    try:
        yield
    finally:
        current_routine_start_private.reset(private)
        current_execution.reset(held)


async def test_a_contained_credential_signs_the_grant_it_was_prepared_with(template) -> None:
    ordinary, *_ = template
    request, fire = await contained(ordinary)
    run = request.admission.contained_identity
    with firing(fire):
        selected, _ = await _prepared(request)
        connection = _connection(selected)
        hold = ContainedHold(run)
        credential = TemplateMCPCredential(
            request, request.scope, label=NO_CONFIRMATION_LABEL, contained=hold
        )
        credential.catalogue = consented_catalogue(selected.source, selected.target_spec)
        async with request.deps.sessionmaker() as db:
            before = {row.jti for row in await _tokens(db, request)}
        with pytest.raises(ContainmentRefused, match="private_job: no verified grant"):
            await credential.resolve(request.scope, connection.credential_ref, OWN)
        async with request.deps.sessionmaker() as db:
            assert {row.jti for row in await _tokens(db, request)} == before
        grant = request.admission.contained.granted(selected.target_spec)
        assert grant.daimon_tools == frozenset({"now"})
        hold.verified = VerifiedGrant(grant)
        token = await credential.resolve(request.scope, connection.credential_ref, OWN)
    claims = jwt.decode(token, options={"verify_signature": False})
    assert claims[CONTAINED_CLAIM] == ContainedClaim.of(grant, run).as_dict()
    shown = ("routine_id", "execution_id", "host_builtins")
    assert {key: claims.get(key) for key in shown} == {
        "routine_id": str(fire[0]),
        "execution_id": str(fire[1]),
        "host_builtins": None,
    }
    async with request.deps.sessionmaker() as db:
        (jti,) = {row.jti for row in await _tokens(db, request)} - before
        row = await db.get(McpToken, jti)
    assert row.contained == grant.to_record()
    assert (row.platform, row.channel_id, row.surface) == (
        "discord",
        "dm:private",
        "provider_turn",
    )
    await credential.finalize()


@pytest.mark.parametrize(
    "switched_request",
    [{**PARAMS, "agent_id": "agent_contained", "isolated": True, "connections": "on"}],
    indirect=True,
)
async def test_an_isolated_agents_run_is_granted_only_what_such_an_agent_keeps(template) -> None:
    ordinary, *_ = template
    request, _ = await contained(ordinary, tools=frozenset({"now", "use_tool"}))
    selected, _ = await _prepared(request)
    grant = request.admission.contained.granted(selected.target_spec)
    assert grant.daimon_tools == frozenset({"use_tool"})


async def test_a_grant_without_a_tool_signs_no_credential(template) -> None:
    ordinary, *_ = template
    request, fire = await contained(ordinary, tools=frozenset())
    with firing(fire):
        selected, _ = await _prepared(request)
        hold = ContainedHold(request.admission.contained_identity)
        hold.verified = VerifiedGrant(request.admission.contained.granted(selected.target_spec))
        credential = TemplateMCPCredential(
            request, request.scope, label=NO_CONFIRMATION_LABEL, contained=hold
        )
        credential.catalogue = consented_catalogue(selected.source, selected.target_spec)
        async with request.deps.sessionmaker() as db:
            before = {row.jti for row in await _tokens(db, request)}
        with pytest.raises(ValueError, match="an empty contained grant has no credential"):
            await credential.mint(
                OWN,
                agent_id=derive_agent_uuid(
                    tenant_id=request.tenant_id, ma_agent_id="agent_contained"
                ),
            )
        async with request.deps.sessionmaker() as db:
            assert {row.jti for row in await _tokens(db, request)} == before


@pytest.mark.parametrize(
    ("granted", "listed", "counts"),
    [
        ({"now"}, ["now", "convert"], {"extra": 1}),
        # A granted tool that is not listed makes no room for another.
        ({"now", "convert"}, ["now", "write_page"], {"extra": 1}),
        # An ordinary turn leaves this tool out of what it compares.
        ({"now"}, ["now", "report_routine_problem"], {"extra": 1}),
    ],
    ids=["more", "other", "more-hidden"],
)
async def test_a_server_that_lists_a_tool_outside_the_grant_gives_no_credential(
    template, monkeypatch, granted, listed, counts
) -> None:
    ordinary, *_ = template
    request, fire = await contained(ordinary)

    def answer(call: httpx.Request) -> httpx.Response:
        body = json.loads(call.content)
        if body["method"] == "notifications/initialized":
            return httpx.Response(202)
        result = {
            "protocolVersion": "2025-06-18",
            "capabilities": {},
            "serverInfo": {"name": "offline", "version": "1"},
        }
        if body["method"] == "tools/list":
            result = {"tools": [{"name": n, "inputSchema": {"type": "object"}} for n in listed]}
        return httpx.Response(200, json={"jsonrpc": "2.0", "id": body["id"], "result": result})

    with firing(fire):
        selected, _ = await _prepared(request)
        hold = ContainedHold(request.admission.contained_identity)
        grant = request.admission.contained.granted(selected.target_spec)
        hold.verified = VerifiedGrant(replace(grant, daimon_tools=frozenset(granted)))
        credential = TemplateMCPCredential(
            request, request.scope, label=NO_CONFIRMATION_LABEL, contained=hold
        )
        credential.catalogue = consented_catalogue(selected.source, selected.target_spec)
        edge = partial(httpx.AsyncClient, transport=httpx.MockTransport(answer))
        monkeypatch.setattr(httpx, "AsyncClient", edge)
        with capture_logs() as logs, pytest.raises(ScopeViolation):
            await credential.resolve(request.scope, _connection(selected).credential_ref, OWN)
    assert [entry for entry in logs if entry["event"].startswith("template_mcp.")] == [
        {"event": "template_mcp.catalogue_mismatched", "log_level": "warning", **counts}
    ]


async def _deny(request, tool) -> None:
    agent = request.admission.agent
    async with request.deps.sessionmaker.begin() as db:
        db.add(
            AgentToolRuleRecord(
                tenant_id=request.tenant_id,
                agent_id=agent.id,
                agent_name=agent.name,
                tool_key=f"daimon-mcp/{tool}",
                server_url=OWN,
                rule="deny",
                scope="chat_and_routines",
                revision=1,
                set_by="admin",
                set_at=datetime.now(UTC),
            )
        )


async def _call(app, token, tool):
    answer = await mcp_session(
        app, token=token, method="tools/call", params={"name": tool, "arguments": {}}
    )
    return answer["result"]


async def _withdraw(request, fire) -> None:
    async with request.deps.sessionmaker.begin() as db:
        await set_routine_private(db, fire[0], private=False)


CONVERT_REFUSED = 'Refused: this agent\'s tool rule denies "Convert a time zone". Nothing was done.'


async def _credential(request):
    """The run's verified grant, its credential object, and the reference it answers to."""
    selected, _ = await _prepared(request)
    hold = ContainedHold(request.admission.contained_identity)
    hold.verified = VerifiedGrant(request.admission.contained.granted(selected.target_spec))
    credential = TemplateMCPCredential(
        request, request.scope, label=NO_CONFIRMATION_LABEL, contained=hold
    )
    credential.catalogue = consented_catalogue(selected.source, selected.target_spec)
    return hold, credential, _connection(selected).credential_ref


@pytest.mark.parametrize(
    ("closed", "listed"),
    [({"convert"}, {"now"}), ({"now", "convert"}, set())],
    ids=["one", "all"],
)
async def test_a_rule_that_closes_a_granted_tool_leaves_the_run_the_rest(
    template, source_mcp, closed, listed
) -> None:
    """The grant is frozen without the live rules, and the server lists what a call would run
    now. So a closed tool is granted, not listed, and refused when it is called."""
    ordinary, *_ = template
    request, fire = await contained(ordinary, tools=frozenset({"now", "convert"}))
    for tool in closed:
        await _deny(request, tool)
    with firing(fire):
        hold, credential, reference = await _credential(request)
        assert hold.verified.grant.daimon_tools == frozenset({"now", "convert"})
        token = await credential.resolve(request.scope, reference, OWN)
        assert hold.listed == frozenset(listed)
        answer = await mcp_session(source_mcp, token=token, method="tools/list")
        assert {tool["name"] for tool in answer["result"]["tools"]} == listed
        assert LISTING_UNDECIDED not in answer["result"].get("_meta", {})
        refused = await _call(source_mcp, token, "convert")
        assert (refused["isError"], refused["content"][0]["text"]) == (True, CONVERT_REFUSED)
        assert (await _call(source_mcp, token, "now")).get("isError", False) is ("now" in closed)
    await credential.finalize()


def _agent_answers(request, router, agent) -> None:
    """From now on the provider serves this agent, or none."""
    router.routes.clear()
    if agent is None:
        gone = {"type": "error", "error": {"type": "not_found_error", "message": "gone"}}
        router.add("GET", r"/v1/agents/.+", lambda _r, _m: httpx.Response(404, json=gone))
    else:
        router.add_agent(agent)
    router.add_environment(request.admission.environment)


@contextmanager
def _unreadable(request, table: str, words: str | None = None):
    """The database fails every read of `table`, or every statement with these `words`."""

    def fail(_connection, _cursor, statement, *_rest) -> None:
        if (words or f"FROM {table}") in statement:
            raise OperationalError(statement, {}, Exception("gone"))

    engine = request.deps.sessionmaker.kw["bind"].sync_engine
    event.listen(engine, "before_cursor_execute", fail)
    try:
        yield
    finally:
        event.remove(engine, "before_cursor_execute", fail)


UNDECIDED_CAUSES = {
    "archived-agent": "agent",
    "missing-agent": "agent",
    "no-turn": "turn",
    "no-private-place": "place",
    "unread-features": "read",
    "unread-rules": "read",
}


@asynccontextmanager
async def _undecided(cause, request, fire, router):
    """The server cannot say what the run may use."""
    unread = nullcontext()
    match cause:
        case "archived-agent":
            now = datetime.now(UTC)
            agent = request.admission.agent.model_copy(update={"archived_at": now})
            _agent_answers(request, router, agent)
        case "missing-agent":
            _agent_answers(request, router, None)
        case "no-turn":  # an edit since the fire began places it nowhere
            async with request.deps.sessionmaker.begin() as db:
                edited = update(Routine).where(Routine.id == fire[0])
                await db.execute(edited.values(trigger_message="Edited meanwhile"))
        case "no-private-place":  # the fire of a routine that is shared
            await _withdraw(request, fire)
            async with request.deps.sessionmaker.begin() as db:
                live = await get_routine(db, fire[0], tenant_id=request.tenant_id)
                await update_routine_execution(
                    db,
                    tenant_id=request.tenant_id,
                    execution_id=fire[1],
                    expires_at=datetime.now(UTC) + timedelta(minutes=5),
                    revision=await revision_now(db, live),
                )
        case "unread-features":
            unread = _unreadable(request, "feature_values")
        case "unread-rules":
            unread = _unreadable(request, "agent_tool_rules")
    with unread:
        yield


def _edge(monkeypatch, listing) -> None:
    """The run's tool list as `listing` answers it, at the HTTP edge."""

    async def answer(call: httpx.Request) -> httpx.Response:
        body = json.loads(call.content)
        if body["method"] == "notifications/initialized":
            return httpx.Response(202)
        result = {
            "protocolVersion": "2025-06-18",
            "capabilities": {},
            "serverInfo": {"name": "offline", "version": "1"},
        }
        if body["method"] == "tools/list":
            result = await listing()
        return httpx.Response(200, json={"jsonrpc": "2.0", "id": body["id"], "result": result})

    edge = partial(httpx.AsyncClient, transport=httpx.MockTransport(answer))
    monkeypatch.setattr(httpx, "AsyncClient", edge)


async def _live_tokens(request) -> set:
    async with request.deps.sessionmaker() as db:
        return {row.jti for row in await _tokens(db, request) if row.revoked_at is None}


async def test_a_credential_still_being_checked_is_given_to_no_one(template, monkeypatch) -> None:
    """Two calls at once, and the server then lists a tool outside the grant."""
    ordinary, *_ = template
    request, fire = await contained(ordinary)
    asked, answer = asyncio.Event(), asyncio.Event()
    listings = 0

    async def listing() -> dict:
        nonlocal listings
        listings += 1
        asked.set()
        await answer.wait()
        names = ("now", "convert")
        return {"tools": [{"name": n, "inputSchema": {"type": "object"}} for n in names]}

    with firing(fire):
        _, credential, reference = await _credential(request)
        before = await _live_tokens(request)
        _edge(monkeypatch, listing)
        calls = [asyncio.create_task(credential.resolve(request.scope, reference, OWN))]
        await wait_parked(asked, calls[0], "the first listing")
        calls.append(asyncio.create_task(credential.resolve(request.scope, reference, OWN)))
        waited = asyncio.wait(calls, timeout=0.2)  # sleep-ok: the time a second listing needs
        done, _ = await waited
        assert (done, listings) == (set(), 1), "the second call waits for the first one's check"
        answer.set()
        given = await asyncio.gather(*calls, return_exceptions=True)
    assert [type(each) for each in given] == [ScopeViolation, ScopeViolation]
    assert await _live_tokens(request) == before


@pytest.mark.parametrize("end", ["cancelled", "defect", "odd-reason"])
@pytest.mark.parametrize("running", [False, True], ids=["preparing", "running"])
async def test_a_credential_whose_check_does_not_finish_is_revoked(
    template, monkeypatch, end, running
) -> None:
    ordinary, *_ = template
    request, fire = await contained(ordinary)
    asked = asyncio.Event()

    async def listing() -> dict:
        asked.set()
        if end == "defect":
            raise RuntimeError("a bug")
        if end == "cancelled":
            await asyncio.Event().wait()
        return {"tools": [], "_meta": {LISTING_UNDECIDED: ["read"]}}

    expected = {
        "cancelled": asyncio.CancelledError,
        "defect": RuntimeError,
        "odd-reason": ScopeViolation,
    }[end]
    with firing(fire):
        _, credential, reference = await _credential(request)
        before = await _live_tokens(request)
        _edge(monkeypatch, listing)
        if running:  # It is renewed while it is checked.
            credential.start_turn(True)
        call = asyncio.create_task(credential.resolve(request.scope, reference, OWN))
        await wait_parked(asked, call, "the listing")
        if end == "cancelled":
            call.cancel()
        with pytest.raises(expected):
            await call
        assert await _live_tokens(request) == before
        await credential.finalize()


@pytest.mark.parametrize("cause", list(UNDECIDED_CAUSES))
async def test_a_list_the_server_could_not_decide_gives_no_credential(
    template, switched_request, cause
) -> None:
    ordinary, *_ = template
    request, fire = await contained(ordinary)
    with firing(fire):
        hold, credential, reference = await _credential(request)
        async with _undecided(cause, request, fire, switched_request[5]):
            with (
                capture_logs() as logs,
                pytest.raises(ScopeViolation, match="invalid scoped MCP credential"),
            ):
                await credential.resolve(request.scope, reference, OWN)
    assert hold.listed is None
    assert [entry for entry in logs if entry["event"].startswith("template_mcp.")] == [
        {
            "event": "template_mcp.listing_undecided",
            "log_level": "warning",
            "reason": UNDECIDED_CAUSES[cause],
        }
    ]


LISTED = {"tools": [{"name": "now", "inputSchema": {"type": "object"}}]}


@pytest.mark.parametrize("when", ["before-it-is-listed", "after-it-is-listed"])
async def test_a_run_without_authority_gets_no_credential(template, monkeypatch, when) -> None:
    """Listed nothing, as a run whose every tool is closed, or all of its grant: it may not act."""
    ordinary, *_ = template
    request, fire = await contained(ordinary)

    async def listing() -> dict:
        await _withdraw(request, fire)
        return LISTED

    with firing(fire):
        hold, credential, reference = await _credential(request)
        before = await _live_tokens(request)
        if when == "before-it-is-listed":
            await _withdraw(request, fire)
        else:
            _edge(monkeypatch, listing)
        with pytest.raises(ScopeViolation, match="invalid scoped MCP credential"):
            await credential.resolve(request.scope, reference, OWN)
    assert hold.listed is None
    assert await _live_tokens(request) == before


async def test_a_turn_that_ends_while_its_credential_is_checked_leaves_none(
    template, monkeypatch
) -> None:
    """Two calls: the turn ends while the first one's credential is listed."""
    ordinary, *_ = template
    request, fire = await contained(ordinary)
    waiting: list[asyncio.Task[str]] = []

    async def listing() -> dict:
        waiting.append(asyncio.create_task(credential.resolve(request.scope, reference, OWN)))
        await credential.finalize()
        return LISTED

    with firing(fire):
        hold, credential, reference = await _credential(request)
        before = await _live_tokens(request)
        _edge(monkeypatch, listing)
        with pytest.raises(ScopeViolation, match="invalid scoped MCP credential"):
            await credential.resolve(request.scope, reference, OWN)
        (second,) = waiting
        with pytest.raises(ScopeViolation, match="the turn of this MCP credential ended"):
            await second
    assert hold.listed is None
    assert await _live_tokens(request) == before


async def test_a_credential_that_cannot_be_bound_to_its_turn_is_given_to_no_one(template) -> None:
    """Checked and given while the run prepared; no turn with this origin runs."""
    ordinary, *_ = template
    request, fire = await contained(ordinary)
    with firing(fire):
        hold, credential, reference = await _credential(request)
        before = await _live_tokens(request)
        await credential.resolve(request.scope, reference, OWN)
        assert (hold.listed, len(await _live_tokens(request) - before)) == (frozenset({"now"}), 1)
        origin = current_execution_origin_id.set(uuid4())
        try:
            with pytest.raises(ScopeViolation, match="invalid scoped MCP credential"):
                await credential.resolve(request.scope, reference, OWN)
        finally:
            current_execution_origin_id.reset(origin)
    assert hold.listed is None
    assert await _live_tokens(request) == before


async def test_a_refused_credential_is_out_of_use_before_it_is_revoked(
    template, monkeypatch
) -> None:
    """Its revocation fails: the next caller gets another one, and the turn's end revokes both."""
    ordinary, *_ = template
    request, fire = await contained(ordinary)
    lists = [{"tools": [], "_meta": {LISTING_UNDECIDED: "read"}}, LISTED]

    async def listing() -> dict:
        return lists.pop(0)

    with firing(fire):
        hold, credential, reference = await _credential(request)
        before = await _live_tokens(request)
        _edge(monkeypatch, listing)
        with (
            _unreadable(request, "mcp_tokens", "UPDATE mcp_tokens"),
            pytest.raises(OperationalError),
        ):
            await credential.resolve(request.scope, reference, OWN)
        (refused,) = await _live_tokens(request) - before
        assert hold.listed is None
        token = await credential.resolve(request.scope, reference, OWN)
        assert await _live_tokens(request) - before == {refused, token_jti(token)}
        assert (token_jti(token) == refused, hold.listed) == (False, frozenset({"now"}))
        await credential.finalize()
    assert await _live_tokens(request) == before
